#!/usr/bin/env python3
"""Report the smallest semver bump a revision needs since the newest v* tag."""

import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

LEVELS = ("patch", "minor", "major")
STORE_SCHEMA = "crates/dekopon-gatewayd/store-schema"
STORE_SCHEMA_SOURCE = "crates/dekopon-gatewayd/src/store/schema.rs"
CONFIG_ROOT = "GatewaydConfig"
CHART_VALUES = "charts/dekopon/values.yaml"
SUMMARY_REASONS = 8


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def show(repo: Path, rev: str, path: str) -> str | None:
    result = subprocess.run(
        ["git", "-C", str(repo), "show", f"{rev}:{path}"],
        capture_output=True,
        text=True,
    )
    return result.stdout if result.returncode == 0 else None


def tree_files(repo: Path, rev: str, prefix: str) -> list[str]:
    return git(repo, "ls-tree", "-r", "--name-only", rev, "--", prefix).splitlines()


def read_blobs(repo: Path, rev: str, paths: list[str]) -> dict[str, str]:
    if not paths:
        return {}
    request = "".join(f"{rev}:{path}\n" for path in paths).encode()
    output = subprocess.run(
        ["git", "-C", str(repo), "cat-file", "--batch"],
        input=request,
        check=True,
        capture_output=True,
    ).stdout
    blobs: dict[str, str] = {}
    offset = 0
    for path in paths:
        header_end = output.index(b"\n", offset)
        size = int(output[offset:header_end].split()[2])
        start = header_end + 1
        blobs[path] = output[start : start + size].decode("utf-8", "replace")
        offset = start + size + 1
    return blobs


def newest_tag(repo: Path) -> str | None:
    for tag in git(repo, "tag", "--list", "v*", "--sort=-v:refname").splitlines():
        if re.fullmatch(r"v\d+\.\d+\.\d+", tag):
            return tag
    return None


def reason(surface: str, level: str, text: str) -> dict[str, str]:
    return {"surface": surface, "level": level, "text": text}


# Rust API, from cargo-semver-checks' text output.


def lint_levels(listing: str) -> dict[str, str]:
    levels = {}
    for line in listing.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[1] in ("major", "minor"):
            levels[fields[0]] = fields[1]
    return levels


def rust_completion(log: str, status: int | None, findings: int) -> str | None:
    # 0.52.0 pairs Built with one phase and Finished with the whole crate comparison.
    if status is None:
        return "cargo-semver-checks exit status missing"
    progress = []
    finished = failures = 0
    for line in log.splitlines():
        line = line.strip()
        if match := re.fullmatch(r"(Building|Parsing) (\S+) v\S+ \((\w+)\)", line):
            progress.append(match.groups())
        elif match := re.fullmatch(r"(Built|Parsed) \[[^\]]+\] \((\w+)\)", line):
            progress.append(match.groups())
        elif match := re.match(r"Checking (\S+) v", line):
            progress.append(("Checking", match.group(1)))
        elif re.match(r"Checked \[[^\]]+\] \d+ checks: \d+ pass", line):
            progress.append(("Checked",))
            if match := re.search(r"(\d+) fail\b", line):
                failures += int(match.group(1))
        elif line.startswith(("Summary no semver update required", "Summary semver requires ")):
            progress.append(("Summary",))
        elif match := re.fullmatch(r"Finished \[[^\]]+\] (\S+)", line):
            crate = match.group(1)
            if progress != [
                ("Building", crate, "current"), ("Built", "current"),
                ("Parsing", crate, "current"), ("Parsed", "current"),
                ("Building", crate, "baseline"), ("Built", "baseline"),
                ("Parsing", crate, "baseline"), ("Parsed", "baseline"),
                ("Checking", crate), ("Checked",), ("Summary",),
            ]:
                return f"ambiguous cargo-semver-checks progress for {crate}"
            progress.clear()
            finished += 1
        elif re.match(r"(Building|Built|Parsing|Parsed|Checking|Checked|Summary|Finished)\b", line):
            return f"unrecognized cargo-semver-checks progress: {line[:100]}"
    if progress:
        pending = " ".join(progress[0][1:]) or progress[0][0]
        return f"cargo-semver-checks exited {status} before finishing {pending}"
    if "error: failed to retrieve local crate data from git revision" in log:
        missing = re.search(r"package `([\w-]+)` not found in ", log)
        cause = f"{missing.group(1)} absent from baseline" if missing else "baseline lookup failed"
        return f"cargo-semver-checks exited {status} after {finished} crate comparisons: {cause}"
    if status != 0 and not findings:
        return f"cargo-semver-checks exited {status} without reporting a failed lint"
    if not finished:
        return "cargo-semver-checks checked no crate"
    if status != (100 if findings else 0):
        return f"cargo-semver-checks unexpectedly exited {status} after {finished} crate comparisons"
    if failures != findings:
        return f"cargo-semver-checks exited {status} with {failures} failed checks and {findings} reported lints"
    return None


def rust_reasons(log: str, status: int | None, levels: dict[str, str], pre_1_0: bool):
    """Failed lints from cargo-semver-checks' stdout and stderr, in either order."""
    reasons = []
    unknown: set[str] = set()
    lint = None
    failed_in = False
    findings = 0
    reported = False
    for line in log.splitlines():
        stripped = line.strip()
        if match := re.fullmatch(r"--- failure ([\w-]+): (.*) ---", stripped):
            lint = (match.group(1), match.group(2))
            if lint[0] not in levels:
                unknown.add(lint[0])
            reported = False
            failed_in = False
        elif stripped == "Failed in:":
            failed_in = True
        elif failed_in and re.match(r"  \S", line) and lint:
            if not reported:
                findings += 1
                reported = True
            level = levels.get(lint[0])
            if level is None:
                continue
            if pre_1_0:
                level = "minor" if level == "major" else "patch"
            crates = re.findall(r"/crates/([^/]+)/", stripped)
            where = re.sub(r"\S*/(crates/[^/]+/)", r"\1", stripped)
            crate = f"{crates[-1]}: " if crates else ""
            reasons.append(reason("rust", level, f"{crate}{lint[0]} ({lint[1]}): {where}"))
        elif not line.startswith(" "):
            failed_in = False
    error = rust_completion(log, status, findings)
    if unknown:
        issue = "no level listed for lint " + ", ".join(sorted(unknown))
        error = f"{issue}; {error}" if error else issue
    return reasons, error


# Store schema.


def store_schema(repo: Path, rev: str, fallback: bool) -> int | str:
    """The schema a revision records, or why it has none."""
    recorded = show(repo, rev, STORE_SCHEMA)
    if recorded is not None:
        if re.fullmatch(r"\d+", recorded.strip()):
            return int(recorded.strip())
        return f"{STORE_SCHEMA} at {rev} is not a number: {recorded.strip()[:40]!r}"
    # Releases before the file existed: the last migration step's target.
    source = show(repo, rev, STORE_SCHEMA_SOURCE) if fallback else None
    steps = [int(n) for n in re.findall(r"to:\s*SchemaVersion\((\d+)\)", source or "")]
    return max(steps) if steps else f"{rev} has no {STORE_SCHEMA}"


def store_reasons(repo: Path, base: str, head: str):
    old = store_schema(repo, base, fallback=True)
    new = store_schema(repo, head, fallback=False)
    for found in (old, new):
        if isinstance(found, str):
            return [], found
    if old != new:
        return [reason("store-schema", "minor", f"store schema {old} -> {new}")], None
    return [], None


# WIT packages.

WIT_PACKAGE = re.compile(r"^\s*package\s+([\w:/-]+)@([^\s;{]+)", re.MULTILINE)


def wit_packages(repo: Path, rev: str) -> set[tuple[str, str]]:
    paths = [
        path
        for path in tree_files(repo, rev, "wit")
        if path.endswith(".wit") and "/deps/" not in path
    ]
    packages = set()
    for text in read_blobs(repo, rev, paths).values():
        packages.update(WIT_PACKAGE.findall(text))
    return packages


def wit_reasons(repo: Path, base: str, head: str):
    old = wit_packages(repo, base)
    new = wit_packages(repo, head)
    reasons = [
        reason("wit", "minor", f"{name}@{version} removed")
        for name, version in sorted(old - new)
    ]
    reasons += [
        reason("wit", "patch", f"{name}@{version} added")
        for name, version in sorted(new - old)
    ]
    return reasons, None


# Gateway config keys: every serde key reachable from the root config type.


def strip_comments(source: str) -> str:
    out = []
    i = 0
    n = len(source)
    while i < n:
        c = source[i]
        if source.startswith("//", i):
            i = source.find("\n", i)
            i = n if i < 0 else i
        elif source.startswith("/*", i):
            depth = 0
            while i < n:
                if source.startswith("/*", i):
                    depth += 1
                    i += 2
                elif source.startswith("*/", i):
                    depth -= 1
                    i += 2
                    if depth == 0:
                        break
                else:
                    i += 1
            out.append(" ")
        elif raw := re.match(r'r(#*)"', source[i : i + 260]):
            end = source.find('"' + raw.group(1), i + len(raw.group(0)))
            end = n if end < 0 else end + 1 + len(raw.group(1))
            out.append(source[i:end])
            i = end
        elif c == '"':
            j = i + 1
            while j < n and source[j] != '"':
                j += 2 if source[j] == "\\" else 1
            out.append(source[i : j + 1])
            i = j + 1
        elif c == "'" and (source[i + 1 : i + 2] == "\\" or source[i + 2 : i + 3] == "'"):
            j = source.find("'", i + 2 if source[i + 1] != "\\" else i + 3)
            out.append(source[i : j + 1])
            i = j + 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def split_top(text: str, separator: str = ",") -> list[str]:
    parts, depth, start, i = [], 0, 0, 0
    while i < len(text):
        c = text[i]
        if c == '"':
            j = i + 1
            while j < len(text) and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            i = j + 1
            continue
        if c in "([{<":
            depth += 1
        elif c in ")]}" or (c == ">" and text[i - 1 : i] != "-"):
            depth -= 1
        elif c == separator and depth == 0:
            parts.append(text[start:i])
            start = i + 1
        i += 1
    parts.append(text[start:])
    return [part for part in (p.strip() for p in parts) if part]


def balanced(text: str, start: int) -> int:
    """Index just past the bracket group opening at text[start]."""
    pairs = {"{": "}", "(": ")", "[": "]"}
    stack = []
    i = start
    while i < len(text):
        c = text[i]
        if c == '"':
            j = i + 1
            while j < len(text) and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            i = j + 1
            continue
        if c in pairs:
            stack.append(pairs[c])
        elif stack and c == stack[-1]:
            stack.pop()
            if not stack:
                return i + 1
        i += 1
    return len(text)


ATTRS = re.compile(r"\s*((?:#\[(?:[^\[\]]|\[[^\[\]]*\])*\]\s*)*)")
ITEM = re.compile(
    r"((?:#\[(?:[^\[\]]|\[[^\[\]]*\])*\]\s*)*)"
    r"(?:\bpub(?:\s*\([^)]*\))?\s+)?\b(struct|enum)\s+(\w+)"
)


def serde_options(attrs: str) -> list[str]:
    options = []
    for match in re.finditer(r"#\[\s*serde\s*\(", attrs):
        open_at = match.end() - 1
        options += split_top(attrs[open_at + 1 : balanced(attrs, open_at) - 1])
    return options


def option(options: list[str], name: str) -> list[str]:
    values = []
    for opt in options:
        if match := re.fullmatch(rf'{name}\s*=\s*"([^"]*)"', opt):
            values.append(match.group(1))
        elif match := re.fullmatch(rf"{name}\s*\((.*)\)", opt, re.DOTALL):
            for inner in split_top(match.group(1)):
                if m := re.fullmatch(r'deserialize\s*=\s*"([^"]*)"', inner):
                    values.append(m.group(1))
    return values


def flag(options: list[str], name: str) -> bool:
    return name in options


def words(ident: str) -> list[str]:
    if "_" in ident or ident.islower():
        return [w for w in ident.split("_") if w]
    return re.findall(r"[A-Z]+(?![a-z])|[A-Z]?[a-z0-9]+", ident)


def rename(ident: str, rule: str | None) -> str:
    ident = ident.removeprefix("r#")
    if rule is None:
        return ident
    parts = [w.lower() for w in words(ident)]
    match rule:
        case "lowercase":
            return ident.lower()
        case "UPPERCASE":
            return ident.upper()
        case "PascalCase":
            return "".join(w.capitalize() for w in parts)
        case "camelCase":
            return parts[0] + "".join(w.capitalize() for w in parts[1:]) if parts else ""
        case "snake_case":
            return "_".join(parts)
        case "SCREAMING_SNAKE_CASE":
            return "_".join(parts).upper()
        case "kebab-case":
            return "-".join(parts)
        case "SCREAMING-KEBAB-CASE":
            return "-".join(parts).upper()
    return ident


TYPE_PATH = re.compile(r"\b((?:[A-Za-z_]\w*\s*::\s*)*)([A-Z]\w*)\b")


def type_refs(type_text: str) -> set[tuple[tuple[str, ...], str]]:
    """Each type a type expression names, as (path prefix, name)."""
    return {
        (tuple(re.split(r"\s*::\s*", prefix.strip())[:-1]) if prefix else (), name)
        for prefix, name in TYPE_PATH.findall(type_text)
    }


RETIRED_FIELD = re.compile(r"_?retired_\w*")
REFUSING_DESERIALIZER = re.compile(r"(?:\w+::)*(?:refuse|retired|reject)_\w*")


def rejection_only(ident: str, type_text: str, options: list[str]) -> bool:
    """A field kept only so its old key is refused rather than accepted."""
    return (
        RETIRED_FIELD.fullmatch(ident.removeprefix("r#")) is not None
        or re.search(r"\bIgnoredAny\b", type_text) is not None
        or any(REFUSING_DESERIALIZER.fullmatch(v) for v in option(options, "deserialize_with"))
    )


def parse_fields(body: str, rule: str | None):
    """Accepted keys and referenced types of a braced field list."""
    keys, refs = set(), set()
    for field in split_top(body):
        attrs = ATTRS.match(field)
        options = serde_options(attrs.group(1))
        rest = field[attrs.end() :]
        match = re.match(r"(?:pub(?:\s*\([^)]*\))?\s+)?(r#\w+|\w+)\s*:(.*)", rest, re.DOTALL)
        if not match or flag(options, "skip") or flag(options, "skip_deserializing"):
            continue
        if rejection_only(match.group(1), match.group(2), options):
            continue
        refs |= type_refs(match.group(2))
        if flag(options, "flatten"):
            continue
        names = option(options, "rename") or [rename(match.group(1), rule)]
        keys.update(names[:1] + option(options, "alias"))
    return keys, refs


def without_test_modules(source: str) -> str:
    for match in reversed(list(re.finditer(r"#\[cfg\(test\)\]\s*mod\s+\w+\s*\{", source))):
        end = balanced(source, match.end() - 1)
        source = source[: match.start()] + source[end:]
    return source


def parse_items(source: str):
    """Yield (name, keys, refs) for each type deriving Deserialize."""
    source = without_test_modules(strip_comments(source))
    for match in ITEM.finditer(source):
        attrs, kind, name = match.groups()
        derives = " ".join(re.findall(r"derive\s*\(([^)]*)\)", attrs))
        if not re.search(r"\bDeserialize\b", derives):
            continue
        options = serde_options(attrs)
        refs: set[tuple[tuple[str, ...], str]] = set()
        for key in ("from", "try_from"):
            for value in option(options, key):
                refs |= type_refs(value)
        rule = (option(options, "rename_all") or [None])[0]
        # An internally or adjacently tagged type reads its tag (and content) key too.
        tag_keys = set(option(options, "tag") + option(options, "content"))
        i = match.end()
        while i < len(source) and source[i] not in "{(;":
            i += 1
        if i >= len(source) or source[i] == ";":
            yield name, set(), refs
            continue
        end = balanced(source, i)
        body = source[i + 1 : end - 1]
        if source[i] == "(":
            yield name, set(), refs | type_refs(body)
            continue
        if kind == "struct":
            keys, field_refs = parse_fields(body, rule)
            yield name, keys | tag_keys, refs | field_refs
            continue
        keys = set(tag_keys)
        fields_rule = (option(options, "rename_all_fields") or [None])[0]
        untagged = flag(options, "untagged")
        for variant in split_top(body):
            vattrs = ATTRS.match(variant)
            voptions = serde_options(vattrs.group(1))
            rest = variant[vattrs.end() :]
            vmatch = re.match(r"(\w+)\s*(.*)", rest, re.DOTALL)
            if not vmatch or flag(voptions, "skip") or flag(voptions, "skip_deserializing"):
                continue
            vnames = option(voptions, "rename") or [rename(vmatch.group(1), rule)]
            vname = vnames[0]
            if not untagged and not flag(voptions, "other"):
                keys.update(f"::{n}" for n in vnames + option(voptions, "alias"))
            payload = vmatch.group(2).strip()
            if payload.startswith("{"):
                vrule = (option(voptions, "rename_all") or [fields_rule])[0]
                vkeys, vrefs = parse_fields(payload[1 : balanced(payload, 0) - 1], vrule)
                keys.update(f"::{vname}.{k}" for k in vkeys)
                refs |= vrefs
            elif payload.startswith("("):
                refs |= type_refs(payload)
        yield name, keys, refs


# Rust paths, resolved far enough to tell same-named types in different crates
# and modules apart: `use` declarations, `crate::`, `self::`, `super::` and
# workspace crate names. Globs and inline modules are not followed.

TypeId = tuple[str, tuple[str, ...], str]


def module_of(path: str) -> tuple[str, tuple[str, ...]]:
    parts = path.split("/")
    crate = parts[1]
    module = parts[parts.index("src") + 1 :]
    module[-1] = module[-1].removesuffix(".rs")
    if module[-1] in ("lib", "main", "mod"):
        module.pop()
    return crate, tuple(module)


def expand_use(tree: str, prefix: tuple[str, ...] = ()) -> list[tuple[str, tuple[str, ...]]]:
    """(local name, full path) for each name a `use` tree brings in."""
    tree = re.sub(r"\s+", " ", tree).strip().removeprefix("::").strip()
    if not tree:
        return []
    if tree.endswith("}") and "{" in tree:
        open_at = tree.index("{")
        head = [s.strip() for s in tree[:open_at].split("::") if s.strip()]
        out = []
        for part in split_top(tree[open_at + 1 : -1]):
            out += expand_use(part, prefix + tuple(head))
        return out
    alias = None
    if match := re.fullmatch(r"(.*?)\s+as\s+(\w+)", tree):
        tree, alias = match.group(1), match.group(2)
    segments = prefix + tuple(s.strip() for s in tree.split("::"))
    if segments[-1] == "*":
        return []
    if segments[-1] == "self":
        segments = segments[:-1]
    if not segments or alias == "_":
        return []
    return [(alias or segments[-1], segments)]


def file_uses(source: str) -> dict[str, tuple[str, ...]]:
    uses = {}
    for match in re.finditer(r"\buse\s+([^;]+);", source):
        for local, path in expand_use(match.group(1)):
            uses[local] = path
    return uses


class Types:
    def __init__(self) -> None:
        self.items: dict[TypeId, tuple[set[str], set]] = {}
        self.by_name: dict[str, set[TypeId]] = {}
        self.uses: list[dict[str, tuple[str, ...]]] = []

    def add(self, ident: TypeId, keys: set[str], refs: set) -> None:
        old_keys, old_refs = self.items.get(ident, (set(), set()))
        self.items[ident] = (old_keys | keys, old_refs | refs)
        self.by_name.setdefault(ident[2], set()).add(ident)

    def in_crate(self, crate: str, module: tuple[str, ...], name: str) -> set[TypeId]:
        if (crate, module, name) in self.items:
            return {(crate, module, name)}
        # Re-exported, or defined in a module this resolver does not model.
        return {i for i in self.by_name.get(name, ()) if i[0] == crate}

    def resolve_path(self, path: tuple[str, ...], crate: str, module: tuple[str, ...]):
        *prefix, name = path
        crates = {c.replace("-", "_"): c for c, _, _ in self.items}
        if not prefix:
            return self.in_crate(crate, module, name)
        first = prefix[0]
        if first == "crate":
            return self.in_crate(crate, tuple(prefix[1:]), name)
        if first in ("self", "super"):
            base = list(module)
            for segment in prefix:
                if segment == "super":
                    base = base[:-1]
                elif segment != "self":
                    base.append(segment)
            return self.in_crate(crate, tuple(base), name)
        if first in crates:
            return self.in_crate(crates[first], tuple(prefix[1:]), name)
        if first in ("std", "core", "alloc"):
            return set()
        return self.in_crate(crate, module + tuple(prefix), name)

    def resolve(self, ref, crate: str, module: tuple[str, ...], uses) -> set[TypeId]:
        prefix, name = ref
        if prefix:
            if prefix[0] in uses:
                prefix = uses[prefix[0]] + tuple(prefix[1:])
            return self.resolve_path(tuple(prefix) + (name,), crate, module)
        if name in uses:
            return self.resolve_path(uses[name], crate, module)
        found = self.in_crate(crate, module, name)
        if found:
            return found
        # A glob import: follow it only when one crate defines the name.
        others = self.by_name.get(name, set())
        return others if len({i[0] for i in others}) == 1 else set()


def config_keys(repo: Path, rev: str) -> dict[TypeId, set[str]] | None:
    paths = [
        path
        for path in tree_files(repo, rev, "crates")
        if path.endswith(".rs")
        and "/src/" in path
        and "/tests/" not in path
        and not path.endswith("/tests.rs")
    ]
    types = Types()
    for path, source in read_blobs(repo, rev, paths).items():
        crate, module = module_of(path)
        context = len(types.uses)
        types.uses.append(file_uses(strip_comments(source)))
        for name, keys, refs in parse_items(source):
            types.add((crate, module, name), keys, {(r, crate, module, context) for r in refs})
    roots = types.by_name.get(CONFIG_ROOT, set())
    if not roots:
        return None
    reachable: dict[TypeId, set[str]] = {}
    pending = list(roots)
    while pending:
        ident = pending.pop()
        if ident in reachable:
            continue
        keys, refs = types.items[ident]
        reachable[ident] = keys
        for ref, crate, module, uses in refs:
            pending.extend(types.resolve(ref, crate, module, types.uses[uses]))
    return reachable


def type_label(ident: TypeId, idents) -> str:
    if sum(1 for other in idents if other[2] == ident[2]) == 1:
        return ident[2]
    return "::".join((ident[0].replace("-", "_"),) + ident[1] + (ident[2],))


def config_reasons(repo: Path, base: str, head: str):
    old = config_keys(repo, base)
    new = config_keys(repo, head)
    if old is None or new is None:
        return [], f"no {CONFIG_ROOT} at {base if old is None else head}"
    added = set().union(*(keys for ident, keys in new.items() if ident not in old))
    reasons = []
    for ident in sorted(old):
        if ident in new:
            gone = old[ident] - new[ident]
        elif moved := [keys for other, keys in new.items() if other[2] == ident[2]]:
            gone = old[ident] - set().union(*moved)
        else:
            gone = old[ident] - added
        name = type_label(ident, old)
        reasons += [
            reason("config", "minor", f"gateway config key {name}{'' if k.startswith('::') else '.'}{k} is refused now")
            for k in sorted(gone)
        ]
    return reasons, None


# Chart values.

YAML_KEY = re.compile(r"""("[^"]*"|'[^']*'|[^\s"'#:{}\[\]-][^#:]*?)\s*:(?:\s+(.*))?$""")


def values_keys(text: str) -> set[str]:
    keys = set()
    stack: list[tuple[int, str]] = []
    skip_deeper_than = None
    for line in text.splitlines():
        stripped = line.lstrip(" ")
        if not stripped or stripped.startswith("#") or stripped.startswith("---"):
            continue
        indent = len(line) - len(stripped)
        if skip_deeper_than is not None:
            if indent > skip_deeper_than:
                continue
            if indent == skip_deeper_than and stripped.startswith("-"):
                continue
            skip_deeper_than = None
        if stripped.startswith("-"):
            skip_deeper_than = indent
            continue
        match = YAML_KEY.match(stripped)
        if not match:
            continue
        while stack and stack[-1][0] >= indent:
            stack.pop()
        key = match.group(1).strip("\"'")
        path = f"{stack[-1][1]}.{key}" if stack else key
        keys.add(path)
        stack.append((indent, path))
        value = (match.group(2) or "").split(" #")[0].strip()
        if value[:1] in ("|", ">"):
            skip_deeper_than = indent
        elif value.startswith("{") and value.endswith("}"):
            keys |= flow_keys(path, value)
    return keys


def flow_keys(prefix: str, mapping: str) -> set[str]:
    """Key paths in a one-line YAML flow mapping such as {repository: x, tag: y}."""
    keys = set()
    for entry in split_top(mapping[1:-1]):
        if match := YAML_KEY.match(entry):
            path = f"{prefix}.{match.group(1).strip().strip(chr(34) + chr(39))}"
            keys.add(path)
            value = (match.group(2) or "").strip()
            if value.startswith("{") and value.endswith("}"):
                keys |= flow_keys(path, value)
    return keys


def chart_reasons(repo: Path, base: str, head: str):
    new_text = show(repo, head, CHART_VALUES)
    if new_text is None:
        return [], f"{head} has no {CHART_VALUES}"
    old = values_keys(show(repo, base, CHART_VALUES) or "")
    gone = old - values_keys(new_text)
    return [reason("chart-values", "minor", f"values.yaml key {k} is gone") for k in sorted(gone)], None


# Report.


def floor_of(reasons: list[dict[str, str]]) -> str:
    return max((r["level"] for r in reasons), key=LEVELS.index, default="patch")


def summary_line(report: dict) -> str:
    if report["floor"] is None:
        return "Semver floor unavailable — " + "; ".join(report["errors"])
    line = f"Semver floor since {report['base']}: **{report['floor']}**"
    forcing = [r for r in report["reasons"] if r["level"] != "patch"]
    if forcing:
        # One slot per forcing surface first, then the rest in order.
        firsts = {}
        for index, r in enumerate(forcing):
            firsts.setdefault(r["surface"], index)
        chosen = set(list(firsts.values())[:SUMMARY_REASONS])
        for index in range(len(forcing)):
            if len(chosen) >= SUMMARY_REASONS:
                break
            chosen.add(index)
        shown = "; ".join(
            f"{r['surface']}: {r['text']}" for i, r in enumerate(forcing) if i in chosen
        )
        more = len(forcing) - SUMMARY_REASONS
        line += f" ({shown}{f'; and {more} more in semver-floor.json' if more > 0 else ''})"
    if report["errors"]:
        line += " — incomplete: " + "; ".join(report["errors"])
    return line


def build_report(repo: Path, base: str, head: str, rust, base_sha: str | None = None) -> dict:
    head = git(repo, "rev-parse", head).strip()
    if base and base_sha is None:
        try:
            base_sha = git(repo, "rev-parse", "--verify", f"{base}^{{commit}}").strip()
        except subprocess.CalledProcessError:
            base_sha = ""
    rust_complete = False
    if base and base_sha:
        reasons, rust_error = rust(repo, base_sha, head)
        rust_complete = rust_error is None
        errors = [rust_error] if rust_error else []
        for detector in (store_reasons, wit_reasons, config_reasons, chart_reasons):
            found, error = detector(repo, base_sha, head)
            reasons += found
            if error:
                errors.append(error)
    else:
        reasons, errors = [], ["no v* release tag resolved"]
    return {
        "base": base,
        "base_sha": base_sha,
        "head": head,
        "floor": floor_of(reasons) if base and base_sha else None,
        "reasons": reasons,
        "errors": errors,
        "rust_complete": rust_complete,
    }


def milliseconds() -> int:
    return time.time_ns() // 1_000_000


def read_output(path: Path) -> str:
    return path.read_text(errors="replace") if path.exists() else ""


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("newest-tag")
    report = commands.add_parser("report")
    report.add_argument("--base", required=True)
    report.add_argument("--base-sha")
    report.add_argument("--head", default="HEAD")
    report.add_argument("--checker-version")
    report.add_argument("--registry-mode")
    report.add_argument("--timings", type=Path)
    report.add_argument("--rust-log", required=True, type=Path)
    report.add_argument("--rust-status", required=True)
    report.add_argument("--lint-status", default="0")
    report.add_argument("--rust-lints", required=True, type=Path)
    report.add_argument("--json", required=True, type=Path)
    report.add_argument("--summary", type=Path)
    args = parser.parse_args()
    repo = Path.cwd()
    if args.command == "newest-tag":
        tag = newest_tag(repo)
        if tag is None:
            print("no v* release tag", file=sys.stderr)
            return 1
        print(tag)
        return 0

    starts = {}
    if args.timings:
        for line in read_output(args.timings).splitlines():
            phase, start = line.split()
            starts[phase] = int(start)
    last_phase = next(reversed(starts), "setup")
    starts["report"] = milliseconds()
    status = int(args.rust_status) if args.rust_status else None

    def rust(_repo, _base, _head):
        levels = lint_levels(read_output(args.rust_lints))
        log = read_output(args.rust_log)
        if status is None and not log:
            return [], f"cargo-semver-checks did not run (failed during {last_phase})"
        reasons, error = rust_reasons(log, status, levels, args.base.startswith("v0."))
        if args.lint_status != "0" or not levels:
            cause = f"exited {args.lint_status}" if args.lint_status != "0" else "listed no lints"
            error = f"cargo-semver-checks --list {cause}" + (f"; {error}" if error else "")
        return reasons, error

    result = build_report(repo, args.base, args.head or "HEAD", rust, args.base_sha)
    result["checker_version"] = args.checker_version
    result["registry_mode"] = args.registry_mode
    result["rust_status"] = status
    line = summary_line(result)
    line += f"\n\nBase `{result['base_sha'] or 'unavailable'}` → checkout `{result['head']}`"
    line += f" · cargo-semver-checks {args.checker_version or 'unknown'} " + (
        "complete" if result["rust_complete"] else "incomplete"
    )
    end = milliseconds()
    ends = list(starts.values())[1:] + [end]
    times = {phase: stop - starts[phase] for phase, stop in zip(starts, ends)}
    times["total"] = end - next(iter(starts.values()))
    result["timings_ms"] = times
    line += f"\n\nRegistry {args.registry_mode or 'unknown'} · " + " · ".join(
        f"{phase} {ms / 1000:.3f}s" for phase, ms in times.items()
    )
    args.json.write_text(json.dumps(result, indent=2) + "\n")
    print(line)
    if args.summary:
        with args.summary.open("a") as summary:
            summary.write(line + "\n")
    return 1 if result["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
