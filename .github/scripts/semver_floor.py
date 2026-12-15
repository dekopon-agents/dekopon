#!/usr/bin/env python3
"""Report the smallest semver bump a revision needs since the newest v* tag."""

import argparse
import json
import re
import subprocess
import sys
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


def rust_reasons(log: str, status: int, levels: dict[str, str], pre_1_0: bool):
    """Failed lints from cargo-semver-checks' stdout and stderr, in either order."""
    reasons = []
    unknown: set[str] = set()
    lint = None
    failed_in = False
    summaries = 0
    for line in log.splitlines():
        stripped = line.strip()
        if match := re.fullmatch(r"--- failure ([\w-]+): (.*) ---", stripped):
            lint = (match.group(1), match.group(2))
            failed_in = False
        elif stripped == "Failed in:":
            failed_in = True
        elif failed_in and re.match(r"  \S", line) and lint:
            level = levels.get(lint[0])
            if level is None:
                unknown.add(lint[0])
                continue
            if pre_1_0:
                level = "minor" if level == "major" else "patch"
            crates = re.findall(r"/crates/([^/]+)/", stripped)
            where = re.sub(r"\S*/(crates/[^/]+/)", r"\1", stripped)
            crate = f"{crates[-1]}: " if crates else ""
            reasons.append(reason("rust", level, f"{crate}{lint[0]} ({lint[1]}): {where}"))
        elif not line.startswith(" "):
            failed_in = False
        if stripped.startswith("Summary "):
            summaries += 1
    error = None
    if unknown:
        error = "no level listed for lint " + ", ".join(sorted(unknown))
    elif status != 0 and not reasons:
        error = f"cargo-semver-checks exited {status} without reporting a failed lint"
    elif summaries == 0 and not reasons:
        error = "cargo-semver-checks checked no crate"
    return reasons, error


# Store schema.


def store_schema(repo: Path, rev: str) -> int | None:
    recorded = show(repo, rev, STORE_SCHEMA)
    if recorded is not None:
        return int(recorded.strip())
    source = show(repo, rev, STORE_SCHEMA_SOURCE)
    if source is None:
        return None
    steps = [int(n) for n in re.findall(r"to:\s*SchemaVersion\((\d+)\)", source)]
    return max(steps, default=None)


def store_reasons(repo: Path, base: str, head: str):
    old = store_schema(repo, base)
    new = store_schema(repo, head)
    if new is None:
        return [], f"{head} has no {STORE_SCHEMA}"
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


def type_names(type_text: str) -> set[str]:
    return set(re.findall(r"\b([A-Z]\w*)\b", type_text))


def parse_fields(body: str, rule: str | None):
    """Keys and referenced type names of a braced field list."""
    keys, refs = set(), set()
    for field in split_top(body):
        attrs = ATTRS.match(field)
        options = serde_options(attrs.group(1))
        rest = field[attrs.end() :]
        match = re.match(r"(?:pub(?:\s*\([^)]*\))?\s+)?(r#\w+|\w+)\s*:(.*)", rest, re.DOTALL)
        if not match or flag(options, "skip") or flag(options, "skip_deserializing"):
            continue
        refs |= type_names(match.group(2))
        if flag(options, "flatten"):
            continue
        names = option(options, "rename") or [rename(match.group(1), rule)]
        keys.update(names[:1] + option(options, "alias"))
    return keys, refs


def parse_items(source: str):
    """Yield (name, keys, refs) for each type deriving Deserialize."""
    source = strip_comments(source)
    for match in ITEM.finditer(source):
        attrs, kind, name = match.groups()
        derives = " ".join(re.findall(r"derive\s*\(([^)]*)\)", attrs))
        if not re.search(r"\bDeserialize\b", derives):
            continue
        options = serde_options(attrs)
        refs: set[str] = set()
        for key in ("from", "try_from"):
            for value in option(options, key):
                refs |= type_names(value)
        rule = (option(options, "rename_all") or [None])[0]
        i = match.end()
        while i < len(source) and source[i] not in "{(;":
            i += 1
        if i >= len(source) or source[i] == ";":
            yield name, set(), refs
            continue
        end = balanced(source, i)
        body = source[i + 1 : end - 1]
        if source[i] == "(":
            yield name, set(), refs | type_names(body)
            continue
        if kind == "struct":
            keys, field_refs = parse_fields(body, rule)
            yield name, keys, refs | field_refs
            continue
        keys = set()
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
                refs |= type_names(payload)
        yield name, keys, refs


def config_keys(repo: Path, rev: str) -> dict[str, set[str]] | None:
    paths = [
        path
        for path in tree_files(repo, rev, "crates")
        if path.endswith(".rs")
        and "/src/" in path
        and "/tests/" not in path
        and not path.endswith("/tests.rs")
    ]
    items: dict[str, tuple[set[str], set[str]]] = {}
    for source in read_blobs(repo, rev, paths).values():
        for name, keys, refs in parse_items(source):
            old_keys, old_refs = items.get(name, (set(), set()))
            items[name] = (old_keys | keys, old_refs | refs)
    if CONFIG_ROOT not in items:
        return None
    reachable: dict[str, set[str]] = {}
    pending = [CONFIG_ROOT]
    while pending:
        name = pending.pop()
        if name in reachable or name not in items:
            continue
        keys, refs = items[name]
        reachable[name] = keys
        pending.extend(refs)
    return reachable


def config_reasons(repo: Path, base: str, head: str):
    old = config_keys(repo, base)
    new = config_keys(repo, head)
    if old is None or new is None:
        return [], f"no {CONFIG_ROOT} at {base if old is None else head}"
    renamed_types = set().union(*(keys for name, keys in new.items() if name not in old))
    reasons = []
    for name in sorted(old):
        if name in new:
            gone = old[name] - new[name]
        else:
            gone = old[name] - renamed_types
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
    line = f"Semver floor since {report['base']}: **{report['floor']}**"
    forcing = [r for r in report["reasons"] if r["level"] != "patch"]
    if forcing:
        shown = "; ".join(f"{r['surface']}: {r['text']}" for r in forcing[:SUMMARY_REASONS])
        more = len(forcing) - SUMMARY_REASONS
        line += f" ({shown}{f'; and {more} more in semver-floor.json' if more > 0 else ''})"
    if report["errors"]:
        line += " — incomplete: " + "; ".join(report["errors"])
    return line


def build_report(repo: Path, base: str, head: str, rust) -> dict:
    reasons, errors = [], []
    detectors = [rust, store_reasons, wit_reasons, config_reasons, chart_reasons]
    for detector in detectors:
        found, error = detector(repo, base, head)
        reasons += found
        if error:
            errors.append(error)
    return {
        "base": base,
        "head": git(repo, "rev-parse", head).strip(),
        "floor": floor_of(reasons),
        "reasons": reasons,
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("newest-tag")
    report = commands.add_parser("report")
    report.add_argument("--base", required=True)
    report.add_argument("--head", default="HEAD")
    report.add_argument("--rust-log", required=True, type=Path)
    report.add_argument("--rust-status", required=True, type=int)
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

    pre_1_0 = args.base.startswith("v0.")
    levels = lint_levels(args.rust_lints.read_text())
    log = args.rust_log.read_text(errors="replace")

    def rust(_repo, _base, _head):
        return rust_reasons(log, args.rust_status, levels, pre_1_0)

    result = build_report(repo, args.base, args.head, rust)
    args.json.write_text(json.dumps(result, indent=2) + "\n")
    line = summary_line(result)
    print(line)
    if args.summary:
        with args.summary.open("a") as summary:
            summary.write(line + "\n")
    return 1 if result["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
