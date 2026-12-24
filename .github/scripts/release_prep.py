import argparse
import datetime
import json
import os
import re
import shutil
import subprocess
import tempfile
import tomllib
from contextlib import chdir, contextmanager
from pathlib import Path

from verify_changelog import CATEGORIES, verify_changelog

MANIFEST = Path("Cargo.toml")
LOCK = Path("Cargo.lock")
OPTIMIZED_LOCK = Path(".cargo/wasmtime-optimization.lock")
OPTIMIZED_CONFIG = OPTIMIZED_LOCK.with_suffix(".toml")
CHART = Path("charts/dekopon/Chart.yaml")
CHANGELOG = Path("CHANGELOG.md")
UNRELEASED = "## [Unreleased]"
VERSION = r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}"


def git(*args):
    return os.fsdecode(subprocess.check_output(["git", *args]))


def version_arg(value):
    if not re.fullmatch(VERSION, value):
        raise argparse.ArgumentTypeError(f"expected X.Y.Z, got {value!r}")
    return value


def check_wasmtime_locks():
    versions = {
        lock: [
            package["version"]
            for package in tomllib.loads(lock.read_text(encoding="utf-8")).get("package", [])
            if package["name"] == "wasmtime"
        ]
        for lock in (LOCK, OPTIMIZED_LOCK)
    }
    if len(versions[LOCK]) != 1 or versions[LOCK] != versions[OPTIMIZED_LOCK]:
        found = "; ".join(f"{lock} has {', '.join(names) or 'none'}" for lock, names in versions.items())
        raise ValueError(
            f"expected the same single Wasmtime version in both locks: {found}. "
            f"Rebase the Wasmtime fork onto the stock version, then move {OPTIMIZED_CONFIG} and its lock."
        )


def replace_value(text, pattern, value):
    result, count = re.subn(pattern, lambda match: match[1] + value, text)
    if count != 1:
        raise ValueError(f"expected one match for {pattern}, found {count}")
    return result


def edit_workspace(text, version):
    workspace = tomllib.loads(text)["workspace"]
    members = set(workspace["members"])
    exact_pins = [
        name
        for name, dependency in workspace["dependencies"].items()
        if isinstance(dependency, dict)
        and dependency.get("path") in members
        and dependency.get("version", "").startswith("=")
    ]
    if not exact_pins:
        raise ValueError("Cargo.toml has no exact workspace dependency pins")

    def edit_pins(match):
        body = match[2]
        for name in exact_pins:
            body = replace_value(
                body,
                rf'(?m)^({re.escape(name)}[ \t]*=[ \t]*\{{[^}}]*?\bversion[ \t]*=[ \t]*")=[^"]+',
                f"={version}",
            )
        return match[1] + body

    def edit_package(match):
        return match[1] + replace_value(
            match[2], r'(?m)^([ \t]*version[ \t]*=[ \t]*")[^"]+', version,
        )

    for table, edit in (("package", edit_package), ("dependencies", edit_pins)):
        text, count = re.subn(
            rf"(?ms)(^\[workspace\.{table}\][ \t]*(?:#[^\n]*)?\n)(.*?)(?=^\[|\Z)",
            edit,
            text,
        )
        if count != 1:
            raise ValueError(f"expected one [workspace.{table}] table in Cargo.toml")
    return text


def edit_chart(text, version, chart_version):
    text = replace_value(text, rf"(?m)^(version:[ \t]*){VERSION}(?=[ \t]*(?:#|$))", chart_version)
    return replace_value(text, rf'(?m)^(appVersion:[ \t]*"){VERSION}"', version + '"')


TRAILER = re.compile(r"[A-Za-z0-9-]+(?:[ \t]+:|:(?!//))")


def last_changelog_block(message):
    """Return the lines of a message and the indexes of its last block of Changelog lines.

    A squash keeps each commit's message, so a revised branch repeats its Changelog lines,
    once per wording. Blank lines and other trailers stay inside a block; any other line
    ends it, so only the final wording survives.
    """
    lines = message.splitlines()
    blocks, current = [], None
    for index, line in enumerate(lines):
        if line.startswith("Changelog: "):
            if current is None:
                current = []
                blocks.append(current)
            current.append(index)
        elif line.strip() and not TRAILER.match(line):
            current = None
    return lines, blocks[-1] if blocks else []


def parse_trailers(*messages):
    """Collect the last Changelog block of each commit message, in the order given."""
    entries = {category: [] for category in CATEGORIES}
    for message in messages:
        lines, block = last_changelog_block(message)
        for index in block:
            line = lines[index]
            category, separator, entry = line.removeprefix("Changelog: ").partition(": ")
            if not separator or category not in entries or not entry.strip():
                raise ValueError(f"expected Changelog: <category>: <text>, got {line!r}")
            following = lines[index + 1] if index + 1 < len(lines) else ""
            if following.strip() and not (
                TRAILER.match(following)
                or following.startswith("* ")
                or following.lstrip().startswith("Changelog: ")
            ):
                raise ValueError(
                    f"expected Changelog: <category>: <text> on one line, got {line!r} then {following!r}"
                )
            if entry.strip() not in entries[category]:
                entries[category].append(entry.strip())
    return entries


def read_commits(commit_range, *paths):
    """Return the author name and message of each commit, newest first."""
    log = git("log", "-z", "--format=%an%n%B", commit_range, "--", *paths)
    return [tuple(commit.split("\n", 1)) for commit in log.split("\0") if commit]


def dependency_updates(commits):
    """Return the Changed entry for a range that holds only Dependabot commits, else nothing."""
    if any(author != "dependabot[bot]" for author, _ in commits):
        return []
    updates = []
    for _, message in reversed(commits):
        subject = message.partition("\n")[0]
        # Some one-package group titles leave the versions out, so the body comes first.
        found = re.findall(r"(?m)^Updates `([^`\n]+)` from (\S+) to (\S+)$", message) or re.findall(
            r"\bbump (\S+) from (\S+) to (\S+)", subject,
        )
        if not found:
            raise ValueError(f"no package versions in the Dependabot commit {subject!r}")
        updates += [f"`{name}` from {old} to {new}" for name, old, new in found]
    return [f"Dependency updates: {', '.join(dict.fromkeys(updates))}."] if updates else []


def release_section(changelog, anchor, name, release_date, entries):
    heading = f"## [{name}]"
    existing = re.findall(rf"(?m)^{re.escape(heading)}(?= |$)(.*)$", changelog)
    if existing:
        if len(existing) != 1 or not re.fullmatch(r" - \d{4}-\d{2}-\d{2}", existing[0]):
            raise ValueError(f"expected one dated changelog heading for [{name}]")
        release_date = existing[0].removeprefix(" - ")
    section = f"{heading} - {release_date}\n\n"
    for category in CATEGORIES:
        if entries.get(category):
            section += f"### {category}\n\n"
            section += "".join(f"- {entry}\n" for entry in entries[category]) + "\n"
    if existing:
        return changelog, section

    anchors = list(re.finditer(rf"(?m)^{re.escape(anchor)}(?= |$)", changelog))
    if len(anchors) != 1:
        raise ValueError(f"expected one changelog heading for {anchor}")
    start = anchors[0].end()
    next_heading = re.search(r"(?m)^## ", changelog[start:])
    insertion = start + next_heading.start() if next_heading else len(changelog)
    prefix = changelog[:insertion].rstrip("\n") + "\n\n"
    return prefix + section + changelog[insertion:], section


def chart_entries(commit_range, version, chart_version):
    entries = parse_trailers(*(message for _, message in read_commits(commit_range, str(CHART.parent))))
    entries["Changed"].insert(
        0, f"Chart {chart_version} targets core v{version} and renders the `v{version}` image tag.",
    )
    return entries


def release_subject(tag, source):
    return f"Release {tag} from {source}"


def previous_release(version, head):
    history = git("rev-list", "--first-parent", head).splitlines()
    positions = {commit: index for index, commit in enumerate(history)}
    candidates = {}
    refs = git(
        "for-each-ref", "--format=%(refname:strip=2)%09%(objectname)%09%(*objectname)%09%(parent)%(*parent)",
        "refs/tags/v*",
    )
    for row in refs.splitlines():
        tag, obj, peeled, parent = row.split("\t")
        if tag == f"v{version}" or not re.fullmatch(f"v{VERSION}", tag):
            continue
        commit = peeled or obj
        if commit in positions:
            source = commit
        elif parent in positions and (
            git("show", "-s", "--format=%s", commit).strip() == release_subject(tag, parent)
        ):
            source = parent
        else:
            continue
        candidates.setdefault(positions[source], []).append((tag, commit, source))
    if not candidates:
        raise ValueError(f"no previous release on the first-parent history of {head}")
    nearest = candidates[min(candidates)]
    if len(nearest) != 1:
        raise ValueError(f"ambiguous previous releases: {nearest}")
    return nearest[0]


def prepare_changelog(version, chart_version, head, *, release_date=None, correction=None):
    previous, tagged, base = previous_release(version, head)
    previous_chart = git("show", f"{tagged}:{CHART}")
    if re.search(rf"(?m)^version:[ \t]*{re.escape(chart_version)}(?=[ \t]*(?:#|$))", previous_chart):
        raise ValueError(f"chart version {chart_version} matches the chart at {previous}. Supply a new chart version.")
    commit_range = f"{base}..{head}"
    commits = read_commits(commit_range)
    entries = parse_trailers(*(message for _, message in commits))
    if not any(entries.values()):
        entries["Changed"] = dependency_updates(commits)
    changelog = CHANGELOG.read_text(encoding="utf-8")
    if tagged != base and f"## [{previous[1:]}] - " not in changelog:
        if changelog != git("show", f"{base}:{CHANGELOG}"):
            raise ValueError(f"{CHANGELOG} diverged from the source of {previous}")
        changelog = git("show", f"{tagged}:{CHANGELOG}")
    if release_date is not None:
        for name in (version, f"dekopon-chart-{chart_version}"):
            if f"## [{name}]" in changelog:
                raise ValueError(f"changelog already contains [{name}]")
    if not any(entries.values()) and f"## [{version}] - " not in changelog:
        raise ValueError(f"no Changelog trailers between {previous} and {head}")

    chart = chart_entries(commit_range, version, chart_version)
    if correction:
        original, replacement = correction
        if not original or not replacement.strip() or replacement.splitlines() != [replacement]:
            raise ValueError("supply the original bullet and a single nonempty replacement line")
        matches = [items for items in entries.values() if original in items]
        if len(matches) != 1:
            raise ValueError("expected the original bullet in exactly one new changelog category")
        for items in [*matches, *chart.values()]:
            if original in items:
                items[items.index(original)] = replacement.strip()

    if release_date is None:
        tag_date = git("for-each-ref", "--format=%(taggerdate:iso-strict)", f"refs/tags/v{version}").strip()
        date = datetime.datetime.fromisoformat(tag_date) if tag_date else datetime.datetime.now(datetime.timezone.utc)
        release_date = date.astimezone(datetime.timezone.utc).date().isoformat()
    changelog, expected = release_section(changelog, UNRELEASED, version, release_date, entries)
    changelog, chart_section = release_section(
        changelog,
        f"## [{version}]",
        f"dekopon-chart-{chart_version}",
        release_date,
        chart,
    )
    expected += chart_section

    print(f"Expected changelog for {head} since {previous} ({base})", flush=True)
    print(expected, end="", flush=True)
    return changelog, expected


def fixture_builds(workspace_manifest):
    packages = {
        Path(member).name for member in tomllib.loads(workspace_manifest)["workspace"]["members"]
    }
    for name in git(
        "ls-files", "-z", "--", "examples/providers/*/build.sh", "crates/*/tests/fixture/*/build.sh",
    ).split("\0"):
        if not name:
            continue
        script = Path(name)
        lock = script.with_name("Cargo.lock")
        component = script.parent.with_name(script.parent.name + "-provider.wasm")
        with lock.open("rb") as stream:
            depends_on_workspace = any(
                package["name"] in packages and "source" not in package
                for package in tomllib.load(stream)["package"]
            )
        yield script, lock, component, depends_on_workspace


def changed_paths():
    status = git(
        "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all",
        "--ignore-submodules=none",
    )
    return {Path(entry[3:]) for entry in status.split("\0") if entry}


def check_paths(changed, allowed):
    unexpected = changed - allowed
    if unexpected:
        raise ValueError("unexpected changed files\n" + "\n".join(str(path) for path in sorted(unexpected)))


def write_if_changed(path, content):
    if path.read_bytes() != content:
        path.write_bytes(content)


@contextmanager
def detached_checkout(head):
    with tempfile.TemporaryDirectory(prefix="dekopon-release-prep-") as scratch:
        checkout = Path(scratch) / "checkout"
        git("-c", "core.hooksPath=/dev/null", "worktree", "add", "--quiet", "--detach", checkout, head)
        try:
            yield checkout
        finally:
            git("worktree", "remove", "--force", checkout)


def regenerate_locks(cargo, env, head, fetch):
    # A full resolve can upgrade unrelated registry packages from the local index.
    update = ["update", "--workspace", "--offline"]
    subprocess.run([*cargo, *update], check=True, env=env)
    with detached_checkout(head) as checkout:
        shutil.copyfile(OPTIMIZED_LOCK, checkout / LOCK)
        optimized = [*cargo, "--config", str(OPTIMIZED_CONFIG)]
        if fetch:
            subprocess.run([*optimized, "fetch", "--locked"], cwd=checkout, check=True)
        shutil.copyfile(MANIFEST, checkout / MANIFEST)
        subprocess.run([*optimized, *update], cwd=checkout, check=True, env=env)
        write_if_changed(OPTIMIZED_LOCK, (checkout / LOCK).read_bytes())


def rebuild_fixtures(cargo, fixtures, env):
    for script, lock, _, depends_on_workspace in fixtures:
        if depends_on_workspace:
            subprocess.run(
                [*cargo, "update", "--workspace", "--offline", "--manifest-path",
                 str(lock.with_name("Cargo.toml"))],
                check=True, env=env,
            )
        subprocess.run([str(script.resolve())], check=True, env=env)


def prepare_cargo(fixtures, fetch):
    with open("rust-toolchain.toml", "rb") as stream:
        toolchain = tomllib.load(stream)["toolchain"]["channel"]
    cargo = ["rustup", "run", toolchain, "cargo"]
    if fetch:
        subprocess.run(["rustup", "toolchain", "install", toolchain, "--target", "wasm32-unknown-unknown"], check=True)
        for path in [MANIFEST, *(script.with_name("Cargo.toml") for script, *_ in fixtures)]:
            subprocess.run([*cargo, "fetch", "--locked", "--manifest-path", path], check=True)
    targets = subprocess.check_output(
        ["rustup", "target", "list", "--toolchain", toolchain, "--installed"], text=True,
    ).splitlines()
    if "wasm32-unknown-unknown" not in targets:
        raise ValueError(f"install wasm32-unknown-unknown for Rust {toolchain} before running release prep")

    return cargo


def prepare(version, chart_version, *, release_date=None, correction=None, fetch=False):
    os.chdir(git("rev-parse", "--show-toplevel").rstrip("\n"))
    head = git("rev-parse", "HEAD").strip()
    manifest = MANIFEST.read_text(encoding="utf-8")
    fixtures = list(fixture_builds(manifest))
    allowed = {MANIFEST, LOCK, OPTIMIZED_LOCK, CHART, CHANGELOG}
    for _, lock, component, depends_on_workspace in fixtures:
        if depends_on_workspace:
            allowed.update((lock, component))
    check_paths(changed_paths(), allowed)
    check_wasmtime_locks()

    versions = {
        MANIFEST: edit_workspace(manifest, version),
        CHART: edit_chart(CHART.read_text(encoding="utf-8"), version, chart_version),
    }
    versions[CHANGELOG], expected = prepare_changelog(
        version, chart_version, head, release_date=release_date, correction=correction,
    )
    cargo = prepare_cargo(fixtures, fetch)
    env = {**os.environ, "CARGO_NET_OFFLINE": "true"}
    # The pinned build scripts read their outputs from each fixture's own target directory.
    env.pop("CARGO_TARGET_DIR", None)
    env.pop("CARGO_BUILD_TARGET_DIR", None)
    outputs = allowed | {component for _, _, component, _ in fixtures}
    original = {path: path.read_bytes() for path in outputs}
    try:
        for path, content in versions.items():
            write_if_changed(path, content.encode("utf-8"))
        regenerate_locks(cargo, env, head, fetch)
        rebuild_fixtures(cargo, fixtures, env)
        changed = changed_paths()
        print(f"Changed files relative to {head}")
        for path in sorted(changed):
            print(path)
        check_paths(changed, allowed)
    except (Exception, KeyboardInterrupt):
        for path, content in original.items():
            if not path.exists() or path.read_bytes() != content:
                path.write_bytes(content)
        raise
    return expected


def release_from_main(version, chart_version, sha, *, correction=None, expect_commit="", fetch=False, record=None):
    if not re.fullmatch(r"[0-9a-fA-F]{7,40}", sha):
        raise ValueError("supply a commit SHA on main")
    source = git("rev-parse", "--verify", f"{sha}^{{commit}}").strip()
    if source not in git("rev-list", "--first-parent", "refs/remotes/origin/main").splitlines():
        raise ValueError(f"{source} is not on the first-parent history of origin/main")
    tag = f"v{version}"
    chart_tag = f"dekopon-chart-{chart_version}"
    if expect_commit:
        existing = git("tag", "--list", tag, chart_tag).splitlines()
        if existing:
            raise ValueError(f"already tagged: {', '.join(existing)}")
    timestamp = git("show", "-s", "--format=%ct", source).strip()
    date = datetime.datetime.fromtimestamp(int(timestamp), datetime.timezone.utc).date()
    with detached_checkout(source) as checkout, chdir(checkout):
        changelog = prepare(
            version, chart_version, release_date=date.isoformat(), correction=correction, fetch=fetch,
        )
        if changelog not in CHANGELOG.read_text(encoding="utf-8"):
            raise ValueError(f"{CHANGELOG} does not hold the expected release sections")
        verify_changelog(CHANGELOG, version)
        verify_changelog(CHANGELOG, chart_tag)
        git("add", "--update")
        print(git("diff", "--cached", "--", MANIFEST, CHART), end="")
        tree = git("write-tree").strip()
        env = os.environ.copy()
        for role in ("AUTHOR", "COMMITTER"):
            env[f"GIT_{role}_NAME"] = "dekopon-release[bot]"
            env[f"GIT_{role}_EMAIL"] = "dekopon-release[bot]@users.noreply.github.com"
            env[f"GIT_{role}_DATE"] = f"{timestamp} +0000"
        commit = subprocess.check_output(
            ["git", "commit-tree", tree, "-p", source, "-m", release_subject(tag, source)],
            env=env, text=True,
        ).strip()
    print(f"Release commit for {tag} and {chart_tag}: {commit}")
    if expect_commit and expect_commit != commit:
        raise ValueError(f"release differs from preview {expect_commit}")
    if record is not None:
        values = {
            "version": version, "chart_version": chart_version, "source": source, "commit": commit,
            "changelog": changelog,
        }
        Path(record).write_text(json.dumps(values, indent=2) + "\n", encoding="utf-8")
    return commit


def main():
    parser = argparse.ArgumentParser(
        prog="release-prep.sh", description="Prepare a Dekopon release at the current cut SHA.",
    )
    parser.add_argument("version", type=version_arg)
    parser.add_argument("chart_version", metavar="chart-version", type=version_arg)
    parser.add_argument("--from-main", metavar="SHA", help="preview in a disposable checkout of a main commit")
    parser.add_argument("--original", default="", help="exact new bullet text without the leading dash")
    parser.add_argument("--replacement", default="", help="corrected bullet text")
    parser.add_argument("--expect-commit", default="", help="check the preview commit and refuse existing tags")
    parser.add_argument("--fetch", action="store_true", help="install Rust and fetch locked dependencies before prep")
    parser.add_argument(
        "--record", metavar="PATH",
        help="write the release values and changelog sections as JSON once the preview succeeds",
    )
    args = parser.parse_args()
    try:
        correction = (args.original, args.replacement) if args.original or args.replacement else None
        if args.from_main is not None:
            release_from_main(
                args.version, args.chart_version, args.from_main, correction=correction,
                expect_commit=args.expect_commit, fetch=args.fetch, record=args.record,
            )
        elif correction or args.expect_commit or args.fetch or args.record:
            parser.error("release preview options require --from-main")
        else:
            prepare(args.version, args.chart_version)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"release prep: {error}\n")


if __name__ == "__main__":
    main()
