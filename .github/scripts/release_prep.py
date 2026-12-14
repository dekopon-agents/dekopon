import argparse
import datetime
import os
import re
import shutil
import subprocess
import tempfile
import tomllib
from pathlib import Path

from verify_changelog import CATEGORIES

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


def parse_trailers(messages):
    entries = {category: [] for category in CATEGORIES}
    lines = messages.splitlines()
    for index, line in enumerate(lines):
        if not line.startswith("Changelog: "):
            continue
        category, separator, entry = line.removeprefix("Changelog: ").partition(": ")
        if not separator or category not in entries or not entry.strip():
            raise ValueError(f"expected Changelog: <category>: <text>, got {line!r}")
        following = lines[index + 1] if index + 1 < len(lines) else ""
        if following.strip() and not (
            re.match(r"[A-Za-z0-9-]+(?:[ \t]+:|:(?!//))", following)
            or following.startswith("* ")
            or following.lstrip().startswith("Changelog: ")
        ):
            raise ValueError(f"expected Changelog: <category>: <text> on one line, got {line!r} then {following!r}")
        if entry.strip() not in entries[category]:
            entries[category].append(entry.strip())
    return entries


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
    entries = parse_trailers(git("log", "--format=%B%n", commit_range, "--", str(CHART.parent)))
    entries["Changed"].insert(
        0, f"Chart {chart_version} targets core v{version} and renders the `v{version}` image tag.",
    )
    return entries


def prepare_changelog(version, chart_version, head):
    previous = git(
        "describe", "--first-parent", "--tags", "--abbrev=0",
        "--match", "v[0-9]*.[0-9]*.[0-9]*", "--exclude", "*-*", "--exclude", f"v{version}", head,
    ).strip()
    base = git("rev-parse", f"{previous}^{{commit}}").strip()
    previous_chart = git("show", f"{base}:{CHART}")
    if re.search(rf"(?m)^version:[ \t]*{re.escape(chart_version)}(?=[ \t]*(?:#|$))", previous_chart):
        raise ValueError(f"chart version {chart_version} matches the chart at {previous}. Supply a new chart version.")
    commit_range = f"{base}..{head}"
    entries = parse_trailers(git("log", "--format=%B%n", commit_range))
    changelog = CHANGELOG.read_text(encoding="utf-8")
    if not any(entries.values()) and f"## [{version}] - " not in changelog:
        raise ValueError(f"no Changelog trailers between {previous} and {head}")

    tag_date = git("for-each-ref", "--format=%(taggerdate:iso-strict)", f"refs/tags/v{version}").strip()
    date = datetime.datetime.fromisoformat(tag_date) if tag_date else datetime.datetime.now(datetime.timezone.utc)
    release_date = date.astimezone(datetime.timezone.utc).date().isoformat()
    changelog, expected = release_section(changelog, UNRELEASED, version, release_date, entries)
    changelog, chart_section = release_section(
        changelog,
        f"## [{version}]",
        f"dekopon-chart-{chart_version}",
        release_date,
        chart_entries(commit_range, version, chart_version),
    )
    expected += chart_section

    print(f"Expected changelog for {head} since {previous} ({base})", flush=True)
    print(expected, end="", flush=True)
    return changelog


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


def regenerate_locks(cargo, env, head):
    # A full resolve can upgrade unrelated registry packages from the local index.
    update = ["update", "--workspace", "--offline"]
    subprocess.run([*cargo, *update], check=True, env=env)
    with tempfile.TemporaryDirectory(prefix="dekopon-release-prep-") as scratch:
        checkout = Path(scratch) / "optimized"
        subprocess.run(
            ["git", "-c", "core.hooksPath=/dev/null", "worktree", "add", "--quiet",
             "--detach", checkout, head],
            check=True,
        )
        try:
            shutil.copyfile(MANIFEST, checkout / MANIFEST)
            shutil.copyfile(OPTIMIZED_LOCK, checkout / LOCK)
            subprocess.run(
                [*cargo, "--config", str(OPTIMIZED_CONFIG), *update],
                cwd=checkout, check=True, env=env,
            )
            write_if_changed(OPTIMIZED_LOCK, (checkout / LOCK).read_bytes())
        finally:
            subprocess.run(["git", "worktree", "remove", "--force", checkout], check=True)

def rebuild_fixtures(cargo, fixtures, env):
    for script, lock, _, depends_on_workspace in fixtures:
        if depends_on_workspace:
            subprocess.run(
                [*cargo, "update", "--workspace", "--offline", "--manifest-path",
                 str(lock.with_name("Cargo.toml"))],
                check=True, env=env,
            )
        subprocess.run([str(script.resolve())], check=True, env=env)


def prepare(version, chart_version):
    os.chdir(git("rev-parse", "--show-toplevel").rstrip("\n"))
    head = git("rev-parse", "HEAD").strip()
    manifest = MANIFEST.read_text(encoding="utf-8")
    fixtures = list(fixture_builds(manifest))
    allowed = {MANIFEST, LOCK, OPTIMIZED_LOCK, CHART, CHANGELOG}
    for _, lock, component, depends_on_workspace in fixtures:
        if depends_on_workspace:
            allowed.update((lock, component))
    check_paths(changed_paths(), allowed)

    versions = {
        MANIFEST: edit_workspace(manifest, version),
        CHART: edit_chart(CHART.read_text(encoding="utf-8"), version, chart_version),
        CHANGELOG: prepare_changelog(version, chart_version, head),
    }
    with open("rust-toolchain.toml", "rb") as stream:
        toolchain = tomllib.load(stream)["toolchain"]["channel"]
    targets = subprocess.check_output(
        ["rustup", "target", "list", "--toolchain", toolchain, "--installed"], text=True,
    ).splitlines()
    if "wasm32-unknown-unknown" not in targets:
        raise ValueError(f"install wasm32-unknown-unknown for Rust {toolchain} before running release prep")

    env = {**os.environ, "CARGO_NET_OFFLINE": "true"}
    # The pinned build scripts read their outputs from each fixture's own target directory.
    env.pop("CARGO_TARGET_DIR", None)
    env.pop("CARGO_BUILD_TARGET_DIR", None)
    outputs = allowed | {component for _, _, component, _ in fixtures}
    original = {path: path.read_bytes() for path in outputs}
    try:
        for path, content in versions.items():
            write_if_changed(path, content.encode("utf-8"))
        cargo = ["rustup", "run", toolchain, "cargo"]
        regenerate_locks(cargo, env, head)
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


def main():
    parser = argparse.ArgumentParser(
        prog="release-prep.sh", description="Prepare a Dekopon release at the current cut SHA.",
    )
    parser.add_argument("version", type=version_arg)
    parser.add_argument("chart_version", metavar="chart-version", type=version_arg)
    args = parser.parse_args()
    try:
        prepare(args.version, args.chart_version)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"release prep: {error}\n")


if __name__ == "__main__":
    main()
