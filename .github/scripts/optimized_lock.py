#!/usr/bin/env python3
import argparse
import re
import tomllib
from pathlib import Path

LOCK = Path("Cargo.lock")
CONFIG = Path(".cargo/wasmtime-optimization.toml")
OPTIMIZED_LOCK = Path(".cargo/wasmtime-optimization.lock")
FAMILY = ("wasmtime", "cranelift", "pulley")
PACKAGE = re.compile(
    r'^(\[\[package\]\]\nname = "([^"]+)"\nversion = "([^"]+)"\n)(?:source = "[^"]*"\n)?(?:checksum = "[^"]*"\n)?',
    re.MULTILINE,
)


def forked_packages(packages):
    roots = [package for package in packages if package["name"] == "wasmtime"]
    if len(roots) != 1:
        found = ", ".join(package["version"] for package in roots) or "none"
        raise ValueError(f"expected one wasmtime package in {LOCK}, found {found}")
    # Cranelift is released from the Wasmtime repository under its own version number.
    versions = {roots[0]["version"]}
    versions.update(package["version"] for package in packages if package["name"] == "cranelift-codegen")
    forked, pending = set(), roots
    while pending:
        package = pending.pop()
        key = package["name"], package["version"]
        if key in forked or package["version"] not in versions or not package["name"].startswith(FAMILY):
            continue
        forked.add(key)
        for dependency in package.get("dependencies", []):
            # Cargo adds the version to a dependency only when the lock holds several of that name.
            name, *version = dependency.split()[:2]
            pending.extend(
                other for other in packages if other["name"] == name and version in ([], [other["version"]])
            )
    return forked


def optimized_lock(lock, config):
    forked = forked_packages(tomllib.loads(lock).get("package", []))
    fork = tomllib.loads(config)["patch"]["crates-io"]["wasmtime"]
    source = f'source = "git+{fork["git"]}?rev={fork["rev"]}#{fork["rev"]}"\n'
    return PACKAGE.sub(lambda match: match[1] + source if match.group(2, 3) in forked else match[0], lock)


def main():
    parser = argparse.ArgumentParser(
        description=f"Write the lock of the optimized Wasmtime build from {LOCK} and {CONFIG}. "
        "Run it at the repository root; it needs no network and no Cargo.",
    )
    parser.add_argument(
        "output", nargs="?", type=Path, default=OPTIMIZED_LOCK, help="file to write (default: %(default)s)",
    )
    args = parser.parse_args()
    try:
        lock = optimized_lock(LOCK.read_text(encoding="utf-8"), CONFIG.read_text(encoding="utf-8"))
        args.output.write_text(lock, encoding="utf-8")
    except (OSError, ValueError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
