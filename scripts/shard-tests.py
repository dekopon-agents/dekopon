#!/usr/bin/env python3
"""Build and reconcile workspace tests, keeping one libtest invocation per assigned subset."""
import argparse
from collections import Counter
from contextlib import contextmanager
from functools import cache
import importlib.util
import json
import math
import os
from pathlib import Path, PurePosixPath
import platform
import re
import selectors
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time


def load_profiler():
    path = Path(__file__).with_name("profile-tests.py")
    spec = importlib.util.spec_from_file_location("profile_tests", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


profile = load_profiler()
Error = profile.ProfileError
VERSION = 4
DOC_SELECTION = ("--workspace", "--all-features", "--locked", "--doc")
INTEGRATIONS = ("integration-0", "integration-1")
GATEWAY_LIB = "dekopon-gatewayd:lib:dekopon_gatewayd:crates/dekopon-gatewayd/src/lib.rs"
GATEWAY = "dekopon-gatewayd:test:gateway:crates/dekopon-gatewayd/tests/gateway.rs"
IDENTITY_VARS = ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")
BUFFER = 1024 * 1024
PKG_FIELDS = ("name", "version", "description", "homepage", "repository", "license",
              "license_file", "readme", "rust_version")


def identity(root):
    revision = profile.command_output(("git", "rev-parse", "HEAD"), root).strip()
    if os.environ.get("TEST_REVISION", os.environ.get("GITHUB_SHA", revision)) != revision:
        raise Error("checkout HEAD differs from the selected revision")
    run_id, attempt = (os.environ.get(key) for key in IDENTITY_VARS)
    if run_id or attempt or in_actions():
        if not all(value and value.isascii() and value.isdecimal() and int(value) > 0
                   for value in (run_id, attempt)):
            raise Error("GITHUB_RUN_ID and GITHUB_RUN_ATTEMPT must identify the current run")
    return {"revision": revision, "run_id": run_id, "run_attempt": attempt}


def same_run(built, current):
    # Re-running failed jobs keeps the builder's earlier attempt and its artifacts.
    if built["revision"] != current["revision"] or built["run_id"] != current["run_id"]:
        return False
    if built["run_attempt"] is None or current["run_attempt"] is None:
        return built["run_attempt"] == current["run_attempt"]
    return int(built["run_attempt"]) <= int(current["run_attempt"])


def in_actions():
    return os.environ.get("GITHUB_ACTIONS") == "true"


def safe_relative(value):
    path = PurePosixPath(value)
    if (not path.parts or path.is_absolute() or ".." in path.parts
            or path.as_posix() != value or "\\" in value or "\x00" in value):
        raise Error(f"invalid workspace-relative path: {value!r}")
    return path


def relative(path, root):
    return path.relative_to(root).as_posix()


def workspace_path(root, value):
    path = root
    for part in safe_relative(value).parts:
        path /= part
        if path.is_symlink():
            raise Error(f"symlink in workspace path: {path}")
    return path


def record(path):
    mode = path.stat().st_mode
    if not stat.S_ISREG(mode):
        raise Error(f"payload input is not a regular file: {path}")
    return {"size": path.stat().st_size, "executable": bool(mode & stat.S_IXUSR),
            "sha256": profile.sha256(path)}


def file_matches(path, expected):
    if not path.is_file() or record(path) != expected:
        raise Error(f"payload file differs from the manifest: {path}")


@contextmanager
def compressed_file(path, write):
    with path.open("xb" if write else "rb") as archive:
        command = ("zstd", "-q", "-1", "-T2", "-c") if write else ("zstd", "-q", "-dc")
        with subprocess.Popen(command, stdout=archive if write else subprocess.PIPE,
                              stdin=subprocess.PIPE if write else archive) as process:
            pipe = process.stdin if write else process.stdout
            try:
                with pipe:
                    yield pipe
                    if not write:
                        # Drain to EOF to check zstd's frame checksum, including after tar's end marker.
                        while pipe.read(BUFFER):
                            pass
            except BaseException:
                process.terminate()
                raise
            if process.wait():
                raise Error(f"zstd failed for {path}")


def write_archive(root, output, files):
    with compressed_file(output, write=True) as pipe:
        with tarfile.open(fileobj=pipe, mode="w|", bufsize=BUFFER, copybufsize=BUFFER) as archive:
            for name, entry in sorted(files.items()):
                source = workspace_path(root, name)
                member = tarfile.TarInfo(name)
                member.size = entry["size"]
                member.mode = 0o755 if entry["executable"] else 0o644
                with source.open("rb") as data:
                    archive.addfile(member, data)


def extract_archive(path, destination, expected):
    seen = set()
    with compressed_file(path, write=False) as pipe:
        with tarfile.open(fileobj=pipe, mode="r|", bufsize=BUFFER) as archive:
            for member in archive:
                name = member.name
                target = workspace_path(destination, name)
                entry = expected.get(name)
                if entry is None or name in seen or member.type != tarfile.REGTYPE:
                    raise Error(f"unexpected, duplicate or nonregular archive member: {name}")
                mode = 0o755 if entry["executable"] else 0o644
                if member.size != entry["size"] or member.mode != mode:
                    raise Error(f"archive member metadata differs from the manifest: {name}")
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as data, target.open("xb") as output:
                    shutil.copyfileobj(data, output, BUFFER)
                target.chmod(mode)
                file_matches(target, entry)
                seen.add(name)
    if expected.keys() != seen:
        raise Error(f"archive omitted files: {sorted(expected.keys() - seen)}")


def partition(binaries, count, weights):
    if not 1 <= count <= len(binaries):
        raise Error(f"cannot assign {len(binaries)} test executables to {count} shards")
    if any(type(value) not in {int, float} or not math.isfinite(value) or value < 0
           for value in weights.values()):
        raise Error("weights must be finite and nonnegative")
    fallback = 1.0
    groups = [[] for _ in range(count)]
    loads = [0.0] * count
    ordered = sorted(binaries, key=lambda key: (-weights.get(key, fallback), key))
    for key in ordered:
        index = min(range(count), key=lambda i: (loads[i], len(groups[i]), i))
        groups[index].append(key)
        loads[index] += weights.get(key, fallback)
    return groups


def rustc_output(root, *arguments):
    return profile.command_output((os.environ.get("RUSTC", "rustc"), *arguments), root).strip()


def venue(root):
    return {"os": platform.system(), "arch": platform.machine(), "rustc": rustc_output(root, "-vV"),
            "cpus": os.cpu_count(), "threads": os.environ.get("RUST_TEST_THREADS")}


def files_from_git(root, pattern):
    return profile.command_output(("git", "ls-files", "-z", "--", pattern), root).split("\0")[:-1]


def fixture_paths(root, broker, partial):
    if partial:
        paths = {key: default for key, default in profile.FIXTURE_ENV.items() if default}
        if broker is not None:
            paths["DEKOPON_TEST_BROKERD"] = relative(Path(broker), root)
        return paths, set(paths.values())
    fixtures, _ = profile.fixtures(root, broker)
    if not fixtures["ready"]:
        raise Error("test fixture checks failed:\n" + "\n".join(fixtures["errors"]))
    paths = {key: relative(Path(fixtures["files"][key]["path"]), root) for key in profile.FIXTURE_ENV}
    external = {f"examples/providers/{provider}-provider.wasm"
                for provider in profile.EXTERNAL_FIXTURES}
    checksums = {name + ".sha256" for name in external}
    return paths, external | checksums | set(paths.values())


def package_environment(package):
    env = {f"CARGO_PKG_{key.upper()}": package[key] or "" for key in PKG_FIELDS}
    version = re.match(r"^(\d+)\.(\d+)\.(\d+)(?:-([^+]+))?", package["version"])
    env.update({f"CARGO_PKG_VERSION_{part}": value or "" for part, value in
                zip(("MAJOR", "MINOR", "PATCH", "PRE"), version.groups())})
    env["CARGO_PKG_AUTHORS"] = ":".join(package["authors"])
    return env


def cargo_runtime(root, metadata, messages, binaries):
    target = Path(metadata["target_directory"])
    target_name = relative(target, root)
    workspace_path(root, target_name)
    members = set(metadata["workspace_members"])
    packages = {package["id"]: package for package in metadata["packages"] if package["id"] in members}
    helpers = {}
    loader_dirs = set()
    outs = {}
    dynamic = set()
    for message in messages:
        if message.get("reason") == "compiler-artifact":
            if message["package_id"] in members and message.get("executable") and not message["profile"]["test"]:
                path = relative(Path(message["executable"]), root)
                helpers[path] = packages[message["package_id"]]["name"]
            if {"dylib", "cdylib"} & set(message["target"]["crate_types"]):
                dynamic.update(relative(Path(name), root) for name in message["filenames"]
                               if Path(name).suffix in {".so", ".dylib"})
        if message.get("reason") == "build-script-executed":
            if message["package_id"] in members:
                outs[packages[message["package_id"]]["name"]] = {"OUT_DIR": message["out_dir"]}
            for link in message["linked_paths"]:
                path = Path(re.sub(r"^(native|dependency|crate|framework|all)=", "", link))
                if path.is_relative_to(target):
                    loader_dirs.add(relative(path, root))
    environments = {package["name"]: {**package_environment(package), **outs.get(package["name"], {})}
                    for package in packages.values() if package["name"] in {b["package"] for b in binaries}}
    for binary in binaries:
        path = Path(binary["executable"])
        if not path.is_relative_to(target):
            raise Error(f"Cargo produced a test executable outside its target directory: {path}")
        binary["executable"] = relative(path, root)
        parent = path.parent
        if parent.name == "out" and parent.parents[2].name == "build":
            profile_dir = parent.parents[3]
        else:
            profile_dir = parent.parent if parent.name in {"deps", "examples"} else parent
        binary["profile_dir"] = relative(profile_dir, root)
    return target_name, helpers, sorted(loader_dirs), dynamic, environments


def loader_files(root, directories):
    files = set()
    for name in directories:
        path = workspace_path(root, name)
        if path.is_dir():
            for file in path.iterdir():
                if file.is_file() and (file.name.endswith(".dylib") or ".so" in file.suffixes):
                    files.add(relative(file, root))
    return files


@cache
def cargo_executable(root):
    return profile.command_output(("rustup", "which", "cargo"), root).strip()


def test_environment(root, manifest, binary):
    env = os.environ.copy()
    for key, name in manifest["fixture_env"].items():
        path = workspace_path(root, name)
        if env.get(key) and (root / env[key]).resolve() != path:
            raise Error(f"{key} disagrees with the bundled fixture path {path}")
        env[key] = str(path)
    cwd = root if binary["cwd"] == "." else workspace_path(root, binary["cwd"])
    env.update(manifest["package_env"][binary["package"]])
    env.update(CARGO_MANIFEST_DIR=str(cwd), CARGO_MANIFEST_PATH=str(cwd / "Cargo.toml"))
    env["CARGO"] = cargo_executable(root)
    if binary["kind"] == "test":
        env["CARGO_TARGET_TMPDIR"] = str(workspace_path(root, manifest["target_dir"]) / "tmp")
    locations = [*manifest["loader_dirs"], binary["profile_dir"] + "/deps", binary["profile_dir"]]
    loader = "DYLD_FALLBACK_LIBRARY_PATH" if platform.system() == "Darwin" else "LD_LIBRARY_PATH"
    rust_lib = manifest["rust_lib"]
    search = [str(workspace_path(root, path)) for path in dict.fromkeys(locations)]
    search += env[loader].split(os.pathsep) if env.get(loader) else []
    search.append(rust_lib)
    if loader == "DYLD_FALLBACK_LIBRARY_PATH" and not os.environ.get(loader):
        search.extend([str(Path.home() / "lib"), "/usr/local/lib", "/usr/lib"])
    env[loader] = os.pathsep.join(search)
    return cwd, env


def list_binary(root, manifest, binary):
    executable = workspace_path(root, binary["executable"])
    if not executable.is_file() or not os.access(executable, os.X_OK):
        raise Error(f"missing executable: {executable}")
    cwd, env = test_environment(root, manifest, binary)
    lists = []
    for flags in ((), ("--ignored",)):
        process = subprocess.run((executable, "--list", "--format", "pretty", "--color", "never", *flags),
                                 cwd=cwd, env=env, text=True, capture_output=True)
        if process.returncode:
            raise Error(f"{binary['id']} listing exited {process.returncode}: {process.stderr}")
        lists.append(profile.list_cases(process.stdout))
    all_cases, ignored = lists
    if any(all_cases.get(name) != kind for name, kind in ignored.items()):
        raise Error(f"{binary['id']} ignored listing contains a case absent from its full listing")
    return [{"name": name, "kind": kind, "ignored": name in ignored}
            for name, kind in sorted(all_cases.items())]


def native_result(root, binary, artifacts, output):
    executed = [row["executable"] for row in artifacts
                if row["profile"]["test"] and row["executable"]]
    if executed != [str(root / binary["executable"])] or not all(row["fresh"] for row in artifacts):
        raise Error("Cargo did not reuse the original gateway test build")
    outer = profile.timed_harness(output.decode(errors="replace"), binary["cases"])
    result = {"id": binary["id"], "exit_code": 0, "outer": outer}
    checked_results(binary, result)
    return result


def run_native(root, binary, fixtures):
    # Keep the timing-sensitive gateway harness in Cargo's original build tree.
    # Its results go in the authenticated manifest before any shards are released.
    command = ("cargo", "test", "--workspace", "--all-features", "--locked",
               "--test", "gateway", "--message-format=json-render-diagnostics",
               *profile.CARGO_RUNNER, "--", *profile.TIMING_FLAGS)
    print(" ".join(command), flush=True)
    env = {**os.environ, **{key: str(root / name) for key, name in fixtures.items()}}
    process = profile.bounded_output(command, root, env)
    lines = iter(process.stdout.splitlines(keepends=True))
    artifacts = []
    for line in lines:
        event = json.loads(line)
        if event["reason"] == "compiler-artifact":
            artifacts.append(event)
        if event["reason"] == "build-finished" and event["success"]:
            break
    else:
        raise Error("missing successful Cargo build before gateway execution")
    output = b"".join(lines)
    sys.stdout.buffer.write(output)
    sys.stdout.buffer.flush()
    process.check_returncode()
    return native_result(root, binary, artifacts, output)


def workspace(root):
    metadata = json.loads(profile.command_output(
        ("cargo", "metadata", "--format-version", "1", "--no-deps", "--all-features", "--locked"), root))
    if Path(metadata["workspace_root"]).resolve() != root:
        raise Error(f"run from the Cargo workspace root: {metadata['workspace_root']}")
    return metadata


def group_plan(root, metadata):
    weights = profile.load_json(Path(__file__).with_name("shard-weights.json"))
    groups = {name: {} for name in ("libraries", "gateway", *INTEGRATIONS, "docs")}
    selectors = {}
    for package in metadata["packages"]:
        if package["id"] not in metadata["workspace_members"]:
            continue
        for target in package["targets"]:
            key, kind, _ = profile.target_identity(root, package, target)
            name = target["name"]
            if target["doctest"]:
                groups["docs"][key] = name
            if kind in {"lib", "bin"}:
                groups["libraries"][key] = name
            elif target["test"]:
                # Cargo's --test NAME selects every package with that integration target.
                selectors.setdefault(("--" + kind, name), []).append(key)
    for selector, keys in list(selectors.items()):
        if GATEWAY in keys:
            groups["gateway"].update(dict.fromkeys(selectors.pop(selector), selector))
    costs = {selector: sum(weights.get(key, 1) for key in keys) for selector, keys in selectors.items()}
    for group, batch in zip(INTEGRATIONS, partition(selectors, len(INTEGRATIONS), costs)):
        for selector in batch:
            groups[group].update(dict.fromkeys(selectors[selector], selector))
    if any(not members for members in groups.values()) or GATEWAY_LIB not in groups["libraries"]:
        raise Error("missing gateway library or empty Cargo group")
    return groups


def build_flags(groups, group):
    flags = ["--lib", "--bins"] if group == "libraries" else []
    selected = set() if flags else set(groups[group].values())
    # Cargo builds the real broker alongside its integration tests, not its bin test harness.
    broker = {selector for name in ("gateway", *INTEGRATIONS) for key, selector in groups[name].items()
              if key.startswith("dekopon-brokerd:test:")}
    if not broker:
        raise Error("missing integration target to build the broker fixture")
    if not selected & broker:
        selected.add(min(broker))
    return [*flags, *(arg for selector in sorted(selected) for arg in selector)]


def gateway_batches(binary, count):
    weights = profile.load_json(Path(__file__).with_name("gateway-case-ms.json"))
    return partition([case["name"] for case in binary["cases"]], count, weights)


def compile_group(root, output, metadata, group, source=None, requested=None):
    expected = None
    if group:
        groups = group_plan(root, metadata)
        expected = groups[group]
        command = ("cargo", "test", "--workspace", "--all-features", "--locked",
                   *build_flags(groups, group))
    else:
        command = profile.TEST_COMMAND
    if source is None:
        source = output / "cargo-artifacts.jsonl"
        with source.open("xb") as stream:
            command = (*command, "--no-run", "--message-format=json-render-diagnostics")
            print(" ".join(command), flush=True)
            subprocess.run(command, cwd=root, stdout=stream, check=True)
    with source.open(encoding="utf-8") as stream:
        messages = [json.loads(line) for line in stream if line.startswith("{")]
    if [event.get("success") for event in messages if event.get("reason") == "build-finished"] != [True]:
        raise Error("Cargo messages must contain one successful build-finished event")
    entries, broker = profile.workspace_artifacts(metadata, messages, root,
                                                  require_examples=not group and not requested)
    binaries = {item["id"]: item for item in entries}
    if expected is not None:
        missing = expected.keys() - binaries.keys()
        if missing:
            raise Error(f"Cargo omitted targets in {group}: {sorted(missing)}")
        binaries = {key: binaries[key] for key in sorted(expected)}
    if requested:
        if len(requested) != len(set(requested)) or not set(requested) <= binaries.keys():
            raise Error("duplicate or missing requested binary in the Cargo inventory")
        binaries = {key: binaries[key] for key in requested}
    target_dir, helpers, loader_dirs, dynamic, package_env = cargo_runtime(root, metadata, messages,
                                                                        binaries.values())
    fixture_env, fixtures = fixture_paths(root, broker, bool(requested))
    fixtures.update(files_from_git(root, "examples/providers/*.wasm"), profile.BUILT_FIXTURES)
    missing = sorted(name for name in profile.BUILT_FIXTURES if not (root / name).is_file())
    if missing:
        raise Error(f"missing {', '.join(missing)}; run {profile.FETCH_COMMAND}")
    manifest = {"version": VERSION, "identity": identity(root), "checkout": str(root),
                "venue": venue(root), "selection": list(profile.SELECTION), "partial": bool(requested),
                "target_dir": target_dir, "rust_lib": rustc_output(root, "--print", "target-libdir"),
                "package_env": package_env, "fixture_env": fixture_env, "loader_dirs": loader_dirs,
                "binaries": binaries, "shards": [], "files": {}}
    for binary in binaries.values():
        binary["cases"] = list_binary(root, manifest, binary)

    return manifest, fixtures | loader_files(root, loader_dirs) | dynamic, helpers


def build(root, args):
    if (in_actions() or args.libraries) and args.messages:
        raise Error("workflows must build their own Cargo test executables")
    if args.binary and not args.messages:
        raise Error("--binary requires --messages for a local prebuilt reproduction")
    output = profile.prepare_output(args.output)
    manifest, shared, helpers = compile_group(root, output, workspace(root),
                                              "libraries" if args.libraries else None,
                                              args.messages, args.binary)
    binaries = manifest["binaries"]
    weights = profile.load_json(Path(__file__).with_name("shard-weights.json"))
    reserved = set()
    if args.libraries:
        batches = gateway_batches(binaries[GATEWAY_LIB], args.count)
        reserved.add(GATEWAY_LIB)
    elif not manifest["partial"]:
        if GATEWAY not in binaries:
            raise Error("missing native gateway test target in the Cargo inventory")
        gateway = binaries[GATEWAY]
        path = gateway["executable"]
        manifest["files"][path] = record(workspace_path(root, path))
        if sum(item["kind"] == "test" and item["target"] == "gateway" for item in binaries.values()) > 1:
            manifest["builder"] = run_binary(root, manifest, gateway, output, 0)
        else:
            manifest["builder"] = run_native(root, gateway, manifest["fixture_env"])
        file_matches(workspace_path(root, path), manifest["files"][path])
        reserved.add(GATEWAY)
    groups = partition(binaries.keys() - reserved, args.count, weights)
    for index, assigned in enumerate(groups):
        if args.libraries:
            assigned.insert(0, GATEWAY_LIB)
        paths = {binaries[key]["executable"] for key in assigned}
        packages = {binaries[key]["package"] for key in assigned}
        sidecars = {path for path, package in helpers.items() if package in packages}
        files = paths | shared | sidecars
        for name in sorted(files - manifest["files"].keys()):
            manifest["files"][name] = record(workspace_path(root, name))
        path = output / f"shard-{index}.tar.zst"
        started = time.monotonic()
        write_archive(root, path, {name: manifest["files"][name] for name in files})
        manifest["shards"].append({"binaries": assigned, "files": sorted(files),
                                   "sha256": profile.sha256(path)})
        if args.libraries:
            manifest["shards"][-1]["gateway"] = batches[index]
        print(f"{path.name}: {len(assigned)} test binaries, {path.stat().st_size:,} bytes, "
              f"{time.monotonic() - started:.1f}s", flush=True)
    check_manifest(root, manifest)
    profile.write_json(output / "manifest.json", manifest)


def check_manifest(root, manifest):
    if manifest["version"] != VERSION or manifest["selection"] != list(profile.SELECTION):
        raise Error("incompatible shard manifest")
    if not same_run(manifest["identity"], identity(root)):
        raise Error("manifest checkout or workflow run identity does not match")
    if in_actions() and manifest["partial"]:
        raise Error("workflow manifests must contain the full Cargo inventory")
    binaries = manifest["binaries"]
    shards = manifest["shards"]
    if not shards or any(not shard["binaries"] for shard in shards):
        raise Error("manifest contains an empty shard partition")
    assigned = Counter(key for shard in shards for key in shard["binaries"])
    inventory = {name for shard in shards for name in shard["files"]}
    if any("gateway" in shard for shard in shards):
        if manifest["partial"] or "builder" in manifest or GATEWAY_LIB not in binaries:
            raise Error("invalid library partition")
        batches = gateway_batches(binaries[GATEWAY_LIB], len(shards))
        for shard, expected in zip(shards, batches):
            if shard["binaries"].count(GATEWAY_LIB) != 1 or shard.get("gateway") != expected:
                raise Error("gateway subsets do not match the complete case partition")
        assigned[GATEWAY_LIB] -= len(shards) - 1
    elif manifest["partial"]:
        if "builder" in manifest:
            raise Error("a local subset cannot supply builder results")
    else:
        if GATEWAY not in binaries or "builder" not in manifest:
            raise Error("missing native gateway test results")
        checked_results(binaries[GATEWAY], manifest["builder"])
        assigned[GATEWAY] += 1
        inventory.add(binaries[GATEWAY]["executable"])
    if assigned != Counter(binaries.keys()):
        raise Error("shards do not form a complete, unique binary partition")
    files = manifest["files"]
    paths = {binary["executable"] for binary in binaries.values()}
    if len(paths) != len(binaries) or inventory != files.keys():
        raise Error("manifest executable or file inventory is inconsistent")
    target_dir = safe_relative(manifest["target_dir"])
    if in_actions() and target_dir != PurePosixPath("target"):
        raise Error("workflow builds require the default in-checkout Cargo target directory")
    for name, entry in files.items():
        path = safe_relative(name)
        if not path.is_relative_to(target_dir) and not path.is_relative_to("examples/providers"):
            raise Error(f"payload file is outside Cargo output and fixture directories: {name}")
        if type(entry["size"]) is not int or entry["size"] < 0 or type(entry["executable"]) is not bool:
            raise Error(f"invalid file metadata in manifest: {name}")
        if not re.fullmatch(r"[0-9a-f]{64}", entry["sha256"]):
            raise Error(f"invalid SHA-256 in manifest: {name}")
    for key, binary in binaries.items():
        if key != binary["id"] or not files[binary["executable"]]["executable"]:
            raise Error(f"invalid executable record for {key}")
        check_cases(key, binary)
    fixtures = set(manifest["fixture_env"].values())
    if not manifest["partial"] and manifest["fixture_env"].keys() != profile.FIXTURE_ENV.keys():
        raise Error("manifest omits required test fixtures")
    for shard in shards:
        shard_files = set(shard["files"])
        assigned = {binaries[key]["executable"] for key in shard["binaries"]}
        if (len(shard_files) != len(shard["files"]) or shard_files & paths != assigned
                or not fixtures <= shard_files):
            raise Error("shard file inventory disagrees with its test executables or fixtures")
        if not re.fullmatch(r"[0-9a-f]{64}", shard["sha256"]):
            raise Error("invalid archive SHA-256 in manifest")


def install_inputs(root, staging, records, target_dir):
    # Restore the original Cargo paths for current_exe() and compiled-in helper paths.
    # A fresh runner can move the verified build tree without copying it again.
    profile_dir = target_dir + "/debug"
    source_dir = workspace_path(staging, profile_dir)
    destination_dir = workspace_path(root, profile_dir)
    moved = source_dir.is_dir() and not destination_dir.exists()
    if moved:
        source_dir.rename(destination_dir)
    for name in sorted(records):
        if moved and name.startswith(profile_dir + "/"):
            continue
        destination = workspace_path(root, name)
        destination.parent.mkdir(parents=True, exist_ok=True)
        # Broker inputs must have a single link while the harness is running.
        source = workspace_path(staging, name)
        try:
            output = destination.open("xb")
        except FileExistsError:
            file_matches(destination, records[name])
        else:
            with output, source.open("rb") as data:
                shutil.copyfileobj(data, output, 1024 * 1024)
            destination.chmod(0o755 if records[name]["executable"] else 0o644)


def check_cases(key, binary):
    if len({case["name"] for case in binary["cases"]}) != len(binary["cases"]):
        raise Error(f"duplicate libtest case in {key}")
    if any(case["kind"] not in {"test", "benchmark"} or type(case["ignored"]) is not bool
           for case in binary["cases"]):
        raise Error(f"invalid libtest case in {key}")


def checked_results(binary, result, subset=None):
    if result["id"] != binary["id"] or result["exit_code"] != 0:
        raise Error(f"unsuccessful or mismatched execution for {binary['id']}")
    if subset is not None:
        subset = set(subset)
    cases = {case["name"]: case for case in binary["cases"] if subset is None or case["name"] in subset}
    filtered = len(binary["cases"]) - len(cases)
    outer = result["outer"]
    observed = [case["name"] for case in outer["cases"]]
    if Counter(observed) != Counter(cases.keys()) or outer["filtered"] != filtered:
        raise Error(f"execution does not match the complete libtest roster for {binary['id']}")
    totals = Counter(case["status"] for case in outer["cases"])
    if (outer["status"] != "ok" or outer["failed"] != 0 or outer["running"] != len(cases)
            or any(totals[key] != outer[key] for key in profile.COUNTS[:-1])):
        raise Error(f"libtest summary failed for {binary['id']}")
    for outcome in outer["cases"]:
        name = outcome["name"]
        case = cases[name]
        expected = "ignored" if case["ignored"] else "measured" if case["kind"] == "benchmark" else "passed"
        if expected != "ignored":
            profile.duration(outcome.get("observed_s"), name)
        if outcome["status"] != expected:
            raise Error(f"unexpected libtest outcome for {binary['id']}: {name}")


def stream_binary(command, cwd, env, stdout_file, stderr_file):
    with stdout_file.open("xb") as stdout_log, stderr_file.open("xb") as stderr_log:
        with subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as process, selectors.DefaultSelector() as ready:
            ready.register(process.stdout, selectors.EVENT_READ, (stdout_log, sys.stdout.buffer))
            ready.register(process.stderr, selectors.EVENT_READ, (stderr_log, sys.stderr.buffer))
            remaining = profile.MAX_LOG
            while ready.get_map():
                for event, _ in ready.select():
                    chunk = os.read(event.fd, 65536)
                    if chunk:
                        remaining -= len(chunk)
                        if remaining < 0:
                            process.kill()
                            raise Error(f"test output exceeds {profile.MAX_LOG} bytes for {command[0]}")
                        for destination in event.data:
                            destination.write(chunk)
                            destination.flush()
                    else:
                        ready.unregister(event.fileobj)
            return process.wait()


def run_binary(root, manifest, binary, logs, slot, show_output=False, subset=None, already_sampled=0):
    stdout = logs / f"{slot:03}.stdout.log"
    stderr = logs / f"{slot:03}.stderr.log"
    executable = workspace_path(root, binary["executable"])
    cwd, env = test_environment(root, manifest, binary)
    command = (executable, *profile.TIMING_FLAGS)
    env["RUSTC_BOOTSTRAP"] = "1"
    if subset is not None:
        if not subset:
            raise Error("cannot run an empty exact subset")
        command += ("--exact", *subset)
    if show_output:
        command += ("--show-output",)
    print(f"Running {binary['id']} ({len(binary['cases'])} listed cases)", flush=True)
    exit_code = stream_binary(command, cwd, env, stdout, stderr)
    if exit_code:
        if exit_code < 0:
            raise Error(f"{binary['id']} terminated by signal {-exit_code}; see {logs}")
        raise Error(f"{binary['id']} exited {exit_code}; see {logs}")
    outer = profile.timed_harness(profile.timing_log(stdout), binary["cases"], subset)
    key = binary["id"]

    def replay(trial, selected):
        names = [name.removeprefix(key + "::") for name in selected]
        repeat = logs / f"{slot:03}.{trial}.log"
        status = stream_binary((executable, *profile.TIMING_FLAGS, "--exact", *names),
                               cwd, env, repeat, repeat.with_suffix(".err"))
        if status:
            raise Error(f"confirmation of {selected} exited {status}")
        run = profile.timed_harness(profile.timing_log(repeat), binary["cases"], names)
        return {profile.case_key(key, item["name"]): item["observed_s"] for item in run["cases"]}

    times = {profile.case_key(key, case["name"]): case.get("observed_s") for case in outer["cases"]}
    result = {"id": key, "exit_code": exit_code, "outer": outer,
              "samples": profile.confirm(times, replay, already_sampled)}
    checked_results(binary, result, subset)
    return result


def run_binaries(root, manifest, binaries, logs, show_output=False, gateway=None):
    results = []
    sampled = 0
    for slot, binary in enumerate(binaries):
        subset = gateway if binary["id"] == GATEWAY_LIB else None
        result = run_binary(root, manifest, binary, logs, slot, show_output, subset, sampled)
        sampled += len(result["samples"])
        results.append(result)
    return results


def read_manifest(root, input_dir):
    path = input_dir / "manifest.json"
    manifest = profile.load_json(path)
    check_manifest(root, manifest)
    return manifest, profile.sha256(path)


def run(root, args):
    manifest, digest = read_manifest(root, args.input)
    if args.show_output and in_actions():
        raise Error("--show-output is reserved for local reproduction")
    if manifest["checkout"] != str(root) or manifest["venue"] != venue(root):
        raise Error("shard requires the builder's absolute checkout path, platform and Rust toolchain")
    if not 0 <= args.index < len(manifest["shards"]):
        raise Error(f"unknown shard index {args.index}")
    shard = manifest["shards"][args.index]
    path = args.input / f"shard-{args.index}.tar.zst"
    if profile.sha256(path) != shard["sha256"]:
        raise Error(f"archive checksum differs from the manifest: {path}")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    receipt = output / f"receipt-{args.index}.json"
    if receipt.exists():
        raise Error(f"receipt already exists: {receipt}")
    target = workspace_path(root, manifest["target_dir"])
    workspace_path(root, manifest["target_dir"] + "/tmp").mkdir(parents=True, exist_ok=True)
    records = {name: manifest["files"][name] for name in shard["files"]}
    binaries = [manifest["binaries"][key] for key in shard["binaries"]]
    with tempfile.TemporaryDirectory(prefix=".test-shard-", dir=target) as directory:
        staging = Path(directory)
        extract_archive(path, staging, records)
        install_inputs(root, staging, records, manifest["target_dir"])
    logs = output / f"shard-{args.index}-logs"
    logs.mkdir()
    results = run_binaries(root, manifest, binaries, logs, args.show_output, shard.get("gateway"))
    profile.write_json(receipt, {"manifest_sha256": digest, "identity": identity(root),
                                 "venue": manifest["venue"], "index": args.index, "results": results})


def doc_results(output, expected, filtered=False):
    targets = {}
    for key, name in expected.items():
        targets.setdefault(name, []).append(key)
    sections = re.split(r"(?m)^ +Doc-tests (\S+)\s*$", output)
    if Counter(sections[1::2]) != Counter(expected.values()):
        raise Error("doctest targets differ from the workspace inventory")
    results = {}
    for name, body in zip(sections[1::2], sections[2::2]):
        keys = targets[name]
        if len(keys) > 1:
            invocation = re.search(r"(?m)^ +Running `(.+)`$", body)
            args = shlex.split(invocation[1]) if invocation else []
            sources = [value for flag, value in zip(args, args[1:]) if flag == "--test"]
            keys = [key for key in keys if sources == [key.split(":", 3)[-1]]]
        if len(keys) != 1 or keys[0] in results:
            raise Error(f"ambiguous or duplicate doctest target: {name}")
        cases = {}
        for suite in profile.timed_suites(body):
            if suite["filtered"] and not filtered:
                raise Error(f"filtered doctest results for {name}")
            for case in suite["cases"]:
                if case["name"] in cases:
                    raise Error(f"duplicate doctest in {name}: {case['name']}")
                cases[case["name"]] = case.get("observed_s")
        results[keys[0]] = cases
    if not any(results.values()):
        raise Error("empty doctest group")
    return results


def cargo_times(command, log, parse, prefix):
    cases = parse(profile.timed_cargo(command, log))
    names = {profile.case_key(prefix + key, name): name for key, rows in cases.items() for name in rows}

    def replay(trial, selected):
        output = profile.timed_cargo(command, log.with_suffix(f".{trial}.log"), [names[key] for key in selected])
        return profile.flat_cases({prefix + key: rows for key, rows in parse(output, filtered=True).items()})

    samples = profile.confirm(profile.flat_cases({prefix + key: rows for key, rows in cases.items()}), replay)
    return cases, samples


def cargo_cases(output, filtered=False):
    parts = re.split(r"(?m)^ +(?:Running (?:unittests )?(.+?) \((.+)\)|Doc-tests (\S+)) *$", output)
    cases = {}
    for source, exe, doc, section in zip(parts[1::4], parts[2::4], parts[3::4], parts[4::4]):
        key = "doc:" + doc if doc else Path(exe).name.rsplit("-", 1)[0] + ":" + source
        if key in cases:
            raise Error(f"duplicate Cargo test target {key}")
        cases[key] = {}
        suites = profile.timed_suites(section)
        if source and len(suites) != 1:
            raise Error(f"expected exactly one timed libtest suite for {key}")
        for suite in suites:
            if suite["filtered"] and not filtered:
                raise Error(f"filtered Cargo test output in {key}")
            for case in suite["cases"]:
                if case["name"] in cases[key]:
                    raise Error(f"duplicate case in {key}: {case['name']}")
                cases[key][case["name"]] = case.get("observed_s")
    if not cases:
        raise Error("missing Cargo test output")
    return cases


def cargo_group(root, args):
    args.output.mkdir(exist_ok=True, parents=True)
    log = args.output / f"{args.group}.log"
    cases, samples = cargo_times(args.command, log, cargo_cases, args.group + ":")
    result = profile.measurement(identity(root), venue(root), cases, args.command, samples)
    profile.write_json(args.output / f"{args.group}.json", {args.group: result})


def run_group(root, args):
    output = profile.prepare_output(args.output)
    metadata = workspace(root)
    receipt = {"identity": identity(root), "group": args.group, "venue": venue(root)}
    if args.group == "docs":
        targets = group_plan(root, metadata)["docs"]
        command = ("cargo", "test", *DOC_SELECTION)
        if len(set(targets.values())) != len(targets):
            command += ("--verbose",)

        def parse(text, filtered=False):
            return doc_results(text, targets, filtered)

        receipt["docs"], receipt["samples"] = cargo_times(command, output / "docs.log", parse, "doc:")
    else:
        manifest, _, _ = compile_group(root, output, metadata, args.group)
        binaries = manifest["binaries"]
        receipt["cases"] = {key: binary["cases"] for key, binary in binaries.items()}
        receipt["results"] = run_binaries(root, manifest, binaries.values(), output)
    profile.write_json(output / f"group-{args.group}.json", receipt)


def verify_groups(directory, current, groups, counts):
    expected = {directory / f"group-{name}.json" for name in groups}
    if set(directory.glob("group-*.json")) != expected:
        raise Error("receipt set differs from the selected Cargo groups")
    for group, targets in groups.items():
        receipt = profile.load_json(directory / f"group-{group}.json")
        if receipt["group"] != group or not same_run(receipt["identity"], current):
            raise Error(f"wrong run or group in receipt for {group}")
        if group == "docs":
            docs = receipt["docs"]
            if docs.keys() != targets.keys() or not any(docs.values()):
                raise Error("empty or incomplete doctest receipt")
            for cases in docs.values():
                for name, seconds in cases.items():
                    if seconds is not None:
                        profile.duration(seconds, name)
                    counts["ignored" if seconds is None else "passed"] += 1
            continue
        cases = receipt["cases"]
        if (cases.keys() != targets.keys() or not any(cases.values())
                or [r["id"] for r in receipt["results"]] != sorted(targets)):
            raise Error(f"empty, missing, duplicate or unassigned test program in {group}")
        for result in receipt["results"]:
            key = result["id"]
            binary = {"id": key, "cases": cases[key]}
            check_cases(key, binary)
            checked_results(binary, result)
            counts.update({field: result["outer"][field] for field in profile.COUNTS})


def measurement(receipt, results=None):
    if "docs" in receipt:
        return profile.measurement(receipt["identity"], receipt["venue"], receipt["docs"],
                                   DOC_SELECTION, receipt["samples"])
    results = receipt["results"] if results is None else results
    samples = {key: values for item in results for key, values in item.get("samples", {}).items()}
    cases = {item["id"]: {case["name"]: case.get("observed_s") for case in item["outer"]["cases"]}
             for item in results}
    return profile.measurement(receipt["identity"], receipt["venue"], cases, profile.SELECTION, samples)


def verify(root, args):
    manifest, digest = read_manifest(root, args.input)
    expected = {args.input / f"receipt-{index}.json" for index in range(len(manifest["shards"]))}
    if set(args.input.glob("receipt-*.json")) != expected:
        raise Error("receipt set differs from the manifest shard partition")
    counts = Counter()
    measurements = {}
    total = len(manifest["binaries"])
    if args.groups:
        groups = group_plan(root, workspace(root))
        if (manifest["binaries"].keys() != groups.pop("libraries").keys()
                or "gateway" not in manifest["shards"][0]):
            raise Error("library manifest differs from the workspace inventory")
        verify_groups(args.input, identity(root), groups, counts)
        total += sum(len(group) for group in groups.values())
    elif "gateway" in manifest["shards"][0]:
        raise Error("library shards require the other Cargo groups")
    elif args.timings:
        groups = {"docs": group_plan(root, workspace(root))["docs"]}
        verify_groups(args.input, identity(root), groups, counts)
    if args.timings:
        for group in groups:
            receipt = profile.load_json(args.input / f"group-{group}.json")
            measurements[group] = measurement(receipt)
    if "builder" in manifest:
        if args.timings:
            measurements["builder"] = measurement(manifest, [manifest["builder"]])
        counts.update({key: manifest["builder"]["outer"][key] for key in profile.COUNTS})
    for index, shard in enumerate(manifest["shards"]):
        receipt = profile.load_json(args.input / f"receipt-{index}.json")
        if (not same_run(manifest["identity"], receipt["identity"])
                or not same_run(receipt["identity"], identity(root)) or receipt["manifest_sha256"] != digest
                or receipt["index"] != index):
            raise Error(f"receipt does not match this manifest and shard: {index}")
        if [item["id"] for item in receipt["results"]] != shard["binaries"]:
            raise Error(f"receipt has a missing, extra or unassigned binary: {index}")
        for result in receipt["results"]:
            key = result["id"]
            subset = shard.get("gateway") if key == GATEWAY_LIB else None
            checked_results(manifest["binaries"][key], result, subset)
            counts.update({field: result["outer"][field] for field in profile.COUNTS})
        if args.timings:
            measurements[f"shard-{index}"] = measurement(receipt)
    if args.timings:
        profile.write_json(args.timings, measurements)
    print(f"Verified {total} targets including {len(manifest['shards'])} shards, "
          f"{counts['passed']} passed, {counts['ignored']} ignored, {counts['measured']} measured.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    phases = parser.add_subparsers(required=True)
    cargo_args = phases.add_parser("cargo")
    cargo_args.set_defaults(handler=cargo_group)
    cargo_args.add_argument("--group", required=True)
    cargo_args.add_argument("--output", type=Path, required=True)
    cargo_args.add_argument("command", nargs=argparse.REMAINDER)
    build_args = phases.add_parser("build")
    build_args.set_defaults(handler=build)
    build_args.add_argument("--count", type=profile.positive, required=True)
    build_args.add_argument("--output", type=Path, required=True)
    build_args.add_argument("--libraries", action="store_true")
    build_args.add_argument("--messages", type=Path, help="read a completed local Cargo JSONL build")
    build_args.add_argument("--binary", action="append", help="select a whole binary from --messages by ID")
    run_args = phases.add_parser("run")
    run_args.set_defaults(handler=run)
    run_args.add_argument("--input", type=Path, required=True)
    run_args.add_argument("--index", type=int, required=True)
    run_args.add_argument("--output", type=Path, required=True)
    run_args.add_argument("--show-output", action="store_true", help="show captured libtest output locally")
    group_args = phases.add_parser("group")
    group_args.set_defaults(handler=run_group)
    group_args.add_argument("--group", required=True, choices=["gateway", *INTEGRATIONS, "docs"])
    group_args.add_argument("--output", type=Path, required=True)
    verify_args = phases.add_parser("verify")
    verify_args.add_argument("--timings", type=Path)
    verify_args.add_argument("--groups", action="store_true")
    verify_args.set_defaults(handler=verify)
    verify_args.add_argument("--input", type=Path, required=True)
    args = parser.parse_args()
    try:
        args.handler(Path.cwd().resolve(), args)
    except (Error, OSError, ValueError, KeyError, TypeError, tarfile.TarError,
            subprocess.CalledProcessError) as error:
        print(f"shard-tests: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
