#!/usr/bin/env python3
"""Build once and run complete Cargo libtest executables on separate workers."""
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
VERSION = 2
GATEWAY = "dekopon-gatewayd:test:gateway:crates/dekopon-gatewayd/tests/gateway.rs"
IDENTITY_VARS = ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")
BUFFER = 1024 * 1024
PKG_FIELDS = ("name", "version", "description", "homepage", "repository", "license",
              "license_file", "readme", "rust_version")


def identity(root):
    revision = profile.command_output(("git", "rev-parse", "HEAD"), root).strip()
    if os.environ.get("GITHUB_SHA", revision) != revision:
        raise Error("checkout HEAD differs from GITHUB_SHA")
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
        raise Error("binary weights must be finite, nonnegative seconds")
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
    return {"os": platform.system(), "arch": platform.machine(), "rustc": rustc_output(root, "-vV")}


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
        # Cargo runs tests from deps and examples, with the profile directory on the loader path.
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
    outer, nested = profile.parse_harness(output, binary["cases"])
    result = {"id": binary["id"], "exit_code": 0, "outer": outer, "nested": nested}
    checked_results(binary, result)
    return result


def run_native(root, binary, fixtures):
    # Keep the timing-sensitive gateway harness in Cargo's original build tree.
    # Its results go in the authenticated manifest before any shards are released.
    command = ("cargo", "test", "--workspace", "--all-features", "--locked",
               "--test", "gateway", "--message-format=json-render-diagnostics")
    print(" ".join(command), flush=True)
    env = {**os.environ, **{key: str(root / name) for key, name in fixtures.items()}}
    process = subprocess.run(command, cwd=root, env=env, stdout=subprocess.PIPE)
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


@contextmanager
def measure_phase(name):
    if os.environ.get("MEASURE_CACHE_PHASES") != "true":
        yield
        return
    started = time.monotonic()
    try:
        yield
    finally:
        try:
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                print(f"{name}_seconds={time.monotonic() - started:.3f}", file=output)
        except (KeyError, OSError) as error:
            print(f"Cache phase unavailable: {type(error).__name__}", file=sys.stderr)


def build(root, args):
    if in_actions() and args.messages:
        raise Error("workflows must build their own Cargo test executables")
    if args.binary and not args.messages:
        raise Error("--binary requires --messages for a local prebuilt reproduction")
    output = profile.prepare_output(args.output)
    metadata = json.loads(profile.command_output(
        ("cargo", "metadata", "--format-version", "1", "--no-deps", "--all-features", "--locked"), root))
    if Path(metadata["workspace_root"]).resolve() != root:
        raise Error(f"run from the Cargo workspace root: {metadata['workspace_root']}")
    source = args.messages
    if source is None:
        source = output / "cargo-artifacts.jsonl"
        with source.open("xb") as stream:
            command = (*profile.TEST_COMMAND, "--no-run", "--message-format=json-render-diagnostics")
            print(" ".join(command), flush=True)
            with measure_phase("compile"):
                subprocess.run(command, cwd=root, stdout=stream, check=True)
    with source.open(encoding="utf-8") as stream:
        messages = [json.loads(line) for line in stream if line.startswith("{")]
    if [event.get("success") for event in messages if event.get("reason") == "build-finished"] != [True]:
        raise Error("Cargo messages must contain one successful build-finished event")
    entries, broker = profile.workspace_artifacts(metadata, messages, root,
                                                  require_examples=not args.binary)
    binaries = {item["id"]: item for item in entries}
    if args.binary:
        if len(args.binary) != len(set(args.binary)) or not set(args.binary) <= binaries.keys():
            raise Error("duplicate or missing requested binary in the Cargo inventory")
        binaries = {key: binaries[key] for key in args.binary}
    target_dir, helpers, loader_dirs, dynamic, package_env = cargo_runtime(root, metadata, messages,
                                                                        binaries.values())
    fixture_env, fixtures = fixture_paths(root, broker, bool(args.binary))
    fixtures.update(files_from_git(root, "examples/providers/*.wasm"))
    manifest = {"version": VERSION, "identity": identity(root), "checkout": str(root),
                "venue": venue(root), "selection": list(profile.SELECTION), "partial": bool(args.binary),
                "target_dir": target_dir, "rust_lib": rustc_output(root, "--print", "target-libdir"),
                "package_env": package_env, "fixture_env": fixture_env, "loader_dirs": loader_dirs,
                "binaries": binaries, "shards": [], "files": {}}
    for binary in binaries.values():
        binary["cases"] = list_binary(root, manifest, binary)

    weights = profile.load_json(Path(__file__).with_name("shard-weights.json"))
    assigned_to_builder = set()
    if not manifest["partial"]:
        if GATEWAY not in binaries:
            raise Error("missing native gateway test target in the Cargo inventory")
        gateway = binaries[GATEWAY]
        path = gateway["executable"]
        manifest["files"][path] = record(workspace_path(root, path))
        with measure_phase("gateway"):
            manifest["builder"] = run_native(root, gateway, fixture_env)
        file_matches(workspace_path(root, path), manifest["files"][path])
        assigned_to_builder.add(GATEWAY)
    groups = partition(binaries.keys() - assigned_to_builder, args.count, weights)
    shared = fixtures | loader_files(root, loader_dirs) | dynamic
    for index, assigned in enumerate(groups):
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
    if manifest["partial"]:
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
        if len({case["name"] for case in binary["cases"]}) != len(binary["cases"]):
            raise Error(f"duplicate libtest case in {key}")
        if any(case["kind"] not in {"test", "benchmark"} or type(case["ignored"]) is not bool
               for case in binary["cases"]):
            raise Error(f"invalid libtest case in {key}")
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


def checked_results(binary, result):
    if result["id"] != binary["id"] or result["exit_code"] != 0:
        raise Error(f"unsuccessful or mismatched execution for {binary['id']}")
    cases = {case["name"]: case for case in binary["cases"]}
    outer = result["outer"]
    observed = {case["name"] for case in outer["cases"]}
    if observed != cases.keys() or outer["filtered"] != 0:
        raise Error(f"execution does not match the complete libtest roster for {binary['id']}")
    for scope in (outer, *result["nested"]):
        seen = set()
        totals = Counter(case["status"] for case in scope["cases"])
        if (scope["status"] != "ok" or scope["failed"] != 0
                or scope["running"] != len(scope["cases"])
                or scope["running"] + scope["filtered"] != len(cases)
                or any(totals[key] != scope[key] for key in profile.COUNTS[:-1])):
            raise Error(f"libtest summary or nested execution failed for {binary['id']}")
        for outcome in scope["cases"]:
            name = outcome["name"]
            if name not in cases or name in seen:
                raise Error(f"unexpected or duplicate libtest case for {binary['id']}: {name}")
            seen.add(name)
            case = cases[name]
            expected = "ignored" if case["ignored"] else "measured" if case["kind"] == "benchmark" else "passed"
            if outcome["status"] != expected:
                raise Error(f"unexpected libtest outcome for {binary['id']}: {name}")


def stream_binary(command, cwd, env, stdout_file, stderr_file):
    with stdout_file.open("xb") as stdout_log, stderr_file.open("xb") as stderr_log:
        with subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as process, selectors.DefaultSelector() as ready:
            ready.register(process.stdout, selectors.EVENT_READ, (stdout_log, sys.stdout.buffer))
            ready.register(process.stderr, selectors.EVENT_READ, (stderr_log, sys.stderr.buffer))
            while ready.get_map():
                for event, _ in ready.select():
                    chunk = os.read(event.fd, 65536)
                    if chunk:
                        for destination in event.data:
                            destination.write(chunk)
                            destination.flush()
                    else:
                        ready.unregister(event.fileobj)
            return process.wait()


def run_binary(root, manifest, binary, logs, slot, show_output):
    stdout = logs / f"{slot:03}.stdout.log"
    stderr = logs / f"{slot:03}.stderr.log"
    executable = workspace_path(root, binary["executable"])
    cwd, env = test_environment(root, manifest, binary)
    command = (executable,)
    if show_output:
        command += ("--show-output",)
    print(f"Running {binary['id']} ({len(binary['cases'])} listed cases)", flush=True)
    exit_code = stream_binary(command, cwd, env, stdout, stderr)
    if exit_code:
        if exit_code < 0:
            raise Error(f"{binary['id']} terminated by signal {-exit_code}; see {logs}")
        raise Error(f"{binary['id']} exited {exit_code}; see {logs}")
    outer, nested = profile.parse_harness(stdout.read_bytes(), binary["cases"])
    result = {"id": binary["id"], "exit_code": exit_code, "outer": outer, "nested": nested}
    checked_results(binary, result)
    return result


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
    results = [run_binary(root, manifest, item, logs, slot, args.show_output)
               for slot, item in enumerate(binaries)]
    profile.write_json(receipt, {"manifest_sha256": digest, "identity": manifest["identity"],
                                 "index": args.index, "results": results})


# These Linux tests re-execute a filtered libtest child. The parent roster alone
# cannot distinguish a successful child from a child that never ran.
LINUX_CHILDREN = {
    "dekopon-broker-protocol:lib:dekopon_broker_protocol:crates/dekopon-broker-protocol/src/lib.rs": [
        "tests::asset_descriptors::a_truncated_descriptor_receive_is_refused_and_leaves_none_open",
        "tests::asset_descriptors::rejected_frames_close_every_received_descriptor",
        "tests::asset_descriptors::sixteen_descriptors_are_refused_and_every_one_is_closed",
    ],
    "dekopon-brokerd:test:integration:crates/dekopon-brokerd/tests/integration/main.rs": ["ipc_process::ipc_process_boundary"] * 3,
    "dekopon-gatewayd:lib:dekopon_gatewayd:crates/dekopon-gatewayd/src/lib.rs": [
        "tests::anthropic::configured_anthropic_chat_meters_the_tool_and_answer_and_caches_replayed_history",
        "tests::bedrock::configured_bedrock_agent_uses_a_tool_and_settles_both_calls_with_either_auth_method",
    ],
    "dekopon-model-auth:test:store:crates/dekopon-model-auth/tests/store.rs": [
        "refresh_respects_login_and_logout_in_another_process",
    ],
    "dekopon-shell:test:jq:crates/dekopon-shell/tests/jq.rs": ["a_jq_worker_starts_with_an_empty_environment"],
    "dekopon-telemetry:lib:dekopon_telemetry:crates/dekopon-telemetry/src/lib.rs": ["install::log_file::tests::a_partial_write_before_an_error_counts_toward_the_ceiling"],
}


def check_children(observed):
    if observed != LINUX_CHILDREN:
        changed = sorted(k for k in LINUX_CHILDREN.keys() | observed.keys()
                         if LINUX_CHILDREN.get(k) != observed.get(k))
        raise Error(f"missing or unexpected nested Linux test executions: {changed}")


def verify(root, args):
    manifest, digest = read_manifest(root, args.input)
    expected = {args.input / f"receipt-{index}.json" for index in range(len(manifest["shards"]))}
    if set(args.input.glob("receipt-*.json")) != expected:
        raise Error("receipt set differs from the manifest shard partition")
    counts = Counter()
    children = {}
    results = [manifest["builder"]] if "builder" in manifest else []
    for index, shard in enumerate(manifest["shards"]):
        receipt = profile.load_json(args.input / f"receipt-{index}.json")
        if (receipt["identity"] != manifest["identity"] or receipt["manifest_sha256"] != digest
                or receipt["index"] != index):
            raise Error(f"receipt does not match this manifest and shard: {index}")
        if [item["id"] for item in receipt["results"]] != shard["binaries"]:
            raise Error(f"receipt has a missing, extra or unassigned binary: {index}")
        results.extend(receipt["results"])
    for result in results:
        checked_results(manifest["binaries"][result["id"]], result)
        counts.update({key: result["outer"][key] for key in profile.COUNTS})
        counts["nested"] += len(result["nested"])
        counts["nested passed"] += sum(scope["passed"] for scope in result["nested"])
        if result["nested"]:
            children[result["id"]] = sorted(case["name"] for scope in result["nested"]
                                             for case in scope["cases"])
    if in_actions():
        if counts["nested"] != sum(map(len, LINUX_CHILDREN.values())):
            raise Error("nested harness count differs from the Linux workspace")
        check_children(children)
    print(f"Verified {len(manifest['binaries'])} binaries across {len(manifest['shards'])} shards, "
          f"{counts['passed']} passed, {counts['ignored']} ignored, {counts['measured']} measured, "
          f"{counts['nested']} nested harnesses with {counts['nested passed']} passed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    phases = parser.add_subparsers(required=True)
    build_args = phases.add_parser("build")
    build_args.set_defaults(handler=build)
    build_args.add_argument("--count", type=profile.positive, required=True)
    build_args.add_argument("--output", type=Path, required=True)
    build_args.add_argument("--messages", type=Path, help="read a completed local Cargo JSONL build")
    build_args.add_argument("--binary", action="append", help="select a whole binary from --messages by ID")
    run_args = phases.add_parser("run")
    run_args.set_defaults(handler=run)
    run_args.add_argument("--input", type=Path, required=True)
    run_args.add_argument("--index", type=int, required=True)
    run_args.add_argument("--output", type=Path, required=True)
    run_args.add_argument("--show-output", action="store_true", help="show captured libtest output locally")
    verify_args = phases.add_parser("verify")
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
