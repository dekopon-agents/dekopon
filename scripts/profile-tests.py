#!/usr/bin/env python3
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time


SCHEMA_VERSION = 1
SELECTION = ("--workspace", "--all-features", "--locked", "--lib", "--bins", "--tests")
TEST_COMMAND = ("cargo", "test", *SELECTION, "--color", "never")
FIXTURE_ENV = {
    "DEKOPON_TEST_BROKERD": None,
    "DEKOPON_TEST_PROBE_WASM": "examples/providers/cli-probe-provider.wasm",
    "DEKOPON_TEST_ASSET_WASM": "examples/providers/http-probe-provider.wasm",
}
EXTERNAL_FIXTURES = {"follow", "gh"}
BUILT_FIXTURES = {f"examples/providers/{name}-provider.wasm" for name in ("gateway-actions", "gateway-control")}
FETCH_COMMAND = "ci/fetch-external-provider-components.sh examples/providers"
PROFILE_ENV = (
    "RUST_TEST_THREADS", "RUSTUP_TOOLCHAIN", "RUSTC", "RUSTC_WRAPPER",
    "RUSTC_WORKSPACE_WRAPPER", "RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS",
    "CARGO_BUILD_TARGET", "CARGO_TARGET_DIR", "RUST_TEST_NOCAPTURE",
    "RUST_TEST_SHUFFLE", "RUST_TEST_SHUFFLE_SEED",
)
KINDS = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}
RUNNING = re.compile(r"running (\d+) tests?")
RESULT = re.compile(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
    r"(\d+) measured; (\d+) filtered out; finished in (\d+\.\d+)s"
)
OUTCOME = r"(ok|FAILED|ignored(?:, .*)?|bench: .*)"
CASE_PREFIX = r"test (.+?)(?: - should panic)? \.\.\. "
CASE_RESULT = re.compile(CASE_PREFIX + OUTCOME)
CASE_START = re.compile(CASE_PREFIX)
CASE_END = re.compile(OUTCOME)
COUNTS = ("passed", "failed", "ignored", "measured", "filtered")
CASE_STATUS = {"ok": "passed", "FAILED": "failed", "ignored": "ignored", "bench": "measured"}


class ProfileError(Exception):
    pass


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, data):
    with path.open("x", encoding="utf-8") as file:
        json.dump(data, file, indent=2, allow_nan=False)
        file.write("\n")


def read_text(path):
    return path.read_text(encoding="utf-8", errors="replace")


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def command_output(command, root):
    process = subprocess.run(command, cwd=root, text=True, capture_output=True)
    if process.returncode:
        raise ProfileError(f"{' '.join(command)} exited {process.returncode}: {process.stderr.strip()}")
    return process.stdout


def prepare_output(path):
    path = path.resolve()
    path.mkdir(parents=True, exist_ok=True)
    if any(path.iterdir()):
        raise ProfileError(f"output directory already contains files: {path}")
    return path


def run_logged(command, cwd, stdout_path, stderr_path, env=None):
    with stdout_path.open("xb") as stdout, stderr_path.open("xb") as stderr:
        started = time.perf_counter()
        process = subprocess.run(command, cwd=cwd, env=env, stdout=stdout, stderr=stderr)
        elapsed = time.perf_counter() - started
    return {"exit_code": process.returncode, "wall_s": elapsed}


TIMING_FLAGS = ("-Z", "unstable-options", "--format", "json", "--report-time")
MAX_LOG = 32 * 1024 * 1024


def timing_log(path):
    if path.stat().st_size > MAX_LOG:
        raise ProfileError(f"libtest output exceeds {MAX_LOG} bytes: {path}")
    return read_text(path)


def duration(value, name):
    if type(value) not in (int, float) or not 0 <= value <= 3600:
        raise ProfileError(f"missing or invalid exec_time for {name}")
    return value


def timed_suites(output):
    suites = []
    current = None
    for line in output.splitlines():
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except ValueError as error:
            if '"type"' in line:
                raise ProfileError(f"malformed libtest timing: {error}") from error
            continue
        if not isinstance(event, dict) or event.get("type") not in ("suite", "test"):
            continue
        status = event["event"]
        if event["type"] == "suite" and status == "started":
            if current is not None:
                raise ProfileError("second libtest start before summary")
            current = {"running": event["test_count"], "cases": []}
            pending = set()
            seen = set()
        elif current is None:
            raise ProfileError("libtest event outside a suite")
        elif event["type"] == "test":
            name = event["name"]
            if status == "started":
                if not isinstance(name, str) or not name or len(name) > 1024 or name in seen or len(seen) >= 20000:
                    raise ProfileError(f"invalid or duplicate test: {name!r}")
                pending.add(name)
                seen.add(name)
            elif status != "timeout":
                if name not in pending or status not in ("ok", "ignored", "failed"):
                    raise ProfileError(f"unexpected test outcome for {name}: {status}")
                pending.remove(name)
                row = {"name": name, "status": "passed" if status == "ok" else status}
                if status != "ignored":
                    row["observed_s"] = duration(event.get("exec_time"), name)
                current["cases"].append(row)
        else:
            counts = Counter(case["status"] for case in current["cases"])
            if (pending or len(seen) != current["running"] or status != "ok"
                    or any(counts[key] != event[key] for key in COUNTS[:-1])):
                raise ProfileError("incomplete or failed timed libtest suite")
            current.update({key: event[key] for key in COUNTS[:-1]}, status=status,
                           filtered=event["filtered_out"], harness_s=duration(event.get("exec_time"), "suite"))
            suites.append(current)
            current = None
    if current is not None or not suites:
        raise ProfileError("missing or incomplete timed libtest summary")
    return suites


def timed_harness(output, cases, subset=None):
    suites = timed_suites(output)
    if len(suites) != 1:
        raise ProfileError("expected exactly one timed libtest suite")
    suite = suites[0]
    selected = set(subset) if subset is not None else {case["name"] for case in cases}
    observed = {case["name"]: case["status"] == "ignored" for case in suite["cases"]}
    if (observed.keys() != selected or suite["filtered"] != len(cases) - len(selected)
            or observed != {case["name"]: case["ignored"] for case in cases if case["name"] in selected}):
        raise ProfileError("timed libtest outcomes differ from the selected roster")
    return suite


CARGO_RUNNER = ('--config', 'target."cfg(all())".runner=["env","RUSTC_BOOTSTRAP=1"]')


def bounded_output(command, cwd, env, log=None):
    stderr = subprocess.STDOUT if log else None
    with subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=stderr) as process:
        output = bytearray()
        while chunk := process.stdout.read1(65536):
            if len(output) + len(chunk) > MAX_LOG:
                process.kill()
                raise ProfileError(f"test output exceeds {MAX_LOG} bytes for {command[0]}")
            output.extend(chunk)
            if log:
                log.write(chunk)
                sys.stdout.buffer.write(chunk)
                sys.stdout.buffer.flush()
        return subprocess.CompletedProcess(command, process.wait(), output)


def timed_cargo(command, log, names=()):
    flags = ("--exact", *names) if names else ()
    rustdoc = str(Path(__file__).with_name("timed-rustdoc.sh").resolve())
    with log.open("xb") as stream:
        # Cargo drops pre-subcommand configuration when another --config follows the subcommand.
        invocation = (command[0], *CARGO_RUNNER, *command[1:], "--color", "never", "--", *TIMING_FLAGS, *flags)
        process = bounded_output(invocation, Path.cwd(), dict(os.environ, RUSTDOC=rustdoc), stream)
    process.check_returncode()
    return process.stdout.decode(errors="replace")


def confirm(cases, rerun, already_sampled=0):
    policy = os.environ.get("TEST_BUDGET")
    if not policy:
        return {}
    budget = json.loads(policy)
    suspects = {name: [] for name, seconds in cases.items()
                if seconds is not None and seconds > budget["tests"].get(name, budget["test_seconds"])}
    if not suspects:
        return {}
    if already_sampled + len(suspects) > 16:
        raise ProfileError("more than 16 suspect tests in one group, split the change to confirm")
    for trial in range(5):
        times = rerun(trial, sorted(suspects))
        if times.keys() != suspects.keys():
            raise ProfileError(f"confirmation {trial + 1} did not return exactly {sorted(suspects)}")
        for key, seconds in times.items():
            suspects[key].append(duration(seconds, key))
    return suspects


def case_key(target, name):
    return f"{target}::{name}"


def flat_cases(cases):
    return {case_key(target, name): value for target, rows in cases.items() for name, value in rows.items()}


def measurement(identity, venue, cases, selection, samples):
    roster = sorted((key, name, value is None) for key, rows in cases.items() for name, value in rows.items())
    lock = Path("examples/providers/Cargo.lock") if "--manifest-path" in selection else Path("Cargo.lock")
    return {"identity": identity, "venue": venue, "selection": list(selection), "lock": sha256(lock),
            "event": os.environ.get("GITHUB_EVENT_NAME"), "head": os.environ.get("SOURCE_HEAD"),
            "base": os.environ.get("SOURCE_BASE"), "cases": cases, "samples": samples,
            "roster": hashlib.sha256(json.dumps(roster).encode()).hexdigest()}


def target_identity(root, package, target):
    kinds = set(target["kind"])
    kind = "lib" if kinds and kinds <= KINDS else "+".join(sorted(kinds))
    source = Path(target["src_path"]).relative_to(root).as_posix()
    return f'{package["name"]}:{kind}:{target["name"]}:{source}', kind, source


def workspace_artifacts(metadata, messages, root, *, require_examples=True):
    members = set(metadata["workspace_members"])
    packages = {package["id"]: package for package in metadata["packages"] if package["id"] in members}
    binaries = {}
    executable_paths = set()
    broker = None
    for message in messages:
        if message.get("reason") != "compiler-artifact" or not message.get("executable"):
            continue
        package = packages.get(message["package_id"])
        if package is None:
            continue
        target = message["target"]
        executable = str(Path(message["executable"]).resolve())
        if not message["profile"]["test"]:
            if package["name"] == "dekopon-brokerd" and target["name"] == "dekopon-brokerd":
                if broker is not None and executable != broker:
                    raise ProfileError("multiple Cargo artifacts for the broker fixture")
                broker = executable
            continue
        binary_id, kind, source = target_identity(root, package, target)
        cwd = Path(package["manifest_path"]).parent.relative_to(root).as_posix()
        if binary_id in binaries or executable in executable_paths:
            raise ProfileError(f"duplicate Cargo test artifact: {binary_id} ({executable})")
        binaries[binary_id] = {
            "id": binary_id, "package": package["name"], "kind": kind, "target": target["name"],
            "source": source, "cwd": cwd, "executable": executable, "features": sorted(message["features"]),
            "build_profile": message["profile"],
        }
        executable_paths.add(executable)

    examples = {
        (package["name"], target["name"])
        for package in packages.values()
        for target in package["targets"]
        if target["kind"] == ["example"] and target["test"]
    }
    missing_examples = examples - {(item["package"], item["target"]) for item in binaries.values()
                                   if item["kind"] == "example"}
    if require_examples and missing_examples:
        raise ProfileError(f"Cargo omitted tested examples: {sorted(missing_examples)}")
    if not binaries:
        raise ProfileError("Cargo emitted no workspace test executables")
    return sorted(binaries.values(), key=lambda entry: entry["id"]), broker


def discover(root, output):
    metadata = json.loads(command_output(("cargo", "metadata", "--format-version", "1",
                                          "--no-deps", "--all-features", "--locked"), root))
    if Path(metadata["workspace_root"]).resolve() != root:
        raise ProfileError(f"run from the Cargo workspace root: {metadata['workspace_root']}")
    build = run_logged((*TEST_COMMAND, "--no-run", "--message-format=json-render-diagnostics"),
                       root, output / "cargo-artifacts.jsonl", output / "cargo-build.stderr.log")
    if build["exit_code"]:
        raise ProfileError(f"Cargo test build exited {build['exit_code']}; see {output / 'cargo-build.stderr.log'}")
    messages = (json.loads(line) for line in read_text(output / "cargo-artifacts.jsonl").splitlines()
                if line.startswith("{"))
    binaries, broker = workspace_artifacts(metadata, messages, root)
    return binaries, broker, build


def fixtures(root, broker):
    records = {}
    errors = []

    def check(label, path, expected_digest=None, executable=False):
        if path is None or not path.is_file():
            errors.append(f"{label}: missing {path or 'Cargo broker executable'}")
            records[label] = {"path": str(path) if path else None, "ready": False}
            return None
        digest = sha256(path)
        ready = digest == expected_digest if expected_digest else True
        if executable:
            ready &= os.access(path, os.X_OK)
        elif path.suffix == ".wasm":
            with path.open("rb") as handle:
                ready &= handle.read(8) == b"\x00asm\x0d\x00\x01\x00"
        records[label] = {"path": str(path), "sha256": digest, "ready": ready}
        if expected_digest:
            records[label]["expected_sha256"] = expected_digest
        if not ready:
            errors.append(f"{label}: file does not match the expected fixture: {path}")
        return digest

    env = os.environ.copy()
    expected_broker = Path(broker) if broker else None
    for key, default in FIXTURE_ENV.items():
        value = env.get(key)
        path = (root / value).resolve() if value else (root / default).resolve() if default else expected_broker
        if path:
            env[key] = str(path)
        expected = None
        if key == "DEKOPON_TEST_BROKERD" and path != expected_broker:
            if expected_broker and expected_broker.is_file():
                expected = sha256(expected_broker)
            else:
                errors.append(f"{key}: Cargo did not identify an executable to verify the override")
        elif default and path != (root / default).resolve():
            expected = sha256(root / default)
        check(key, path, expected, executable=key == "DEKOPON_TEST_BROKERD")

    fetch_script = root / "ci/fetch-external-provider-components.sh"
    pins = re.findall(r"^\s+asset=([\w-]+-provider\.wasm)\n"
                      r"\s+release=\S+\n\s+expected_sha=([0-9a-f]{64})$",
                      read_text(fetch_script), re.MULTILINE)
    expected_assets = {f"{provider}-provider.wasm" for provider in EXTERNAL_FIXTURES}
    if len(pins) != len(expected_assets) or {asset for asset, _ in pins} != expected_assets:
        raise ProfileError(f"expected one digest for every CI provider fixture in {fetch_script}")
    checked = len(errors)
    for asset, pin in pins:
        check(asset, root / "examples/providers" / asset, pin)
    for name in sorted(BUILT_FIXTURES):
        check(Path(name).name, root / name)
    if len(errors) > checked:
        errors.append(f"run {FETCH_COMMAND}")

    bash_path = shutil.which("bash")
    bash = None
    if bash_path:
        version = subprocess.run([bash_path, "--noprofile", "--norc", "-c",
                                  'printf "%s" "$BASH_VERSION"'], cwd=root,
                                 text=True, capture_output=True)
        if version.returncode == 0:
            bash = version.stdout
    records["bash"] = {"path": str(Path(bash_path).resolve()) if bash_path else None,
                       "version": bash, "ready": bool(bash and bash.startswith("5.2."))}
    if not records["bash"]["ready"]:
        errors.append(f"Bash 5.2 must be first on PATH (found {bash or 'no working Bash'})")
    return {"ready": not errors, "files": records, "errors": errors}, env


def profile_environment(environ):
    env = {key: environ.get(key) for key in PROFILE_ENV}
    env.update({key: value for key, value in environ.items() if key.startswith("CARGO_PROFILE_")})
    return env


def provenance(root):
    rustc = command_output(("rustc", "--version", "--verbose"), root)
    release = next((line.removeprefix("release: ") for line in rustc.splitlines() if line.startswith("release: ")), None)
    host = next((line.removeprefix("host: ") for line in rustc.splitlines() if line.startswith("host: ")), None)
    channel = re.search(r'^channel\s*=\s*"([^"]+)"', read_text(root / "rust-toolchain.toml"), re.MULTILINE)
    if not host or not channel or release != channel[1]:
        raise ProfileError(f"expected the pinned Rust toolchain; got {rustc.splitlines()[0]}")
    return {
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "revision": command_output(("git", "rev-parse", "HEAD"), root).strip(),
        "git_status": command_output(("git", "status", "--porcelain", "--untracked-files=normal"), root).splitlines(),
        "host": host, "os": platform.system(), "os_release": platform.release(),
        "architecture": platform.machine(), "cpu_count": os.cpu_count(),
        "rustc": rustc.strip(), "cargo": command_output(("cargo", "--version"), root).strip(),
        "selection": list(SELECTION),
        "lock_sha256": sha256(root / "Cargo.lock"),
        "environment": profile_environment(os.environ),
    }


def list_cases(output):
    entries = {}
    total = None
    for line in output.splitlines():
        if not line:
            continue
        counts = re.fullmatch(r"(\d+) tests?, (\d+) benchmarks?", line)
        if counts and total is None:
            total = (int(counts[1]), int(counts[2]))
            continue
        name, delimiter, kind = line.rpartition(": ")
        if total is not None or not delimiter or not name or kind not in {"test", "benchmark"} or name in entries:
            raise ProfileError(f"unexpected or duplicate libtest listing line: {line!r}")
        entries[name] = kind
    kinds = Counter(entries.values())
    if total != (kinds["test"], kinds["benchmark"]):
        raise ProfileError("libtest listing counts disagree with listed case names")
    return entries


def parse_harness(output, cases, selected_name=None, *, subset=None):
    if selected_name is not None:
        subset = {selected_name}
    elif subset is not None:
        subset = set(subset)
    expected = {case["name"]: case for case in cases if subset is None or case["name"] in subset}
    run = None
    pending = None
    rows = []
    for number, raw in enumerate(output.splitlines(keepends=True), 1):
        line = raw.rstrip(b"\r\n").decode("utf-8", errors="replace")
        # A broker subprocess can write a JSON event between libtest's status
        # and newline. Only split a complete event after a complete outcome.
        if line.startswith("test ") and (at := line.find('{"timestamp":')) > 0:
            if CASE_RESULT.fullmatch(line[:at]):
                try:
                    event = json.loads(line[at:])
                except json.JSONDecodeError as error:
                    raise ProfileError(f"malformed log after case at stdout line {number}") from error
                if {"timestamp", "level", "message", "target"} <= event.keys():
                    line = line[:at]
        if beginning := RUNNING.fullmatch(line):
            if run is not None:
                raise ProfileError(f"second libtest start at stdout line {number}: "
                                   "a test let a child write to its stdout")
            run = {"start_line": number, "running": int(beginning[1])}
        elif summary := RESULT.fullmatch(line):
            if run is None or "end_line" in run:
                raise ProfileError(f"libtest result without a start at stdout line {number}")
            if pending:
                raise ProfileError(f"incomplete libtest case at stdout line {number}")
            run.update(dict(zip(COUNTS, map(int, summary.groups()[1:6]))),
                       status=summary[1], harness_s=float(summary[7]), end_line=number)
            if run["running"] != sum(run[key] for key in COUNTS[:-1]):
                raise ProfileError(f"libtest result at stdout line {number} disagrees with its start count")
            if (run["status"] == "ok") != (run["failed"] == 0):
                raise ProfileError(f"libtest status and failure count disagree at stdout line {number}")
        elif line.startswith(("running ", "test result:")):
            raise ProfileError(f"malformed libtest output at stdout line {number}: {line!r}")
        elif result := CASE_RESULT.fullmatch(line):
            if run is None or "end_line" in run or pending:
                raise ProfileError(f"unexpected libtest case result at stdout line {number}")
            rows.append((result[1], result[2]))
        elif (start := CASE_START.match(line)) and start[1] in expected:
            if run is None or "end_line" in run or pending:
                raise ProfileError(f"unexpected libtest case start at stdout line {number}")
            pending = start[1]
        elif pending and (result := CASE_END.fullmatch(line)):
            name = pending
            pending = None
            rows.append((name, result[1]))
    if run is None or "end_line" not in run:
        raise ProfileError("missing or incomplete libtest summary")
    if run["running"] != len(expected) or run["filtered"] != len(cases) - len(expected):
        raise ProfileError("libtest selection disagrees with the inventory")
    if Counter(name for name, *_ in rows) != Counter(expected.keys()):
        raise ProfileError("libtest did not report exactly one outcome for all expected cases")

    run["cases"] = []
    for name, outcome in rows:
        status = CASE_STATUS[outcome.split(",", 1)[0].split(":", 1)[0]]
        test = {"name": name, "status": status}
        run["cases"].append(test)
        case = expected[name]
        desired = "ignored" if case["ignored"] else "measured" if case["kind"] == "benchmark" else None
        allowed = {desired} if desired else {"passed", "failed"}
        if status not in allowed:
            raise ProfileError(f"case status differs from its listing: {name} ({status})")
    counts = Counter(test["status"] for test in run["cases"])
    if any(counts[key] != run[key] for key in COUNTS[:-1]):
        raise ProfileError(f"libtest outcome counts disagree with its summary at stdout line {run['end_line']}")
    return run


def runner(request_path, executable):
    request = load_json(request_path)
    work_dir = request_path.parent
    executable = str(Path(executable).resolve())
    binary = request["binaries"].get(executable)
    if binary is None:
        raise ProfileError(f"Cargo ran an executable absent from its build messages: {executable}")
    if not binary["selected"]:
        return 0
    actual_cwd = Path.cwd()
    expected_cwd = Path(request["root"]) / binary["cwd"]
    if actual_cwd != expected_cwd:
        raise ProfileError(f"Cargo ran {binary['id']} from {actual_cwd}, expected {expected_cwd}")
    directory = work_dir / binary["slot"]
    directory.mkdir()
    mode = request["mode"]
    loader = {"Darwin": "DYLD_FALLBACK_LIBRARY_PATH", "Linux": "LD_LIBRARY_PATH"}.get(platform.system())
    if loader and not os.environ.get(loader):
        raise ProfileError(f"runner did not inherit {loader} from Cargo; use a non-system Python on macOS")
    if mode != "inventory":
        for key, value in request["fixture_environment"].items():
            if os.environ.get(key) != value:
                raise ProfileError(f"Cargo changed the verified fixture path for {key}")
        bash = shutil.which("bash")
        if not bash or str(Path(bash).resolve()) != request["bash"]:
            raise ProfileError("Cargo changed the Bash interpreter available on PATH")
    if mode == "inventory":
        invocations = [("all", None, ("--list",)), ("ignored", None, ("--list", "--ignored"))]
    elif mode == "attribute":
        selection = ("--exact", *binary["test_names"]) if binary["test_names"] else ()
        invocations = [("attribute", None, (*TIMING_FLAGS, *selection))]
    else:
        invocations = [("test", None, ())]
    jobs = []
    for label, name, flags in invocations:
        stdout_path = directory / f"{label}.stdout.log"
        stderr_path = directory / f"{label}.stderr.log"
        command = (executable, *flags)
        env = dict(os.environ, RUSTC_BOOTSTRAP="1") if mode == "attribute" else None
        result = run_logged(command, actual_cwd, stdout_path, stderr_path, env)
        result.update(case=name, stdout=str(stdout_path.relative_to(work_dir)),
                      stderr=str(stderr_path.relative_to(work_dir)), args=list(flags))
        if mode == "inventory":
            if result["exit_code"] == 0:
                try:
                    result["listing"] = list_cases(read_text(stdout_path))
                except ProfileError as error:
                    result["error"] = str(error)
        else:
            try:
                if mode == "attribute":
                    outer = timed_harness(timing_log(stdout_path), binary["cases"], binary["test_names"] or None)
                else:
                    outer = parse_harness(stdout_path.read_bytes(), binary["cases"])
                result["outer"] = outer
                if (result["exit_code"] == 0) != (outer["status"] == "ok"):
                    result["error"] = "process exit status disagrees with libtest"
            except ProfileError as error:
                result["error"] = str(error)
        jobs.append(result)
    write_json(directory / "result.json", {"id": binary["id"], "jobs": jobs,
                                            "runtime_test_threads": os.environ.get("RUST_TEST_THREADS")})
    return int(any(job["exit_code"] or "error" in job for job in jobs))


def cargo_run(root, work_dir, mode, binaries, selected, settings, env, test_names=()):
    work_dir.mkdir(parents=True)
    slots = {binary["executable"]: {**binary, "slot": f"{index:03}",
                                    "selected": binary["id"] in selected, "test_names": test_names}
             for index, binary in enumerate(binaries, 1)}
    request_path = work_dir / "runner.json"
    bash = shutil.which("bash", path=env.get("PATH"))
    write_json(request_path, {"root": str(root), "binaries": slots, "mode": mode,
                              "fixture_environment": {key: env.get(key) for key in FIXTURE_ENV},
                              "bash": str(Path(bash).resolve()) if bash else None})
    runner_command = [sys.executable, "-I", str(Path(__file__).resolve()), "_runner", str(request_path)]
    runner_config = f'target.{settings["host"]}.runner={json.dumps(runner_command, ensure_ascii=False)}'
    total = run_logged((*TEST_COMMAND, "--no-fail-fast", "--config", runner_config), root,
                       work_dir / "cargo.stdout.log", work_dir / "cargo.stderr.log", env)
    records = []
    errors = []
    for binary in slots.values():
        if not binary["selected"]:
            continue
        result_path = work_dir / binary["slot"] / "result.json"
        if not result_path.is_file():
            errors.append(f"{binary['id']}: Cargo runner did not produce a result")
            continue
        record = load_json(result_path)
        records.append(record)
        if record["runtime_test_threads"] != settings["environment"]["RUST_TEST_THREADS"]:
            record["error"] = "Cargo changed RUST_TEST_THREADS"
            errors.append(f"{binary['id']}: {record['error']}")
        for job in record["jobs"]:
            evidence = work_dir / job["stderr"]
            if job["exit_code"] or "error" in job:
                cause = job.get("error") or f"exit {job['exit_code']}"
                failed = sorted(case["name"] for case in job.get("outer", {}).get("cases", [])
                                if case["status"] == "failed")
                if failed:
                    cause += f"; failed cases: {', '.join(failed)}"
                errors.append(f"{record['id']}: {cause} (logs in {evidence.parent})")
    if total["exit_code"]:
        errors.append(f"Cargo test exited {total['exit_code']}; see {work_dir / 'cargo.stderr.log'}")
    return {"cargo": total, "binaries": records, "errors": errors}


def match_binaries(binaries, selector):
    if selector is None:
        return {binary["id"] for binary in binaries}
    matches = [binary["id"] for binary in binaries if selector == binary["id"]]
    if not matches:
        matches = [binary["id"] for binary in binaries if selector == binary["target"]]
    if len(matches) != 1:
        possibilities = matches or [binary["id"] for binary in binaries if selector in binary["id"]]
        suffix = "\n  " + "\n  ".join(possibilities) if possibilities else ""
        raise ProfileError(f"expected one binary for {selector!r}; use an ID from inventory.md{suffix}")
    return set(matches)


def attach_listings(binaries, listing):
    by_id = {binary["id"]: binary for binary in binaries}
    for record in listing["binaries"]:
        all_cases, ignored = (job.get("listing") for job in record["jobs"])
        if all_cases is None or ignored is None:
            continue
        if not ignored.items() <= all_cases.items():
            listing["errors"].append(f"{record['id']}: ignored listing disagrees with all cases")
            continue
        by_id[record["id"]]["cases"] = [
            {"name": name, "kind": kind, "ignored": name in ignored} for name, kind in sorted(all_cases.items())
        ]


def table(headers, rows):
    def escape(value):
        return str(value).replace("|", r"\|").replace("\n", " ")

    return "\n".join("| " + " | ".join(map(escape, row)) + " |"
                     for row in (headers, ["---"] * len(headers), *rows))


def elapsed_stats(samples):
    median = statistics.median(samples)
    return {"median_s": median, "min_s": min(samples), "max_s": max(samples),
            "mad_s": statistics.median(abs(value - median) for value in samples)}


def timing_rows(report):
    if report["kind"] == "profile":
        by_test = {(binary["id"], None): [] for binary in report["binaries"]}
    else:
        selected = set(report.get("test_names", ()))
        by_test = {(binary["id"], case["name"]): [] for binary in report["binaries"] for case in binary["cases"]
                   if not case["ignored"] and (not selected or case["name"] in selected)}
    for run in report["runs"]:
        for binary in run["binaries"]:
            if "error" in binary:
                continue
            for job in binary["jobs"]:
                if "error" in job:
                    continue
                if report["kind"] == "attribute":
                    for case in job.get("outer", {}).get("cases", []):
                        if case["status"] in {"passed", "measured"} and case.get("observed_s") is not None:
                            key = (binary["id"], case["name"])
                            by_test[key].append(case["observed_s"])
                elif not job["exit_code"]:
                    by_test[binary["id"], job["case"]].append(job["wall_s"])
    return sorted(
        ((binary_id, name, elapsed_stats(samples) if samples else None, len(samples))
         for (binary_id, name), samples in by_test.items()),
        key=lambda row: (-row[2]["median_s"] if row[2] else math.inf, row[0], row[1] or ""),
    )


def report_markdown(report):
    mode = report["kind"]
    lines = [f"# Rust test {mode}", "", f"Status **{report['status']}**", ""]
    if "fixtures" in report:
        fixture_status = "ready" if report["fixtures"]["ready"] else "incomplete"
        lines.extend([f"Fixture readiness **{fixture_status}**", ""])
        lines.extend(f"- {error}" for error in report["fixtures"]["errors"])
    if report["errors"]:
        lines.extend(["", "## Execution issues", ""])
        lines.extend(f"- {error}" for error in report["errors"])
    if mode == "inventory":
        rows = []
        for binary in report.get("binaries", []):
            cases = binary.get("cases")
            rows.append((binary["id"], len(cases) if cases is not None else "unavailable",
                         sum(case["ignored"] for case in cases) if cases is not None else "unavailable"))
        lines.extend(["", table(("Binary ID", "Cases", "Ignored"), rows)])
    elif report.get("runs"):
        if mode == "attribute":
            lines.extend(["", "Case times come from parallel libtest execution.", ""])
        else:
            lines.extend(["", "Wall time includes native process startup and shutdown.", ""])
        attempts = len(report["runs"])
        rows = [(name or binary_id, f"{stats['median_s']:.4f}" if stats else "unavailable",
                 f"{stats['min_s']:.4f}–{stats['max_s']:.4f}" if stats else "unavailable", f"{count}/{attempts}")
                for binary_id, name, stats, count in timing_rows(report)]
        lines.append(table(("Case" if mode == "attribute" else "Binary ID", "Median (s)", "Range (s)",
                            "Timing samples"), rows))
    return "\n".join(lines) + "\n"


def save_report(output, report):
    stem = report["kind"]
    write_json(output / f"{stem}.json", report)
    with (output / f"{stem}.md").open("x", encoding="utf-8") as file:
        file.write(report_markdown(report))


def execute(args, root):
    output = prepare_output(args.output)
    report = {"schema_version": SCHEMA_VERSION, "kind": args.command, "status": "incomplete", "errors": []}
    try:
        report["provenance"] = settings = provenance(root)
        print(f"Building workspace test executables; evidence in {output}", file=sys.stderr)
        binaries, broker, report["build"] = discover(root, output)
        report["fixtures"], env = fixtures(root, broker)
        selected = match_binaries(binaries, args.binary)
        report["binaries"] = [binary for binary in binaries if binary["id"] in selected]
        listing = cargo_run(root, output / "list", "inventory", binaries, selected, settings, env)
        attach_listings(binaries, listing)
        report["errors"].extend(listing["errors"])
        if report["errors"]:
            raise ProfileError("workspace inventory was incomplete")
        if args.command != "inventory":
            if not report["fixtures"]["ready"]:
                raise ProfileError("prepare the recorded CI fixtures before running tests")
            names = ()
            runs = getattr(args, "runs", 1)
            if args.command == "attribute":
                only_binary, = report["binaries"]
                available = {case["name"] for case in only_binary["cases"]
                             if not case["ignored"] and case["kind"] == "test"}
                names = tuple(args.test or ())
                invalid = set(names) - available
                if not available or invalid or len(set(names)) != len(names):
                    raise ProfileError(f"expected distinct active exact test names; unavailable: {sorted(invalid)}")
                report["attribution"] = "libtest"
                report["test_names"] = names
            report["runs"] = []
            for index in range(1, runs + 1):
                print(f"{args.command} repetition {index}/{runs}", file=sys.stderr)
                run = cargo_run(root, output / "runs" / f"{index:03}", args.command,
                                binaries, selected, settings, env, names)
                report["runs"].append(run)
                report["errors"].extend(run["errors"])
        if not report["errors"]:
            report["status"] = "ok"
    except (OSError, ValueError, ProfileError) as error:
        report["errors"].append(str(error))
    save_report(output, report)
    print(output / f"{args.command}.md")
    for error in report["errors"]:
        print(error, file=sys.stderr)
    return 1 if report["errors"] else 0


def comparison_input(path):
    if path.is_dir():
        path = path / "profile.json"
    report = load_json(path)
    if report.get("schema_version") != SCHEMA_VERSION or report.get("kind") != "profile":
        raise ProfileError(f"expected a version {SCHEMA_VERSION} profile report: {path}")
    if report["status"] != "ok" or report["errors"] or not report["fixtures"]["ready"] or not report["runs"]:
        raise ProfileError(f"expected a complete, successful profile with ready fixtures: {path}")
    return report


def comparable_inputs(report):
    provenance_keys = ("host", "os_release", "cpu_count", "rustc", "cargo", "selection", "lock_sha256",
                       "environment")
    binaries = {binary["id"]: (binary["features"], binary["cases"]) for binary in report["binaries"]}
    build_profiles = {binary["id"]: binary.get("build_profile") for binary in report["binaries"]}
    fixtures = {key: (item.get("sha256"), item.get("version")) for key, item in report["fixtures"]["files"].items()
                if key != "DEKOPON_TEST_BROKERD"}
    return {"environment": {key: report["provenance"][key] for key in provenance_keys},
            "fixture inputs": fixtures, "selected binaries and cases": binaries, "Cargo build profiles": build_profiles}


def profile_samples(report):
    expected = {binary["id"] for binary in report["binaries"]}
    if not expected:
        raise ProfileError("profile has no selected binaries")
    totals = []
    by_binary = {binary_id: [] for binary_id in expected}
    for run in report["runs"]:
        observed = set()
        if run["errors"] or run["cargo"]["exit_code"]:
            raise ProfileError("profile contains an incomplete Cargo run")
        for binary in run["binaries"]:
            binary_id = binary["id"]
            job, = binary["jobs"]
            elapsed = job["wall_s"]
            if (binary_id not in expected - observed or job["case"] is not None or job["exit_code"]
                    or "error" in job or not math.isfinite(elapsed) or elapsed <= 0):
                raise ProfileError(f"invalid whole-binary timing: {binary_id}")
            observed.add(binary_id)
            by_binary[binary_id].append(elapsed)
        if observed != expected:
            raise ProfileError("profile is missing whole-binary timings")
        totals.append(sum(by_binary[binary_id][-1] for binary_id in expected))
    return totals, by_binary


def compare(baseline, candidate):
    previous = comparable_inputs(baseline)
    current = comparable_inputs(candidate)
    different = [key for key in previous if previous[key] != current[key]]
    if different:
        raise ProfileError("diagnostic comparison has incompatible " + ", ".join(different))
    left, left_binaries = profile_samples(baseline)
    right, right_binaries = profile_samples(candidate)
    if len(left) != len(right):
        raise ProfileError("diagnostic comparison needs the same run count")

    def paired(before, after):
        savings = [old - new for old, new in zip(before, after)]
        return {"baseline": elapsed_stats(before), "candidate": elapsed_stats(after),
                "savings": elapsed_stats(savings), "pairs_s": savings,
                "execution_wins": sum(delta > 0 for delta in savings)}

    return {
        "schema_version": SCHEMA_VERSION, "kind": "compare",
        "baseline_revision": baseline["provenance"]["revision"],
        "candidate_revision": candidate["provenance"]["revision"],
        "baseline_git_status": baseline["provenance"]["git_status"],
        "candidate_git_status": candidate["provenance"]["git_status"],
        "whole_binary_execution": paired(left, right),
        "binaries": sorted(
            ({"id": binary_id, **paired(left_binaries[binary_id], right_binaries[binary_id])}
             for binary_id in left_binaries),
            key=lambda row: (-row["savings"]["median_s"], row["id"]),
        ),
    }


def compare_cli(args):
    report = compare(comparison_input(args.baseline), comparison_input(args.candidate))
    rows = [(row["id"], f'{row["baseline"]["median_s"]:.4f}', f'{row["candidate"]["median_s"]:.4f}',
             f'{row["savings"]["median_s"]:.4f}', f'{row["savings"]["mad_s"]:.4f}')
            for row in ({"id": "Total", **report["whole_binary_execution"]}, *report["binaries"])]
    sources = []
    for side in ("baseline", "candidate"):
        revision = report[f"{side}_revision"]
        status = report[f"{side}_git_status"]
        sources.append(f"{side.title()} `{revision}` ({'dirty' if status else 'clean'})")
        sources.extend(f"- `{change}`" for change in status)
        sources.append("")
    markdown = ("# Local Rust test timing comparison\n\n" + "\n".join(sources) + "\n"
                "Pairs follow recorded run order. Timings sum native executable wall time.\n\n"
                + table(("Binary ID", "Baseline (s)", "Candidate (s)", "Paired savings (s)", "Savings MAD (s)"), rows)
                + "\n")
    if args.output:
        output = prepare_output(args.output)
        write_json(output / "compare.json", report)
        with (output / "compare.md").open("x", encoding="utf-8") as file:
            file.write(markdown)
    print(markdown, end="")
    return 0


def positive(value):
    integer = int(value)
    if integer < 1:
        raise argparse.ArgumentTypeError("expected a positive count")
    return integer


def parser():
    cli = argparse.ArgumentParser(
        description="Inventory and time Dekopon's native Rust test harnesses from the workspace root.",
        epilog="Requires Python 3.11 or later. Use the pinned Rust toolchain, Bash 5.2 on PATH, and run "
               f"{FETCH_COMMAND}. "
               "Cargo keeps the workspace's target directory and compiler cache settings. "
               "The profiler installs a host Cargo runner for each invocation.")
    modes = cli.add_subparsers(dest="command", required=True)
    mode_help = {
        "inventory": "List the CI-selected binaries and their active and ignored cases.",
        "profile": "Measure whole binaries with libtest's ordinary parallel scheduling.",
        "attribute": "Time all or selected cases together with libtest.",
        "compare": "Compare compatible local profiles in recorded order.",
    }
    for command, help_text in mode_help.items():
        sub = modes.add_parser(command, help=help_text, description=help_text)
        sub.add_argument("--output", type=Path, required=command != "compare",
                         help="new or empty directory for Markdown, versioned JSON and any raw logs")
        if command in {"inventory", "profile", "attribute"}:
            sub.add_argument("--binary", required=command == "attribute",
                             help="binary ID from inventory.md or an unambiguous exact target name")
        if command == "profile":
            sub.add_argument("--runs", type=positive, default=5, help="repetitions to keep, including failures (default 5)")
        if command == "attribute":
            sub.add_argument("--test", action="append",
                             help="exact active case; repeat to run a subset together")
        if command == "compare":
            sub.add_argument("baseline", type=Path, help="baseline directory or profile.json")
            sub.add_argument("candidate", type=Path, help="candidate directory or profile.json")
    return cli


def main():
    try:
        if sys.version_info < (3, 11):
            raise ProfileError("Python 3.11 or later is required")
        if len(sys.argv) == 4 and sys.argv[1] == "_runner":
            return runner(Path(sys.argv[2]), sys.argv[3])
        args = parser().parse_args()
        if args.command == "compare":
            return compare_cli(args)
        return execute(args, Path.cwd().resolve())
    except (OSError, ValueError, KeyError, ProfileError) as error:
        print(f"profile-tests: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
