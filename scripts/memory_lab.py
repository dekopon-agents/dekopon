#!/usr/bin/env python3
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
PIN = "5467bbd6c390517a16286dcee30c9ffb19cd2b89"
FILES = ("contract.py", "report.py", "lab.py", "fakemodel.py", "otelcol.yaml", "run.sh")
INPUTS = ("traces.jsonl", "latency.csv")
ARTIFACTS = ("dekopon-brokerd", "dekopon-gatewayd", "cli-probe-provider.wasm")


def git(*args):
    return subprocess.check_output(["git", "--no-replace-objects", *args], cwd=ROOT, text=True)


def digest(directory):
    h = hashlib.sha256()
    for name in FILES:
        content = hashlib.sha256()
        with (directory / name).open("rb") as stream:
            while block := stream.read(1024 * 1024):
                content.update(block)
        h.update(name.encode() + b"\0" + content.digest())
    return h.hexdigest()


def prepare(lab, candidate):
    if not re.fullmatch("[0-9a-f]{40}", candidate) or git(
            "rev-parse", "--verify", candidate + "^{commit}").strip() != candidate:
        raise ValueError("expected a full local candidate commit SHA")
    lab.mkdir()
    for name in FILES:
        (lab / name).write_text(git("show", f"{PIN}:lab/memory/{name}"))
    try:
        config = git("grep", "-E", "allowed_subjects:|sessions[.]memory[.]path", candidate,
                     "--", "crates/dekopon-gatewayd/src/config.rs")
    except subprocess.CalledProcessError as error:
        if error.returncode != 1:
            raise
        config = ""
    driver = (lab / "lab.py").read_text()
    if "allowed_subjects:" in config:
        driver = driver.replace('"kind": "local",', '"kind": "local", "allowedSubjects": [SUBJECT],')
    if "sessions.memory.path" in config:
        driver = driver.replace('"sessions": {"journal":', '"sessions": {"memory":')
        driver = driver.replace('"recall": "journal", ', '')
        driver = driver.replace('"mode": "persistent", "recall": "none"', '"mode": "oneShot"')
    (lab / "lab.py").write_text(driver)

    reporter = (lab / "report.py").read_text()
    reporter = reporter.replace("def evidence(run):", '''def input_lines(stream, hashes):
    import hashlib
    digest = hashlib.sha256()
    for line in stream:
        digest.update(line)
        yield line.decode("utf-8")
    hashes[Path(stream.name).name] = digest.hexdigest()


def evidence(run):
    hashes = {}''')
    reporter = reporter.replace('open(newline="") as stream:', 'open("rb") as stream:')
    reporter = reporter.replace('csv.DictReader(stream,', 'csv.DictReader(input_lines(stream, hashes),')
    reporter = reporter.replace('open() as stream:\n        for line in stream:',
                                'open("rb") as stream:\n        for line in input_lines(stream, hashes):')
    reporter = reporter.replace("return meta, turns", 'meta["inputs_sha256"] = hashes\n    return meta, turns')
    reporter = reporter.replace('verdict = {"scenario":', 'verdict = {"inputs_sha256": meta["inputs_sha256"], "scenario":')
    (lab / "report.py").write_text(reporter)

    # Keep the build under the pinned supervisor's deadline, before a run directory can exist.
    script = (lab / "run.sh").read_text()
    setup = script[script.index('src="$work'):script.index('for binary in ')]
    paths, build = setup.split('cargo_flags=', 1)
    script = script.replace(setup, "").replace('repo="$(git -C "$lab" rev-parse --show-toplevel)"', 'repo="$PWD"')
    start = script.index("run_id=")
    script = script[:start] + paths + '''
mark() { echo "$1 ${EPOCHREALTIME:?Bash 5 required}" >>"$work/$scenario.times"; }
if [ "$LAB_ACTION" != reuse ]; then
  mark build
  cargo_flags=''' + build + '''
  mark built
fi
mark stage
if [ "$LAB_ACTION" = first ]; then
  {
    (cd "$target/$build" && sha256sum dekopon-brokerd dekopon-gatewayd)
    (cd "$src/examples/providers" && sha256sum cli-probe-provider.wasm)
  } >"$work/build.tmp"
  mv "$work/build.tmp" "$work/build.sha256"
fi
run_id="$scenario"
''' + script[script.index('run="$lab/runs/'):]
    script = script.replace('if [ "$(id -u)"', '''
cmp "$work/build.sha256" "$run/artifacts.sha256" || { echo "lab: staged artifacts differ" >&2; exit 4; }
mark scenario
if [ "$(id -u)"''')
    script = script.replace('{"ref": "$ref"', '''{"harness": "$LAB_PIN", "harness_sha256": "$LAB_DIGEST",
           "otlp_port": $otlp_port, "ref": "$ref"''')
    script = script.replace('|| report_status=$?', '|| report_status=$?\nmark finished')
    (lab / "run.sh").write_text(script)
    return runpy.run_path(str(lab / "report.py"))


def port_for_run(used):
    while True:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        if port not in used:
            used.add(port)
            return port


def read_json(path):
    return json.loads(path.read_text())


def manifest(path):
    lines = path.read_text().splitlines()
    if len(lines) != len(ARTIFACTS) or any(
            not re.fullmatch(r"[0-9a-f]{64}  " + re.escape(name), line)
            for name, line in zip(ARTIFACTS, lines)):
        raise ValueError(f"invalid artifact hashes in {path.name}")
    return {name: line[:64] for name, line in zip(ARTIFACTS, lines)}


def validate(run, report, identity, hashes, row):
    code = row["runner_exit"]
    result = read_json(run / "exit.json")
    if code in (0, 1, 4, 6) and manifest(run / "artifacts.sha256") != hashes:
        raise ValueError("staged artifact hashes differ from build")
    if code in (2, 3, 4, 5):
        expected = {2: "usage", 3: "timeout", 4: "missing-evidence", 5: "infrastructure"}[code]
    else:
        meta = read_json(run / "meta.json")
        fields = dict(identity, ref=identity["sha"], scenario=run.name, otlp_port=row["port"],
                      profile="fake", build="debug", overlay=None, diagnostic=False, status="completed")
        if any(k not in meta or meta[k] != v for k, v in fields.items()):
            raise ValueError("run metadata differs from requested build or scenario")
        summary, verdict = report["build"](run)
        for name in INPUTS:
            if verdict["inputs_sha256"][name] != row["inputs_sha256"][name]:
                raise ValueError(f"{name} differs from the reported evidence")
        expected = verdict["outcome"]
        if (read_json(run / "verdict.json") != verdict or (run / "summary.md").read_text() != summary + "\n"
                or result["reason"] != verdict["reason"]
                or {"pass": 0, "exploratory": 0, "fail": 1, "not-applicable": 6}[expected] != code):
            raise ValueError("report or status differs from scenario evidence")
    if result["exit_code"] != code or result["outcome"] != expected or not result["reason"]:
        raise ValueError("exit.json differs from runner status")
    return dict(exit_code=code, outcome=expected, reason=result["reason"])


def invoke(lab, name, candidate, env):
    with (lab.parent / f"{name}.log").open("w") as log:
        child = subprocess.Popen([sys.executable, lab / "contract.py", candidate, name, "--profile", "fake"],
                                 cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            return child.wait()
        except KeyboardInterrupt:
            child.terminate()
            child.wait()
            raise


def batch(output, candidate, scenarios, repeat, result, state):
    lab = output / "lab"
    report = prepare(lab, candidate)
    labels = report["LABELS"]
    names = ([name for name in labels if name != "config-check"] if scenarios is None
             else list(dict.fromkeys(scenarios.replace(",", " ").split())))
    if not names or any(name not in labels for name in names):
        raise ValueError("unknown or empty scenario selection")
    identity = dict(sha=candidate, harness=PIN, harness_sha256=digest(lab))
    result.update(identity, selected=names, repeat_build=repeat)
    work = output / "work"
    work.mkdir()
    env = {key: os.environ[key] for key in ("PATH", "HOME", "RUSTUP_HOME", "CARGO_HOME",
           "LAB_DEADLINE_SECS", "LAB_FAULT_DROP_REPORT") if key in os.environ}
    env.update(LAB_PIN=PIN, LAB_DIGEST=identity["harness_sha256"], LAB_WORK=str(work),
               LAB_STATE_ROOT=state, LC_ALL="C", GIT_NO_REPLACE_OBJECTS="1", PYTHONDONTWRITEBYTECODE="1")
    ports = set()
    rows = result["scenarios"]
    status = 0
    for index, name in enumerate(names):
        run = lab / "runs" / name
        port = port_for_run(ports)
        action = "first" if not index else "rebuild" if repeat else "reuse"
        start = time.monotonic()
        try:
            code = invoke(lab, name, candidate, dict(env, LAB_ACTION=action, LAB_OTLP_PORT=str(port)))
        except KeyboardInterrupt:
            result["error"] = f"interrupted during {name}"
            status = 5
            break
        elapsed = time.monotonic() - start
        if not run.is_dir() and code in (2, 3, 5):
            result["error"] = f"setup exited {code}, see {name}.log"
            status = code
            break
        if not index:
            result["artifacts"] = manifest(work / "build.sha256")
        rows[name] = dict(label=labels[name], port=port, wall_s=elapsed, runner_exit=code)
        if code in (0, 1, 6):
            try:
                rows[name]["inputs_sha256"] = read_json(run / "verdict.json")["inputs_sha256"]
            except (OSError, ValueError, TypeError, KeyError) as error:
                rows[name].update(exit_code=4, outcome="missing-evidence", reason=str(error))
        if digest(lab) != identity["harness_sha256"] or manifest(work / "build.sha256") != result["artifacts"]:
            raise ValueError("harness or build manifest changed during run")
        print(name, "runner exit", code, flush=True)
    if status:
        print(result["error"], file=sys.stderr)
    for name, row in rows.items():
        if "outcome" in row:
            print(name, row["outcome"], row["reason"], flush=True)
            continue
        try:
            times = dict(line.split() for line in (work / f"{name}.times").read_text().splitlines())
            if "built" in times:
                row["build_s" if name == names[0] else "warm_s"] = float(times["built"]) - float(times["build"])
            if "scenario" in times:
                row["staging_s"] = float(times["scenario"]) - float(times["stage"])
            if "finished" in times:
                row["scenario_s"] = float(times["finished"]) - float(times["scenario"])
            row.update(validate(lab / "runs" / name, report, identity, result["artifacts"], row))
        except (OSError, ValueError, TypeError, KeyError, AttributeError, csv.Error) as error:
            row.update(exit_code=4, outcome="missing-evidence", reason=str(error))
        print(name, row["outcome"], row["reason"], flush=True)
    return status or int(any(row["exit_code"] != 0 for row in rows.values()))


def main():
    parser = argparse.ArgumentParser(
        description="Run the pinned fake memory lab locally (Linux, Bash 5, Docker, setpriv).",
        epilog=f"Fetch the harness with git fetch origin {PIN} if absent. "
               "For three paired comparisons run with and without --repeat-build on the same SHA and host "
               "in fresh output directories, alternating order. Compare aggregate.json phase times and verdicts.")
    parser.add_argument("candidate", help="full SHA of a trusted local commit")
    parser.add_argument("output", type=Path, help="new directory for evidence and build output")
    parser.add_argument("--scenarios", help="comma or space separated names (workflow defaults unless specified)")
    parser.add_argument("--repeat-build", action="store_true", help="repeat Cargo on the same warm target as in CI")
    args = parser.parse_args()
    output = args.output.resolve()
    try:
        output.mkdir(mode=0o700)
    except OSError as error:
        parser.error(str(error))
    result = {"scenarios": {}}
    start = time.monotonic()
    try:
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="lab-") as state:
            os.chmod(state, 0o755)
            try:
                status = batch(output, args.candidate.lower(), args.scenarios, args.repeat_build, result, state)
            finally:
                if "sha" in result:
                    src = output / "work" / "src" / result["sha"]
                    if (src / ".git").is_file():
                        git("worktree", "remove", str(src))
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError, KeyboardInterrupt) as error:
        status = 5
        result["error"] = str(error) or type(error).__name__
        print(result["error"], file=sys.stderr)
    result.update(exit_code=status, wall_s=time.monotonic() - start)
    (output / "aggregate.json").write_text(json.dumps(result, indent=2) + "\n")
    return status


def interrupted(*_):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    sys.exit(main())
