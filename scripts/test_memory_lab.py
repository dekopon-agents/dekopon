import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

import memory_lab as runner

SHA = runner.git("rev-parse", "HEAD").strip()
DEFAULT = ("baseline", "flood", "summarizer-hang", "summarizer-fail", "summarizer-refuse",
           "unloadable-journal", "restart-mid-summary", "summaries-off-vs-on")
ALL = DEFAULT + ("config-check",)

DAEMON = r'''
import http.client, json, socketserver, sys
from pathlib import Path
config = json.loads(Path(sys.argv[-1]).read_text())
if sys.argv[1] == "check":
    assert config["transports"][0]["allowedSubjects"]
    assert config["routes"][2]["memory"] == {"mode": "oneShot"}
    assert "memory" in config["sessions"] and "recall" not in config["routes"][0]["memory"]
    sys.exit(0)
if "transports" in config:
    path = config["transports"][0]["socketPath"]
    journal = Path(config["sessions"]["memory"]["path"]) / "turns.jsonl"
    if journal.exists() and journal.read_bytes().startswith(b"\0"):
        print(json.dumps({"event": "gateway_memory_startup", "memory.journals.reset": 1}), flush=True)
        journal.unlink()
else:
    path = config["socketPath"]

class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        for line in self.rfile:
            text = json.loads(line)["text"]
            with journal.open("ab") as out:
                out.write(line)
            if ";sum=" in text:
                model = config["models"][1]
                client = http.client.HTTPConnection(model["endpoint"].split("/")[2], timeout=5)
                message = {"role": "user", "content": text.replace("]", ";slat=0]")}
                client.request("POST", "/v1/chat/completions", json.dumps(
                    {"model": model["model"], "messages": [message]}))
                if "sum=hang" not in text:
                    client.getresponse().read()
                client.close()
            self.wfile.write(b'{"reply":"ok"}\n')

Path(path).unlink(missing_ok=True)
with socketserver.ThreadingUnixStreamServer(path, Handler) as server:
    server.serve_forever()
'''

DOCKER = r'''
fixture="$(dirname "$0")"
operation="$1"
case "$operation" in
    run)
        container="$4"
        while [ "$1" != --env ]; do shift; done
        port="${2#*=}"
        run="${6%:/out}"
        echo "$container $port $run" >>"$fixture/collectors"
        touch "$fixture/$container"
        printf '{"resourceSpans":[],"port":%s}\n' "$port" >"$run/traces.jsonl"
        ;;
    container) test -e "$fixture/$3" ;;
    inspect)
        if [[ "$3" == *Running* ]]; then echo true; else echo 0; fi ;;
    rm) rm "$fixture/$2" ;;
esac
'''


class FakeLab(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.env = dict(os.environ, PATH=f"{self.root}:{os.environ['PATH']}")
        self.env.pop("LAB_FAULT_DROP_REPORT", None)
        self.env["LAB_DEADLINE_SECS"] = "60"
        self.stub("cargo", '''
        here="$(dirname "$0")"
        echo "$PWD $*" >>"$here/builds"
        test "$1 $2" = "build --locked"
        while [ "$1" != --target-dir ]; do shift; done
        if [ ! -d "$2/debug" ]; then
            mkdir -p "$2/debug"
            for binary in dekopon-brokerd dekopon-gatewayd; do
                cp "$here/daemon" "$2/debug/$binary"
            done
        fi''')
        (self.root / "daemon").write_text(f"#!{sys.executable}\n" + DAEMON)
        self.stub("docker", DOCKER)
        self.stub("curl", "exit 0")
        self.stub("setpriv", "exit 1")
        self.stub("id", f'if test "$1" = -g; then echo {os.getgid()}; else echo {os.getuid() or 1000}; fi')
        self.stub("useradd", "exit 1")
        self.stub("groupadd", "exit 1")
        self.stub("python3", f'''
        if [[ "$1" = */lab.py ]]; then
            exec "{sys.executable}" -c '
import sys, time, types
from pathlib import Path
sys.path.insert(0, str(Path(sys.argv.pop(1)).parent))
import lab
lab.time = types.SimpleNamespace(time=time.time, monotonic=time.monotonic,
                                 sleep=lambda seconds: time.sleep(min(seconds, 0.1)))
sys.exit(lab.main())' "$@"
        fi
        exec "{sys.executable}" "$@"''')

    def stub(self, name, body):
        path = self.root / name
        path.write_text("#!/usr/bin/env bash\nset -eu\n" + body + "\n")
        path.chmod(0o755)

    def command(self, output, *args):
        return [sys.executable, runner.__file__, SHA, self.root / output, *args]

    def execute(self, expected, *args, output="out", **env):
        proc = subprocess.run(self.command(output, *args), env=dict(self.env, **env),
                              capture_output=True, text=True)
        directory = self.root / output
        self.assertEqual(proc.returncode, expected, proc.stdout + proc.stderr +
                         "".join(log.read_text()[-1000:] for log in directory.glob("*.log")))
        result = runner.read_json(directory / "aggregate.json")
        self.assertEqual(result["exit_code"], expected)
        return result

    def test_inventory_uses_one_build_with_independent_collectors_and_verdicts(self):
        workflow = (runner.ROOT / ".github/workflows/memory-lab.yml").read_text()
        self.assertIn("LAB_HARNESS_SHA: " + runner.PIN, workflow)
        self.assertIn("default: '" + " ".join(DEFAULT) + "'", workflow)
        result = self.execute(1, "--scenarios", ",".join(ALL))
        self.assertEqual(result["selected"], list(ALL))
        self.assertEqual(len((self.root / "builds").read_text().splitlines()), 1)
        self.assertEqual(result["sha"], SHA)
        self.assertEqual(result["harness"], runner.PIN)
        lab = self.root / "out/lab"
        self.assertEqual(result["harness_sha256"], runner.digest(lab))
        self.assertEqual(list(result["artifacts"]), list(runner.ARTIFACTS))
        self.assertEqual(result["artifacts"]["dekopon-gatewayd"],
                         hashlib.sha256((self.root / "daemon").read_bytes()).hexdigest())
        self.assertEqual(list(result["scenarios"]), list(ALL))
        collectors = [line.split() for line in (self.root / "collectors").read_text().splitlines()]
        self.assertEqual(len(collectors), len(ALL))
        self.assertEqual(len({row[1] for row in collectors}), len(ALL))
        self.assertFalse(list(self.root.glob("dekopon-lab-otel-*")))
        for name, (_, port, path) in zip(ALL, collectors):
            run = lab / "runs" / name
            self.assertEqual(Path(path), run)
            row = result["scenarios"][name]
            self.assertEqual(row["port"], int(port))
            self.assertEqual(runner.read_json(run / "traces.jsonl")["port"], int(port))
            config = runner.read_json(run / "config/gateway.json")
            self.assertEqual(config["telemetry"]["endpoint"], f"http://127.0.0.1:{port}")
            self.assertEqual(Path(config["catalogPath"]).parents[1].name, name)
            self.assertFalse(Path(config["catalogPath"]).exists())
            self.assertEqual(runner.manifest(run / "artifacts.sha256"), result["artifacts"])
            if name == "config-check":
                self.assertEqual((row["exit_code"], row["outcome"]), (4, "missing-evidence"))
                self.assertFalse((run / "verdict.json").exists())
            else:
                outcome = "pass" if name in DEFAULT[:6] else "exploratory"
                self.assertEqual((row["exit_code"], row["outcome"]), (0, outcome))
                verdict = runner.read_json(run / "verdict.json")
                self.assertEqual(verdict["scenario"], name)
                hashes = {file: hashlib.sha256((run / file).read_bytes()).hexdigest()
                          for file in ("traces.jsonl", "latency.csv")}
                self.assertEqual(verdict["inputs_sha256"], hashes)
                self.assertEqual(row["inputs_sha256"], hashes)

    def test_default_explorations_are_nonblocking_and_warm_builds_share_a_target(self):
        result = self.execute(0, "--repeat-build")
        builds = (self.root / "builds").read_text().splitlines()
        self.assertEqual((len(builds), len(set(builds))), (8, 1))
        self.assertEqual(result["selected"], list(DEFAULT))
        for i, row in enumerate(result["scenarios"].values()):
            for field in ("warm_s" if i else "build_s", "staging_s", "scenario_s"):
                self.assertGreater(row[field], 0)

    def test_failed_setup_has_no_scenario_results(self):
        self.stub("cargo", "exit 17")
        result = self.execute(5)
        self.assertIn("setup", result["error"])
        self.assertEqual(result["scenarios"], {})
        self.assertFalse((self.root / "out/lab/runs").exists())
        self.assertFalse((self.root / "collectors").exists())

    def test_failed_warm_build_preserves_only_executed_scenarios(self):
        cargo = self.root / "cargo"
        cargo.write_text(cargo.read_text() + 'if [ "$LAB_ACTION" = rebuild ]; then exit 17; fi\n')
        result = self.execute(5, "--repeat-build", "--scenarios", "baseline,flood")
        self.assertIn("setup exited 5", result["error"])
        self.assertIn("flood.log", result["error"])
        self.assertEqual(list(result["scenarios"]), ["baseline"])
        self.assertEqual(result["scenarios"]["baseline"]["outcome"], "pass")
        self.assertFalse((self.root / "out/lab/runs/flood").exists())

    def test_required_failure_is_independent_of_later_exploration(self):
        daemon = self.root / "daemon"
        daemon.write_text(daemon.read_text().replace("text = json.loads(line)", '''
            if "baseline" in path:
                return
            text = json.loads(line)'''))
        rows = self.execute(1, "--scenarios", "baseline,restart-mid-summary")["scenarios"]
        self.assertEqual((rows["baseline"]["exit_code"], rows["baseline"]["outcome"]), (1, "fail"))
        self.assertEqual(rows["restart-mid-summary"]["outcome"], "exploratory")

    def test_inapplicable_required_assertion_fails_the_aggregate(self):
        python = self.root / "python3"
        python.write_text(python.read_text().replace("sys.exit(lab.main())", '''
write = lab.write_outputs
def inapplicable(instance, status):
    instance.findings["summarizer applicability"] = {"result":"not-applicable","reason":"fixture"}
    (instance.run / "model-calls.jsonl").write_text("")
    write(instance, status)
lab.write_outputs = inapplicable
sys.exit(lab.main())'''))
        row = self.execute(1, "--scenarios", "summarizer-fail")["scenarios"]["summarizer-fail"]
        self.assertEqual((row["exit_code"], row["outcome"]), (6, "not-applicable"))

    def test_collector_crash_fails_even_an_exploration(self):
        self.stub("docker", DOCKER.replace("echo true", "echo false"))
        row = self.execute(1, "--scenarios", "restart-mid-summary")["scenarios"]["restart-mid-summary"]
        self.assertEqual((row["exit_code"], row["outcome"]), (5, "infrastructure"))

    def test_post_report_input_swaps_fail_even_when_counts_match(self):
        self.stub("docker", DOCKER.replace('case "$operation" in', r'''
        if [ "$operation" = container ]; then
            read -r container port run < <(tail -1 "$fixture/collectors")
            if [ -f "$run/verdict.json" ]; then
                case "${run##*/}" in
                    flood) cp "$run/../baseline/traces.jsonl" "$run/traces.jsonl" ;;
                    restart-mid-summary) printf '\r\n' >>"$run/latency.csv" ;;
                esac
            fi
        fi
        case "$operation" in'''))
        rows = self.execute(1, "--scenarios", "baseline,flood,restart-mid-summary")["scenarios"]
        self.assertEqual(rows["baseline"]["outcome"], "pass")
        for name, filename in (("flood", "traces.jsonl"), ("restart-mid-summary", "latency.csv")):
            with self.subTest(name=name):
                row = rows[name]
                self.assertEqual((row["runner_exit"], row["exit_code"], row["outcome"]),
                                 (0, 4, "missing-evidence"))
                self.assertIn(filename, row["reason"])

    def test_aggregate_rechecks_evidence_after_zero_exits(self):
        self.stub("docker", DOCKER + '''
        if [ "$operation" = run ] && [[ "$run" = */summaries-off-vs-on ]]; then
            cd "$run/.."
            echo '{}' >baseline/exit.json
            cp baseline/traces.jsonl flood/traces.jsonl
            cp summarizer-hang/verdict.json summarizer-fail/verdict.json
            echo 'wrong' >summarizer-refuse/artifacts.sha256
            echo 'wrong' >unloadable-journal/summary.md
            python3 - <<'PY'
import json
from pathlib import Path
for name, key in (("summarizer-hang","sha"), ("restart-mid-summary","harness_sha256")):
    path = Path(name) / "meta.json"
    meta = json.loads(path.read_text())
    meta[key] = "0" * len(meta[key])
    path.write_text(json.dumps(meta))
PY
        fi''')
        rows = self.execute(1)["scenarios"]
        for name in DEFAULT[:-1]:
            with self.subTest(name=name):
                self.assertEqual(rows[name]["runner_exit"], 0)
                self.assertEqual(rows[name]["outcome"], "missing-evidence")
        self.assertEqual(rows[DEFAULT[-1]]["outcome"], "exploratory")

    def test_changed_binary_is_rejected_before_starting_the_next_collector(self):
        self.stub("docker", DOCKER + '''
        if [ "$operation" = run ]; then
            echo changed >>"$LAB_WORK/target/debug/dekopon-gatewayd"
        fi''')
        rows = self.execute(1, "--scenarios", "flood,baseline")["scenarios"]
        self.assertEqual(rows["flood"]["outcome"], "pass")
        self.assertEqual(rows["baseline"]["runner_exit"], 4)
        self.assertIn("artifact hashes", rows["baseline"]["reason"])
        self.assertEqual(len((self.root / "collectors").read_text().splitlines()), 1)

    def test_dropped_report_cannot_pass_an_exploration(self):
        rows = self.execute(1, "--scenarios", "restart-mid-summary", LAB_FAULT_DROP_REPORT="1")["scenarios"]
        self.assertEqual(rows["restart-mid-summary"]["runner_exit"], 4)
        self.assertEqual(rows["restart-mid-summary"]["outcome"], "missing-evidence")

    def interrupt_build(self, *args):
        child = subprocess.Popen(self.command("out", *args), env=self.env, stderr=subprocess.PIPE)
        try:
            end = time.monotonic() + 30
            while not (self.root / "building").exists() and time.monotonic() < end:
                time.sleep(0.05)
            self.assertTrue((self.root / "building").exists())
            child.send_signal(signal.SIGTERM)
            child.communicate(timeout=20)
            self.assertEqual(child.returncode, 5)
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait()

    def test_interrupt_keeps_completed_verdicts(self):
        cargo = self.root / "cargo"
        cargo.write_text(cargo.read_text() + '''
        if [ "$LAB_ACTION" = rebuild ]; then touch "$here/building"; exec sleep 60; fi''')
        self.interrupt_build("--repeat-build", "--scenarios", "baseline,flood")
        rows = runner.read_json(self.root / "out/aggregate.json")["scenarios"]
        self.assertEqual(list(rows), ["baseline"])
        self.assertEqual(rows["baseline"]["outcome"], "pass")

    def test_interrupt_stops_the_supervisor_and_retry_requires_a_fresh_directory(self):
        self.stub("cargo", 'touch "$(dirname "$0")/building"; exec sleep 60')
        self.interrupt_build()
        original = self.root / "out/aggregate.json"
        self.assertEqual(runner.read_json(original)["scenarios"], {})
        retry = subprocess.run(self.command("out"), env=self.env, capture_output=True)
        self.assertEqual(retry.returncode, 2)
        self.assertEqual(runner.read_json(original)["exit_code"], 5)
        self.assertEqual(self.execute(3, output="retry", LAB_DEADLINE_SECS="1")["scenarios"], {})

    def test_unknown_selection_and_non_commit_inputs_never_start_a_build(self):
        for i, args in enumerate((["--scenarios", "flood,unknown"], ["--scenarios", ""], ["--profile", "real"])):
            proc = subprocess.run(self.command(str(i), *args), env=self.env, capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
        cmd = self.command("short")
        cmd[2] = SHA[:8]
        self.assertEqual(subprocess.run(cmd, env=self.env, capture_output=True).returncode, 5)
        self.assertFalse((self.root / "builds").exists())


def compare():
    case = FakeLab()
    case.setUp()
    try:
        for pair in range(3):
            for mode in (("repeat", "once") if pair != 1 else ("once", "repeat")):
                args = ["--scenarios", ",".join(ALL)]
                if mode == "repeat":
                    args.append("--repeat-build")
                result = case.execute(1, *args, output=f"{pair}-{mode}")
                rows = result["scenarios"]
                case.assertEqual(list(rows), list(ALL))
                case.assertEqual([row["outcome"] for row in rows.values()],
                                 ["pass"] * 6 + ["exploratory"] * 2 + ["missing-evidence"])
                case.assertEqual(rows["config-check"]["runner_exit"], 4)
                if not pair and mode == "repeat":
                    reference = result
                for key in ("sha", "harness", "harness_sha256", "artifacts"):
                    case.assertEqual(result[key], reference[key])
                totals = {key: round(sum(row.get(key, 0) for row in rows.values()), 4)
                          for key in ("build_s", "warm_s", "staging_s", "scenario_s")}
                print(pair + 1, mode, totals, "wall_s", round(result["wall_s"], 4), flush=True)
    finally:
        case.doCleanups()


if __name__ == "__main__":
    if sys.argv[1:] == ["--compare"]:
        compare()
    else:
        unittest.main(verbosity=2)
