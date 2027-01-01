import csv
from io import BytesIO
import json
import os
import resource
from pathlib import Path
import shutil
import signal
import time
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import lab
import report

LAB = Path(__file__).resolve().parent


class RealProfile(unittest.TestCase):
    def setUp(self):
        self.budget = lab.fakemodel.Budget(0.01, 0.15, 0.60)
        self.budget.spent = 0.0072
        key = patch.dict(os.environ, OPENROUTER_API_KEY="placeholder")
        key.start()
        self.addCleanup(key.stop)
        self.model = lab.fakemodel.FakeModel(None, {"model": "example", "budget": self.budget})
        self.addCleanup(self.model.server.server_close)
        self.model.reply = lambda *_: None
        self.request = {"messages": [{"role": "user", "content": "[lab:lat=0;slat=0] " + "x" * 40000}]}

    def test_overlapping_chat_and_summary_cannot_spend_the_same_balance(self):
        def upstream(*args, **kwargs):
            if send.call_count == 1:
                self.assertEqual(self.model.summarize(None, self.request, {}), "cap-refused")
            return self.response({"prompt_tokens": 10000, "completion_tokens": 100})

        with patch("urllib.request.urlopen", side_effect=upstream) as send:
            self.assertEqual(self.model.chat(None, self.request, {}), "real-200")
            self.assertEqual(send.call_count, 1)
        self.assertAlmostEqual(self.budget.snapshot()["spent_usd"], 0.00876)
        self.assertEqual(self.budget.snapshot()["reserved_usd"], 0)

    @staticmethod
    def response(usage):
        response = BytesIO(json.dumps({"usage": usage}).encode())
        response.status = 200
        return response

    def test_known_usage_releases_unused_budget_but_unknown_usage_stays_reserved(self):
        usage = {"prompt_tokens": 100, "completion_tokens": 100}
        with patch("urllib.request.urlopen", side_effect=[self.response(usage), self.response(None)]) as send:
            for _ in range(2):
                self.assertEqual(self.model.forward(None, self.request, {}), "real-200")
            self.assertEqual(self.model.forward(None, self.request, {}), "cap-refused")
            self.assertEqual(send.call_count, 2)
        self.assertGreater(self.budget.snapshot()["reserved_usd"], 0.002)

    def test_timeout_keeps_the_reservation(self):
        with patch("urllib.request.urlopen", side_effect=TimeoutError) as send:
            with self.assertRaises(TimeoutError):
                self.model.forward(None, self.request, {})
            self.assertEqual(self.model.forward(None, self.request, {}), "cap-refused")
            self.assertEqual(send.call_count, 1)


class FauxlackTurn(unittest.TestCase):
    def test_summary_tags_survive_speaker_labels(self):
        tagged = "User: [lab:turn=summary-4;sum=hang] Question\nAssistant: Answer"
        self.assertEqual(lab.fakemodel.tag_of(tagged), {"turn": "summary-4", "sum": "hang"})

    def test_dispatch_and_reporting_cover_the_same_scenarios(self):
        self.assertEqual(lab.SCENARIOS.keys(), report.LABELS.keys())
        self.assertEqual(lab.SCENARIOS.keys(), report.DEADLINES.keys())

    def test_only_a_successful_post_with_text_counts_as_a_reply(self):
        with tempfile.TemporaryDirectory() as directory:
            gateway = SimpleNamespace(poll=lambda: None)
            driver = SimpleNamespace(run=Path(directory),
                                     turns=[], daemons={"gatewayd": gateway})
            conversation = lab.Conversation(driver, "plain")
            cases = [(1, "partial", "failed"), (0, "", "failed"), (5, "late", "timeout"), (0, "ok", "reply")]
            for code, text, expected in cases:
                with self.subTest(code=code, text=text):
                    def command(*args):
                        script = 'echo trace >&2; echo "$1"; exit "$2"'
                        return ["sh", "-c", script, "post", text, str(code)], {}, directory

                    driver.fauxlack_command = command
                    row = conversation.send(1)
                    self.assertEqual(row["kind"], expected)
                    self.assertEqual(row["reply"], "ok" if expected == "reply" else None)
                    evidence = json.loads((driver.run / "replies.jsonl").read_text().splitlines()[-1])
                    self.assertEqual(evidence["lines"][0], "trace")
                    if expected != "reply":
                        self.assertEqual(evidence["lines"][-1], {"returncode": code, "stdout": text + "\n"})


class ExitContract(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.lab = self.root / "lab"
        shutil.copytree(LAB, self.lab, ignore=shutil.ignore_patterns(".work", "runs", "__pycache__"))
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.recorded = self.root / "recorded"
        self.recorded.mkdir()
        self.meta = {"ref": "main", "sha": "a" * 40, "scenario": "summarizer-hang",
                     "summarizer_timeout_ms": 20000, "profile": "fake", "build": "debug",
                     "status": "completed", "uids": {"broker": 1, "gateway": 2, "separation": "separate UIDs"},
                     "started_utc": "2026-10-26"}
        self.record(16000)
        self.stub("git", '''case "$*" in
          *--show-toplevel*) echo "$STUB_ROOT" ;;
          *rev-parse*) printf '%040d\\n' 0 ;;
          *worktree*) mkdir -p "${@: -2:1}/examples/providers"; touch "${@: -2:1}/examples/providers/cli-probe-provider.wasm" ;;
        esac''')
        self.stub("cargo", '''[ "${STUB_CARGO_FAIL:-0}" != 1 ] || exit 17
        while [ "$1" != --target-dir ]; do shift; done
        mkdir -p "$2/debug"
        touch "$2/debug/dekopon-brokerd" "$2/debug/dekopon-gatewayd"''')
        self.stub("docker", '''[ "${STUB_DOCKER_FAIL:-0}" != 1 ] || exit 18
        case "$1" in
          run) touch "$STUB_ROOT/collector" ;;
          container) test -f "$STUB_ROOT/collector" ;;
          inspect)
            case "$3" in
              *Running*) if [ -n "${STUB_COLLECTOR_EARLY_EXIT:-}" ]; then echo false; else echo true; fi ;;
              *ExitCode*) echo "${STUB_COLLECTOR_EARLY_EXIT:-${STUB_COLLECTOR_EXIT:-0}}" ;;
            esac ;;
          rm) rm -f "$STUB_ROOT/collector" ;;
        esac''')
        self.stub("curl", "exit 0")
        self.stub("setpriv", "exit 1")
        self.stub("id", "echo 1000")
        self.stub("python3", '''case "$1" in
          */lab.py)
            shift
            while [ "$1" != --run ]; do shift; done
            run="$2"
            [ "${STUB_SLEEP:-0}" != 1 ] || { touch "$STUB_ROOT/sleeping"; sleep 60; }
            [ "${STUB_LAB_FAIL:-0}" != 1 ] || exit 1
            cp "$STUB_RECORDED/"* "$run/"
            ;;
          */report.py)
            [ "${STUB_REPORT_FAIL:-0}" != 1 ] || exit 19
            "$STUB_PYTHON" "$@"
            [ -z "${STUB_DROP_REPORT:-}" ] || rm "$2/$STUB_DROP_REPORT"
            [ ! -f "$STUB_ROOT/verdict_fault.py" ] || "$STUB_PYTHON" "$STUB_ROOT/verdict_fault.py" "$2"
            ;;
          *) exec "$STUB_PYTHON" "$@" ;;
        esac''')
        self.env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}",
                        STUB_ROOT=str(self.root), STUB_RECORDED=str(self.recorded),
                        STUB_PYTHON=shutil.which("python3"), LAB_WORK=str(self.root / "work"),
                        LAB_STATE_ROOT=str(self.root / "state"))
        for name in ("LAB_SUPERVISED", "LAB_DEADLINE_SECS", "LAB_BUILD"):
            self.env.pop(name, None)

    def stub(self, name, script):
        file = self.bin / name
        file.write_text("""#!/usr/bin/env bash
set -e
if [[ -n "${OPENROUTER_API_KEY:-}" ]]; then
  echo "${0##*/} ${1##*/}" >> "$STUB_ROOT/key-recipients"
fi
""" + script + "\n")
        file.chmod(0o755)

    def record(self, wall, other_wall=1):
        (self.recorded / "meta.json").write_text(json.dumps(self.meta))
        (self.recorded / "traces.jsonl").write_text('{"resourceSpans": []}\n')
        with (self.recorded / "latency.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["turn", "kind", "conversation", "phase", "wall_ms", "summary_in_flight"])
            if self.meta["scenario"] == "baseline":
                chats = []
                for turn in range(1, 31):
                    for route in ("summary", "plain", "none"):
                        writer.writerow([turn, "reply", route, "main", wall, "no"])
                        chats.append({"kind": "chat", "tag": {"turn": f"{route}-{turn}"}, "status": "answer"})
                self.record_calls(chats + [self.baseline_summary()])
                return chats
            if self.meta["scenario"] == "flood":
                for turn in range(1, 21):
                    writer.writerow([turn, "reply", "summary", "main", wall, "no"])
                self.record_calls(self.flood_results())
                return
            for turn in range(1, 11):
                writer.writerow([turn, "reply", "summary", "run", wall, "yes"])
                writer.writerow([turn, "reply", "none", "run", other_wall, "no"])
        behaviour = self.meta["scenario"].removeprefix("summarizer-")
        statuses = {"hang": "hung-client-gone", "fail": "503", "refuse": "refused"}
        call = {"kind": "summary", "tag": {"turn": "summary-1", "sum": behaviour},
                "status": statuses.get(behaviour, "summary")}
        self.record_calls([call])

    def record_calls(self, calls):
        (self.recorded / "model-calls.jsonl").write_text("".join(json.dumps(c) + "\n" for c in calls))

    @staticmethod
    def baseline_summary(turn="summary-1", status="summary"):
        return {"kind": "summary", "tag": {"turn": turn}, "status": status}

    @staticmethod
    def flood_results():
        return [{"kind": "chat", "tag": {"turn": f"summary-{n}"}, "status": "answer-after-tool",
                 "tool_result_bytes": 32 * 1024} for n in range(1, 21)]

    def tamper_verdict(self, change):
        (self.root / "verdict_fault.py").write_text(
            "import json, sys\nfrom pathlib import Path\n"
            "path = Path(sys.argv[1]) / 'verdict.json'\n"
            "verdict = json.loads(path.read_text())\n" + change + "\n"
            "path.write_text(json.dumps(verdict))\n")

    def run_lab(self, code, reason, *args, memory_limit=None, **env):
        options = {}
        if memory_limit is not None:
            options["preexec_fn"] = lambda: resource.setrlimit(resource.RLIMIT_AS, (memory_limit, memory_limit))
        result = subprocess.run(["bash", str(self.lab / "run.sh"), "main", self.meta["scenario"], *args],
                                env=dict(self.env, **env), capture_output=True, text=True, timeout=25, **options)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        self.assertIn(reason, result.stderr.splitlines())
        return result

    def test_only_the_real_model_process_receives_the_key_after_supervision(self):
        self.record(1)
        for profile in ("real", "fake"):
            recipients = self.root / "key-recipients"
            recipients.write_text("")
            self.run_lab(0, "lab: pass: every required assertion passed", "--profile", profile,
                         OPENROUTER_API_KEY="placeholder")
            self.assertEqual(recipients.read_text().splitlines(),
                             ["python3 contract.py"] + (["python3 lab.py"] if profile == "real" else []))

    def test_a_reply_at_eighty_percent_of_the_summary_timeout_is_a_behavioural_failure(self):
        self.run_lab(1, "lab: fail: no reply waited on a summary")
        self.record(1, other_wall=16000)
        self.run_lab(1, "lab: fail: other routes did not wait on a summary")

    def test_replies_under_the_threshold_pass_every_required_assertion(self):
        for scenario in ("summarizer-hang", "summarizer-fail", "summarizer-refuse"):
            with self.subTest(scenario=scenario):
                self.meta["scenario"] = scenario
                self.record(15999, other_wall=15999)
                self.run_lab(0, "lab: pass: every required assertion passed")

    def test_only_the_dotted_startup_message_counts_journal_resets(self):
        self.meta["scenario"] = "unloadable-journal"
        self.record(1)
        (self.recorded / "latency.csv").write_text(
            "turn,kind,conversation,phase,wall_ms,summary_in_flight\n"
            "1,reply,plain,before,1,no\n2,reply,plain,after,1,no\n")
        log = self.recorded / "gatewayd.stdout.log"
        startup = '{"message":"gateway.memory.startup","memory.journals.reset":1}\n'
        other = '{"event":"gateway.memory.startup","message":"unrelated","memory.journals.reset":2}\n'
        log.write_text('{"memory.journals.reset":3}\n' + other + startup)
        self.run_lab(0, "lab: pass: every required assertion passed")
        log.write_text(startup * 2)
        self.run_lab(1, "lab: fail: exactly one reset record")

    def check_job(self, result, label, expected):
        name = self.meta["scenario"]
        results = self.root / "memory-lab-results"
        results.mkdir(exist_ok=True)
        (results / (name + ".log")).write_text(result.stdout + result.stderr)
        (results / (name + ".code")).write_text(str(result.returncode))
        summary = self.root / f"{name}.summary"
        summary.write_text("")
        env = dict(self.env, RUNNER_TEMP=str(self.root), PREPARED="success", SCENARIOS=name,
                   CANDIDATE=self.meta["sha"], GITHUB_STEP_SUMMARY=str(summary))
        job = subprocess.run([self.env["STUB_PYTHON"], str(self.lab / "summary.py")],
                             env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(job.returncode, expected, job.stderr)
        self.assertIn(f"| {name} | {label} | {result.returncode} |", summary.read_text())
        self.assertIn(f"| {self.meta['sha']} | separate UIDs |", summary.read_text())

    def test_fake_baseline_requires_a_successful_summary_on_a_planned_summary_turn(self):
        self.meta["scenario"] = "baseline"
        chats = self.record(1)
        self.run_lab(0, "lab: pass: every required assertion passed")
        for case, calls in (
            ("chat only", []),
            ("failed", [self.baseline_summary(status="503")]),
            ("wrong kind", [dict(self.baseline_summary(), kind="chat")]),
            ("wrong route", [self.baseline_summary("plain-1")]),
            ("out of range", [self.baseline_summary("summary-31")]),
        ):
            with self.subTest(case=case):
                self.record_calls(chats + calls)
                result = self.run_lab(1, "lab: fail: at least one summary succeeded on the summary route")
                self.assertIn("no successful summary tagged summary-1 through summary-30", result.stdout)
        self.record_calls(chats + [self.baseline_summary("summary-30", status)
                                   for status in ("503", "summary", "summary")])
        self.run_lab(0, "lab: pass: every required assertion passed")

    def test_fake_baseline_requires_each_planned_turn_once(self):
        self.meta["scenario"] = "baseline"
        self.record(1)
        latency = self.recorded / "latency.csv"
        rows = latency.read_text()
        without_plain = "".join(row for row in rows.splitlines(keepends=True) if ",plain," not in row)
        for evidence, details in (
            (without_plain, ["missing plain-1", "missing plain-30"]),
            (rows.replace("30,reply,none", "29,reply,none"), ["missing none-30", "repeated none-29"]),
            (rows + "1,reply,summary,main,1,no\n", ["repeated summary-1"]),
            (rows + "31,reply,summary,main,1,no\n", ["unexpected summary-31"]),
        ):
            with self.subTest(details=details):
                latency.write_text(evidence)
                result = self.run_lab(4, "lab: missing-evidence: report.py failed")
                for detail in details:
                    self.assertIn(detail, result.stderr)

    def test_real_baseline_does_not_require_fake_summary_evidence(self):
        self.meta.update(scenario="baseline", profile="real")
        self.record(1)
        self.record_calls([])
        self.run_lab(0, "lab: pass: every required assertion passed", "--profile", "real",
                     OPENROUTER_API_KEY="placeholder")

    def test_fake_flood_requires_a_large_tool_result_on_each_turn(self):
        self.meta["scenario"] = "flood"
        self.record(1)
        self.run_lab(0, "lab: pass: every required assertion passed")
        calls = self.flood_results()
        ordinary = [{"kind": "chat", "tag": c["tag"], "status": "answer"} for c in calls]
        for case, rows, detail in (
            ("ordinary", ordinary, "summary-1: missing tool result"),
            ("short", calls[:-1] + [dict(calls[-1], tool_result_bytes=73)], "summary-20: 73 B"),
            ("missing", calls[:-1], "summary-20: missing tool result"),
            ("duplicate", calls[:-1] + [calls[0]], "summary-20: missing tool result"),
        ):
            with self.subTest(case=case):
                self.record_calls(rows)
                result = self.run_lab(1, "lab: fail: model received a large tool result on every flood turn")
                self.assertIn(detail, result.stdout)

    def test_fake_flood_requires_all_twenty_summary_turns(self):
        self.meta["scenario"] = "flood"
        self.record(1)
        latency = self.recorded / "latency.csv"
        latency.write_text(latency.read_text().replace("20,reply,summary", "19,reply,summary"))
        result = self.run_lab(4, "lab: missing-evidence: report.py failed")
        self.assertIn("summary-20", result.stderr)

    def test_real_flood_does_not_require_fake_tool_measurements(self):
        self.meta.update(scenario="flood", profile="real")
        self.record(1)
        self.record_calls([])
        self.run_lab(0, "lab: pass: every required assertion passed", "--profile", "real",
                     OPENROUTER_API_KEY="placeholder")

    def test_lost_reply_fails_the_required_run_and_job(self):
        for scenario in ("baseline", "flood"):
            with self.subTest(scenario=scenario):
                self.meta["scenario"] = scenario
                self.record(1)
                latency = self.recorded / "latency.csv"
                latency.write_text(latency.read_text().replace(",reply,", ",timeout,", 1))
                result = self.run_lab(1, "lab: fail: every turn got a reply")
                self.check_job(result, "required", 1)

    def test_summarizer_scenarios_require_both_complete_scripted_routes(self):
        with (self.recorded / "latency.csv").open("w") as stream:
            stream.write("turn,kind,conversation,phase,wall_ms,summary_in_flight\n1,reply,none,run,1,no\n")
        self.run_lab(4, "lab: missing-evidence: report.py failed")

    def test_summarizer_scenarios_require_observed_scripted_summarizer_behavior(self):
        self.record(1)
        for calls in ("", json.dumps({"kind": "summary", "tag": {"sum": "ok", "turn": "summary-1"},
                                       "status": "summary"}) + "\n"):
            with self.subTest(calls=calls):
                (self.recorded / "model-calls.jsonl").write_text(calls)
                self.run_lab(4, "lab: missing-evidence: report.py failed")

    def test_explicit_summarizer_non_applicability_is_not_a_pass(self):
        self.meta["findings"] = {"summarizer applicability": {
            "result": "not-applicable", "reason": "tested ref has no configured summarizer"}}
        self.record(1)
        (self.recorded / "model-calls.jsonl").write_text("")
        result = self.run_lab(6, "lab: not-applicable: required assertion not applicable at aaaaaaaa")
        self.check_job(result, "required", 1)

    def test_a_verdict_cannot_downgrade_omit_or_replace_the_scenarios_assertions(self):
        faults = {
            "label": "verdict.update(label='exploratory', outcome='exploratory')",
            "omitted": "verdict['assertions'] = [a for a in verdict['assertions'] if a['name'] != 'no reply waited on a summary']; verdict['outcome'] = 'pass'",
            "unknown": "verdict['assertions'][0]['name'] = 'unknown assertion'",
            "downgraded": "verdict['assertions'][2]['required'] = False; verdict['outcome'] = 'pass'",
            "scenario": "verdict['scenario'] = 'baseline'",
            "duplicate": "verdict['assertions'][0] = verdict['assertions'][1]",
        }
        for name, change in faults.items():
            with self.subTest(fault=name):
                self.tamper_verdict(change)
                self.run_lab(4, "lab: missing-evidence: required evidence absent or unparseable")

    def test_the_verdict_scenario_must_match_the_requested_run(self):
        self.meta["scenario"] = "baseline"
        self.record(1)
        self.meta["scenario"] = "summarizer-hang"
        result = self.run_lab(4, "lab: missing-evidence: required evidence absent or unparseable")
        self.assertIn("verdict scenario does not match the run", result.stderr)

    def test_lab_import_exceptions_are_infrastructure_and_not_usage(self):
        (self.lab / "lab.py").write_text('raise RuntimeError("lab import failed")\n')
        self.run_lab(5, "lab: infrastructure: runner exited 5")

    def test_unknown_scenarios_remain_usage_errors(self):
        self.meta["scenario"] = "unknown"
        self.run_lab(2, "lab: usage: expected <ref> <scenario> [--profile fake|real] [--diagnostic]")

    def test_a_collector_that_already_exited_cannot_pass_even_with_exit_zero(self):
        self.record(1)
        self.run_lab(5, "lab: infrastructure: collector exited unexpectedly (running=false, exit=0)",
                     STUB_COLLECTOR_EARLY_EXIT="0")

    def test_a_collectors_nonzero_terminal_status_is_infrastructure(self):
        self.record(1)
        self.run_lab(5, "lab: infrastructure: collector exited unexpectedly (running=true, exit=23)",
                     STUB_COLLECTOR_EXIT="23")

    def test_an_already_failed_collector_cannot_be_hidden_by_retained_evidence(self):
        self.record(1)
        self.run_lab(5, "lab: infrastructure: collector exited unexpectedly (running=false, exit=23)",
                     STUB_COLLECTOR_EARLY_EXIT="23")

    def test_trace_validation_and_reporting_stream_beyond_the_process_memory_budget(self):
        self.record(1)
        batch = {"resourceSpans": [{"resource": {"attributes": [
            {"key": "test.payload", "value": {"stringValue": "x" * 4096}}]}, "scopeSpans": []}]}
        block = (json.dumps(batch) + "\n") * 64
        with (self.recorded / "traces.jsonl").open("w") as stream:
            for _ in range(512):
                stream.write(block)
        self.run_lab(0, "lab: pass: every required assertion passed", memory_limit=96 * 1024 * 1024)

    def test_the_whole_run_deadline_terminates_a_sleeping_lab(self):
        self.run_lab(3, "lab: timeout: whole-run deadline of 0.5s exceeded", LAB_DEADLINE_SECS="0.5", STUB_SLEEP="1")

    def test_interrupting_a_run_stops_its_child_and_reports_infrastructure(self):
        child = subprocess.Popen(["bash", str(self.lab / "run.sh"), "main", "summarizer-hang"],
                                 env=dict(self.env, STUB_SLEEP="1"), stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True)
        self.addCleanup(lambda: child.poll() is not None or child.kill())
        deadline = time.monotonic() + 10
        while not (self.root / "sleeping").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue((self.root / "sleeping").exists())
        child.send_signal(signal.SIGTERM)
        stdout, stderr = child.communicate(timeout=20)
        self.assertEqual(child.returncode, 5, stdout + stderr)
        self.assertEqual(stderr.splitlines()[-1], "lab: infrastructure: runner interrupted")

    def test_a_missing_report_fails_even_an_exploratory_job(self):
        self.meta["scenario"] = "restart-mid-summary"
        self.record(1)
        for name in ("summary.md", "verdict.json"):
            with self.subTest(missing=name):
                result = self.run_lab(4, "lab: missing-evidence: required evidence absent or unparseable",
                                      STUB_DROP_REPORT=name)
                self.assertIn(name, result.stderr)
                self.check_job(result, "exploratory", 1)

    def test_a_crashing_report_is_missing_evidence(self):
        self.run_lab(4, "lab: missing-evidence: report.py failed", STUB_REPORT_FAIL="1")

    def test_a_reporter_that_crashes_on_import_is_missing_evidence(self):
        (self.lab / "report.py").write_text('raise RuntimeError("report failed")\n')
        self.run_lab(4, "lab: missing-evidence: report.py failed")

    def test_a_missing_shell_is_infrastructure_and_never_behavioural(self):
        result = subprocess.run([self.env["STUB_PYTHON"], str(self.lab / "contract.py"),
                                 "main", "baseline"], env=dict(self.env, PATH=str(self.root / "absent")),
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 5)
        self.assertEqual(result.stderr.strip(),
                         "lab: infrastructure: runner could not complete (FileNotFoundError)")

    def test_a_failed_build_is_infrastructure(self):
        self.run_lab(5, "lab: infrastructure: runner exited 5", STUB_CARGO_FAIL="1")

    def test_a_failed_collector_is_infrastructure(self):
        self.run_lab(5, "lab: infrastructure: runner exited 5", STUB_DOCKER_FAIL="1")

    def test_a_lab_exception_is_infrastructure_even_when_it_returns_one(self):
        self.run_lab(5, "lab: infrastructure: runner exited 5", STUB_LAB_FAIL="1")

    def test_exploration_is_never_reported_as_a_pass(self):
        self.meta["scenario"] = "summaries-off-vs-on"
        self.record(1)
        result = self.run_lab(0, "lab: exploratory: exploratory: not a regression assertion")
        self.check_job(result, "exploratory", 0)
        self.assertIn("exploratory: not a regression assertion", result.stdout.splitlines())
        verdict = json.loads(next((self.lab / "runs").glob("*/verdict.json")).read_text())
        self.assertEqual(verdict["outcome"], "exploratory")
        self.assertFalse(any(a["required"] for a in verdict["assertions"]))

    def test_diagnostic_collection_does_not_enforce_a_behavioural_failure(self):
        result = self.run_lab(0, "lab: fail: no reply waited on a summary", "--diagnostic")
        self.assertIn("diagnostic: verdict not enforced", result.stdout.splitlines())

    def test_slot_resume_without_slot_evidence_is_exploratory(self):
        self.meta["scenario"] = "restart-mid-summary"
        self.record(1)
        self.run_lab(0, "lab: exploratory: exploratory: not a regression assertion")
        verdict = json.loads(next((self.lab / "runs").glob("*/verdict.json")).read_text())
        self.assertEqual(verdict["assertions"][-1]["result"], "not-applicable")

    def test_diagnostic_mode_is_recorded_in_the_human_summary(self):
        self.meta["diagnostic"] = True
        self.record(16000)
        self.run_lab(0, "lab: fail: no reply waited on a summary", "--diagnostic")
        summary = next((self.lab / "runs").glob("*/summary.md")).read_text()
        self.assertIn("diagnostic: verdict not enforced", summary.splitlines())

    def test_no_turns_are_missing_evidence(self):
        (self.recorded / "latency.csv").write_text("kind,conversation,phase,wall_ms,summary_in_flight\n")
        self.run_lab(4, "lab: missing-evidence: report.py failed")

    def test_usage_errors_keep_code_two(self):
        self.run_lab(2, "lab: usage: invalid arguments", "--bogus")


if __name__ == "__main__":
    unittest.main(verbosity=2)
