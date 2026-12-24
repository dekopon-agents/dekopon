from contextlib import contextmanager, ExitStack
import http.server
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
import unittest

from model_fixture import bash_call, completion, latest_user_lines, read_messages
from slack_socket_fixture import SlackSocketFixture

APP_TOKEN = "xapp-fixture-app"
BOT_TOKEN = "xoxb-fixture-bot"
MODEL_KEY = "fixture-model-key"
USER = "U0123ABC"
TEAM = SlackSocketFixture.TEAM.lower()
CHANNEL = SlackSocketFixture.CHANNEL
SUBJECT = f"drn:slack:user:{TEAM}:{USER.lower()}"
CAPABILITY = "http-probe.fetch"
REPO = Path(__file__).resolve().parents[1]
QUESTION = {
    "question": "Which implementation?",
    "choices": ["Keep the loop", "Use an iterator"],
    "snippet": "for i in 0..n { visit(i); }",
    "diff_url": "https://example.org/change/7.diff",
}


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    path.chmod(0o600)


def contains_credential(value):
    return any(secret in value for secret in (APP_TOKEN, BOT_TOKEN, MODEL_KEY))


def configure(root, slack_endpoint, port):
    host = f"127.0.0.1:{port}"
    socket_path = str(root / "broker.sock")
    write_json(root / "broker.yaml", {
        "apiVersion": "dekopon.dev/brokerd/v1alpha1",
        "socketPath": socket_path, "policiesPath": "policies.cedar", "strict": True,
        "providers": ["provider.wasm"],
        "identities": [{
            "uid": os.getuid(), "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {"namespaces": [f"drn:slack:user:{TEAM}:*"]},
        }],
        "principals": {"fixture-user": {"subjects": [SUBJECT]}},
        "http": {"plaintextHosts": ["127.0.0.1"]},
        "capabilities": {"http-probe": {"capabilities": {CAPABILITY: {"constraints": {
            "timeoutMs": 10000, "http": {
                "allowedHosts": [host], "allowedMethods": ["GET"], "maxRequests": 1,
                "maxRequestBytes": 8192, "maxResponseBytes": 65536, "allowPlaintextLoopback": True,
                "requestTemplates": [{"method": "GET", "path": "/probe"}],
            },
        }}}}},
    })
    write_json(root / "gateway.yaml", {
        "apiVersion": "dekopon.dev/gatewayd/v1alpha1",
        "catalogPath": "agents.yaml",
        "broker": {"socketPath": socket_path, "serverUid": os.getuid()},
        "transports": [{
            "name": "slack", "kind": "slackSocketMode", "endpoint": slack_endpoint,
            "experience": "agent", "appTokenEnv": "FIXTURE_SLACK_APP_TOKEN",
            "botTokenEnv": "FIXTURE_SLACK_BOT_TOKEN",
            "indicators": {"mode": "native", "progress": "auto"},
        }],
        "models": [{
            "name": "stub", "kind": "openaiCompatible", "model": "stub",
            "endpoint": f"http://{host}/v1", "apiKeyEnv": "FIXTURE_MODEL_KEY",
            "timeoutMs": 10000, "classes": ["general"], "stream": False,
        }],
        "routes": [{
            "transport": "slack",
            "conversation": {"kind": "any", "container": TEAM, "ids": [CHANNEL.lower()]},
            "agent": "fixture", "model": "stub",
            "limits": {"maxSteps": 4, "maxCapabilityCalls": 1, "maxDurationMs": 30000},
            "memory": {"mode": "persistent", "summaries": "off"},
        }],
        "sessions": {"memory": {"path": "journal"}, "assets": {"path": "assets"},
                     "maxConcurrent": 4, "maxConversations": 16},
        "shutdownGraceMs": 10000,
    })
    write_json(root / "agents.yaml", {
        "apiVersion": "dekopon.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "fixture"},
        "spec": {"description": "Local question fixture", "enabled": True,
                 "instructions": "Read the loopback probe.", "modelClass": "general"},
        "status": "Ready",
    })
    policy = root / "policies.cedar"
    policy.write_text('''
@id("fixture-prompt")
permit(principal == Dekopon::Principal::"fixture-user",
       action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"fixture")
when { context.via == "dekopon-gatewayd" && context has transport && context.transport == "slack" };
@id("fixture-fetch")
permit(principal == Dekopon::Principal::"fixture-user",
       action == Dekopon::Action::"http-probe.fetch", resource == Dekopon::Provider::"http-probe")
when { context.via == "dekopon-gatewayd" && context has transport && context.transport == "slack"
       && context.agent == "fixture" };
''', encoding="utf-8")
    policy.chmod(0o600)
    for directory in ("journal", "assets"):
        (root / directory).mkdir(mode=0o700)


def events(path):
    with path.open(encoding="utf-8") as log:
        return [json.loads(line) for line in log if line.endswith("\n") and line.startswith("{")]


def wait_for(predicate, description, timeout, processes=()):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Daemon {process.pid} exited with {process.returncode} during {description}")
        result = predicate()
        if result:
            return result
        time.sleep(0.05)
    raise RuntimeError(f"Timed out waiting for {description}")


@contextmanager
def daemon(root, lane, name, binary, env, exits):
    path = root / f"{lane}-{name}.log"
    args = [str(binary), "--worker-threads", "2", "--blocking-threads", "8",
            "--config", str(root / f"{name}.yaml")]
    with path.open("wb") as log:
        process = subprocess.Popen(args, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            yield process, path
        finally:
            running = process.poll() is None
            if running:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            exits[name] = {"pid": process.pid, "exit": process.returncode, "sigterm": running}


class Questions(unittest.TestCase):
    def test_choice_continues_only_the_requesters_task_once(self):
        calls = []

        class Model(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_POST(self):
                messages = read_messages(self, MODEL_KEY, contains_credential)
                _, lines = latest_user_lines(messages)
                calls.append(lines)
                if "Selected: Use an iterator" in lines:
                    message = {"role": "assistant", "content": "Using an iterator."}
                elif messages[-1]["role"] == "tool":
                    message = {"role": "assistant", "content": messages[-1]["content"]}
                else:
                    message = bash_call(shlex.join([
                        "ask", QUESTION["question"], *QUESTION["choices"],
                        "--snippet", QUESTION["snippet"], "--link", QUESTION["diff_url"],
                    ]))
                data = json.dumps(completion(message)).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        server = self.enterContext(http.server.HTTPServer(("127.0.0.1", 0), Model))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(dir=Path("/tmp").resolve())))
        slack = self.enterContext(SlackSocketFixture(APP_TOKEN, BOT_TOKEN, (MODEL_KEY,)))
        shutil.copyfile(REPO / "examples/providers/http-probe-provider.wasm", root / "provider.wasm")
        configure(root, slack.endpoint, server.server_port)
        actions = REPO / "examples/providers/gateway-actions-provider.wasm"
        self.assertTrue(actions.is_file(), f"{actions} is missing; run "
                        "ci/fetch-external-provider-components.sh examples/providers first")
        shutil.copyfile(actions, root / "actions.wasm")
        broker_path = root / "broker.yaml"
        broker_config = json.loads(broker_path.read_text())
        broker_config["providers"].append("actions.wasm")
        broker_config["capabilities"]["gateway-actions"] = {
            "constraints": {"timeoutMs": 2000}, "capabilities": {"gateway-actions.ask": {}},
        }
        write_json(broker_path, broker_config)
        policy = root / "policies.cedar"
        prompt_only = policy.read_text()
        policy.write_text(prompt_only + """
@id("fixture-ask")
permit(principal == Dekopon::Principal::"fixture-user",
       action == Dekopon::Action::"gateway-actions.ask", resource == Dekopon::Provider::"gateway-actions")
when { context.via == "dekopon-gatewayd" && context.agent == "fixture" };
""")
        config = root / "gateway.yaml"
        gateway_config = json.loads(config.read_text())
        gateway_config["routes"][0]["memory"] = {"mode": "oneShot"}
        write_json(config, gateway_config)
        env = {"PATH": "/usr/bin:/bin", "TMPDIR": str(root), "RUST_LOG": "info"}
        exits = {}
        binaries = REPO / "target/debug"
        brokers = self.enterContext(ExitStack())

        def start_broker(name):
            broker, log = brokers.enter_context(daemon(root, name, "broker", binaries / "dekopon-brokerd", env, exits))
            wait_for(lambda: (root / "broker.sock").is_socket(), "broker socket", 60, (broker,))
            return log

        start_broker("first")
        gateway_env = dict(env, FIXTURE_SLACK_APP_TOKEN=APP_TOKEN, FIXTURE_SLACK_BOT_TOKEN=BOT_TOKEN,
                           FIXTURE_MODEL_KEY=MODEL_KEY)

        def gateway(name):
            return daemon(root, name, "gateway", binaries / "dekopon-gatewayd", gateway_env, exits)

        def ask(request):
            envelope, ts = slack.emit_mention(USER, request)
            slack.wait_ack(envelope)
            post = slack.wait_reply(thread_ts=ts)
            slack.wait_status("active", ts)
            statuses = [call["body"]["status"] for call in slack.calls
                        if call["path"] == "/api/agents.sessions.setStatus" and call["body"]["thread_ts"] == ts]
            self.assertIn("processing", statuses)
            self.assertEqual(statuses[-1], "active")
            return post

        with gateway("first"):
            post = ask("Refactor the visitor.")
            question, snippet, link, actions = post["blocks"]
            self.assertEqual(question["text"]["text"], QUESTION["question"])
            self.assertEqual(snippet["elements"][0]["type"], "rich_text_preformatted")
            self.assertEqual(snippet["elements"][0]["elements"][0]["text"], QUESTION["snippet"])
            self.assertEqual(link["elements"][0]["elements"][0]["url"], QUESTION["diff_url"])
            self.assertEqual([button["text"]["text"] for button in actions["elements"]], QUESTION["choices"])
            cancelled = ask("Cancel this decision.")
            slack.press("UOTHER", post, 0)
            timestamp = slack.press(USER, post, 1)
            slack.press(USER, post, 0)
            edit = slack.wait_edit(timestamp)
            self.assertEqual(edit["blocks"][-1]["text"]["text"], "Selected: Use an iterator")
            self.assertNotIn("actions", [block["type"] for block in edit["blocks"]])
            slack.wait_reply("Using an iterator.", post["thread_ts"])
            self.assertIn("Refactor the visitor.", calls[2])
            self.assertNotIn("Cancel this decision.", calls[2])
            self.assertIn("Question: Which implementation?", calls[2])
            stop, _ = slack.send_stop(USER, cancelled["thread_ts"])
            slack.wait_ack(stop)
            cancelled_ts = slack.press(USER, cancelled, 1)
            self.assertEqual(slack.wait_edit(cancelled_ts)["text"], "Question cancelled.")
            stopped = ask("Stop this in chat.")
            stop, _ = slack.emit_mention(USER, "stop", thread_ts=stopped["thread_ts"])
            slack.wait_ack(stop)
            stopped_ts = slack.press(USER, stopped, 1)
            self.assertEqual(slack.wait_edit(stopped_ts)["text"], "Question cancelled.")
            pending = ask("Leave this question open.")
            revoked = ask("Check permission again.")
            brokers.close()
            policy.write_text(prompt_only)
            start_broker("without-ask")
            envelope, ts = slack.emit_mention(USER, "Ask without permission.")
            slack.wait_ack(envelope)
            refused = slack.wait_reply(thread_ts=ts)
            self.assertIn("Not authorized: gateway-actions.ask.", refused["text"])
            self.assertNotIn("actions", [block["type"] for block in refused.get("blocks", [])])
            brokers.close()
            policy.write_text(prompt_only.replace("permit(", "forbid(", 1))
            log = start_broker("revoked")
            slack.press(USER, revoked, 1)
            wait_for(lambda: any(event.get("event") == "broker_capabilities_refused"
                                 and event.get("error.type") == "agent-denied"
                                 and event.get("subject") == SUBJECT
                                 for event in events(log)), "revoked prompt refusal", 15)
        slack.wait_disconnected()
        slack.expect_reconnect()
        brokers.close()
        policy.write_text(prompt_only)
        start_broker("restored")
        with gateway("second"):
            slack.press("UOTHER", pending, 0)
            timestamp = slack.press(USER, pending, 1)
            slack.press(USER, pending, 0)
            edit = slack.wait_edit(timestamp)
            self.assertEqual(edit["blocks"][:-1], pending["blocks"][:-1])
            self.assertEqual(edit["blocks"][-1]["text"]["text"], "Selected: Use an iterator")
            slack.wait_reply("Using an iterator.", pending["thread_ts"])
            self.assertIn("Question: Which implementation?", calls[-1])
        self.assertEqual(len(calls), 9)
        self.assertEqual(len([call for call in slack.calls if call["path"] == "/api/chat.update"]), 5)


if __name__ == "__main__":
    unittest.main()
