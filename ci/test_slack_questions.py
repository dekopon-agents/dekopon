from contextlib import ExitStack
import http.server
import importlib
import json
from pathlib import Path
import shlex
import shutil
import tempfile
import threading
import unittest

from model_fixture import bash_call, completion, latest_user_lines, read_messages
from slack_socket_fixture import SlackSocketFixture

fixture = importlib.import_module("slack-rollback-rehearsal")
REPO = Path(__file__).resolve().parents[1]
QUESTION = {
    "question": "Which implementation?",
    "choices": ["Keep the loop", "Use an iterator"],
    "snippet": "for i in 0..n { visit(i); }",
    "diff_url": "https://example.org/change/7.diff",
}


class Questions(unittest.TestCase):
    def test_choice_continues_only_the_requesters_task_once(self):
        calls = []

        class Model(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_POST(self):
                messages = read_messages(self, fixture.MODEL_KEY, fixture.contains_credential)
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
        slack = self.enterContext(SlackSocketFixture(fixture.APP_TOKEN, fixture.BOT_TOKEN,
                                                     (fixture.MODEL_KEY,)))
        shutil.copyfile(REPO / "examples/providers/http-probe-provider.wasm", root / "provider.wasm")
        fixture.configure(root, slack.endpoint, server.server_port)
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
        fixture.write_json(broker_path, broker_config)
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
        fixture.write_json(config, gateway_config)
        env = {"PATH": "/usr/bin:/bin", "TMPDIR": str(root), "RUST_LOG": "info"}
        exits = {}
        binaries = REPO / "target/debug"
        brokers = self.enterContext(ExitStack())

        def start_broker(name):
            broker, log = brokers.enter_context(fixture.daemon(root, name, "broker", binaries / "dekopon-brokerd", env, exits))
            fixture.wait_for(lambda: (root / "broker.sock").is_socket(), "broker socket", 60, (broker,))
            return log

        start_broker("first")
        gateway_env = dict(env, FIXTURE_SLACK_APP_TOKEN=fixture.APP_TOKEN, FIXTURE_SLACK_BOT_TOKEN=fixture.BOT_TOKEN,
                           FIXTURE_MODEL_KEY=fixture.MODEL_KEY)

        def gateway(name):
            return fixture.daemon(root, name, "gateway", binaries / "dekopon-gatewayd", gateway_env, exits)

        def ask(request):
            envelope, ts = slack.emit_mention(fixture.USER, request)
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
            timestamp = slack.press(fixture.USER, post, 1)
            slack.press(fixture.USER, post, 0)
            edit = slack.wait_edit(timestamp)
            self.assertEqual(edit["blocks"][-1]["text"]["text"], "Selected: Use an iterator")
            self.assertNotIn("actions", [block["type"] for block in edit["blocks"]])
            slack.wait_reply("Using an iterator.", post["thread_ts"])
            self.assertIn("Refactor the visitor.", calls[2])
            self.assertNotIn("Cancel this decision.", calls[2])
            self.assertIn("Question: Which implementation?", calls[2])
            stop, _ = slack.send_stop(fixture.USER, cancelled["thread_ts"])
            slack.wait_ack(stop)
            cancelled_ts = slack.press(fixture.USER, cancelled, 1)
            self.assertEqual(slack.wait_edit(cancelled_ts)["text"], "Question cancelled.")
            stopped = ask("Stop this in chat.")
            stop, _ = slack.emit_mention(fixture.USER, "stop", thread_ts=stopped["thread_ts"])
            slack.wait_ack(stop)
            stopped_ts = slack.press(fixture.USER, stopped, 1)
            self.assertEqual(slack.wait_edit(stopped_ts)["text"], "Question cancelled.")
            pending = ask("Leave this question open.")
            revoked = ask("Check permission again.")
            brokers.close()
            policy.write_text(prompt_only)
            start_broker("without-ask")
            envelope, ts = slack.emit_mention(fixture.USER, "Ask without permission.")
            slack.wait_ack(envelope)
            refused = slack.wait_reply(thread_ts=ts)
            self.assertIn("Not authorized: gateway-actions.ask.", refused["text"])
            self.assertNotIn("actions", [block["type"] for block in refused.get("blocks", [])])
            brokers.close()
            policy.write_text(prompt_only.replace("permit(", "forbid(", 1))
            log = start_broker("revoked")
            slack.press(fixture.USER, revoked, 1)
            fixture.wait_for(lambda: any(event.get("event") == "broker_capabilities_refused"
                                         and event.get("error.type") == "agent-denied"
                                         and event.get("subject") == fixture.SUBJECT
                                         for event in fixture.events(log)), "revoked prompt refusal", 15)
        slack.wait_disconnected()
        slack.expect_reconnect()
        brokers.close()
        policy.write_text(prompt_only)
        start_broker("restored")
        with gateway("second"):
            slack.press("UOTHER", pending, 0)
            timestamp = slack.press(fixture.USER, pending, 1)
            slack.press(fixture.USER, pending, 0)
            edit = slack.wait_edit(timestamp)
            self.assertEqual(edit["blocks"][:-1], pending["blocks"][:-1])
            self.assertEqual(edit["blocks"][-1]["text"]["text"], "Selected: Use an iterator")
            slack.wait_reply("Using an iterator.", pending["thread_ts"])
            self.assertIn("Question: Which implementation?", calls[-1])
        self.assertEqual(len(calls), 9)
        self.assertEqual(len([call for call in slack.calls if call["path"] == "/api/chat.update"]), 5)


if __name__ == "__main__":
    unittest.main()
