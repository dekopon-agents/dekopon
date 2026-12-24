#!/usr/bin/env python3
"""Real daemon fixture; only the OpenAI-compatible model is a loopback stand-in."""
import argparse
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import shlex
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import termios
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import render  # noqa: E402

CREDENTIAL = "native-readonly-loopback-credential"
UNMAPPED = "drn:tel:number::15550000002"
UNLISTED = "drn:tel:number::15550000003"
FILE = "+ a line only the attached diff has"
REMEMBER = "Earlier you said HELLO."
REFUSAL = "cli-probe.reverse isn't granted"
SUMMARY = "Write only new additive summary information"


class Failed(Exception):
    pass


def expect(condition, message):
    if not condition:
        raise Failed(message)


def workspace_version():
    text = (render.HERE.parents[1] / "Cargo.toml").read_text()
    section = text.split("[workspace.package]", 1)[1]
    return re.search(r'^version\s*=\s*"([^"]+)"', section, re.M).group(1)


def rows(database):
    connection = sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)
    try:
        tables = [name for (name,) in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return {table: sorted(map(repr, connection.execute(f'SELECT * FROM "{table}"')))
                for table in tables}
    finally:
        connection.close()


def tree(directory):
    digest = {}
    for path in sorted(directory.rglob("*")):
        info = path.lstat()
        body = path.read_bytes() if stat.S_ISREG(info.st_mode) else b""
        digest[str(path)] = (stat.S_IMODE(info.st_mode), hashlib.sha256(body).hexdigest())
    return digest


class Model:
    def __init__(self):
        self.calls = []
        self.summaries = 0
        self.failures = []
        self.held = threading.Event()
        self.release = threading.Event()
        model = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_POST(self):
                try:
                    self.connection.settimeout(10)
                    expect(self.path == "/v1/chat/completions", "unexpected model path")
                    expect(self.headers.get("Authorization") == "Bearer " + CREDENTIAL,
                           "stand-in key missing")
                    size = int(self.headers.get("Content-Length", "0"))
                    expect(0 < size <= 4 * 1048576, "model request bound")
                    request = json.loads(self.rfile.read(size))
                    if SUMMARY in (request["messages"][0].get("content") or ""):
                        model.summaries += 1
                        message = {"role": "assistant", "content": "A summary.", "tool_calls": []}
                    else:
                        model.calls.append(request)
                        if "fail this turn" in request["messages"][-1].get("content", ""):
                            self.send_error(400, "deliberate model refusal")
                            return
                        if "hold this turn" in request["messages"][-1].get("content", ""):
                            model.held.set()
                            expect(model.release.wait(60), "a held turn was never released")
                            message = {"role": "assistant", "content": "a draft", "tool_calls": []}
                        else:
                            message = model.answer(request["messages"])
                    body = json.dumps({"choices": [{"message": message}]}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    expect(model.held.is_set(), "the gateway hung up on a turn nobody stopped")
                except Exception as error:
                    model.failures.append(f"{type(error).__name__}: {error}")
                    self.send_error(500, "stand-in rejected request")

        self.server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @staticmethod
    def answer(messages):
        last = messages[-1]
        if last.get("role") == "tool":
            content = last.get("content") or ""
            if REFUSAL in content:
                return {"role": "assistant", "content": content, "tool_calls": []}
            expect("HELLO" in content, "cli-probe output missing from the tool result")
            return {"role": "assistant", "content": "HELLO", "tool_calls": []}
        text = last.get("content") or ""
        if "remember" in text:
            history = json.dumps(messages[:-1])
            expect("HELLO" in history, "the earlier turn did not survive the restart")
            return {"role": "assistant", "content": REMEMBER, "tool_calls": []}
        command = re.search(r"`(probe .*?)`", text)
        shout = re.search(r"shout (\w+)", text)
        command = command.group(1) if command else "probe upper --text " + (shout.group(1) if shout else "hello")
        calls = [("bash", {"command": command})]
        attached = re.search(r"chat-asset:(\d+)", text)
        if attached:
            calls.insert(0, ("fetch_chat_asset", {"id": int(attached.group(1))}))
        return {"role": "assistant", "content": None, "tool_calls": [{
            "id": f"call-{len(messages)}-{name}", "type": "function", "function": {
                "name": name, "arguments": json.dumps(arguments)}} for name, arguments in calls]}

    def models_block(self):
        return f"""\
  - name: stand-in
    kind: openaiCompatible
    model: stand-in
    endpoint: http://127.0.0.1:{self.server.server_port}/v1
    apiKeyEnv: {render.MODEL_KEY_ENV}
    timeoutMs: 30000
    stream: false
    classes: [reasoning]
"""

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=12)


class Run:
    def __init__(self, binaries, directory):
        self.binaries = binaries
        self.directory = directory
        self.processes = []
        self.results = []

    def step(self, name, action):
        started = time.monotonic()
        try:
            detail = action()
        except Exception as error:
            self.results.append((name, "FAIL", f"{type(error).__name__}: {error}"))
            print(f"FAIL  {name}: {type(error).__name__}: {error}", flush=True)
            raise
        seconds = time.monotonic() - started
        self.results.append((name, "PASS", detail or ""))
        print(f"PASS  {name} ({seconds:.1f}s){' ' + detail if detail else ''}", flush=True)

    def binary(self, name):
        return str(self.binaries / name)

    def env(self, extra=None):
        env = {"PATH": os.defpath, "HOME": str(self.directory)}
        env.update(extra or {})
        return env

    def start(self, name, config, log, env=None):
        stderr = os.fdopen(os.open(self.directory / "logs" / f"{log}.stderr",
                                   os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600), "ab")
        process = subprocess.Popen(
            [self.binary(name), "--config", str(config),
             "--log-file", str(self.directory / "logs" / f"{log}.log")],
            env=self.env(env), stdout=subprocess.DEVNULL, stderr=stderr)
        stderr.close()
        self.processes.append(process)
        return process

    def start_printed(self, command, config, stand_in_config, log, path):
        """Run the printed gateway command, with the key typed at its terminal."""
        printed = f"dekopon-gatewayd --config {shlex.quote(str(config))}"
        expect(command.endswith(printed), f"unexpected gateway command {command}")
        ours = shlex.join(["exec", "dekopon-gatewayd", "--config", str(stand_in_config),
                           "--log-file", str(self.directory / "logs" / f"{log}.log")])
        keyboard, terminal = os.openpty()
        try:
            process = subprocess.Popen(
                ["bash", "-c", command.removesuffix(printed) + ours], stdin=terminal,
                env=self.env({"PATH": f"{self.binaries}{os.pathsep}{os.defpath}"}),
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.processes.append(process)
            end = time.monotonic() + 10
            while termios.tcgetattr(terminal)[3] & termios.ECHO:
                expect(time.monotonic() < end, "the gateway command never hid its key prompt")
                time.sleep(0.05)
            os.write(keyboard, CREDENTIAL.encode() + b"\n")
            self.ready(process, path)
        finally:
            os.close(terminal)
            os.close(keyboard)
        return process

    def ready(self, process, path, deadline=120):
        end = time.monotonic() + deadline
        while time.monotonic() < end:
            expect(process.poll() is None, f"daemon exited {process.returncode} before {path.name}")
            if path.exists():
                info = path.lstat()
                expect(stat.S_ISSOCK(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600,
                       f"{path.name} is not a private socket")
                expect(info.st_uid == os.getuid(), f"{path.name} owner mismatch")
                return
            time.sleep(0.1)
        raise Failed(f"{path.name} never appeared")

    def refused(self, process, deadline=60):
        try:
            code = process.wait(timeout=deadline)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise Failed("daemon kept running instead of refusing")
        expect(code != 0, "daemon exited 0 instead of refusing")
        return code

    def stop(self, process):
        process.terminate()
        try:
            process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise Failed("daemon missed its shutdown deadline")
        expect(process.returncode == 0, f"daemon stopped with {process.returncode}")

    def log(self, name):
        return (self.directory / "logs" / name).read_text(errors="replace")

    def kill_all(self):
        for process in reversed(self.processes):
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def ask(path, subject, text):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(120)
        client.connect(str(path))
        client.sendall((json.dumps({"subject": subject, "text": text}) + "\n").encode())
        reply = {}
        with client.makefile("rb") as reader:
            while not reply.keys() & {"reply", "outcome"}:
                line = reader.readline(65537)
                expect(line.endswith(b"\n"), "no complete reply line")
                reply = json.loads(line)
    expect(re.fullmatch(r"[0-9a-f]{32}", reply.get("traceId", "")) and reply["traceId"] != "0" * 32,
           f"missing or invalid traceId in {reply}")
    return reply


def interrupted(_signum, _frame):
    raise Failed("interrupted")


def validate(binaries, directory):
    run = Run(binaries, directory)
    model = Model()
    version = workspace_version()
    smoke = directory / "smoke-gatewayd.yaml"
    restricted = directory / "restricted-gatewayd.yaml"
    wrong_uid = directory / "smoke-wrong-server-uid.yaml"
    broker_config = directory / "broker.yaml"
    gateway_config = directory / "gatewayd.yaml"
    local = directory / "local.sock"
    broker_sock = directory / "broker.sock"
    stand_in = {render.MODEL_KEY_ENV: CREDENTIAL}
    database = directory / "state" / "state.sqlite"
    state = {}

    traces = {}

    def turn(name, subject, text):
        reply = ask(local, subject, text)
        expect(reply["traceId"] not in traces.values(), f"{name} reused another message's trace")
        traces[name] = reply["traceId"]
        return reply["reply"]

    def versions():
        for name in ("dekopon-brokerd", "dekopon-gatewayd"):
            out = subprocess.run([run.binary(name), "--version"], capture_output=True, text=True,
                                 check=True).stdout.split()
            expect(out[-1] == version, f"{name} is {out[-1]}; this checkout's cli-probe needs {version}")
        return version

    def rendered():
        out = subprocess.run([sys.executable, str(render.HERE / "render.py"), str(directory)],
                             capture_output=True, text=True)
        expect(out.returncode == 0, out.stderr.strip())
        expect(out.stdout.splitlines()[0] == render.SCOPE, "first output line is not the scope")
        printed = [line.strip() for line in out.stdout.splitlines() if line.startswith("  ")]
        expect(len(printed) == 5, f"wanted three commands and two JSON lines, got {printed}")
        broker_command, state["gateway command"], nc_command, *lines = printed
        expect(broker_command == f"dekopon-brokerd --config {shlex.quote(str(broker_config))}",
               f"unexpected broker command {broker_command}")
        expect(nc_command == f"nc -U {shlex.quote(str(local))}", f"unexpected nc command {nc_command}")
        state["lines"] = [json.loads(line) for line in lines]
        expect(stat.S_IMODE(directory.stat().st_mode) == 0o700, "setup directory is not 0700")
        uid = os.getuid()
        render.write(restricted, render.gatewayd_yaml(directory, uid, model.models_block(), [UNMAPPED]))
        render.write(smoke, render.gatewayd_yaml(directory, uid, model.models_block(),
                                                [render.SUBJECT, UNMAPPED]))
        render.write(wrong_uid, render.gatewayd_yaml(directory, uid + 1, model.models_block()))

    def existing_untouched():
        before = tree(directory)
        out = subprocess.run([sys.executable, str(render.HERE / "render.py"), str(directory)],
                             capture_output=True, text=True)
        expect(out.returncode != 0, "render.py overwrote an existing directory")
        expect(tree(directory) == before, "render.py changed an existing directory")

    def checks():
        for name, config in (("dekopon-brokerd", broker_config), ("dekopon-gatewayd", gateway_config),
                             ("dekopon-gatewayd", smoke)):
            out = subprocess.run([run.binary(name), "check", str(config)], capture_output=True,
                                 text=True, env=run.env())
            expect(out.returncode == 0, f"{name} check {config.name}: {out.stdout}{out.stderr}")

    def unsafe_mode():
        policy = directory / "policies.cedar"
        policy.chmod(0o664)
        try:
            run.refused(run.start("dekopon-brokerd", broker_config, "refused-unsafe-mode"))
        finally:
            policy.chmod(0o600)
        reason = run.log("refused-unsafe-mode.stderr")
        expect("policies.cedar" in reason and "group/world writable" in reason,
               f"refused for another reason: {reason}")
        expect(not broker_sock.exists(), "broker bound a socket over an unsafe policy file")

    def start_broker():
        state["broker"] = run.start("dekopon-brokerd", broker_config, "brokerd")
        run.ready(state["broker"], broker_sock)
        out = subprocess.run([run.binary("dekopon-brokerd"), "probe", "--socket", str(broker_sock)],
                             capture_output=True, text=True, env=run.env(), timeout=60)
        expect(out.returncode == 0, f"probe: {out.stdout}{out.stderr}")

    def missing_key(value):
        def refusal():
            env = {} if value is None else {render.MODEL_KEY_ENV: value}
            run.refused(run.start("dekopon-gatewayd", gateway_config, "refused-key", env))
            reason = "is not set" if value is None else "is set to an empty value"
            expect(f"{render.MODEL_KEY_ENV} {reason}" in run.log("refused-key.log"),
                   "refusal does not name the key variable")
            expect(not local.exists(), "gateway bound its socket without a model key")
        return refusal

    def wrong_server_uid():
        run.refused(run.start("dekopon-gatewayd", wrong_uid, "refused-server-uid", stand_in))
        expect("unsafe permissions or ownership" in run.log("refused-server-uid.log"),
               "gateway refused for a reason other than the broker's UID")
        expect(not model.calls, "model contacted despite the wrong serverUid")

    def start_gateway():
        state["gateway"] = run.start_printed(state["gateway command"], gateway_config, smoke, "gatewayd", local)

    def unlisted():
        gateway = run.start("dekopon-gatewayd", restricted, "gatewayd", stand_in)
        run.ready(gateway, local)
        reply = turn("unlisted", render.SUBJECT, "shout hello")
        run.stop(gateway)
        expect(reply.startswith("This subject is not listed in allowedSubjects."), f"unexpected refusal {reply}")
        expect(not model.calls and not model.summaries and not model.failures,
               "model contacted for a broker-mapped but unlisted subject")

    def unmapped():
        reply = turn("unmapped", UNMAPPED, "shout hello")
        expect(not model.calls and not model.summaries and not model.failures,
               "model contacted for an unmapped subject")
        expect(reply and "HELLO" not in reply, "unmapped subject got an answer")

    def hello():
        before = len(model.calls)
        reply = turn("hello", **state["lines"][0])
        expect(not model.failures, "; ".join(model.failures))
        expect(len(model.calls) - before == 2, f"{len(model.calls) - before} model calls, wanted 2")
        expect(reply == "HELLO", f"unexpected reply {reply}")
        return traces["hello"]

    def reverse():
        reply = turn("reverse", **state["lines"][1])
        expect(not model.failures, "; ".join(model.failures))
        expect(REFUSAL in reply, f"unexpected reply {reply}")

    def journal_exists():
        files = list((directory / "journal" / render.AGENT).glob("*.jsonl"))
        expect(any("HELLO" in p.read_text() for p in files), "the HELLO turn is not in the journal")
        state["journal"] = {str(p): p.stat().st_size for p in files}
        state["rows"] = rows(database)
        expect(any(state["rows"].values()), "durable state is empty")

    def stop_both():
        run.stop(state.pop("gateway"))
        run.stop(state.pop("broker"))
        expect(not local.exists() and not broker_sock.exists(), "a socket outlived its daemon")

    def state_survived():
        run.stop(state.pop("gateway"))
        expect(rows(database) == state["rows"], "durable state changed across the restart")
        start_gateway()

    def survived():
        for path, size in state["journal"].items():
            expect(Path(path).is_file() and Path(path).stat().st_size >= size, f"{path} lost data")
        before = len(model.calls)
        reply = turn("recall", render.SUBJECT, "remember what you said?")
        expect(not model.failures, "; ".join(model.failures))
        expect(reply == REMEMBER, f"unexpected reply after restart {reply}")
        expect(len(model.calls) - before == 1, f"{len(model.calls) - before} model calls, wanted 1: "
               + json.dumps([[m.get("role"), (m.get("content") or "")[:60]] for c in model.calls[before:]
                             for m in c["messages"][-2:]]))

    def chat(*arguments, subject=render.SUBJECT):
        return subprocess.Popen(
            [run.binary("dekopon-gatewayd"), "chat", "--as", subject, "-c", "review",
             "--socket", str(local), *arguments],
            env=run.env(), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True)

    def ended(process, code, out="", err=""):
        stdout, stderr = process.communicate(timeout=60)
        expect(process.returncode == code and stdout == out and err in stderr,
               f"exit {process.returncode}, wanted {code}: {stdout!r} {stderr!r}")
        return stderr

    def chat_with_file():
        diff = directory / "diff.txt"
        diff.write_text(FILE + "\n")
        # The turn before this one may still be writing its history in the one session there is.
        for _ in range(50):
            asked = chat("--file", str(diff), "What would bite us here?")
            if asked.wait(timeout=60) != 3:
                break
            asked.communicate()
            time.sleep(0.2)
        stderr = ended(asked, 0, "HELLO\n")
        expect(not model.failures, "; ".join(model.failures))
        expect(FILE in json.dumps(model.calls[-1]["messages"]), "the agent never read the file")
        traces["chat"] = re.match(r"trace ([0-9a-f]{32})\n", stderr).group(1)
        return traces["chat"]

    def chat_json():
        stdout, stderr = chat("--json", "shout hello").communicate(timeout=60)
        lines = [json.loads(line) for line in stdout.splitlines()]
        expect(lines and lines[-1].get("outcome") == "answered", f"unexpected lines {stdout!r} {stderr!r}")
        named = {line.get("traceId") for line in lines}
        expect(len(named) == 1 and None not in named, f"one turn named {named}")
        traces["json"] = named.pop()
        return traces["json"]

    def held_turn():
        model.held.clear()
        model.release.clear()
        process = chat("hold this turn")
        run.processes.append(process)
        expect(model.held.wait(60), "the held turn never reached the model")
        return process

    def chat_steers():
        def admissions():
            return run.log("gatewayd.log").count('"audit.event":"gateway.admission"')

        first = held_turn()
        before = admissions()
        second = chat("only the tests")
        run.processes.append(second)
        end = time.monotonic() + 20
        while admissions() == before and time.monotonic() < end:
            time.sleep(0.1)
        model.release.set()
        ended(second, 0, err="Joined the turn")
        ended(first, 0, "HELLO\n")
        expect(any("only the tests" in json.dumps(call["messages"][-1]) for call in model.calls),
               "the second message never reached the running turn")

    def chat_stops():
        first = held_turn()
        ended(chat("--stop"), 0)
        ended(first, 4, err="Stopped.")
        model.release.set()

    def chat_refuses():
        before = len(model.calls)
        ended(chat("hello", subject=UNLISTED), 2, err="not listed in allowedSubjects")
        ended(chat("x" * 20000), 2, err="send it as a file")
        for extra, reason in (({"colour": "red"}, "unknown field `colour`"),
                              ({"conversation": {"kind": "channel", "id": "nowhere"}}, "No route")):
            request = json.dumps({"subject": render.SUBJECT, "text": "hello", **extra})
            out = subprocess.run([run.binary("dekopon-gatewayd"), "chat", "--pipe", "--socket", str(local)],
                                 env=run.env(), input=request, capture_output=True, text=True, timeout=60)
            expect(out.returncode == 2 and reason in out.stdout, f"{out.returncode}: {out.stdout}{out.stderr}")
        expect(len(model.calls) == before, "a refused message reached the model")

    def failed_turn():
        before = len(model.calls)
        reply = turn("failure", render.SUBJECT, "fail this turn")
        expect(len(model.calls) == before + 1 and not model.failures, "expected one model rejection")
        expect(reply.startswith("Stopped:"), f"unexpected failure reply {reply}")
        return traces["failure"]

    def correlated():
        def records(name):
            return [json.loads(line) for line in run.log(name).splitlines() if line.startswith("{")]

        gateway = records("gatewayd.log")
        broker = records("brokerd.log")
        expect(any(r.get("trace_id") == traces["unlisted"] and r.get("reason") == "subject-not-allowed"
                   for r in gateway), "no gateway refusal for the unlisted subject")
        expect(not any(r.get("trace_id") == traces["unlisted"] for r in broker),
               "unlisted subject reached the broker")
        for name, outcome in (("unmapped", "unauthorized"), ("hello", "answered"),
                              ("recall", "answered"), ("failure", "failed"), ("chat", "answered"),
                              ("json", "answered")):
            trace = traces[name]
            expect(any(r.get("trace_id") == trace and r.get("audit.event") == "reply.delivered"
                       and r.get("outcome") == outcome for r in gateway), f"{name}: missing gateway reply")
            expect(any(r.get("trace_id") == trace for r in broker), f"{name}: missing broker trace")
        expect(any(r.get("trace_id") == traces["unmapped"] and r.get("error.type") == "unmapped-subject"
                   and r.get("subject") == UNMAPPED for r in broker), "missing broker refusal")
        expect(any(r.get("trace_id") == traces["hello"] and r.get("audit.event") == "broker.execution"
                   and r.get("capability.id") == "cli-probe.upper" and r.get("outcome") == "Succeeded"
                   and r.get("principal") == render.PRINCIPAL for r in broker), "missing probe execution")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        run.step("binaries match the checkout version", versions)
        run.step("render a new 0700 setup", rendered)
        run.step("refuse: existing setup directory left untouched", existing_untouched)
        run.step("both checks pass", checks)
        run.step("refuse: unsafe path mode", unsafe_mode)
        run.step("broker starts and probe answers", start_broker)
        run.step("refuse: missing model key at boot", missing_key(None))
        run.step("refuse: blank model key at boot", missing_key(""))
        run.step("refuse: wrong serverUid", wrong_server_uid)
        run.step("refuse: broker-mapped subject absent from the local list before the model", unlisted)
        run.step("gateway starts on the loopback stand-in", start_gateway)
        run.step("refuse: unmapped subject before the model", unmapped)
        run.step("hello comes back HELLO through the broker", hello)
        run.step("refuse: the printed reverse line, by name", reverse)
        run.step("both stop cleanly", stop_both)
        run.step("journal and state exist", journal_exists)
        run.step("broker restarts and probe answers", start_broker)
        run.step("gateway restarts", start_gateway)
        run.step("durable state survives the restart", state_survived)
        run.step("journal recall survives the restart", survived)
        run.step("model failure returns a trace ID", failed_turn)
        run.step("chat: a question with a file is answered", chat_with_file)
        run.step("chat: --json gives every line of a turn one trace id", chat_json)
        run.step("chat: a second terminal steers the running turn", chat_steers)
        run.step("chat: --stop ends the turn with exit 4", chat_stops)
        run.step("chat: every refusal says why, exits 2 and asks no model", chat_refuses)
        run.step("both stop cleanly after restart", stop_both)
        run.step("reply trace IDs find the matching daemon logs", correlated)
    except Exception:
        run.kill_all()
        return 1
    finally:
        model.close()
    print(f"OK: {len(run.results)} steps passed against {version} in {directory}")
    return 0


def main():
    parser = argparse.ArgumentParser(
        description="Render the native read-only starter into NEW_DIR and smoke-test it against "
                    "release binaries: both checks, broker probe, a hello turn through the real "
                    "broker with a loopback model stand-in, restart persistence, and refusals. "
                    "Loopback only; no paid model calls. " + render.SCOPE)
    parser.add_argument("binaries", type=Path, help="directory holding dekopon-brokerd and dekopon-gatewayd")
    parser.add_argument("dir", type=Path, help="new setup directory; an existing path is refused")
    args = parser.parse_args()
    directory = Path(os.path.abspath(args.dir))
    if directory.exists():
        parser.error(f"{directory} exists")
    return validate(args.binaries.resolve(), directory)


if __name__ == "__main__":
    sys.exit(main())
