#!/usr/bin/env python3
import argparse
import json
import os
from pathlib import Path
import shlex
import shutil
import sys

HERE = Path(__file__).resolve().parent
PROVIDER = HERE.parent / "providers" / "cli-probe-provider.wasm"
CATALOG = HERE / "catalog.yaml"
SCOPE = ("Same-UID, read-only development only: both daemons run as you, so anything running as "
         "you can read this setup and rewrite its policy. Give provider secrets or write "
         "capabilities separate daemon UIDs instead.")
MODEL_KEY_ENV = "OPENROUTER_API_KEY"
PRINCIPAL = "you"
SUBJECT = "drn:tel:number::15550000001"
PRETEND = {name: f"drn:fauxlack:user:acme:u{name}" for name in ("alice", "bob")}
AGENT = "starter"
HELLO = "shout hello"
REFUSED = "run `probe reverse --text hello` and quote what it prints"

OPENROUTER = f"""\
  - name: openrouter
    kind: openrouter
    model: openai/gpt-4o-mini
    apiKeyEnv: {MODEL_KEY_ENV}
    timeoutMs: 120000
    classes: [reasoning]
"""


def q(value):
    return json.dumps(str(value))


def broker_yaml(directory, uid):
    people = "".join(f"  {name}:\n    subjects: [{q(subject)}]\n"
                     for name, subject in {PRINCIPAL: SUBJECT, **PRETEND}.items())
    return f"""\
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: {q(directory / "broker.sock")}
policiesPath: policies.cedar
strict: true
providers:
  - providers/cli-probe-provider.wasm
identities:
  - uid: {uid}
    principal: dekopon-gatewayd
    actor: {{type: service, principal: dekopon-gatewayd}}
    attestor: {{namespaces: ["drn:tel:number:*:*", "drn:fauxlack:user:acme:*"]}}
principals:
{people}capabilities:
  cli-probe:
    constraints: {{timeoutMs: 10000}}
    capabilities:
      cli-probe.upper: {{}}
"""


POLICIES = "\n".join(f"""\
@id("{name}-may-prompt-{AGENT}")
permit(principal == Dekopon::Principal::"{name}",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"{AGENT}")
when {{ context has via && context.via == "dekopon-gatewayd" }};

@id("{name}-{AGENT}-cli-probe-upper")
permit(principal == Dekopon::Principal::"{name}",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when {{ context has via && context.via == "dekopon-gatewayd"
     && context has agent && context.agent == "{AGENT}" }};
""" for name in (PRINCIPAL, *PRETEND))

def gatewayd_yaml(directory, uid, models=OPENROUTER, allowed_subjects=(SUBJECT,)):
    return f"""\
apiVersion: dekopon.dev/gatewayd/v1alpha1
catalogPath: catalog.yaml
broker:
  socketPath: {q(directory / "broker.sock")}
  serverUid: {uid}
transports:
  - name: local
    kind: local
    allowedSubjects: {json.dumps(allowed_subjects)}
    socketPath: {q(directory / "local.sock")}
  - {{name: pretend, kind: fauxlack, server: acme, bot: udekopon}}
# A pretend chat that `dekopon-gatewayd fauxlack` posts to. The broker's policy names alice and bob,
# and nothing names carol, so the agent refuses that person.
fauxlack:
  socketPath: {q(directory / "fauxlack.sock")}
  servers:
    - id: acme
      users:
        - {{id: ualice, name: alice}}
        - {{id: ubob, name: bob}}
        - {{id: ucarol, name: carol}}
        - {{id: udekopon, name: dekopon, bot: true}}
      channels:
        - {{id: cteam, name: team, members: [ualice, ubob, ucarol, udekopon]}}
      directMessages:
        - {{id: gteam, members: [ualice, ubob, ucarol, udekopon]}}
        - {{id: dalice, members: [ualice, udekopon]}}
        - {{id: dbob, members: [ubob, udekopon]}}
        - {{id: dcarol, members: [ucarol, udekopon]}}
models:
{models}routes:
  - transport: local
    conversation: {{kind: [directMessage]}}
    agent: {AGENT}
    memory: {{mode: persistent}}
  - transport: pretend
    conversation: {{kind: [directMessage, groupDirectMessage]}}
    agent: {AGENT}
    memory: {{mode: persistent}}
  - transport: pretend
    conversation: {{kind: [channel], container: acme, ids: [cteam]}}
    agent: {AGENT}
    memory: {{mode: persistent}}
sessions:
  maxConcurrent: 1
  memory: {{path: {q(directory / "journal")}}}
  assets: {{path: {q(directory / "assets")}}}
  durable: {{path: {q(directory / "state" / "state.sqlite")}}}
shutdownGraceMs: 15000
"""


def write(path, text):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        handle.write(text)
    os.chmod(path, 0o600)


def render(directory):
    directory = Path(os.path.abspath(directory))
    try:
        os.mkdir(directory, 0o700)
    except FileExistsError:
        raise SystemExit(f"render.py: {directory} exists; choose a new path, nothing was written")
    os.chmod(directory, 0o700)
    uid = os.getuid()
    for sub in ("providers", "state", "logs"):
        os.mkdir(directory / sub, 0o700)
    shutil.copyfile(PROVIDER, directory / "providers" / PROVIDER.name)
    os.chmod(directory / "providers" / PROVIDER.name, 0o600)
    write(directory / "broker.yaml", broker_yaml(directory, uid))
    write(directory / "policies.cedar", POLICIES)
    write(directory / "gatewayd.yaml", gatewayd_yaml(directory, uid))
    write(directory / "catalog.yaml", CATALOG.read_text())
    return directory


def next_steps(directory):
    def path(name):
        return shlex.quote(str(directory / name))

    def message(text):
        return json.dumps({"subject": SUBJECT, "text": text})

    return f"""\
Rendered {directory}

Run each in its own terminal, in order. The second hides your key:
  dekopon-brokerd --config {path("broker.yaml")}
  echo 'OpenRouter key:' && {MODEL_KEY_ENV}="$(read -rs key && printf %s "$key")" dekopon-gatewayd --config {path("gatewayd.yaml")}
  nc -U {path("local.sock")}

Paste this into nc and leave it open until HELLO comes back:
  {message(HELLO)}

Then this, refused because policies.cedar and broker.yaml grant only upper:
  {message(REFUSED)}"""


def main():
    parser = argparse.ArgumentParser(
        description="Render a dekopon-brokerd and dekopon-gatewayd setup on the cli-probe provider "
                    "into a new 0700 directory, then print how to run it. " + SCOPE)
    parser.add_argument("dir", help="setup directory to create; an existing path is refused")
    args = parser.parse_args()
    print(SCOPE)
    directory = render(args.dir)
    print(next_steps(directory))


if __name__ == "__main__":
    sys.exit(main())
