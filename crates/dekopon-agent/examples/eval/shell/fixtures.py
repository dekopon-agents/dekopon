"""Synthetic HTTPS responses and a private, single-user benchmark broker."""

import base64
from contextlib import contextmanager
import http.server
import json
import os
import re
import ssl
import subprocess
import threading
import time

SHA = "a" * 40
USER = {"login": "pat-example", "id": 7, "type": "User"}
REPO = {"id": 1, "name": "widgets", "full_name": "acme/widgets", "private": False, "owner": USER,
        "default_branch": "main", "html_url": "https://github.com/acme/widgets"}


def ref(name):
    return {"ref": name, "sha": SHA, "label": "acme:" + name, "repo": REPO, "user": USER}


PR = {"id": 42, "node_id": "PR_42", "number": 42, "state": "open", "draft": False, "merged": False,
      "title": "Make the widget spin", "body": "Spins.\n" * 40, "user": USER,
      "html_url": "https://github.com/acme/widgets/pull/42", "url": "https://api.github.com/x",
      "head": ref("spin"), "base": ref("main"), "labels": [], "assignees": [], "milestone": None,
      "requested_reviewers": [], "requested_teams": [], "mergeable": True, "mergeable_state": "clean",
      "additions": 12, "deletions": 3, "changed_files": 2, "commits": 1, "comments": 0,
      "review_comments": 0, "created_at": "2026-01-02T03:04:05Z", "updated_at": "2026-01-02T03:04:05Z",
      "closed_at": None, "merged_at": None, "merge_commit_sha": SHA, "auto_merge": None}
GQL_PR = {"author": {"login": "pat-example", "__typename": "User"}, "number": 42, "state": "OPEN",
          "reviews": {"nodes": [], "pageInfo": {"hasNextPage": False, "endCursor": None}},
          "comments": {"nodes": [], "pageInfo": {"hasNextPage": False, "endCursor": None}},
          "latestReviews": {"nodes": []}, "reviewDecision": None}
RUN = {"id": 9, "name": "check", "head_sha": SHA, "status": "completed", "conclusion": "success",
       "html_url": "https://github.com/acme/widgets/runs/9", "details_url": "https://example.com/9",
       "started_at": "2026-01-02T03:04:05Z", "completed_at": "2026-01-02T03:05:05Z",
       "output": {"title": None, "summary": None, "text": None, "annotations_count": 0},
       "app": {"id": 1, "slug": "github-actions", "name": "GitHub Actions", "owner": USER}}
FILE = "".join(f"line {i}: the quick brown widget number {i * 7919 % 1000}\n" for i in range(2000))
PAGE = ("A widget is a small part. It has a name, a price and a colour, and nobody has seen two "
        "alike. ") * 60


def runs(n):
    return {"total_count": n, "check_runs": [dict(RUN, id=i, name=f"check {i}") for i in range(n)]}


def search_results():
    return {"requestId": "r1", "results": [
        {"id": f"https://example.com/{i}", "url": f"https://example.com/{i}",
         "title": f"Widget {i}", "publishedDate": "2026-01-02T00:00:00.000Z",
         "author": None, "text": PAGE} for i in range(8)],
        "costDollars": {"total": 0.005}}


def answer(method, path):
    if method == "GET":
        pull = re.fullmatch(r"/gh/repos/acme/widgets/pulls/(\d+)", path)
        if pull:
            return dict(PR, number=int(pull[1]), html_url=PR["html_url"][:-2] + pull[1])
        if path == "/gh/repos/acme/widgets/actions/runs":
            return {"total_count": 0, "workflow_runs": []}
        if path == f"/gh/repos/acme/widgets/commits/{SHA}/check-runs":
            return runs(30)
        if path == f"/gh/repos/acme/widgets/commits/{SHA}/status":
            return {"state": "success", "statuses": [], "sha": SHA, "total_count": 0}
        if path == "/gh/repos/acme/widgets/contents/README.md":
            return {"type": "file", "name": "README.md", "path": "README.md", "sha": SHA,
                    "encoding": "base64", "size": len(FILE),
                    "content": base64.encodebytes(FILE.encode()).decode()}
    if method == "POST":
        if path == "/gh/graphql":
            return {"data": {"repository": {"pullRequest": GQL_PR}}}
        if path in ("/exa/search", "/exa/contents"):
            return search_results()
        if path == "/api/chat.postMessage":
            return {"ok": True, "channel": "C0BENCH", "ts": "1712345679.000200"}
    raise ValueError(f"no fixture for {method} {path}")


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 30

    def log_message(self, *_):
        pass

    def serve(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        try:
            value = answer(self.command, self.path.partition("?")[0])
        except ValueError as error:
            self.server.misses.append(str(error))
            self.send_error(501)
            return
        if self.server.delay:
            time.sleep(self.server.delay)
        data = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = serve


@contextmanager
def services(root, delay_ms):
    def openssl(*args):
        result = subprocess.run(["openssl", *args], cwd=root, capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(result.stderr)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=bench ca",
            "-keyout", "ca.key", "-out", "ca.pem", "-addext", "basicConstraints=critical,CA:TRUE")
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
            "-keyout", "leaf.key", "-out", "leaf.csr")
    (root / "ext").write_text("subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "1", "-extfile", "ext", "-out", "leaf.pem")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(root / "leaf.pem", root / "leaf.key")
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
        server.delay = delay_ms / 1000
        server.misses = []
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def configure(root, cache, port):
    host = f"localhost:{port}"
    (root / "storage").mkdir()
    (root / "dummy").write_text("only-for-the-local-benchmark")
    secrets = []
    capabilities = {}
    credentials = {}

    def grant(provider, names, **limits):
        capabilities[provider] = {
            "capabilities": {f"{provider}.{name}": {} for name in names},
            "constraints": {"timeoutMs": 60000, **limits},
        }

    for provider, names, methods, count in [
        ("gh", ["pull-request.read", "pull-request.status", "content.read"], ["GET", "POST"], 33),
        ("exa", ["search", "contents"], ["POST"], 1),
        ("slack", ["post"], ["POST"], 1),
    ]:
        grant(provider, names, http={
            "allowedHosts": [host], "allowedMethods": methods, "maxRequests": count,
            "maxRequestBytes": 65536, "maxResponseBytes": 4194304,
        })
        drn = f"drn:secret:bench/{provider}"
        credentials[provider] = [drn]
        secrets.append({
            "drn": drn, "destinations": [host],
            "source": {"kind": "secureFile", "path": str(root / "dummy")},
            "bindings": [{
                "id": provider, "capabilities": list(capabilities[provider]["capabilities"]),
                "sink": "httpBearer", "allowedHosts": [host], "allowedMethods": methods,
                "maxInjections": count, "allowQuery": True,
                "allowedPaths": [{"match": "segmentPrefix", "path": "/"}],
            }],
        })
    grant("python", ["eval"])
    grant("ripgrep", ["search"])
    grant("turso", ["exec"], storage={
        "interface": "durable-files", "access": "read-write", "scope": "instance",
        "retention": {"mode": "keep"},
    })
    actions = ", ".join(f'Dekopon::Action::"{name}"' for group in capabilities.values()
                        for name in group["capabilities"])
    (root / "policies.cedar").write_text(f'''
@id("prompt")
permit(principal == Dekopon::Principal::"bench", action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"bench");
@id("scripts")
permit(principal == Dekopon::Principal::"bench", action in [{actions}], resource)
when {{ context.agent == "bench" && context has transport && context.transport == "bench" }};
''')
    (root / "secret-map.yaml").write_text(json.dumps({
        "apiVersion": "dekopon.dev/secret-map/v1alpha1", "mapRevision": "bench", "secrets": secrets,
    }))
    (root / "broker.yaml").write_text(json.dumps({
        "apiVersion": "dekopon.dev/brokerd/v1alpha1", "socketPath": str(root / "s"),
        "policiesPath": str(root / "policies.cedar"), "secretMapPath": str(root / "secret-map.yaml"),
        "providerSet": {"lockPath": str(cache / "providers.lock.yaml"), "storePath": str(cache / "store")},
        "providerSettings": {"gh": {"baseUrl": f"https://{host}/gh"}, "exa": {"baseUrl": f"https://{host}/exa"},
                             "slack": {"baseUrl": f"https://{host}"}},
        "http": {"extraCABundles": [str(root / "ca.pem")], "nonPublicHttps": [host]},
        "identities": [{"uid": os.getuid(), "principal": "bench-gateway",
                        "actor": {"type": "service", "principal": "bench-gateway"},
                        "attestor": {"namespaces": ["drn:slack:*:t0bench:*"]}}],
        "principals": {"bench": {"subjects": ["drn:slack:user:t0bench:u0bench"]}},
        "agents": {"bench": {"credentials": credentials}},
        "capabilities": capabilities,
        "storage": {"rootPath": str(root / "storage"), "maxRootBytes": 536870912, "maxNamespaces": 500,
                    "maxNamespaceBytes": 67108864, "maxFilesPerNamespace": 64, "maxFileBytes": 16777216,
                    "maxOpenHandles": 256, "maxHandlesPerInvocation": 32, "maxHostCallsPerInvocation": 4096,
                    "maxReadBytesPerCall": 262144, "maxReadBytesPerInvocation": 16777216,
                    "maxWriteBytesPerCall": 16777216, "maxWriteBytesPerInvocation": 16777216,
                    "maxEntropyBytesPerCall": 256, "maxEntropyBytesPerInvocation": 4096, "lockTimeoutMs": 5000,
                    "finalizationBudgetMs": 5000, "maxActiveInvocations": 64, "startupMaxEntries": 100000},
        "serverLimits": {"shutdownGraceMs": 420000},
        "hostLimits": {"fuel": 24000000000, "maxInputBytes": 12582912, "maxOutputBytes": 12582912,
                       "maxHttpRequests": 33, "maxHttpRequestBytes": 12582912, "maxHttpResponseBytes": 12582912,
                       "maxTimeoutMs": 300000, "maxTotalMemoryBytes": 268435456},
    }))


def python_output(text):
    return {"ok": True, "stdout": text + "\n", "stdoutTruncated": False, "result": None}


# Each command creates one store to parse arguments and one to execute, except help.
TASKS = {
    "01-pr-view": ({"gh": 2}, {"number": 42, "state": "OPEN", "title": PR["title"], "headRefOid": SHA}),
    "02-pr-checks-jq": ({"gh": 2}, "none failing"),
    "03-read-file-grep-head": ({"gh": 2}, "\n".join([
        f"{i}:{line}" for i, line in enumerate(FILE.splitlines(), 1) if "number 7" in line
    ][:20])),
    "04-slack-post": ({"slack": 2}, {"channel": "C0BENCH", "ts": "1712345679.000200"}),
    "05-web-search-jq": ({"exa": 2}, "\n".join(f"Widget {i} https://example.com/{i}" for i in range(8))),
    "06-web-page-grep-head": ({"exa": 2}, search_results()),
    "07-python-four-children": ({"python": 2, "gh": 8}, python_output("170")),
    "08-python-compute": ({"python": 2}, python_output("150 7149")),
    "09-text-tools-only": ({}, "0 00\n0 21\n0 42\n0 63\n0 70"),
    "10-database-read": ({"turso": 2}, [["a", "one"], ["b", "two"], ["c", "three"]]),
    "11-two-plugins-piped": ({"gh": 2, "ripgrep": 2}, "\n".join(
        line for line in FILE.splitlines() if "number 77" in line
    )),
    "12-gh-help": ({"gh": 1}, "Usage: gh pr view [OPTIONS] --repo <OWNER/REPO> <NUMBER>"),
}
