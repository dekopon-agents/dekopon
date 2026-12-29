use std::{
    fs,
    os::unix::fs::PermissionsExt as _,
    path::Path,
    process::{Command, Output},
};

use dekopon_test_support::provider_fixture;

const BROKER: &str = r#"
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: broker.sock
policiesPath: policies.cedar
secretMapPath: secret-map.yaml
providers: [http-probe.wasm]
identities:
  - uid: 501
    principal: gateway
    actor: { type: service, principal: gateway }
    attestor: { namespaces: ["drn:slack:*:t0123abc:*"] }
principals:
  alice: { subjects: ["drn:slack:user:t0123abc:u0123abc"] }
agents:
  reader:
    credentials:
      http-probe: ["drn:secret:example/app-a", "drn:secret:example/login", "drn:secret:example/runner"]
  archivist:
    credentials:
      http-probe:
        pick: ["drn:secret:example/not-yet"]
        egress: ["drn:secret:example/vm-login", "drn:secret:example/subscription"]
  ghost:
    credentials:
      http-probe: []
capabilities:
  http-probe:
    constraints:
      timeoutMs: 5000
      http:
        allowedHosts: [api.example.com]
        allowedMethods: [GET, POST, DELETE]
        maxRequests: 2
        maxRequestBytes: 4096
        maxResponseBytes: 4096
    capabilities:
      http-probe.fetch:
        egressProfile: { drn: "drn:secret:example/vm-login" }
      http-probe.purge:
        egressProfile: { drn: "drn:secret:example/subscription" }
"#;

const POLICIES: &str = r#"
@id("prompt")
permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"agent.prompt", resource)
when { ["reader", "archivist"].contains(context.agent) };
@id("app-a-in-chat")
permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:example/app-a")
when { context has transport && context.transport == "chat" };
@id("any-pick-or-push")
permit(principal, action == Dekopon::Action::"secret.use", resource)
when { ["proposed", "egress"].contains(context.selection) };
@id("no-app-a-for-guests")
forbid(principal, action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:example/app-a")
when { context.agent == "archivist" };
"#;

// Both template spellings are here: quoted, and bare braces, which YAML reads as a nested mapping.
const SECRET_MAP: &str = r#"
apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: fixture
secrets:
  - drn: drn:secret:example/app-a
    destinations: [api.example.com]
    source:
      kind: githubApp
      appId: {{ .app_id }}
      installationId: "{{ .installation_id }}"
      privateKey: /absent/app.pem
    bindings:
      - id: app-a
        capabilities: [http-probe.fetch, http-probe.purge]
        sink: httpBearer
        allowedHosts: [api.example.com]
        allowedMethods: [GET, DELETE]
        allowedPaths: [{ match: segmentPrefix, path: /v1 }]
  - drn: drn:secret:example/login
    destinations: [api.example.com]
    source:
      kind: signedJwt
      privateKey: /absent/persona.pem
      ttl: "{{ .ttl }}"
    bindings:
      - id: login
        capabilities: [http-probe.fetch]
        sink: vmPrecondition
        allowedHosts: [api.example.com]
        allowedMethods: [POST]
        allowedPaths: [{ match: segmentPrefix, path: /v1 }]
  - drn: drn:secret:example/runner
    destinations: [api.example.com]
    source: { kind: secureFile, path: /absent/runner }
    bindings:
      - id: runner
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: [api.example.com]
        allowedMethods: [GET, POST]
        allowedPaths: [{ match: segmentPrefix, path: /v1 }]
  - drn: drn:secret:example/vm-login
    destinations: [login.example.com]
    source: { kind: secureFile, path: /absent/vm-login }
    bindings:
      - id: vm-login
        capabilities: [http-probe.fetch]
        sink: vmEgressProfile
        allowedHosts: [login.example.com]
        allowedMethods: [POST]
        allowedPaths: [{ match: exact, path: /v1/messages }]
  - drn: drn:secret:example/subscription
    destinations: [api.example.com]
    source: { kind: chatgptSubscription, authFile: {{ .auth_file }} }
    bindings:
      - id: subscription
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: [api.example.com]
        allowedMethods: [POST]
        allowedPaths: [{ match: exact, path: /v1/responses }]
  - drn: drn:secret:example/spare
    destinations: [api.example.com]
    source: { kind: secureFile, path: /absent/spare }
    bindings:
      - id: spare
        capabilities: [http-probe.purge]
        sink: httpBearer
        allowedHosts: [api.example.com]
        allowedMethods: [DELETE]
        allowedPaths: [{ match: segmentPrefix, path: /v1 }]
"#;

// Tabs are written as `|`, so the columns show here.
const TABLE: &str = "\
Who may hold each credential. Cedar decides which people and places.
credential|drn:secret:example/app-a
  capability|http-probe.fetch|GET, DELETE|httpBearer on api.example.com
  capability|http-probe.purge|GET, DELETE|httpBearer on api.example.com
  agent|reader|http-probe default
  permit|any-pick-or-push|any secret, tests selection
  permit|app-a-in-chat|names principal, tests transport
  permit|dekopon-broker-default-secret-use|any secret, tests selection
  forbids|1|no-app-a-for-guests
credential|drn:secret:example/login
  capability|http-probe.fetch|POST|vmPrecondition on api.example.com
  agent|reader|http-probe pick
  permit|any-pick-or-push|any secret, tests selection
  forbids|0
credential|drn:secret:example/not-yet
  agent|archivist|http-probe pick|UNBOUND
  permit|any-pick-or-push|any secret, tests selection
  forbids|0
credential|drn:secret:example/runner
  capability|http-probe.fetch|GET, POST|httpBearer on api.example.com
  agent|reader|http-probe pick
  permit|any-pick-or-push|any secret, tests selection
  forbids|0
credential|drn:secret:example/spare|UNLISTED
  capability|http-probe.purge|DELETE|httpBearer on api.example.com
  permit|any-pick-or-push|any secret, tests selection
  forbids|0
credential|drn:secret:example/subscription
  capability|http-probe.fetch|POST|httpBearer on api.example.com
  egress profile|http-probe.purge
  agent|archivist|http-probe egress
  permit|any-pick-or-push|any secret, tests selection
  forbids|0
credential|drn:secret:example/vm-login
  capability|http-probe.fetch|POST|vmEgressProfile on login.example.com
  egress profile|http-probe.fetch
  agent|archivist|http-probe egress
  permit|any-pick-or-push|any secret, tests selection
  forbids|0
agent|archivist|http-probe
  http-probe.fetch: refused, no login bound
  http-probe.purge: refused, no login bound
agent|ghost|http-probe
  http-probe.fetch: no credential
  http-probe.purge: no credential
";

fn write_owner_only(path: &Path, contents: &[u8]) {
    fs::write(path, contents).expect("write fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure fixture");
}

fn check(broker: &str) -> Output {
    let root = tempfile::tempdir().expect("configuration directory");
    let path = |name: &str| root.path().join(name);
    let component = fs::read(provider_fixture("http-probe-provider.wasm")).expect("fixture");
    write_owner_only(&path("http-probe.wasm"), &component);
    let uid = dekopon_brokerd::current_uid();
    write_owner_only(
        &path("broker.yaml"),
        broker
            .replace("uid: 501", &format!("uid: {uid}"))
            .as_bytes(),
    );
    write_owner_only(&path("policies.cedar"), POLICIES.as_bytes());
    write_owner_only(&path("secret-map.yaml"), SECRET_MAP.as_bytes());

    Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
        .args(["check", path("broker.yaml").to_str().expect("UTF-8 path")])
        .output()
        .expect("run check")
}

#[test]
fn check_prints_who_may_hold_each_credential_from_a_secret_map_with_templated_sources() {
    let output = check(BROKER);
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 report");
    let heading = stdout
        .find("Who may hold each credential.")
        .unwrap_or_else(|| panic!("no access table: {stdout}"));
    assert_eq!(stdout[heading..].replace('\t', "|"), TABLE);
    assert!(!output.status.success(), "warning rows fail the check");
    assert_eq!(
        stdout
            .lines()
            .filter_map(|line| line.strip_prefix("problem\t"))
            .map(|problem| problem.split(':').next().expect("a problem"))
            .collect::<Vec<_>>(),
        ["UNBOUND", "UNKNOWN AGENT", "UNLISTED"]
    );
}

#[test]
fn check_prints_a_login_warning_once() {
    let broker = BROKER
        .replace("        pick: [\"drn:secret:example/not-yet\"]\n", "")
        .replace("  ghost:\n    credentials:\n      http-probe: []\n", "");
    let output = check(&broker);

    let printed = String::from_utf8([output.stdout, output.stderr].concat()).expect("UTF-8 output");
    let warning =
        "UNLISTED: drn:secret:example/spare is bound in the secret map, but no agent lists it";
    assert_eq!(printed.matches(warning).count(), 1, "{printed}");
    assert_eq!(
        printed
            .lines()
            .filter(|line| line.starts_with("problem\t"))
            .count(),
        1,
        "the only problem: {printed}"
    );
}
