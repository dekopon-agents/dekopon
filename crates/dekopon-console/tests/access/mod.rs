use std::{
    fs,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::Output,
};

use dekopon_broker::{
    Attestation, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind, Trigger,
};
use dekopon_brokerd::{AccessSnapshot, sample_conversation};
use dekopon_core::{AttestedSubject, SecretUseProposal, Subject};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;

use crate::{binary, stderr, stdout};

const GATEWAY: &str = r#"
apiVersion: dekopon.dev/gatewayd/v1alpha1
catalogPath: catalog.yaml
broker: {socketPath: broker.sock, serverUid: 501}
transports:
  - {name: discord, kind: discordGateway, botTokenEnv: EXAMPLE_DISCORD}
  - {name: slack, kind: slackSocketMode, appTokenEnv: EXAMPLE_APP, botTokenEnv: EXAMPLE_BOT}
models:
  chat: {kind: openaiCompatible, model: local, endpoint: "http://127.0.0.1:11434/v1", timeoutMs: 120000, classes: [reasoning]}
routes:
  /discord/discord/channel: {agent: tracker-bot}
  /slack/slack/channel: {agent: tracker-bot}
  /slack/slack/dm: {agent: plain-bot}
"#;

const CATALOG: &str = "
apiVersion: dekopon.dev/v1alpha1
kind: Agent
metadata: {name: tracker-bot}
spec: {description: Searches a tracker, enabled: true, modelClass: reasoning}
---
apiVersion: dekopon.dev/v1alpha1
kind: Agent
metadata: {name: plain-bot}
spec: {description: Holds no login, enabled: true, modelClass: reasoning}
";

const BROKER: &str = r#"
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: broker.sock
providerSet: {lockPath: absent/providers.lock.yaml, storePath: absent/store}
policiesPath: policy.cedar
secretMapPath: secret-map.yaml
identities:
  - {uid: 501, principal: gateway, attestor: {namespaces: ["drn:discord:*:*:*", "drn:slack:*:team:*"]}}
principals:
  ana: {subjects: ["drn:discord:user::1", "drn:slack:user:team:u1"], groups: [people]}
  ben: {subjects: ["drn:discord:user::2"], groups: [people]}
  cai: {subjects: ["drn:discord:user::3"], groups: [people]}
capabilities:
  cli-probe:
    constraints: {timeoutMs: 30000}
    capabilities: {cli-probe.upper: {}}
  http-probe:
    constraints:
      timeoutMs: 30000
      http: {allowedHosts: [tracker.test], allowedMethods: [GET, PUT, DELETE], maxRequests: 2, maxRequestBytes: 1024, maxResponseBytes: 1024}
    capabilities: {http-probe.fetch: {}, http-probe.conditional-write: {}, http-probe.purge: {}}
agents:
  tracker-bot:
    credentials:
      http-probe: {default: ["drn:secret:tracker/app"], pick: ["drn:secret:tracker/public"]}
  plain-bot:
    credentials:
      http-probe: {default: []}
"#;

const SECRET_MAP: &str = "
apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: tracker
secrets:
  - drn: drn:secret:tracker/app
    source: {kind: secureFile, path: /run/tracker-app}
    destinations: [tracker.test]
    bindings:
      - {id: app, capabilities: [http-probe.fetch], sink: httpBearer, allowedHosts: [tracker.test], allowedMethods: [GET], allowedPaths: [{match: segmentPrefix, path: /}]}
  - drn: drn:secret:tracker/public
    source: {kind: secureFile, path: /run/tracker-public}
    destinations: [tracker.test]
    bindings:
      - {id: public, capabilities: [http-probe.conditional-write], sink: httpBearer, allowedHosts: [tracker.test], allowedMethods: [GET], allowedPaths: [{match: segmentPrefix, path: /}]}
";

const PROMPT: &str = r#"
@id("prompt")
permit(principal in Dekopon::Group::"people", action == Dekopon::Action::"agent.prompt", resource);
@id("no-web")
permit(principal in Dekopon::Group::"people", action == Dekopon::Action::"cli-probe.upper", resource);
@id("purge")
permit(principal in Dekopon::Group::"people", action == Dekopon::Action::"http-probe.purge", resource)
when { context has transportKind && context.transportKind == "discord" };
@id("write")
permit(principal == Dekopon::Principal::"ana", action == Dekopon::Action::"http-probe.conditional-write", resource)
when { context has transportKind && context.transportKind == "discord" };
"#;

const SEARCH: &str = r#"
@id("search")
permit(principal == Dekopon::Principal::"ana", action == Dekopon::Action::"http-probe.fetch", resource);
"#;

const APP_ONLY_ON_SLACK: &str = r#"
@id("app-only-on-slack")
forbid(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"drn:secret:tracker/app")
unless { context has transportKind && context.transportKind == "slack" };
"#;

const APP_IN_ONE_THREAD: &str = r#"
@id("app-in-one-thread")
forbid(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"drn:secret:tracker/app")
unless { (context has transportKind && context.transportKind == "slack")
    || (context has conversation && context.conversation has thread && context.conversation.thread == "77") };
"#;

const PUBLIC: &str = r#"
@id("public")
permit(principal in Dekopon::Group::"people", action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"drn:secret:tracker/public");
"#;

const PURGE_WARNING: &str = "warning: tracker-bot  http-probe.purge: allowed, but none of this agent's logins is listed for it\n";

fn write_private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).expect("write fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("private fixture");
}

struct Deployment {
    root: TempDir,
}

impl Deployment {
    fn new(policy: &str, broker: &str, secret_map: &str) -> Self {
        Self::with_providers(policy, broker, secret_map, ["cli-probe", "http-probe"])
    }

    fn with_providers<const N: usize>(
        policy: &str,
        broker: &str,
        secret_map: &str,
        providers: [&str; N],
    ) -> Self {
        let root = tempfile::tempdir().expect("fixture");
        let blobs = root.path().join("checked/store/blobs/sha256");
        fs::create_dir_all(&blobs).expect("provider store");
        for directory in blobs.ancestors().take(5) {
            fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
                .expect("private directory");
        }
        let providers = providers.map(|provider| {
            let name = format!("{provider}-provider.wasm");
            let component =
                fs::read(dekopon_test_support::provider_fixture(&name)).expect("checked provider");
            let digest = Sha256::digest(&component)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            write_private(&blobs.join(format!("{digest}.wasm")), &component);
            json!({
                "source": format!("ghcr.io/example/{provider}:1.0.0"),
                "resolvedVersion": "1.0.0",
                "manifestDigest": format!("sha256:{}", "1".repeat(64)),
                "componentDigest": format!("sha256:{digest}"),
                "componentBytes": component.len(),
                "providerId": provider,
            })
        });
        let lock = json!({"apiVersion": "dekopon.dev/provider-lock/v1alpha1", "providers": providers.as_slice()});
        for (name, text) in [
            ("checked/providers.lock.yaml", lock.to_string().as_str()),
            ("gateway.yaml", GATEWAY),
            ("catalog.yaml", CATALOG),
            ("broker.yaml", broker),
            ("secret-map.yaml", secret_map),
            ("policy.cedar", policy),
        ] {
            write_private(&root.path().join(name), text.as_bytes());
        }
        Self { root }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn run(&self, arguments: &[&str]) -> Output {
        let elsewhere = tempfile::tempdir().expect("a folder with no checkout");
        binary()
            .env_clear()
            .current_dir(elsewhere.path())
            .arg("access")
            .args([self.path("gateway.yaml"), self.path("broker.yaml")])
            .args(arguments)
            .output()
            .expect("the console binary starts")
    }

    fn check(&self) -> Output {
        self.run(&["--store", self.path("checked").to_str().expect("UTF-8")])
    }

    async fn snapshot(&self) -> AccessSnapshot {
        dekopon_brokerd::check_access(&self.path("broker.yaml"), Some(&self.path("checked")))
            .await
            .expect("broker configuration")
    }
}

#[test]
fn access_prints_the_same_bytes_for_a_group_and_its_commands() {
    let report = |actions: &str, config: &str| {
        let policy = format!(
            r#"
@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
@id("tools") permit(principal, action in {actions}, resource);"#
        );
        let output = Deployment::new(&policy, config, SECRET_MAP).check();
        assert!(output.status.success(), "{output:?}");
        assert!(stdout(&output).contains("tools=cli-probe.upper, http-probe.fetch"));
        output.stdout
    };
    let grouped = report(
        r#"Dekopon::Action::"tools:reads""#,
        &format!("{BROKER}actionGroups:\n  tools:reads: [cli-probe.upper, http-probe.fetch]"),
    );
    let explicit = report(
        r#"[Dekopon::Action::"cli-probe.upper", Dekopon::Action::"http-probe.fetch"]"#,
        BROKER,
    );
    assert_eq!(grouped, explicit);
}

fn gaps(output: &Output) -> String {
    let report = stdout(output);
    let (_, gaps) = report.split_once("\n\n").expect("gaps follow the listing");
    gaps.to_owned()
}

fn watch_access(rules: &str) -> String {
    let mut config: serde_json::Value = serde_yaml::from_str(BROKER).unwrap();
    config["capabilities"]["gateway-actions"] = json!({
        "constraints": {"timeoutMs": 2000},
        "capabilities": {
            "gateway-actions.subscribe": {},
            "gateway-actions.follow": {},
            "gateway-actions.follow-comments": {},
            "gateway-actions.deliver-wake": {}
        }
    });
    for (space, id) in [("projects", "42"), ("reviews", "43")] {
        config["principals"][space] = json!({
            "subjects": [format!("drn:discord:channel:99:{id}")], "groups": ["people"]
        });
    }
    let output = Deployment::with_providers(
        &[PROMPT, PUBLIC, rules].concat(),
        &config.to_string(),
        SECRET_MAP,
        ["cli-probe", "http-probe", "gateway-actions"],
    )
    .check();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(gaps(&output), PURGE_WARNING);
    stdout(&output)
}

fn tools<'a>(report: &'a str, place: &str, person: &str) -> &'a str {
    let chat = format!("  {place}  ");
    let principal = format!(" -> {person} via ");
    report
        .lines()
        .find(|line| line.starts_with(&chat) && line.contains(&principal))
        .and_then(|line| line.split_once("prompt=allowed  tools="))
        .unwrap_or_else(|| panic!("no allowed route for {person} in {place}\n{report}"))
        .1
}

const LIMITED: &str =
    "cli-probe.upper, gateway-actions.subscribe (conditional on watch target), http-probe.purge";

#[test]
fn watch_permits_keep_person_and_space_conditions_on_the_same_tool() {
    let report = watch_access(
        r#"
@id("no-event-on-other-tools")
forbid(principal, action == Dekopon::Action::"cli-probe.upper", resource)
when { context has event };
@id("one-repository")
permit(principal == Dekopon::Principal::"ana", action == Dekopon::Action::"gateway-actions.subscribe", resource)
when { context has event && context.event.owner == "acme" && context.event.repo == "widget" };
@id("any-repository")
permit(principal == Dekopon::Principal::"ben", action == Dekopon::Action::"gateway-actions.subscribe", resource);
@id("no-github")
permit(principal == Dekopon::Principal::"cai", action == Dekopon::Action::"gateway-actions.subscribe", resource)
unless { context has event && context.event.source == "github" };
@id("project-repository")
permit(principal == Dekopon::Principal::"projects", action == Dekopon::Action::"gateway-actions.subscribe", resource)
when { context has event && context.event.repo == "tools" && context.event has number };
@id("review-thread")
permit(principal == Dekopon::Principal::"reviews", action == Dekopon::Action::"gateway-actions.subscribe", resource)
when { context has conversation && context.conversation has thread && context.conversation.thread == "77" };
"#,
    );
    for (place, person, expected) in [
        (
            "channel */*",
            "ana",
            "cli-probe.upper, gateway-actions.subscribe (conditional on watch target), http-probe.conditional-write, http-probe.purge",
        ),
        (
            "channel */*",
            "ben",
            "cli-probe.upper, gateway-actions.subscribe, http-probe.purge",
        ),
        ("channel */*", "cai", "cli-probe.upper, http-probe.purge"),
        ("channel 99/42", "ben", LIMITED),
        (
            "thread 99/43",
            "ana",
            "cli-probe.upper, gateway-actions.subscribe (conditional on thread/watch target), http-probe.purge",
        ),
        (
            "thread 99/43",
            "ben",
            "cli-probe.upper, gateway-actions.subscribe (conditional on thread), http-probe.purge",
        ),
    ] {
        assert_eq!(tools(&report, place, person), expected, "{place} {person}");
    }
}

#[test]
fn a_repository_forbid_qualifies_subscribe_follow_and_delivery() {
    let report = watch_access(
        r#"
@id("watch")
permit(principal,
       action in [Dekopon::Action::"gateway-actions.subscribe",
                  Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.follow-comments",
                  Dekopon::Action::"gateway-actions.deliver-wake"],
       resource);
@id("watch-two-repositories")
forbid(principal,
       action in [Dekopon::Action::"gateway-actions.subscribe",
                  Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.follow-comments",
                  Dekopon::Action::"gateway-actions.deliver-wake"],
       resource)
when { context has event
    && !(context.event.source == "github" && context.event.owner == "acme"
      && ["widget", "tools"].contains(context.event.repo)) };
"#,
    );
    assert_eq!(
        tools(&report, "channel */*", "ben"),
        "cli-probe.upper, gateway-actions.deliver-wake (conditional on watch target), gateway-actions.follow (conditional on watch target), gateway-actions.follow-comments (conditional on watch target), gateway-actions.subscribe (conditional on watch target), http-probe.purge"
    );
}

#[test]
fn each_link_kind_needs_a_grant_for_both_person_and_space() {
    let report = watch_access(
        r#"
@id("runs-only")
permit(principal == Dekopon::Principal::"ana",
       action in [Dekopon::Action::"gateway-actions.subscribe",
                  Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.follow-comments",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource)
when { context has event && !(context.event has number) };
@id("numbered-only")
permit(principal,
       action in [Dekopon::Action::"gateway-actions.subscribe",
                  Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.follow-comments",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource)
when { [Dekopon::Principal::"ben", Dekopon::Principal::"projects"].contains(principal)
    && context has event && context.event has number };
@id("also-reminders")
permit(principal == Dekopon::Principal::"ben", action == Dekopon::Action::"gateway-actions.deliver-wake", resource)
unless { context has event };
@id("every-link")
permit(principal == Dekopon::Principal::"cai",
       action in [Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource)
when { context has event };
@id("review-thread")
permit(principal == Dekopon::Principal::"reviews",
       action in [Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource)
when { context has conversation && context.conversation has thread && context.conversation.thread == "77" };
"#,
    );
    for (place, person, expected) in [
        (
            "channel */*",
            "ana",
            "cli-probe.upper, gateway-actions.deliver-wake (conditional on watch target), gateway-actions.follow (conditional on watch target), http-probe.conditional-write, http-probe.purge",
        ),
        (
            "channel */*",
            "ben",
            "cli-probe.upper, gateway-actions.deliver-wake (conditional on watch target), gateway-actions.follow (conditional on watch target), gateway-actions.follow-comments, gateway-actions.subscribe, http-probe.purge",
        ),
        (
            "channel */*",
            "cai",
            "cli-probe.upper, gateway-actions.deliver-wake (conditional on watch target), gateway-actions.follow, http-probe.purge",
        ),
        ("channel 99/42", "ana", "cli-probe.upper, http-probe.purge"),
        (
            "thread 99/43",
            "ana",
            "cli-probe.upper, gateway-actions.deliver-wake (conditional on thread/watch target), gateway-actions.follow (conditional on thread/watch target), http-probe.purge",
        ),
    ] {
        assert_eq!(tools(&report, place, person), expected, "{place} {person}");
    }
}

#[test]
fn watch_access_distinguishes_repository_grants_from_reminders_for_people_and_spaces() {
    let report = watch_access(
        r#"
@id("one-repository")
permit(principal == Dekopon::Principal::"ana",
       action in [Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource)
when { context has event && context.event.owner == "acme" && context.event.repo == "widget" };
@id("reminders")
permit(principal == Dekopon::Principal::"ben",
       action in [Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource)
unless { context has event };
@id("any-watch")
permit(principal == Dekopon::Principal::"cai",
       action in [Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.deliver-wake"], resource);
@id("numbered-events")
permit(principal == Dekopon::Principal::"projects", action == Dekopon::Action::"gateway-actions.deliver-wake", resource)
when { context has event && context.event has number };
@id("review-thread")
permit(principal == Dekopon::Principal::"reviews", action == Dekopon::Action::"gateway-actions.deliver-wake", resource)
when { context has conversation && context.conversation has thread && context.conversation.thread == "77" };
"#,
    );
    let conditional = "cli-probe.upper, gateway-actions.deliver-wake (conditional on watch target), http-probe.purge";
    let in_thread = "cli-probe.upper, gateway-actions.deliver-wake (conditional on thread/watch target), http-probe.purge";
    for (place, person, expected) in [
        (
            "channel */*",
            "ana",
            "cli-probe.upper, gateway-actions.deliver-wake (conditional on watch target), gateway-actions.follow (conditional on watch target), http-probe.conditional-write, http-probe.purge",
        ),
        ("channel */*", "ben", conditional),
        (
            "channel */*",
            "cai",
            "cli-probe.upper, gateway-actions.deliver-wake, gateway-actions.follow, http-probe.purge",
        ),
        ("channel 99/42", "cai", conditional),
        ("channel 99/42", "ben", "cli-probe.upper, http-probe.purge"),
        ("thread 99/43", "ana", in_thread),
        ("thread 99/43", "ben", in_thread),
        (
            "thread 99/43",
            "cai",
            "cli-probe.upper, gateway-actions.deliver-wake (conditional on thread), http-probe.purge",
        ),
    ] {
        assert_eq!(tools(&report, place, person), expected, "{place} {person}");
    }
}

fn chat(
    transport: ChatTransportKind,
    kind: ConversationKind,
    thread: Option<&str>,
) -> Conversation {
    let mut conversation = sample_conversation(transport, kind, &subject(transport));
    if let Some(thread) = thread {
        conversation.thread = Some(thread.to_owned());
    }
    conversation
}

fn subject(transport: ChatTransportKind) -> Subject {
    if transport == ChatTransportKind::Slack {
        "drn:slack:user:team:u1"
    } else {
        "drn:discord:user::1"
    }
    .parse()
    .expect("subject")
}

fn a_live_call_gets_a_login(
    snapshot: &AccessSnapshot,
    transport: ChatTransportKind,
    conversation: Conversation,
    capability: &str,
) -> bool {
    let peer = &snapshot.peers[&501];
    let claim = Attestation {
        comment: None,
        subjects: AttestedSubject::one(subject(transport)).expect("subject"),
        agent: "tracker-bot".parse().expect("agent"),
        scope: Some(ChatScopeClaim {
            transport: transport.to_string().parse().expect("transport"),
            kind: transport,
            conversation,
            level: None,
            participant: None,
            github: None,
            delivery: None,
            trigger: Trigger::Message,
        }),
        invocation: None,
    };
    let broker = &snapshot.broker;
    let (context, refusal) = broker.resolve_context(&peer.context, peer.attestor.as_ref(), &claim);
    assert!(refusal.is_none(), "the person may prompt the agent");
    let capability = capability.parse().expect("capability");
    let named = |secret: &str| {
        Some(SecretUseProposal::HttpBearer {
            secret: secret.parse().expect("secret"),
        })
    };
    [
        None,
        named("drn:secret:tracker/app"),
        named("drn:secret:tracker/public"),
    ]
    .into_iter()
    .any(|login| {
        let mut decision = broker
            .authorize_invocation(&context, &capability, None)
            .unwrap_or_else(|refusal| panic!("the call is allowed: {}", refusal.reason));
        broker
            .check_login(&context, &capability, login, &mut decision)
            .is_ok()
    })
}

#[tokio::test]
async fn a_call_no_open_login_is_listed_for_fails_the_check_as_the_broker_refuses_it() {
    let deployment = Deployment::new(
        &[PROMPT, SEARCH, APP_ONLY_ON_SLACK, PUBLIC].concat(),
        BROKER,
        SECRET_MAP,
    );
    let output = deployment.check();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let report = stdout(&output);
    let (_, without_a_login) = report
        .split_once("/slack/slack/dm -> plain-bot")
        .expect("route");
    assert!(
        without_a_login.contains("tools=cli-probe.upper, http-probe.fetch"),
        "{report}"
    );
    assert_eq!(
        gaps(&output),
        format!(
            "tracker-bot  drn:discord:user::1  discord channel */*
  http-probe.fetch: allowed, but drn:secret:tracker/public, the login open here, isn't listed for it
tracker-bot  drn:discord:user::1  discord thread */*
  http-probe.fetch: allowed, but drn:secret:tracker/public, the login open here, isn't listed for it
{PURGE_WARNING}"
        )
    );
    assert!(
        stderr(&output).contains("no login open to them is listed for"),
        "{output:?}"
    );

    let snapshot = deployment.snapshot().await;
    for (transport, capability, covered) in [
        (ChatTransportKind::Discord, "http-probe.fetch", false),
        (
            ChatTransportKind::Discord,
            "http-probe.conditional-write",
            true,
        ),
        (ChatTransportKind::Discord, "http-probe.purge", false),
        (ChatTransportKind::Discord, "cli-probe.upper", true),
        (ChatTransportKind::Slack, "http-probe.fetch", true),
    ] {
        assert_eq!(
            a_live_call_gets_a_login(
                &snapshot,
                transport,
                chat(transport, ConversationKind::Channel, None),
                capability,
            ),
            covered,
            "{transport} {capability}"
        );
    }
}

#[tokio::test]
async fn listing_the_call_for_the_open_login_or_taking_the_call_away_clears_the_gap() {
    let listed = SECRET_MAP.replace(
        "[http-probe.conditional-write]",
        "[http-probe.conditional-write, http-probe.fetch]",
    );
    let covered = Deployment::new(
        &[PROMPT, SEARCH, APP_ONLY_ON_SLACK, PUBLIC].concat(),
        BROKER,
        &listed,
    );
    let taken = Deployment::new(
        &[PROMPT, APP_ONLY_ON_SLACK, PUBLIC].concat(),
        BROKER,
        SECRET_MAP,
    );
    for output in [covered.check(), taken.check()] {
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        assert_eq!(gaps(&output), PURGE_WARNING);
    }
    assert!(
        covered.path("checked/store/cwasm").is_dir(),
        "the next run reuses the compiled providers"
    );
    assert!(a_live_call_gets_a_login(
        &covered.snapshot().await,
        ChatTransportKind::Discord,
        chat(ChatTransportKind::Discord, ConversationKind::Channel, None),
        "http-probe.fetch",
    ));
}

#[tokio::test]
async fn a_login_open_in_some_thread_is_a_gap_only_outside_threads() {
    let deployment = Deployment::new(
        &[PROMPT, SEARCH, APP_IN_ONE_THREAD, PUBLIC].concat(),
        BROKER,
        SECRET_MAP,
    );
    let output = deployment.check();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let gaps = gaps(&output);
    assert!(gaps.contains("discord channel */*"), "{gaps}");
    assert!(!gaps.contains("discord thread"), "{gaps}");

    let snapshot = deployment.snapshot().await;
    for (kind, thread, covered) in [
        (ConversationKind::Channel, None, false),
        (ConversationKind::Thread, Some("77"), true),
    ] {
        assert_eq!(
            a_live_call_gets_a_login(
                &snapshot,
                ChatTransportKind::Discord,
                chat(ChatTransportKind::Discord, kind, thread),
                "http-probe.fetch",
            ),
            covered,
            "{kind}"
        );
    }
}

#[test]
fn a_call_whose_listed_logins_are_all_closed_names_them() {
    let output = Deployment::new(
        &[PROMPT, SEARCH, APP_ONLY_ON_SLACK].concat(),
        BROKER,
        SECRET_MAP,
    )
    .check();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let gaps = gaps(&output);
    for line in [
        "  http-probe.fetch: allowed, but drn:secret:tracker/app, the login listed for it, is closed here\n",
        "  http-probe.conditional-write: allowed, but drn:secret:tracker/public, the login listed for it, is closed here\n",
    ] {
        assert!(gaps.contains(line), "{gaps}");
    }
}

#[test]
fn a_call_marked_as_needing_no_login_is_not_reported() {
    let output = Deployment::new(
        &[PROMPT, PUBLIC].concat(),
        &BROKER.replace(
            r#"default: ["drn:secret:tracker/app"]"#,
            r#"default: ["drn:secret:tracker/app", "drn:secret:tracker/none"]"#,
        ),
        &format!(
            "{SECRET_MAP}  - drn: drn:secret:tracker/none
    destinations: [tracker.test]
    bindings:
      - {{id: none, capabilities: [http-probe.purge], sink: none, allowedHosts: [tracker.test], allowedMethods: [DELETE], allowedPaths: [{{match: segmentPrefix, path: /}}]}}
"
        ),
    )
    .check();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(!stdout(&output).contains("allowed, but"), "{output:?}");
}

#[test]
fn providers_that_were_never_synced_point_to_the_store_flag() {
    let output = Deployment::new(PROMPT, BROKER, SECRET_MAP).run(&[]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(stderr(&output).contains("--store"), "{output:?}");
}

#[test]
fn access_splits_a_room_from_a_wildcard_only_for_the_person_with_an_exception() {
    let mut config: serde_json::Value = serde_yaml::from_str(BROKER).unwrap();
    config["toolSets"] = json!({"read":{"agents":["tracker-bot"],"actions":["cli-probe.upper"]}});
    for person in ["ana", "ben"] {
        config["principals"][person]["use"] = json!(["read"]);
    }
    config["rooms"] = json!({"team":{"transport":"discord","id":"42","use":{"ana":[]}}});
    let policy = r#"@id("prompt") permit(principal in Dekopon::Group::"people", action == Dekopon::Action::"agent.prompt", resource);"#;
    let deployment = Deployment::new(policy, &config.to_string(), SECRET_MAP);
    let output = deployment.check();
    assert!(output.status.success(), "{output:?}");
    let report = stdout(&output);
    for kind in ["channel", "thread"] {
        for (chat, person, tools) in [
            ("42", "ana", "none"),
            ("42", "ben", "cli-probe.upper"),
            ("*", "ana", "cli-probe.upper"),
        ] {
            assert!(
                report
                    .lines()
                    .any(|line| line.contains(&format!("{kind} */{chat}  "))
                        && line.contains(&format!(" -> {person} via "))
                        && line.ends_with(&format!("tools={tools}"))),
                "{report}"
            );
        }
    }
}

fn history(report: &str, place: &str, person: &str) -> String {
    let chat = format!("  {place}  ");
    let principal = format!(" -> {person} via ");
    let mut lines = report.lines();
    lines
        .find(|line| line.starts_with(&chat) && line.contains(&principal))
        .unwrap_or_else(|| panic!("missing {place} for {person}\n{report}"));
    lines
        .map_while(|line| line.strip_prefix("    "))
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn prompt_permission_without_an_allowed_call_gives_no_access_to_answers() {
    let policy =
        r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);"#;
    let broker = BROKER.replace(
        "principals:",
        "principals:\n  projects: {subjects: [drn:discord:channel:99:42]}",
    );
    let deployment = Deployment::new(policy, &broker, SECRET_MAP);
    let gateway = format!(
        "{GATEWAY}  /slack/slack/group: {{agent: tracker-bot}}
sessions:
  memory: {{path: journal}}
  assets: {{path: assets}}
"
    );
    write_private(&deployment.path("gateway.yaml"), gateway.as_bytes());
    let output = deployment.check();
    assert!(output.status.success(), "{output:?}");
    let report = stdout(&output);
    for place in ["channel */*", "thread 99/42", "directMessage team/*"] {
        assert_eq!(tools(&report, place, "ana"), "none");
        assert_eq!(history(&report, place, "ana"), "", "{place}");
    }
    assert_eq!(tools(&report, "groupDirectMessage team/*", "ana"), "none");
    assert_eq!(
        history(&report, "groupDirectMessage team/*", "ana"),
        "This speaker cannot ask, but their posts can shape answers to others in this group DM thread."
    );
}

#[test]
fn history_follows_the_selected_route_and_only_saved_turns_cross_grants() {
    let policy = r#"
@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
@id("upper") permit(principal, action == Dekopon::Action::"cli-probe.upper", resource)
unless { principal == Dekopon::Principal::"cai" };
@id("fetch") permit(principal, action == Dekopon::Action::"http-probe.fetch", resource)
when { context.agent == "tracker-bot" }
unless { principal == Dekopon::Principal::"ben" || principal == Dekopon::Principal::"cai" };
"#;
    let broker = BROKER.replace(
        "principals:",
        "principals:\n  projects: {subjects: [drn:discord:channel:99:42]}",
    );
    let deployment = Deployment::new(policy, &broker, SECRET_MAP);
    let gateway = format!("{GATEWAY}  /discord/discord/channel/brief: {{id: '43', agent: tracker-bot, memory: {{mode: oneShot}}}}
sessions:
  memory: {{path: journal}}
  assets: {{path: assets}}
");
    let report = |gateway: &str, continuity: &str| {
        write_private(&deployment.path("gateway.yaml"), gateway.as_bytes());
        write_private(
            &deployment.path("broker.yaml"),
            format!("{broker}chatMemory: {{continuityPolicy: {continuity}}}").as_bytes(),
        );
        let output = deployment.check();
        assert!(output.status.success(), "{output:?}");
        stdout(&output)
    };
    let paranoid = report(&gateway, "paranoid");
    let relaxed = report(&gateway, "relaxed");
    let decisions = |text: &str| {
        text.lines()
            .filter(|line| line.contains("prompt="))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(decisions(&paranoid), decisions(&relaxed));
    for (person, calls) in [
        ("ana", "cli-probe.upper, http-probe.fetch"),
        ("ben", "cli-probe.upper"),
    ] {
        for kind in ["channel", "thread"] {
            let place = format!("{kind} */*");
            assert_eq!(tools(&paranoid, &place, person), calls);
            let strict = history(&paranoid, &place, person);
            assert!(
                strict.contains(&format!("Members who can ask in the same {kind}")),
                "{strict}"
            );
            assert!(strict.contains("The speakers' allowed call names must match. Tighter limits on the same calls can leave old results visible."), "{strict}");
            assert!(!strict.contains("across different grants"), "{strict}");
            let open = history(&relaxed, &place, person);
            assert!(
                open.contains("saved tool results and files even across different grants"),
                "{open}"
            );
            assert!(!open.contains("must match"), "{open}");
            let mapped = format!("{kind} 99/42");
            assert_eq!(tools(&paranoid, &mapped, person), calls);
            assert!(history(&paranoid, &mapped, person).contains(
                "Everyone who can ask shares while the room's allowed call names stay the same, even if personal tools differ."
            ));
            assert_eq!(
                history(&paranoid, &format!("{kind} */43"), person),
                "No conversation history carries over between turns. Earlier attachments may still be available."
            );
        }
    }
    assert_eq!(
        history(&relaxed, "directMessage team/*", "ana"),
        "Only the sender can get answers based on this DM's history."
    );
    for place in ["channel */*", "thread 99/42", "channel */43"] {
        assert_eq!(tools(&relaxed, place, "cai"), "none");
        assert_eq!(history(&relaxed, place, "cai"), "", "{place}");
    }
    let resident = report(GATEWAY, "relaxed");
    let transient = history(&resident, "channel */*", "ben");
    assert!(
        transient.contains("allowed call names must match"),
        "{transient}"
    );
    assert!(!transient.contains("saved"), "{transient}");
}

#[test]
fn stored_group_dms_pool_only_within_one_dm_and_private_threads_stay_separate() {
    let broker = BROKER.replace(
        r#""drn:discord:user::2""#,
        r#""drn:discord:user::2", "drn:slack:user:team:u2""#,
    );
    let broker = broker.replace(
        r#""drn:discord:user::3""#,
        r#""drn:discord:user::3", "drn:slack:user:team:u3""#,
    );
    let deny = r#"@id("deny") forbid(principal == Dekopon::Principal::"cai", action == Dekopon::Action::"agent.prompt", resource);"#;
    let deployment = Deployment::new(
        &[PROMPT, PUBLIC, SEARCH, deny].concat(),
        &broker,
        SECRET_MAP,
    );
    for (level, scope, group_scope) in [
        (
            "thread",
            "Each thread in a group DM has its own history.",
            "in this group DM thread",
        ),
        (
            "channel",
            "All threads in the same group DM share one history.",
            "in this group DM",
        ),
    ] {
        let gateway = format!(
            "{GATEWAY}  /slack/slack/group: {{agent: tracker-bot, memory: {{level: {level}}}}}
  /slack/slack/group/brief: {{id: g0, agent: tracker-bot, memory: {{forgetAfterMs: 0}}}}
sessions:
  memory: {{path: journal}}
  assets: {{path: assets}}
"
        );
        write_private(&deployment.path("gateway.yaml"), gateway.as_bytes());
        let output = deployment.check();
        assert!(output.status.success(), "{output:?}");
        let report = stdout(&output);
        assert!(
            history(&report, "groupDirectMessage team/g0", "ana")
                .starts_with("Only history saved in the current millisecond can carry over."),
            "{report}"
        );
        let group = "groupDirectMessage team/*";
        for (place, scope) in [
            (group, group_scope),
            (
                "thread team/*",
                "if the agent is invited to or follows this thread in a private channel",
            ),
        ] {
            assert!(report.contains(&format!("  {place}  drn:slack:user:team:u3 -> cai via gateway (uid 501)  prompt=denied\n")), "{report}");
            assert_eq!(
                history(&report, place, "cai"),
                format!(
                    "This speaker cannot ask, but their posts can shape answers to others {scope}."
                )
            );
        }
        for (person, calls) in [
            ("ana", "cli-probe.upper, http-probe.fetch"),
            ("ben", "cli-probe.upper"),
        ] {
            assert_eq!(tools(&report, group, person), calls);
            let dm = history(&report, group, person);
            assert!(dm.starts_with(scope), "{dm}");
            assert!(!dm.contains("must match"), "{dm}");
            let thread = history(&report, "thread team/*", person);
            assert!(
                thread.contains("The speakers' allowed call names must match."),
                "{thread}"
            );
            assert!(
                thread.contains(
                    "In private channels, each thread the agent is invited to or follows has a separate history. In those threads,"
                ),
                "{thread}"
            );
            assert!(!thread.contains("group DM"), "{thread}");
            for text in [dm, thread] {
                assert!(text.contains("registered members who can ask share messages, replies and captured tool calls and results even when their tools differ."), "{text}");
                assert!(
                    text.contains("Private reasoning requires matching grants. Posts from registered members who cannot ask can still influence answers."),
                    "{text}"
                );
                assert!(
                    text.contains(
                        "Quoted posts from unregistered people can influence answers but do not let them ask."
                    ),
                    "{text}"
                );
            }
        }
    }
}
