use std::{fs, os::unix::fs::DirBuilderExt as _, path::Path};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use dekopon_broker::InvocationRequest;
use dekopon_broker_protocol::{
    ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind, Trigger,
};
use dekopon_core::{AttestedSubject, SecretUseProposal};
use serde_json::{Value, json};

use super::*;
use crate::env_file::private_directory;

const VALUES: &str = include_str!("../../../../../examples/github-app/values.yaml");
const WIDGETS: &str = "drn:secret:github/widgets";

fn sample() -> Value {
    serde_yaml::from_str(VALUES).expect("GitHub App values")
}

fn secret_map(sample: &Value, root: &Path) -> Value {
    serde_yaml::from_str(
        &sample["broker"]["secretMap"]["inline"]
            .as_str()
            .unwrap()
            .replace("/etc/dekopon", root.to_str().unwrap()),
    )
    .unwrap()
}

#[test]
fn the_two_installations_share_one_private_key_and_the_pat_works_alone() {
    let temporary = private_directory();
    let root = temporary.path();
    let mut sample = sample();
    let mut map = secret_map(&sample, root);
    let [file] = sample["broker"]["privateFiles"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("one key mount")
    };
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("private"))
        .unwrap();
    let pem = root.join("private").join(file["file"].as_str().unwrap());
    write_broker_fixture(&pem, include_str!("../../fixture/github-app-test-only.pem"));
    let path = write_chart_sample_broker(root, &sample, |_| {});
    let map_path = root.join("secret-map.yaml");
    write_broker_fixture(&map_path, &map.to_string());
    assert_broker_check_passes("GitHub App", &path, &["--materialized"]);

    fs::remove_file(pem).unwrap();
    let mut pat: Value = serde_yaml::from_str(include_str!(
        "../../../../../examples/github-app/pat-source.yaml"
    ))
    .unwrap();
    map["secrets"].as_array_mut().unwrap().truncate(1);
    map["secrets"][0]["source"] = pat["source"].take();
    write_broker_fixture(&root.join("private/widgets.pat"), "fixture-for-widgets");
    write_broker_fixture(
        &map_path,
        &map.to_string()
            .replace("/etc/dekopon", root.to_str().unwrap()),
    );
    let policy = &mut sample["broker"]["policies"]["inline"];
    *policy = policy
        .as_str()
        .unwrap()
        .split_once("@id(\"alice-picks-manual\")")
        .unwrap()
        .0
        .replace(", Dekopon::Agent::\"manual-reader\"", "")
        .replace(", \"manual-reader\"", "")
        .into();
    let path = write_chart_sample_broker(root, &sample, |config| {
        config["agents"]
            .as_object_mut()
            .unwrap()
            .remove("manual-reader");
        config["agents"]["reader"]["credentials"]["gh"]
            .as_object_mut()
            .unwrap()
            .remove("pick");
    });
    assert_broker_check_passes("fine-grained PAT", &path, &["--materialized"]);
}

fn reader(user: &str, agent: &str) -> Attestation {
    Attestation::for_chat(
        AttestedSubject::one(format!("drn:slack:user:t0123abcd:u{user}").parse().unwrap()).unwrap(),
        agent.parse().unwrap(),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "example-slack".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: Some("t0123abcd".to_owned()),
                id: "d0123abc".to_owned(),
                thread: None,
            },
            trigger: Trigger::Message,
            delivery: None,
        },
    )
}

fn loopback(root: &Path, github: &LoopbackServer, git_remote: &LoopbackServer) -> PathBuf {
    let mut sample = sample();
    let mut map = secret_map(&sample, root);
    for (entry, name) in map["secrets"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .zip(["widgets", "manual"])
    {
        let path = root.join(name);
        write_broker_fixture(&path, &format!("fixture-for-{name}"));
        entry["source"] = json!({"kind":"secureFile", "path":path});
    }
    // The HTTP probe stands in for git.fetch, which core does not ship.
    let git = include_str!("../../../../../examples/github-app/git-fetch.yaml")
        .replace("git.fetch", "http-probe.fetch")
        .replace("git:", "http-probe:");
    let mut docs =
        serde_yaml::Deserializer::from_str(&git).map(|doc| Value::deserialize(doc).unwrap());
    let mut fragment = docs.next().unwrap();
    let mut binding = docs.next().unwrap();
    let widgets = &mut map["secrets"][0];
    widgets["destinations"]
        .as_array_mut()
        .unwrap()
        .push(json!("github.com"));
    widgets["bindings"]
        .as_array_mut()
        .unwrap()
        .push(binding[0].take());
    let policy = &mut sample["broker"]["policies"]["inline"];
    *policy = format!(
        "{}\n{}",
        policy.as_str().unwrap(),
        include_str!("../../../../../examples/github-app/git-fetch.cedar")
            .replace("git.fetch", "http-probe.fetch")
            .replace("\"git\"", "\"http-probe\"")
    )
    .into();
    let upstream = github.authority();
    write_broker_fixture(
        &root.join("secret-map.yaml"),
        &map.to_string()
            .replace("api.github.com", upstream)
            .replace("github.com", git_remote.authority()),
    );
    write_chart_sample_broker(root, &sample, |config| {
        config["identities"].as_array_mut().unwrap().truncate(1);
        config["identities"][0]["uid"] = dekopon_brokerd::current_uid().into();
        config["providerSettings"] = json!({ "gh": { "baseUrl": github.url() } });
        let probe = copy_component(root, "http-probe-provider.wasm");
        config["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!(probe));
        config["agents"]["reader"]["credentials"]["http-probe"] =
            fragment["agents"]["reader"]["credentials"]["http-probe"].take();
        config["storage"] = fragment["storage"].take();
        config["storage"]["rootPath"] = json!(root.join("storage"));
        config["capabilities"]["http-probe"] = fragment["capabilities"]["http-probe"].take();
        for (provider, original, host) in [
            ("gh", "api.github.com", upstream),
            ("http-probe", "github.com", git_remote.authority()),
        ] {
            let http = &mut config["capabilities"][provider]["constraints"]["http"];
            assert_eq!(http["allowedHosts"], json!([original]));
            http["allowedHosts"] = json!([host]);
            http["allowPlaintextLoopback"] = true.into();
        }
    })
}

fn assert_request(server: &LoopbackServer, path: &str, authorization: &str) {
    let request = server.request_text();
    assert_eq!(
        request.lines().next().unwrap(),
        format!("GET {path} HTTP/1.1")
    );
    let auth = request
        .lines()
        .filter(|line| line.to_ascii_lowercase().starts_with("authorization:"))
        .collect::<Vec<_>>();
    assert_eq!(auth, [format!("authorization: {authorization}")]);
    assert!(server.recorded().is_empty());
}

async fn read_file(client: &BrokerClient, user: &str, agent: &str, command: &str) -> Value {
    let (streams, stdout) = stdio(None);
    let response = client
        .run(
            Some(reader(user, agent)),
            RunRequest {
                invocation: format!("{user}-{agent}").parse().unwrap(),
                trace_parent: TRACE_PARENT.parse().unwrap(),
                word: "gh".to_owned(),
                argv: command
                    .split_whitespace()
                    .map(|arg| Arg::Text(arg.to_owned()))
                    .collect(),
            },
            streams,
            async |_| panic!("unexpected upcall"),
        )
        .await
        .unwrap();
    let RunOutcome::Invoked {
        capability,
        input,
        result,
        ..
    } = response.outcome
    else {
        panic!("expected gh read: {:?}", response.outcome)
    };
    assert_eq!(capability.as_str(), "gh.content.read");
    assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
    assert_eq!(
        String::from_utf8(stdout.join().unwrap()).unwrap().trim(),
        "hi"
    );
    input
}

#[tokio::test(flavor = "multi_thread")]
async fn only_alice_can_pick_the_other_installation_and_fetch_requires_basic() {
    let temporary = private_directory();
    let root = temporary.path();
    let github = github_stand_in("1111111111111111111111111111111111111111");
    let git = LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    let config = loopback(root, &github, &git);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut service = tokio::spawn(dekopon_brokerd::run(
        config,
        shutdown_on(stopped),
        ShutdownDeadline::default(),
    ));
    let socket = root.join("broker.sock");
    wait_for_socket(&socket, &mut service).await;
    let client = BrokerClient::new(
        &socket,
        dekopon_brokerd::current_uid(),
        FrameLimits::default(),
    )
    .unwrap();

    let mut commands = VALUES
        .lines()
        .filter_map(|line| line.strip_prefix("#   gh "));
    let widgets = commands.next().unwrap();
    let manual = commands.next().unwrap();
    let widgets_input = read_file(&client, "bob", "reader", widgets).await;
    assert_request(
        &github,
        "/repos/acme/widgets/contents/README.md?ref=main",
        "Bearer fixture-for-widgets",
    );
    let manual_input = read_file(&client, "alice", "manual-reader", manual).await;
    let path = "/repos/example-org/manual/contents/README.md?ref=main";
    assert_request(&github, path, "Bearer fixture-for-manual");

    let pick: SecretUseProposal = serde_yaml::from_str(
        VALUES
            .lines()
            .find_map(|line| line.strip_prefix("#   secretUse: "))
            .unwrap(),
    )
    .unwrap();
    let basic = |username: &str| SecretUseProposal::HttpBasic {
        secret: WIDGETS.parse().unwrap(),
        username: username.into(),
    };
    let bearer = SecretUseProposal::HttpBearer {
        secret: WIDGETS.parse().unwrap(),
    };
    let refs = "/acme/widgets.git/info/refs?service=git-upload-pack";
    let fetch = json!({"uri":format!("{}{refs}",git.url())});
    let read = ("gh.content.read", &widgets_input);
    let other = ("gh.content.read", &manual_input);
    let fetch = ("http-probe.fetch", &fetch);
    let login = basic("x-access-token");
    let auth = format!(
        "Basic {}",
        STANDARD.encode("x-access-token:fixture-for-widgets")
    );
    let rest = Ok((&github, path, "Bearer fixture-for-manual"));
    let basic_auth = Ok((&git, refs, auth.as_str()));
    let denied = Err("secret-denied");
    for (id, user, (action, input), proposal, request) in [
        ("wrong-repo", "alice", other, None, Err("denied")),
        ("pick", "alice", other, Some(pick.clone()), rest),
        ("ungranted", "bob", other, Some(pick), denied),
        ("basic-rest", "alice", read, Some(login.clone()), denied),
        ("bearer-fetch", "alice", fetch, Some(bearer), denied),
        ("wrong-user", "alice", fetch, Some(basic("alice")), denied),
        ("fetch", "alice", fetch, Some(login), basic_auth),
    ] {
        let (streams, stdout) = stdio(None);
        let response = client
            .invoke(
                Some(reader(user, "reader")),
                InvocationRequest {
                    id: id.parse().unwrap(),
                    capability: capability(action),
                    trace_parent: TRACE_PARENT.parse().unwrap(),
                    memory: None,
                    secret_use: proposal,
                    input: input.clone(),
                },
                streams,
                async |_| panic!("unexpected upcall"),
            )
            .await
            .unwrap();
        stdout.join().unwrap();
        let result = response.result;
        match request {
            Ok((server, path, auth)) => {
                assert_eq!(
                    result.outcome,
                    InvocationOutcome::Succeeded,
                    "{id}: {result:?}"
                );
                assert_request(server, path, auth);
            }
            Err(error) => {
                assert_eq!(
                    result.outcome,
                    InvocationOutcome::Denied,
                    "{id}: {result:?}"
                );
                assert_eq!(result.error.as_deref(), Some(error), "{id}");
            }
        }
        assert!(github.recorded().is_empty() && git.recorded().is_empty());
    }
    stop.send(()).unwrap();
    service.await.unwrap().unwrap();
}
