use super::*;
use dekopon_broker::{ChatScopeClaim, ChatTransportKind, ConversationKind, Trigger};
use dekopon_core::AttestedSubject;

const ALICE: &str = "drn:slack:user:t0123abc:u0123abc";
const BOB: &str = "drn:slack:user:t0123abc:u0123def";

fn deployment() -> Deployment {
    let host = "localhost:443";
    let mut deployment = Deployment::new(&TestTls::new(), &[host]);
    deployment.login(LOGIN_A, "service-a", &[FETCH, PURGE], host);
    deployment.list("http-probe", json!({"pick":[LOGIN_A]}));
    deployment.document["principals"] = json!({
        "alice": {"subjects":[ALICE], "use":["read","write"]},
        "bob": {"subjects":[BOB], "use":["basic"]}
    });
    deployment.document["toolSets"] = json!({
        "read": {"agents":["reader"],"actions":[FETCH],"login":LOGIN_A},
        "basic": {"agents":["reader"],"actions":[FETCH]},
        "write": {"agents":["reader"],"actions":[PURGE,COUNT]}
    });
    deployment.document["rooms"] = json!({
        "team":{"transport":"work","id":"cteam","use":{"alice":["basic"]}},
        "quiet":{"transport":"work","id":"cquiet","use":{"alice":[]}}
    });
    deployment.policies = r#"
@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
@id("manual") permit(principal, action == Dekopon::Action::"cli-probe.upper", resource);
@id("no-count") forbid(principal, action == Dekopon::Action::"cli-probe.count", resource);
"#
    .to_owned();
    deployment
}

pub(super) fn claim(subject: &str, id: &str, kind: ConversationKind) -> Attestation {
    let subject = subject.parse().unwrap();
    let mut conversation = crate::sample_conversation(ChatTransportKind::Slack, kind, &subject);
    conversation.id = id.to_owned();
    Attestation::for_chat(
        AttestedSubject::one(subject).unwrap(),
        "reader".parse().unwrap(),
        ChatScopeClaim {
            transport: "work".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation,
            level: None,
            participant: None,
            github: None,
            trigger: Trigger::Message,
            delivery: None,
        },
    )
}

fn context(candidate: &Candidate, claim: &Attestation) -> dekopon_broker::AuthenticatedContext {
    let peer = &candidate.ready.identities[&crate::current_uid()];
    let (context, refusal) =
        candidate
            .ready
            .broker
            .resolve_context(&peer.context, peer.attestor.as_ref(), claim);
    assert!(refusal.is_none(), "prompt allowed");
    context
}

fn tools(candidate: &Candidate, claim: &Attestation) -> Vec<String> {
    candidate
        .ready
        .broker
        .capabilities(&context(candidate, claim))
        .into_iter()
        .map(|tool| tool.capability.id.to_string())
        .collect()
}

#[tokio::test]
async fn each_turn_uses_the_speakers_list_and_only_their_room_replacements() {
    use ConversationKind::{Channel, DirectMessage, Thread};
    let owner = deployment().serving().await;
    let active = owner.active();
    let broker = &active.ready.broker;
    for subject in [ALICE, BOB, ALICE] {
        let turn = claim(subject, "cother", Thread);
        let write = PURGE.parse().unwrap();
        let decision = broker.authorize_invocation(&context(&active, &turn), &write, None);
        assert_eq!(decision.is_ok(), subject == ALICE);
        assert_eq!(
            tools(&active, &turn).iter().any(|id| id == PURGE),
            subject == ALICE
        );
    }
    for kind in [Channel, Thread] {
        for person in [ALICE, BOB] {
            assert_eq!(
                tools(&active, &claim(person, "cteam", kind)),
                [UPPER, FETCH]
            );
        }
        let mut wake = claim(ALICE, "cteam", kind);
        wake.scope.as_mut().unwrap().trigger = Trigger::Wake;
        assert_eq!(tools(&active, &wake), [UPPER, FETCH]);
    }
    assert_eq!(tools(&active, &claim(ALICE, "cquiet", Thread)), [UPPER]);
    assert_eq!(
        tools(&active, &claim(BOB, "cquiet", Thread)),
        [UPPER, FETCH]
    );
    assert_eq!(
        tools(&active, &claim(ALICE, "dalice", DirectMessage)),
        [UPPER, FETCH, PURGE]
    );
    let mut elsewhere = claim(ALICE, "cteam", Thread);
    elsewhere.scope.as_mut().unwrap().transport = "home".parse().unwrap();
    assert_eq!(tools(&active, &elsewhere), [UPPER, FETCH, PURGE]);
    elsewhere.agent = "other".parse().unwrap();
    assert_eq!(tools(&active, &elsewhere), [UPPER]);
}

#[tokio::test]
async fn a_pick_is_open_only_for_the_sets_person_agent_place_and_member_actions() {
    let mut deployment = deployment();
    deployment.document["actionGroups"] = json!({"ops:web":[FETCH]});
    deployment.document["toolSets"]["read"]["actions"] = json!(["ops:web"]);
    deployment.policies.push_str(
        r#"
@id("manual-web") permit(principal, action in Dekopon::Action::"http-probe:*", resource);"#,
    );
    deployment.document["rooms"]["special"] =
        json!({"transport":"work","id":"cspecial","use":{"bob":["read"]}});
    deployment.document["agents"]["other"] = deployment.document["agents"]["reader"].clone();
    deployment.policies.push_str(r#"
@id("other") permit(principal, action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"other");"#);
    let owner = deployment.serving().await;
    let active = owner.active();
    let broker = &active.ready.broker;
    for (subject, room, agent, action, open) in [
        (ALICE, "cother", "reader", FETCH, true),
        (ALICE, "cother", "reader", PURGE, false),
        (ALICE, "cteam", "reader", FETCH, false),
        (ALICE, "cquiet", "reader", FETCH, false),
        (ALICE, "cother", "other", FETCH, false),
        (BOB, "cother", "reader", FETCH, false),
        (BOB, "cspecial", "reader", FETCH, true),
    ] {
        let mut turn = claim(subject, room, ConversationKind::Thread);
        turn.agent = agent.parse().unwrap();
        let context = context(&active, &turn);
        let capability = action.parse().unwrap();
        let mut decision = broker
            .authorize_invocation(&context, &capability, None)
            .ok()
            .unwrap();
        let pick = SecretUseProposal::HttpBearer {
            secret: LOGIN_A.parse().unwrap(),
        };
        assert_eq!(
            broker
                .check_login(&context, &capability, Some(pick), &mut decision)
                .is_ok(),
            open,
            "{subject} {room} {agent} {action}"
        );
    }
}

#[tokio::test]
async fn action_group_edits_swap_room_and_principal_tools_and_their_login_together() {
    let mut deployment = deployment();
    deployment.document["actionGroups"] = json!({"ops:web":[FETCH]});
    deployment.document["toolSets"]["read"]["actions"] = json!(["ops:web"]);
    deployment.document["principals"]["alice"]["use"] = json!(["read"]);
    deployment.document["rooms"]["team"]["use"]["bob"] = json!(["read"]);
    let owner = deployment.serving().await;
    let before = owner.active();
    deployment.document["actionGroups"]["ops:web"] = json!([FETCH, PURGE]);
    deployment.reload(&owner).await;
    let after = owner.active();
    let broker = &after.ready.broker;
    assert_ne!(before.ready.broker.policy_digest(), broker.policy_digest());
    let capability = PURGE.parse().unwrap();
    for (person, room) in [(ALICE, "cother"), (BOB, "cteam")] {
        let turn = claim(person, room, ConversationKind::Thread);
        assert_eq!(tools(&before, &turn), [UPPER, FETCH]);
        assert_eq!(tools(&after, &turn), [UPPER, FETCH, PURGE]);
        assert!(
            before
                .ready
                .broker
                .authorize_invocation(&context(&before, &turn), &capability, None)
                .is_err()
        );
        let context = context(&after, &turn);
        let mut decision = broker
            .authorize_invocation(&context, &capability, None)
            .unwrap_or_else(|refusal| panic!("{}", refusal.reason));
        let pick = SecretUseProposal::HttpBearer {
            secret: LOGIN_A.parse().unwrap(),
        };
        assert!(
            broker
                .check_login(&context, &capability, Some(pick), &mut decision)
                .is_ok()
        );
    }
    assert_eq!(
        tools(&after, &claim(BOB, "cother", ConversationKind::Thread)),
        [UPPER, FETCH]
    );
    deployment.document["actionGroups"]["ops:web"] = json!(["ops:other"]);
    deployment.write();
    assert_eq!(reloaded(&owner).await.1, Reload::Refused);
    assert_eq!(
        tools(
            &owner.active(),
            &claim(BOB, "cteam", ConversationKind::Thread)
        ),
        [UPPER, FETCH, PURGE]
    );
}

#[tokio::test]
async fn reloading_an_unknown_group_member_warns_once_by_group_and_command() {
    let mut deployment = deployment();
    deployment.document["actionGroups"] = json!({"ops:web":[FETCH]});
    deployment.document["toolSets"]["read"]["actions"] = json!(["ops:web"]);
    let owner = deployment.serving().await;
    let captured = CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    deployment.document["actionGroups"]["ops:web"] = json!([FETCH, "http-probe.ftech"]);
    deployment.reload(&owner).await;
    assert_eq!(reloaded(&owner).await.1, Reload::Unchanged);
    let warnings = captured.events_where(
        "dekopon_brokerd::audit",
        &[("audit.event", "policy.name.unresolved")],
    );
    let [warning] = warnings.as_slice() else {
        panic!("{}", captured.events_text())
    };
    assert_eq!(warning.field("policy.id"), Some("actionGroups.ops:web"));
    assert_eq!(warning.field("name.kind"), Some("capability"));
    assert_eq!(warning.field("name"), Some("http-probe.ftech"));
}

#[tokio::test]
async fn unknown_action_group_members_warn_by_group_and_grant_nothing_unless_declared() {
    let mut deployment = deployment();
    deployment.document["actionGroups"] =
        json!({"ops:missing":["http-probe.typo"], "ops:mixed":[FETCH,"other.typo"]});
    deployment.document["toolSets"]["read"]["actions"] = json!(["ops:missing"]);
    deployment.document["principals"]["alice"]["use"] = json!(["read"]);
    deployment.policies.push_str(r#"
@id("mixed") permit(principal == Dekopon::Principal::"bob", action in Dekopon::Action::"ops:mixed", resource);"#);
    deployment.document["principals"]["bob"]["use"] = json!([]);
    deployment.write();
    let report = crate::check(deployment.config(), None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
    for (group, member) in [
        ("ops:missing", "http-probe.typo"),
        ("ops:mixed", "other.typo"),
    ] {
        assert!(
            report.warnings.iter().any(|issue| matches!(issue,
                StartupWarning::UnresolvedPolicyName { policy, kind: "capability", name }
                if policy == &format!("actionGroups.{group}") && name == member
            )),
            "{report:?}"
        );
    }
    let owner = deployment.serving().await;
    for (person, expected) in [(ALICE, vec![UPPER]), (BOB, vec![UPPER, FETCH])] {
        assert_eq!(
            tools(
                &owner.active(),
                &claim(person, "cother", ConversationKind::Thread)
            ),
            expected
        );
    }
    deployment.document["strict"] = json!(true);
    deployment.write();
    let report = crate::check(deployment.config(), None, None).await;
    assert!(
        matches!(report.problems.as_slice(), [BrokerdError::Policy {
            source: dekopon_broker::PolicyBuildError::ActionGroups { problems }, ..
        }] if problems.len() == 2),
        "{report:?}"
    );
}

#[tokio::test]
async fn edits_swap_the_policy_and_a_broken_list_leaves_the_last_grant_in_force() {
    let mut deployment = deployment();
    let owner = deployment.serving().await;
    let turn = claim(ALICE, "cquiet", ConversationKind::Thread);
    let before = owner.active();
    let previous = deployment.root.path().join("previous.yaml");
    write_config(&previous, &deployment.document);
    deployment.document["rooms"]["quiet"]["use"] = json!({});
    deployment.reload(&owner).await;
    assert_ne!(
        before.ready.broker.policy_digest(),
        owner.active().ready.broker.policy_digest()
    );
    assert_eq!(tools(&owner.active(), &turn), [UPPER, FETCH, PURGE]);
    let changes = crate::check_diff(&deployment.config(), &previous)
        .await
        .unwrap();
    assert_eq!(changes.swap, ["policies", "rooms"]);
    assert!(changes.restart_required.is_empty());
    deployment.document["principals"]["alice"]["use"] = json!(["read"]);
    deployment.reload(&owner).await;
    assert_eq!(tools(&owner.active(), &turn), [UPPER, FETCH]);
    deployment.document["toolSets"]["read"]["actions"] = json!([PURGE]);
    deployment.reload(&owner).await;
    assert_eq!(tools(&owner.active(), &turn), [UPPER, PURGE]);
    deployment.document["toolSets"]["read"]["actions"] = json!(["agent.prompt"]);
    deployment.write();
    assert_eq!(reloaded(&owner).await.1, Reload::Refused);
    assert_eq!(tools(&owner.active(), &turn), [UPPER, PURGE]);
}

#[tokio::test]
async fn check_reports_bad_references_empty_lists_and_duplicate_rooms_together() {
    use crate::tools::ToolProblem;
    let mut deployment = deployment();
    deployment.document["actionGroups"] = json!({"ops:*":[FETCH]});
    deployment.document["principals"]["alice"]["use"] = json!(["raed", "raed"]);
    deployment.document["rooms"]["other"] =
        json!({"transport":"work","id":"cteam","use":{"alcie":["missing"]}});
    deployment.document["toolSets"]["empty"] = json!({"agents":[]});
    deployment.document["toolSets"]["unused"] = json!({"actions":["http-probe.ftech","secret.use","agent.prompt","absent:*","http-probe:read-only"],"login":MISSPELLED});
    deployment.write();
    let report = crate::check(deployment.config(), None, None).await;
    let [
        BrokerdError::Config(crate::ConfigError::Tools { problems }),
        BrokerdError::Policy {
            source: dekopon_broker::PolicyBuildError::ActionGroups { .. },
            ..
        },
    ] = report.problems.as_slice()
    else {
        panic!("{report:?}")
    };
    for name in ["raed", "missing"] {
        assert!(problems.iter().any(
            |issue| matches!(issue,ToolProblem::UnknownSet {name: bad,..} if bad.as_str()==name)
        ));
    }
    for action in [
        "http-probe.ftech",
        "secret.use",
        "agent.prompt",
        "absent:*",
        "http-probe:read-only",
    ] {
        assert!(problems.iter().any(
            |issue| matches!(issue,ToolProblem::UnknownAction {action: bad,..} if bad==action)
        ));
    }
    for key in ["empty.agents", "empty.actions", "unused.agents"] {
        assert!(problems.iter().any(
            |issue| matches!(issue,ToolProblem::Empty {path} if path==&format!("toolSets.{key}"))
        ));
    }
    assert!(problems.iter().any(
        |issue| matches!(issue,ToolProblem::UnknownLogin {login,..} if login.as_str()==MISSPELLED)
    ));
    assert!(problems.iter().any(
        |issue| matches!(issue,ToolProblem::UnknownPerson {person,..} if person.as_str()=="alcie")
    ));
    assert!(
        problems
            .iter()
            .any(|issue| matches!(issue, ToolProblem::DuplicatePlace { .. }))
    );
    assert!(
        problems
            .iter()
            .any(|issue| matches!(issue, ToolProblem::Duplicate { .. }))
    );
}

#[tokio::test]
async fn fragments_compile_the_same_permits_and_never_admit_authored_broker_ids() {
    let mut deployment = deployment();
    deployment.document["actionGroups"] = json!({"ops:web":[FETCH], "ops:write":[PURGE,COUNT]});
    deployment.document["toolSets"]["read"]["actions"] = json!(["ops:web"]);
    deployment.document["toolSets"]["write"]["actions"] = json!(["ops:write"]);
    deployment.write();
    let single = crate::check(deployment.config(), None, None).await;
    assert!(single.problems.is_empty(), "{single:?}");
    let directory = deployment.root.path().join("broker.d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let doc = &mut deployment.document;
    doc.as_object_mut().unwrap().remove("policiesPath");
    doc["providers"] = json!(["../http-probe.wasm", "../cli-probe.wasm"]);
    doc["secretMapPath"] = json!("../secret-map.yaml");
    let tools = doc["toolSets"]
        .as_object_mut()
        .unwrap()
        .remove("read")
        .unwrap();
    let room = doc["rooms"]
        .as_object_mut()
        .unwrap()
        .remove("team")
        .unwrap();
    let web = doc["actionGroups"]
        .as_object_mut()
        .unwrap()
        .remove("ops:web")
        .unwrap();
    write_config(&directory.join("host.yaml"), doc);
    write_config(
        &directory.join("extra.yaml"),
        &json!({"actionGroups":{"ops:web":web},"toolSets":{"read":tools},"rooms":{"team":room}}),
    );
    let policy = directory.join("permissions.cedar");
    write_owner_only(&policy, deployment.policies.as_bytes());
    let split = crate::check(&directory, None, None).await;
    assert!(split.problems.is_empty(), "{split:?}");
    assert_eq!(split.policy_digest, single.policy_digest);
    write_owner_only(
        &policy,
        br#"@id("dekopon-broker-tools..alice..read..default") permit(principal,action,resource);"#,
    );
    let refused = crate::check(&directory, None, None).await;
    assert!(
        matches!(
            refused.problems.as_slice(),
            [BrokerdError::Policy {
                source: dekopon_broker::PolicyBuildError::ReservedPolicyId { .. },
                ..
            }]
        ),
        "{refused:?}"
    );
    let duplicate = directory.join("more.yaml");
    write_config(
        &duplicate,
        &json!({"actionGroups":{"ops:web":[], "ops:write":[]}}),
    );
    let Err(crate::ConfigError::Fragments(dekopon_core::fragments::FragmentError::Conflicts {
        conflicts,
    })) = crate::config::load(&directory, crate::current_uid()).await
    else {
        panic!("expected duplicate group names");
    };
    for (group, file) in [("ops:web", "extra.yaml"), ("ops:write", "host.yaml")] {
        assert!(
            conflicts
                .iter()
                .any(|issue| issue.key == format!("actionGroups.{group}")
                    && issue.files == [directory.join(file), duplicate.clone()])
        );
    }
}

#[tokio::test]
async fn invocation_traces_distinguish_a_winning_forbid_from_no_permit() {
    let owner = deployment().serving().await;
    let active = owner.active();
    let peer = &active.ready.identities[&crate::current_uid()];
    let captured = CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    for (subject, action, denial, ids) in [
        (ALICE, COUNT, "forbid", Some("no-count")),
        (BOB, PURGE, "no permit matched", None),
    ] {
        let mut request = generation_invocation("denied", false);
        request.capability = action.parse().unwrap();
        let turn = claim(subject, "cother", ConversationKind::Thread).bound_to(request.id.clone());
        let reply = active
            .ready
            .broker
            .invoke(
                &peer.context,
                peer.attestor.as_ref(),
                Some(&turn),
                request,
                AssetInputs::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.result.outcome, Denied);
        let trace = captured.events_where(
            "dekopon_broker::audit",
            &[
                ("audit.event", "broker.decision"),
                ("capability.id", action),
            ],
        );
        let [record] = trace.as_slice() else {
            panic!("{}", captured.events_text())
        };
        assert_eq!(record.field("policy.ids"), ids);
        assert_eq!(record.field("policy.denial"), Some(denial));
        assert_eq!(record.field("policy.forbid_ids"), ids);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_records_the_generated_tool_and_login_ids() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let mut deployment = Deployment::new(&tls, &[&service.authority]);
    deployment.login(LOGIN_A, "service-a", &[FETCH], &service.authority);
    deployment.list("http-probe", json!({"pick":[LOGIN_A]}));
    deployment.document["toolSets"] =
        json!({"read":{"agents":["reader"],"actions":[FETCH],"login":LOGIN_A}});
    deployment.document["principals"]["alice"]["use"] = json!(["read"]);
    deployment
        .policies
        .truncate(POLICIES.find("@id(\"commands\")").unwrap());
    let owner = deployment.serving().await;
    let capture = CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (result, _) = run(
        &owner.active(),
        FETCH,
        json!({"uri":format!("https://{}/items",service.authority)}),
        Some(LOGIN_A),
    )
    .await;
    assert_eq!(result.result.outcome, Succeeded);
    assert_eq!(service.authorizations(), [bearer(TOKEN_A)]);
    let trace = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("decision.point", "invocation"),
        ],
    );
    let [record] = trace.as_slice() else {
        panic!("{}", capture.events_text())
    };
    let id = "dekopon-broker-tools..alice..read..default";
    assert_eq!(
        record.field("policy.ids"),
        Some(format!("{id},{id}..login").as_str())
    );
}

#[tokio::test]
async fn null_wrong_types_and_duplicate_keys_never_become_room_grants_or_revocations() {
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let file = root.path().join("broker.yaml");
    for invalid in [
        "actionGroups: null",
        "actionGroups: {ops:web: [true]}",
        "actionGroups: {ops:web: [ops:other]}",
        "actionGroups: {ops:web: [http-probe.fetch], ops:web: []}",
        "rooms: null",
        "toolSets: {read: {agents: [true], actions: [read]}}",
        "toolSets: {read: {agents: [reader], actions: [read], login: null}}",
        "principals: {alice: {use: null}}",
        "rooms: {team: {transport: work, id: cteam, use: {alice: null}}}",
        "rooms: {team: {transport: work, id: cteam, use: {alice: [read], alice: []}}}",
        "rooms: {team: {transport: work, id: cteam, use: {alice: [[read]]}}}",
        "rooms: {team: {transport: work, id: cteam, use: {alice: read}}}",
        "rooms: {team: {transport: work, use: {alice: []}}}",
    ] {
        let config = format!(
            "apiVersion: {}\nsocketPath: broker.sock\n{invalid}\n",
            crate::CONFIG_API_VERSION
        );
        write_owner_only(&file, config.as_bytes());
        for path in [file.as_path(), root.path()] {
            let refused = crate::config::load(path, crate::current_uid())
                .await
                .unwrap_err();
            assert!(
                matches!(refused, crate::ConfigError::Decode { .. }),
                "{invalid}: {refused:?}"
            );
        }
    }
}
