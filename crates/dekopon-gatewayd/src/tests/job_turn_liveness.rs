use super::*;
use crate::wake::Anchor;

const ASKER: &str = "u9xyz";
const ROOT: &str = "1700000000.000001";

#[derive(Clone, Copy, Debug)]
enum Starter {
    JobEnd,
    SubagentQuestion,
}

const STARTERS: [Starter; 2] = [Starter::JobEnd, Starter::SubagentQuestion];

async fn until(what: &str, reached: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !reached() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

struct Served {
    events: dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Refuse>,
    stop: tokio::sync::oneshot::Sender<()>,
    serving: tokio::task::JoinHandle<crate::ServeOutcome>,
    runner: Arc<SessionRunner>,
    models: Arc<InterruptibleModel>,
    job: Arc<HeldRun>,
    subagent: Option<Box<dyn Send>>,
    _directory: tempfile::TempDir,
}

impl Served {
    // The second turn waits after its first tool call, so a test can look at the chat while it works.
    async fn new(
        transport: Value,
        starter: Starter,
        then: AssistantTurn,
        driver: Arc<dyn ChatDriver>,
    ) -> Self {
        let directory = temporary();
        let name = transport["name"].as_str().unwrap().to_owned();
        let mut document = document(directory.path());
        document["routes"][0]["transport"] = json!(name);
        document["transports"][0] = transport;
        let config = resolved(directory.path(), &document).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let job = Arc::new(HeldRun::default());
        let (script, replies) = match starter {
            Starter::JobEnd => (
                "probe upper --text count &",
                vec![
                    probe_listing(),
                    probe_listing(),
                    upper_proposal("count"),
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
                    probe_listing(),
                    probe_listing(),
                ],
            ),
            Starter::SubagentQuestion => ("sleep 60 &", vec![probe_listing(); 4]),
        };
        let (broker, _) = scripted_broker(
            directory.path(),
            replies.into_iter().map(|reply| (reply, vec![])).collect(),
            &["gateway-actions.ask"],
            Some(Arc::clone(&job)),
        )
        .await;
        let models = InterruptibleModel::at_request(
            [
                script_call(script),
                answer("Counting."),
                script_call("true"),
                then,
                answer("Went on."),
            ],
            4,
        );
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 4);
        let (events, receiver) = dekopon_concurrency::Queue::refusing("gateway.inbound", 8);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(serve(
            Arc::clone(&runner),
            Arc::new(routes),
            Arc::default(),
            Arc::new(BTreeMap::from([(name, driver)])),
            Arc::default(),
            receiver,
            dekopon_test_support::shutdown_on(stopped),
            Duration::from_secs(1),
        ));
        Self {
            events,
            stop,
            serving,
            runner,
            models,
            job,
            subagent: None,
            _directory: directory,
        }
    }

    async fn start_second_turn(&mut self, starter: Starter) {
        match starter {
            Starter::JobEnd => self.job.release.notify_one(),
            Starter::SubagentQuestion => {
                let job = crate::calls::Caller::Job(dekopon_process::JobId::new(1));
                let (asker, subagent) = crate::children::tests::attached(&self.runner.jobs, job);
                // Its question is withdrawn once it ends.
                self.subagent = Some(Box::new(subagent));
                let asker = asker.subagent().unwrap();
                let asked = self
                    .runner
                    .jobs
                    .ask(asker, "which release?".into(), None, None);
                // The first turn can still be giving up its place, and then the question waits for it.
                assert_ne!(asked.unwrap().await.unwrap(), crate::jobs::Landed::NextStep);
            }
        }
        self.models.wait_until_entered().await;
    }

    async fn finish(self) {
        self.stop.send(()).unwrap();
        self.serving.await.unwrap();
    }
}

struct SlackChat {
    served: Served,
    http: HttpMock,
    frames: mpsc::UnboundedSender<Value>,
    first_turn: usize,
}

fn indicators(experience: SlackExperience) -> Value {
    match experience {
        SlackExperience::Agent => json!({"mode": "native"}),
        SlackExperience::Classic => {
            json!({"mode": "native", "progress": "message", "cancelButton": true})
        }
    }
}

impl SlackChat {
    async fn in_second_turn(
        experience: SlackExperience,
        starter: Starter,
        then: AssistantTurn,
    ) -> Self {
        let (socket, frames) = spawn_fed_socket_mock();
        let handler = slack_handler(vec![socket.url]);
        let posted = AtomicUsize::new(100);
        let http = spawn_http_mock(move |path, body| match path {
            "/api/chat.postMessage" => {
                let post: Value = serde_json::from_str(body).unwrap();
                let ts = posted.fetch_add(1, Ordering::SeqCst);
                json!({"ok": true, "channel": post["channel"], "ts": format!("1700000000.{ts:06}")})
            }
            "/api/chat.update" | "/api/chat.delete" | "/api/agents.sessions.setStatus" => {
                json!({"ok": true})
            }
            _ => handler(path, body),
        });
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default());
        transport.connect().await.unwrap();
        let config = json!({"name": "scientist-slack", "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT", "experience": match experience {
                SlackExperience::Agent => "agent",
                SlackExperience::Classic => "classic",
            },
            "indicators": indicators(experience)});
        let served = Served::new(config, starter, then, transport.driver()).await;
        let events = served.events.clone();
        tokio::spawn(async move {
            while let Ok(event) = transport.next().await {
                if events.try_send(event).is_err() {
                    return;
                }
            }
        });
        let mut chat = Self {
            served,
            http,
            frames,
            first_turn: 0,
        };
        chat.frames
            .send(events_envelope(
                "start",
                direct_message(ASKER, ROOT, "Count, then ask me."),
            ))
            .unwrap();
        until("the first turn ends", || {
            let calls = chat.http.calls();
            calls.iter().any(|(_, body)| body.contains("Counting."))
                && match experience {
                    SlackExperience::Agent => calls.iter().any(|(_, body)| body.contains("active")),
                    SlackExperience::Classic => true,
                }
        })
        .await;
        chat.first_turn = chat.http.calls().len();
        chat.served.start_second_turn(starter).await;
        chat
    }

    fn second_turn(&self) -> Vec<(String, Value)> {
        self.http.calls()[self.first_turn..]
            .iter()
            .map(|(path, body)| {
                let method = path.trim_start_matches("/api/").to_owned();
                (method, serde_json::from_str(body).unwrap_or_default())
            })
            .collect()
    }

    async fn call(&self, what: &str, wanted: impl Fn(&str, &Value) -> bool) -> (usize, Value) {
        let find = || {
            self.second_turn()
                .into_iter()
                .enumerate()
                .find(|(_, (method, body))| wanted(method, body))
        };
        until(what, || find().is_some()).await;
        let (index, (_, body)) = find().unwrap();
        (index, body)
    }

    async fn working(&self, experience: SlackExperience) -> (usize, Value) {
        self.call(
            "the turn shows it is working",
            |method, body| match experience {
                SlackExperience::Agent => {
                    method == "agents.sessions.setStatus" && body["status"] == "processing"
                }
                SlackExperience::Classic => {
                    method == "chat.postMessage"
                        && body["blocks"][1]["elements"][0]["value"].is_string()
                }
            },
        )
        .await
    }

    async fn cleared(&self, experience: SlackExperience) -> (usize, Value) {
        self.call("the sign is cleared", |method, body| match experience {
            SlackExperience::Agent => {
                method == "agents.sessions.setStatus" && body["status"] == "active"
            }
            SlackExperience::Classic => method == "chat.delete",
        })
        .await
    }

    fn posted_at(&self, post: &Value) -> String {
        let nth = self
            .http
            .calls()
            .iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .position(|(_, body)| serde_json::from_str::<Value>(body).unwrap() == *post)
            .unwrap();
        format!("1700000000.{:06}", 100 + nth)
    }

    fn press(&self, post: &Value, button: &Value) {
        self.frames
            .send(json!({
                "type": "interactive", "envelope_id": "press",
                "payload": {
                    "type": "block_actions", "team": {"id": TEAM}, "user": {"id": ASKER},
                    "channel": {"id": post["channel"]},
                    "message": {"ts": self.posted_at(post), "thread_ts": post["thread_ts"],
                        "user": BOT_USER},
                    "actions": [{"action_id": button["action_id"], "value": button["value"],
                        "action_ts": "1700000000.000900"}],
                }
            }))
            .unwrap();
    }

    fn press_stop(&self, experience: SlackExperience, sign: &Value) {
        match experience {
            SlackExperience::Agent => self
                .frames
                .send(events_envelope(
                    "stop",
                    json!({"type": "agent_session_stopped", "channel": "d0123abc",
                        "thread_ts": ROOT, "message_ts": ROOT, "user": ASKER}),
                ))
                .unwrap(),
            SlackExperience::Classic => self.press(sign, &sign["blocks"][1]["elements"][0]),
        }
    }
}

const EXPERIENCES: [SlackExperience; 2] = [SlackExperience::Agent, SlackExperience::Classic];

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_turn_shows_it_is_working_until_its_answer() {
    for (starter, experience) in STARTERS
        .into_iter()
        .flat_map(|starter| EXPERIENCES.map(|experience| (starter, experience)))
    {
        let case = format!("{starter:?} {experience:?}");
        let chat = SlackChat::in_second_turn(experience, starter, answer("Done counting.")).await;
        let (shown, sign) = chat.working(experience).await;
        assert_eq!(sign["thread_ts"], ROOT, "{case}");
        chat.served.models.release();
        let (answered, reply) = chat
            .call("the turn answers", |method, body| {
                method == "chat.postMessage" && body.to_string().contains("Done counting.")
            })
            .await;
        let (cleared, _) = chat.cleared(experience).await;
        match experience {
            SlackExperience::Agent => {
                assert!(shown < answered && answered < cleared, "{case}");
                assert_eq!(reply["thread_ts"], ROOT, "{case}");
            }
            SlackExperience::Classic => {
                assert!(shown < cleared, "{case}");
                assert!(reply["thread_ts"].is_null(), "{case}: {reply}");
            }
        }
        chat.served.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_ends_a_jobs_turn_once() {
    for (starter, experience) in STARTERS
        .into_iter()
        .flat_map(|starter| EXPERIENCES.map(|experience| (starter, experience)))
    {
        let case = format!("{starter:?} {experience:?}");
        let chat = SlackChat::in_second_turn(experience, starter, answer("Unsent.")).await;
        let (_, sign) = chat.working(experience).await;
        for _ in 0..2 {
            chat.press_stop(experience, &sign);
        }
        let stopped = |body: &Value| body.to_string().contains(crate::session::STOPPED_REPLY);
        chat.call("the turn says it stopped", |_, body| stopped(body))
            .await;
        let http = Arc::clone(&chat.http.calls);
        let (first_turn, models) = (chat.first_turn, Arc::clone(&chat.served.models));
        chat.served.finish().await;
        assert_eq!(models.interrupted.load(Ordering::SeqCst), 1, "{case}");
        assert_eq!(models.requests(), 4, "{case}");
        let lines = http.lock()[first_turn..]
            .iter()
            .filter(|(_, body)| body.contains(crate::session::STOPPED_REPLY))
            .count();
        assert_eq!(lines, 1, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_turn_asks_with_buttons_and_a_press_answers_it() {
    for (starter, experience) in STARTERS
        .into_iter()
        .flat_map(|starter| EXPERIENCES.map(|experience| (starter, experience)))
    {
        let case = format!("{starter:?} {experience:?}");
        let ask = script_call("ask 'Go on?' Yes No");
        let chat = SlackChat::in_second_turn(experience, starter, ask).await;
        chat.served.models.release();
        let (_, question) = chat
            .call("the turn asks with buttons", |_, body| {
                body.to_string().contains("dekopon-answer-1")
            })
            .await;
        // A press that beats Slack's reply to the question is ignored; the turn ends after that reply.
        chat.cleared(experience).await;
        let buttons = question["blocks"].as_array().unwrap().last().unwrap();
        chat.press(&question, &buttons["elements"][0]);
        chat.call("the press is answered", |_, body| {
            body.to_string().contains("Went on.")
        })
        .await;
        assert_eq!(chat.served.models.requests(), 5, "{case}");
        let (_, resumed) = chat.served.models.prompt(4).pop().unwrap();
        assert!(resumed.contains("Selected: Yes"), "{case}: {resumed}");
        chat.served.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_turn_shows_typing_in_discord() {
    let http = spawn_http_mock(discord_handler(String::new()));
    let driver = discord_with(
        &http.base,
        MessageContent::Withheld,
        liveness_settings(LivenessMode::Native),
    )
    .driver();
    let config = json!({"name": "dev", "kind": "discordGateway", "botTokenEnv": "BOT",
        "indicators": {"mode": "native"}});
    let mut served = Served::new(config, Starter::JobEnd, answer("Done counting."), driver).await;
    let mut started = message("Count.");
    started.transport_kind = dekopon_broker_protocol::ChatTransportKind::Discord;
    started.reply = ReplyTarget::Discord {
        channel_id: DISCORD_CHANNEL.into(),
        reply_to: Some(DISCORD_MESSAGE.into()),
    };
    started.liveness = Some(LivenessTarget::Discord {
        channel_id: DISCORD_CHANNEL.into(),
        message_id: DISCORD_MESSAGE.into(),
        conversation_id: DISCORD_CHANNEL.into(),
    });
    served
        .events
        .try_send(TransportEvent::Message(Box::new(started)))
        .unwrap();
    until("the first turn ends", || {
        let calls = http.calls();
        calls.iter().any(|(_, body)| body.contains("Counting."))
    })
    .await;
    let first_turn = http.calls().len();
    served.start_second_turn(Starter::JobEnd).await;
    until("the second turn shows typing", || {
        http.calls()[first_turn..]
            .iter()
            .any(|(path, _)| path.ends_with(&format!("/channels/{DISCORD_CHANNEL}/typing")))
    })
    .await;
    served.models.release();
    until("the second turn answers", || {
        let calls = http.calls();
        calls
            .iter()
            .any(|(_, body)| body.contains("Done counting."))
    })
    .await;
    served.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_and_a_watchs_check_draw_nothing_while_they_work() {
    use crate::wake::WakeOrigin;
    for (origin, experience) in [
        WakeOrigin::Digest(crate::store::CheckState::Ready),
        WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
    ]
    .into_iter()
    .flat_map(|origin| EXPERIENCES.map(|experience| (origin.clone(), experience)))
    {
        let case = format!("{origin:?} {experience:?}");
        let directory = temporary();
        let (broker, _) = scripted_broker(
            directory.path(),
            vec![(principal_listing("alice"), vec![])],
            &["gateway-actions.deliver-wake", "gateway-actions.progress"],
            None,
        )
        .await;
        let models =
            InterruptibleModel::at_request([script_call("true"), answer("Checked it.")], 2);
        let http = spawn_http_mock(slack_handler(Vec::new()));
        let transport = slack_with(&http.base, experience, LivenessConfig::default());
        let mut bound = route(model_config());
        bound.transport = "scientist-slack".into();
        bound.indicators.insert(
            ConversationKind::Thread,
            Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    mode: LivenessMode::Native,
                    progress: ProgressSurface::Message,
                    ..LivenessSettings::default()
                },
                ..ResolvedLiveness::default()
            }),
        );
        let mut person = owned_slack_message("Watch this.", false);
        person.liveness = Some(LivenessTarget::Slack {
            channel_id: "c0123abc".into(),
            thread_ts: ROOT.into(),
            message_ts: ROOT.into(),
            initiator_user_id: ASKER.into(),
            initiator_team_id: "T0123ABC".to_owned(),
            conversation_id: "c0123abc".into(),
        });
        let wake = Anchor::from_inbound(&person, &bound).unwrap().inbound(
            (dekopon_agent::wake::WakeId(1), std::time::SystemTime::now()),
            "check".into(),
            ("check".into(), crate::wake::Owed::Turn),
            origin,
            crate::wake::WakeTurn::default(),
        );
        let running = runner_with(broker, Arc::new(Arc::clone(&models)), 4);
        let turn = tokio::spawn(run_session(running, bound, wake, transport.driver()));
        models.wait_until_entered().await;
        assert!(http.calls().is_empty(), "{case}: {:?}", http.calls());
        models.release();
        turn.await.unwrap();
        let calls = http.calls();
        assert!(
            calls
                .iter()
                .all(|(path, _)| path == "/api/chat.postMessage"),
            "{case}: {calls:?}"
        );
        assert_eq!(calls.len(), 1, "{case}: {calls:?}");
    }
}

#[test]
fn only_a_persons_turn_lends_its_jobs_a_sign() {
    let route = journal_route();
    let mut person = owned_slack_message("start", false);
    person.liveness = Some(LivenessTarget::Local { connection: 1 });
    let wakes = Anchor::from_inbound(&person, &route);
    let reminder = Anchor::for_job(&person, &route).map(|anchor| {
        anchor.inbound(
            (dekopon_agent::wake::WakeId(1), std::time::SystemTime::now()),
            "check".into(),
            ("check".into(), crate::wake::Owed::Turn),
            crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
            crate::wake::WakeTurn::default(),
        )
    });
    for (anchor, sign) in [
        (Anchor::for_job(&person, &route), person.liveness.clone()),
        (wakes, None),
        (Anchor::for_job(&reminder.unwrap(), &route), None),
    ] {
        let anchor = anchor.unwrap();
        let job = dekopon_process::JobId::new(1);
        let ended = anchor.job_inbound(job, "finished".into(), None);
        let asker = dekopon_process::SubagentId::new(job, 1);
        let asked =
            anchor.question_inbound(asker, "which?".into(), None, None, CancelSignal::never());
        assert_eq!([&ended.liveness, &asked.liveness], [&sign; 2]);
        let next = Anchor::for_job(&ended, &route).unwrap();
        assert_eq!(next.job_inbound(job, "again".into(), None).liveness, sign);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_ending_to_a_questions_turn_clears_the_sign_and_posts_nothing() {
    for experience in EXPERIENCES {
        let quiet = decline_reply();
        let chat = SlackChat::in_second_turn(experience, Starter::SubagentQuestion, quiet).await;
        chat.working(experience).await;
        chat.served.models.release();
        chat.cleared(experience).await;
        let posts = chat
            .second_turn()
            .iter()
            .filter(|(method, _)| method == "chat.postMessage")
            .count();
        let signs = match experience {
            SlackExperience::Agent => 0,
            SlackExperience::Classic => 1,
        };
        assert_eq!(posts, signs, "{experience:?}: {:?}", chat.second_turn());
        chat.served.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn text_written_before_a_questions_turn_ends_quietly_never_reaches_the_chat() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let mut quiet = decline_reply();
    quiet.content = Some("Leaving it.".to_owned());
    let first_delta = dekopon_model::events_from_transcript(
        dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
        dekopon_model::TranscriptDialect::ChatCompletions,
    )
    .unwrap()
    .into_iter()
    .find(|event| matches!(event, TurnEvent::TextDelta(_)))
    .unwrap();
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
        vec![first_delta],
        quiet,
    ));
    let mut bound = route(model_config());
    let mut person = message("Count.");
    person.liveness = Some(LivenessTarget::Discord {
        channel_id: DISCORD_CHANNEL.into(),
        message_id: DISCORD_MESSAGE.into(),
        conversation_id: DISCORD_CHANNEL.into(),
    });
    bound.indicators.insert(
        person.conversation.kind,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                stream: true,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    let asker = dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1);
    let question = Anchor::for_job(&person, &bound).unwrap().question_inbound(
        asker,
        "which?".into(),
        None,
        None,
        CancelSignal::never(),
    );
    let driver = Arc::new(RecordingDriver::default().with_stream(2_000, Duration::from_millis(10)));
    let turn = tokio::spawn(run_session(
        runner_with(broker, Arc::new(Arc::clone(&model)), 4),
        bound,
        question,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.release_next();
    tokio::time::timeout(Duration::from_secs(5), model.wait_for_event())
        .await
        .expect("the text is written");
    let surface = driver.stream_object().unwrap();
    let shown = tokio::time::timeout(Duration::from_millis(200), surface.wait_for_calls(1)).await;
    model.release_next();
    turn.await.unwrap();
    assert!(shown.is_err(), "{:?}", driver.calls());
    assert!(driver.replies().is_empty(), "{:?}", driver.replies());
}
