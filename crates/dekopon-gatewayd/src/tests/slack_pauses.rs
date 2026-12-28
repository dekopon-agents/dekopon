use super::{
    slack_removals::{PAUSE, Reply, ScriptedSlack, pass, settle, target},
    *,
};
use crate::{
    progress::ProgressText,
    session::SessionCancellation,
    transport::{TransportError, slack::question::Pending},
};
use dekopon_agent::CancelSource;

const POST: &str = "chat.postMessage";
const ROOT: &str = "1700000000.000001";
const HEAD_START: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug)]
enum Message {
    Answer,
    Question,
}

impl Message {
    async fn post(
        self,
        driver: Arc<dyn ChatDriver>,
        channel: &'static str,
    ) -> Result<(), TransportError> {
        match self {
            Self::Answer => {
                driver
                    .reply(&thread(channel), OutboundReply::text(channel))
                    .await
            }
            Self::Question => {
                let slack = driver.slack().expect("a Slack driver");
                slack.ask(&target(channel), pending(channel)).await
            }
        }
    }
}

fn thread(channel: &str) -> ReplyTarget {
    ReplyTarget::Slack {
        channel: channel.to_owned(),
        thread_ts: Some(ROOT.to_owned()),
    }
}

fn pending(channel: &str) -> Box<Pending> {
    let mut asked = message("Format the result");
    asked.conversation.id = channel.to_owned();
    Box::new(Pending {
        question: dekopon_agent::prompt::Question {
            kind: dekopon_shell::QuestionKind::Ask,
            question: channel.to_owned(),
            choices: vec!["Text".to_owned(), "JSON".to_owned()],
            snippet: None,
            diff_url: None,
        },
        request_name: None,
        request: "Format the result".to_owned(),
        agent: "reviewer".parse().unwrap(),
        received: std::time::Instant::now(),
        conversation: asked.conversation,
        subject: asked.subject.name().clone(),
        user_id: None,
        room: false,
        private_follow: false,
    })
}

fn line() -> ProgressText {
    fixture_liveness()[&ConversationKind::DirectMessage]
        .templates
        .working(ProgressDetail::Plain, &Default::default())
}

async fn post_card(driver: &Arc<dyn ChatDriver>, channel: &str) -> Result<(), TransportError> {
    let slack = driver.slack().expect("a Slack driver");
    slack
        .post_card(&target(channel), &thread(channel), &line(), false)
        .await
        .map(|_| ())
}

fn channels(slack: &ScriptedSlack) -> Vec<Value> {
    slack
        .of(POST)
        .iter()
        .map(|post| post["channel"].clone())
        .collect()
}

#[tokio::test]
async fn one_chats_refused_answer_holds_back_new_messages_everywhere_and_edits_nowhere() {
    for second in [Message::Answer, Message::Question] {
        let slack_api = ScriptedSlack::start(|method, nth| match (method, nth) {
            (POST, 1) => Reply::Throttled,
            _ => Reply::Taken,
        });
        let driver = slack(&slack_api.base).driver();
        let first = tokio::spawn(Message::Answer.post(Arc::clone(&driver), "d0123abc"));
        slack_api.reached(POST, 1).await;
        settle().await;
        pass(HEAD_START).await;
        let waiting = tokio::spawn(second.post(Arc::clone(&driver), "d0456def"));
        settle().await;

        let card = post_card(&driver, "d0789abc").await;
        assert!(
            matches!(card, Err(TransportError::ProgressCooldown)),
            "{second:?}: {card:?}"
        );
        let shown = crate::transport::MessageRef {
            target: target("d0789abc"),
            id: "1700000000.000100".to_owned(),
        };
        driver
            .progress()
            .expect("Slack edits its progress")
            .edit(&shown, &line(), false)
            .await
            .expect("an edit is another method");
        assert_eq!(channels(&slack_api), ["d0123abc"], "{second:?}: all wait");

        pass(PAUSE - HEAD_START).await;
        first.await.unwrap().expect("the first answer arrives");
        waiting.await.unwrap().expect("the second message arrives");
        let mut sent = channels(&slack_api);
        sent.sort_by_key(Value::to_string);
        assert_eq!(sent, ["d0123abc", "d0123abc", "d0456def"], "{second:?}");
        assert_eq!(slack_api.thread().len(), 2, "{second:?}");
    }
}

pub(super) async fn delayed_posts(
    driver: &Arc<dyn ChatDriver>,
    prompt: &str,
    calls: &[(&str, Value)],
) -> String {
    let slack = driver.slack().expect("a Slack driver");
    // A native thread runs the post, so hold the clock through setup and I/O until it starts waiting.
    native_join(async {
        let session = reply_attachments::act(
            driver,
            owned_slack_message(prompt, false),
            calls,
            InvocationOutcome::Succeeded,
        );
        tokio::pin!(session);
        loop {
            tokio::select! {
                tool = &mut session => return tool,
                () = slack.waiting_on_pause() => {
                    let until = slack.paused_until(POST).expect("post is paused");
                    tokio::time::advance(until - tokio::time::Instant::now()).await;
                }
            }
        }
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_refused_agent_post_reports_only_its_share_of_another_calls_pause() {
    let api = ScriptedSlack::start(|method, nth| match (method, nth) {
        (POST, 1) => Reply::Throttled,
        (POST, 2) => Reply::Refused("not_in_channel"),
        _ => Reply::Taken,
    });
    let driver = slack(&api.base).driver();
    native_join(post_card(&driver, "d0123abc"))
        .await
        .expect_err("throttled");
    tokio::time::advance(PAUSE - Duration::from_secs(2)).await;
    let tool = delayed_posts(&driver, "post", &[("post", json!({"text": "update"}))]).await;
    assert_eq!(
        tool.lines().collect::<Vec<_>>(),
        [
            "Slack refused the post (not_in_channel)",
            "Slack delayed this post by 2 seconds. One longer message gets there sooner than several.",
            "[exit code: 1]",
        ]
    );
}

#[tokio::test]
async fn waiting_out_anothers_pause_leaves_a_message_the_try_after_its_own_refusal() {
    for waiting in [Message::Answer, Message::Question] {
        let slack_api = ScriptedSlack::start(|method, nth| match (method, nth) {
            (POST, 1 | 2) => Reply::Throttled,
            _ => Reply::Taken,
        });
        let driver = slack(&slack_api.base).driver();
        post_card(&driver, "d0123abc")
            .await
            .expect_err("Slack asks for a pause");
        let waiting = tokio::spawn(waiting.post(Arc::clone(&driver), "d0456def"));
        for sent in [1, 2] {
            slack_api.reached(POST, sent).await;
            settle().await;
            assert_eq!(slack_api.of(POST).len(), sent, "the pause holds");
            pass(PAUSE).await;
        }
        waiting.await.unwrap().expect("the third try is taken");
        assert_eq!(channels(&slack_api), ["d0123abc", "d0456def", "d0456def"]);
    }
}

#[tokio::test]
async fn an_answer_stopped_while_it_waits_out_anothers_pause_is_never_sent() {
    let slack_api = ScriptedSlack::start(|method, nth| match (method, nth) {
        (POST, 1) => Reply::Throttled,
        _ => Reply::Taken,
    });
    let driver = slack(&slack_api.base).driver();
    post_card(&driver, "d0123abc")
        .await
        .expect_err("Slack asks for a pause");
    let cancellation = SessionCancellation::new();
    let stopping = async {
        settle().await;
        assert!(cancellation.cancel(CancelSource::Operator));
    };
    let slack = driver.slack().expect("a Slack driver");
    let (thread, reply) = (thread("d0456def"), OutboundReply::text("never sent"));
    let mut receipt = crate::transport::receipt::Receipt::of(&reply);
    let mut sent = crate::transport::slack::Sent::new(&mut receipt);
    let (answered, ()) = tokio::join!(
        slack.answer(&thread, reply, &cancellation, &mut sent),
        stopping
    );
    assert_eq!(receipt.confirmed(), 0);
    assert!(
        matches!(answered, Err(TransportError::AnswerStopped)),
        "{answered:?}"
    );
    pass(PAUSE).await;
    settle().await;
    assert_eq!(channels(&slack_api), ["d0123abc"]);
}

#[tokio::test]
async fn a_removal_whose_reply_was_unclear_is_repeated_once_and_a_missing_message_is_gone() {
    for (second, removed) in [
        (Reply::Taken, true),
        (Reply::Refused("message_not_found"), true),
        (Reply::Refused("internal_error"), false),
    ] {
        let slack_api = ScriptedSlack::start(move |method, nth| match (method, nth) {
            ("chat.delete", 1) => Reply::Refused("internal_error"),
            ("chat.delete", _) => second.clone(),
            _ => Reply::Taken,
        });
        let driver = slack(&slack_api.base).driver();
        let streamed = crate::transport::MessageRef {
            target: target("d0123abc"),
            id: "1700000000.000100".to_owned(),
        };
        let gone = driver
            .slack()
            .expect("a Slack driver")
            .withdraw_stream(&streamed)
            .expect("the removal starts")
            .await
            .expect("the removal says how it ended");
        assert_eq!(gone.is_ok(), removed, "{gone:?}");
        assert_eq!(slack_api.of("chat.delete").len(), 2);
    }
}

#[tokio::test]
async fn a_reconnect_inside_slacks_pause_is_held_back_and_worth_trying_again() {
    let slack_api = ScriptedSlack::start(|_, _| Reply::Throttled);
    let mut transport = slack(&slack_api.base);
    transport
        .connect()
        .await
        .expect_err("Slack asks for a pause");
    let held = transport.connect().await.expect_err("the pause holds");
    assert!(matches!(held, TransportError::ProgressCooldown), "{held:?}");
    assert!(transport.retryable(&held));
    assert_eq!(slack_api.of("auth.test").len(), 1);
    pass(PAUSE).await;
    transport.connect().await.expect_err("Slack is asked again");
    assert_eq!(slack_api.of("auth.test").len(), 2);
}
