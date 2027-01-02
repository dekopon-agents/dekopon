use super::*;
use dekopon_agent::memory::{CapturedTurn, Item, Kept};

pub(super) struct Chat<'a> {
    pub(super) runner: &'a SessionRunner,
    pub(super) route: &'a BoundRoute,
    pub(super) message: &'a InboundMessage,
    pub(super) key: &'a ConversationKey,
    pub(super) granted: Vec<String>,
    pub(super) leg: &'a BrokerLeg,
}

impl Chat<'_> {
    pub(super) async fn post(self, driver: &Arc<dyn ChatDriver>, text: &str) -> Ended {
        let text = self.message.reply.bound_to_one_message(text);
        let posted = post(driver, &self.message.reply, &text).await;
        let delivery = settled_post(&posted);
        if !posted.accepted() {
            return Ended {
                span_failure: posted.failure(),
                delivery,
                ..MessageOutcome::ReplyFailed.into()
            };
        }
        reply_delivered(MessageOutcome::Answered);
        self.keep(&text).await;
        Ended {
            delivery,
            ..MessageOutcome::Answered.into()
        }
    }

    async fn keep(self, text: &str) {
        let Self {
            runner,
            route,
            message,
            key,
            granted,
            leg,
        } = self;
        let stem = key.journal_stem();
        tracing::Span::current().record("gen_ai.conversation.id", stem.as_str());
        let participant = leg.participant();
        if slack_history::enabled(route, message) {
            let room = slack_history::Room {
                key,
                message,
                participant,
                posts: &slack_history::Posts::default(),
            };
            let previews = slack_history::Previews::default();
            let mut deferred = Deferred::default();
            slack_history::keep_reply(runner, route, room, &mut deferred, &previews, Some(text))
                .await;
            return;
        }
        let Some(window) = route.memory.window() else {
            return;
        };
        let request = attributed_prompt(participant, &message.text);
        if runner.journal.is_none() {
            let ConversationSeed {
                lease, cache_key, ..
            } = runner.conversations.begin_in(
                key,
                None,
                &granted,
                leg.continuity_policy(),
                window,
                Seed::Owned,
                Instant::now(),
            );
            let turn = ConversationTurn::completed(request, text);
            lease.commit(window, Commit::Owned(turn), &cache_key, Instant::now());
            return;
        }
        let cap = slack_history::capture_cap(route);
        let grant = GrantDigest::of(&granted);
        slack_history::append(
            runner,
            window,
            slack_history::Record {
                stem,
                audience: match leg.continuity_policy() {
                    ContinuityPolicy::Relaxed => Audience::Relaxed,
                    ContinuityPolicy::Paranoid => Audience::Grant(grant.clone()),
                },
                grant,
                captured: CapturedTurn {
                    model: route_model_key(&route.model),
                    original: vec![
                        Item::User(Kept::new(&request, cap)),
                        Item::Assistant(Kept::new(text, cap)),
                    ],
                },
                job_receipts: Vec::new(),
                room_message: None,
            },
        )
        .await;
    }
}
