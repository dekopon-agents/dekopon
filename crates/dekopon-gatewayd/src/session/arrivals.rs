use super::*;
use crate::wake::Owed;
use dekopon_agent::arrival::{AnswerBy, Fact, Speaker, Words};

#[derive(Clone, Copy, Default, serde::Deserialize, schemars::JsonSchema)]
#[serde(from = "bool")]
pub(crate) enum When {
    #[default]
    NextStep,
    Interrupt,
}

impl From<bool> for When {
    fn from(steer: bool) -> Self {
        if steer {
            Self::Interrupt
        } else {
            Self::NextStep
        }
    }
}

pub(crate) struct FromParent {
    pub(crate) owner: crate::conversation::StateOwner,
    pub(crate) selection: crate::asset::Selection,
    pub(crate) who: RunsAs,
    pub(crate) text: String,
    pub(crate) when: When,
    pub(crate) answers: AnswerBy,
}

impl Arrival for FromParent {
    fn lands(&self) -> Lands {
        match self.when {
            When::NextStep => Lands::NextStep(self.who.clone()),
            When::Interrupt => Lands::Interrupt(self.who.clone()),
        }
    }

    fn words(self) -> Words {
        Words::Said {
            by: Speaker::ParentAgent(self.answers),
            text: self.text,
        }
    }
}

pub(crate) struct Unanswered {
    pub(crate) who: RunsAs,
}

impl Arrival for Unanswered {
    fn lands(&self) -> Lands {
        Lands::NextStep(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Fact(Fact::Unanswered)
    }
}

struct FromSubagent {
    who: RunsAs,
    asker: dekopon_process::SubagentId,
    text: String,
}

impl Arrival for FromSubagent {
    fn lands(&self) -> Lands {
        Lands::NextStep(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Said {
            by: Speaker::Subagent(self.asker),
            text: self.text,
        }
    }
}

struct Post {
    who: RunsAs,
    text: String,
    steering: Steering,
}

impl Arrival for Post {
    fn lands(&self) -> Lands {
        match self.steering {
            Steering::Abort => Lands::Interrupt(self.who.clone()),
            Steering::Boundary => Lands::NextStep(self.who.clone()),
            Steering::Queue => Lands::OwnTurn(self.who.clone()),
        }
    }

    fn words(self) -> Words {
        Words::Said {
            by: Speaker::Person(self.who.person),
            text: self.text,
        }
    }
}

struct Preview {
    who: RunsAs,
    text: String,
}

impl Arrival for Preview {
    fn lands(&self) -> Lands {
        Lands::RidesWith(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Said {
            by: Speaker::PreviewOf(self.who.person),
            text: self.text,
        }
    }
}

pub(super) fn stage_preview(steers: &SessionSteers, late: InboundMessage, by: Subject) -> Shown {
    let target = if steers.opening.as_deref() == late.message_id.native_id() {
        format!("the opening post ({})", late.message_id)
    } else {
        format!("Slack post {}", late.message_id)
    };
    let seconds = late
        .received_at
        .saturating_duration_since(steers.received_at)
        .as_secs();
    let text = bound_inbound(&format!(
        "[gateway: Slack added a link preview to {target}, +{seconds}s]\n{}",
        Speaker::PreviewOf(by.clone()).render(&late.text)
    ));
    let registered =
        steers
            .store
            .register_assets(&steers.access, late.assets, Instant::now(), steers.listing);
    {
        let mut previews = steers.previews.lock();
        if let Some(id) = late.message_id.native_id() {
            previews.stage(id);
        }
        previews.files.extend(&registered.arrived);
    }
    let prompt = PromptFrame {
        inventory: Some(&steers.inventory),
        participant: None,
        delivery: None,
        stop: None,
    }
    .inventory_prompt(
        &text,
        &registered,
        steers.native_inputs,
        steers.text_reader,
        0,
    );
    steers.raw_texts.lock().push(TakenSteer::Person {
        by,
        room_text: None,
        text: late.text,
        arrived: registered.arrived,
    });
    Shown::new(prompt)
}

struct JobFinished {
    who: RunsAs,
    text: String,
}

impl Arrival for JobFinished {
    fn lands(&self) -> Lands {
        Lands::NextStep(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Returned(self.text)
    }
}

struct Separate {
    who: RunsAs,
    text: String,
}

impl Arrival for Separate {
    fn lands(&self) -> Lands {
        Lands::OwnTurn(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Returned(self.text)
    }
}

struct Delivery {
    who: RunsAs,
}

impl Arrival for Delivery {
    fn lands(&self) -> Lands {
        Lands::NextTurn(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Fact(Fact::GithubBatch)
    }
}

pub(super) struct Joined<'a>(pub &'a BrokerLeg);

impl Arrival for Joined<'_> {
    fn lands(&self) -> Lands {
        Lands::Rides
    }

    fn words(self) -> Words {
        Words::Fact(Fact::Joined(self.0.effective_capabilities()))
    }
}

#[derive(Eq, PartialEq)]
pub(super) enum Voice {
    Said(Speaker),
    Result,
    Fact,
    Mail,
}

pub(super) struct Plan {
    pub lands: Lands,
    pub voice: Voice,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum JobOrigin {
    Live {
        asked_at: tokio::time::Instant,
        cause: Cause,
        participation: TurnParticipation,
    },
    Restored,
}

impl JobOrigin {
    pub(crate) fn live(route: &BoundRoute, message: &InboundMessage) -> Self {
        Self::Live {
            asked_at: message.asked_at(),
            cause: cause(route, message),
            participation: TurnParticipation::of(message),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TurnParticipation {
    Ordinary,
    PosterOnly,
    SlackRoom,
}

impl TurnParticipation {
    pub(crate) fn of(message: &InboundMessage) -> Self {
        if let MessageId::Job {
            origin: JobOrigin::Live { participation, .. },
            ..
        }
        | MessageId::Subagent {
            origin: JobOrigin::Live { participation, .. },
            ..
        } = &message.message_id
        {
            *participation
        } else if message.trigger_instructions.is_some() {
            Self::PosterOnly
        } else if message.is_slack_room() {
            Self::SlackRoom
        } else {
            Self::Ordinary
        }
    }
}

fn cause(route: &BoundRoute, message: &InboundMessage) -> Cause {
    match &message.message_id {
        MessageId::Github(batch) => Cause::Webhook(batch.lead().actor.id),
        MessageId::Follow(_, invitation) => Cause::Following {
            key: route.follow_key(&message.conversation),
            invitation: *invitation,
        },
        MessageId::Resumed(resumed) => {
            match (resumed.origin.batch(), resumed.origin.invitation()) {
                (Some(batch), _) => Cause::Webhook(batch.lead().actor.id),
                (None, Some((key, invitation))) => Cause::Following {
                    key: key.to_owned(),
                    invitation,
                },
                (None, None) => Cause::Asked,
            }
        }
        MessageId::Job {
            origin: JobOrigin::Live { cause, .. },
            ..
        }
        | MessageId::Subagent {
            origin: JobOrigin::Live { cause, .. },
            ..
        } => cause.clone(),
        MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Untagged(_)
        | MessageId::Wake { .. }
        | MessageId::Job {
            origin: JobOrigin::Restored,
            ..
        }
        | MessageId::Subagent {
            origin: JobOrigin::Restored,
            ..
        } => Cause::Asked,
    }
}

pub(super) fn runs_as(route: &BoundRoute, message: &InboundMessage) -> RunsAs {
    RunsAs {
        person: message.state_subject().clone(),
        agent: route.agent.clone(),
        cause: cause(route, message),
    }
}

impl Plan {
    pub(super) fn of(input: impl Arrival, body: &mut String) -> Self {
        let lands = input.lands();
        let (voice, text) = match input.words() {
            Words::Said { by, text } => (Voice::Said(by), Some(text)),
            Words::Returned(text) => (Voice::Result, Some(text)),
            Words::Fact(Fact::MailLanded) => (Voice::Mail, None),
            words @ Words::Fact(_) => (Voice::Fact, words.at_arrival()),
        };
        if let Some(text) = text {
            *body = text;
        }
        Self { lands, voice }
    }

    pub(super) fn request(route: &BoundRoute, message: &mut InboundMessage) -> Self {
        let mut who = runs_as(route, message);
        let text = std::mem::take(&mut message.text);
        match &message.message_id {
            MessageId::Github(_) => Self::of(Delivery { who }, &mut message.text),
            MessageId::Job {
                agent,
                origin,
                owed,
                ..
            } => {
                who.agent = agent.clone();
                if message.comment.is_some() {
                    return Self::of(Separate { who, text }, &mut message.text);
                }
                match (origin, owed) {
                    (JobOrigin::Live { .. }, Owed::Turn) => {
                        Self::of(JobFinished { who, text }, &mut message.text)
                    }
                    (JobOrigin::Live { .. }, Owed::Post(_) | Owed::Finding(_))
                    | (JobOrigin::Restored, _) => {
                        Self::of(Separate { who, text }, &mut message.text)
                    }
                }
            }
            MessageId::Resumed(resumed) => {
                who.agent = resumed.agent.clone();
                message.text = text;
                Self {
                    lands: Lands::NextTurn(who),
                    voice: Voice::Fact,
                }
            }
            MessageId::Subagent { agent, asker, .. } => {
                who.agent = agent.clone();
                let asker = *asker;
                Self::of(FromSubagent { who, asker, text }, &mut message.text)
            }
            MessageId::Wake { .. } | MessageId::QuestionAnswer(_) => {
                Self::of(Separate { who, text }, &mut message.text)
            }
            MessageId::Native(_) if message.reaction_agent().is_some() => {
                Self::of(Separate { who, text }, &mut message.text)
            }
            MessageId::Native(_) | MessageId::Follow(..) | MessageId::Untagged(_) => {
                let mut steering = route.steering;
                if who.cause.invitation().is_some() && steering == Steering::Abort {
                    steering = Steering::Boundary;
                }
                if !participants::chat_transport(message) {
                    steering = Steering::Queue;
                }
                Self::of(
                    Post {
                        who,
                        text,
                        steering,
                    },
                    &mut message.text,
                )
            }
        }
    }

    pub(super) fn following(&self) -> bool {
        match &self.lands {
            Lands::Interrupt(who)
            | Lands::NextStep(who)
            | Lands::NextTurn(who)
            | Lands::OwnTurn(who)
            | Lands::RidesWith(who) => who.cause.invitation().is_some(),
            Lands::Rides => false,
        }
    }

    pub(super) fn starts(&self) -> Option<&RunsAs> {
        match &self.lands {
            Lands::Interrupt(who)
            | Lands::NextStep(who)
            | Lands::NextTurn(who)
            | Lands::OwnTurn(who) => Some(who),
            Lands::RidesWith(_) | Lands::Rides => None,
        }
    }

    pub(super) fn post(&self) -> bool {
        self.speaker().is_some() && self.starts().is_some()
    }

    pub(super) fn speaker(&self) -> Option<&Subject> {
        match &self.voice {
            Voice::Said(Speaker::Person(by) | Speaker::PreviewOf(by)) => Some(by),
            Voice::Said(Speaker::ParentAgent(_) | Speaker::Subagent(_))
            | Voice::Result
            | Voice::Fact
            | Voice::Mail => None,
        }
    }

    pub(super) fn needs_its_lead(&self) -> bool {
        match &self.voice {
            Voice::Said(Speaker::Subagent(_)) => true,
            Voice::Said(Speaker::Person(_) | Speaker::PreviewOf(_) | Speaker::ParentAgent(_))
            | Voice::Result
            | Voice::Fact
            | Voice::Mail => false,
        }
    }

    pub(super) fn asks_for(&self) -> Option<&Subject> {
        match &self.voice {
            Voice::Said(Speaker::Person(by) | Speaker::PreviewOf(by)) => Some(by),
            Voice::Said(Speaker::Subagent(_)) => self.starts().map(|who| &who.person),
            Voice::Said(Speaker::ParentAgent(_)) | Voice::Result | Voice::Fact | Voice::Mail => {
                None
            }
        }
    }

    pub(super) fn open(&self, message: &mut InboundMessage) {
        match &self.voice {
            Voice::Said(by @ (Speaker::ParentAgent(_) | Speaker::Subagent(_))) => {
                message.text = by.render(&message.text);
            }
            Voice::Said(Speaker::Person(_) | Speaker::PreviewOf(_))
            | Voice::Result
            | Voice::Fact
            | Voice::Mail => {}
        }
    }

    pub(super) fn take(
        self,
        mut message: InboundMessage,
        deliveries: Vec<crate::wake::DeliveryTicket>,
    ) -> Queued {
        match self.voice {
            Voice::Said(Speaker::Person(ref by)) if self.post() && by == message.subject.name() => {
                Queued::Request(message)
            }
            Voice::Said(Speaker::PreviewOf(by)) => Queued::Enrichment(message, by),
            Voice::Said(by) => {
                message.text = by.render(&message.text);
                Queued::Speech(message)
            }
            Voice::Result | Voice::Fact => Queued::Notice(message, deliveries),
            Voice::Mail => Queued::Mail,
        }
    }
}

pub(super) fn merge(tail: &mut FollowUp, message: &InboundMessage) -> bool {
    match &mut tail.message.message_id {
        MessageId::Github(batch) => match &message.message_id {
            MessageId::Github(incoming) => batch.append(incoming),
            MessageId::Native(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Wake { .. }
            | MessageId::Subagent { .. }
            | MessageId::Job { .. }
            | MessageId::Resumed(_) => false,
        },
        MessageId::Native(_)
        | MessageId::Follow(..)
        | MessageId::Untagged(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Wake { .. }
        | MessageId::Subagent { .. }
        | MessageId::Job { .. }
        | MessageId::Resumed(_) => false,
    }
}

pub(super) fn resolves(queued: &FollowUp, route: &BoundRoute) -> bool {
    match &queued.message.message_id {
        MessageId::QuestionAnswer(_) | MessageId::Wake { .. } => route.agent == queued.route.agent,
        MessageId::Job { agent, .. } | MessageId::Subagent { agent, .. } => route.agent == *agent,
        MessageId::Resumed(resumed) => route.agent == resumed.agent,
        MessageId::Native(_)
        | MessageId::Github(_)
        | MessageId::Follow(..)
        | MessageId::Untagged(_) => true,
    }
}

impl SessionGate {
    pub(crate) fn enrich(&self, mut late: Box<InboundMessage>) -> Result<(), Box<InboundMessage>> {
        let MessageId::Native(id) = &late.message_id else {
            return Err(late);
        };
        let mut entries = self.in_flight.lock();
        let Some(Holder::Session(mailbox)) = entries.holders.get_mut(&admission_key(&late)) else {
            return Err(late);
        };
        let waiting = mailbox.line.iter().enumerate().find(|(_, entry)| {
            entry.plan.post()
                && entry.message.message_id.native_id() == Some(id)
                && entry.message.subject == late.subject
                && same_conversation(&entry.message.conversation, &late.conversation)
        });
        let (after, route, who) = if let Some((index, post)) = waiting
            && let Some(who) = post.plan.starts()
        {
            (Some(index), post.route.clone(), who.clone())
        } else {
            let Some(running) = mailbox.active.iter().find(|turn| turn.matches(&late)) else {
                return Err(late);
            };
            if !running
                .turn
                .iter()
                .any(|turn| &turn.id == id && &turn.subject == late.subject.name())
            {
                return Err(late);
            }
            let mut who = running.lead.clone();
            who.person = late.subject.name().clone();
            (None, (*running.route).clone(), who)
        };
        let preview = Preview {
            who,
            text: std::mem::take(&mut late.text),
        };
        mailbox.ride(late, preview, route, after)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{message, model_config, route};

    struct Notice(Option<RunsAs>);

    impl Arrival for Notice {
        fn lands(&self) -> Lands {
            self.0.clone().map_or(Lands::Rides, Lands::RidesWith)
        }

        fn words(self) -> Words {
            Words::Fact(Fact::Joined(Vec::new()))
        }
    }

    #[test]
    fn an_overheard_rider_keeps_its_speaker_without_becoming_a_preview() {
        let gate = SessionGate::new(1);
        let route = route(model_config());
        let opening = message("go");
        let key = admission_key(&opening);
        let Admit::Admitted(active, ..) =
            gate.admit(&route, opening, Dispositions::new(Vec::new()))
        else {
            panic!("opening")
        };
        let other = crate::tests::owned_slack_message("overheard", false);
        {
            let mut entries = gate.in_flight.lock();
            let Some(Holder::Session(mailbox)) = entries.holders.get_mut(&key) else {
                panic!("active")
            };
            mailbox
                .ride(
                    Box::new(message("envelope")),
                    crate::follow::Overheard(&other),
                    route,
                    None,
                )
                .unwrap();
        }
        let shown = gate.take_steers(&key);
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].message().text, "[message from u9xyz]\noverheard");
        assert!(active.next_or_release().is_none());
    }

    #[test]
    fn a_personal_fact_needs_its_owner_and_only_a_result_or_message_costs_a_step() {
        let gate = SessionGate::new(1);
        let route = route(model_config());
        let opening = message("go");
        let key = admission_key(&opening);
        let admit = |msg| gate.admit(&route, msg, Dispositions::new(Vec::new()));
        let Admit::Admitted(active, ..) = admit(opening) else {
            panic!("opening")
        };
        let who = RunsAs {
            person: message("").subject.name().clone(),
            agent: route.agent.clone(),
            cause: Cause::Asked,
        };
        let ride = |target| {
            let mut entries = gate.in_flight.lock();
            let Some(Holder::Session(mailbox)) = entries.holders.get_mut(&key) else {
                panic!("active")
            };
            mailbox.ride(
                Box::new(message("never shown")),
                Notice(target),
                route.clone(),
                None,
            )
        };
        let other = RunsAs {
            person: Subject::discord_user("123456789012345678").unwrap(),
            ..who.clone()
        };
        assert!(ride(Some(other)).is_err());
        for id in [1, 2] {
            let mut receipt = message(&format!("output {id}"));
            receipt.message_id = MessageId::Job {
                withdrawn: dekopon_process::CancelSignal::never(),
                origin: crate::session::JobOrigin::live(&route, &receipt),
                receipt: None,
                id: dekopon_process::JobId::new(id),
                agent: route.agent.clone(),
                ended: SystemTime::now(),
                owed: crate::wake::Owed::Turn,
            };
            assert!(matches!(admit(receipt), Admit::Steered));
        }
        ride(Some(who.clone())).unwrap();
        assert!(!*active.cancellation().model_watch().borrow());
        let Taken::Steers(parts) = gate.seal_or_take(&key, &active.cancellation()) else {
            panic!("results require a step")
        };
        let texts: Vec<_> = parts
            .iter()
            .map(|part| part.message().text.as_str())
            .collect();
        assert_eq!(
            texts,
            [
                "output 1",
                "output 2",
                &Notice(None).words().at_arrival().unwrap()
            ]
        );
        assert!(gate.take_steers(&key).is_empty());
        ride(None).unwrap();
        ride(Some(who)).unwrap();
        assert!(matches!(
            gate.seal_or_take(&key, &active.cancellation()),
            Taken::Sealed(Seal::Sealed { leftover: 0 })
        ));
        assert!(active.next_or_release().is_none());
    }
}
