use clap::{Parser, Subcommand};
use dekopon_core::github::{PullRequestRef, PullRequestRefError, SUBSCRIBE_CAPABILITY};
use dekopon_process::{ExitCode, LimitExceeded, TreeContext};
use serde_json::Value;
use std::{
    fmt,
    num::NonZeroU32,
    time::{Duration, SystemTime},
};
use thiserror::Error;
use time::{OffsetDateTime, format_description::well_known::Iso8601};

use crate::{
    builtins::{BuiltinContext, CommandFailure, CommandResult},
    script_process::HostWord,
};

macro_rules! checks_watch {
    ($note:literal) => {
        concat!(
            "wake when 'gh pr checks 42 -R owner/repo > /dev/null; s=$?; case $s in 0) echo passed;; 1) echo failed;; 8) exit 1;; *) exit $s;; esac' --every 10m --for 6h ",
            $note
        )
    };
    () => {
        checks_watch!("'Say how the checks on #42 went.'")
    };
}

fn checks_watch_for(pull_request: &PullRequestRef) -> String {
    checks_watch!()
        .replace("42", &pull_request.number.to_string())
        .replace("owner/repo", pull_request.repository.as_str())
}

pub(crate) const HELP: &str = concat!("wake COMMAND
  at WHEN NOTE                        Wake once, e.g. wake at 'in 2h' 'Check the import.'
  pr OWNER/REPO#42 NOTE               Wake when a workflow run on that pull request finishes, until it closes.
  when SCRIPT --every T --for T [--post] NOTE  Watch until ready or time runs out.
  list                                Show this chat's pending wakes and their IDs. A direct message shows all of the person's.
  cancel ID                           Cancel a pending wake. A turn that has already started goes on.
  every T NOTE [--from WHEN] [--script SCRIPT [--post]]  Repeat until cancelled, first at WHEN if given. A check wakes on a new nonblank finding after its baseline. Leave clocks and ages out of what the script prints.
  digest SCRIPT --every T --for T NOTE  Post changed, nonempty snapshots in a mapped channel at most daily.
  subscriptions                       Show the pull requests followed here and their IDs. A direct message shows all of the person's.
  subscriptions cancel ID             Stop following one.

Use --asked on every or pr only when this person asked for it in this conversation, e.g. wake every 1d 'Review open pull requests.' --asked
\"I keep forgetting to stretch\" is a hint. Leave --asked off so the gateway uses their choice or asks with buttons, ending this turn.
After Never or Not for 30 days, even --asked needs a button press. Each reminder or finished run can cost a turn.

WHEN is a delay like 'in 2h', or a time with its UTC offset like 2026-12-24T09:00-05:00. T takes s, m, h or d. A chat may set a shortest T; a refusal names it. Scripts are read-only. $PREV holds the previous output.

The gateway's time is UTC. If you don't know the person's zone, ask once, and name the zone when you confirm. A repeat keeps its time in UTC, so it moves an hour when the person's clocks change. Times missed while the gateway was down come once, late, and then it's back on time.

For a pull request's checks, use its GitHub link or the short form:

    wake pr owner/repo#42 'Say how the checks went, and fix what failed.'

You wake each time a run on its current commit finishes, passed or not, and once more when it closes or time runs out. Pushing a fix keeps the follow. For a pull request from a fork, or a repository that sends this gateway no events, use a script:

    ", checks_watch!(), "

SCRIPT exits 1 to keep waiting and 0 to wake you with what it printed. Any other exit wakes you with the error, so let a failed read through: hidden behind `exit 1`, it waits in silence until the time runs out. The script runs once now, and one that fails isn't set. A watch that's already ready prints its result and isn't set either.

NOTE is what you'll be told when you wake. You get one ordinary turn here, with this conversation.

--post puts NOTE and what the script printed in this chat as your message, and doesn't wake you, so it costs no turn. This one posts that line, then passed or failed:

    ", checks_watch!("--post 'The checks on #42 have ended:'"), "

Use it when that is already the whole message; leave it off when somebody has to think about it. A failed check, or time running out, still wakes you.

It suits something that finishes elsewhere: a build, a merge, a site coming back. Waiting costs nothing; the turn it starts costs what a turn costs. Once a reply is sent you do nothing more until someone writes, so \"I'll keep an eye on it\" is only true with a wake behind it. When people here will write again soon anyway, it adds little.");

const SCHEDULE_CAPABILITY: &str = "gateway-actions.schedule-wake";
pub const WATCH_CAPABILITY: &str = "gateway-actions.watch";
const REPEAT_CAPABILITY: &str = "gateway-actions.repeat";
const DIGEST_CAPABILITY: &str = "gateway-actions.schedule-digest";
const LIST_CAPABILITY: &str = "gateway-actions.list-wakes";
const CANCEL_CAPABILITY: &str = "gateway-actions.cancel-wake";
const LIST_SUBSCRIPTIONS_CAPABILITY: &str = "gateway-actions.list-subscriptions";
const CANCEL_SUBSCRIPTION_CAPABILITY: &str = "gateway-actions.cancel-subscription";
pub(crate) const CAPABILITIES: &[&str] = &[
    SCHEDULE_CAPABILITY,
    WATCH_CAPABILITY,
    REPEAT_CAPABILITY,
    DIGEST_CAPABILITY,
    LIST_CAPABILITY,
    CANCEL_CAPABILITY,
    SUBSCRIBE_CAPABILITY,
    LIST_SUBSCRIPTIONS_CAPABILITY,
    CANCEL_SUBSCRIPTION_CAPABILITY,
];

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WakeId(pub u32);

impl fmt::Display for WakeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum When {
    In(Duration),
    At(SystemTime),
}

impl When {
    pub fn delay(self, now: SystemTime) -> Result<Duration, WakeRefusal> {
        match self {
            Self::In(delay) => Ok(delay),
            Self::At(at) => at.duration_since(now).map_err(|past| WakeRefusal::Past {
                ago: past.duration(),
            }),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Subcommand)]
pub enum WakeRequest {
    #[command(name = "every")]
    Repeat {
        #[arg(long)]
        asked: bool,
        #[arg(value_name = "T", value_parser = repeat_interval)]
        every_seconds: NonZeroU32,
        note: String,
        #[arg(long, value_name = "WHEN", value_parser = when)]
        from: Option<When>,
        #[arg(long)]
        script: Option<String>,
        #[arg(long)]
        post: bool,
    },
    Digest {
        script: String,
        #[arg(long, value_name = "T", value_parser = duration)]
        every: Duration,
        #[arg(long = "for", value_name = "T", value_parser = duration)]
        until: Duration,
        note: String,
    },
    #[command(name = "at")]
    Once {
        #[arg(value_name = "WHEN", value_parser = when)]
        when: When,
        note: String,
    },
    #[command(name = "when")]
    Watch {
        script: String,
        #[arg(long, value_name = "T", value_parser = duration)]
        every: Duration,
        #[arg(long = "for", value_name = "T", value_parser = duration)]
        until: Duration,
        #[arg(long)]
        post: bool,
        note: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WakeSummary {
    pub id: WakeId,
    pub note: String,
    pub due_at: SystemTime,
    pub due_in: Duration,
    pub watch: Option<WatchSummary>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubscriptionSummary {
    pub id: WakeId,
    pub pull_request: PullRequestRef,
    pub note: String,
    pub expires_in: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Subscribed {
    New(SubscriptionSummary),
    Again {
        now: SubscriptionSummary,
        previous_note: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WatchSummary {
    Bounded {
        every: Duration,
        ends_in: Duration,
        last_output: String,
        post: bool,
    },
    Repeat {
        every: Duration,
        last_output: Option<String>,
        post: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WakeList {
    AllChats(Vec<ListedWake>),
    ThisChat(Vec<ListedWake>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ListedWake {
    Ahead(WakeSummary),
    WaitingItsTurn {
        id: WakeId,
        note: String,
        post: bool,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CancelledWake {
    BeforeItsTurn,
    DuringAPersonsTurn,
    DuringAChannelsTurn,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum WakeRefusal {
    #[error("waiting for an answer")]
    Offer(Box<crate::Question>),
    #[error("no buttons here. Ask in your reply and use --asked in the chat when they agree.")]
    NoButtons,
    #[error(
        "this person chose Never for suggested reminders and pull request watches. Go on without it."
    )]
    Never,
    #[error("this person chose Not for 30 days, until {0}. Go on without it.")]
    Paused(String),
    #[error("repeating wakes require a chat with durable journal storage")]
    JournalRequired,
    #[error(
        "--post needs a check: wake every T NOTE --script SCRIPT --post. Without a script, leave --post off and you'll wake to write it"
    )]
    PostNeedsCheck,
    #[error(
        "nothing can be posted from here; leave --post off, and you'll wake and can comment with gh"
    )]
    NowhereToPost,
    #[error("repeating wakes cannot stay within the WhatsApp 24-hour window")]
    WhatsAppWindow,
    #[error("this space already has a daily digest; cancel it first")]
    DigestExists,
    #[error("this agent already follows {maximum} pull requests; cancel one first")]
    SubscriptionsFull { maximum: usize },
    #[error(
        "no GitHub route here lists `workflow_run` for {}, so its finished runs can't wake you. Check on a timer instead:\n\n    {}\n",
        .0.repository, checks_watch_for(.0)
    )]
    RunsNotRouted(PullRequestRef),
    #[error("space wakes require an authorized participant in a mapped channel")]
    MappedChannelRequired,
    #[error("the note is longer than {maximum} bytes")]
    NoteTooLong { maximum: usize },
    #[error(
        "that time was {} ago; give one still to come, or a delay like 'in 2h'",
        length(*ago)
    )]
    Past { ago: Duration },
    #[error("that is further out than this chat allows ({} seconds at most)", maximum.as_secs())]
    Horizon { maximum: Duration },
    #[error(
        "a watch checks at most once every {} seconds, and at least once before it gives up",
        minimum.as_secs()
    )]
    Interval { minimum: Duration },
    #[error("this would wake you now. Nothing was set.\n{output}")]
    AlreadyReady { output: String },
    #[error("the probe script exited {exit} on its first run, so it was not stored:\n{output}")]
    Broken { exit: u8, output: String },
    #[error("no pending wake has that id in this scope")]
    NotFound,
    #[error("the gateway could not reach the broker to run the probe")]
    Unavailable,
    #[error("the script stopped before scheduling the wake ({0:?})")]
    Interrupted(LimitExceeded),
    #[error("the gateway could not save the wake")]
    Store,
}

impl WakeRefusal {
    #[must_use]
    pub const fn telemetry_kind(&self) -> &'static str {
        match self {
            Self::Offer(_) => "offered",
            Self::NoButtons => "no-buttons",
            Self::Never => "never",
            Self::Paused(_) => "paused",
            Self::JournalRequired => "journal-required",
            Self::PostNeedsCheck => "post-needs-check",
            Self::NowhereToPost => "nowhere-to-post",
            Self::WhatsAppWindow => "whatsapp-window",
            Self::DigestExists => "digest-exists",
            Self::SubscriptionsFull { .. } => "subscriptions-full",
            Self::RunsNotRouted(_) => "runs-not-routed",
            Self::MappedChannelRequired => "mapped-channel-required",
            Self::NoteTooLong { .. } => "note-too-long",
            Self::Past { .. } => "past",
            Self::Horizon { .. } => "horizon",
            Self::Interval { .. } => "interval",
            Self::AlreadyReady { .. } => "already-ready",
            Self::Broken { .. } => "broken-probe",
            Self::NotFound => "not-found",
            Self::Unavailable => "unavailable",
            Self::Interrupted(_) => "interrupted",
            Self::Store => "store",
        }
    }
}

pub trait WakeRegistrar: Send + Sync {
    fn subscribe(&self, request: SubscriptionRequest) -> Result<Subscribed, WakeRefusal>;

    fn list_subscriptions(&self) -> Result<Vec<SubscriptionSummary>, WakeRefusal>;

    fn cancel_subscription(&self, id: WakeId) -> Result<CancelledWake, WakeRefusal>;
    fn schedule(
        &self,
        request: WakeRequest,
        tree: &TreeContext,
    ) -> Result<WakeSummary, WakeRefusal>;

    fn list(&self) -> WakeList;

    fn cancel(&self, id: WakeId) -> Result<CancelledWake, WakeRefusal>;
}

#[derive(Debug, Error)]
enum InvalidWhen {
    #[error("use a positive duration such as 30s, 5m, 2h or 1d: {0}")]
    Number(#[source] std::num::ParseIntError),
    #[error("use a positive duration such as 30s, 5m, 2h or 1d")]
    Duration,
    #[error("end a duration in s, m, h or d, such as 30s, 5m, 2h or 1d")]
    Letter,
    #[error(
        "end a delay in s, m, h or d, such as 'in 2h', or give a date, time and UTC offset, such as 2026-12-24T09:00-05:00"
    )]
    DelayLetter,
    #[error("give a date, time and UTC offset, such as 2026-12-24T09:00-05:00")]
    Clock(#[source] time::error::Parse),
    #[error("repeat interval exceeds the supported number of seconds")]
    Repeat(#[source] std::num::TryFromIntError),
}

fn duration(value: &str) -> Result<Duration, InvalidWhen> {
    let (number, scale) = match value.as_bytes().last() {
        Some(b's') => (&value[..value.len() - 1], 1),
        Some(b'm') => (&value[..value.len() - 1], 60),
        Some(b'h') => (&value[..value.len() - 1], 3600),
        Some(b'd') => (&value[..value.len() - 1], 86400),
        _ => return Err(InvalidWhen::Letter),
    };
    let seconds = number
        .parse::<u64>()
        .map_err(InvalidWhen::Number)?
        .checked_mul(scale)
        .filter(|seconds| *seconds > 0)
        .ok_or(InvalidWhen::Duration)?;
    Ok(Duration::from_secs(seconds))
}

fn when(value: &str) -> Result<When, InvalidWhen> {
    if value.contains([':', '-']) {
        return OffsetDateTime::parse(value, &Iso8601::PARSING)
            .map(|at| When::At(at.into()))
            .map_err(InvalidWhen::Clock);
    }
    match duration(value.strip_prefix("in ").unwrap_or(value)) {
        Ok(delay) => Ok(When::In(delay)),
        Err(InvalidWhen::Letter) => Err(InvalidWhen::DelayLetter),
        Err(error) => Err(error),
    }
}

fn utc(at: SystemTime) -> String {
    let at = OffsetDateTime::from(at);
    format!(
        "{}T{:02}:{:02}:{:02}Z",
        at.date(),
        at.hour(),
        at.minute(),
        at.second()
    )
}

fn length(duration: Duration) -> humantime::FormattedDuration {
    humantime::format_duration(Duration::from_secs(duration.as_secs()))
}

fn repeat_interval(value: &str) -> Result<NonZeroU32, InvalidWhen> {
    let seconds = u32::try_from(duration(value)?.as_secs()).map_err(InvalidWhen::Repeat)?;
    NonZeroU32::new(seconds).ok_or(InvalidWhen::Duration)
}

fn pull_request(value: &str) -> Result<PullRequestRef, PullRequestRefError> {
    value.parse()
}

#[derive(Parser)]
#[command(
    name = "wake",
    no_binary_name = true,
    disable_help_flag = true,
    disable_help_subcommand = true
)]
enum WakeCall {
    #[command(flatten)]
    Schedule(WakeRequest),
    #[command(name = "pr")]
    PullRequest(SubscriptionRequest),
    List,
    Cancel {
        id: u32,
    },
    Subscriptions {
        #[command(subcommand)]
        action: Option<Subscription>,
    },
}

#[derive(clap::Args)]
pub struct SubscriptionRequest {
    #[arg(value_name = "OWNER/REPO#42", value_parser = pull_request)]
    pub pull_request: PullRequestRef,
    pub note: String,
    #[arg(long)]
    pub asked: bool,
}

#[derive(Subcommand)]
enum Subscription {
    Cancel { id: u32 },
}

#[derive(Clone, Copy)]
enum Recurrence {
    Other,
    Requested,
    Suggested,
}

impl From<bool> for Recurrence {
    fn from(asked: bool) -> Self {
        if asked {
            Self::Requested
        } else {
            Self::Suggested
        }
    }
}

impl WakeCall {
    fn requirements(&self) -> (&'static str, Recurrence) {
        match self {
            Self::Schedule(request) => match request {
                WakeRequest::Once { .. } => (SCHEDULE_CAPABILITY, Recurrence::Other),
                WakeRequest::Watch { .. } => (WATCH_CAPABILITY, Recurrence::Other),
                WakeRequest::Repeat { asked, .. } => (REPEAT_CAPABILITY, (*asked).into()),
                WakeRequest::Digest { .. } => (DIGEST_CAPABILITY, Recurrence::Other),
            },
            Self::PullRequest(request) => (SUBSCRIBE_CAPABILITY, request.asked.into()),
            Self::List => (LIST_CAPABILITY, Recurrence::Other),
            Self::Cancel { .. } => (CANCEL_CAPABILITY, Recurrence::Other),
            Self::Subscriptions { action: None } => {
                (LIST_SUBSCRIPTIONS_CAPABILITY, Recurrence::Other)
            }
            Self::Subscriptions { action: Some(_) } => {
                (CANCEL_SUBSCRIPTION_CAPABILITY, Recurrence::Other)
            }
        }
    }

    fn run(self, registrar: &dyn WakeRegistrar, tree: &TreeContext) -> Result<String, WakeRefusal> {
        match self {
            Self::Schedule(request) => {
                let status = match &request {
                    WakeRequest::Once { .. } => "Scheduled.",
                    WakeRequest::Watch { .. } => "Watching, waiting.",
                    WakeRequest::Repeat { .. } => "Repeating until cancelled.",
                    WakeRequest::Digest { .. } => {
                        "Daily digest registered. Request it again after expiry or cancellation to renew."
                    }
                };
                let summary = registrar.schedule(request, tree)?;
                Ok(format!("{status}\n{}", render(&summary)))
            }
            Self::PullRequest(request) => {
                let (summary, before) = match registrar.subscribe(request)? {
                    Subscribed::New(summary) => (summary, String::new()),
                    Subscribed::Again { now, previous_note } => (
                        now,
                        format!(
                            "\nIt was already followed here. The note it replaced: {previous_note}"
                        ),
                    ),
                };
                let SubscriptionSummary {
                    id,
                    pull_request,
                    note: _,
                    expires_in,
                } = summary;
                let PullRequestRef { repository, number } = &pull_request;
                Ok(format!(
                    "Following {pull_request} for {}, or until it closes. `wake subscriptions cancel {id}` stops it.{before}\n\
                     You'll wake here when GitHub reports a finished run on its current commit. A run that had already finished doesn't wake you, so look once now: gh pr checks {number} -R {repository}",
                    length(expires_in)
                ))
            }
            Self::Subscriptions { action: None } => {
                registrar.list_subscriptions().map(|summaries| {
                    if summaries.is_empty() {
                        "No pull requests followed.".to_owned()
                    } else {
                        summaries
                            .iter()
                            .map(|summary| {
                                format!(
                                    "subscription {}: {}, expires in {}\nnote: {}",
                                    summary.id,
                                    summary.pull_request,
                                    length(summary.expires_in),
                                    summary.note
                                )
                            })
                            .collect::<Vec<_>>()
                            .join("\n\n")
                    }
                })
            }
            Self::Subscriptions {
                action: Some(Subscription::Cancel { id }),
            } => registrar
                .cancel_subscription(WakeId(id))
                .map(|cancelled| cancelled.report("Subscription", id)),
            Self::List => Ok(match registrar.list() {
                WakeList::AllChats(wakes) => render_all(&wakes),
                WakeList::ThisChat(wakes) => format!(
                    "{}\n\nReminders set in other chats aren't listed here.",
                    render_all(&wakes)
                ),
            }),
            Self::Cancel { id } => registrar
                .cancel(WakeId(id))
                .map(|cancelled| cancelled.report("Wake", id)),
        }
    }
}

impl CancelledWake {
    fn report(self, what: &str, id: u32) -> String {
        let started = format!(
            "{what} {id} won't come again, but its turn has already started and this doesn't stop it."
        );
        match self {
            Self::BeforeItsTurn => format!("Cancelled {} {id}.", what.to_ascii_lowercase()),
            Self::DuringAPersonsTurn => {
                format!("{started} They can stop it by saying stop in the chat it runs in.")
            }
            Self::DuringAChannelsTurn => started,
        }
    }
}

pub(crate) fn wake(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    if let Some(gateway) = context.budget.gateway() {
        return gateway.act(HostWord::Wake, arguments, context.budget.tree());
    }
    let action = WakeCall::try_parse_from(arguments)
        .map_err(|error| CommandFailure::usage(format!("wake: {error}See wake --help.")))?;
    let (capability, recurrence) = action.requirements();
    let registrar = context.invoker.wakes().ok_or_else(|| {
        CommandFailure::usage(match recurrence {
            Recurrence::Suggested | Recurrence::Requested => {
                format!("wake: {}", WakeRefusal::NoButtons)
            }
            Recurrence::Other => format!(
                "wake: {capability} is unavailable here. Schedule from a chat with wakes enabled."
            ),
        })
    })?;
    let input = match &action {
        WakeCall::PullRequest(request) => serde_json::json!(request.pull_request),
        WakeCall::Schedule(_)
        | WakeCall::List
        | WakeCall::Cancel { .. }
        | WakeCall::Subscriptions { .. } => serde_json::json!({}),
    };
    context.authorize(capability, input).inspect_err(|failure| {
        let reason = match failure {
            CommandFailure::Fatal(error) => crate::interp::telemetry::fatal_outcome(error),
            CommandFailure::Status { status: ExitCode::DENIED, .. } => "not-authorized",
            CommandFailure::Status { .. } => "authorization-failed",
        };
        tracing::info!(target: "dekopon_agent::audit", { audit.event = "agent.wake.refused", reason, capability }, "agent.wake.refused");
    })?;
    let tree = context.budget.tree();
    let result = match recurrence {
        Recurrence::Suggested if context.invoker.questions().is_none() => {
            Err(WakeRefusal::NoButtons)
        }
        Recurrence::Requested | Recurrence::Suggested if tree.job_artifacts.is_some() => {
            Err(WakeRefusal::NoButtons)
        }
        Recurrence::Other | Recurrence::Requested | Recurrence::Suggested => {
            action.run(registrar, tree)
        }
    };
    let text = match result {
        Err(WakeRefusal::Offer(question)) => {
            let questions = context.invoker.questions().ok_or_else(|| {
                CommandFailure::usage(format!("wake: {}", WakeRefusal::NoButtons))
            })?;
            return questions.offer(*question, context.invoker.participant_handle());
        }
        Err(WakeRefusal::Interrupted(limit)) => return Err(limit.into()),
        Ok(text) => text,
        Err(ready @ WakeRefusal::AlreadyReady { .. }) => ready.to_string(),
        Err(refusal) => {
            tracing::info!(target: "dekopon_agent::audit", { audit.event = "agent.wake.refused", reason = refusal.telemetry_kind(), capability }, "agent.wake.refused");
            return Err(CommandFailure::failed(format!(
                "Not done: {refusal}\nSee wake --help."
            )));
        }
    };
    Ok(CommandResult::value(Value::String(text)))
}

fn render_all(wakes: &[ListedWake]) -> String {
    if wakes.is_empty() {
        return "No pending wakes.".to_owned();
    }
    wakes
        .iter()
        .map(|wake| match wake {
            ListedWake::Ahead(summary) => render(summary),
            ListedWake::WaitingItsTurn { id, note, post } => format!(
                "wake {id}: due now, waiting its turn\nnote: {note}{}",
                posts(*post)
            ),
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

const fn posts(post: bool) -> &'static str {
    if post {
        "\nposts what it finds by itself, where it was set"
    } else {
        ""
    }
}

fn render(summary: &WakeSummary) -> String {
    let mut text = format!(
        "wake {}: due {}, in {}\nnote: {}",
        summary.id,
        utc(summary.due_at),
        length(summary.due_in),
        summary.note
    );
    match &summary.watch {
        Some(WatchSummary::Bounded {
            every,
            ends_in,
            last_output,
            post,
        }) => text.push_str(&format!(
            "\nchecks every {} seconds, gives up in {} seconds{}\nlast output:\n{last_output}",
            every.as_secs(),
            ends_in.as_secs(),
            posts(*post),
        )),
        Some(WatchSummary::Repeat {
            every,
            last_output,
            post,
        }) => {
            text.push_str(&format!(
                "\nrepeats every {} seconds until cancelled{}",
                every.as_secs(),
                posts(*post),
            ));
            if let Some(output) = last_output {
                text.push_str(&format!("\nlast output:\n{output}"));
            }
        }
        None => {}
    }
    text
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory as _, Parser as _};
    use std::collections::BTreeSet;

    use super::{CAPABILITIES, ListedWake, WakeCall, WakeId, render_all};

    #[test]
    fn a_wake_waiting_its_turn_says_whether_it_posts_by_itself() {
        let id = WakeId(7);
        for (post, told) in [
            (false, "note: It is up."),
            (
                true,
                "note: It is up.\nposts what it finds by itself, where it was set",
            ),
        ] {
            let note = "It is up.".to_owned();
            let listed = render_all(&[ListedWake::WaitingItsTurn { id, note, post }]);
            assert_eq!(listed, format!("wake 7: due now, waiting its turn\n{told}"));
        }
    }

    #[test]
    fn every_wake_command_acts_under_a_capability_that_offers_the_page() {
        let forms: [&[&str]; 9] = [
            &["at", "1h", "note"],
            &["pr", "owner/repo#42", "note"],
            &["when", "true", "--every", "5m", "--for", "1h", "note"],
            &["every", "1h", "note"],
            &["digest", "true", "--every", "1d", "--for", "7d", "note"],
            &["list"],
            &["cancel", "1"],
            &["subscriptions"],
            &["subscriptions", "cancel", "1"],
        ];
        let command = WakeCall::command();
        assert_eq!(
            forms.iter().map(|form| form[0]).collect::<BTreeSet<_>>(),
            command
                .get_subcommands()
                .map(clap::Command::get_name)
                .collect::<BTreeSet<_>>()
        );
        assert_eq!(
            forms
                .iter()
                .map(|form| WakeCall::try_parse_from(*form).unwrap().requirements().0)
                .collect::<BTreeSet<_>>(),
            CAPABILITIES.iter().copied().collect::<BTreeSet<_>>()
        );
    }
}
