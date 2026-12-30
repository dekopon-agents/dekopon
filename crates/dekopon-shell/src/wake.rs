use clap::{Parser, Subcommand};
use dekopon_core::github::{
    FOLLOW_CAPABILITY, FOLLOW_COMMENTS_CAPABILITY, GitRefName, GithubLink, GithubWord,
    PullRequestRef, RepoFullName, SUBSCRIBE_CAPABILITY,
};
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
  on URL... [--comments] [--where branch=NAME] [--where conclusion=VALUE[,VALUE]] [--script SCRIPT] NOTE [--asked]  Set one watch for 1 to 16 GitHub links.
  when SCRIPT --every T --for T [--post] NOTE  Watch until ready or time runs out.
  list                                Show this chat's pending wakes and their IDs. A direct message shows all of the person's.
  cancel ID                           Cancel a pending wake. A turn that has already started goes on.
  every T NOTE [--from WHEN] [--script SCRIPT [--post]]  Repeat until cancelled, first at WHEN if given. A check wakes on a new nonblank finding after its baseline. Leave clocks and ages out of what the script prints.
  digest SCRIPT --every T --for T NOTE  Post changed, nonempty snapshots in a mapped channel at most daily.
  subscriptions                       Show the GitHub watches here and their IDs. A direct message shows all of the person's.
  subscriptions cancel ID [URL]       Stop a watch or remove one link.

Use --asked with wake every or wake on only when this person asked for it in this conversation, e.g. wake every 1d 'Review open pull requests.' --asked
\"Tell me when this is done\" is a request. Use --asked.
\"I keep forgetting to stretch\" is a hint. Leave --asked off so the gateway uses their choice or asks with buttons, ending this turn.
After Never or Not for 30 days, even --asked needs a button press. Each reminder or batch of GitHub events can cost one turn.

WHEN is a delay like 'in 2h', or a time with its UTC offset like 2026-12-24T09:00-05:00. T takes s, m, h or d. A chat may set a shortest T; a refusal names it. Scripts can run the commands policy allows for probes. For timers, $PREV holds the previous output.

The gateway's time is UTC. If you don't know the person's zone, ask once, and name the zone when you confirm. A repeat keeps its time in UTC, so it moves an hour when the person's clocks change. Times missed while the gateway was down come once, late, and then it's back on time.

    wake on https://github.com/owner/repo/issues/42 --comments 'Answer questions here.' --asked
    wake on https://github.com/owner/repo/discussions/42 'Tell me when an answer is chosen.'
    wake on https://github.com/owner/repo/tree/main 'Tell me here when the build on main breaks.'
    wake on https://github.com/owner/repo/pull/42 'Fix what failed.'
    wake on https://github.com/acme/widget/issues/42 https://github.com/acme/widget/issues/43 'Report which issue closed.' --asked

/tree/main or /commits/main follows every workflow on exactly that branch, including any slashes in the name. /actions/workflows/ci.yml follows that file on the default branch. Use --where branch=release/1.2 to replace the workflow branch. Both links ignore forks and keep watching until cancellation or expiry.

Pull requests follow the current commit and end on closing. Pull requests, workflows and branches wake on failure, timed_out or startup_failure. Use --where conclusion=success,failure to replace that set. Each filter takes comma-separated values. /issues/42 wakes and ends on closing. /actions/runs/981 (optionally /attempts/2) wakes and ends on completion, even on success. /discussions/42 wakes on a chosen answer and ends on close. With --comments, each registered writer's new comment on a discussion, issue or pull request can cost a separate turn as that writer. Unregistered writers and bots cost no watch turn. Their comments wait as information for the next authorized turn, which can use its own grants. Everyone in the watching chat or thread can read the reply. Inline reviews stay quiet. Omit --comments on renewal to stop taking comments. To change only the note, give the same links and repeat any --comments, --where branch, --where conclusion and --script options you used. Omitted filters return to their defaults. Omit --script to remove it.

With --script, each matching run (including passes unless --where conclusion narrows it) runs a check without a model under the probe policy. $PREV is empty. Exit 1 gets one more look a minute later, then the batch is forgotten. Runs arriving meanwhile share the next check. Each exit 0 costs a turn with the events and output, even for identical results from separate late runs. Closing and expiry wake you directly.

Start watching as soon as the pull request opens. This waits for the first check and for all pending checks to finish, even if one has failed:

    ", r#"wake on https://github.com/owner/repo/pull/42 --script 'gh pr checks 42 -R owner/repo --json name,bucket >checks 2>err; s=$?; if [ "$s" = 1 ] && [ -z "$(cat checks)" ] && grep -qE "^no checks reported on the \x27.+\x27 branch$" err; then exit 1; fi; case "$s:$(cat err)" in 0:|1:|8:) ;; *) cat err >&2; exit 2;; esac; result=$(jq -sr "if length != 1 or (.[0]|type) != \"array\" or any(.[0][]; (.name|type) != \"string\" or (.bucket|test(\"^(pass|fail|cancel|skipping|pending)$\")|not)) then error(\"invalid checks\") else .[0] end | if length == 0 or any(.[]; .bucket == \"pending\") then \"pending\" else map(select(.bucket == \"fail\" or .bucket == \"cancel\") | .name) | if length == 0 then \"all passed\" else \"failed: \" + join(\", \") end end" checks) || exit 2; [ "$result" = pending ] && exit 1; echo "$result"' 'Report the final checks.'"#, "

For forks and merge queues use a timer. This one reports the first failure:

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
    FOLLOW_CAPABILITY,
    FOLLOW_COMMENTS_CAPABILITY,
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
    pub queued: Vec<GithubLink>,
    pub links: Vec<GithubLink>,
    pub conclusions: Vec<GithubWord>,
    pub branches: Vec<GitRefName>,
    pub comments: bool,
    pub has_script: bool,
    pub last_heard: Option<SystemTime>,
    pub note: String,
    pub expires_in: Duration,
}

struct WatchDetails<'a> {
    links: &'a [GithubLink],
    conclusions: &'a [GithubWord],
    branches: &'a [GitRefName],
    has_script: bool,
    comments: bool,
}

impl SubscriptionSummary {
    fn details(&self) -> WatchDetails<'_> {
        WatchDetails {
            links: &self.links,
            conclusions: &self.conclusions,
            branches: &self.branches,
            has_script: self.has_script,
            comments: self.comments,
        }
    }
}

impl fmt::Display for SubscriptionSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let urls = |links: &[GithubLink]| {
            links
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        };
        write!(f, "subscription {}: ", self.id)?;
        if self.links.is_empty() {
            f.write_str("ended")?;
        } else {
            write!(
                f,
                "{}, expires in {}",
                urls(&self.links),
                length(self.expires_in)
            )?;
            let details = self.details();
            if self.links.iter().any(recurring_runs) {
                write!(
                    f,
                    "\nPull requests, workflows and branches follow runs {}.",
                    details.conclusions()
                )?;
            }
            if self
                .links
                .iter()
                .any(|link| matches!(link, GithubLink::Workflow { .. }))
            {
                write!(
                    f,
                    "\nBranches for workflow links: {}",
                    details.workflow_branches()
                )?;
            }
            if self
                .links
                .iter()
                .any(|link| matches!(link, GithubLink::Run { .. }))
            {
                f.write_str("\nSpecific run links accept any conclusion.")?;
            }
            write!(f, "\n{}", details.script_status())?;
            if self.has_script {
                f.write_str(" Closing and expiry wake directly.")?;
            }
            if self.links.iter().any(GithubLink::accepts_comments) {
                write!(
                    f,
                    "\nClosing ends each issue, pull request or discussion link. {}",
                    details.comment_status()
                )?;
            }
        }
        if !self.queued.is_empty() {
            write!(f, "\nqueued for ended links: {}", urls(&self.queued))?;
        }
        write!(
            f,
            "\nlast heard: {}\nnote: {}",
            self.last_heard.map_or_else(|| "never".to_owned(), utc),
            self.note
        )
    }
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
    LinkRemoved,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum WakeRefusal {
    #[error("waiting for an answer")]
    Offer(Box<crate::Question>),
    #[error("no buttons here. Ask in your reply and use --asked in the chat when they agree.")]
    NoButtons,
    #[error(
        "this person chose Never for suggested reminders and GitHub watches. Go on without it."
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
    #[error("this agent already follows {maximum} GitHub watches; cancel one first")]
    SubscriptionsFull { maximum: usize },
    #[error(
        "https://github.com/{}/pull/{}: GitHub doesn't send workflow runs for {} here. Check on a timer instead:\n\n    {}\n",
        .0.repository, .0.number, .0.repository, checks_watch_for(.0)
    )]
    RunsNotRouted(PullRequestRef),
    #[error(
        "{link}: GitHub doesn't send {kind} for {owner} here. Remove that link or use wake when."
    )]
    NotSent {
        link: GithubLink,
        kind: &'static str,
        owner: String,
    },
    #[error(
        "{link} already belongs to subscription {id}. Use wake subscriptions to see its links and renew them together."
    )]
    Overlap { link: GithubLink, id: WakeId },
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
            Self::NotSent { .. } => "not-sent",
            Self::Overlap { .. } => "overlap",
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
    fn subscribe(
        &self,
        request: SubscriptionRequest,
        tree: &TreeContext,
    ) -> Result<Subscribed, WakeRefusal>;

    fn list_subscriptions(&self) -> Result<Vec<SubscriptionSummary>, WakeRefusal>;

    fn cancel_subscription(
        &self,
        id: WakeId,
        link: Option<&GithubLink>,
    ) -> Result<CancelledWake, WakeRefusal>;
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

const FORMS: &str = "Use 1 to 16 links like https://github.com/owner/repo/pull/42, /issues/42, /discussions/42, /actions/runs/981[/attempts/2], /actions/workflows/ci.yml, /tree/main or /commits/main and one quoted note. Leave off queries.";

#[derive(Parser)]
#[command(
    name = "wake",
    no_binary_name = true,
    disable_help_flag = true,
    disable_help_subcommand = true
)]
enum WakeCall {
    #[command(flatten)]
    Other(BasicCall),
    On {
        #[arg(long)]
        comments: bool,
        values: Vec<String>,
        #[arg(long = "where")]
        filter: Vec<String>,
        #[arg(long)]
        script: Option<String>,
        #[arg(long)]
        asked: bool,
    },
}

#[derive(Subcommand)]
enum BasicCall {
    #[command(flatten)]
    Schedule(WakeRequest),
    List,
    Cancel {
        id: u32,
    },
    Subscriptions {
        #[command(subcommand)]
        action: Option<Subscription>,
    },
}

pub struct SubscriptionRequest {
    pub comments: bool,
    pub links: Vec<GithubLink>,
    pub conclusions: Vec<GithubWord>,
    pub branches: Vec<GitRefName>,
    pub script: Option<String>,
    pub note: String,
    pub consent: WatchConsent,
}

#[derive(Clone, Copy)]
pub enum WatchConsent {
    Requested,
    Suggested,
    NoButtons,
}

fn branch_check(
    repository: &RepoFullName,
    branch: &GitRefName,
    file_check: Option<&str>,
) -> String {
    let name = branch.as_str();
    if name.starts_with('-')
        || name.split('/').any(|part| part.is_empty() || part == ".")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._/".contains(&b))
    {
        let link = GithubLink::Branch {
            repository: repository.clone(),
            branch: branch.clone(),
        };
        return format!("The bundled gh cannot check {name}. Inspect {link}");
    }
    match file_check {
        Some(check) => format!("{check} --ref '{name}'"),
        None => format!("Check the branch: gh api 'repos/{repository}/branches/{name}'"),
    }
}

fn workflow_checks(repository: &RepoFullName, branches: &[GitRefName], file_check: &str) -> String {
    let mut checks = String::new();
    for branch in branches {
        if !checks.is_empty() {
            checks.push('\n');
        }
        if checks.len() >= dekopon_process::DEFAULT_MAX_OUTPUT_BYTES {
            checks
                .push_str("Further checks omitted. The filter includes every branch listed above.");
            break;
        }
        checks.push_str(&branch_check(repository, branch, Some(file_check)));
    }
    checks
}

fn recurring_runs(link: &GithubLink) -> bool {
    match link {
        GithubLink::Pull(_) | GithubLink::Workflow { .. } | GithubLink::Branch { .. } => true,
        GithubLink::Run { .. } | GithubLink::Issue(_) | GithubLink::Discussion(_) => false,
    }
}

impl SubscriptionRequest {
    fn read(
        values: Vec<String>,
        filters: &[String],
        script: Option<String>,
        asked: bool,
    ) -> Result<Self, CommandFailure> {
        let (urls, notes): (Vec<_>, Vec<_>) =
            values.into_iter().partition(|s| s.starts_with("https://"));
        if urls.is_empty() {
            return Err(CommandFailure::usage(format!(
                "No GitHub link in {notes:?}. {FORMS}"
            )));
        }
        if urls.len() > 16 {
            return Err(CommandFailure::usage(format!(
                "Got {} links. {FORMS}",
                urls.len()
            )));
        }
        let mut links = Vec::new();
        for url in urls {
            let link = url
                .parse()
                .map_err(|error| CommandFailure::usage(format!("{url}: {error}. {FORMS}")))?;
            if !links.contains(&link) {
                links.push(link);
            }
        }
        let [note] = notes.try_into().map_err(|notes: Vec<String>| {
            CommandFailure::usage(format!("Got these notes: {notes:?}. {FORMS}"))
        })?;
        let workflow = links
            .iter()
            .any(|link| matches!(link, GithubLink::Workflow { .. }));
        let recurring = links.iter().any(recurring_runs);
        if script.is_some() && !recurring {
            return Err(CommandFailure::usage(
                "--script needs a pull request, workflow or branch. Leave it off or add a /pull/42 link.",
            ));
        }
        let mut choices = None;
        let mut branches = Vec::new();
        for filter in filters {
            match filter.split_once('=') {
                Some(("branch", values)) if branches.is_empty() => {
                    if !workflow {
                        return Err(CommandFailure::usage(
                            "--where branch needs a workflow. Leave it off or add an /actions/workflows/ci.yml link.",
                        ));
                    }
                    for value in values.split(',') {
                        branches.push(GitRefName::new(value).map_err(|error| {
                            CommandFailure::usage(format!(
                                "{value:?}: {error}. Use --where branch=release/1.2."
                            ))
                        })?);
                    }
                }
                Some(("conclusion", values)) if choices.is_none() => {
                    if !recurring {
                        return Err(CommandFailure::usage(
                            "--where conclusion needs a pull request, workflow or branch. Leave it off or add a /pull/42 link.",
                        ));
                    }
                    choices = Some(values);
                }
                _ => {
                    return Err(CommandFailure::usage(
                        "Use --where branch=main and --where conclusion=success,failure at most once each.",
                    ));
                }
            }
        }
        let mut conclusions = Vec::new();
        if let Some(values) = choices.or_else(|| {
            script
                .is_none()
                .then_some("failure,timed_out,startup_failure")
        }) {
            for value in values.split(',') {
                conclusions.push(GithubWord::new(value).map_err(|error| {
                    CommandFailure::usage(format!(
                        "{value:?}: {error}. Use --where conclusion=success,failure."
                    ))
                })?);
            }
        }
        Ok(Self {
            comments: false,
            links,
            conclusions,
            branches,
            script,
            note,
            consent: if asked {
                WatchConsent::Requested
            } else {
                WatchConsent::Suggested
            },
        })
    }

    pub fn description(&self) -> String {
        let details = WatchDetails {
            links: &self.links,
            conclusions: &self.conclusions,
            branches: &self.branches,
            has_script: self.script.is_some(),
            comments: self.comments,
        };
        let mut description = details.description();
        if let Some(script) = &self.script {
            description.push_str(&format!("\nScript: {script}"));
        }
        description
    }
}

impl WatchDetails<'_> {
    fn conclusions(&self) -> String {
        if self.conclusions.is_empty() {
            "with any conclusion, including passes".to_owned()
        } else {
            let names = self
                .conclusions
                .iter()
                .map(GithubWord::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            format!("ending in {names}")
        }
    }

    fn workflow_branches(&self) -> String {
        if self.branches.is_empty() {
            "the default branch".to_owned()
        } else {
            self.branches
                .iter()
                .map(GitRefName::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        }
    }

    fn comment_status(&self) -> &'static str {
        if self.comments {
            "New discussion, issue and pull request conversation comments wake separately as their registered writers. Unregistered writers and bots leave information only for the next authorized turn. Everyone in the watching chat or thread can read replies. Inline reviews stay quiet."
        } else {
            "Comments stay quiet."
        }
    }

    fn script_status(&self) -> &'static str {
        if self.has_script {
            "Script for matching runs: enabled."
        } else {
            "Script for matching runs: none."
        }
    }

    fn description(&self) -> String {
        let conclusions = self.conclusions();
        let quiet = if self.conclusions.is_empty()
            || self.conclusions.iter().any(|c| c.as_str() == "success")
        {
            ""
        } else {
            " Passing runs stay quiet. To hear passes too, add success to --where conclusion."
        };
        let action = if self.has_script {
            "runs the script"
        } else {
            "wakes you"
        };
        let mut lines = Vec::new();
        for link in self.links {
            let detail = match link {
                GithubLink::Workflow { repository, file } => {
                    let file_check = format!(
                        "Check the file: gh repo read-file '.github/workflows/{}' -R {repository}",
                        file.as_str().replace('\'', "'\\''")
                    );
                    let branches = self.workflow_branches();
                    let checks = if self.branches.is_empty() {
                        file_check
                    } else {
                        workflow_checks(repository, self.branches, &file_check)
                    };
                    format!(
                        "runs of this workflow on {branches} in {repository} {conclusions}. Forks stay quiet.{quiet} {checks}"
                    )
                }
                GithubLink::Branch { repository, branch } => format!(
                    "only branch {} in {repository} counts. Any workflow {conclusions} {action}. Forks stay quiet.{quiet} {}",
                    branch.as_str(),
                    branch_check(repository, branch, None)
                ),
                GithubLink::Pull(pr) => {
                    format!(
                        "runs on the current commit {conclusions}, and closing, which ends this link.{quiet} Check now: gh pr checks {} -R {}",
                        pr.number, pr.repository
                    )
                }
                GithubLink::Issue(issue) => format!(
                    "closing wakes and ends this link. Check now: gh issue view {} -R {}",
                    issue.number, issue.repository
                ),
                GithubLink::Run {
                    repository,
                    id,
                    attempt,
                } => {
                    let flag = attempt.map_or_else(String::new, |n| format!(" --attempt {n}"));
                    format!(
                        "completion, even on success, {action} and ends this link. Check now: gh run view {id}{flag} -R {repository}"
                    )
                }
                GithubLink::Discussion(_) => {
                    "a chosen answer wakes you. Closing wakes you and ends this link.".to_owned()
                }
            };
            lines.push(format!("{link}: {detail}"));
        }
        if self.has_script {
            lines.push("Check finished runs without a model. Exit 1 waits for one more check a minute later. Each ready result or error can cost a turn. Closing and expiry wake directly.".to_owned());
        }
        if self.links.iter().any(GithubLink::accepts_comments) {
            lines.push(self.comment_status().to_owned());
        }
        lines.join("\n")
    }
}

fn following(
    registrar: &dyn WakeRegistrar,
    request: SubscriptionRequest,
    tree: &TreeContext,
) -> Result<String, WakeRefusal> {
    let (summary, before) = match registrar.subscribe(request, tree)? {
        Subscribed::New(summary) => (summary, String::new()),
        Subscribed::Again { now, previous_note } => {
            (now, format!("\nRenewed. Previous note: {previous_note}"))
        }
    };
    let details = summary.details();
    let description = details.description();
    let fallback = summary.links.iter().find_map(|link| match link {
        GithubLink::Pull(pr) => Some(format!("\nRuns from forks and merge queues name no pull request and aren't heard by its link. Use: {}", checks_watch_for(pr))),
        GithubLink::Issue(_) | GithubLink::Run { .. } | GithubLink::Workflow { .. } | GithubLink::Branch { .. } | GithubLink::Discussion(_) => None,
    }).unwrap_or_default();
    Ok(format!(
        "Following {description}\n{}\nSubscription {} ends in {} or with the last link. Already finished events won't wake you. Use wake subscriptions to list or wake subscriptions cancel {} to stop.{before}{fallback}",
        details.script_status(),
        summary.id,
        length(summary.expires_in),
        summary.id
    ))
}

#[derive(Subcommand)]
enum Subscription {
    Cancel { id: u32, link: Option<GithubLink> },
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

impl BasicCall {
    fn requirements(&self) -> (&'static str, Recurrence) {
        match self {
            Self::Schedule(request) => match request {
                WakeRequest::Once { .. } => (SCHEDULE_CAPABILITY, Recurrence::Other),
                WakeRequest::Watch { .. } => (WATCH_CAPABILITY, Recurrence::Other),
                WakeRequest::Repeat { asked, .. } => (REPEAT_CAPABILITY, (*asked).into()),
                WakeRequest::Digest { .. } => (DIGEST_CAPABILITY, Recurrence::Other),
            },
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
            Self::Subscriptions { action: None } => {
                registrar.list_subscriptions().map(|summaries| {
                    if summaries.is_empty() {
                        "No GitHub watches.".to_owned()
                    } else {
                        summaries
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join("\n\n")
                    }
                })
            }
            Self::Subscriptions {
                action: Some(Subscription::Cancel { id, link }),
            } => registrar
                .cancel_subscription(WakeId(id), link.as_ref())
                .map(|cancelled| cancelled.report("Subscription", id)),
            Self::List => Ok(format!(
                "{}\nUse wake subscriptions to see GitHub watches.",
                match registrar.list() {
                    WakeList::AllChats(wakes) => render_all(&wakes),
                    WakeList::ThisChat(wakes) => format!(
                        "{}\n\nReminders set in other chats aren't listed here.",
                        render_all(&wakes)
                    ),
                }
            )),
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
            Self::LinkRemoved => format!(
                "Removed the link from subscription {id}. Use wake subscriptions to see what remains."
            ),
            Self::BeforeItsTurn => format!("Cancelled {} {id}.", what.to_ascii_lowercase()),
            Self::DuringAPersonsTurn => {
                format!("{started} They can stop it by saying stop in the chat it runs in.")
            }
            Self::DuringAChannelsTurn => started,
        }
    }
}

enum Action {
    Basic(BasicCall),
    Follow(SubscriptionRequest),
}

fn removed_pr(arguments: &[String]) -> CommandFailure {
    let mut words = arguments.iter().filter(|word| *word != "--asked");
    let (Some(target), Some(note), None) = (words.next(), words.next(), words.next()) else {
        return CommandFailure::usage(format!("wake pr was removed. {FORMS}"));
    };
    let target = match target.parse::<PullRequestRef>() {
        Ok(target) => GithubLink::Pull(target),
        Err(error) => {
            return CommandFailure::usage(format!(
                "wake pr was removed. {target}: {error}. {FORMS}"
            ));
        }
    };
    let asked = if arguments.iter().any(|word| word == "--asked") {
        " --asked"
    } else {
        ""
    };
    let note = note.replace('\'', "'\\''");
    CommandFailure::usage(format!(
        "wake pr was removed. Use wake on {target} '{note}'{asked}"
    ))
}

fn authorize(
    context: &BuiltinContext<'_>,
    capability: &str,
    input: Value,
) -> Result<(), CommandFailure> {
    context.authorize(capability, input).inspect_err(|failure| {
        let reason = match failure {
            CommandFailure::Fatal(error) => crate::interp::telemetry::fatal_outcome(error),
            CommandFailure::Status { status: ExitCode::DENIED, .. } => "not-authorized",
            CommandFailure::Status { .. } => "authorization-failed",
        };
        tracing::info!(name: "agent.wake.refused", target: "dekopon_agent::audit", { audit.event = "agent.wake.refused", reason, capability }, "agent.wake.refused");
    })
}

pub(crate) fn wake(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    if let Some(gateway) = context.budget.gateway() {
        return gateway.act(HostWord::Wake, arguments, context.budget.tree());
    }
    if let [word, rest @ ..] = arguments
        && word == "pr"
    {
        return Err(removed_pr(rest));
    }
    let action = WakeCall::try_parse_from(arguments)
        .map_err(|error| CommandFailure::usage(format!("wake: {error}See wake --help.")))?;
    let (action, capability, recurrence) = match action {
        WakeCall::Other(call) => {
            let (capability, recurrence) = call.requirements();
            (Action::Basic(call), capability, recurrence)
        }
        WakeCall::On {
            comments,
            values,
            filter,
            script,
            asked,
        } => {
            let mut request = SubscriptionRequest::read(values, &filter, script, asked)?;
            if comments && !request.links.iter().any(GithubLink::accepts_comments) {
                return Err(CommandFailure::usage(
                    "--comments needs an issue, pull request or discussion. Add an /issues/42, /pull/42 or /discussions/42 link or leave --comments off.",
                ));
            }
            request.comments = comments;
            if !asked && context.invoker.questions().is_none() {
                request.consent = WatchConsent::NoButtons;
            }
            let capability = request
                .links
                .first()
                .map_or(SUBSCRIBE_CAPABILITY, GithubLink::capability);
            (Action::Follow(request), capability, asked.into())
        }
    };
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
    match &action {
        Action::Follow(request) => {
            if request.script.is_some() {
                authorize(context, WATCH_CAPABILITY, serde_json::json!({}))?;
            }
            for link in &request.links {
                let extra = (request.comments && link.accepts_comments())
                    .then_some(FOLLOW_COMMENTS_CAPABILITY);
                for capability in std::iter::once(link.capability()).chain(extra) {
                    authorize(context, capability, serde_json::json!(link.event())).map_err(
                        |mut failure| {
                            if let CommandFailure::Status { message, .. } = &mut failure {
                                let hint =
                                    "In a mapped channel both you and the channel need permission.";
                                *message = format!("{link}: {message} {hint}");
                            }
                            failure
                        },
                    )?;
                }
            }
        }
        Action::Basic(_) => authorize(context, capability, serde_json::json!({}))?,
    }
    let tree = context.budget.tree();
    let result = match recurrence {
        Recurrence::Suggested
            if matches!(action, Action::Basic(_)) && context.invoker.questions().is_none() =>
        {
            Err(WakeRefusal::NoButtons)
        }
        Recurrence::Requested | Recurrence::Suggested if tree.job_artifacts.is_some() => {
            Err(WakeRefusal::NoButtons)
        }
        Recurrence::Other | Recurrence::Requested | Recurrence::Suggested => match action {
            Action::Basic(call) => call.run(registrar, tree),
            Action::Follow(request) => following(registrar, request, tree),
        },
    };
    let text = match result {
        Err(WakeRefusal::Offer(question)) => {
            let questions = context.invoker.questions().ok_or_else(|| {
                match recurrence {
                    Recurrence::Requested => CommandFailure::usage(
                        "wake: This person's saved choice requires a button press to confirm this request. This turn cannot show confirmation buttons. Continue without setting it.",
                    ),
                    Recurrence::Other | Recurrence::Suggested => {
                        CommandFailure::usage(format!("wake: {}", WakeRefusal::NoButtons))
                    }
                }
            })?;
            return questions.offer(*question, context.invoker.participant_handle());
        }
        Err(WakeRefusal::Interrupted(limit)) => return Err(limit.into()),
        Ok(text) => text,
        Err(ready @ WakeRefusal::AlreadyReady { .. }) => ready.to_string(),
        Err(refusal) => {
            tracing::info!(name: "agent.wake.refused", target: "dekopon_agent::audit", { audit.event = "agent.wake.refused", reason = refusal.telemetry_kind(), capability }, "agent.wake.refused");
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
    fn github_links_follow_the_resource_inside_the_url() {
        for (page, resource) in [
            ("pull/42/files", "pull/42"),
            ("pull/42/changes", "pull/42"),
            ("pull/42/commits", "pull/42"),
            ("pull/42/checks", "pull/42"),
            ("pull/42#discussion", "pull/42"),
            ("issues/42#comment", "issues/42"),
            ("discussions/42#discussioncomment-123", "discussions/42"),
            ("actions/runs/981/job/7", "actions/runs/981"),
            ("actions/workflows/CI.yaml", "actions/workflows/CI.yaml"),
            ("tree/release/1.2", "tree/release/1.2"),
            ("tree/release%2F1.2", "tree/release/1.2"),
            ("commits/release/1.2", "tree/release/1.2"),
            ("commits/release%2f1.2", "tree/release/1.2"),
            ("tree/Main/src/%23%252F", "tree/Main/src/%23%252F"),
        ] {
            let link: super::GithubLink = format!("https://github.com/Owner/Repo/{page}")
                .parse()
                .unwrap();
            assert_eq!(link.to_string().parse::<super::GithubLink>().unwrap(), link);
            assert_eq!(
                link.to_string(),
                format!("https://github.com/owner/repo/{resource}")
            );
        }
        let mut urls: Vec<_> = (1..=16)
            .map(|id| format!("https://github.com/owner/repo/pull/{id}"))
            .collect();
        urls.insert(7, "check".to_owned());
        let request = super::SubscriptionRequest::read(urls, &[], None, false).unwrap();
        assert_eq!(request.links.len(), 16);
        assert_eq!(request.note, "check");
        assert_eq!(
            request
                .conclusions
                .iter()
                .map(super::GithubWord::as_str)
                .collect::<Vec<_>>(),
            ["failure", "timed_out", "startup_failure"]
        );
    }

    #[test]
    fn help_explains_how_to_renew_only_the_note() {
        assert!(super::HELP.contains("Omit --comments on renewal to stop taking comments."));
        assert!(super::HELP.contains("--comments 'Answer questions here.' --asked"));
        assert!(super::HELP.contains("give the same links and repeat any --comments, --where branch, --where conclusion and --script options you used"));
    }

    #[test]
    fn event_scripts_default_to_all_conclusions_unless_filtered() {
        let issue = "https://github.com/owner/repo/issues/42";
        let run = "https://github.com/owner/repo/actions/runs/12";
        let pull = "https://github.com/owner/repo/pull/42";
        let read = |urls: &[&str], filter| {
            let values = urls
                .iter()
                .copied()
                .chain(["report"])
                .map(str::to_owned)
                .collect();
            super::SubscriptionRequest::read(values, filter, Some("exit 1".into()), true)
        };
        let mixed = read(&[issue, run, pull], &[]).unwrap();
        assert!(mixed.conclusions.is_empty());
        assert!(mixed.description().contains("including passes"));
        assert!(mixed.description().contains("Script: exit 1"));
        for url in [
            pull,
            "https://github.com/owner/repo/tree/main",
            "https://github.com/owner/repo/actions/workflows/ci.yml",
        ] {
            let watch = read(&[url], &[]).unwrap();
            assert!(watch.conclusions.is_empty());
            assert!(watch.description().contains("including passes"));
            assert!(!watch.description().contains("Passing runs stay quiet"));
        }
        let filtered = read(&[pull], &["conclusion=failure".into()]).unwrap();
        assert_eq!(
            filtered.conclusions,
            [super::GithubWord::new("failure").unwrap()]
        );
        assert!(
            WakeCall::try_parse_from(["on", pull, "--script", "exit 1", "--post", "report"])
                .is_err()
        );
    }

    #[test]
    fn unsupported_gh_refs_link_to_the_exact_branch_for_both_watch_kinds() {
        let workflow = "https://github.com/owner/repo/actions/workflows/ci.yml";
        for (name, path) in [
            ("feature/#23", "feature/%2323"),
            ("feature/%2F", "feature/%252F"),
            ("trunk#1", "trunk%231"),
            ("fix+docs", "fix%2Bdocs"),
            ("café", "caf%C3%A9"),
            ("-h", "-h"),
        ] {
            let url = format!("https://github.com/owner/repo/tree/{path}");
            for (link, filters) in [
                (url.as_str(), vec![]),
                (workflow, vec![format!("branch={name}")]),
            ] {
                let request = super::SubscriptionRequest::read(
                    vec![link.to_owned(), "check".to_owned()],
                    &filters,
                    None,
                    false,
                )
                .unwrap();
                let advice = request.description();
                let (watch, inspect) = advice
                    .split_once(&format!("The bundled gh cannot check {name}. Inspect "))
                    .unwrap_or_else(|| panic!("{advice}"));
                assert!(watch.contains(name), "{advice}");
                assert!(
                    !advice.contains("gh api") && !advice.contains("gh repo"),
                    "{advice}"
                );
                assert_eq!(inspect, url);
                let super::GithubLink::Branch { repository, branch } = inspect.parse().unwrap()
                else {
                    panic!("{inspect}");
                };
                assert_eq!(repository.as_str(), "owner/repo");
                assert_eq!(branch.as_str(), name);
            }
        }
    }

    #[test]
    fn a_long_workflow_filter_keeps_every_name_when_check_examples_fill_the_output() {
        let workflow = format!(
            "https://github.com/owner/repo/actions/workflows/{}.yml",
            "a".repeat(240)
        );
        let names = (0..1000).map(|i| format!("v{i}")).collect::<Vec<_>>();
        let request = super::SubscriptionRequest::read(
            vec![workflow, "check".to_owned()],
            &[format!("branch={}", names.join(","))],
            None,
            false,
        )
        .unwrap();
        let advice = request.description();
        assert!(advice.contains(&names.join(", ")));
        assert!(advice.contains("--ref 'v0'"));
        assert!(!advice.contains("--ref 'v999'"));
        assert!(
            advice.ends_with(
                "Further checks omitted. The filter includes every branch listed above."
            )
        );
    }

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
        let forms: [&[&str]; 11] = [
            &[
                "on",
                "https://github.com/owner/repo/issues/42",
                "--comments",
                "note",
            ],
            &["at", "1h", "note"],
            &["on", "https://github.com/owner/repo/pull/42", "note"],
            &["on", "https://github.com/owner/repo/issues/42", "note"],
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
                .map(|form| match WakeCall::try_parse_from(*form).unwrap() {
                    WakeCall::Other(call) => call.requirements().0,
                    WakeCall::On { comments: true, .. } => super::FOLLOW_COMMENTS_CAPABILITY,
                    WakeCall::On {
                        comments: false,
                        values,
                        filter,
                        script,
                        asked,
                    } => super::SubscriptionRequest::read(values, &filter, script, asked)
                        .unwrap()
                        .links[0]
                        .capability(),
                })
                .collect::<BTreeSet<_>>(),
            CAPABILITIES.iter().copied().collect::<BTreeSet<_>>()
        );
    }
}
