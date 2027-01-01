use dekopon_agent::wake::WakeId;
use dekopon_core::github::{
    CommentKind, GitRefName, GithubId, GithubLink, GithubNumber, GithubWord, PullRequestRef,
    RepoFullName, Sha, WorkflowFile,
};
use serde::{Deserialize, Serialize, Serializer, ser::SerializeMap as _};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const REMEMBERED_EVENTS: usize = 256;
const WAITING_NEWS: usize = 32;
pub(crate) const SETTER_NOTE: &str = " Watch setter's note:]\n";
pub(crate) const NEWS_NOTE: &str = " Your note from then:]\n";
pub(crate) const NEWS: &str = "[gateway: there is news of ";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct RunAttempt {
    pub(crate) id: GithubId,
    pub(crate) attempt: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FinishedRun {
    pub(crate) run: RunAttempt,
    pub(crate) workflow: String,
    pub(crate) number: i64,
    pub(crate) conclusion: GithubWord,
    pub(crate) commit: Sha,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum News {
    Comment(Box<Comment>),
    RunFinished(FinishedRun),
    Closed { merged: bool },
    IssueClosed,
    DiscussionAnswered,
    DiscussionClosed,
    Expired,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct CommentKey {
    #[serde(default)]
    pub(crate) kind: CommentKind,
    pub(crate) repository_id: GithubId,
    pub(crate) comment_id: GithubId,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
enum Remembered {
    Run(RunAttempt),
    Comment(CommentKey),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Writer {
    pub(crate) subject: dekopon_core::AttestedSubject,
    pub(crate) principal: dekopon_core::PrincipalId,
    pub(crate) target: PullRequestRef,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Comment {
    pub(crate) key: CommentKey,
    pub(crate) writer: Writer,
    pub(crate) body: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingQuote {
    pub(crate) key: CommentKey,
    pub(crate) link: GithubLink,
    pub(crate) speaker: String,
    pub(crate) body: String,
}

impl News {
    fn writer(&self) -> Option<&Writer> {
        match self {
            Self::Comment(comment) => Some(&comment.writer),
            Self::RunFinished(_)
            | Self::Closed { .. }
            | Self::IssueClosed
            | Self::DiscussionAnswered
            | Self::DiscussionClosed
            | Self::Expired => None,
        }
    }

    fn ending(&self) -> Option<Ending> {
        match self {
            Self::Closed { .. } | Self::IssueClosed | Self::DiscussionClosed => {
                Some(Ending::Closed)
            }
            Self::Expired => Some(Ending::Expired),
            Self::RunFinished(_) | Self::Comment(_) | Self::DiscussionAnswered => None,
        }
    }

    fn remembered(&self) -> Option<Remembered> {
        match self {
            Self::Comment(comment) => Some(Remembered::Comment(comment.key)),
            Self::RunFinished(run) => Some(Remembered::Run(run.run)),
            Self::Closed { .. }
            | Self::IssueClosed
            | Self::DiscussionAnswered
            | Self::DiscussionClosed
            | Self::Expired => None,
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Comment(_) => "A registered writer commented.".to_owned(),
            Self::RunFinished(FinishedRun {
                run: RunAttempt { id, attempt },
                workflow,
                number,
                conclusion,
                commit,
            }) => {
                let again = if *attempt > 1 {
                    format!(", attempt {attempt}")
                } else {
                    String::new()
                };
                format!(
                    "{workflow} #{number}{again} finished: {} on commit {commit} (run id {id})",
                    conclusion.as_str()
                )
            }
            Self::Closed { merged: true } => {
                "It was merged, so you no longer follow it.".to_owned()
            }
            Self::Closed { merged: false } => {
                "It was closed without merging, so you no longer follow it.".to_owned()
            }
            Self::DiscussionAnswered => "An answer was chosen.".to_owned(),
            Self::IssueClosed | Self::DiscussionClosed => {
                "It was closed, so you no longer follow it.".to_owned()
            }
            Self::Expired => "Time ran out, so you no longer follow it.".to_owned(),
        }
    }
}

pub(crate) struct LocalRun {
    pub(crate) branch: GitRefName,
    pub(crate) default_branch: Option<GitRefName>,
    pub(crate) workflow: Option<WorkflowFile>,
}

impl LocalRun {
    fn is_default(&self) -> bool {
        self.default_branch.as_ref() == Some(&self.branch)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct WorkflowBranch {
    name: GitRefName,
    is_default: bool,
}

pub(crate) struct PullRequestReport {
    pub(crate) local: Option<LocalRun>,
    pub(crate) repository: RepoFullName,
    pub(crate) numbers: Vec<GithubNumber>,
    pub(crate) news: News,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Words {
    pub(crate) text: String,
    pub(crate) notice: String,
    pub(crate) batch: Box<Batch>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct Waiting {
    #[serde(flatten)]
    news: News,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    branch: Option<WorkflowBranch>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    links: Vec<GithubLink>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    checked: bool,
}

impl Waiting {
    fn retain_links(
        &mut self,
        keep: impl Fn(&GithubLink, &News, Option<&WorkflowBranch>) -> bool,
    ) -> bool {
        self.links
            .retain(|link| keep(link, &self.news, self.branch.as_ref()));
        !self.links.is_empty()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RunCheck {
    script: String,
    queued: Vec<Waiting>,
    current: Vec<Waiting>,
    omitted: usize,
    #[serde(default, skip_serializing_if = "zero")]
    queued_omitted: usize,
    look: Look,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum Look {
    First,
    Again { at_ms: u64 },
}

#[derive(Clone, Copy, Debug, Default)]
enum Lease {
    #[default]
    Idle,
    Running,
    Superseded,
}

impl RunCheck {
    fn new(script: String) -> Box<Self> {
        Box::new(Self {
            script,
            queued: Vec::new(),
            current: Vec::new(),
            omitted: 0,
            queued_omitted: 0,
            look: Look::First,
        })
    }

    fn retain_links(&mut self, keep: impl Fn(&GithubLink, &News, Option<&WorkflowBranch>) -> bool) {
        for events in [&mut self.current, &mut self.queued] {
            events.retain_mut(|event| event.retain_links(&keep));
        }
        if self.current.is_empty() {
            self.look = Look::First;
            self.omitted = 0;
        }
        if self.queued.is_empty() {
            self.queued_omitted = 0;
        }
    }

    fn links(&self) -> impl Iterator<Item = &GithubLink> {
        self.current
            .iter()
            .chain(&self.queued)
            .flat_map(|event| &event.links)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum WatchStatus {
    #[default]
    Following,
    ChecksPending,
    Ended,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Batch {
    admitted_writer: Option<Box<Writer>>,
    events: Vec<Waiting>,
    earlier: usize,
    status: WatchStatus,
    fallback: Vec<GithubLink>,
    result: Option<String>,
}

impl Batch {
    pub(crate) fn writer(&self) -> Option<&Writer> {
        match self.events.first() {
            Some(event) => event.news.writer(),
            None => self.admitted_writer.as_deref(),
        }
    }

    pub(crate) fn admitted_links(&self) -> Vec<GithubLink> {
        distinct(self.events.iter().flat_map(|event| &event.links))
    }

    pub(crate) fn calls(&self) -> u32 {
        u32::try_from(
            self.events
                .iter()
                .map(|event| event.links.len())
                .sum::<usize>()
                + self.fallback.len(),
        )
        .unwrap_or(u32::MAX)
    }

    pub(crate) fn authorize(
        &mut self,
        mut check: impl FnMut(&GithubLink) -> dekopon_shell::HostActionAnswer,
    ) -> dekopon_shell::HostActionAnswer {
        use dekopon_shell::HostActionAnswer;
        for link in &self.fallback {
            match check(link) {
                HostActionAnswer::Allowed => {}
                refusal @ (HostActionAnswer::Denied | HostActionAnswer::Unanswered { .. }) => {
                    return refusal;
                }
            }
        }
        for event in &mut self.events {
            let mut allowed = Vec::new();
            for link in event.links.drain(..) {
                match check(&link) {
                    HostActionAnswer::Allowed => allowed.push(link),
                    HostActionAnswer::Denied => {}
                    failure @ HostActionAnswer::Unanswered { .. } => return failure,
                }
            }
            event.links = allowed;
        }
        self.events.retain(|event| !event.links.is_empty());
        if self.events.is_empty() && self.fallback.is_empty() {
            HostActionAnswer::Denied
        } else {
            HostActionAnswer::Allowed
        }
    }

    pub(crate) fn notice(&self, note: &str) -> String {
        format!("{note}\n{}", self.lines())
    }

    fn lines(&self) -> String {
        let mut lines = String::new();
        if self.earlier > 0 {
            lines.push_str(&format!("\n- {} earlier events omitted", self.earlier));
        }
        for event in &self.events {
            let links = event
                .links
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            lines.push_str(&format!("\n- {links}: {}", event.news.line()));
        }
        if let Some(result) = &self.result
            && self.events.iter().any(|event| event.checked)
        {
            lines.push_str(result);
        }
        lines
    }

    pub(crate) fn text(&self, id: WakeId, note: &str) -> String {
        if let Some(Waiting {
            news: News::Comment(comment),
            links,
            ..
        }) = self.events.first()
        {
            let target = match links.as_slice() {
                [link @ GithubLink::Discussion(_)] => link.to_string(),
                _ => comment.writer.target.to_string(),
            };
            return format!(
                "{NEWS}GitHub subscription {id}.{SETTER_NOTE}{note}\n[gateway: GitHub comment from @{} on {}. Answer in this chat. Writer's request:]\n{}",
                comment.writer.subject.name().id(),
                target,
                comment.body
            );
        }
        let after = match self.status {
            WatchStatus::Following => {
                "The watch continues. Use wake subscriptions to see the remaining links."
            }
            WatchStatus::ChecksPending => {
                "This watch has stopped following links. A pending run check may still wake you here."
            }
            WatchStatus::Ended => "This watch has ended. Nothing more about it will wake you here.",
        };
        format!(
            "{NEWS}GitHub subscription {id}.{NEWS_NOTE}{note}\n[gateway: what GitHub reported:]{}\n[gateway: {after}]",
            self.lines()
        )
    }
}

fn stored_links<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<GithubLink>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored {
        // Saved targets may contain fields from a newer release that the broker must reject on input.
        Single {
            repository: RepoFullName,
            number: GithubNumber,
        },
        Links(Vec<GithubLink>),
    }

    Ok(match Stored::deserialize(deserializer)? {
        Stored::Single { repository, number } => {
            vec![GithubLink::Pull(PullRequestRef { repository, number })]
        }
        Stored::Links(links) => links,
    })
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Ending {
    Closed,
    Expired,
}

#[derive(Clone, Debug, Deserialize)]
struct Targets {
    #[serde(rename = "target", deserialize_with = "stored_links")]
    links: Vec<GithubLink>,
    #[serde(default)]
    news: Vec<Waiting>,
    #[serde(default)]
    admitted: Vec<GithubLink>,
}

fn distinct<'a>(links: impl Iterator<Item = &'a GithubLink>) -> Vec<GithubLink> {
    let mut unique = Vec::new();
    for link in links {
        if !unique.contains(link) {
            unique.push(link.clone());
        }
    }
    unique
}

impl Targets {
    fn news_links(&self) -> impl Iterator<Item = &GithubLink> {
        self.news.iter().flat_map(|event| {
            if event.links.is_empty() {
                &self.links
            } else {
                &event.links
            }
        })
    }

    fn queued_links(&self) -> impl Iterator<Item = &GithubLink> {
        self.news_links().chain(&self.admitted)
    }
}

impl Serialize for Targets {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut row = serializer.serialize_map(None)?;
        // Older gateways authorize every queued event against the single target.
        match self.links.as_slice() {
            [link @ GithubLink::Pull(pr)] if self.queued_links().all(|other| other == link) => {
                row.serialize_entry("target", pr)?;
            }
            links => row.serialize_entry("target", links)?,
        }
        if !self.news.is_empty() {
            row.serialize_entry("news", &self.news)?;
        }
        if !self.admitted.is_empty() {
            row.serialize_entry("admitted", &self.admitted)?;
        }
        row.end()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Subscription {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) comments: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    admitted_writer: Option<Box<Writer>>,
    #[serde(flatten)]
    targets: Targets,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check: Option<Box<RunCheck>>,
    #[serde(skip)]
    lease: Lease,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) conclusions: Vec<GithubWord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) branches: Vec<GitRefName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_heard_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    heard: Vec<Remembered>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) quotes: Vec<PendingQuote>,
    #[serde(default, skip_serializing_if = "zero")]
    omitted: usize,
    #[serde(default, skip_serializing_if = "zero")]
    later_omitted: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended: Option<Ending>,
    #[serde(default, skip_serializing_if = "zero")]
    told: usize,
}

const fn zero(count: &usize) -> bool {
    *count == 0
}

fn same_selection(left: &[GitRefName], right: &[GitRefName]) -> bool {
    fn names(branches: &[GitRefName]) -> std::collections::BTreeSet<&str> {
        branches.iter().map(GitRefName::as_str).collect()
    }
    left == right || names(left) == names(right)
}

impl Subscription {
    pub(crate) fn new(
        links: Vec<GithubLink>,
        conclusions: Vec<GithubWord>,
        branches: Vec<GitRefName>,
        script: Option<String>,
    ) -> Self {
        Self {
            comments: false,
            admitted_writer: None,
            targets: Targets {
                links,
                news: Vec::new(),
                admitted: Vec::new(),
            },
            check: script.map(RunCheck::new),
            lease: Lease::Idle,
            result: None,
            conclusions,
            branches,
            last_heard_ms: None,
            heard: Vec::new(),
            quotes: Vec::new(),
            omitted: 0,
            later_omitted: 0,
            ended: None,
            told: 0,
        }
    }

    pub(crate) fn renew(
        &mut self,
        conclusions: Vec<GithubWord>,
        branches: Vec<GitRefName>,
        script: Option<String>,
        preserve_told: bool,
    ) {
        if !self.comments {
            self.quotes.clear();
        }
        self.conclusions = conclusions;
        let previous = std::mem::replace(&mut self.branches, branches);
        let mut told = if preserve_told {
            self.retained_told()
        } else {
            0
        };
        let mut news = std::mem::take(&mut self.targets.news);
        let before = news.len();
        let mut check = self.check.take();
        let keep = |link: &GithubLink, news: &News, branch: Option<&WorkflowBranch>| match link {
            GithubLink::Workflow { .. } => {
                self.accepts_run(news)
                    && match branch {
                        Some(branch) => self.accepts_branch(&branch.name, branch.is_default),
                        None => same_selection(&previous, &self.branches),
                    }
            }
            GithubLink::Pull(_) | GithubLink::Branch { .. } => self.accepts_run(news),
            GithubLink::Run { .. } => true,
            GithubLink::Issue(_) | GithubLink::Discussion(_) => false,
        };
        news.retain_mut(|event| {
            if told > 0 {
                told -= 1;
                return true;
            }
            if let News::RunFinished(_) = event.news {
                if event.links.is_empty() {
                    event.links.clone_from(&self.targets.links);
                }
                return event.retain_links(keep);
            }
            true
        });
        if let Some(check) = &mut check {
            check.retain_links(keep);
        }
        self.targets.news = news;
        if self.targets.news.len() != before {
            self.after_removal();
        }
        let Some(mut check) = check else {
            self.check = script.map(RunCheck::new);
            return;
        };
        if let Lease::Running = self.lease {
            self.lease = Lease::Superseded;
        }
        if script.as_ref() == Some(&check.script) {
            self.check = Some(check);
            return;
        }
        check.current.append(&mut check.queued);
        let omitted = check.omitted.saturating_add(check.queued_omitted);
        if let Some(script) = script {
            check.script = script;
            check.look = Look::First;
            check.queued = std::mem::take(&mut check.current);
            check.queued_omitted = omitted;
            check.omitted = 0;
            self.check = Some(check);
        } else {
            self.append_runs(check.current, omitted);
        }
    }

    pub(crate) fn check_at(&self) -> Option<SystemTime> {
        let check = self.check.as_ref()?;
        match self.lease {
            Lease::Running | Lease::Superseded => None,
            Lease::Idle if check.current.is_empty() && check.queued.is_empty() => None,
            Lease::Idle => Some(match check.look {
                Look::First => UNIX_EPOCH,
                Look::Again { at_ms } => UNIX_EPOCH + Duration::from_millis(at_ms),
            }),
        }
    }

    pub(crate) fn take_check(&mut self) -> Option<(String, Box<Batch>)> {
        let check = self.check.as_mut()?;
        if check.current.is_empty() {
            check.current = std::mem::take(&mut check.queued);
            check.omitted = std::mem::take(&mut check.queued_omitted);
        }
        self.lease = Lease::Running;
        Some((
            check.script.clone(),
            Box::new(Batch {
                events: check.current.clone(),
                ..Batch::default()
            }),
        ))
    }

    pub(crate) fn release_check(&mut self) -> bool {
        match std::mem::take(&mut self.lease) {
            Lease::Running => true,
            Lease::Superseded | Lease::Idle => false,
        }
    }

    pub(crate) fn finish_check(
        &mut self,
        batch: &Batch,
        verdict: Option<crate::wake::Verdict>,
        now: SystemTime,
    ) {
        use crate::wake::Verdict;
        if !self.release_check() {
            return;
        }
        let Some(check) = self.check.as_mut() else {
            return;
        };
        let mut events = std::mem::take(&mut check.current);
        if events.is_empty() {
            return;
        }
        let omitted = std::mem::take(&mut check.omitted);
        events.retain_mut(|event| {
            let Some(allowed) = batch.events.iter().find(|other| other.news == event.news) else {
                return false;
            };
            event.links.retain(|link| allowed.links.contains(link));
            !event.links.is_empty()
        });
        let look = std::mem::replace(&mut check.look, Look::First);
        if events.is_empty() {
            return;
        }
        self.result = Some(match verdict {
            None => return,
            Some(Verdict::Wait { .. }) => {
                if let Look::First = look {
                    check.current = events;
                    check.omitted = omitted;
                    check.look = Look::Again {
                        at_ms: crate::store::millis(now + Duration::from_secs(60)),
                    };
                }
                return;
            }
            Some(Verdict::Fire { output }) => format!("\n[gateway: the probe printed:]\n{output}"),
            Some(Verdict::Failed { exit, output }) => {
                format!("\n[gateway: the probe exited {}:]\n{output}", exit.get())
            }
        });
        for event in &mut events {
            event.checked = true;
        }
        self.append_runs(events, omitted);
        self.bound();
    }

    fn append_runs(&mut self, events: Vec<Waiting>, omitted: usize) {
        self.targets.news.extend(events);
        self.later_omitted = self.later_omitted.saturating_add(omitted);
    }

    pub(crate) fn has_script(&self) -> bool {
        self.check.is_some()
    }

    pub(crate) fn links(&self) -> &[GithubLink] {
        &self.targets.links
    }

    pub(crate) fn end(&self) -> Option<Ending> {
        self.ended.or_else(|| {
            let last = self.targets.news.last()?;
            if !last.links.is_empty() {
                return None;
            }
            last.news.ending()
        })
    }

    fn accepts_branch(&self, name: &GitRefName, is_default: bool) -> bool {
        if self.branches.is_empty() {
            is_default
        } else {
            self.branches.contains(name)
        }
    }

    fn accepts_run(&self, news: &News) -> bool {
        match news {
            News::RunFinished(run) => {
                self.conclusions.is_empty() || self.conclusions.contains(&run.conclusion)
            }
            News::Comment(_)
            | News::Closed { .. }
            | News::IssueClosed
            | News::DiscussionAnswered
            | News::DiscussionClosed
            | News::Expired => false,
        }
    }

    pub(crate) fn watches_comments(&self, target: (CommentKind, &PullRequestRef)) -> bool {
        self.comment_link(target).is_some()
    }

    fn comment_link(&self, target: (CommentKind, &PullRequestRef)) -> Option<&GithubLink> {
        self.links()
            .iter()
            .find(|link| self.comments && link.comment_target() == Some(target))
    }

    fn remembers(&self, key: Remembered) -> bool {
        self.heard.contains(&key)
            || self
                .quotes
                .iter()
                .any(|q| Remembered::Comment(q.key) == key)
            || self
                .targets
                .news
                .iter()
                .any(|event| event.news.remembered() == Some(key))
    }

    fn remember(&mut self, key: Remembered) {
        if self.heard.len() >= REMEMBERED_EVENTS {
            self.heard.drain(..=self.heard.len() - REMEMBERED_EVENTS);
        }
        self.heard.push(key);
    }

    pub(crate) fn quote(
        &mut self,
        comment: &crate::transport::github::VerifiedComment,
        chat: &crate::store::ConversationKey,
    ) {
        use sha2::{Digest, Sha256};
        let key = Remembered::Comment(comment.key);
        let Some(link) = self.comment_link(comment.target()).cloned() else {
            return;
        };
        if self.remembers(key) {
            return;
        }
        let Some(id) = comment.subject.id_form() else {
            return;
        };
        let digest = Sha256::digest(format!("{chat}/{}", id.id()));
        let speaker = format!(
            "Visitor-{:02x}{:02x}{:02x}{:02x}",
            digest[0], digest[1], digest[2], digest[3]
        );
        self.remember(key);
        self.quotes.push(PendingQuote {
            key: comment.key,
            link,
            speaker,
            body: comment.body.clone(),
        });
        self.bound();
    }

    fn matches(&self, link: &GithubLink, report: &PullRequestReport) -> bool {
        let numbered = |target: &PullRequestRef| {
            target.repository == report.repository && report.numbers.contains(&target.number)
        };
        let run = match &report.news {
            News::Comment(comment) => {
                return self.comments
                    && link.comment_target() == Some((comment.key.kind, &comment.writer.target));
            }
            News::DiscussionAnswered | News::DiscussionClosed => {
                return matches!(link, GithubLink::Discussion(target) if numbered(target));
            }
            News::IssueClosed => {
                return matches!(link, GithubLink::Issue(target) if numbered(target));
            }
            News::Closed { .. } => {
                return matches!(link, GithubLink::Pull(target) | GithubLink::Issue(target) if numbered(target));
            }
            News::Expired => return false,
            News::RunFinished(run) => run,
        };
        let accepted_run = self.accepts_run(&report.news);
        match link {
            GithubLink::Workflow { repository, file } => {
                accepted_run
                    && repository == &report.repository
                    && report.local.as_ref().is_some_and(|local| {
                        local.workflow.as_ref() == Some(file)
                            && self.accepts_branch(&local.branch, local.is_default())
                    })
            }
            GithubLink::Branch { repository, branch } => {
                accepted_run
                    && repository == &report.repository
                    && report
                        .local
                        .as_ref()
                        .is_some_and(|local| &local.branch == branch)
            }
            GithubLink::Pull(target) => accepted_run && numbered(target),
            GithubLink::Issue(_) | GithubLink::Discussion(_) => false,
            GithubLink::Run {
                repository,
                id,
                attempt,
            } => {
                repository == &report.repository
                    && *id == run.run.id
                    && attempt.is_none_or(|n| u64::try_from(run.run.attempt) == Ok(u64::from(n)))
            }
        }
    }

    pub(crate) fn hears(&self, report: &PullRequestReport) -> bool {
        self.end().is_none()
            && !report
                .news
                .remembered()
                .is_some_and(|key| self.remembers(key))
            && self.links().iter().any(|link| self.matches(link, report))
    }

    pub(crate) fn hear(&mut self, report: &PullRequestReport, now_ms: u64) -> Vec<GithubLink> {
        let links = self
            .links()
            .iter()
            .filter(|link| self.matches(link, report))
            .cloned()
            .collect::<Vec<_>>();
        if let Some(key) = report.news.remembered() {
            self.remember(key);
        }
        self.last_heard_ms = Some(now_ms);
        let remain = self
            .links()
            .iter()
            .filter(|link| {
                !links.contains(link)
                    || (report.news.ending().is_none() && !matches!(link, GithubLink::Run { .. }))
            })
            .cloned()
            .collect::<Vec<_>>();
        if remain.is_empty() {
            self.ended = Some(Ending::Closed);
        } else {
            self.targets.links = remain;
        }
        let branch = if links
            .iter()
            .any(|link| matches!(link, GithubLink::Workflow { .. }))
        {
            report.local.as_ref().map(|local| WorkflowBranch {
                name: local.branch.clone(),
                is_default: local.is_default(),
            })
        } else {
            None
        };
        let event = Waiting {
            news: report.news.clone(),
            branch,
            checked: false,
            links: links.clone(),
        };
        match (&mut self.check, &report.news) {
            (Some(check), News::RunFinished(_)) => check.queued.push(event),
            (
                Some(check),
                News::Closed { .. } | News::IssueClosed | News::DiscussionClosed | News::Expired,
            ) => {
                check.retain_links(|link, _, _| !links.contains(link));
                self.targets.news.push(event);
            }
            (Some(_), News::Comment(_) | News::DiscussionAnswered) | (None, _) => {
                self.targets.news.push(event)
            }
        }
        self.bound();
        links
    }

    pub(crate) fn expire(&mut self) {
        self.quotes.clear();
        self.check = None;
        self.ended = Some(Ending::Expired);
        self.targets.news.push(Waiting {
            news: News::Expired,
            branch: None,
            checked: false,
            links: self.targets.links.clone(),
        });
        self.bound();
    }

    pub(crate) fn news_links(&self) -> Vec<GithubLink> {
        distinct(self.targets.news_links().chain(self.check_links()))
    }

    pub(crate) fn queued_links(&self) -> Vec<GithubLink> {
        distinct(self.targets.queued_links().chain(self.check_links()))
    }

    fn check_links(&self) -> impl Iterator<Item = &GithubLink> {
        self.check.iter().flat_map(|check| check.links())
    }

    pub(crate) fn includes(&self, link: &GithubLink) -> bool {
        self.targets.links.contains(link)
            || self
                .targets
                .queued_links()
                .chain(self.check_links())
                .any(|other| other == link)
    }

    pub(crate) fn remove(&mut self, link: &GithubLink) {
        let ended_post = self.end().is_some() && self.has_admitted_links();
        if let Some(check) = &mut self.check {
            check.retain_links(|other, _, _| other != link);
        }
        self.quotes.retain(|quote| &quote.link != link);
        self.targets.links.retain(|other| other != link);
        self.targets.admitted.retain(|other| other != link);
        let mut told = self.retained_told();
        self.targets.news.retain_mut(|event| {
            let was_told = told > 0;
            told = told.saturating_sub(1);
            event.links.retain(|other| other != link);
            if was_told && event.links.is_empty() {
                self.told -= 1;
            }
            !event.links.is_empty()
        });
        self.after_removal();
        if self.targets.links.is_empty() || ended_post {
            self.ended.get_or_insert(Ending::Closed);
            self.targets.links = self.queued_links();
        }
    }

    fn after_removal(&mut self) {
        self.discard_unmatched_result();
        if self.targets.news.is_empty() {
            self.told = 0;
            self.omitted = 0;
            self.later_omitted = 0;
        }
    }

    fn discard_unmatched_result(&mut self) {
        if !self.targets.news.iter().any(|event| event.checked) {
            self.result = None;
        }
    }

    pub(crate) fn bound(&mut self) -> bool {
        let told = self.retained_told();
        let news = &mut self.targets.news;
        let mut total = news.len() + self.quotes.len();
        if let Some(check) = &self.check {
            total += check.current.len() + check.queued.len();
        }
        let excess = total.saturating_sub(WAITING_NEWS);
        if excess == 0 {
            return false;
        }
        let ready = news.iter().rposition(|event| event.checked);
        let passive = excess.min(self.quotes.len());
        self.quotes.drain(..passive);
        self.later_omitted = self.later_omitted.saturating_add(passive);
        let mut remaining = excess - passive;
        let mut index = 0;
        news.retain(|event| {
            let keep = remaining == 0
                || Some(index) == ready
                || event.news.ending().is_some()
                || (index < told && event.news.writer().is_some());
            if !keep {
                remaining -= 1;
                if index < told {
                    self.omitted = self.omitted.saturating_add(1);
                } else {
                    self.later_omitted = self.later_omitted.saturating_add(1);
                }
            }
            index += 1;
            keep
        });
        if let Some(check) = &mut self.check {
            let current = remaining.min(check.current.len().saturating_sub(1));
            let queued = (remaining - current).min(check.queued.len().saturating_sub(1));
            check.current.drain(..current);
            check.omitted = check.omitted.saturating_add(current);
            check.queued.drain(..queued);
            check.queued_omitted = check.queued_omitted.saturating_add(queued);
            remaining -= current + queued;
        }
        news.drain(..remaining);
        self.omitted = self.omitted.saturating_add(remaining);
        self.discard_unmatched_result();
        true
    }

    pub(crate) fn finished(&self) -> bool {
        self.end().is_some() && !self.has_waiting()
    }

    pub(crate) fn has_waiting(&self) -> bool {
        self.has_news() || self.has_pending_check()
    }

    fn has_pending_check(&self) -> bool {
        self.check_links().next().is_some()
    }

    pub(crate) fn has_news(&self) -> bool {
        !self.targets.news.is_empty()
    }

    fn collect_omissions(&mut self) {
        self.omitted = self
            .omitted
            .saturating_add(std::mem::take(&mut self.later_omitted));
    }

    fn leading(&self) -> &[Waiting] {
        let news = &self.targets.news;
        match news.iter().position(|event| event.news.writer().is_some()) {
            Some(0) => &news[..1],
            Some(index) => &news[..index],
            None => news,
        }
    }

    pub(crate) fn told_leading(&mut self) {
        self.collect_omissions();
        self.told = self.omitted.saturating_add(self.leading().len());
    }

    fn retained_told(&self) -> usize {
        self.told
            .saturating_sub(self.omitted)
            .min(self.targets.news.len())
    }

    pub(crate) fn has_admitted_links(&self) -> bool {
        !self.targets.admitted.is_empty()
    }

    pub(crate) fn admit(&mut self, links: &[GithubLink]) {
        let admitted = links
            .iter()
            .filter(|link| self.includes(link))
            .cloned()
            .collect();
        let writer = self
            .targets
            .news
            .first()
            .filter(|_| self.retained_told() > 0)
            .and_then(|event| event.news.writer())
            .cloned()
            .map(Box::new);
        self.settle_told();
        self.admitted_writer = writer;
        self.targets.admitted = admitted;
    }

    pub(crate) fn clear_admitted(&mut self) {
        self.targets.admitted.clear();
        self.admitted_writer = None;
    }

    pub(crate) fn settle_told(&mut self) {
        self.clear_admitted();
        let retained = self.retained_told();
        let told = std::mem::take(&mut self.told);
        self.omitted = self.omitted.saturating_sub(told);
        self.collect_omissions();
        self.ended = self.end();
        for event in self.targets.news.drain(..retained) {
            if event.news.ending().is_some() {
                self.quotes.retain(|q| !event.links.contains(&q.link));
            }
        }
        self.discard_unmatched_result();
    }

    fn batch(&self, events: &[Waiting], earlier: usize) -> Box<Batch> {
        let mut events = events.to_vec();
        for event in &mut events {
            if event.links.is_empty() {
                event.links.clone_from(&self.targets.links);
            }
        }
        let fallback = if events.is_empty() {
            if self.has_admitted_links() {
                self.targets.admitted.clone()
            } else {
                self.targets.links.clone()
            }
        } else {
            Vec::new()
        };
        Box::new(Batch {
            admitted_writer: self.admitted_writer.clone(),
            events,
            earlier,
            status: match self.end() {
                None => WatchStatus::Following,
                Some(_) if self.has_pending_check() => WatchStatus::ChecksPending,
                Some(_) => WatchStatus::Ended,
            },
            fallback,
            result: self.result.clone(),
        })
    }

    pub(crate) fn batch_for_turn(&self) -> Box<Batch> {
        self.batch(
            &self.targets.news[..self.retained_told()],
            self.omitted.min(self.told),
        )
    }

    pub(crate) fn leading_batch(&self) -> Box<Batch> {
        self.batch(
            self.leading(),
            self.omitted.saturating_add(self.later_omitted),
        )
    }
}
