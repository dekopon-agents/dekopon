use dekopon_agent::wake::WakeId;
use dekopon_core::github::{
    GitRefName, GithubId, GithubLink, GithubNumber, GithubWord, PullRequestRef, RepoFullName, Sha,
    WorkflowFile,
};
use serde::{Deserialize, Serialize, Serializer, ser::SerializeMap as _};

const REMEMBERED_RUNS: usize = 256;
const WAITING_NEWS: usize = 32;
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
    RunFinished(FinishedRun),
    Closed { merged: bool },
    IssueClosed,
    Expired,
}

impl News {
    fn line(&self) -> String {
        match self {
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
            Self::IssueClosed => "It was closed, so you no longer follow it.".to_owned(),
            Self::Expired => "Time ran out, so you no longer follow it.".to_owned(),
        }
    }
}

pub(crate) struct LocalRun {
    pub(crate) branch: GitRefName,
    pub(crate) default_branch: Option<GitRefName>,
    pub(crate) workflow: Option<WorkflowFile>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    links: Vec<GithubLink>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Batch {
    events: Vec<Waiting>,
    earlier: usize,
    ended: bool,
    fallback: Vec<GithubLink>,
}

impl Batch {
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
        lines
    }

    pub(crate) fn text(&self, id: WakeId, note: &str) -> String {
        let after = if self.ended {
            "This watch has ended. Nothing more about it will wake you here."
        } else {
            "The watch continues. Use wake subscriptions to see the remaining links."
        };
        format!(
            "{NEWS}GitHub subscription {id}. Your note from then:]\n{note}\n[gateway: what GitHub reported:]{}\n[gateway: {after}]",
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
    #[serde(flatten)]
    targets: Targets,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) conclusions: Vec<GithubWord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) branches: Vec<GitRefName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_heard_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    heard: Vec<RunAttempt>,
    #[serde(default, skip_serializing_if = "zero")]
    omitted: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ended: Option<Ending>,
    #[serde(default, skip_serializing_if = "zero")]
    told: usize,
}

const fn zero(count: &usize) -> bool {
    *count == 0
}

impl Subscription {
    pub(crate) const fn new(
        links: Vec<GithubLink>,
        conclusions: Vec<GithubWord>,
        branches: Vec<GitRefName>,
    ) -> Self {
        Self {
            targets: Targets {
                links,
                news: Vec::new(),
                admitted: Vec::new(),
            },
            conclusions,
            branches,
            last_heard_ms: None,
            heard: Vec::new(),
            omitted: 0,
            ended: None,
            told: 0,
        }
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
            match last.news {
                News::Closed { .. } | News::IssueClosed => Some(Ending::Closed),
                News::Expired => Some(Ending::Expired),
                News::RunFinished(_) => None,
            }
        })
    }

    fn matches(&self, link: &GithubLink, report: &PullRequestReport) -> bool {
        let accepted_run = match &report.news {
            News::RunFinished(run) => {
                self.conclusions.is_empty() || self.conclusions.contains(&run.conclusion)
            }
            News::Closed { .. } | News::IssueClosed | News::Expired => false,
        };
        match link {
            GithubLink::Workflow { repository, file } => {
                accepted_run
                    && repository == &report.repository
                    && report.local.as_ref().is_some_and(|local| {
                        local.workflow.as_ref() == Some(file)
                            && if self.branches.is_empty() {
                                local.default_branch.as_ref() == Some(&local.branch)
                            } else {
                                self.branches.contains(&local.branch)
                            }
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
            GithubLink::Pull(target) => {
                target.repository == report.repository
                    && report.numbers.contains(&target.number)
                    && match report.news {
                        News::RunFinished(_) => accepted_run,
                        News::Closed { .. } => true,
                        News::IssueClosed | News::Expired => false,
                    }
            }
            GithubLink::Issue(target) => {
                target.repository == report.repository
                    && report.numbers.contains(&target.number)
                    && matches!(report.news, News::Closed { .. } | News::IssueClosed)
            }
            GithubLink::Run {
                repository,
                id,
                attempt,
            } => match &report.news {
                News::RunFinished(run) => {
                    repository == &report.repository
                        && *id == run.run.id
                        && attempt
                            .is_none_or(|n| u64::try_from(run.run.attempt) == Ok(u64::from(n)))
                }
                News::Closed { .. } | News::IssueClosed | News::Expired => false,
            },
            GithubLink::Discussion(_) => false,
        }
    }

    pub(crate) fn hears(&self, report: &PullRequestReport) -> bool {
        self.end().is_none()
            && !matches!(&report.news, News::RunFinished(finished) if self.heard.contains(&finished.run))
            && self.links().iter().any(|link| self.matches(link, report))
    }

    pub(crate) fn hear(&mut self, report: &PullRequestReport, now_ms: u64) -> Vec<GithubLink> {
        let links = self
            .links()
            .iter()
            .filter(|link| self.matches(link, report))
            .cloned()
            .collect::<Vec<_>>();
        if let News::RunFinished(finished) = &report.news {
            self.heard.push(finished.run);
            let forgotten = self.heard.len().saturating_sub(REMEMBERED_RUNS);
            self.heard.drain(..forgotten);
        }
        self.last_heard_ms = Some(now_ms);
        let remain = self
            .links()
            .iter()
            .filter(|link| {
                !links.contains(link)
                    || match link {
                        GithubLink::Workflow { .. } | GithubLink::Branch { .. } => true,
                        GithubLink::Pull(_) => match report.news {
                            News::RunFinished(_) => true,
                            News::Closed { .. } | News::IssueClosed | News::Expired => false,
                        },
                        GithubLink::Run { .. }
                        | GithubLink::Issue(_)
                        | GithubLink::Discussion(_) => false,
                    }
            })
            .cloned()
            .collect::<Vec<_>>();
        if remain.is_empty() {
            self.ended = Some(Ending::Closed);
        } else {
            self.targets.links = remain;
        }
        self.targets.news.push(Waiting {
            news: report.news.clone(),
            links: links.clone(),
        });
        self.bound();
        links
    }

    pub(crate) fn expire(&mut self) {
        self.ended = Some(Ending::Expired);
        self.targets.news.push(Waiting {
            news: News::Expired,
            links: self.targets.links.clone(),
        });
        self.bound();
    }

    pub(crate) fn news_links(&self) -> Vec<GithubLink> {
        distinct(self.targets.news_links())
    }

    pub(crate) fn queued_links(&self) -> Vec<GithubLink> {
        distinct(self.targets.queued_links())
    }

    pub(crate) fn includes(&self, link: &GithubLink) -> bool {
        self.targets.links.contains(link) || self.targets.queued_links().any(|other| other == link)
    }

    pub(crate) fn remove(&mut self, link: &GithubLink) {
        let ended_post = self.end().is_some() && self.has_admitted_links();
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
        if self.targets.news.is_empty() {
            self.told = 0;
            self.omitted = 0;
        }
        if self.targets.links.is_empty() || ended_post {
            self.ended.get_or_insert(Ending::Closed);
            self.targets.links = self.queued_links();
        }
    }

    pub(crate) fn bound(&mut self) -> bool {
        let dropped = self.targets.news.len().saturating_sub(WAITING_NEWS);
        self.targets.news.drain(..dropped);
        self.omitted = self.omitted.saturating_add(dropped);
        dropped > 0
    }

    pub(crate) fn has_news(&self) -> bool {
        !self.targets.news.is_empty()
    }

    pub(crate) fn told_all(&mut self) {
        self.told = self.omitted.saturating_add(self.targets.news.len());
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
        self.settle_told();
        self.targets.admitted = admitted;
    }

    pub(crate) fn clear_admitted(&mut self) {
        self.targets.admitted.clear();
    }

    pub(crate) fn settle_told(&mut self) {
        self.clear_admitted();
        let retained = self.retained_told();
        let told = std::mem::take(&mut self.told);
        self.omitted = self.omitted.saturating_sub(told);
        self.ended = self.end();
        self.targets.news.drain(..retained);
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
            events,
            earlier,
            ended: self.end().is_some(),
            fallback,
        })
    }

    pub(crate) fn batch_for_turn(&self) -> Box<Batch> {
        self.batch(
            &self.targets.news[..self.retained_told()],
            self.omitted.min(self.told),
        )
    }

    pub(crate) fn all(&self) -> Box<Batch> {
        self.batch(&self.targets.news, self.omitted)
    }
}
