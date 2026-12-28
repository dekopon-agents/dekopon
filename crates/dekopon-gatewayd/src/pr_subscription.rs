use dekopon_agent::wake::WakeId;
use dekopon_core::github::{GithubId, GithubNumber, GithubWord, PullRequestRef, RepoFullName, Sha};
use serde::{Deserialize, Serialize};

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
    Expired,
}

impl News {
    const fn ending(&self) -> Option<Ending> {
        match self {
            Self::RunFinished(_) => None,
            Self::Closed { .. } => Some(Ending::Closed),
            Self::Expired => Some(Ending::Expired),
        }
    }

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
            Self::Expired => "Time ran out, so you no longer follow it.".to_owned(),
        }
    }
}

pub(crate) struct PullRequestReport {
    pub(crate) repository: RepoFullName,
    pub(crate) numbers: Vec<GithubNumber>,
    pub(crate) news: News,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Words {
    pub(crate) text: String,
    pub(crate) notice: String,
}

// Saved targets may contain fields from a newer release that the broker must reject on input.
#[derive(Deserialize)]
#[serde(remote = "PullRequestRef")]
struct StoredPullRequest {
    repository: RepoFullName,
    number: GithubNumber,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Ending {
    Closed,
    Expired,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Subscription {
    #[serde(deserialize_with = "StoredPullRequest::deserialize")]
    pub(crate) target: PullRequestRef,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    heard: Vec<RunAttempt>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    news: Vec<News>,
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
    pub(crate) const fn new(target: PullRequestRef) -> Self {
        Self {
            target,
            heard: Vec::new(),
            news: Vec::new(),
            omitted: 0,
            ended: None,
            told: 0,
        }
    }

    pub(crate) fn end(&self) -> Option<Ending> {
        self.ended.or_else(|| self.news.last()?.ending())
    }

    pub(crate) fn hears(&self, report: &PullRequestReport) -> bool {
        self.end().is_none()
            && self.target.repository == report.repository
            && report.numbers.contains(&self.target.number)
            && match &report.news {
                News::RunFinished(finished) => !self.heard.contains(&finished.run),
                News::Closed { .. } | News::Expired => true,
            }
    }

    pub(crate) fn hear(&mut self, news: News) {
        if let News::RunFinished(finished) = &news {
            self.heard.push(finished.run);
            let forgotten = self.heard.len().saturating_sub(REMEMBERED_RUNS);
            self.heard.drain(..forgotten);
        }
        self.news.push(news);
        self.bound();
    }

    pub(crate) fn bound(&mut self) -> bool {
        let dropped = self.news.len().saturating_sub(WAITING_NEWS);
        self.news.drain(..dropped);
        self.omitted = self.omitted.saturating_add(dropped);
        dropped > 0
    }

    pub(crate) fn has_news(&self) -> bool {
        !self.news.is_empty()
    }

    pub(crate) fn told_all(&mut self) {
        self.told = self.omitted.saturating_add(self.news.len());
    }

    fn retained_told(&self) -> usize {
        self.told.saturating_sub(self.omitted).min(self.news.len())
    }

    pub(crate) fn settle_told(&mut self) {
        let retained = self.retained_told();
        let told = std::mem::take(&mut self.told);
        self.omitted = self.omitted.saturating_sub(told);
        if let Some(last) = self.news.drain(..retained).next_back() {
            self.ended = last.ending();
        }
    }

    fn lines(news: &[News], earlier: usize) -> String {
        let mut lines = String::new();
        if earlier > 0 {
            lines.push_str(&format!("\n- {earlier} earlier runs also finished"));
        }
        for event in news {
            lines.push_str("\n- ");
            lines.push_str(&event.line());
        }
        lines
    }

    pub(crate) fn notice(&self, note: &str) -> String {
        format!(
            "{note}\n\n{}:{}",
            self.target,
            Self::lines(&self.news, self.omitted)
        )
    }

    pub(crate) fn told_words(&self, id: WakeId, note: &str) -> Words {
        self.describe(
            id,
            note,
            &self.news[..self.retained_told()],
            self.omitted.min(self.told),
        )
    }

    pub(crate) fn words(&self, id: WakeId, note: &str) -> Words {
        self.describe(id, note, &self.news, self.omitted)
    }

    fn describe(&self, id: WakeId, note: &str, news: &[News], earlier: usize) -> Words {
        let PullRequestRef { repository, number } = &self.target;
        let lines = Self::lines(news, earlier);
        let after = match news.last().and_then(News::ending) {
            Some(_) => "Nothing more about it will wake you here.".to_owned(),
            None => format!(
                "Other runs on this commit may still be going: `gh pr checks {number} -R {repository}` shows them all. You still follow it as subscription {id} and will wake for the next one, so if the note needs them all, call decline_chat_reply until the last."
            ),
        };
        Words {
            text: format!(
                "{NEWS}{}, which you follow. Your note from then:]\n{note}\n[gateway: what GitHub reported:]{lines}\n[gateway: {after}]",
                self.target
            ),
            notice: note.to_owned(),
        }
    }
}
