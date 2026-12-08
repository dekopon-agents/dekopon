use dekopon_core::github::{GithubNumber, RepoFullName};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PullRequestLinkTarget {
    pub(crate) repository: RepoFullName,
    pub(crate) number: GithubNumber,
}

impl PullRequestLinkTarget {
    pub(crate) fn coordinates(&self) -> (&str, &str) {
        self.repository.as_str().split_once('/').unwrap_or_default()
    }
}
