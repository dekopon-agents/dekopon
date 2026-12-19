use cedar_policy::RestrictedExpression;
use serde_json::Value;
use std::borrow::Cow;

const MAX_OWNER_BYTES: usize = 39;
const MAX_REPO_BYTES: usize = 100;

pub(super) struct GithubTarget {
    owner: String,
    repo: Option<String>,
}

impl GithubTarget {
    pub(super) fn named_by(
        method: &str,
        host: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Option<Self> {
        let decoded: Vec<Cow<'_, str>> = path
            .strip_prefix('/')?
            .split('/')
            .map(|segment| percent_encoding::percent_decode_str(segment).decode_utf8_lossy())
            .collect();
        let segments: Vec<&str> = decoded.iter().map(AsRef::as_ref).collect();
        match (host, segments.as_slice()) {
            ("api.github.com", ["repos", owner, repo, ..]) => Self::new(owner, Some(repo)),
            ("api.github.com", ["orgs" | "users", owner, ..])
            | ("github.com", ["orgs", owner, ..] | [owner] | [owner, ""]) => Self::new(owner, None),
            ("api.github.com", ["graphql"]) if method == "POST" => Self::from_variables(body?),
            ("github.com", [owner, repo, ..]) => {
                Self::new(owner, Some(repo.strip_suffix(".git").unwrap_or(repo)))
            }
            _ => None,
        }
    }

    pub(super) fn into_fields(self) -> impl Iterator<Item = (String, RestrictedExpression)> {
        [("owner", Some(self.owner)), ("repo", self.repo)]
            .into_iter()
            .filter_map(|(field, name)| {
                Some((field.to_owned(), RestrictedExpression::new_string(name?)))
            })
    }

    fn from_variables(body: &Value) -> Option<Self> {
        let variables = body.get("variables")?;
        let owner = variables.get("owner")?.as_str()?;
        let repo = match (variables.get("repo"), variables.get("name")) {
            (None, None) => None,
            (Some(repo), None) | (None, Some(repo)) => Some(repo.as_str()?),
            (Some(repo), Some(name)) => {
                let repo = repo.as_str()?;
                if !repo.eq_ignore_ascii_case(name.as_str()?) {
                    return None;
                }
                Some(repo)
            }
        };
        Self::new(owner, repo)
    }

    fn new(owner: &str, repo: Option<&str>) -> Option<Self> {
        let owner = folded(owner, MAX_OWNER_BYTES, b"-")?;
        let repo = match repo {
            Some(repo) => Some(folded(repo, MAX_REPO_BYTES, b"-._")?),
            None => None,
        };
        Some(Self { owner, repo })
    }
}

fn folded(name: &str, max_bytes: usize, punctuation: &[u8]) -> Option<String> {
    let valid = (1..=max_bytes).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || punctuation.contains(&byte));
    valid.then(|| name.to_ascii_lowercase())
}
