use std::collections::BTreeSet;

use dekopon_core::{CapabilityId, SecretDrn, SecretSinkKind};

pub(crate) struct SecretView<'a> {
    pub(crate) drn: &'a SecretDrn,
    pub(crate) capabilities: &'a [&'a CapabilityId],
    pub(crate) sinks: BTreeSet<SecretSinkKind>,
    pub(crate) bytes: &'a [u8],
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Finding {
    Unusable(String),
    Warning(String),
}

type Lint = fn(&SecretView<'_>) -> Option<Finding>;

const LINTS: &[Lint] = &[injection_refused, fine_grained_pat_checks];

pub(crate) fn run<'a>(view: &'a SecretView<'a>) -> impl Iterator<Item = Finding> + 'a {
    LINTS.iter().filter_map(move |lint| lint(view))
}

fn injection_refused(view: &SecretView<'_>) -> Option<Finding> {
    let reasons: BTreeSet<_> = view
        .sinks
        .iter()
        .filter_map(|sink| dekopon_broker::check_secret(*sink, view.bytes).err())
        .map(|error| error.to_string())
        .collect();
    (!reasons.is_empty())
        .then(|| Finding::Unusable(reasons.into_iter().collect::<Vec<_>>().join("; ")))
}

fn fine_grained_pat_checks(view: &SecretView<'_>) -> Option<Finding> {
    let capability = view.capabilities.iter().find(|capability| {
        matches!(
            capability.as_str(),
            "gh.pull-request.status" | "gh.run.read"
        )
    })?;
    view.bytes.starts_with(b"github_pat_").then(|| {
        Finding::Warning(format!(
            "{} is a fine-grained PAT; {capability} needs Checks: Read (GitHub App only), expect 403s",
            view.drn
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lint(capability: &str, bytes: &[u8]) -> Vec<Finding> {
        let drn: SecretDrn = "drn:secret:github/pat".parse().unwrap();
        let capability: CapabilityId = capability.parse().unwrap();
        let capabilities = [&capability];
        let view = SecretView {
            drn: &drn,
            capabilities: &capabilities,
            sinks: [SecretSinkKind::HttpBearer].into(),
            bytes,
        };
        run(&view).collect()
    }

    #[test]
    fn fine_grained_pat_bound_to_checks_warns() {
        assert_eq!(
            lint("gh.pull-request.status", b"github_pat_secretvalue"),
            [Finding::Warning(
                "drn:secret:github/pat is a fine-grained PAT; gh.pull-request.status needs Checks: Read (GitHub App only), expect 403s"
                    .to_owned()
            )]
        );
        assert_eq!(lint("gh.run.read", b"github_pat_fixturevalue").len(), 1);
    }

    #[test]
    fn a_header_key_is_checked_by_the_rule_its_call_applies() {
        let drn: SecretDrn = "drn:secret:search/key".parse().unwrap();
        let findings = |bytes| {
            run(&SecretView {
                drn: &drn,
                capabilities: &[],
                sinks: [SecretSinkKind::HttpHeader].into(),
                bytes,
            })
            .collect::<Vec<_>>()
        };
        assert!(matches!(findings(b"too-short")[..], [Finding::Unusable(_)]));
        assert!(findings(b"fixture-header-key").is_empty());
    }

    #[test]
    fn classic_pat_or_other_capability_is_quiet() {
        assert!(lint("gh.pull-request.status", b"ghp_fixturesecretvalue").is_empty());
        assert!(lint("gh.repo.read", b"github_pat_fixturevalue").is_empty());
    }
}
