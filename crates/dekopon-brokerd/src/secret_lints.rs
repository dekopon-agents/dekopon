use dekopon_core::{CapabilityId, SecretDrn};

pub(crate) struct SecretView<'a> {
    pub(crate) drn: &'a SecretDrn,
    pub(crate) capabilities: &'a [&'a CapabilityId],
    pub(crate) bytes: &'a [u8],
}

type Lint = fn(&SecretView<'_>) -> Option<String>;

const LINTS: &[Lint] = &[fine_grained_pat_checks];

pub(crate) fn run<'a>(view: &'a SecretView<'a>) -> impl Iterator<Item = String> + 'a {
    LINTS.iter().filter_map(move |lint| lint(view))
}

fn fine_grained_pat_checks(view: &SecretView<'_>) -> Option<String> {
    let capability = view.capabilities.iter().find(|capability| {
        matches!(
            capability.as_str(),
            "gh.pull-request.status" | "gh.run.read"
        )
    })?;
    view.bytes.starts_with(b"github_pat_").then(|| {
        format!(
            "{} is a fine-grained PAT; {capability} needs Checks: Read (GitHub App only), expect 403s",
            view.drn
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lint(capability: &str, bytes: &[u8]) -> Vec<String> {
        let drn: SecretDrn = "drn:secret:github/pat".parse().unwrap();
        let capability: CapabilityId = capability.parse().unwrap();
        let capabilities = [&capability];
        let view = SecretView {
            drn: &drn,
            capabilities: &capabilities,
            bytes,
        };
        run(&view).collect()
    }

    #[test]
    fn fine_grained_pat_bound_to_checks_warns() {
        assert_eq!(
            lint("gh.pull-request.status", b"github_pat_secretvalue"),
            [
                "drn:secret:github/pat is a fine-grained PAT; gh.pull-request.status needs Checks: Read (GitHub App only), expect 403s"
            ]
        );
        assert_eq!(lint("gh.run.read", b"github_pat_x").len(), 1);
    }

    #[test]
    fn classic_pat_or_other_capability_is_quiet() {
        assert!(lint("gh.pull-request.status", b"ghp_x").is_empty());
        assert!(lint("gh.repo.read", b"github_pat_x").is_empty());
    }
}
