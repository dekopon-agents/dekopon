use std::collections::BTreeSet;

use dekopon_broker::{AttestorGrant, Broker, ChatPartition};
use dekopon_core::{AttestedSubject, Subject, SubjectError, SubjectKind, github::GithubId};
use dekopon_gatewayd::ResolvedRoute;

use super::Pairing;

pub(super) struct Repositories {
    names: BTreeSet<Subject>,
    ids: BTreeSet<Subject>,
    mapped: BTreeSet<Subject>,
}

impl Repositories {
    pub(super) fn new(
        route: &ResolvedRoute,
        broker: &Broker,
        grant: &AttestorGrant,
        chats: &ChatPartition,
        unused: &str,
    ) -> Result<Self, SubjectError> {
        let mut names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut mapped = BTreeSet::new();
        for (subject, _) in broker.subjects() {
            if subject.kind() == SubjectKind::GithubRepo {
                names.insert(subject.clone());
            } else if subject.kind() == SubjectKind::GithubRepoId {
                ids.insert(subject.clone());
            } else {
                continue;
            }
            mapped.insert(subject.clone());
        }
        let selector = &route.conversation;
        for chat in selector.ids.iter().flatten().chain(&chats.ids) {
            if let Some((owner, repo)) = chat.split_once('.')
                && SubjectKind::GithubRepo.admits_tenant(owner)
                && SubjectKind::GithubRepo.admits_id(repo)
            {
                names.insert(Subject::github_repo(owner, repo)?);
            }
        }
        let owner = selector.container.as_deref().unwrap_or(unused);
        for scope in grant.namespaces.iter().flatten() {
            let kinds = scope.kinds();
            if kinds.contains(&SubjectKind::GithubRepo) {
                names.insert(Subject::github_repo(
                    scope.tenant().unwrap_or(owner),
                    scope.id().unwrap_or(unused),
                )?);
            }
            if kinds.contains(&SubjectKind::GithubRepoId) {
                ids.insert(repo_id(scope.id().unwrap_or(unused))?);
            }
        }
        if grant.namespaces.is_none() {
            names.insert(Subject::github_repo(owner, unused)?);
            ids.insert(repo_id(unused)?);
        }
        ids.retain(|id| {
            id.id()
                .parse::<u64>()
                .is_ok_and(|number| GithubId::new(number).is_ok())
                && grant.covers(id)
        });
        names.retain(|name| {
            grant.covers(name)
                && selector
                    .container
                    .as_deref()
                    .is_none_or(|owner| name.tenant() == Some(owner))
                && selector.ids.as_ref().is_none_or(|ids| {
                    ids.iter().any(|chat| {
                        chat.split_once('.').is_some_and(|(owner, repo)| {
                            name.tenant() == Some(owner) && name.id() == repo
                        })
                    })
                })
        });
        Ok(Self { names, ids, mapped })
    }

    pub(super) fn pairs(&self) -> impl Iterator<Item = Result<AttestedSubject, SubjectError>> {
        self.names.iter().flat_map(move |name| {
            self.ids
                .iter()
                .filter(move |id| self.mapped.contains(name) || self.mapped.contains(id))
                .map(move |id| AttestedSubject::paired(name.clone(), id.clone()))
        })
    }

    pub(super) fn pairing(&self, pair: &AttestedSubject, unused: &str) -> Pairing {
        if self.ids.len() > 1
            || self.names.len() > 1
            || pair.name().tenant() == Some(unused)
            || pair.forms().any(|form| form.id() == unused)
        {
            Pairing::Unknown
        } else {
            Pairing::Known
        }
    }
}

fn repo_id(id: &str) -> Result<Subject, SubjectError> {
    Subject::new(SubjectKind::GithubRepoId, "", id)
}
