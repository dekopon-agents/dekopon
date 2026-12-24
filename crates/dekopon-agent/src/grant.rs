use std::sync::Arc;

use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, VmSession};
use dekopon_model_token_governor::{
    Admission, Call, Metering, ModelUsage, NotAdmitted, Outcome, Refusal, Tokens, Unsaved, Via,
};
use thiserror::Error;

const MAX_OPEN_GRANTS: usize = 4;
const GRANT_BACKEND: &str = "vm-grant";

pub struct SessionGrants {
    metering: Arc<Metering>,
    agent: AgentId,
    open: Mutex<Vec<(VmSession, Admission)>>,
}

#[derive(Debug, Error)]
pub enum GrantRefusal {
    #[error("the agent's model budget cannot cover this grant")]
    Budget(Refusal),
    #[error(transparent)]
    Unsaved(Unsaved),
    #[error("this turn already holds its maximum of open grants")]
    Full,
}

impl SessionGrants {
    #[must_use]
    pub fn new(metering: Arc<Metering>, agent: AgentId) -> Self {
        Self {
            metering,
            agent,
            open: Mutex::new("grants.open", Vec::with_capacity(MAX_OPEN_GRANTS)),
        }
    }

    pub fn carve(
        &self,
        session: VmSession,
        model: &str,
        estimate: Tokens,
    ) -> Result<(), GrantRefusal> {
        let mut open = self.open.lock();
        if open.iter().any(|(open, _)| *open == session) {
            return Ok(());
        }
        if open.len() >= MAX_OPEN_GRANTS {
            return Err(GrantRefusal::Full);
        }
        let admission = self
            .metering
            .admit_up_to(
                Call {
                    agent: self.agent.clone(),
                    model: model.to_owned(),
                    backend: GRANT_BACKEND,
                    effort: None,
                    via: Via::Proxy {
                        session: Some(session),
                    },
                },
                estimate,
            )
            .map_err(|error| match error {
                NotAdmitted::OverBudget(refusal) => GrantRefusal::Budget(refusal),
                NotAdmitted::Unsaved(unsaved) => GrantRefusal::Unsaved(unsaved),
            })?;
        open.push((session, admission));
        Ok(())
    }

    pub fn tally(&self, session: &VmSession, spent: Tokens) {
        let Some(admission) = self.take(session) else {
            return;
        };
        admission.observe_usage(ModelUsage {
            input_tokens: Some(spent.0),
            output_tokens: Some(0),
            ..ModelUsage::default()
        });
        admission.settle(Outcome::Succeeded);
    }

    pub fn release(&self, session: &VmSession) {
        if let Some(admission) = self.take(session) {
            Self::unreturned(admission);
        }
    }

    pub fn release_all(&self) {
        let open = std::mem::take(&mut *self.open.lock());
        for (_, admission) in open {
            Self::unreturned(admission);
        }
    }

    fn take(&self, session: &VmSession) -> Option<Admission> {
        let mut open = self.open.lock();
        let index = open.iter().position(|(open, _)| open == session)?;
        Some(open.swap_remove(index).1)
    }

    fn unreturned(admission: Admission) {
        admission.settle_with_kind(Outcome::Failed, "grant_unreturned");
    }
}

impl Drop for SessionGrants {
    fn drop(&mut self) {
        self.release_all();
    }
}
