use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use dekopon_agent::{
    BrokerLeg,
    arrival::Speaker,
    meta::EffectiveCapabilityView,
    prompt::FailedRequest,
    receipt::{ReadReceipt, Sent},
};
use dekopon_broker_protocol::Attestation;
use dekopon_concurrency::Mutex;
use dekopon_core::{CapabilityId, Effort, PrincipalId};
use dekopon_model::model::ModelMessage;
use dekopon_shell::CapabilityInvoker as _;

use super::{AnswerBy, ChildRefusal, ParentCall, Task, failed, prompt};
use crate::metering::measure;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct HelperId(pub(crate) u64);

impl fmt::Display for HelperId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s{}", self.0)
    }
}

pub(crate) enum Assignment {
    Start(Task, String),
    Continue(Arc<Spawn>, String, Option<Sent>),
}

#[derive(Clone)]
pub(crate) struct Spawn {
    pub(crate) model: String,
    pub(crate) body: Arc<str>,
    id: HelperId,
    pub(super) effort: Option<Effort>,
    pub(super) cache_key: String,
}

#[derive(PartialEq, serde::Serialize)]
struct Rights {
    capabilities: Vec<EffectiveCapabilityView>,
    space: Option<Vec<CapabilityId>>,
}

impl Rights {
    fn of(leg: &BrokerLeg) -> Self {
        Self {
            capabilities: leg.effective_capabilities(),
            space: leg.space_grants().map(<[_]>::to_vec),
        }
    }
}

pub(super) struct Attempt {
    pub(super) prompt: String,
    pub(super) receipt: Option<ReadReceipt>,
    pub(super) spawn: Spawn,
    pub(super) checkpoint: Option<FailedRequest>,
    pub(super) charge: Option<Charge>,
}

impl Assignment {
    pub(super) fn open(
        self,
        model: &str,
        leg: &BrokerLeg,
        answers: AnswerBy,
        failures: &Failures,
    ) -> Result<Attempt, ChildRefusal> {
        match self {
            Self::Start(task, body) => Ok(Attempt {
                spawn: Spawn {
                    model: model.to_owned(),
                    id: HelperId(getrandom::u64().map_err(failed)?.max(1)),
                    body: body.into(),
                    effort: task.effort,
                    cache_key: crate::cache_key::for_subagent().map_err(failed)?,
                },
                prompt: prompt(task, answers),
                receipt: None,
                checkpoint: None,
                charge: None,
            }),
            Self::Continue(spawn, direction, sent) => {
                let saved = failures.take(&spawn).ok_or(ChildRefusal::Unavailable)?;
                if saved.rights != Rights::of(leg)
                    || leg.participant().map(|user| &user.principal) != Some(&saved.principal)
                    || !leg.is_granted(dekopon_broker_protocol::gateway_control::MESSAGE_CAPABILITY)
                {
                    return Err(ChildRefusal::AccessChanged);
                }
                Ok(Attempt {
                    spawn: (*spawn).clone(),
                    prompt: Speaker::ParentAgent(answers).render(&direction),
                    receipt: sent.map(|sent| ReadReceipt::accepted(sent, tracing::Span::current())),
                    checkpoint: Some(saved.request),
                    charge: Some(saved.charge),
                })
            }
        }
    }
}

pub(crate) struct Saved {
    spawn: Arc<Spawn>,
    request: FailedRequest,
    rights: Rights,
    claim: Attestation,
    principal: PrincipalId,
    charge: Charge,
}

impl Saved {
    pub(super) fn new(
        leg: &BrokerLeg,
        total: &Arc<AtomicUsize>,
        spawn: Spawn,
        request: FailedRequest,
        previous: Option<Charge>,
    ) -> Result<Box<Self>, Unavailable> {
        if leg.has_uncertain_call() {
            return Err(Unavailable::Uncertain);
        }
        let claim = leg.attestation().ok_or(Unavailable::Incomplete)?;
        let principal = &leg.participant().ok_or(Unavailable::Incomplete)?.principal;
        let rights = Rights::of(leg);
        let bytes = check_exchanges(request.messages())?
            + measure(&(&request, &rights, claim, principal))?
            + spawn.body.len()
            + spawn.model.len()
            + spawn.cache_key.len();
        Ok(Box::new(Self {
            spawn: Arc::new(spawn),
            request,
            rights,
            claim: claim.clone(),
            principal: principal.clone(),
            charge: match previous.filter(|charge| charge.bytes == bytes) {
                Some(charge) => charge,
                None => Charge::reserve(total, bytes)?,
            },
        }))
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Unavailable {
    #[error("a call may have taken effect")]
    Uncertain,
    #[error("the helper's history is incomplete")]
    Incomplete,
    #[error("the helper's history exceeds 4 MiB")]
    TooLarge,
    #[error("helper histories would exceed 64 MiB")]
    Full,
    #[error("the helper's history could not be measured")]
    Measure(#[from] serde_json::Error),
}

pub(super) struct Charge {
    total: Arc<AtomicUsize>,
    bytes: usize,
}

impl Charge {
    const PER_HELPER: usize = 4 * 1024 * 1024;
    const TOTAL: usize = 64 * 1024 * 1024;

    fn reserve(total: &Arc<AtomicUsize>, bytes: usize) -> Result<Self, Unavailable> {
        if bytes > Self::PER_HELPER {
            return Err(Unavailable::TooLarge);
        }
        total
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|next| *next <= Self::TOTAL)
            })
            .map_err(|_used| Unavailable::Full)?;
        Ok(Self {
            total: Arc::clone(total),
            bytes,
        })
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

fn check_exchanges(messages: &[ModelMessage]) -> Result<usize, Unavailable> {
    let mut pending: std::slice::Iter<dekopon_model::model::ModelToolCall> = [].iter();
    let mut extra = 0;
    for message in messages {
        match message {
            ModelMessage::ToolResults { tool_call_id, .. } => {
                if pending.next().map(|call| &call.id) != Some(tool_call_id) {
                    return Err(Unavailable::Incomplete);
                }
            }
            _ if pending.len() != 0 => return Err(Unavailable::Incomplete),
            ModelMessage::Assistant { turn } => {
                pending = turn.tool_calls.iter();
                extra += measure(&turn.model_key())?;
                for block in turn.opaque_reasoning()? {
                    extra += block.bytes().len();
                }
            }
            ModelMessage::Journal { .. } => return Err(Unavailable::Incomplete),
            ModelMessage::System { .. } | ModelMessage::User { .. } => {}
        }
    }
    if pending.len() != 0 {
        return Err(Unavailable::Incomplete);
    }
    Ok(extra)
}

pub(crate) struct Failures(Mutex<HashMap<HelperId, Box<Saved>>>);

impl Default for Failures {
    fn default() -> Self {
        Self(Mutex::new("children.failed", HashMap::new()))
    }
}

impl Failures {
    pub(crate) fn clear(&self) {
        self.0.lock().clear();
    }

    pub(super) fn keep(&self, saved: Box<Saved>) -> HelperId {
        let id = saved.spawn.id;
        self.0.lock().insert(id, saved);
        id
    }

    pub(crate) fn lookup(&self, id: HelperId, parent: &ParentCall) -> Option<Arc<Spawn>> {
        let records = self.0.lock();
        let saved = records.get(&id)?;
        (parent.claim.as_ref() == Some(&saved.claim)
            && parent.principal.as_ref() == Some(&saved.principal))
        .then(|| Arc::clone(&saved.spawn))
    }

    fn take(&self, spawn: &Arc<Spawn>) -> Option<Box<Saved>> {
        let id = spawn.id;
        let mut records = self.0.lock();
        if !Arc::ptr_eq(&records.get(&id)?.spawn, spawn) {
            return None;
        }
        records.remove(&id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pickup_reserves_whole_histories_and_releases_the_space_on_drop() {
        let total = Arc::default();
        assert!(matches!(
            Charge::reserve(&total, 4 * 1024 * 1024 + 1),
            Err(Unavailable::TooLarge)
        ));
        let mut charges: Vec<_> = (0..16)
            .map(|_| Charge::reserve(&total, 4 * 1024 * 1024).unwrap())
            .collect();
        assert!(matches!(Charge::reserve(&total, 1), Err(Unavailable::Full)));
        charges.pop();
        assert!(Charge::reserve(&total, 1).is_ok());
        drop(charges);
        assert_eq!(total.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pickup_refuses_missing_or_misordered_results() {
        let mut batch = crate::tests::script_call("echo a");
        let mut second = crate::tests::script_call("echo b");
        second.tool_calls[0].id = "second".into();
        batch.tool_calls.extend(second.tool_calls);
        let assistant = dekopon_model::model::assistant_message(&batch);
        let a = ModelMessage::tool("script-call", "a");
        let b = ModelMessage::tool("second", "b");
        for bad in [
            vec![assistant.clone(), a.clone()],
            vec![assistant.clone(), b.clone(), a.clone()],
        ] {
            assert!(matches!(
                check_exchanges(&bad),
                Err(Unavailable::Incomplete)
            ));
        }
        check_exchanges(&[assistant, a, b]).unwrap();
    }
}
