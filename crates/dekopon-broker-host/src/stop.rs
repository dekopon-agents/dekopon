use std::sync::Arc;

use dekopon_broker_protocol::{LeftWork, WorkPhase};
use dekopon_concurrency::{Backpressure, Mutex, Sender};
use dekopon_core::{CapabilityId, SecretDrn};
use dekopon_provider_sdk::ProviderCapability;
use serde_json::Value;
use tokio::sync::oneshot;

use crate::{StoreState, UpcallRequest, bindings::dekopon::stop::work as wit};

const MAX_INPUT_BYTES: usize = 4096;
const MAX_HELD: usize = 256;

type Upcalls = Sender<UpcallRequest, Backpressure>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum StopTrap {
    #[error("this store has no gateway conversation to declare work to")]
    Unavailable,
    #[error("this provider does not implement {capability}, so it cannot end work with it")]
    ForeignCapability { capability: String },
    #[error("the input that ends the work is over {MAX_INPUT_BYTES} bytes")]
    InputTooLarge,
    #[error("the input that ends the work is not JSON")]
    InvalidInput(#[source] serde_json::Error),
    #[error("the input that ends the work is not a JSON object")]
    InputNotObject,
    #[error("this call declared over {MAX_HELD} pieces of work before its first HTTP request")]
    TooManyHeld,
    #[error(transparent)]
    ConversationClosed(#[from] ConversationClosed),
}

#[derive(Debug, thiserror::Error)]
#[error("the gateway conversation ended before it had the declaration")]
pub struct ConversationClosed;

async fn deliver(
    upcalls: &Upcalls,
    work: LeftWork,
    login: Option<SecretDrn>,
) -> Result<(), ConversationClosed> {
    let (delivered, delivery) = oneshot::channel();
    upcalls
        .send(UpcallRequest::LeftWork {
            work,
            login,
            delivered,
        })
        .await
        .map_err(|_closed| ConversationClosed)?;
    delivery.await.map_err(|_closed| ConversationClosed)
}

#[derive(Debug)]
enum Picked {
    NotYet(Vec<(Upcalls, LeftWork)>),
    Login(SecretDrn),
}

// The gateway tells jobs apart by login, so work declared before this call's first request waits
// for the login that request picks. What is still waiting when the call ends was never sent.
#[derive(Clone, Debug)]
pub struct WorkByHost(Arc<Mutex<Picked>>);

impl Default for WorkByHost {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(
            "work.by_host",
            Picked::NotYet(Vec::new()),
        )))
    }
}

impl WorkByHost {
    pub async fn settle(&self, login: SecretDrn) -> Result<(), ConversationClosed> {
        let before = std::mem::replace(&mut *self.0.lock(), Picked::Login(login.clone()));
        let held = match before {
            Picked::NotYet(held) => held,
            Picked::Login(_) => return Ok(()),
        };
        for (upcalls, work) in held {
            deliver(&upcalls, work, Some(login.clone())).await?;
        }
        Ok(())
    }

    async fn declare(&self, upcalls: &Upcalls, work: LeftWork) -> Result<(), StopTrap> {
        let login = match &mut *self.0.lock() {
            Picked::NotYet(held) => {
                if held.len() >= MAX_HELD {
                    return Err(StopTrap::TooManyHeld);
                }
                held.push((upcalls.clone(), work));
                return Ok(());
            }
            Picked::Login(login) => login.clone(),
        };
        Ok(deliver(upcalls, work, Some(login)).await?)
    }
}

#[derive(Debug, Default)]
pub(crate) enum WorkIdentity {
    #[default]
    Anonymous,
    Bound(SecretDrn),
    ByHost(WorkByHost),
}

#[derive(Debug, Default)]
pub(crate) struct StopState {
    capabilities: Vec<CapabilityId>,
    login: WorkIdentity,
}

impl StopState {
    pub(crate) fn invoke(capabilities: &[ProviderCapability], login: WorkIdentity) -> Self {
        Self {
            login,
            capabilities: capabilities
                .iter()
                .map(|capability| capability.id.clone())
                .collect(),
        }
    }

    fn admit(&self, phase: WorkPhase, capability: &str, input: &str) -> Result<LeftWork, StopTrap> {
        // Without this a provider could have the gateway run another provider's capability.
        let capability = self
            .capabilities
            .iter()
            .find(|own| own.as_str() == capability)
            .ok_or_else(|| StopTrap::ForeignCapability {
                capability: dekopon_core::bounded_display(&capability).text().to_owned(),
            })?;
        if input.len() > MAX_INPUT_BYTES {
            return Err(StopTrap::InputTooLarge);
        }
        let input: Value = serde_json::from_str(input).map_err(StopTrap::InvalidInput)?;
        if !input.is_object() {
            return Err(StopTrap::InputNotObject);
        }
        Ok(LeftWork {
            phase,
            capability: capability.clone(),
            input,
        })
    }
}

impl wit::Host for StoreState {
    async fn declare(
        &mut self,
        phase: wit::Phase,
        capability: String,
        input_json: String,
    ) -> wasmtime::Result<()> {
        let Some(upcalls) = &self.spawn.upcalls else {
            return Err(StopTrap::Unavailable.into());
        };
        let phase = match phase {
            wit::Phase::Started => WorkPhase::Started,
            wit::Phase::Waiting => WorkPhase::Waiting,
            wit::Phase::Ended => WorkPhase::Ended,
        };
        let work = self.stop.admit(phase, &capability, &input_json)?;
        let parked = self.stdio.clock.park();
        let declared = match &self.stop.login {
            WorkIdentity::Anonymous => deliver(upcalls, work, None).await.map_err(Into::into),
            WorkIdentity::Bound(login) => deliver(upcalls, work, Some(login.clone()))
                .await
                .map_err(Into::into),
            WorkIdentity::ByHost(by_host) => by_host.declare(upcalls, work).await,
        };
        drop(parked);
        Ok(declared?)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::{
        BrokerHostLimits, BrokerHostOptions, Runtime, clock::ClockState, http::HttpState,
        settings::SettingsState, spawn::SpawnState, storage::StorageState,
    };
    use wit::Host as _;

    fn state() -> StopState {
        StopState {
            capabilities: vec!["farm.cancel".parse().unwrap()],
            login: WorkIdentity::Anonymous,
        }
    }

    fn work(job: &str) -> LeftWork {
        LeftWork {
            phase: WorkPhase::Started,
            capability: "farm.cancel".parse().unwrap(),
            input: json!({"job": job}),
        }
    }

    #[tokio::test]
    async fn work_declared_before_a_login_is_picked_waits_for_it_and_later_work_takes_the_latest() {
        let [a, b] = ["drn:secret:farm/a", "drn:secret:farm/b"].map(|id| id.parse().unwrap());
        let (send, mut receive) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
        let by_host = WorkByHost::default();
        for _ in 0..MAX_HELD {
            by_host.declare(&send, work("first")).await.unwrap();
        }
        assert!(matches!(
            by_host.declare(&send, work("first")).await,
            Err(StopTrap::TooManyHeld)
        ));
        assert!(receive.try_recv().is_err(), "no login is picked yet");

        let gateway = async {
            let mut heard = Vec::new();
            while let Some(request) = receive.recv().await {
                let UpcallRequest::LeftWork {
                    work,
                    login,
                    delivered,
                } = request
                else {
                    panic!("expected a declaration");
                };
                delivered.send(()).expect("the call waits");
                heard.push((work, login));
            }
            heard
        };
        let call = async {
            by_host.settle(a).await.unwrap();
            by_host.settle(b).await.unwrap();
            by_host.declare(&send, work("second")).await.unwrap();
            drop(send);
        };
        let (heard, ()) = tokio::join!(gateway, call);

        let (last, held) = heard.split_last().unwrap();
        assert_eq!(held.len(), MAX_HELD);
        for (declared, login) in held {
            assert_eq!(*declared, work("first"));
            assert_eq!(login.as_ref().unwrap().as_str(), "drn:secret:farm/a");
        }
        assert_eq!(last.0, work("second"));
        assert_eq!(last.1.as_ref().unwrap().as_str(), "drn:secret:farm/b");
    }

    #[tokio::test]
    async fn a_picked_login_is_not_settled_when_the_gateway_left_before_hearing_of_the_work() {
        let (send, receive) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
        let by_host = WorkByHost::default();
        by_host.declare(&send, work("first")).await.unwrap();
        drop(receive);
        assert!(
            by_host
                .settle("drn:secret:farm/a".parse().unwrap())
                .await
                .is_err()
        );
    }

    #[test]
    fn only_the_providers_own_capability_with_a_bounded_object_is_admitted() {
        let admit =
            |capability: &str, input: &str| state().admit(WorkPhase::Started, capability, input);
        assert_eq!(
            admit("farm.cancel", r#"{"job":"a1"}"#).unwrap(),
            LeftWork {
                phase: WorkPhase::Started,
                capability: "farm.cancel".parse().unwrap(),
                input: json!({"job": "a1"}),
            }
        );
        assert!(matches!(
            admit("gh.delete-repository", "{}"),
            Err(StopTrap::ForeignCapability { capability }) if capability == "gh.delete-repository"
        ));
        let sized = |bytes: usize| format!(r#"{{"job":"{}"}}"#, "a".repeat(bytes - 10));
        assert!(admit("farm.cancel", &sized(MAX_INPUT_BYTES)).is_ok());
        assert!(matches!(
            admit("farm.cancel", &sized(MAX_INPUT_BYTES + 1)),
            Err(StopTrap::InputTooLarge)
        ));
        assert!(matches!(
            admit("farm.cancel", "{"),
            Err(StopTrap::InvalidInput(_))
        ));
        assert!(matches!(
            admit("farm.cancel", "[]"),
            Err(StopTrap::InputNotObject)
        ));
    }

    #[tokio::test]
    async fn a_declaration_needs_a_gateway_that_takes_it() {
        let runtime =
            Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default()).unwrap();
        let http = HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5)).unwrap();
        let mut store = runtime
            .store_for_provider(
                "farm",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::describe(),
            )
            .unwrap();
        store.data_mut().stop = state();
        let mut declare = async |upcalls| {
            store.data_mut().spawn = SpawnState::invoke(upcalls, 4);
            store
                .data_mut()
                .declare(wit::Phase::Waiting, "farm.cancel".into(), "{}".into())
                .await
                .map_err(|error| error.downcast::<StopTrap>().expect("a stop trap"))
        };
        assert!(matches!(declare(None).await, Err(StopTrap::Unavailable)));

        let (send, receive) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
        drop(receive);
        assert!(matches!(
            declare(Some(send)).await,
            Err(StopTrap::ConversationClosed(ConversationClosed))
        ));

        let (send, mut receive) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
        let gateway = async {
            match receive.recv().await.expect("a declaration") {
                UpcallRequest::LeftWork {
                    work, delivered, ..
                } => {
                    delivered.send(()).expect("the guest waits");
                    work
                }
                UpcallRequest::Script(_) => panic!("expected a declaration"),
            }
        };
        let (declared, work) = tokio::join!(declare(Some(send)), gateway);
        declared.unwrap();
        assert_eq!(work.phase, WorkPhase::Waiting);
    }
}
