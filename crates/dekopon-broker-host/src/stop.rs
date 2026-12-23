use dekopon_broker_protocol::{LeftWork, WorkPhase};
use dekopon_core::{CapabilityId, SecretDrn};
use dekopon_provider_sdk::ProviderCapability;
use serde_json::Value;
use tokio::sync::oneshot;

use crate::{StoreState, UpcallRequest, bindings::dekopon::stop::work as wit};

const MAX_INPUT_BYTES: usize = 4096;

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
    #[error("the gateway conversation ended before it had the declaration")]
    ConversationClosed,
}

#[derive(Debug, Default)]
pub(crate) struct StopState {
    capabilities: Vec<CapabilityId>,
    login: Option<SecretDrn>,
}

impl StopState {
    pub(crate) fn invoke(capabilities: &[ProviderCapability], login: Option<SecretDrn>) -> Self {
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
        let (delivered, delivery) = oneshot::channel();
        let parked = self.stdio.clock.park();
        let queued = upcalls
            .send(UpcallRequest::LeftWork {
                work,
                login: self.stop.login.clone(),
                delivered,
            })
            .await;
        let delivery = match queued {
            Ok(()) => delivery
                .await
                .map_err(|_closed| StopTrap::ConversationClosed),
            Err(_closed) => Err(StopTrap::ConversationClosed),
        };
        drop(parked);
        Ok(delivery?)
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
            login: None,
        }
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
            Err(StopTrap::ConversationClosed)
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
