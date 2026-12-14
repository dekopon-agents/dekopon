#[cfg(target_arch = "wasm32")]
mod bindings {
    wit_bindgen::generate!({ path: "wit", world: "stop-client", generate_all });
}

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkPhase {
    Started,
    Waiting,
    Ended,
}

impl WorkPhase {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Waiting => "waiting",
            Self::Ended => "ended",
        }
    }
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn declare(phase: WorkPhase, capability: &str, input_json: &str) {
    use bindings::dekopon::stop::work as wit;
    let phase = match phase {
        WorkPhase::Started => wit::Phase::Started,
        WorkPhase::Waiting => wit::Phase::Waiting,
        WorkPhase::Ended => wit::Phase::Ended,
    };
    wit::declare(phase, capability, input_json);
}
