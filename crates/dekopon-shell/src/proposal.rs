use serde_json::Value;

#[must_use]
pub struct CommandProposal {
    pub capability: String,
    pub input: Value,
    pub secret_use: Option<dekopon_core::SecretUseProposal>,
}
impl CommandProposal {
    pub fn new(
        capability: impl Into<String>,
        input: Value,
        secret_use: Option<dekopon_core::SecretUseProposal>,
    ) -> Self {
        Self {
            capability: capability.into(),
            input,
            secret_use,
        }
    }
}
