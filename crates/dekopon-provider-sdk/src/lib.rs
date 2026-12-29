#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
pub use dekopon_core::{
    CapabilityId, IdentifierError, MemoryName, ProviderId, SecretDrn, SecretUseProposal,
    VmPrecondition,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use clap;
pub use schemars;

pub mod asset;
#[cfg(target_arch = "wasm32")]
mod clock;
mod http;
pub mod provider;
mod random;
pub mod signed_download;
mod spawn;
mod storage;

pub use provider::{
    Alias, Capability, Code, Failure, Needs, Proposal, Provider, SdkFailure, Stdin, Stdout, Usage,
    command, manifest, stdin,
};

#[doc(hidden)]
pub mod export_bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "provider-cli",
        pub_export_macro: true,
        generate_all,
    });
}

#[macro_export]
macro_rules! export {
    ($provider:ty) => {
        struct __DekoponTypedProviderComponent;

        impl $crate::export_bindings::Guest for __DekoponTypedProviderComponent {
            fn describe() -> ::std::string::String {
                $crate::__typed_describe::<$provider>()
            }

            fn invoke(capability: ::std::string::String, input_json: ::std::string::String) -> ::std::result::Result<(), u8> {
                $crate::__typed_invoke::<$provider>(&capability, &input_json)
            }

            fn run_command(argv: ::std::vec::Vec<::std::string::String>, stdin_piped: bool) -> ::std::string::String {
                $crate::__typed_run_command::<$provider>(&argv, stdin_piped)
            }
        }

        $crate::export_bindings::export!(__DekoponTypedProviderComponent with_types_in $crate::export_bindings);
    };
}

#[doc(hidden)]
pub fn __typed_describe<P: provider::Provider>() -> String {
    match provider::manifest::<P>() {
        Ok(manifest) => {
            serde_json::to_string(&manifest).unwrap_or_else(|error| describe_fallback(&error))
        }
        Err(error) => serde_json::json!({
            "apiVersion": "dekopon.dev/provider/v1alpha1",
            "id": "invalid",
            "description": format!("manifest derivation failed: {error}"),
            "capabilities": []
        })
        .to_string(),
    }
}

#[doc(hidden)]
#[cfg(target_arch = "wasm32")]
pub fn __typed_invoke<P: provider::Provider>(capability: &str, input: &str) -> Result<(), u8> {
    provider::invoke::<P>(capability, input).map_err(std::num::NonZeroU8::get)
}

#[doc(hidden)]
#[cfg(not(target_arch = "wasm32"))]
pub fn __typed_invoke<P: provider::Provider>(capability: &str, input: &str) -> Result<(), u8> {
    let stdio = provider::NativeStdio {
        stdin: None,
        stdout: Box::new(std::io::stdout()),
    };
    match provider::invoke_native::<P>(capability, input, stdio) {
        provider::NativeExit { status: 0, .. } => Ok(()),
        provider::NativeExit { status, .. } => Err(status),
    }
}

#[doc(hidden)]
pub fn __typed_run_command<P: provider::Provider>(argv: &[String], stdin_piped: bool) -> String {
    serde_json::to_string(&provider::command::<P>(argv, stdin_piped))
        .unwrap_or_else(|_| RUN_SERIALIZATION_FALLBACK.to_owned())
}

pub const PROVIDER_WIT: &str = include_str!("../wit/provider.wit");

pub const ASSET_WIT: &str = include_str!("../wit/deps/asset.wit");

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ProviderApiVersion {
    #[serde(rename = "dekopon.dev/provider/v1alpha1")]
    V1Alpha1,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProviderManifest {
    pub api_version: ProviderApiVersion,
    pub id: ProviderId,
    pub description: String,
    pub capabilities: Vec<ProviderCapability>,
    #[serde(default)]
    pub command_words: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<CommandAlias>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CommandAlias {
    pub name: String,
    pub word: String,
    pub args: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommandTarget<'a> {
    pub word: &'a str,
    pub args: &'a [String],
}

impl CommandTarget<'_> {
    #[must_use]
    pub fn argv<'rest>(&self, rest: &'rest [String]) -> std::borrow::Cow<'rest, [String]> {
        if self.args.is_empty() {
            std::borrow::Cow::Borrowed(rest)
        } else {
            std::borrow::Cow::Owned(self.args.iter().chain(rest).cloned().collect())
        }
    }
}

impl ProviderManifest {
    #[must_use]
    pub fn command_target(&self, name: &str) -> Option<CommandTarget<'_>> {
        if let Some(word) = self.command_words.iter().find(|word| *word == name) {
            return Some(CommandTarget { word, args: &[] });
        }
        self.aliases
            .iter()
            .find(|alias| alias.name == name)
            .map(|alias| CommandTarget {
                word: &alias.word,
                args: &alias.args,
            })
    }

    pub fn command_names(&self) -> impl Iterator<Item = &str> {
        self.command_words
            .iter()
            .chain(self.aliases.iter().map(|alias| &alias.name))
            .map(String::as_str)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CapabilityNeed {
    Http,
    Storage(dekopon_core::StorageInterface),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", from = "ManifestCapability")]
pub struct ProviderCapability {
    pub id: CapabilityId,
    pub description: String,
    pub input_schema: Value,
    #[serde(default, skip_serializing_if = "Reuse::is_never")]
    pub reuse: Reuse,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub needs: Vec<CapabilityNeed>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ManifestCapability {
    id: CapabilityId,
    description: String,
    input_schema: Value,
    #[serde(default)]
    reuse: Reuse,
    #[serde(default)]
    needs: Vec<CapabilityNeed>,
    #[serde(default, rename = "effect")]
    _effect: serde::de::IgnoredAny,
    #[serde(default, rename = "risk")]
    _risk: serde::de::IgnoredAny,
}

impl From<ManifestCapability> for ProviderCapability {
    fn from(manifest: ManifestCapability) -> Self {
        Self {
            id: manifest.id,
            description: manifest.description,
            input_schema: manifest.input_schema,
            reuse: manifest.reuse,
            needs: manifest.needs,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Reuse {
    #[default]
    Never,
    // The result depends only on the input, the one input asset's bytes, the settings and the
    // artifact, so the broker may replay a retained result instead of running the capability.
    Derived,
}

impl Reuse {
    #[must_use]
    pub const fn is_never(&self) -> bool {
        match self {
            Self::Never => true,
            Self::Derived => false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ComponentFailure {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "outcome", rename_all = "camelCase", deny_unknown_fields)]
pub enum CommandRunOutcome {
    Proposed {
        capability: CapabilityId,
        input: Value,
        #[serde(rename = "secretUse", default, skip_serializing_if = "Option::is_none")]
        secret_use: Option<SecretUseProposal>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memory: Option<MemoryName>,
    },
    Rendered {
        stdout: String,
        stderr: String,
        status: u8,
    },
    Failed {
        error: ComponentFailure,
    },
}

const RUN_SERIALIZATION_FALLBACK: &str = r#"{"outcome":"failed","error":{"code":"serialization-failed","message":"command run could not be serialized"}}"#;

fn describe_fallback(error: &serde_json::Error) -> String {
    serde_json::json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "invalid",
        "description": format!("manifest serialization failed: {error}"),
        "capabilities": [],
    })
    .to_string()
}

#[macro_export]
macro_rules! skills {
    ($($path:literal),* $(,)?) => {
        $(
            #[cfg(target_family = "wasm")]
            const _: () = {
                #[used]
                #[unsafe(link_section = concat!("dekopon:skill/", $path))]
                static FILE: [u8; include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/skills/", $path)).len()] =
                    *include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/skills/", $path));
            };
        )*
    };
}

#[cfg(test)]
mod tests {
    use super::{
        CommandRunOutcome, ComponentFailure, ProviderCapability, ProviderManifest,
        RUN_SERIALIZATION_FALLBACK, SecretUseProposal, describe_fallback,
    };
    use serde_json::json;
    const UPPER: &str = "cli-probe.upper";
    const DRN: &str = "drn:secret:api/token";
    fn upper() -> super::CapabilityId {
        UPPER.parse().expect("valid capability fixture")
    }

    #[test]
    fn published_labels_are_ignored_and_never_advertised() {
        let current = json!({"id": UPPER, "description": "Upper-cases text", "inputSchema": {"type":"object"}});
        let expected = serde_json::from_value::<ProviderCapability>(current.clone()).unwrap();
        for (effect, risk) in [("read-only", "Low"), ("external-write", "High")] {
            let mut published = current.clone();
            published["effect"] = json!(effect);
            published["risk"] = json!(risk);
            let decoded = serde_json::from_value::<ProviderCapability>(published).unwrap();
            assert_eq!(decoded, expected);
            assert_eq!(serde_json::to_value(decoded).unwrap(), current);
        }
    }

    #[test]
    fn a_manifest_carrying_any_other_unknown_field_is_still_refused() {
        for unknown in ["idempotency", "retries", "idempotencyKey"] {
            let error = serde_json::from_value::<ProviderCapability>(json!({
                "id": UPPER,
                "description": "Upper-cases text",
                unknown: "whatever",
                "inputSchema": {"type": "object"},
            }))
            .expect_err("an unknown manifest field must be refused");

            assert!(
                error.to_string().contains(unknown),
                "the refusal must name {unknown}, got {error}"
            );
        }
    }

    #[test]
    fn aws_signing_requires_a_named_login_service_and_region() {
        let login = SecretUseProposal::AwsSigV4 {
            secret: DRN.parse().unwrap(),
            service: "s3".into(),
            region: "us-east-1".into(),
        };
        let wire = json!({"kind":"awsSigV4","secret":DRN,"service":"s3","region":"us-east-1"});
        assert_eq!(serde_json::to_value(&login).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<SecretUseProposal>(wire.clone()).unwrap(),
            login
        );
        for field in ["secret", "service", "region"] {
            let mut incomplete = wire.clone();
            incomplete.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<SecretUseProposal>(incomplete).is_err());
        }
        let mut extra = wire;
        extra["roleArn"] = json!("unexpected");
        assert!(serde_json::from_value::<SecretUseProposal>(extra).is_err());
    }

    #[test]
    fn a_proposal_carries_its_secret_use_under_secret_use_and_omits_it_when_absent() {
        let with = CommandRunOutcome::Proposed {
            capability: upper(),
            input: json!({"text": "hello"}),
            memory: None,
            secret_use: Some(SecretUseProposal::HttpBasic {
                secret: DRN.parse().expect("canonical DRN fixture"),
                username: "user-a".to_owned(),
            }),
        };
        let encoded = serde_json::to_string(&with).expect("a proposal serializes");
        assert_eq!(
            encoded,
            r#"{"outcome":"proposed","capability":"cli-probe.upper","input":{"text":"hello"},"secretUse":{"kind":"httpBasic","secret":"drn:secret:api/token","username":"user-a"}}"#
        );
        assert_eq!(
            serde_json::from_str::<CommandRunOutcome>(&encoded).expect("the proposal decodes"),
            with
        );

        let without = CommandRunOutcome::Proposed {
            capability: upper(),
            input: json!({"text": "hello"}),
            memory: None,
            secret_use: None,
        };
        let encoded = serde_json::to_string(&without).expect("a proposal serializes");
        assert_eq!(
            encoded,
            r#"{"outcome":"proposed","capability":"cli-probe.upper","input":{"text":"hello"}}"#
        );
        assert_eq!(
            serde_json::from_str::<CommandRunOutcome>(&encoded).expect("the proposal decodes"),
            without
        );
    }

    #[test]
    fn a_proposal_names_its_memory_beside_its_input() {
        let outcome = CommandRunOutcome::Proposed {
            capability: upper(),
            input: json!({}),
            memory: Some("house".parse().unwrap()),
            secret_use: None,
        };
        let encoded = serde_json::to_string(&outcome).unwrap();
        assert_eq!(
            encoded,
            r#"{"outcome":"proposed","capability":"cli-probe.upper","input":{},"memory":"house"}"#
        );
        assert_eq!(
            serde_json::from_str::<CommandRunOutcome>(&encoded).unwrap(),
            outcome
        );
    }

    #[test]
    fn a_run_outcome_decodes_only_its_own_wire_shape() {
        let outcome = serde_json::from_str::<CommandRunOutcome>(
            r#"{"outcome":"rendered","stdout":"Usage: fixture\n","stderr":"","status":0}"#,
        )
        .expect("a rendered page parses");
        assert_eq!(
            outcome,
            CommandRunOutcome::Rendered {
                stdout: "Usage: fixture\n".to_owned(),
                stderr: String::new(),
                status: 0,
            }
        );

        let error = serde_json::from_str::<CommandRunOutcome>(
            r#"{"outcome":"resolved","capability":"fixture.run","input":{}}"#,
        )
        .expect_err("the retired resolution tag is not a run outcome");
        assert!(error.to_string().contains("resolved"), "{error}");

        let error = serde_json::from_str::<CommandRunOutcome>(
            r#"{"outcome":"rendered","stdout":"","stderr":"","status":0,"extra":1}"#,
        )
        .expect_err("unknown fields are refused");
        assert!(error.to_string().contains("extra"), "{error}");

        let error = serde_json::from_str::<CommandRunOutcome>(&format!(
            r#"{{"outcome":"proposed","capability":"fixture.run","input":{{}},"secretUse":{{"kind":"httpBasic","secret":"{DRN}","username":"user:password"}}}}"#
        ))
        .expect_err("a Basic username carrying a colon is refused");
        assert!(error.to_string().contains("colon-free"), "{error}");
    }

    #[test]
    fn describe_fallback_reports_the_serialization_error() {
        let error = serde_json::from_str::<ProviderManifest>("{").expect_err("malformed manifest");
        let encoded = describe_fallback(&error);

        let manifest =
            serde_json::from_str::<ProviderManifest>(&encoded).expect("fallback manifest decodes");
        assert_eq!(manifest.id.as_str(), "invalid");
        assert!(
            manifest
                .description
                .starts_with("manifest serialization failed: "),
            "{}",
            manifest.description
        );
        assert!(manifest.description.contains(&error.to_string()));
        assert!(manifest.capabilities.is_empty());
    }

    #[test]
    fn fallback_literals_decode_into_their_wire_types() {
        let error = serde_json::from_str::<ProviderManifest>("{").expect_err("malformed manifest");
        serde_json::from_str::<ProviderManifest>(&describe_fallback(&error))
            .expect("describe fallback decodes as a manifest");

        let run = serde_json::from_str::<CommandRunOutcome>(RUN_SERIALIZATION_FALLBACK)
            .expect("run fallback decodes as a command run outcome");
        assert_eq!(
            run,
            CommandRunOutcome::Failed {
                error: ComponentFailure {
                    code: "serialization-failed".to_owned(),
                    message: "command run could not be serialized".to_owned(),
                },
            }
        );
    }
}
