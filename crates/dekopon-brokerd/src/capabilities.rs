use std::collections::BTreeMap;

use dekopon_broker::{ConstraintSet, EgressProfile, PolicyConstraintProblem};
use dekopon_broker_host::{CapabilityNeed, ProviderCapability};
use dekopon_capability::{
    AssetConstraints, ExecutionConstraints, FileBytes, FileBytesError, HttpConstraints,
    RequestTemplate, SecretUseGrant, StorageConstraints, StorageInterface,
};
use dekopon_core::{CapabilityId, ProviderId};
use serde::Deserialize;
use thiserror::Error;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ProviderCapabilities {
    pub constraints: Option<ConstraintsPatch>,
    pub capabilities: BTreeMap<CapabilityId, CapabilityConfig>,
    #[serde(skip)]
    pub(crate) invalid: Vec<CapabilityProblem>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct CapabilityConfig {
    pub egress_profile: Option<EgressProfile>,
    pub constraints: ConstraintsPatch,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ConstraintsPatch<Limit: Default + PartialEq = FileLimit> {
    pub timeout_ms: Option<u64>,
    pub http: Option<HttpPatch>,
    pub storage: Option<StorageConstraints>,
    pub asset: Option<AssetConstraints<Limit>>,
    pub secret_use: Option<SecretUseGrant>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
pub struct FileLimit(i128);

impl Default for FileLimit {
    fn default() -> Self {
        Self(i128::from(FileBytes::default().get()))
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct HttpPatch {
    pub allowed_hosts: Option<Vec<String>>,
    pub allowed_methods: Option<Vec<String>>,
    pub max_requests: Option<u32>,
    pub max_request_bytes: Option<u64>,
    pub max_response_bytes: Option<u64>,
    pub allow_plaintext_loopback: Option<bool>,
    pub propagate_trace: Option<bool>,
    pub request_templates: Option<Vec<RequestTemplate>>,
    pub signed_download: Option<dekopon_capability::SignedDownload>,
}

impl ProviderCapabilities {
    pub(crate) fn locate_invalid(
        &mut self,
        provider: &ProviderId,
        file: &std::path::Path,
        bytes: &[u8],
    ) {
        let defaults = ConstraintsPatch::default();
        let base = self.constraints.as_ref().unwrap_or(&defaults);
        let mut lines = BTreeMap::new();
        for (capability, listed) in &self.capabilities {
            let top = &listed.constraints;
            let (timeout, secret) = top.policy_fields_over(base);
            for problem in PolicyConstraintProblem::check(timeout, secret) {
                let (key, local) = match problem {
                    PolicyConstraintProblem::ZeroTimeout => ("timeoutMs", top.timeout_ms.is_some()),
                    PolicyConstraintProblem::SecretUse => ("secretUse", top.secret_use.is_some()),
                };
                let line = *lines
                    .entry((local.then_some(capability), key))
                    .or_insert_with(|| {
                        let mut path = vec!["capabilities", provider.as_str()];
                        if local {
                            path.extend(["capabilities", capability.as_str()]);
                        }
                        path.extend(["constraints", key]);
                        crate::decode_refusal::key_line(bytes, &path)
                    });
                self.invalid
                    .push(CapabilityProblem::InvalidPolicyConstraints {
                        capability: capability.clone(),
                        problem,
                        file: file.to_owned(),
                        line,
                    });
            }
        }
    }
}

impl ConstraintsPatch {
    fn policy_fields_over<'a>(
        &'a self,
        base: &'a Self,
    ) -> (Option<u64>, Option<&'a SecretUseGrant>) {
        (
            self.timeout_ms.or(base.timeout_ms),
            self.secret_use.as_ref().or(base.secret_use.as_ref()),
        )
    }

    fn checked_asset(
        &self,
        name: &str,
        problems: &mut Vec<CapabilityProblem>,
    ) -> Option<AssetConstraints> {
        let grant = self.asset.as_ref()?;
        match FileBytes::try_from(grant.max_file_bytes.0) {
            Ok(max_file_bytes) => Some(AssetConstraints {
                attach: grant.attach,
                remove: grant.remove,
                send: grant.send,
                max_file_bytes,
            }),
            Err(source) => {
                problems.push(CapabilityProblem::InvalidFileBytes {
                    name: name.to_owned(),
                    source,
                });
                None
            }
        }
    }

    fn over(&self, base: &Self, asset: Option<AssetConstraints>) -> ConstraintsPatch<FileBytes> {
        let (timeout_ms, secret_use) = self.policy_fields_over(base);
        ConstraintsPatch {
            timeout_ms,
            http: match (&self.http, &base.http) {
                (Some(top), Some(bottom)) => Some(top.over(bottom)),
                (top, bottom) => top.clone().or_else(|| bottom.clone()),
            },
            storage: self.storage.clone().or_else(|| base.storage.clone()),
            asset,
            secret_use: secret_use.cloned(),
        }
    }
}

impl ConstraintsPatch<FileBytes> {
    fn complete(
        self,
        capability: &CapabilityId,
    ) -> Result<ExecutionConstraints, CapabilityProblem> {
        let missing = |field: &'static str| CapabilityProblem::MissingField {
            capability: capability.clone(),
            field,
        };
        Ok(ExecutionConstraints {
            timeout_ms: self.timeout_ms.ok_or_else(|| missing("timeoutMs"))?,
            http: self
                .http
                .map(|http| {
                    Ok::<_, CapabilityProblem>(HttpConstraints {
                        allowed_hosts: http
                            .allowed_hosts
                            .ok_or_else(|| missing("http.allowedHosts"))?,
                        allowed_methods: http
                            .allowed_methods
                            .ok_or_else(|| missing("http.allowedMethods"))?,
                        max_requests: http
                            .max_requests
                            .ok_or_else(|| missing("http.maxRequests"))?,
                        max_request_bytes: http
                            .max_request_bytes
                            .ok_or_else(|| missing("http.maxRequestBytes"))?,
                        max_response_bytes: http
                            .max_response_bytes
                            .ok_or_else(|| missing("http.maxResponseBytes"))?,
                        signed_download: http.signed_download,
                        allow_plaintext_loopback: http.allow_plaintext_loopback.unwrap_or(false),
                        propagate_trace: http.propagate_trace.unwrap_or(false),
                        request_templates: http.request_templates.unwrap_or_default(),
                    })
                })
                .transpose()?,
            storage: self.storage,
            asset: self.asset,
            secret_use: self.secret_use,
        })
    }
}

impl HttpPatch {
    fn over(&self, base: &Self) -> Self {
        Self {
            allowed_hosts: self
                .allowed_hosts
                .clone()
                .or_else(|| base.allowed_hosts.clone()),
            allowed_methods: self
                .allowed_methods
                .clone()
                .or_else(|| base.allowed_methods.clone()),
            max_requests: self.max_requests.or(base.max_requests),
            max_request_bytes: self.max_request_bytes.or(base.max_request_bytes),
            max_response_bytes: self.max_response_bytes.or(base.max_response_bytes),
            allow_plaintext_loopback: self
                .allow_plaintext_loopback
                .or(base.allow_plaintext_loopback),
            propagate_trace: self.propagate_trace.or(base.propagate_trace),
            signed_download: self.signed_download.or(base.signed_download),
            request_templates: self
                .request_templates
                .clone()
                .or_else(|| base.request_templates.clone()),
        }
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum CapabilityProblem {
    #[error("capabilities.{provider} names a provider no loaded manifest declares")]
    UnknownProvider { provider: ProviderId },
    #[error(
        "capabilities.{provider}.capabilities names {capability}, which that provider does not declare"
    )]
    UnknownCapability {
        provider: ProviderId,
        capability: CapabilityId,
    },
    #[error("{}{}: capability {capability}: {problem}", file.display(), line.map(|n| format!(", line {n}")).unwrap_or_default())]
    InvalidPolicyConstraints {
        capability: CapabilityId,
        problem: PolicyConstraintProblem,
        file: std::path::PathBuf,
        line: Option<usize>,
    },
    #[error("{name}: {source}")]
    InvalidFileBytes {
        name: String,
        source: FileBytesError,
    },
    #[error("capability {capability} needs http and its config has none")]
    MissingHttp { capability: CapabilityId },
    #[error("capability {capability} needs storage interface {required} and its config has {}", .configured.map_or_else(|| "none".to_owned(), |interface| interface.to_string()))]
    MissingStorage {
        capability: CapabilityId,
        required: StorageInterface,
        configured: Option<StorageInterface>,
    },
    #[error("capability {capability} has no {field}")]
    MissingField {
        capability: CapabilityId,
        field: &'static str,
    },
}

impl CapabilityProblem {
    #[must_use]
    pub const fn is_unloaded_name(&self) -> bool {
        match self {
            Self::UnknownProvider { .. } => true,
            Self::UnknownCapability { .. }
            | Self::InvalidPolicyConstraints { .. }
            | Self::InvalidFileBytes { .. }
            | Self::MissingHttp { .. }
            | Self::MissingStorage { .. }
            | Self::MissingField { .. } => false,
        }
    }
}

pub fn constraint_sets<'a>(
    providers: &BTreeMap<ProviderId, ProviderCapabilities>,
    manifests: impl Iterator<Item = &'a dekopon_broker_host::ProviderManifest>,
) -> (
    BTreeMap<CapabilityId, ConstraintSet>,
    Vec<CapabilityProblem>,
) {
    let mut sets = BTreeMap::new();
    let mut problems = Vec::new();
    let defaults = ConstraintsPatch::default();
    let manifests: BTreeMap<_, _> = manifests.map(|m| (&m.id, &m.capabilities)).collect();
    for (provider, block) in providers {
        let base = block.constraints.as_ref().unwrap_or(&defaults);
        let inherited = base.checked_asset(provider.as_str(), &mut problems);
        let declared = manifests.get(provider);
        if declared.is_none() {
            problems.push(CapabilityProblem::UnknownProvider {
                provider: provider.clone(),
            });
        } else {
            problems.extend_from_slice(&block.invalid);
        }
        for (capability, listed) in &block.capabilities {
            let local = listed
                .constraints
                .checked_asset(capability.as_str(), &mut problems);
            let Some(declared) = declared else { continue };
            let Some(ProviderCapability { needs, .. }) =
                declared.iter().find(|entry| &entry.id == capability)
            else {
                problems.push(CapabilityProblem::UnknownCapability {
                    provider: provider.clone(),
                    capability: capability.clone(),
                });
                continue;
            };
            let asset = if listed.constraints.asset.is_some() {
                local
            } else {
                inherited.clone()
            };
            let merged = listed.constraints.over(base, asset);
            for need in needs {
                match *need {
                    CapabilityNeed::Http => {
                        if merged.http.is_none() {
                            problems.push(CapabilityProblem::MissingHttp {
                                capability: capability.clone(),
                            });
                        }
                    }
                    CapabilityNeed::Storage(required) => {
                        let configured = merged.storage.as_ref().map(|storage| storage.interface);
                        if configured != Some(required) {
                            problems.push(CapabilityProblem::MissingStorage {
                                capability: capability.clone(),
                                required,
                                configured,
                            });
                        }
                    }
                }
            }
            match merged.complete(capability) {
                Ok(constraints) => {
                    sets.insert(
                        capability.clone(),
                        ConstraintSet {
                            egress_profile: listed.egress_profile.clone(),
                            provider: provider.clone(),
                            constraints,
                        },
                    );
                }
                Err(problem) => problems.push(problem),
            }
        }
    }
    (sets, problems)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dekopon_core::{CapabilityId, ProviderId};

    use super::{CapabilityProblem, HttpPatch, ProviderCapabilities, constraint_sets};

    fn id(value: &str) -> CapabilityId {
        value.parse().expect("capability")
    }

    fn resolve(
        yaml: &str,
    ) -> (
        BTreeMap<CapabilityId, dekopon_broker::ConstraintSet>,
        Vec<CapabilityProblem>,
    ) {
        let providers: BTreeMap<ProviderId, ProviderCapabilities> =
            serde_yaml::from_str(yaml).expect("capabilities parse");
        let manifest = serde_json::from_value(serde_json::json!({
            "apiVersion": "dekopon.dev/provider/v1alpha1",
            "id": "gh", "description": "Fixture", "commandWords": ["gh"],
            "capabilities": [
                {"id": "gh.repo.read", "description": "Read", "inputSchema": {}, "needs": ["http"]},
                {"id": "gh.issue.comment", "description": "Write", "inputSchema": {}}
            ]
        }))
        .expect("fixture manifest");
        constraint_sets(&providers, [&manifest].into_iter())
    }

    const DEFAULTS: &str = r#"
gh:
  constraints:
    timeoutMs: 10000
    http:
      allowedHosts: [api.github.com]
      allowedMethods: [GET]
      maxRequests: 1
      maxRequestBytes: 1024
      maxResponseBytes: 4096
"#;

    #[test]
    fn only_listed_capabilities_run_and_each_inherits_its_providers_bounds() {
        let (sets, problems) = resolve(DEFAULTS);
        assert!(problems.is_empty());
        assert!(sets.is_empty());

        let (sets, problems) = resolve(&format!(
            "{DEFAULTS}  capabilities:\n    gh.repo.read: {{}}\n    gh.issue.comment:\n      constraints: {{ http: {{ allowedMethods: [GET, POST], maxRequests: 2 }} }}\n"
        ));
        assert!(problems.is_empty());
        let read = &sets[&id("gh.repo.read")];
        assert_eq!(
            read.constraints.http.as_ref().unwrap().allowed_methods,
            ["GET"]
        );
        let write = &sets[&id("gh.issue.comment")];
        let http = write.constraints.http.as_ref().expect("inherited http");
        assert_eq!(http.allowed_methods, ["GET", "POST"]);
        assert_eq!(http.allowed_hosts, ["api.github.com"]);
        assert_eq!(http.max_requests, 2);
    }

    #[test]
    fn a_commands_asset_grant_replaces_the_whole_provider_grant() {
        let (sets, problems) = resolve(&format!(
            "{DEFAULTS}    asset: {{attach: true, maxFileBytes: 41943040}}\n  capabilities:\n    gh.repo.read: {{}}\n    gh.issue.comment: {{constraints: {{asset: {{send: true}}}}}}\n"
        ));
        assert!(problems.is_empty(), "{problems:?}");
        let read = sets[&id("gh.repo.read")]
            .constraints
            .asset
            .as_ref()
            .unwrap();
        assert_eq!(read.max_file_bytes.get(), 41943040);
        assert!(read.attach);
        assert_eq!(
            sets[&id("gh.issue.comment")].constraints.asset,
            Some(super::AssetConstraints {
                send: true,
                ..Default::default()
            })
        );
    }

    #[test]
    fn request_templates_parse_per_capability_and_refuse_unknown_slots() {
        let capability = |template: &str| {
            format!(
                "{DEFAULTS}  capabilities:\n    gh.repo.read:\n      constraints:\n        http:\n          requestTemplates:\n{template}"
            )
        };
        let (sets, problems) = resolve(&capability(
            "            - method: GET\n              path: /channels/{conversation.apiChannel}/messages\n              query: { pinned: { ts: conversation.thread }, allowed: [limit] }\n",
        ));
        assert!(problems.is_empty());
        let http = sets[&id("gh.repo.read")]
            .constraints
            .http
            .as_ref()
            .expect("http");
        assert_eq!(http.allowed_hosts, ["api.github.com"]);
        let [template] = http.request_templates.as_slice() else {
            panic!("one template: {:?}", http.request_templates);
        };
        assert_eq!(
            template.to_string(),
            "GET /channels/{conversation.apiChannel}/messages"
        );
        assert_eq!(
            template.query.pinned.get("ts"),
            Some(&dekopon_capability::ChatSlot::ConversationThread)
        );

        for invalid in [
            "            - { method: GET, path: \"/channels/{conversation.guild}\" }\n",
            "            - { method: GET, path: /api, query: { pinnned: {} } }\n",
            "            - { method: GET, path: /api, query: { pinned: { c: conversation.container } } }\n",
        ] {
            assert!(
                serde_yaml::from_str::<BTreeMap<ProviderId, ProviderCapabilities>>(&capability(
                    invalid
                ))
                .is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn an_override_list_replaces_the_providers_rather_than_extending_it() {
        let (sets, _) = resolve(&format!(
            "{DEFAULTS}  capabilities:\n    gh.repo.read:\n      constraints: {{ http: {{ allowedHosts: [uploads.github.com] }} }}\n"
        ));
        let http = sets[&id("gh.repo.read")]
            .constraints
            .http
            .clone()
            .expect("http");
        assert_eq!(http.allowed_hosts, ["uploads.github.com"]);
    }

    #[test]
    fn trace_propagation_defaults_off_and_capabilities_override_the_provider_opt_in() {
        for (provider, capability, expected) in [
            ("", "{}", false),
            ("      propagateTrace: true\n", "{}", true),
            (
                "      propagateTrace: true\n",
                "{propagateTrace: false}",
                false,
            ),
            ("", "{propagateTrace: true}", true),
        ] {
            let (sets, problems) = resolve(&format!(
                "{DEFAULTS}{provider}  capabilities:\n    gh.repo.read:\n      constraints: {{ http: {capability} }}\n"
            ));
            assert!(problems.is_empty());
            let http = sets[&id("gh.repo.read")]
                .constraints
                .http
                .as_ref()
                .expect("http");
            assert_eq!(http.propagate_trace, expected);
            let serialized = serde_json::to_value(http).expect("HTTP constraints serialize");
            assert_eq!(
                serialized.get("propagateTrace"),
                expected.then_some(&serde_json::Value::Bool(true))
            );
            assert_eq!(
                serde_json::from_value::<dekopon_capability::HttpConstraints>(serialized)
                    .expect("HTTP constraints round-trip"),
                *http
            );
        }
    }

    #[test]
    fn an_unlisted_http_command_and_a_listed_legacy_command_need_no_http_config() {
        let (_, problems) =
            resolve("gh: {constraints: {timeoutMs: 100}, capabilities: {gh.issue.comment: {}}}");
        assert!(problems.is_empty(), "{problems:?}");
    }

    #[test]
    fn every_missing_field_and_unknown_name_is_reported_at_once() {
        let (_, problems) = resolve(
            r"
gh:
  constraints: {}
  capabilities:
    gh.repo.read: {}
    gh.repo.delete: {}
absent:
  constraints: { timeoutMs: 1 }
",
        );
        assert!(problems.contains(&CapabilityProblem::MissingHttp {
            capability: id("gh.repo.read"),
        }));
        assert!(problems.contains(&CapabilityProblem::MissingField {
            capability: id("gh.repo.read"),
            field: "timeoutMs",
        }));
        assert!(problems.contains(&CapabilityProblem::UnknownCapability {
            provider: "gh".parse().expect("provider"),
            capability: id("gh.repo.delete"),
        }));
        assert!(problems.contains(&CapabilityProblem::UnknownProvider {
            provider: "absent".parse().expect("provider"),
        }));
    }
    #[test]
    fn signed_download_is_a_closed_optional_constraint_inherited_without_changing_hosts() {
        use dekopon_capability::SignedDownload;
        let base: HttpPatch = serde_yaml::from_str(
            "allowedHosts: [api.github.com]\nsignedDownload: github-actions-logs-v1\n",
        )
        .unwrap();
        let inherited = HttpPatch::default().over(&base);
        assert_eq!(
            inherited.signed_download,
            Some(SignedDownload::GithubActionsLogsV1)
        );
        assert_eq!(
            inherited.allowed_hosts,
            Some(vec!["api.github.com".to_owned()])
        );
        let absent: HttpPatch = serde_yaml::from_str("allowedHosts: [api.github.com]").unwrap();
        assert_eq!(absent.signed_download, None);
        assert!(serde_yaml::from_str::<HttpPatch>("signedDownload: arbitrary-hosts").is_err());
    }
}
