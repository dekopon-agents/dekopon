use std::collections::BTreeMap;

use dekopon_broker::{CapabilityRoute, ConstraintSet, DefaultSecretUse, EgressProfile};
use dekopon_capability::{
    AssetConstraints, EffectKind, ExecutionConstraints, HttpConstraints, RequestTemplate,
    SecretUseGrant, StorageConstraints,
};
use dekopon_core::{CapabilityId, ProviderId, RiskLevel};
use serde::Deserialize;
use thiserror::Error;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ProviderCapabilities {
    #[serde(deserialize_with = "deserialize_default_secret_use")]
    pub default_secret_use: Option<DefaultSecretUse>,
    pub constraints: Option<ConstraintsPatch>,
    pub capabilities: BTreeMap<CapabilityId, CapabilityConfig>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct CapabilityConfig {
    pub route: CapabilityRoute,
    #[serde(deserialize_with = "deserialize_default_secret_use")]
    pub default_secret_use: Option<DefaultSecretUse>,
    pub egress_profile: Option<EgressProfile>,
    pub constraints: ConstraintsPatch,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ConstraintsPatch {
    pub timeout_ms: Option<u64>,
    pub http: Option<HttpPatch>,
    pub storage: Option<StorageConstraints>,
    pub asset: Option<AssetConstraints>,
    pub secret_use: Option<SecretUseGrant>,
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

fn deserialize_default_secret_use<'de, D>(
    deserializer: D,
) -> Result<Option<DefaultSecretUse>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    DefaultSecretUse::deserialize(deserializer).map(Some)
}

impl ConstraintsPatch {
    fn over(&self, base: &Self) -> Self {
        Self {
            timeout_ms: self.timeout_ms.or(base.timeout_ms),
            http: match (&self.http, &base.http) {
                (Some(top), Some(bottom)) => Some(top.over(bottom)),
                (top, bottom) => top.clone().or_else(|| bottom.clone()),
            },
            storage: self.storage.clone().or_else(|| base.storage.clone()),
            asset: self.asset.clone().or_else(|| base.asset.clone()),
            secret_use: self.secret_use.clone().or_else(|| base.secret_use.clone()),
        }
    }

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
            Self::UnknownCapability { .. } | Self::MissingField { .. } => false,
        }
    }
}

pub struct ManifestCapability<'a> {
    pub id: &'a CapabilityId,
    pub effect: EffectKind,
    pub risk: RiskLevel,
}

pub fn constraint_sets<'a>(
    providers: &BTreeMap<ProviderId, ProviderCapabilities>,
    manifest: impl Fn(&ProviderId) -> Option<Vec<ManifestCapability<'a>>>,
) -> (
    BTreeMap<CapabilityId, ConstraintSet>,
    Vec<CapabilityProblem>,
) {
    let mut sets = BTreeMap::new();
    let mut problems = Vec::new();
    for (provider, block) in providers {
        let Some(declared) = manifest(provider) else {
            problems.push(CapabilityProblem::UnknownProvider {
                provider: provider.clone(),
            });
            continue;
        };
        for capability in block.capabilities.keys() {
            if !declared.iter().any(|candidate| candidate.id == capability) {
                problems.push(CapabilityProblem::UnknownCapability {
                    provider: provider.clone(),
                    capability: capability.clone(),
                });
            }
        }
        for capability in declared {
            let Some(listed) = block.capabilities.get(capability.id) else {
                continue;
            };
            let base = block.constraints.clone().unwrap_or_default();
            match listed.constraints.over(&base).complete(capability.id) {
                Ok(constraints) => {
                    sets.insert(
                        capability.id.clone(),
                        ConstraintSet {
                            egress_profile: listed.egress_profile.clone(),
                            default_secret_use: listed
                                .default_secret_use
                                .clone()
                                .or_else(|| block.default_secret_use.clone()),
                            route: listed.route,
                            provider: provider.clone(),
                            effect: capability.effect,
                            risk: capability.risk,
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
    use std::collections::{BTreeMap, BTreeSet};

    use dekopon_capability::EffectKind;
    use dekopon_core::{CapabilityId, ProviderId, RiskLevel};

    use super::{
        CapabilityConfig, CapabilityProblem, HttpPatch, ManifestCapability, ProviderCapabilities,
        constraint_sets,
    };

    #[test]
    fn default_secret_use_requires_a_secret_drn_and_a_closed_sink_and_rejects_null() {
        for sink in ["httpBearer", "httpBasic", "httpBot"] {
            let valid = serde_json::json!({"defaultSecretUse":{"drn":"drn:secret:skylight/token", "sink":sink}});
            assert!(
                serde_json::from_value::<CapabilityConfig>(valid)
                    .unwrap()
                    .default_secret_use
                    .is_some()
            );
        }
        assert!(
            serde_json::from_value::<CapabilityConfig>(serde_json::json!({}))
                .unwrap()
                .default_secret_use
                .is_none()
        );
        for invalid in [
            serde_json::json!({"defaultSecretUse":null}),
            serde_json::json!({"defaultSecretUse":{"drn":"bad", "sink":"httpBearer"}}),
            serde_json::json!({"defaultSecretUse":{"drn":"drn:com.xrl:secret:test:skylight/token", "sink":"httpBearer"}}),
            serde_json::json!({"defaultSecretUse":{"drn":"drn:secret:skylight/token", "sink":"httpDigest"}}),
        ] {
            assert!(serde_json::from_value::<CapabilityConfig>(invalid).is_err());
        }
    }

    #[test]
    fn an_egress_profile_reaches_every_agent_only_when_the_agents_key_is_absent() {
        let agents = |profile: &str| {
            serde_yaml::from_str::<CapabilityConfig>(&format!(
                "egressProfile:\n  drn: drn:secret:anthropic/claude\n{profile}"
            ))
            .map(|config| config.egress_profile.expect("a profile").agents)
        };
        assert_eq!(agents("").expect("every agent"), None);
        assert_eq!(
            agents("  agents: [builder]\n").expect("one agent"),
            Some(["builder".parse().expect("agent")].into())
        );
        for blank in ["  agents:\n", "  agents: []\n"] {
            assert_eq!(agents(blank).expect("no agent"), Some(BTreeSet::new()));
        }
        assert!(agents("  agents: null\n").is_err());
    }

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
        let (read, write) = (id("gh.repo.read"), id("gh.issue.comment"));
        constraint_sets(&providers, |provider| {
            (provider.as_str() == "gh").then(|| {
                vec![
                    ManifestCapability {
                        id: &read,
                        effect: EffectKind::ReadOnly,
                        risk: RiskLevel::Low,
                    },
                    ManifestCapability {
                        id: &write,
                        effect: EffectKind::ExternalWrite,
                        risk: RiskLevel::Medium,
                    },
                ]
            })
        })
    }

    const DEFAULTS: &str = r#"
gh:
  defaultSecretUse: { drn: "drn:secret:github/pat", sink: httpBearer }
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
        assert_eq!(read.effect, EffectKind::ReadOnly);
        assert_eq!(
            read.default_secret_use
                .as_ref()
                .map(|default| default.drn.as_str()),
            Some("drn:secret:github/pat")
        );
        let write = &sets[&id("gh.issue.comment")];
        let http = write.constraints.http.as_ref().expect("inherited http");
        assert_eq!(write.effect, EffectKind::ExternalWrite);
        assert_eq!(http.allowed_methods, ["GET", "POST"]);
        assert_eq!(http.allowed_hosts, ["api.github.com"]);
        assert_eq!(http.max_requests, 2);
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
