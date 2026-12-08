use dekopon_broker_protocol::{Derivation, DerivedAsset};
use dekopon_capability::ExecutionConstraints;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use crate::asset::{AssetInputs, AssetOutputs};

#[derive(Clone, Copy)]
pub(crate) struct Origin<'a> {
    pub(crate) provider: &'a str,
    pub(crate) capability: &'a str,
    pub(crate) artifact_sha256: &'a str,
    pub(crate) settings: Option<&'a str>,
}

pub(crate) struct Derivable {
    source: u64,
    key: String,
    retained: Option<DerivedAsset>,
}

impl Derivable {
    pub(crate) fn for_invocation(
        origin: &Origin<'_>,
        input: &Value,
        constraints: &ExecutionConstraints,
        assets: &AssetInputs,
    ) -> Option<Self> {
        if assets.streams.as_ref()?.stdin.is_some() {
            return None;
        }
        let [row] = assets.rows.as_slice() else {
            return None;
        };
        let offered = row.derived.as_ref()?;
        // The gateway offers only results derived from the same bytes, so the key leaves out
        // which asset number carried them and a re-imported copy still matches.
        let input = without_reference(input, &format!("chat-asset:{}", row.id));
        let canonical = json!([
            origin.provider,
            origin.capability,
            origin.artifact_sha256,
            origin.settings,
            constraints,
            input,
        ]);
        let key: String = Sha256::digest(canonical.to_string().as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let retained = offered
            .iter()
            .find(|candidate| candidate.id != row.id && candidate.derivation.key == key)
            .cloned();
        Some(Self {
            source: row.id,
            key,
            retained,
        })
    }

    pub(crate) const fn retained(&self) -> Option<&DerivedAsset> {
        self.retained.as_ref()
    }

    pub(crate) fn mark_output(self, outputs: &mut AssetOutputs, stdout: &[u8]) {
        let [attachment] = outputs.attached.as_mut_slice() else {
            return;
        };
        if !outputs.removed.is_empty() || !outputs.sent.is_empty() {
            return;
        }
        let Ok(stdout) = std::str::from_utf8(stdout) else {
            return;
        };
        attachment.derivation = Some(Derivation {
            source: self.source,
            key: self.key,
            stdout: stdout.to_owned(),
        });
    }
}

fn without_reference(input: &Value, reference: &str) -> Value {
    match input {
        Value::String(text) if text == reference => Value::String("chat-asset:".to_owned()),
        Value::Array(items) => items
            .iter()
            .map(|item| without_reference(item, reference))
            .collect(),
        Value::Object(fields) => fields
            .iter()
            .map(|(name, value)| (name.clone(), without_reference(value, reference)))
            .collect(),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => input.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_broker_protocol::{AssetEncoding, AssetRow, Streams};

    fn inputs(id: u64, stdin: bool) -> AssetInputs {
        let (_reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
        let (_peer, piped) = std::os::unix::net::UnixStream::pair().unwrap();
        AssetInputs {
            rows: vec![AssetRow {
                id,
                content_type: "image/jpeg".to_owned(),
                encoding: AssetEncoding::Identity,
                bytes: Some(1),
                origin: "chat".to_owned(),
                sent: false,
                derived: Some(Vec::new()),
            }],
            streams: Some(Streams {
                stdin: stdin.then(|| piped.into()),
                stdout: writer.into(),
            }),
            ..AssetInputs::default()
        }
    }

    fn key(origin: &Origin<'_>, timeout_ms: u64, id: u64) -> String {
        let constraints = ExecutionConstraints {
            timeout_ms,
            ..ExecutionConstraints::default()
        };
        let input = json!({"source": format!("chat-asset:{id}"), "format": "png"});
        Derivable::for_invocation(origin, &input, &constraints, &inputs(id, false))
            .unwrap()
            .key
    }

    #[test]
    fn the_key_ignores_the_source_number_and_follows_everything_else_that_shapes_the_result() {
        let origin = Origin {
            provider: "stand-in",
            capability: "stand-in.convert",
            artifact_sha256: "artifact",
            settings: None,
        };
        let base = key(&origin, 100, 3);
        assert_eq!(key(&origin, 100, 9), base);
        for changed in [
            key(&origin, 200, 3),
            key(
                &Origin {
                    settings: Some("{}"),
                    ..origin
                },
                100,
                3,
            ),
            key(
                &Origin {
                    artifact_sha256: "upgraded",
                    ..origin
                },
                100,
                3,
            ),
            key(
                &Origin {
                    capability: "stand-in.other",
                    ..origin
                },
                100,
                3,
            ),
        ] {
            assert_ne!(changed, base);
        }
        let input = json!({"source": "chat-asset:3"});
        let constraints = ExecutionConstraints::default();
        assert!(
            Derivable::for_invocation(&origin, &input, &constraints, &inputs(3, true)).is_none()
        );
    }
}
