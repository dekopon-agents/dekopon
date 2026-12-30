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
        let mut at = Vec::new();
        let input = without_reference(
            input,
            &format!("chat-asset:{}", row.id),
            &mut String::new(),
            &mut at,
        );
        let canonical = json!([
            origin.provider,
            origin.capability,
            origin.artifact_sha256,
            origin.settings,
            constraints,
            input,
            at,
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

// Each replaced reference's JSON pointer joins the key, so a literal "chat-asset:" elsewhere in
// the input cannot stand in for the source.
fn without_reference(
    input: &Value,
    reference: &str,
    path: &mut String,
    at: &mut Vec<String>,
) -> Value {
    match input {
        Value::String(text) if text == reference => {
            at.push(path.clone());
            Value::String("chat-asset:".to_owned())
        }
        Value::Array(items) => items
            .iter()
            .enumerate()
            .map(|(index, item)| nested(item, &index.to_string(), reference, path, at))
            .collect(),
        Value::Object(fields) => fields
            .iter()
            .map(|(name, value)| {
                let token = name.replace('~', "~0").replace('/', "~1");
                (name.clone(), nested(value, &token, reference, path, at))
            })
            .collect(),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => input.clone(),
    }
}

fn nested(
    value: &Value,
    token: &str,
    reference: &str,
    path: &mut String,
    at: &mut Vec<String>,
) -> Value {
    let length = path.len();
    path.push('/');
    path.push_str(token);
    let value = without_reference(value, reference, path, at);
    path.truncate(length);
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_broker_protocol::{AssetEncoding, AssetRow, NewAsset, Streams};

    const ORIGIN: Origin<'static> = Origin {
        provider: "stand-in",
        capability: "stand-in.convert",
        artifact_sha256: "artifact",
        settings: None,
    };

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

    fn derivable(origin: &Origin<'_>, timeout_ms: u64, id: u64, input: &Value) -> Derivable {
        let constraints = ExecutionConstraints {
            timeout_ms,
            ..ExecutionConstraints::default()
        };
        Derivable::for_invocation(origin, input, &constraints, &inputs(id, false)).unwrap()
    }

    fn key(origin: &Origin<'_>, timeout_ms: u64, id: u64, format: &str) -> String {
        let input = json!({"source": format!("chat-asset:{id}"), "format": format});
        derivable(origin, timeout_ms, id, &input).key
    }

    #[test]
    fn the_key_ignores_the_source_number_and_follows_everything_else_that_shapes_the_result() {
        let base = key(&ORIGIN, 100, 3, "png");
        assert_eq!(key(&ORIGIN, 100, 9, "png"), base);
        for changed in [
            key(&ORIGIN, 100, 3, "auto"),
            key(&ORIGIN, 200, 3, "png"),
            key(
                &Origin {
                    provider: "other",
                    ..ORIGIN
                },
                100,
                3,
                "png",
            ),
            key(
                &Origin {
                    settings: Some("{}"),
                    ..ORIGIN
                },
                100,
                3,
                "png",
            ),
            key(
                &Origin {
                    artifact_sha256: "upgraded",
                    ..ORIGIN
                },
                100,
                3,
                "png",
            ),
            key(
                &Origin {
                    capability: "stand-in.other",
                    ..ORIGIN
                },
                100,
                3,
                "png",
            ),
        ] {
            assert_ne!(changed, base);
        }
        let input = json!({"source": "chat-asset:3"});
        let constraints = ExecutionConstraints::default();
        assert!(
            Derivable::for_invocation(&ORIGIN, &input, &constraints, &inputs(3, true)).is_none()
        );
    }

    #[test]
    fn a_literal_reference_text_elsewhere_in_the_input_cannot_stand_in_for_the_source() {
        let first = json!({"source": "chat-asset:3", "label": "chat-asset:"});
        let swapped = json!({"source": "chat-asset:", "label": "chat-asset:3"});
        assert_ne!(
            derivable(&ORIGIN, 100, 3, &first).key,
            derivable(&ORIGIN, 100, 3, &swapped).key
        );
    }

    #[test]
    fn only_one_attachment_and_no_other_effect_with_text_stdout_records_a_derivation() {
        let attached = |count: usize| {
            (0..count)
                .map(|descriptor| NewAsset {
                    descriptor: descriptor as u32,
                    content_type: "image/png".to_owned(),
                    encoding: AssetEncoding::Identity,
                    bytes: 1,
                    sha256: String::new(),
                    derivation: None,
                })
                .collect::<Vec<_>>()
        };
        let input = json!({"source": "chat-asset:3"});
        let marked = |outputs: AssetOutputs, stdout: &[u8]| {
            let mut outputs = outputs;
            derivable(&ORIGIN, 100, 3, &input).mark_output(&mut outputs, stdout);
            outputs
                .attached
                .iter()
                .any(|asset| asset.derivation.is_some())
        };
        let one = || AssetOutputs {
            attached: attached(1),
            ..AssetOutputs::default()
        };
        assert!(marked(one(), b"done\n"));
        assert!(!marked(one(), &[0xff, 0xfe]));
        assert!(!marked(
            AssetOutputs {
                attached: attached(2),
                ..AssetOutputs::default()
            },
            b"done\n"
        ));
        assert!(!marked(
            AssetOutputs {
                removed: vec![1],
                ..one()
            },
            b"done\n"
        ));
        assert!(!marked(
            AssetOutputs {
                sent: vec![dekopon_broker_protocol::AssetSend::Unnamed(1)],
                ..one()
            },
            b"done\n"
        ));
    }
}
