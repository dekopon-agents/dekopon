use dekopon_broker_protocol::{AssetEncoding, HeicDerivation, HeicFormat, RetainedHeic};
use dekopon_capability::ExecutionConstraints;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::asset::{AssetInputs, AssetOutputs};

pub(crate) struct Conversion<'a> {
    source: u64,
    format: HeicFormat,
    artifact_sha256: &'a str,
    retained: Option<RetainedHeic>,
}

impl<'a> Conversion<'a> {
    pub(crate) fn for_invocation(
        artifact_sha256: &'a str,
        input: &Value,
        constraints: &ExecutionConstraints,
        assets: &AssetInputs,
    ) -> Option<Self> {
        let grant = constraints.asset.as_ref()?;
        if !grant.attach
            || constraints.http.is_some()
            || constraints.storage.is_some()
            || constraints.secret_use.is_some()
            || assets.streams.as_ref()?.stdin.is_some()
        {
            return None;
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Input<'a> {
            source: &'a str,
            #[serde(default = "default_format")]
            format: HeicFormat,
        }

        let Input { source, format } = Input::deserialize(input).ok()?;
        let id: u64 = source.strip_prefix("chat-asset:")?.parse().ok()?;
        if source != format!("chat-asset:{id}") {
            return None;
        }
        let row = assets
            .rows
            .iter()
            .zip(&assets.descriptors)
            .map(|(row, _)| row)
            .find(|row| row.id == id && row.encoding == AssetEncoding::Identity)?;
        let retained = row
            .heic_conversions
            .as_ref()?
            .iter()
            .find(|candidate| {
                candidate.derivation.format == format
                    && candidate.derivation.artifact_sha256 == artifact_sha256
                    && candidate.id != id
                    && display_format(format, &candidate.content_type).is_some()
                    && candidate.derivation.width > 0
                    && candidate.derivation.height > 0
            })
            .cloned();
        Some(Self {
            source: id,
            format,
            artifact_sha256,
            retained,
        })
    }

    pub(crate) fn reuse_receipt(&self) -> Option<String> {
        let asset = self.retained.as_ref()?;
        let format = display_format(self.format, &asset.content_type)?;
        let receipt = json!({
            "format": format,
            "width": asset.derivation.width,
            "height": asset.derivation.height,
            "bytes": asset.bytes,
            "assetNote": {"id": asset.id, "contentType": asset.content_type, "bytes": asset.bytes}
        });
        Some(format!("{receipt}\n"))
    }

    // The conversion receipt is a small JSON line. Only a successful call with exactly
    // one matching attachment can establish provenance.
    pub(crate) fn mark_output(&self, outputs: &mut AssetOutputs, stdout: &[u8]) {
        #[derive(Deserialize)]
        struct Receipt<'a> {
            format: &'a str,
            width: u32,
            height: u32,
            bytes: u64,
        }

        let [attachment] = outputs.attached.as_mut_slice() else {
            return;
        };
        let Ok(receipt) = serde_json::from_slice::<Receipt<'_>>(stdout) else {
            return;
        };
        if !outputs.removed.is_empty()
            || !outputs.sent.is_empty()
            || attachment.encoding != AssetEncoding::Identity
            || display_format(self.format, &attachment.content_type) != Some(receipt.format)
            || attachment.bytes != receipt.bytes
            || receipt.width == 0
            || receipt.height == 0
        {
            return;
        }
        attachment.heic_derivation = Some(HeicDerivation {
            source: self.source,
            format: self.format,
            artifact_sha256: self.artifact_sha256.to_owned(),
            width: receipt.width,
            height: receipt.height,
        });
    }
}

fn display_format(requested: HeicFormat, content_type: &str) -> Option<&'static str> {
    match (requested, content_type) {
        (_, "image/png") => Some("png"),
        (HeicFormat::Auto, "image/jpeg") => Some("jpeg"),
        _ => None,
    }
}

fn default_format() -> HeicFormat {
    HeicFormat::Png
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_broker_protocol::{AssetRow, NewAsset, Streams};
    use dekopon_capability::AssetConstraints;

    fn inputs() -> AssetInputs {
        let (_reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
        AssetInputs {
            rows: vec![AssetRow {
                id: 3,
                content_type: "image/heic".to_owned(),
                encoding: AssetEncoding::Identity,
                bytes: Some(15),
                origin: "chat".to_owned(),
                sent: false,
                heic_conversions: Some(vec![RetainedHeic {
                    derivation: HeicDerivation {
                        source: 1,
                        format: HeicFormat::Auto,
                        artifact_sha256: "a".repeat(64),
                        width: 64,
                        height: 48,
                    },
                    id: 2,
                    content_type: "image/jpeg".to_owned(),
                    bytes: 17,
                }]),
            }],
            descriptors: vec![std::fs::File::open("/dev/null").unwrap().into()],
            streams: Some(Streams {
                stdin: None,
                stdout: writer.into(),
            }),
            ..AssetInputs::default()
        }
    }

    fn constraints(attach: bool) -> ExecutionConstraints {
        ExecutionConstraints {
            asset: Some(AssetConstraints {
                attach,
                ..AssetConstraints::default()
            }),
            ..ExecutionConstraints::default()
        }
    }

    #[test]
    fn reuse_matches_authorized_source_format_and_loaded_artifact() {
        let assets = inputs();
        let grant = constraints(true);
        let digest = "a".repeat(64);
        let auto = json!({"source":"chat-asset:3","format":"auto"});
        let receipt = Conversion::for_invocation(&digest, &auto, &grant, &assets)
            .unwrap()
            .reuse_receipt()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&receipt).unwrap(),
            json!({"format":"jpeg","width":64,"height":48,"bytes":17,
                "assetNote":{"id":2,"contentType":"image/jpeg","bytes":17}})
        );

        let png = json!({"source":"chat-asset:3"});
        for (artifact, input) in [("another artifact", &auto), (digest.as_str(), &png)] {
            assert!(
                Conversion::for_invocation(artifact, input, &grant, &assets)
                    .unwrap()
                    .reuse_receipt()
                    .is_none()
            );
        }
        let denied_attach = constraints(false);
        let invalid = json!({"source":"chat-asset:3","format":null});
        let absent_asset = json!({"source":"chat-asset:1","format":"auto"});
        for (input, grant) in [
            (&auto, &denied_attach),
            (&invalid, &grant),
            (&absent_asset, &grant),
        ] {
            assert!(Conversion::for_invocation(&digest, input, grant, &assets).is_none());
        }
        let mut legacy = assets;
        legacy.rows[0].heic_conversions = None;
        assert!(Conversion::for_invocation(&digest, &auto, &grant, &legacy).is_none());
    }

    #[test]
    fn auto_can_record_alpha_png_and_requires_a_matching_attachment_receipt() {
        let assets = inputs();
        let digest = "upgraded artifact";
        let input = json!({"source":"chat-asset:3","format":"auto"});
        let conversion =
            Conversion::for_invocation(digest, &input, &constraints(true), &assets).unwrap();
        let mut output = AssetOutputs {
            attached: vec![NewAsset {
                descriptor: 0,
                content_type: "image/png".to_owned(),
                encoding: AssetEncoding::Identity,
                bytes: 24,
                sha256: "d".repeat(64),
                heic_derivation: None,
            }],
            ..AssetOutputs::default()
        };
        conversion.mark_output(
            &mut output,
            br#"{"format":"png","width":64,"height":48,"bytes":25}"#,
        );
        assert!(output.attached[0].heic_derivation.is_none());
        conversion.mark_output(
            &mut output,
            br#"{"format":"png","width":64,"height":48,"bytes":24}"#,
        );
        assert_eq!(
            output.attached[0].heic_derivation,
            Some(HeicDerivation {
                source: 3,
                format: HeicFormat::Auto,
                artifact_sha256: digest.to_owned(),
                width: 64,
                height: 48,
            })
        );
    }
}
