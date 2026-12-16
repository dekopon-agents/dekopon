use crate::tests::*;

pub(crate) fn pending(name: &str, mime: &str, size: u64) -> PendingAsset {
    PendingAsset {
        name: name.to_owned(),
        mime: mime.to_owned(),
        size: Some(size),
        source: Some(AssetSourceRef::Slack {
            file_id: format!("F-{name}"),
            url: format!("https://files.slack.com/f/{name}"),
        }),
    }
}

pub(crate) fn asset_store() -> AssetStore {
    AssetStore::new(4, Duration::from_secs(600))
}

pub(crate) fn fetchable(registered: &asset::Registered, inputs: asset::NativeInputs) -> bool {
    registered
        .inventory
        .iter()
        .any(|asset| asset.is_fetchable(inputs))
}
