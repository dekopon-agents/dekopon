pub(crate) mod shared {
    use crate::asset::AssetSourceRef;

    pub(crate) const MAX_INBOUND_TEXT_BYTES: usize = dekopon_agent::arrival::Shown::MAX_BYTES;
    pub(crate) const MAX_OUTBOUND_TEXT_BYTES: usize = 8 * 1024;
    pub(crate) const MAX_ASSETS_PER_MESSAGE: usize = 32;

    pub(crate) fn byte_limit(mime: &str, source: Option<&AssetSourceRef>) -> u64 {
        let top = mime.split_once('/').map_or(mime, |(top, _)| top).trim();
        let gateway_media = match source {
            Some(AssetSourceRef::WhatsApp { .. } | AssetSourceRef::Telegram { .. }) => {
                top.eq_ignore_ascii_case("audio") || top.eq_ignore_ascii_case("video")
            }
            Some(
                AssetSourceRef::Fauxlack { .. }
                | AssetSourceRef::Slack { .. }
                | AssetSourceRef::Discord { .. }
                | AssetSourceRef::Generated { .. },
            )
            | None => false,
        };
        if gateway_media {
            dekopon_core::asset::MAX_DECODED_ASSET_BYTES as u64
        } else {
            dekopon_model::asset::MAX_ATTACHMENT_BYTES as u64
        }
    }
}

pub(crate) mod slack {
    pub(in crate::transport) const MAX_ATTACHMENTS: usize = 10;
    // files.completeUploadExternal documents no maximum for its files array, so one share stays
    // within the 10 files Slack's composer allows in one message.
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
    pub(in crate::transport) const MAX_IMAGE_BLOCKS: usize = 4;
    // All of one message's markdown blocks together: https://docs.slack.dev/reference/block-kit/blocks/markdown-block/
    pub(in crate::transport) const MARKDOWN_MAX_CHARS: usize = 12_000;
    // Slack counts every start, append and stop of one stream toward this: https://docs.slack.dev/reference/methods/chat.appendStream/
    pub(crate) const STREAM_MAX_CHARS: usize = MARKDOWN_MAX_CHARS;
    pub(in crate::transport) const PLAIN_MAX_CHARS: usize = 4_000;
    // Below the 4,000 that `chat.update` takes, since Slack rewrites more than `slack_length` knows of: https://docs.slack.dev/reference/methods/chat.update/
    pub(in crate::transport) const NOTIFICATION_MAX_LENGTH: usize = 3_000;
    // Not checked here: Slack cuts a message's text at 40,000 characters: https://docs.slack.dev/reference/methods/chat.postMessage/
    // Not checked here: Slack takes a file of up to 1 GB: https://slack.com/help/articles/201330736-Add-files-to-Slack
}

pub(super) mod discord {
    pub(in crate::transport) const MAX_ATTACHMENTS: usize = 10;
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
    pub(in crate::transport) const MAX_MESSAGE_CHARS: usize = 2_000;
    pub(in crate::transport) const MAX_DESCRIPTION: usize = 4_096;
}

pub(super) mod telegram {
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 4;
    pub(in crate::transport) const MAX_MESSAGE_CHARS: usize = 4_096;
    pub(in crate::transport) const MAX_STREAM_CHARS: usize = 4_000;
    pub(in crate::transport) const MAX_MEDIA_CAPTION_CHARS: usize = 1_024;
}

pub(super) mod whatsapp {
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 4;
    pub(in crate::transport) const MAX_WHATSAPP_TEXT_CHARS: usize = 4096;
    pub(in crate::transport) const MAX_CAPTION_CHARS: usize = 1024;
    pub(in crate::transport) const MAX_IMAGE_BYTES: usize = 5_000_000;
    pub(in crate::transport) const MAX_MEDIA_BYTES: usize = 16_000_000;
}

pub(super) mod webhook {
    pub(in crate::transport) const MAX_WEBHOOK_BODY_BYTES: usize = 256 * 1024;
    // Meta sends WhatsApp bodies of up to 3 MB and GitHub bodies of up to 25 MB; a larger one than
    // this is refused.
}

pub(crate) mod fauxlack {
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
    // The gateway writes the sender and the file list into the same prompt allowance.
    pub(crate) const MAX_TEXT_BYTES: usize = super::shared::MAX_INBOUND_TEXT_BYTES - 1024;
}
