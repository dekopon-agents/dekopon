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
                | AssetSourceRef::Generated { .. }
                | AssetSourceRef::Local { .. },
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
    // Slack's composer takes up to 10 files: https://slack.com/help/articles/201330736-Add-files-to-Slack
    pub(in crate::transport) const MAX_ATTACHMENTS: usize = 10;
    // files.completeUploadExternal documents no maximum for its files array, so one share stays
    // within the 10 files Slack's composer allows in one message.
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
    pub(in crate::transport) const MAX_IMAGE_BLOCKS: usize = 4;
    // All of one message's markdown blocks together: https://docs.slack.dev/reference/block-kit/blocks/markdown-block/
    pub(in crate::transport) const MARKDOWN_MAX_CHARS: usize = 12_000;
    // Slack counts every start, append and stop of one stream toward this: https://docs.slack.dev/reference/methods/chat.appendStream/
    pub(crate) const STREAM_MAX_CHARS: usize = MARKDOWN_MAX_CHARS;
    // chat.postMessage recommends at most 4,000 characters of `text`: https://docs.slack.dev/reference/methods/chat.postMessage/
    pub(in crate::transport) const PLAIN_MAX_CHARS: usize = 4_000;
    // Below the 4,000 that `chat.update` takes, since Slack rewrites more than `slack_length` knows of: https://docs.slack.dev/reference/methods/chat.update/
    pub(in crate::transport) const NOTIFICATION_MAX_LENGTH: usize = 3_000;
    // Not checked here: Slack cuts a message's text at 40,000 characters: https://docs.slack.dev/reference/methods/chat.postMessage/
    // Not checked here: Slack takes a file of up to 1 GB: https://slack.com/help/articles/201330736-Add-files-to-Slack
}

pub(super) mod discord {
    // Discord takes no eleventh file on one message (error 30015): https://docs.discord.com/developers/topics/opcodes-and-status-codes#json
    pub(in crate::transport) const MAX_ATTACHMENTS: usize = 10;
    // Discord refuses an eleventh file on one message (error 30015): https://docs.discord.com/developers/topics/opcodes-and-status-codes#json
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
    // A message's `content`: https://docs.discord.com/developers/resources/message#create-message
    pub(in crate::transport) const MAX_MESSAGE_CHARS: usize = 2_000;
    // An embed's `description`: https://docs.discord.com/developers/resources/message#embed-object-embed-limits
    pub(in crate::transport) const MAX_DESCRIPTION: usize = 4_096;
    // Not checked here: one message's embeds hold 6,000 characters together: https://docs.discord.com/developers/resources/message#embed-object-embed-limits
    // Not checked here: a file is at most 20 MiB unless the server is boosted: https://docs.discord.com/developers/reference#uploading-files
    // Not checked here: a request that sends a message is at most 25 MiB: https://docs.discord.com/developers/resources/message#create-message
}

pub(super) mod telegram {
    // Each attachment is its own message, so the count bounds how many messages one reply posts.
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 4;
    // A message's `text`, after its entities are parsed: https://core.telegram.org/bots/api#sendmessage
    pub(in crate::transport) const MAX_MESSAGE_CHARS: usize = 4_096;
    pub(in crate::transport) const MAX_STREAM_CHARS: usize = 4_000;
    // A `caption`, after its entities are parsed: https://core.telegram.org/bots/api#sendphoto
    pub(in crate::transport) const MAX_MEDIA_CAPTION_CHARS: usize = 1_024;
    // Not checked here: a bot can download a file of up to 20 MB: https://core.telegram.org/bots/api#getfile
    // Not checked here: a bot can upload a photo of up to 10 MB and another file of up to 50 MB: https://core.telegram.org/bots/api#sending-files
}

pub(super) mod whatsapp {
    // Each attachment is its own message, so the count bounds how many messages one reply posts.
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 4;
    // A text message's body: https://developers.facebook.com/documentation/business-messaging/whatsapp/messages/text-messages
    pub(in crate::transport) const MAX_WHATSAPP_TEXT_CHARS: usize = 4096;
    // A media message's caption: https://developers.facebook.com/documentation/business-messaging/whatsapp/messages/image-messages
    pub(in crate::transport) const MAX_CAPTION_CHARS: usize = 1024;
    // Meta takes 5 MB of a picture: https://developers.facebook.com/documentation/business-messaging/whatsapp/business-phone-numbers/media
    pub(in crate::transport) const MAX_IMAGE_BYTES: usize = 5_000_000;
    // Meta takes 16 MB of audio or video: https://developers.facebook.com/documentation/business-messaging/whatsapp/business-phone-numbers/media
    pub(in crate::transport) const MAX_MEDIA_BYTES: usize = 16_000_000;
    // Not checked here: Meta takes 100 MB of a document, and carries no file over that: https://developers.facebook.com/documentation/business-messaging/whatsapp/business-phone-numbers/media
    // Not checked here: a sticker is at most 100 KB, or 500 KB when it moves: https://developers.facebook.com/documentation/business-messaging/whatsapp/business-phone-numbers/media
}

pub(super) mod webhook {
    pub(in crate::transport) const MAX_WEBHOOK_BODY_BYTES: usize = 256 * 1024;
    // Not checked here: Meta sends WhatsApp bodies of up to 3 MB: https://developers.facebook.com/documentation/business-messaging/whatsapp/webhooks/overview
    // Not checked here: GitHub sends bodies of up to 25 MB: https://docs.github.com/en/webhooks/webhook-events-and-payloads#payload-cap
}

pub(super) mod local {
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
}

pub(super) mod fauxlack {
    pub(in crate::transport) const ATTACHMENTS_PER_REPLY: u8 = 10;
}

pub(crate) mod local_and_fauxlack {
    // The gateway writes the sender and the file list into the same prompt allowance.
    pub(crate) const MAX_TEXT_BYTES: usize = super::shared::MAX_INBOUND_TEXT_BYTES - 1024;
}
