use crate::tests::*;

pub(crate) fn generated_image() -> GeneratedImage {
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.extend_from_slice(b"kitty pixels");
    GeneratedImage::from_png(png).expect("generated PNG fixture")
}

pub(crate) fn generated_video() -> GeneratedImage {
    GeneratedImage::new(
        dekopon_model::asset::DiskBlob::from_bytes(b"mp4\0frames").expect("spooled MP4"),
        "video/mp4".into(),
        dekopon_broker_protocol::AssetEncoding::Identity,
    )
}

pub(crate) fn generated_images(count: usize) -> Vec<GeneratedImage> {
    (0..count).map(|_| generated_image()).collect()
}

pub(crate) fn text_of(text: &dekopon_model::text::Text) -> String {
    use std::os::unix::fs::FileExt as _;
    match text {
        dekopon_model::text::Text::Owned(text) => text.clone(),
        dekopon_model::text::Text::File { file, offset, len } => {
            let mut escaped = vec![0; usize::try_from(*len).expect("slice length")];
            file.read_exact_at(&mut escaped, *offset)
                .expect("journal slice");
            let mut quoted = b"\"".to_vec();
            quoted.extend_from_slice(&escaped);
            quoted.push(b'"');
            serde_json::from_slice(&quoted).expect("an escaped JSON string")
        }
        dekopon_model::text::Text::Opaque(source) => format!("[opaque {} B]", source.len()),
    }
}

pub(crate) fn message_text(message: &ModelMessage) -> (String, String) {
    use dekopon_model::replay::ReplayMessage;
    match message {
        ModelMessage::Journal { message } => match message {
            ReplayMessage::User(texts) => ("user".into(), texts.iter().map(text_of).collect()),
            ReplayMessage::Assistant { content, .. } => (
                "assistant".into(),
                content.as_ref().map(text_of).unwrap_or_default(),
            ),
            ReplayMessage::Tool { text, .. } => ("tool".into(), text_of(text)),
        },
        ModelMessage::System { .. }
        | ModelMessage::User { .. }
        | ModelMessage::Assistant { .. }
        | ModelMessage::ToolResults { .. } => {
            let value = serde_json::to_value(message).expect("a message serializes");
            (
                value["role"].as_str().unwrap_or_default().to_owned(),
                value["content"].as_str().unwrap_or_default().to_owned(),
            )
        }
    }
}

pub(crate) fn pretend_reply(post: u64) -> ReplyTarget {
    ReplyTarget::Fauxlack {
        server: "acme".into(),
        container: "dev".into(),
        thread: None,
        asked: format!("m{post}"),
    }
}

pub(crate) fn pretend_target(post: u64) -> LivenessTarget {
    LivenessTarget::Fauxlack {
        server: "acme".into(),
        container: "dev".into(),
        thread: None,
        asked: format!("m{post}"),
    }
}

pub(crate) fn message(text: &str) -> InboundMessage {
    InboundMessage {
        comment: None,
        control_text: None,
        request_name: None,
        slack_private_follow: false,
        slack_room_text: None,
        trigger_instructions: None,
        transport: "dev".to_owned(),
        transport_kind: dekopon_broker_protocol::ChatTransportKind::Local,
        subject: dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: None,
            id: "dev".to_owned(),
            thread: None,
        },
        message_id: MessageId::Native("0123456789abcdef0123456789abcdef-1-1".to_owned()),
        text: text.to_owned(),
        assets: Vec::new(),
        addressed: None,
        mentions_only_others: false,
        thread_continuation: None,
        reply: pretend_reply(1),
        liveness: None,
        receive_span: tracing::Span::none(),
        received_at: tokio::time::Instant::now(),
        arrival: None,
        tracking: Default::default(),
        asset_overflow: false,
        input_refusal: None,
    }
}

pub(crate) fn slack_thread_continuation(inherited: bool) -> ThreadContinuation {
    ThreadContinuation {
        claim: ThreadClaim::Slack {
            team_id: "t0123abc".to_owned(),
            channel_id: "c0123abc".to_owned(),
            thread_ts: "1700000000.000001".to_owned(),
            user_id: "u9xyz".to_owned(),
        },
        inherited,
    }
}

pub(crate) fn owned_slack_message(text: &str, inherited: bool) -> InboundMessage {
    InboundMessage {
        comment: None,
        control_text: None,
        request_name: None,
        slack_private_follow: false,
        slack_room_text: None,
        trigger_instructions: None,
        transport: "workspace-slack".to_owned(),
        transport_kind: dekopon_broker_protocol::ChatTransportKind::Slack,
        subject: dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u9xyz"
                .parse()
                .expect("Slack subject fixture"),
        )
        .expect("one-form subject"),
        conversation: Conversation {
            kind: ConversationKind::Thread,
            container: Some("t0123abc".to_owned()),
            id: "c0123abc".to_owned(),
            thread: Some("1700000000.000001".to_owned()),
        },
        message_id: MessageId::Native("1700000000.000002".to_owned()),
        text: text.to_owned(),
        assets: Vec::new(),
        addressed: Some(!inherited),
        mentions_only_others: false,
        thread_continuation: Some(slack_thread_continuation(inherited)),
        reply: ReplyTarget::Slack {
            channel: "c0123abc".to_owned(),
            thread_ts: Some("1700000000.000001".to_owned()),
        },
        liveness: None,
        receive_span: tracing::Span::none(),
        received_at: tokio::time::Instant::now(),
        arrival: None,
        tracking: Default::default(),
        asset_overflow: false,
        input_refusal: None,
    }
}

pub(crate) fn cancel(subject: &str, via: CancelVia) -> crate::transport::CancelRequest {
    crate::transport::CancelRequest {
        transport: "dev".to_owned(),
        place: crate::transport::StopPlace::Key("dev".to_owned()),
        subject: subject.to_owned(),
        via,
    }
}

pub(crate) fn message_from(subject: &str, text: &str) -> InboundMessage {
    InboundMessage {
        subject: dekopon_core::AttestedSubject::one(subject.parse().expect("subject"))
            .expect("canonical subject fixture"),
        ..message(text)
    }
}

pub(crate) fn in_channel(mut inbound: InboundMessage) -> InboundMessage {
    inbound.conversation.kind = ConversationKind::Channel;
    inbound
}
