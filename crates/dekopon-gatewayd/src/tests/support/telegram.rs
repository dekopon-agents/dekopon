use crate::tests::*;

pub(crate) const TELEGRAM_BOT_TOKEN: &str = "12345:test-token";

pub(crate) fn telegram(endpoint: &str) -> crate::transport::telegram::TelegramTransport {
    crate::transport::telegram::TelegramTransport::new(
        "tg".to_owned(),
        endpoint.to_owned(),
        TELEGRAM_BOT_TOKEN.to_owned(),
    )
    .expect("telegram transport builds")
}

pub(crate) fn telegram_handler(
    updates: Vec<Value>,
) -> impl Fn(&str, &str) -> Value + Send + Sync + 'static {
    move |path, _body| {
        if path.contains("getMe") {
            return json!({"ok": true, "result": {"id": 1, "is_bot": true, "username": "dekopon_bot"}});
        }
        if path.contains("offset=0") {
            return json!({"ok": true, "result": updates.clone()});
        }
        json!({"ok": true, "result": []})
    }
}

pub(crate) fn telegram_message(user: i64, is_bot: bool, message_id: i64, text: &str) -> Value {
    telegram_chat_message(42, "private", user, is_bot, message_id, text)
}

pub(crate) fn telegram_chat_message(
    chat: i64,
    kind: &str,
    user: i64,
    is_bot: bool,
    message_id: i64,
    text: &str,
) -> Value {
    json!({
        "message_id": message_id,
        "from": {"id": user, "is_bot": is_bot, "username": "someone"},
        "chat": {"id": chat, "type": kind},
        "text": text
    })
}
