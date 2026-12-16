use crate::tests::*;

pub(crate) const SUBJECT: &str = "drn:tel:number::16034700182";

pub(crate) fn subject() -> Subject {
    SUBJECT.parse().expect("canonical subject fixture")
}

pub(crate) fn private_conversation_key(
    transport: &str,
    conversation: &str,
    subject: &str,
) -> ConversationKey {
    ConversationKey::private(
        &"reviewer".parse().expect("valid agent fixture"),
        transport,
        conversation,
        &subject.parse().expect("canonical subject fixture"),
    )
}

pub(crate) fn secret(byte: u8) -> CacheKeySecret {
    CacheKeySecret::from_bytes([byte; 32])
}
