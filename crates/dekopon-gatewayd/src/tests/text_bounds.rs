use super::*;

#[test]
fn untrusted_inbound_text_is_bounded_before_it_reaches_a_model() {
    let short = "hello";
    assert_eq!(bound_inbound(short), short);

    let long = "é".repeat(MAX_INBOUND_TEXT_BYTES);
    let bounded = bound_inbound(&long);
    assert!(
        bounded.len() <= MAX_INBOUND_TEXT_BYTES + 64,
        "{}",
        bounded.len()
    );
    assert!(bounded.ends_with("[message truncated by the gateway]"));
}

#[test]
fn a_long_answer_keeps_its_beginning_and_its_conclusion() {
    let answer = format!("BEGIN{}END", "x".repeat(MAX_OUTBOUND_TEXT_BYTES * 2));
    let bounded = bound_outbound(&answer);

    assert!(
        bounded.len() <= MAX_OUTBOUND_TEXT_BYTES,
        "{}",
        bounded.len()
    );
    assert!(bounded.starts_with("BEGIN"), "{bounded}");
    assert!(bounded.ends_with("END"), "{bounded}");
    assert!(bounded.contains("truncated by the gateway"), "{bounded}");
}

#[test]
fn a_chunk_never_splits_a_character_and_prefers_a_line_break() {
    let text = format!("{}\n{}", "a".repeat(100), "🦀".repeat(2_048));
    let chunks = crate::transport::split_message(&text, 4_096, crate::transport::TextUnit::Utf16);

    assert_eq!(chunks.len(), 2);
    assert_eq!(
        chunks[0],
        format!("{}\n", "a".repeat(100)),
        "the split fell on the newline rather than mid-line"
    );
    assert_eq!(chunks.concat(), text);
    assert!(
        chunks
            .iter()
            .all(|chunk| chunk.encode_utf16().count() <= 4_096)
    );
}

#[test]
fn an_empty_answer_still_becomes_one_post() {
    assert_eq!(
        crate::transport::split_message("", 4_096, crate::transport::TextUnit::Utf16),
        vec!["[empty response]".to_owned()]
    );
}
