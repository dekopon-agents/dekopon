use super::{sanitize, sanitize_line};

#[test]
fn strips_control_sequences_but_keeps_structure() {
    let hostile = "title\u{1b}[2Koverwritten\u{9b}31m\u{202e}reversed\ttab\nline";
    let cleaned = sanitize(hostile);

    assert!(!cleaned.contains('\u{1b}'), "ESC survived");
    assert!(!cleaned.contains('\u{9b}'), "eight-bit CSI survived");
    assert!(!cleaned.contains('\u{202e}'), "bidi override survived");
    assert!(
        cleaned.contains('\t') && cleaned.contains('\n'),
        "tabs and newlines are the renderer's business"
    );
    assert!(cleaned.contains("title") && cleaned.contains("line"));
}

#[test]
fn line_rendering_collapses_whitespace_it_cannot_draw() {
    let line = sanitize_line("one\ttwo\nthree\u{1b}[A");
    assert_eq!(line, "one two three\u{fffd}[A");
}
