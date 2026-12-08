use super::{Construct, ParseError, Refusal, parse};
use crate::lexer::{LexError, TokenKind};

const MISSING_THEN: Refusal = Refusal::ExpectedReserved {
    expected: "then",
    context: Construct::If,
};

fn assert_refusal_line(script: &str, line: usize, refusal: Refusal) {
    assert_eq!(
        parse(script).expect_err("script is refused"),
        ParseError::refused(line, refusal)
    );
}

#[test]
fn command_substitution_refusal_has_absolute_line_three() {
    assert_refusal_line("\n\necho $(if true)", 3, MISSING_THEN);
}

#[test]
fn parameter_word_refusal_has_absolute_line_three() {
    assert_refusal_line("\n\necho ${x:-$(if true)}", 3, MISSING_THEN);
}

#[test]
fn here_document_body_refusal_has_absolute_line_three() {
    assert_refusal_line("cat <<E\n\n$(if true)\nE\n", 3, MISSING_THEN);
}

#[test]
fn parameter_index_refusal_has_absolute_line_three() {
    assert_refusal_line("\n\necho ${x[$(if true)]}", 3, MISSING_THEN);
}

#[test]
fn nested_arithmetic_refusal_has_absolute_line_three() {
    assert_refusal_line(
        "\n\necho $(echo $(( 1 & 2 )))",
        3,
        Refusal::ArithmeticBitwise,
    );
}

#[test]
fn arithmetic_in_a_multiline_word_uses_its_absolute_line() {
    assert_refusal_line(
        "echo prefix\"first\nsecond\n$(( 1 & 2 ))\"",
        3,
        Refusal::ArithmeticBitwise,
    );
}

#[test]
fn arithmetic_scanning_preserves_the_offending_characters_line() {
    assert_refusal_line("echo $(( &\n\n1 ))", 1, Refusal::ArithmeticBitwise);
}

#[test]
fn each_pending_here_document_uses_its_actual_body_line() {
    assert_refusal_line("cat <<A <<B\nx\nA\n\n$(if true)\nB\n", 5, MISSING_THEN);
}

#[test]
fn a_backtick_after_a_case_pattern_close_on_a_header_line_is_refused_on_that_line() {
    assert_eq!(
        parse("cat <<EOF; case a in a) `x`").expect_err("script is refused"),
        ParseError::lexical(1, LexError::Backtick)
    );
}

#[test]
fn a_backtick_after_a_function_close_on_a_header_line_is_refused_on_that_line() {
    assert_eq!(
        parse("cat <<EOF; f() `x`").expect_err("script is refused"),
        ParseError::lexical(1, LexError::Backtick)
    );
}

#[test]
fn a_backtick_after_completed_here_documents_is_refused_on_its_own_line() {
    assert_eq!(
        parse("cat <<EOF; cat <<'END'; f() { true; }\nhi\nEOF\nEND\n`x`")
            .expect_err("script is refused"),
        ParseError::lexical(5, LexError::Backtick)
    );
}

#[test]
fn a_refusal_later_on_a_header_line_beats_a_body_error() {
    for (script, refusal) in [
        (
            "cat <<A <<B <input\nx\nA\n\n$(if true)\nB\n",
            Refusal::MultipleHereDocuments,
        ),
        (
            "cat <<A }\nx\n$(if true)\nA\n",
            Refusal::UnexpectedToken {
                kind: TokenKind::RightBrace,
            },
        ),
        (
            "cat <<A ;;\nx\n$(if true)\nA\n",
            Refusal::UnexpectedToken {
                kind: TokenKind::DoubleSemicolon,
            },
        ),
        (
            "echo $(cat <<A ;;\nx\n$(if true)\nA\n)",
            Refusal::UnexpectedToken {
                kind: TokenKind::DoubleSemicolon,
            },
        ),
    ] {
        assert_eq!(
            parse(script).expect_err(script),
            ParseError::refused(1, refusal),
            "{script}"
        );
    }
}

#[test]
fn a_second_header_refused_in_a_substitution_beats_a_body_error_after_an_inner_close() {
    let refusals = [
        "cat <<A <<B <input; ",
        "cat <<A <<B }; ",
        "cat <<A <<B ;; ",
        "cat <<A <<B |; ",
        "cat <<A <<B; g() { true; } & ",
        "cat <<A <<B; 1f() { true; }; ",
    ];
    let inner_closes = ["f() { true; }", "case x in x) true;; esac", "[[ ( x ) ]]"];
    let header_lines = refusals
        .iter()
        .flat_map(|refusal| inner_closes.map(|inner| format!("{refusal}{inner}")))
        .chain(["case x in x) cat <<A <<B <input;; y) true;; esac".to_owned()]);
    for header_line in header_lines {
        let script = format!("echo $({header_line}\nx\nA\n$(if true)\nB\n)");
        assert_eq!(
            parse(&script).expect_err(&script),
            ParseError::refused(1, Refusal::MultipleHereDocuments),
            "{script}"
        );
    }
}
