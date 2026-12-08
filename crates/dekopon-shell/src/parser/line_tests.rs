use super::{Construct, ParseError, Refusal, parse};
use crate::lexer::LexError;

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
fn append_assignment_is_refused_on_its_line() {
    assert_refusal_line("out=\nout+=x", 2, Refusal::AppendAssignment);
}

#[test]
fn array_append_is_refused_as_an_append() {
    assert_refusal_line("arr+=(x)", 1, Refusal::AppendAssignment);
}

#[test]
fn element_assignment_is_refused() {
    assert_refusal_line("a[0]=x", 1, Refusal::ElementAssignment);
}

#[test]
fn element_assignment_with_an_expanded_index_is_refused() {
    assert_refusal_line("a[$i]=x", 1, Refusal::ElementAssignment);
}

#[test]
fn append_text_in_an_argument_still_parses() {
    parse("echo out+=x a[0]=x").expect("arguments are not assignments");
}

#[test]
fn element_assignment_with_a_spaced_index_is_refused() {
    assert_refusal_line("a[1 + 1]=x; echo done", 1, Refusal::ElementAssignment);
}

#[test]
fn element_assignment_with_a_parenthesized_index_is_refused() {
    assert_refusal_line("\na[(1)]=x", 2, Refusal::ElementAssignment);
}

#[test]
fn empty_array_append_is_refused_as_an_append() {
    assert_refusal_line("arr+=()", 1, Refusal::AppendAssignment);
}

#[test]
fn empty_element_array_assignments_are_refused_as_elements() {
    assert_refusal_line("a[0]=()", 1, Refusal::ElementAssignment);
    assert_refusal_line("a[0]+=()", 1, Refusal::ElementAssignment);
}

#[test]
fn empty_array_append_is_refused_inside_functions_and_substitutions() {
    assert_refusal_line("f() {\n  arr+=()\n}", 2, Refusal::AppendAssignment);
    assert_refusal_line("x=$(arr+=())", 1, Refusal::AppendAssignment);
}

#[test]
fn a_bracketed_command_word_without_an_assignment_still_parses() {
    parse("echo a[1 + 1]=x").expect("arguments are not assignments");
    parse("a[1 + 1] x").expect("a subscript closed without `=` is a command word");
}

#[test]
fn a_quoted_bracket_does_not_close_the_subscript() {
    assert_eq!(
        parse("a[\"]=x\"").expect_err("the subscript never closes"),
        ParseError::lexical(1, LexError::UnterminatedSubscript)
    );
}

#[test]
fn element_assignment_subscripts_are_not_command_syntax() {
    for subscript in [
        "1 | 2", "1 & 2", "1 && 2", "1 || 2", "1 > 2", "1 >> 2", "1 < 2", "1 << 2", "x;y", "{x}",
        "<(x)", "x #y", "\"]\"", "'['",
    ] {
        assert_refusal_line(
            &format!("\na[{subscript}]=x; echo done"),
            2,
            Refusal::ElementAssignment,
        );
    }
}

#[test]
fn element_assignment_subscripts_span_lines_from_the_opening_line() {
    assert_refusal_line("a[1\n+1]=x\necho done", 1, Refusal::ElementAssignment);
    assert_refusal_line("f() {\n  a[1 |\n2]+=x\n}", 2, Refusal::ElementAssignment);
}

#[test]
fn a_subscript_is_read_before_here_documents_and_operators() {
    for subscript in ["1<<2", "1<<<2", "x;&y", "x<&y", "x>&y", "x&>&y"] {
        assert_refusal_line(
            &format!("a[{subscript}]=x; echo done"),
            1,
            Refusal::ElementAssignment,
        );
    }
    for script in [
        "f() {\n  a[1<<2]=x\n}",
        "x=$(a[1<<2]=x)",
        "echo hi | a[1<<2]=x",
        "y=1 a[1<<2]=x",
    ] {
        let refusal = parse(script).expect_err("script is refused");
        assert!(
            matches!(
                refusal,
                ParseError::Refused {
                    refusal: Refusal::ElementAssignment,
                    ..
                }
            ),
            "{script:?}: {refusal:?}"
        );
    }
}

#[test]
fn brackets_inside_expansions_do_not_close_the_subscript() {
    for subscript in [
        "${i:-]}",
        "$(echo ])",
        "\"$(echo \"]\")\"",
        "$(echo [)",
        "${i:-[}",
        "$(echo x # ]\n)",
        "$(cat <<E\n]\nE\n)",
    ] {
        assert_refusal_line(
            &format!("a[{subscript}]=x; echo done"),
            1,
            Refusal::ElementAssignment,
        );
    }
}

#[test]
fn line_continuations_do_not_hide_an_assignment() {
    assert_refusal_line("out+\\\n=x", 1, Refusal::AppendAssignment);
    assert_refusal_line("ou\\\nt+=x", 1, Refusal::AppendAssignment);
    assert_refusal_line("arr+\\\n=()", 1, Refusal::AppendAssignment);
    assert_refusal_line("a[0]\\\n=x", 1, Refusal::ElementAssignment);
    assert_refusal_line("a[0]+\\\n=x", 1, Refusal::ElementAssignment);
    assert_refusal_line("a\\\n[0]=x", 1, Refusal::ElementAssignment);
    assert_refusal_line("a[0]\\\n=()", 1, Refusal::ElementAssignment);
}

#[test]
fn an_unclosed_subscript_stops_at_its_opening_line() {
    let script = "a[;\n".repeat(20_000);
    assert_eq!(
        parse(&script).expect_err("the subscript never closes"),
        ParseError::lexical(1, LexError::UnterminatedSubscript)
    );
}

#[test]
fn assignments_after_reserved_words_and_separators_are_refused() {
    for script in [
        "for i in 1; do a[$i]=x; done",
        "if true; then a[1 + 1]=x; fi",
        "while true; do out+=x; done",
        "case y in y) a[0]=x;; esac",
        "{ a[0]=x; }",
        "true && a[0]=x",
    ] {
        let refusal = parse(script).expect_err("script is refused");
        assert!(
            matches!(
                refusal,
                ParseError::Refused {
                    refusal: Refusal::AppendAssignment | Refusal::ElementAssignment,
                    ..
                }
            ),
            "{script:?}: {refusal:?}"
        );
    }
}

#[test]
fn brackets_outside_assignment_position_keep_their_meaning() {
    parse("case ab in\n  a[b]) echo m;;\nesac").expect("a case pattern is not an assignment");
    parse("echo ${x:-a[}").expect("a parameter word is not an assignment");
    parse("echo out+\\\n=x a[0]\\\n=x").expect("arguments are not assignments");
    assert!(matches!(
        parse("echo a[1<<2]=x").expect_err("an argument's `<<` starts a here-document"),
        ParseError::Lex {
            refusal: LexError::UnterminatedHereDocument { .. },
            ..
        }
    ));
}
