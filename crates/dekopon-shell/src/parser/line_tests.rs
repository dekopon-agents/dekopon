use super::{Construct, ParseError, Refusal, TooDeep, parse};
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

const ELEMENT: Refusal = Refusal::ElementAssignment;

const ARRAY: Refusal = Refusal::ArrayLiteral;

const FORMS: [(&str, Refusal); 9] = [
    ("a[0]=x", ELEMENT),
    ("a[$i]=x", ELEMENT),
    ("a[0]+=x", ELEMENT),
    ("a[1<<2]=x", ELEMENT),
    ("arr=(x)", ARRAY),
    ("arr+=(x)", ARRAY),
    ("arr+=()", ARRAY),
    ("a[0]=()", ELEMENT),
    ("a[0]+=()", ELEMENT),
];

#[test]
fn element_and_compound_assignments_are_refused_as_such() {
    for (form, refusal) in FORMS {
        assert_refusal_line(&format!("\n{form}; echo done"), 2, refusal);
    }
}

#[test]
fn a_subscript_is_read_whole_before_any_operator_quote_or_comment() {
    for subscript in [
        "1 + 1",
        "(1)",
        "1 | 2",
        "1 & 2",
        "1 && 2",
        "1 || 2",
        "1 > 2",
        "1 >> 2",
        "1 < 2",
        "1 << 2",
        "1<<2",
        "1<<<2",
        "x;y",
        "x;&y",
        "x<&y",
        "x>&y",
        "x&>&y",
        "{x}",
        "<(x)",
        "x #y",
        "\"]\"",
        "'['",
        "1\n+1",
        "${i:-]}",
        "$(echo ])",
        "\"$(echo \"]\")\"",
        "$(echo [)",
        "${i:-[}",
        "$(echo x # ]\n)",
        "$(cat <<E\n]\nE\n)",
    ] {
        assert_refusal_line(&format!("\na[{subscript}]=x; echo done"), 2, ELEMENT);
    }
}

#[test]
fn element_and_compound_assignments_are_refused_wherever_a_command_may_assign() {
    for (before, after, line) in [
        ("f() {\n", "\n}", 2),
        ("x=$(", ")", 1),
        ("echo hi | ", "", 1),
        ("y=1 ", "", 1),
        (">buf ", "", 1),
        ("2>&1 ", "", 1),
        ("<<E ", "\nbody\nE\n", 1),
        ("y=1 >buf ", "", 1),
        ("for i in 1; do ", "; done", 1),
        ("if true; then ", "; fi", 1),
        ("case y in y) ", ";; esac", 1),
        ("{ ", "; }", 1),
        ("true && ", "", 1),
    ] {
        for (form, refusal) in FORMS {
            assert_refusal_line(&format!("{before}{form}{after}"), line, refusal);
        }
    }
}

fn first_assignment(script: &str) -> crate::ast::Assignment {
    let program = parse(script).expect(script);
    let crate::ast::Statement::List(list) = &program.statements[0] else {
        panic!("{script}: {program:?}");
    };
    let crate::ast::Command::Simple(command) = &list.first.commands[0] else {
        panic!("{script}: {program:?}");
    };
    command.assignments[0].clone()
}

#[test]
fn line_continuations_inside_a_name_or_operator_are_joined_first() {
    let append = crate::ast::Assignment {
        name: "out".to_owned(),
        value: crate::ast::Word {
            parts: vec![crate::ast::WordPart::Literal("x".to_owned())],
        },
        append: true,
    };
    for script in ["out+\\\n=x", "ou\\\nt+=x"] {
        assert_eq!(first_assignment(script), append, "{script:?}");
    }
    for (form, refusal) in [
        ("a[0]\\\n=x", ELEMENT),
        ("a[0]+\\\n=x", ELEMENT),
        ("a\\\n[0]=x", ELEMENT),
        ("a[0]\\\n=()", ELEMENT),
        ("arr+\\\n=()", ARRAY),
        ("arr=\\\n(x)", ARRAY),
    ] {
        assert_refusal_line(form, 1, refusal);
    }
}

#[test]
fn an_unclosed_subscript_is_refused_at_its_opening_line_in_one_pass() {
    assert_eq!(
        parse(&"a[;\n".repeat(20_000)).expect_err("the subscript never closes"),
        ParseError::lexical(1, LexError::UnterminatedSubscript)
    );
}

#[test]
fn a_long_assignment_name_is_read_in_one_pass() {
    let name = "x".repeat(200_000);
    assert_eq!(first_assignment(&format!("{name}=1")).name, name);
}

#[test]
fn a_subscripts_expansions_are_checked_only_when_it_is_not_assigned() {
    for script in ["a[$((1<<2))]=x", "a[${i:-1<<2}]=x", "a[\"$((1<<2))\"]+=x"] {
        assert_refusal_line(script, 1, ELEMENT);
    }
    for script in ["a[$((1<<2))] x", "a[\"$((1<<2))\"] x"] {
        assert_refusal_line(script, 1, Refusal::ArithmeticBitwise);
    }
    assert_eq!(
        parse("a[${i:-1<<2}] x").expect_err("an ordinary word's expansion is checked"),
        ParseError::lexical(1, LexError::InputDuplication)
    );
}

#[test]
fn a_substitution_in_a_subscript_is_parsed_once() {
    let nested = (0..24).fold(":".to_owned(), |inner, _| format!("a[$({inner})]"));
    parse(&nested).expect("nested subscripts that assign nothing are command words");
}

#[test]
fn a_subscripts_nested_expansions_keep_their_own_quotes_newlines_and_substitutions() {
    for script in [
        "a[${i[0\n+0]}]=x",
        "a[$(( $(echo 0 # )\n) + 1 ))]=x",
        "a[\"$(( $(echo 0 # )\n) + 1 ))\"]+=x",
    ] {
        assert_refusal_line(script, 1, ELEMENT);
    }
    assert_refusal_line("a[${i[$(if true)]}]=x", 1, MISSING_THEN);
}

#[test]
fn nested_unassigned_subscripts_parse_in_linear_time() {
    let wrap = |shape: &str, innermost: &str, depth: usize| {
        (0..depth).fold(innermost.to_owned(), |inner, _| shape.replace('X', &inner))
    };
    let payload = "true; ".repeat(200);
    let shapes = [
        ("a[${x:-{}[}]$(X)]", 16),
        ("a[\"${x:-'\"'\"\"}$(X)\"'}\"]", 11),
        ("a[${x:-{}$(X)}}]", 11),
    ];
    let mut scripts = vec![wrap("a[${x:-{x}$(X)}]", ":", 10)];
    scripts.extend(shapes.map(|(shape, limit)| wrap(shape, &payload, limit)));
    for script in scripts {
        parse(&script).unwrap_or_else(|error| panic!("{script:?}: {error}"));
    }
    for (shape, _) in &shapes[1..] {
        assert_eq!(
            parse(&wrap(shape, &payload, 16)).expect_err(shape),
            ParseError::TooDeep {
                line: 1,
                refusal: TooDeep::Parameter
            }
        );
    }
}

#[test]
fn brackets_outside_assignment_position_keep_their_meaning() {
    for script in [
        "echo out+\\\n=x a[0]\\\n=x",
        "echo ${x:-a[}",
        "case ab in\n  a[b]) echo m;;\nesac",
        "echo if a[; out+=x",
        "for i in if a[; do out+=x; done",
        "[[ a == a && a[ == 'a[' ]]; out+=x",
        "echo >if a[",
        "a[1 + 1] x",
    ] {
        parse(script).unwrap_or_else(|error| panic!("{script:?}: {error}"));
    }
    assert_refusal_line("case x in\na[) a[0]=x;; esac", 2, ELEMENT);
    assert_eq!(
        parse("echo a[1<<2]=x").expect_err("an argument's `<<` opens a here-document"),
        ParseError::lexical(
            1,
            LexError::UnterminatedHereDocument {
                delimiter: "2".to_owned()
            }
        )
    );
}

#[test]
fn reserved_words_and_braces_stand_only_where_a_command_starts() {
    for (script, refusal) in [
        (
            "x=1 if true; then echo y; fi",
            Refusal::UnexpectedReserved { other: "then" },
        ),
        (
            ">f if true; then :; fi",
            Refusal::UnexpectedReserved { other: "then" },
        ),
        (
            "for i in x do echo $i; done",
            Refusal::ExpectedReserved {
                expected: "do",
                context: Construct::For,
            },
        ),
        ("{ echo hi }", Refusal::ExpectedGroupClose),
        (
            "f() { echo hi }",
            Refusal::ExpectedFunctionClose {
                name: "f".to_owned(),
            },
        ),
    ] {
        assert_refusal_line(script, 1, refusal);
    }
}

#[test]
fn a_refusal_later_on_a_header_line_beats_a_body_error() {
    for (script, refusal) in [
        (
            "cat <<A <<B <input\nx\nA\n\n$(if true)\nB\n",
            Refusal::MultipleHereDocuments,
        ),
        (
            "cat <<A; }\nx\n$(if true)\nA\n",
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
        "cat <<A <<B; }; ",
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
