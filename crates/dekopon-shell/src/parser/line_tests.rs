use super::{Construct, ParseError, Refusal, SUBSTITUTION_PARSES, TooDeep, parse};
use crate::lexer::{LexError, TokenKind, VISITS};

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

const LIST: Refusal = Refusal::ListToElement;

const FORMS: [&str; 7] = [
    "a[0]=x",
    "a[$i]=x",
    "a[0]+=x",
    "a[1<<2]=x",
    "arr=(x)",
    "arr+=(x)",
    "arr+=()",
];

fn assert_array_assignment(script: &str) {
    assert!(
        matches!(
            first_assignment(script).value,
            crate::ast::Assigned::Element { .. } | crate::ast::Assigned::List(_)
        ),
        "{script:?}"
    );
}

fn assert_element(script: &str) {
    assert!(
        matches!(
            first_assignment(script).value,
            crate::ast::Assigned::Element { .. }
        ),
        "{script:?}"
    );
}

fn assert_lexical(script: &str, refusal: LexError) {
    assert_eq!(
        parse(script).expect_err("script is refused"),
        ParseError::lexical(1, refusal),
        "{script:?}"
    );
}

#[test]
fn element_and_compound_assignments_parse_as_such() {
    for form in FORMS {
        assert_array_assignment(&format!("\n{form}; echo done"));
    }
    for form in ["a[0]=()", "a[0]+=()", "a[0]=(x)"] {
        assert_refusal_line(&format!("\n{form}; echo done"), 2, LIST);
    }
}

#[test]
fn compound_assignments_hold_words_and_keyed_items_to_the_closing_paren() {
    let assignment = first_assignment("a=(x \"y z\" # comment )\n[2]=$v [k]+=w\n)");
    let crate::ast::Assigned::List(items) = assignment.value else {
        panic!("{assignment:?}");
    };
    use crate::ast::ListItem::{Keyed, Plain};
    assert!(
        matches!(
            items.as_slice(),
            [
                Plain(_),
                Plain(_),
                Keyed { append: false, .. },
                Keyed { append: true, .. }
            ]
        ),
        "{items:?}"
    );
    for (script, line, found) in [
        ("a=(x", 1, None),
        ("a=(x | y)", 1, Some(TokenKind::Pipe)),
        ("a=(x\n(y))", 2, Some(TokenKind::LeftParen)),
        ("a=(x; y)", 1, Some(TokenKind::Semicolon)),
    ] {
        assert_refusal_line(
            script,
            line,
            Refusal::UnclosedList {
                name: "a".to_owned(),
                found: super::Found(found),
            },
        );
    }
}

#[test]
fn array_assignments_before_a_command_are_refused() {
    for script in [
        "x=(a) cmd",
        "a[0]=x cmd",
        "y=1 a[0]=x cmd",
        "a+=() cmd >buf",
    ] {
        assert_refusal_line(script, 1, Refusal::ArrayBeforeCommand);
    }
    assert_array_assignment("a=(x) >buf");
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
        let script = format!("\na[{subscript}]=x; echo done");
        let program = parse(&script).unwrap_or_else(|error| panic!("{script:?}: {error}"));
        assert_eq!(program.statements.len(), 2, "{script:?}");
        assert_element(&script);
    }
    assert_refusal_line("\na[<(x)]=x; echo done", 2, Refusal::ProcessSubstitution);
}

#[test]
fn element_and_compound_assignments_parse_wherever_a_command_may_assign() {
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
        for form in FORMS {
            let script = format!("{before}{form}{after}");
            parse(&script).expect(&script);
        }
        for form in ["a[0]=()", "a[0]+=()"] {
            assert_refusal_line(&format!("{before}{form}{after}"), line, LIST);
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
        value: crate::ast::Assigned::Word(crate::ast::Word {
            parts: vec![crate::ast::WordPart::Literal("x".to_owned())],
        }),
        append: true,
    };
    for script in ["out+\\\n=x", "ou\\\nt+=x"] {
        assert_eq!(first_assignment(script), append, "{script:?}");
    }
    for form in ["a[0]\\\n=x", "a[0]+\\\n=x", "a\\\n[0]=x"] {
        assert_element(form);
    }
    for form in ["arr+\\\n=()", "arr=\\\n(x)"] {
        assert_array_assignment(form);
    }
    assert_refusal_line("a[0]\\\n=()", 1, LIST);
}

fn wrap(shape: &str, innermost: &str, depth: usize) -> String {
    (0..depth).fold(innermost.to_owned(), |inner, _| shape.replace('X', &inner))
}

fn assert_one_pass(script: &str) {
    let visits = VISITS.get();
    assert!(
        visits <= 2 * script.len(),
        "{visits} character visits for {} bytes",
        script.len()
    );
}

#[test]
fn an_unclosed_subscript_is_refused_at_its_opening_line_in_one_pass() {
    let mut nested = format!("\n{}", wrap("a[${x:-{x}$(\nX)}]", ":", 10));
    nested.pop();
    for (script, line) in [("a[;\n".repeat(20_000), 1), (nested, 2)] {
        assert_eq!(
            parse(&script).expect_err("the subscript never closes"),
            ParseError::lexical(line, LexError::UnterminatedSubscript)
        );
        assert_one_pass(&script);
    }
}

#[test]
fn a_long_assignment_name_is_read_in_one_pass() {
    let name = "x".repeat(200_000);
    assert_eq!(first_assignment(&format!("{name}=1")).name, name);
}

#[test]
fn a_subscripts_expansions_are_checked_whether_or_not_it_is_assigned() {
    for script in [
        "a[$((1<<2))]=x",
        "a[\"$((1<<2))\"]+=x",
        "a[$((1<<2))] x",
        "a[\"$((1<<2))\"] x",
    ] {
        assert_refusal_line(script, 1, Refusal::ArithmeticBitwise);
    }
    for script in ["a[${i:-1<<2}]=x", "a[${i:-1<<2}] x"] {
        assert_lexical(
            script,
            LexError::OperatorInParameter {
                operator: Some(TokenKind::Less),
                character: '<',
            },
        );
    }
}

#[test]
fn a_subscripts_nested_expressions_never_open_a_here_document() {
    for script in [
        "a[${i:-n << \"0\n\"}]=x",
        "a[${i[n << \"$(echo 0 # )\n)\"]}]=x",
        "a[${x:-<<E}]=x",
    ] {
        assert_lexical(
            script,
            LexError::OperatorInParameter {
                operator: Some(TokenKind::Less),
                character: '<',
            },
        );
    }
    for script in [
        "a[${i:-n << \"$(if true)\"}]=x",
        "a[${i[n << \"$(if true)\"]}]=x",
    ] {
        assert_refusal_line(script, 1, MISSING_THEN);
    }
}

#[test]
fn an_unsupported_modifier_is_read_from_its_first_character() {
    for (script, colon, other) in [
        ("a[${i:\"0\"}]=x", true, '"'),
        ("a[\"${i:\"0\"}\"]=x", true, '"'),
        ("a[${i:}]=x", true, '}'),
        ("a[${i^\"]\"}]=x", false, '^'),
    ] {
        assert_lexical(
            script,
            LexError::UnsupportedParameter {
                name: "i".to_owned(),
                colon,
                other,
            },
        );
    }
    assert_refusal_line("a[${i:$(if true)}]=x", 1, MISSING_THEN);
    assert_eq!(
        parse("a[${i:\"0\"}] x").expect_err("an ordinary word's modifier is checked"),
        ParseError::lexical(
            1,
            LexError::UnsupportedParameter {
                name: "i".to_owned(),
                colon: true,
                other: '"',
            }
        )
    );
}

#[test]
fn a_subscripts_refused_constructs_end_where_their_own_grammar_ends_them() {
    for script in [
        "a[`echo ]`]=x",
        "a[\"`echo ]`\"]=x",
        "a[${x:-`echo }`}]=x",
        "a[${i[`echo ]`]}]=x",
        "a[$(( `echo )` ))]=x",
    ] {
        assert_lexical(script, LexError::Backtick);
    }
    for script in ["a[$[ \"]\" ]]=x", "a[${x:-$[}]}]=x"] {
        assert_lexical(script, LexError::BracketArithmetic);
    }
    assert_refusal_line(
        "a[$(( \"${x:-\"}\"}\" ))]=x",
        1,
        Refusal::ArithmeticCharacter { character: '"' },
    );
    assert_refusal_line("a[$(($'\\''))]=x", 1, Refusal::ExpectedArithmeticVariable);
    for script in ["a[<(echo ])]=x", "a[x>(echo ])]=x", "a[<<<(echo ])]=x"] {
        assert_refusal_line(script, 1, Refusal::ProcessSubstitution);
    }
    for script in ["a[<<(:)]=x", "a[><(:)]=x"] {
        assert_element(script);
    }
    assert_refusal_line("a[<(if true)]=x", 1, MISSING_THEN);
    assert_refusal_line("a[<(:)] x", 1, Refusal::ProcessSubstitution);
    assert_refusal_line("a[<\\\n(if true)]=x", 2, MISSING_THEN);
    assert_refusal_line("a[<<(echo ])]=x", 1, Refusal::UnexpectedRightParen);
    assert_eq!(
        parse("a[`echo ]`] x").expect_err("an ordinary word's backtick is refused"),
        ParseError::lexical(1, LexError::Backtick)
    );
}

#[test]
fn a_line_continuation_keeps_angle_brackets_paired() {
    for pair in ["<<", "<>", "><", ">>"] {
        let (first, second) = pair.split_at(1);
        for joined in ["\\\n", "\\\n\\\n"] {
            assert_element(&format!("a[{first}{joined}{second}(if true)]=x"));
        }
        assert_element(&format!("a[[{first}\\\n{second}(if true)]]=x"));
        assert_refusal_line(
            &format!("a[{first}\\\n{second}(echo ])]=x"),
            2,
            Refusal::UnexpectedRightParen,
        );
    }
    assert_element("a[<\\\n<\\\n<\\\n<(if true)]=x");
    for script in [
        "a[<\\\n<\\\n<(if true)]=x",
        "a[<\\\n<<(if true)]=x",
        "a[<\\\n(if true)]=x",
    ] {
        assert_refusal_line(script, script.lines().count(), MISSING_THEN);
    }
}

#[test]
fn bracket_arithmetic_reads_angle_brackets_as_expression_text() {
    for script in [
        "a[$[<(if true)]]=x",
        "a[$[>(if true)]]=x",
        "a[$[1<(2*(3))]]=x",
        "a[${x:-$[<(if true)]}]=x",
        "a[\"$[<(if true)]\"]=x",
        "a[${x[$[<(if true)]]}]=x",
        "a[$[$[<(if true)]]]=x",
        "a[$(( \"$[<(if true)]\" ))]=x",
        "a[$[ ${x:-<(if true)} ]]=x",
        "a[$[ ${x[<(if true)]} ]]=x",
        "a[$[ ${x:-${y:-<(if true)}} ]]=x",
    ] {
        assert_lexical(script, LexError::BracketArithmetic);
    }
    for script in [
        "a[$[ \"${x:-<(if true)}\" ]]=x",
        "a[$[ ${x:-\"${y:-<(if true)}\"} ]]=x",
        "a[$[ $(( \"${x:-<(if true)}\" )) ]]=x",
    ] {
        assert_refusal_line(script, 1, MISSING_THEN);
    }
    assert_eq!(
        parse("a[$[<(echo ])]]=x").expect_err("the bracket closes at its first `]`"),
        ParseError::lexical(1, LexError::BracketArithmetic)
    );
}

#[test]
fn a_process_substitution_in_a_parameter_is_parsed_as_a_nested_command() {
    for modifier in [
        "x:-", "x-", "x:=", "x:?", "x:+", "x#", "x%", "x/", "x^", "x,", "x@", "x:", "!x", "#x",
    ] {
        for script in [
            format!("a[${{{modifier}<(if true)}}]=x"),
            format!("a[\"${{{modifier}<(if true)}}\"]=x"),
            format!("a[${{{modifier}>(if true)}}]=x"),
        ] {
            assert_refusal_line(&script, 1, MISSING_THEN);
        }
    }
    for script in [
        "a[${x[<(if true)]}]=x",
        "a[${x:-<<<(if true)}]=x",
        "a[${x:->><(if true)}]=x",
        "a[${x:->&<(if true)}]=x",
        "a[${x:-&>(if true)}]=x",
        "a[${x[&>(if true)]}]=x",
        "a[${x:-|>(if true)}]=x",
        "a[${x:->>>(if true)}]=x",
        "a[${x[<>>(if true)]}]=x",
        "a[${x:-<>>(if true)}]=x",
        "a[${x:-\\<<(if true)}]=x",
    ] {
        assert_refusal_line(script, 1, MISSING_THEN);
    }
    for script in ["a[${x:-<(echo })]}]=x", "a[${x:-<(echo # '\n)}]=x"] {
        assert_refusal_line(script, 1, Refusal::ProcessSubstitution);
    }
    let less = Some(TokenKind::Less);
    let more = Some(TokenKind::Redirect {
        source: crate::ast::Stream::Stdout,
        append: false,
    });
    for (script, operator, character) in [
        ("a[${x:-<<(if true)}]=x", less.clone(), '<'),
        ("a[${x:-&>>(if true)}]=x", Some(TokenKind::Ampersand), '&'),
        ("a[${x:->>>>(if true)}]=x", more.clone(), '>'),
        ("a[${x:->|(if true)}]=x", more, '>'),
        ("a[${x:-<\\\n<(if true)}]=x", less, '<'),
    ] {
        assert_lexical(
            script,
            LexError::OperatorInParameter {
                operator,
                character,
            },
        );
    }
    assert_element("a[${x:-\"<(if true)\"}]=x");
    for script in ["echo ${x:-<(if true)}", "echo ${x[>(if true)]}"] {
        assert_refusal_line(script, 1, Refusal::ProcessSubstitution);
    }
}

#[test]
fn a_double_quote_in_arithmetic_is_charged_to_the_nesting_depth() {
    let nested = wrap("$((\"X\"))", "1", 40);
    for script in [format!("echo {nested}"), format!("a[{nested}]=x")] {
        assert_eq!(
            parse(&script).expect_err("forty quoted arithmetic levels are too deep"),
            ParseError::TooDeep {
                line: 1,
                refusal: TooDeep::Parameter
            }
        );
    }
}

#[test]
fn each_substitution_in_nested_subscripts_is_parsed_once() {
    let ten = wrap("a[${x:-{x}$(X)}]", ":", 10);
    assert_eq!(ten.len(), 151);
    let payload = "true; ".repeat(200);
    let deep = ["a[\"${x:-'\"'\"\"}$(X)\"'}\"]", "a[${x:-{}$(X)}}]"];
    for (script, parses) in [
        (ten, 10),
        (wrap("a[$(X)]", ":", 24), 24),
        (wrap("a[${x:-{}[}]$(X)]", &payload, 16), 16),
        (wrap(deep[0], &payload, 11), 11),
        (wrap(deep[1], &payload, 11), 11),
        (wrap("a[$((b[$(X)]))]", ":", 10), 10),
        (wrap("((b[$( X)]++))", &payload, 10), 10),
    ] {
        parse(&script).unwrap_or_else(|error| panic!("{script:?}: {error}"));
        assert_eq!(SUBSTITUTION_PARSES.get(), parses, "{script:?}");
    }
    for shape in deep {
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
fn a_subscript_reads_each_character_a_bounded_number_of_times() {
    let ones = "1".repeat(2_000);
    let threes = "3".repeat(2_000);
    let less = "<".repeat(2_000);
    let more = ">".repeat(2_000);
    for script in [
        wrap("a[${x:-{x}$(X\n)}]", &"true; ".repeat(2_000), 10),
        format!("a[${{x:-{ones}{less}}}]=x"),
        format!("a[${{x[{ones}{less}]}}]=x"),
        format!("a[${{x:-{threes}{more}}}]=x"),
        format!("a[{}]=x", "<\\\n".repeat(2_000)),
        format!("a[${{x:-{}}}]=x", "<\\\n".repeat(2_000)),
        format!("a[${{x:-{less}{more}}}]=x"),
        wrap("((a[$( X\n)]++))", &"true; ".repeat(2_000), 10),
        format!("(({}))", vec!["a[b[c]]"; 60].join("+")),
        format!("((a[{}]))", "x[1]".repeat(2_000)),
        format!("(({}1))", "a[1]=".repeat(20)),
    ] {
        if let Err(error) = parse(&script) {
            assert!(
                matches!(
                    error,
                    ParseError::Lex {
                        refusal: LexError::OperatorInParameter { .. },
                        ..
                    }
                ),
                "{error}"
            );
        }
        assert_one_pass(&script);
    }
}

#[test]
fn a_subscripts_nested_expansions_keep_their_own_quotes_newlines_and_substitutions() {
    parse("a[${i[0\n+0]}]=x").expect("a newline inside an index");
    assert_lexical("a[${i[ \n]}]=x", LexError::EmptyIndex);
    for script in [
        "a[$(( $(echo 0 # )\n) + 1 ))]=x",
        "a[\"$(( $(echo 0 # )\n) + 1 ))\"]+=x",
    ] {
        assert_refusal_line(script, 1, Refusal::ExpectedArithmeticVariable);
    }
    assert_refusal_line("a[${i[$(if true)]}]=x", 1, MISSING_THEN);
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
    parse("case x in\na[) a[0]=x;; esac").expect("an element assignment in a case body");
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
