use super::ifs::compare;

#[test]
fn appends_and_assignments_after_redirections_match_bash() {
    for script in [
        r#"for f in a b; do out+="$f "; done; probe args "files: $out""#,
        r#"n=5; n+=3; probe args "$n""#,
        r#"unset u; u+=x; probe args "$u""#,
        r#"s=a; s+=$s; s+="$s"; probe args "$s""#,
        r#"x=1; x+=2 probe args "$x"; probe args "$x""#,
        r#"2>&1 out+=x; probe args "$out""#,
        "out+\\\n=x; probe args \"$out\"",
        r#"probe args if a[; out+=x; probe args "$out""#,
    ] {
        compare(script);
    }
}

#[test]
fn an_append_reads_the_variable_after_its_word_is_expanded_as_in_bash() {
    for script in [
        r#"unset x; x+=${x:=a}; probe args "$x""#,
        r#"x=; x+=${x:=a}; probe args "$x""#,
        r#"f() { probe args "$x"; }; x=; x+=${x:=a} f; probe args "$x""#,
        r#"f() { probe args "$x"; }; unset x; x+=${x:=a} f; probe args "$x""#,
        r#"g() { probe args "$x"; }; f() { local x; x+=${x:=a} g; }; f"#,
        r#"g() { probe args "$x"; }; f() { local x; x+=p${x:=a}q g; }; f"#,
        r#"g() { probe args "$x"; }; f() { local x=1; unset x; x+=${x:=a} g; }; f"#,
    ] {
        compare(script);
    }
}

#[test]
fn braces_outside_command_position_are_words_as_in_bash() {
    for script in [
        "probe args {",
        "probe args a }",
        "{ probe args a; }",
        "if true; then probe args { ; fi",
    ] {
        compare(script);
    }
}
