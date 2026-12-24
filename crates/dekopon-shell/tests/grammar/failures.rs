use super::{ExitCode, Limits, code, ifs::compare, output, run, run_with};

#[test]
fn a_substitution_ends_with_the_status_its_return_or_exit_named() {
    for (script, expected) in [
        (
            "f() { x=$(echo part; return 3) || return 1; echo \"ok $x\"; }; f",
            ("", 1),
        ),
        (
            "f() { x=$(echo part; return 3; echo no); echo \"$? $x\"; }; f",
            ("3 part", 0),
        ),
        (
            "f() { if x=$(return 3); then echo ok; else echo bad; fi; }; f",
            ("bad", 0),
        ),
        ("x=$(exit 4); echo $?", ("4", 0)),
        ("x=$(echo a; exit 4; echo b); echo \"$? $x\"", ("4 a", 0)),
        ("x=$(exit 4)", ("", 4)),
        (
            "x=$(y=$(exit 3); echo $?; exit 5); echo \"$? $x\"",
            ("5 3", 0),
        ),
        (
            "g() { echo a; exit 5; }; f() { x=$(g); echo \"$? $x\"; }; f",
            ("5 a", 0),
        ),
        ("x=$(while :; do exit 6; done); echo $?", ("6", 0)),
        ("echo \"$(echo a; exit 3)b\"; echo $?", ("ab\n0", 0)),
        ("f() { local x=$(false); echo $?; }; f", ("0", 0)),
        ("f() { local x=$(return 3); echo $?; }; f", ("0", 0)),
        (
            "x=no; printf 'a\\nb\\n' | while read line; do x=$line; done; echo \"$x\"",
            ("b", 0),
        ),
    ] {
        let outcome = run(script);
        assert_eq!(
            (outcome.output.as_str(), outcome.exit_code.get()),
            expected,
            "{script}"
        );
    }
    let outcome = run("set -e; f() { x=$(return 3); echo on; }; f; echo after");
    assert_eq!(outcome.exit_code.get(), 3, "{outcome:?}");
    assert_eq!(
        outcome.output,
        "dekopon-shell: command failed with status 3 and `set -e` is on"
    );
}

#[test]
fn nounset_refuses_a_missing_argument_but_not_the_argument_list() {
    for script in [
        "set -u; f() { echo \"/data/$1\"; }; f; echo after",
        "set -u; f() { echo ${1}; }; f; echo after",
        "set -u; f() { echo $(( $1 + 1 )); }; f; echo after",
        "set -u; f() { a=$1; echo on; }; f; echo after",
        "set -u; echo $1; echo after",
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{script}");
        assert_eq!(
            outcome.output, "dekopon-shell: 1: unbound variable, and `set -u` is on",
            "{script}"
        );
    }
    assert_eq!(
        output("set -u; f() { echo \"$#[$@][$*]\"; }; f; g() { echo \"$1\"; }; g ''; echo on"),
        "0[][]\n\non"
    );
    assert_eq!(output("f() { echo \"/data/$1\"; }; f"), "/data/");
}

#[test]
fn an_argument_takes_a_default_as_in_bash() {
    for body in [
        r#"probe args "${1:-none}" "${1-none}""#,
        r#"probe args ${1:-a b} ${1-a b} "${1:-a b}""#,
        r#"probe args ${1:-"a b"} "${1:-"$@"}" "x${1:-$#}y""#,
        r#"probe args "${2:-${1:-deep}}" "${12:-far}""#,
        r#"IFS=,; probe args ${1:-a,b}"#,
        r#"a=${1:-}; probe args "$a" "${a%.rs}""#,
        r#"local a=${1:-a b} b=${1-*}; probe args "$a" "$b""#,
        r#"case ${1:-none} in none) probe args yes ;; *) probe args no ;; esac"#,
        r#"case none in "${1:-none}") probe args yes ;; *) probe args no ;; esac"#,
        "probe args \"$(cat <<E\n${1:-none}\nE\n)\"",
    ] {
        for options in ["", "set -u; "] {
            for arguments in ["", "''", "'p q'", "x.rs"] {
                compare(&format!("{options}f() {{ {body}\n}}; f {arguments}"));
            }
        }
    }
}

#[test]
fn a_modifier_edits_each_item_of_a_list_as_in_bash() {
    for expansion in [
        "${a[@]%.rs}",
        "${a[*]%.rs}",
        "${a[@]#x}",
        "${a[*]#x}",
        "${a[@]/.rs/.o}",
        "${a[*]/.rs/ z}",
        "${a[@]//r/}",
        "p${a[@]%.rs}q",
        "p${a[*]%.rs}q",
    ] {
        for setup in [
            "a=(x.rs y.rs)",
            "a=(x.rs '' .rs 'p q.rs')",
            "a=()",
            "unset a",
            "a=x.rs",
            "a=([3]=x.rs [7]=y.rs)",
            "IFS=,; a=(x.rs y.rs)",
        ] {
            compare(&format!(
                "{setup}; probe args \"{expansion}\"; probe args {expansion}; b=(\"{expansion}\"); probe args \"${{#b[@]}}\""
            ));
        }
    }
    for script in [
        r#"a=(x.rs y.rs); for f in "${a[@]%.rs}"; do probe args "$f"; done"#,
        r#"a=(x.rs y.rs); b=${a[*]%.rs}; probe args "$b""#,
        r#"a=(x.rs y.rs); b=${a[@]%.rs}; probe args "$b""#,
        r#"a=(x.rs y.rs); case "${a[*]%.rs}" in 'x y') probe args yes ;; esac"#,
    ] {
        compare(script);
    }
}

#[test]
fn a_local_takes_a_whole_list_as_its_value_as_in_bash() {
    for value in [
        "\"${a[@]%.rs}\"",
        "${a[@]%.rs}",
        "\"${a[*]%.rs}\"",
        "\"${a[@]#first}\"",
        "${a[@]#first}",
        "\"${a[@]/.rs/.o}\"",
        "${a[@]/.rs/.o}",
        "\"${a[@]}\"",
        "${a[@]}",
        "p\"${a[@]%.rs}\"q",
        "\"${9:-${a[@]%.rs}}\"",
        "${9:-${a[@]%.rs}}",
        "\"$@\"",
        "$@",
        "$*",
    ] {
        for items in ["first.rs mode=changed.rs", "'p  q.rs' '' mode=changed", ""] {
            compare(&format!(
                "f() {{ mode=safe; a=({items}); local names={value} last=end; probe args \"$names\" \"$mode\" \"$last\"; }}; f {items}"
            ));
        }
    }
}

#[test]
fn a_quoted_default_keeps_the_items_of_a_list_as_in_bash() {
    for expansion in [
        "${9:-${a[@]%.rs}}",
        "${9-${a[@]%.rs}}",
        "${9:-${a[*]%.rs}}",
        "${9:-$@}",
        "${9-$@}",
        "${9:-$*}",
        "${1:-${a[@]}}",
        "${1-$@}",
        "${9:-\"$@\"}",
        "${9:-p ${a[@]} q}",
        "p${9:-${a[@]}}q",
        "${9:-${zz:-${a[@]}}}",
        "${zz:-${a[@]}}",
        "${zz-$@}",
        "${b:+${a[@]}}",
        "${b[@]:+p ${a[@]}}",
        "${zz[@]:-p ${a[@]}}",
        "${zz:=${a[@]}}",
        "$@${9:-$@}",
    ] {
        for (items, arguments) in [
            ("x.rs 'y z.rs' ''", "one 'two 2'"),
            ("x.rs", "'' one"),
            ("", ""),
        ] {
            for ifs in ["", "IFS=,; ", "IFS=; "] {
                compare(&format!(
                    "{ifs}a=({items}); b=x; f() {{ probe args \"{expansion}\"; unset zz; c=(\"{expansion}\"); probe args \"${{#c[@]}}\"; unset zz; for i in \"{expansion}\"; do probe args \"$i\"; done; }}; f {arguments}"
                ));
            }
        }
    }
    for script in [
        r#"a=(x y); case x in "${zz:-${a[@]}}") probe args yes ;; *) probe args no ;; esac"#,
        r#"a=(x y); case 'x y' in "${zz:-${a[*]}}") probe args yes ;; *) probe args no ;; esac"#,
        r#"a=(x y); b="${zz:-${a[@]}}"; probe args "$b""#,
    ] {
        compare(script);
    }
}

#[test]
fn unset_removes_the_function_variable_or_item_it_names_as_in_bash() {
    for script in [
        r#"a=(1 2 3); unset 'a[1]'; probe args "${a[*]}" "${#a[@]}" "${a[2]}" "${a[1]-gone}""#,
        r#"a=(1 2 3); unset 'a[2]'; a+=(z); probe args "${a[2]}" "${#a[@]}""#,
        r#"a=(1 2 3); unset 'a[2]' 'a[1]'; a+=(z); probe args "${a[1]}" "${#a[@]}""#,
        r#"a=(1 2 3); unset 'a[1]' 'a[2]'; a+=(z); probe args "${a[1]}" "${#a[@]}""#,
        r#"a=(1 2 3); unset 'a[-1]'; i=0; unset "a[$i]"; probe args "${a[@]}""#,
        r#"a=(1 2 3); i=0; unset 'a[i+1]' 'a[$i]'; probe args "${a[@]}""#,
        r#"a=(1 2 3); unset 'a[7]'; probe args "$?" "${a[@]}""#,
        r#"a=(1); unset 'a[0]' 'a[0]'; probe args "$?" "${#a[@]}" "${a[@]}""#,
        r#"a=(1 2); unset -v 'a[0]'; probe args "${a[@]}"; unset -v a; probe args "${a-gone}""#,
        r#"a=(1 2); f() { local a; a=(7 8); unset 'a[0]'; probe args "${a[@]}"; }; f; probe args "${a[@]}""#,
        r#"a=(1 2); f() { unset 'a[0]'; }; f; probe args "${a[@]}""#,
        r#"unset 'zz[1]'; probe args "$?""#,
        r#"a=x; unset 'a[0]'; probe args "$?" "${a-gone}""#,
        r#"f() { probe args f; }; f=1; unset f; probe args "${f-gone}"; f"#,
        r#"f() { probe args f; }; unset -v f; f; unset -f nope; probe args "$?""#,
        r#"f=1; f() { :; }; unset -f f; probe args "$f""#,
        r#"f() { probe args f; }; x=$(unset -f f); f"#,
        r#"unset; probe args "$?"; unset -- a; probe args "$?""#,
    ] {
        compare(script);
    }
    for script in [
        "f() { echo f; }; unset -f f; f",
        "f() { echo f; }; unset f; f",
        "f() { echo f; }; f=1; unset f f; f",
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::NOT_FOUND, "{script}");
        assert!(outcome.output.contains("f"), "{outcome:?}");
    }
    assert_eq!(output("echo() { :; }; unset -f echo; echo back"), "back");
    assert_eq!(
        output("a=x; unset 'a[1]'; echo \"$? $a\""),
        "dekopon-shell: unset: a: not an array variable\n1 x"
    );
}

#[test]
fn unset_refuses_what_it_cannot_remove_and_removes_nothing() {
    for (operands, message) in [
        (
            "-n a",
            "unset: option \"-n\" is not supported here; this shell has only `unset [-f | -v] NAME...`",
        ),
        (
            "-f -v a",
            "unset: option \"-v\" is not supported here; this shell has only `unset [-f | -v] NAME...`",
        ),
        (
            "a 1a",
            "unset: \"1a\" is not a valid name; write `unset NAME` or `unset 'NAME[INDEX]'`",
        ),
        (
            "a ''",
            "unset: \"\" is not a valid name; write `unset NAME` or `unset 'NAME[INDEX]'`",
        ),
        (
            "a 'a[1'",
            "unset: \"a[1\" is not a valid name; write `unset NAME` or `unset 'NAME[INDEX]'`",
        ),
        ("-f 'a[1]'", "unset: \"a[1]\" is not a valid function name"),
        (
            "'a[@]'",
            "unset: a[@] is not supported; empty the whole array with `a=()`",
        ),
    ] {
        let script = format!("a=(1 2); unset {operands}; echo \"$? ${{a[*]}}\"");
        assert_eq!(output(&script), format!("{message}\n2 1 2"), "{script}");
    }
    for (script, message) in [
        (
            "a=(1 2); unset 'a[-3]'; echo on",
            "a[-3]: bad array subscript",
        ),
        ("a=(1 2); unset 'a[]'; echo on", "a[]: bad array subscript"),
        (
            "x='{\"k\":1}'; unset 'x[k]'; echo on",
            "x[k]: x holds text, not an array, and k isn't set, so this would remove all of x. To remove a JSON field: x=$(echo \"$x\" | jq 'del(.k)')",
        ),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{script}");
        assert_eq!(outcome.output, format!("dekopon-shell: {message}"));
    }
}

#[test]
fn an_unset_item_refunds_its_bytes() {
    let turns = |undo: &str| {
        run_with(
            &format!(
                "a=(keep); i=0; while [ $i -lt 600 ]; do a[1]={}; {undo}; i=$((i+1)); a[2]=; {undo}; unset 'a[2]'; done; echo \"${{#a[@]}}\"",
                "x".repeat(400)
            ),
            Limits {
                max_value_bytes: 8 * 1024,
                ..Limits::default()
            },
        )
    };
    let outcome = turns("unset 'a[1]'");
    assert_eq!(outcome.output, "1", "{outcome:?}");
    let grown = run_with(
        &format!(
            "a=(); i=0; while [ $i -lt 600 ]; do a+=({}); unset 'a[-1]'; i=$((i+1)); done; echo \"${{#a[@]}}\"",
            "x".repeat(400)
        ),
        Limits {
            max_value_bytes: 8 * 1024,
            ..Limits::default()
        },
    );
    assert_eq!(grown.output, "0", "{grown:?}");
}

#[test]
fn a_brace_list_bash_would_expand_is_refused_before_anything_runs() {
    for word in [
        "{1..3}",
        "{a,b,c}",
        "pre{a,b}.txt",
        "{a,}",
        "{01..03}",
        "{-1..1}",
        "{a..c}",
        "{a..c..2}",
        "{1..10..2}",
        "{{a,b}}",
        "{$x,b}",
        "{a,\"b c\"}",
        "{\"a\":1,\"b\":2}",
        "{\"a\":[1,2]}",
        "x={a,b}",
        "{a},{b}}",
        "{a}b,c}",
        "x{},a}",
        "{1..{a,b}}",
        "{1..a}{b,c}",
        "{x..y{1,2}",
        "${y:-z}{a,b}",
        "$(echo x){a,b}",
    ] {
        for (before, after) in [
            ("echo ", ""),
            ("echo ", " more"),
            ("for i in a ", "; do echo $i; done"),
            ("a=(", ")"),
            ("a+=([0]=x ", " y)"),
            ("echo $(echo ", ")"),
            ("f() { local ", "\n}"),
            ("echo x >", ""),
            ("if true; then echo ", "; fi"),
        ] {
            let script = format!("echo ran\n{before}{word}{after}");
            let outcome = run(&script);
            assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
            assert_eq!(
                outcome.output,
                format!(
                    "dekopon-shell: syntax error: line 2: {word} is not expanded here; write the words out, or quote it to mean the text"
                ),
                "{script}"
            );
        }
    }
    assert_eq!(code("{a,b} c"), 2);
}

#[test]
fn braces_bash_leaves_alone_stay_text() {
    for word in [
        "{}",
        "{a}",
        "HEAD^{tree}",
        "@{u}",
        "{{.Name}}",
        "{{.A}},{{.B}}",
        "repos/{owner}/{repo}",
        "{a\\,b}",
        "\\{a,b}",
        "{\"a,b\"}",
        "'{a,b}'",
        "\"{a,b}\"",
        "{a,b",
        "a,b}",
        "{1..}",
        "{..3}",
        "{1..a}",
        "{a..3}",
        "{ab..c}",
        "{1.5..2}",
        "{1...3}",
        "{1..3..}",
        "{1..3..x}",
        "{1..3..2..1}",
        "{1..99999999999999999999}",
        "{x{1..2}..y}",
        "{\"a\"..c}",
        "{},a}",
        "{\"a\":1}",
        "{$(echo a,b)}",
        "${x:-{a,b}}",
    ] {
        compare(&format!("unset x; probe args {word}"));
        compare(&format!(
            "unset x; for i in {word}; do probe args \"$i\"; done"
        ));
    }
    for script in [
        r#"x={a,b}; probe args "$x""#,
        r#"a[0]={a,b}; probe args "${a[@]}""#,
        r#"f() { probe args "$x"; }; x={a,b} f"#,
        r#"[[ a == {a,b} ]] || probe args text"#,
        r#"case {a,b} in {a,b}) probe args same ;; esac"#,
        r#"case a in {a,b}|{1..3}) probe args no ;; *) probe args text ;; esac"#,
        "probe args \"$(cat <<E\n{a,b} {1..3}\nE\n)\"",
    ] {
        compare(script);
    }
}

#[test]
fn a_keyed_item_keeps_its_braces_as_in_bash_5_3() {
    assert_eq!(
        output("a=([0]={a,b} [1]={1..3}); echo \"${a[*]}\""),
        "{a,b} {1..3}"
    );
}

#[test]
fn a_long_run_of_braces_is_read_in_one_pass() {
    let count = 200_000;
    for word in [
        "{".repeat(count),
        format!("{}{}", "{".repeat(count), "}".repeat(count)),
        "{a,".repeat(count),
        "{a..".repeat(count),
    ] {
        assert_eq!(
            output(&format!("x=$(echo {word}); echo ${{#x}}")),
            word.len().to_string()
        );
    }
}

#[test]
fn a_file_pattern_in_a_list_is_refused_before_anything_runs() {
    for word in [
        "*",
        "*.txt",
        "a?b",
        "[abc]",
        "src/*.rs",
        "\"$d\"/*.rs",
        "$d/*",
        "[\"a\"]",
        "[$x]",
        "[]a]",
        "https://x/y?z=1",
    ] {
        for (before, after) in [
            ("for f in ", "; do echo \"$f\"; done"),
            ("for f in a ", "\ndo echo \"$f\"; done"),
            ("a=(", ")"),
            ("a+=([0]=x ", ")"),
        ] {
            let script = format!("echo ran\n{before}{word}{after}");
            let outcome = run(&script);
            assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
            assert_eq!(
                outcome.output,
                format!(
                    "dekopon-shell: syntax error: line 2: {word} is not matched against files here; loop over a command that lists them, or quote it to mean the text"
                ),
                "{script}"
            );
        }
    }
}

#[test]
fn a_file_pattern_outside_a_list_and_a_quoted_one_stay_text() {
    for script in [
        r#"for f in '*.txt' "a?b" \*; do probe args "$f"; done"#,
        r#"for f in [ ] [] ][ $(echo x*) ${y:-z}; do probe args "$f"; done"#,
        r#"a=([0]=x [1]=*.nope ['2']=y '*'); probe args "${a[@]}""#,
        r#"i=1; a=([i+1]=x [$i]=y); probe args "${a[@]}""#,
        r#"probe args rg -g *.nope repos/x?y=1 [nope]"#,
        r#"case a.txt in *.txt) probe args yes ;; esac"#,
        r#"case b in [ab]) probe args yes ;; esac"#,
        r#"x=*.nope; probe args "$x""#,
    ] {
        compare(script);
    }
    assert_eq!(
        output("for f in ${x:-*.txt}; do echo \"$f\"; done"),
        "*.txt"
    );
}
