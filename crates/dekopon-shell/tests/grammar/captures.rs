use super::ifs::{compare, compare_pair};
use super::{ExitCode, Fixture, Interpreter, Limits, WithJobs, output, shell_threads};

#[test]
fn a_variable_keeps_the_json_text_a_command_printed_as_in_bash() {
    for script in [
        r#"x=$(echo '[1,2]'); probe args "$x" $x "${#x}""#,
        r#"x=$(echo '{"b": 1, "a": 2}'); probe args "$x" $x "${#x}""#,
        r#"x=$(printf ' [1, 2] \n\n'); probe args "$x""#,
        r#"x=$(printf '[1,\n 2]\n'); probe args "$x""#,
        r#"x=$(echo '[1,2]'); x+=y; probe args "$x""#,
        r#"x=$(echo '{"a":1}'); x+=y; probe args "$x""#,
        r#"unset x; x+=$(echo '[1, 2]'); probe args "$x""#,
        r#"f() { probe args "$x"; }; x=$(echo '[1, 2]') f; x=p; x+=$(echo '[1, 2]') f"#,
        r#"x=$(echo '["a b","c d"]'); y=$x; probe args "$y" $y"#,
        r#"x=${y:-$(echo '[1, 2]')}; probe args "$x""#,
        r#": ${x:=$(echo '[1, 2]')}; probe args "$x""#,
        r#"x=$(echo '["a b","c d"]'); for i in "${x[@]}"; do probe args "$i"; done"#,
        r#"x=$(echo '["a b","c"]'); [[ $x == '["a b","c"]' ]]; probe args "$?" "${x/a b/z}""#,
        r#"x=$(echo '[1,2]'); x+=(3); x[1]+=4; probe args "${x[@]}" "${#x[@]}""#,
        r#"x=$(echo '{"a":1}'); x[2]=z; probe args "${x[@]}" "${#x[@]}""#,
        r#"probe args "$(echo '["a b", "c"]')" $(echo '["a b", "c"]')"#,
    ] {
        compare(script);
    }
}

#[test]
fn a_variable_keeps_the_text_jq_printed() {
    for (script, reference) in [
        (
            r#"x=$(jq -nc '[1,2]'); probe args "$x" "${#x}""#,
            r#"x='[1,2]'; probe args "$x" "${#x}""#,
        ),
        (
            r#"x=$(jq -nc '["a b","c"]'); x+=(d); probe args "${x[@]}""#,
            r#"x=('["a b","c"]' d); probe args "${x[@]}""#,
        ),
        (
            r#"x=$(echo '[7, 8]'); probe args "$(echo "$x" | jq '.[0]')""#,
            "probe args 7",
        ),
        (
            r#"x='["a b","c"]'; echo "$x" | jq -rc '.[]' | while IFS= read -r item; do probe args "$item"; done"#,
            r#"for item in 'a b' c; do probe args "$item"; done"#,
        ),
        (
            r#"x=$(echo '{"b": 1, "a": 2}'); probe args "$(echo "$x" | jq .b)""#,
            "probe args 1",
        ),
    ] {
        compare_pair(script, reference, "jq capture");
    }
}

#[test]
fn a_capture_holds_what_the_command_prints() {
    for command in [
        "cap --list",
        "cap --describe cli-probe.upper",
        "probe list",
        "probe object --b 1 --a 2",
        "probe null",
    ] {
        let printed = output(command);
        for script in [
            format!("x=$({command}); echo \"$x\""),
            format!("f() {{ local x=$({command}); echo \"$x\"; }}; f"),
            format!("echo \"$({command})\""),
            format!("x=${{unset:-$({command})}}; echo \"$x\""),
        ] {
            assert_eq!(output(&script), printed, "{script}");
        }
    }
}

#[test]
fn a_subscript_on_a_plain_variable_is_arithmetic_as_in_bash() {
    for script in [
        r#"x='[7,8]'; probe args "${x[0]}" "[${x[1]}]" "${#x[0]}" "${#x[1]}""#,
        r#"x='{"name":"v"}'; probe args "${x[1-1]}""#,
        r#"x=abc; i=0; probe args "${x[i]}" "${x[$i]}" "${#x[i]}"; i=; probe args "${x[i]}"; x[i]=z; probe args "$x""#,
        r#"unset x; probe args "[${x[name]}]" "${#x[name]}" "${x[name]:-other}""#,
        r#"a=(p q); probe args "${a[name]}" "${#a[name]}"; a[name]=z; probe args "${a[@]}""#,
        r#"x=abc; i='0 && name'; probe args "${x[$i]}"; x=([name]=v); probe args "${x[@]}""#,
        r#"unset x; x[name]=v; probe args "${x[@]}""#,
        r#"x=abc; name=1; probe args "[${x[name]}]" "${x[name]:-unset}" "${x[name-1]}""#,
        r#"x=abc; probe args "${x[@]}" "${x[*]}" "${#x[@]}" "${#x[*]}""#,
        r#"x=; probe args "${x[@]}" "${#x[@]}"; unset x; probe args "${x[@]}" "${#x[@]}" "${x[0]}""#,
    ] {
        compare(script);
    }
}

#[test]
fn an_unset_name_in_an_index_on_text_stops_the_script() {
    const READ: &str = r#"x[isDraft]: x holds text, not an array, and isDraft isn't set, so this would give all of x. To read a JSON field: echo "$x" | jq -r .isDraft"#;
    const WRITE: &str = r#"x[isDraft]: x holds text, not an array, and isDraft isn't set, so this would change all of x. To set a JSON field: x=$(echo "$x" | jq '.isDraft = "value"')"#;
    for (command, refusal) in [
        ("if [[ ${x[isDraft]} == true ]]; then exit 0; fi", READ),
        (r#"probe args "${x["isDraft"]}""#, READ),
        (r#"probe args "${#x[isDraft]}""#, READ),
        (r#"probe args "${x[isDraft]:-other}""#, READ),
        (
            r#"f() { local x=$x; probe args "${x[isDraft]}"; }; f"#,
            READ,
        ),
        (r#"x=; probe args "${x[isDraft]}""#, READ),
        ("x[isDraft]=v", WRITE),
        ("x[isDraft]+=v", WRITE),
        (
            r#"hop=isDraft; probe args "${x[hop]}""#,
            r#"x[hop]: x holds text, not an array, and isDraft isn't set, so this would give all of x. To read a JSON field: echo "$x" | jq -r .hop"#,
        ),
        (
            r#"probe args "${x[created-at]}""#,
            r#"x[created-at]: x holds text, not an array, and created isn't set. To read a JSON field: echo "$x" | jq -r '.["created-at"]'"#,
        ),
        (
            "x[created-at]=v",
            r#"x[created-at]: x holds text, not an array, and created isn't set. To set a JSON field: x=$(echo "$x" | jq '.["created-at"] = "value"')"#,
        ),
    ] {
        let script = format!("x=$(echo '{{\"isDraft\":true}}')\n{command}\necho after");
        let fixture = Fixture::default();
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(&script, &fixture);
        assert_eq!(
            outcome.exit_code,
            ExitCode::FAILURE,
            "{command}: {outcome:?}"
        );
        assert_eq!(
            outcome.output,
            format!("dekopon-shell: {refusal}"),
            "{command}"
        );
        assert!(fixture.calls.lock().is_empty(), "{command}");
    }
}

#[test]
fn the_text_index_refusal_recommends_commands_that_run() {
    super::worker();
    let text = r#"x='{"created-at":"noon","isDraft":true}'"#;
    for (index, read, set) in [
        (
            "isDraft",
            "true",
            r#"{"created-at":"noon","isDraft":"value"}"#,
        ),
        (
            "created-at",
            "noon",
            r#"{"created-at":"value","isDraft":true}"#,
        ),
    ] {
        let advice = |command: &str| {
            let refusal = output(&format!("{text}; {command}"));
            let (_, advice) = refusal
                .split_once(" a JSON field: ")
                .expect("advice in the refusal");
            advice.to_owned()
        };
        let reading = advice(&format!("echo \"${{x[{index}]}}\""));
        assert_eq!(output(&format!("{text}; {reading}")), read);
        let setting = advice(&format!("x[{index}]=v"));
        assert_eq!(output(&format!("{text}; {setting}; echo \"$x\"")), set);
    }
}

#[test]
fn a_list_assigned_to_a_plain_variable_is_its_joined_text_as_in_bash() {
    for script in [
        r#"f() { x=$@; probe args "$x" "${#x}"; }; f aa bb"#,
        r#"f() { x=${y:-$@}; probe args "$x" "${#x}"; }; f 'a b' c"#,
        r#"f() { : ${x:=$@}; probe args "$x" "${#x}"; }; f 'a b' c"#,
        r#"f() { probe args ${x:=$@}; probe args "$x"; }; IFS=,; f 'a b' c"#,
        r#"a=('a b' c); x=${y:-${a[@]}}; probe args "$x" "${#x}""#,
        r#"a=('a b' c); IFS=,; x=${y:-${a[@]}}; probe args "$x"; x=${y:-${a[*]}}; probe args "$x""#,
        r#"a=('a b' c); probe args "${x:=${a[@]}}"; probe args "$x""#,
        r#"f() { x=p; x+=$@; probe args "$x"; }; f 'a b' c"#,
        r#"x=$#; y=$?; probe args "$x" "$y" "${#x}""#,
    ] {
        compare(script);
    }
}

#[test]
fn local_keeps_the_text_it_was_given_as_in_bash() {
    for script in [
        r#"v='["a b","c d"]'; f() { local x=$v; probe args "$x"; }; f"#,
        r#"f() { local x=$(echo '{"b": 1, "a": 2}'); probe args "$x"; }; f"#,
        r#"f() { local n=null t=true i=007 z=1.50 e=; probe args "$n" "$t" "$i" "$z" "$e" "${#n}" "${n:-d}"; }; f"#,
        r#"f() { local t=true; probe args "$((t + 1))"; }; f"#,
    ] {
        compare(script);
    }
}

#[test]
fn pipestatus_is_an_array_as_in_bash() {
    for script in [
        r#"false | true; probe args "${PIPESTATUS[@]}""#,
        r#"false | true; probe args "${PIPESTATUS[0]}" "${PIPESTATUS[1]}" "[${PIPESTATUS[2]}]""#,
        r#"true | false | true; probe args "${#PIPESTATUS[@]}" "${PIPESTATUS[-2]}""#,
        r#"false | true; probe args "$PIPESTATUS""#,
        r#"false | true; x=$PIPESTATUS; probe args "$x""#,
        r#"false | true; x=("${PIPESTATUS[@]}"); probe args "${x[@]}" "${#x[@]}""#,
    ] {
        compare(script);
    }
}

#[test]
fn a_captured_job_result_is_what_it_prints() {
    let invoker = WithJobs::default();
    invoker.jobs.inline("one \"two\"\n".to_owned());
    let run = |script: &str| {
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &invoker);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        outcome.output
    };
    let printed = run("jobs --result 1");
    assert!(printed.starts_with('{'), "{printed}");
    assert_eq!(
        run("x=$(jobs --result 1); echo \"$x ${#x}\""),
        format!("{printed} {}", printed.chars().count())
    );
}

#[test]
fn nounset_refuses_an_unset_name_in_a_subscript() {
    for expansion in [
        r#""${x[name]}""#,
        r#""${#x[name]}""#,
        r#""${x[name]:-fallback}""#,
        r#""${x[name+1]}""#,
        r#""${x[hop]}""#,
        r#""${unset[name]:-fallback}""#,
        r#""${a[name]}""#,
        r#""$((name + 1))""#,
    ] {
        let script =
            format!("set -u; x=abc; a=(1 2); hop=name; probe args {expansion}; echo after");
        let fixture = Fixture::default();
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(&script, &fixture);
        assert_eq!(
            outcome.exit_code,
            ExitCode::FAILURE,
            "{expansion}: {outcome:?}"
        );
        assert_eq!(
            outcome.output, "dekopon-shell: name: unbound variable, and `set -u` is on",
            "{expansion}"
        );
        assert!(fixture.calls.lock().is_empty(), "{expansion}");
    }
}

#[test]
fn a_bound_or_skipped_name_in_a_subscript_passes_nounset_as_in_bash() {
    for script in [
        r#"set -u; x=abc; name=; probe args "${x[name]}""#,
        r#"set -u; x=abc; name=0; hop=name; probe args "${x[hop]}""#,
        r#"set -u; x=abc; probe args "$((0 && name))" "$((1 || name))""#,
        r#"set -u; a=([1]=y); probe args "$((a + 1))""#,
        r#"set -u; x=abc; set +u; probe args "$((name + 1))""#,
    ] {
        compare(script);
    }
}

#[test]
fn the_declare_refusal_recommends_forms_that_run() {
    super::worker();
    for script in ["declare -A m", "declare -a a"] {
        let refusal = output(script);
        let quoted: Vec<_> = refusal.split('`').skip(1).step_by(2).collect();
        let [_, array, read] = quoted.as_slice() else {
            panic!("{refusal}");
        };
        assert_eq!(output(&format!("{array}; echo \"${{a[1]}}\"")), "y");
        assert_eq!(output(&format!("m='{{\"key\":\"v\"}}'; {read}")), "v");
    }
}
