use dekopon_process::{ExitCode, Limits};
use dekopon_shell::Interpreter;

use super::ifs::compare;
use super::{WithJobs, output, run, shell_threads};

// Bash lists keys in no order of its own, so every row that lists them sorts.
const SHOW: &str =
    r#"show() { for k in "${!m[@]}"; do printf '<%s=%s>\n' "$k" "${m[$k]}"; done | sort; }; "#;

fn compare_all(scripts: &[&str]) {
    for script in scripts {
        compare(&format!("{SHOW}{script}"));
    }
}

#[test]
fn a_declared_table_keeps_text_by_key_as_in_bash() {
    compare_all(&[
        r#"declare -A m; m[k]=v; probe args "${m[k]}" "$(show)" "${#m[@]}""#,
        r#"declare -A m=([k]=v [k2]="v 2"); probe args "${m[k]}" "${m[k2]}" "$(show)""#,
        r#"declare -A m=([tea]=1); m[tea]=3; probe args ${m[tea]} "${#m[@]}""#,
        "declare -A m=(\n  [a]=1\n  # c\n  [b]='x y'\n); probe args \"$(show)\"",
        r#"k='b c'; declare -A m=([$k]=1 ["$k d"]="v 2" [x]=$k [e]=); probe args "$(show)""#,
        r#"declare -A m=([a]=1 [b]=2 [a]=3); probe args "$(show)""#,
        r#"declare -A m n=([a]=1) o; m[x]=1; o[y]=2; probe args "$(show)" "${n[a]}" "${o[y]}""#,
        r#"declare -A m=(a 1 b '2 3' c); probe args "$(show)""#,
        r#"k='a b'; kv=(p q); declare -A m=($k "${kv[@]}"); probe args "$(show)""#,
        r#"declare -A m; m[a]=x m[b]=y; probe args "$(show)""#,
        r#"declare -A m=([a]=1); declare -A m+=([b]=2); probe args "$(show)"; declare -A m=([c]=3); probe args "$(show)""#,
        r#"declare -A m=([a]=1); declare -A m; declare m; probe args "$(show)""#,
        r#"n=dyn; declare -A "$n"; dyn[a]=1; probe args "${dyn[a]}""#,
        r#"declare -A -- m=([a]=1); probe args "${m[a]}""#,
        r#"declare -A m=([o]=1); unset m; probe args "${m[o]-gone}""#,
        r#"y=1 declare -A m=([a]=[$y]); probe args "${m[a]}" "[$y]""#,
        r#"declare -A m; probe args "$?" "${#m[@]}" "${m[@]}" "${!m[@]}""#,
    ]);
}

#[test]
fn keys_are_text_and_never_sums_or_commands_as_in_bash() {
    compare_all(&[
        r#"declare -A m; m[a b]=1; m["a b"]+=2; m['c d']=3; m[a"b"c]=4; m[\$x]=5; probe args "$(show)""#,
        r#"declare -A m; x=3; m[1+1]=a; m[$((x+1))]=b; m[$(echo hi there)]=c; m[${x}y]=d; m[x]=e; probe args "$(show)" "${m[2]-no}" "${m[1+1]}""#,
        r#"declare -A m; m[ a ]=1; probe args "${m[a]-no}" "${m[ a ]}""#,
        r#"declare -A m; for k in "it's" 'a]b' 'a[b' 'x$(echo hi)' 'a"b' 'a\b' '$x' '@' '*' '#' 'é'; do m[$k]=1; m[$k]+=2; ((m[$k]++)); [[ -v m[$k] ]]; probe args "$?" "${m[$k]}"; done; probe args "$(show)""#,
        r#"declare -A m; w="it's"; ((m["$w"]++)); ((m['q r']+=2)); ((m[a b]++)); ((m[w]=7)); probe args "$(show)""#,
        r#"declare -A m; x=$((m['q r']++)); probe args "$x" "$((m["q r"]))" "$(show)""#,
        r#"declare -A m=([@]=1 [k]=2); k=@; probe args "${m[$k]}""#,
    ]);
}

#[test]
fn tables_are_read_like_lists_as_in_bash() {
    compare_all(&[
        r#"declare -A m=([a]=1 [b]=); probe args "${m[a]:-d}" "${m[b]:-d}" "${m[b]-d}" "${m[z]:-d}" "${m[z]-d}" "${m[a]:+alt}" "[${m[z]}]" "${#m[a]}" "${#m[z]}""#,
        r#"declare -A m=([a]='x y'); probe args "${m[@]}"; probe args ${m[@]}; probe args "${m[*]}"; probe args "${m[a]}" ${m[a]}"#,
        r#"declare -A m=(["a b"]=1); for i in "${!m[@]}"; do probe args "$i"; done; for i in ${!m[@]}; do probe args "$i"; done; x="${!m[@]}"; probe args "$x" "pre${!m[@]}post""#,
        r#"declare -A m=([a]=abc.txt); probe args "${m[a]%.txt}" "${m[a]#ab}" "${m[a]/b/z}" "${m[@]/b/z}""#,
        r#"declare -A m; probe args "[${m[@]}]" "[${m[@]:-d}]" "[${m[@]-d}]" "[${m[@]+set}]"; a=(); probe args "[${a[@]-d}]" "[${a[*]+set}]"; a=(''); probe args "[${a[@]-d}]" "[${a[@]+set}]""#,
        r#"declare -A m=([a]=1); probe args "$m" "${#m}"; m=z; probe args "$m" "$(show)"; m+=q; probe args "${m[0]}""#,
        r#"declare -A m=([a]=1); m=(x y); probe args "$(show)"; m=(); probe args "${#m[@]}"; m[k]=v; probe args "$(show)"; m+=([j]=w); probe args "$(show)""#,
        r#"declare -A m=([a]=1); m=([a]="${m[a]}x"); probe args "${m[a]}""#,
        r#"m=text; declare -A m; probe args "$(show)"; n=text; declare -A n=([a]=b); probe args "${!n[@]}""#,
        r#"declare -A m=([k]=2); a=(5 6 7); k=k; probe args "${a[m[k]]}" "$((a[m[k]]))" "${a[m[$k]]}""#,
        r#"declare -A m=([k]=v); for m in 1 2; do :; done; probe args "$(show)""#,
        r#"set -u; declare -A m=([a]=1); probe args "${m[a]}" "${m[z]-none}" "${m[@]}" "${!m[@]}""#,
    ]);
}

#[test]
fn lists_and_text_have_keys_as_in_bash() {
    compare_all(&[
        r#"a=([2]=x [5]=y); probe args "${!a[@]}"; probe args "${!a[*]}"; IFS=,; probe args "${!a[*]}" ${!a[*]}"#,
        r#"a=(x y z); unset 'a[1]'; for i in "${!a[@]}"; do probe args "$i" "${a[$i]}"; done"#,
        r#"x=5; probe args "${!x[@]}" "[${!zz[@]}]"; set -u; probe args "${!zz[@]}""#,
        r#"f() { local a=(p q); probe args "${!a[@]}"; }; f"#,
    ]);
}

#[test]
fn membership_and_removal_match_bash() {
    compare_all(&[
        r#"declare -A m=([a]=1 [b]=); k=a; for t in a b c '$k' '$z' '$(echo a)'; do [[ -v m[$t] ]]; probe args "$?"; done; [[ -v m ]]; probe args "$?"; m[0]=x; [[ -v m ]]; probe args "$?""#,
        r#"declare -A m=([a b]=1); k='a b'; [[ -v m[$k] ]]; probe args "$?"; [[ -v "m[$k]" ]]; probe args "$?"; [ -v "m[$k]" ]; probe args "$?"; test ! -v "m[$k]"; probe args "$?"; [[ -v 'm[$k]' ]]; probe args "$?"; [[ ! -v m[z] && -v m[$k] ]]; probe args "$?""#,
        r#"a=(x '' z); unset 'a[1]'; i=2; for t in 'a' 'a[0]' 'a[1]' 'a[-1]' 'a[9]' 'a[@]' 'a[i]' 'a[i-1]' 'zz[0]' 'zz' '1x' '' 'a b'; do [[ -v $t ]]; probe args "$t" "$?"; done"#,
        r#"x=; [[ -v x ]]; probe args "$?"; [[ -v x[0] ]]; probe args "$?"; [[ -v x[1] ]]; probe args "$?"; a=([3]=x); [[ -v a ]]; probe args "$?"; b=(); [[ -v b[@] ]]; probe args "$?""#,
        r#"f() { [[ -v 1 ]]; probe args "$?"; [[ -v 2 ]]; probe args "$?"; }; f a"#,
        r#"declare -A m=([a]=1 [a b]=2 ["c"]=3); unset 'm[a b]' "m['c']"; probe args "$?" "$(show)"; unset 'm[zz]'; probe args "$?"; unset 'm[a]'; probe args "${#m[@]}""#,
        r#"declare -A m; k='a]b'; m[$k]=1; k2=x; m[x]=2; unset 'm[$k2]'; probe args "$(show)"; unset 'm[$k]'; probe args "${#m[@]}""#,
        r#"declare -A m; for i in 1 '*' @ 'a b'; do m[$i]=x; done; for k in "${!m[@]}"; do unset "m[$k]"; done; probe args "${#m[@]}""#,
    ]);
}

#[test]
fn arithmetic_changes_names_items_and_entries_as_in_bash() {
    compare_all(&[
        r#"((i++)); probe args "$?" "$i"; ((i++)); probe args "$?" "$i"; ((++i)); ((i--)); ((--i)); probe args "$i"; ((0)); probe args "$?"; ((i=0)); probe args "$?" "$i""#,
        r#"probe args $((i++)) $((i++)) $((++i)) $i $((i--)) $((--i)) $i"#,
        r#"probe args $((x=5)) $x $((x+=2)) $((x-=1)) $((x*=3)) $((x/=2)) $((x%=5)) $x"#,
        r#"probe args $((x=y=3)) $x $y $((x = 1 + 2 * 3)) $((x += y -= 1)) $y $((z=(x=2)+1)) $x"#,
        r#"x=3; probe args $((x++ + ++x)) $x $((x---1)) $x $((- x)) $((- -x)) $((!x++)) $x $((x+++1)) $((1+++x)) $((x ++)) $((++ x)) $x"#,
        r#"probe args $((++5)) $((--5)) $((1 - --5)); i=5; probe args $(( $i - -$i )) $((--$i)) $(($i--$i))"#,
        r#"x=1; ((x += x = 5)); probe args $x; x=1; probe args $((x + (x=5) + x)) $((x + x++ + x))"#,
        r#"a=(1 2 3); i=0; ((a[i]++)); ((a[i+1]+=10)); ((a[-1]--)); probe args "${a[@]}" $((a[0]+a[1])) $((a)) $((a[7])); ((a[i++] = 7)); ((a[i++]++)); probe args "${a[@]}" $i"#,
        r#"a=(5 6 7); b=(0 2); probe args $((a[b[1]])) ${a[b[1]]} $((a[${b[1]}])); ((a[b[1]]++)); probe args "${a[@]}"; i=0; a[i++]=z; probe args $i ${a[i++]} $i; ((c[3]=4)); probe args "${!c[@]}""#,
        r#"declare -A m; w=a; m[w]=5; probe args $((m[w])) $((m[$w])) $((m[w]*2)) $((m[zz])); ((m[total]+=3)); ((m[$w]-=2)); probe args "$(show)""#,
        r#"declare -A m=([a]=5 [b]=x); x=7; probe args $((m[b])) $((m)) $((m[a]+m[b])); ((m[a]=m[a]*3)); ((m[a]==15)) && probe args three"#,
        r#"x=0; ((x < 1 && y++)); probe args "$x" "$y"; ((1||z++)); ((0&&z++)); probe args "[$z]""#,
        r#"i=5; ((i > 3)) && probe args yes; ((i < 3)) || probe args no; if ((i==5)); then probe args five; fi; while ((i > 0)); do ((i--)); done; probe args "$i"; ! ((1)); probe args "$?""#,
        "((a=1))\n((b=2)); (( c =\n 3 )); probe args \"$a$b$c\"; (((a+1))); probe args \"$?\"",
        r#"((x=5)) > /dev/null; ((x == 5)) && probe args "$x"; ((2)) | cat; probe args "$?"; f() { ((x++)); }; f; probe args "$x"; case x in x) ((x++));; esac; probe args "$x""#,
        r#"set -e; ((i++)) || true; ((++i)); probe args "$i"; f() { local n=1; ((n+=2)); probe args "$n"; }; f; probe args "[$n]""#,
        r#"set -u; declare -A m=([b]=1); ((m[a]++)); a=(1); ((a[5]++)); probe args "${m[a]}" "${a[5]}""#,
        r#"i=0; while ((i<3)); do ((a[i]=i*i)); ((i++)); done; probe args "${a[@]}""#,
    ]);
}

#[test]
fn local_and_declare_scope_names_as_in_bash() {
    compare_all(&[
        r#"f() { local -A m=([a]=1); m[b]=2; probe args "$(show)"; }; m=out; f; probe args "$m""#,
        r#"f() { declare -A m=([a]=1); declare x=2; probe args "$(show)" "$x"; }; f; probe args "${m[a]-gone}" "${x-gone}""#,
        r#"declare -A m=([o]=1); f() { local -A m; m[a]=2; probe args "$(show)"; }; f; probe args "$(show)""#,
        r#"declare -A m=([o]=1); f() { m[k]=2; unset 'm[o]'; local m; m[3]=2; probe args "${!m[@]}"; }; f; probe args "$(show)""#,
        r#"a=(1 2); f() { local -A a; a[x]=1; probe args "${!a[@]}"; }; f; probe args "${a[@]}""#,
        r#"a=(1 2); f() { local a=("${a[@]}" 3); probe args "${a[@]}"; }; f; f() { local -a a=("${a[@]}" 4); probe args "${a[@]}"; }; f; probe args "${a[@]}""#,
        r#"declare -A m=([a]=1); f() { local -A m=([b]="${m[a]}2"); probe args "$(show)"; }; f; probe args "$(show)""#,
        r#"f() { declare -A m=([a]=1); h; probe args "$(show)"; }; h() { m[b]=2; unset 'm[a]'; }; f; probe args "${m-gone}""#,
        r#"x=out; f() { local x+=2; probe args "$x"; local x+=3; probe args "$x"; }; f; probe args "$x""#,
        r#"f() { local a=(1 2); local a=5; probe args "${a[@]}"; }; f; f() { x=2 local x=3; probe args "$x"; }; f; probe args "[$x]""#,
        r#"declare -a a; probe args "${#a[@]}" "${a-unset}"; a+=(x); probe args "${a[@]}"; declare -a a+=(y 'z w'); probe args "${a[@]}"; declare -a b=5 c=(1 2) d; probe args "${b[@]}" "${c[@]}" "${#d[@]}""#,
        r#"x='p q'; declare y=$x z=$x; probe args "$y" "$z"; declare -a a=($x); probe args "${a[@]}"; t=1; declare -a t; probe args "${t[@]}""#,
        r#"declare x; probe args "${x-unset}"; declare x=5; declare x; declare x+=1; probe args "$x""#,
        r#"declare a=(p 'q r'); declare b=([2]=z); probe args "${a[@]}" "${!b[@]}"; declare a=(new); probe args "${a[@]}""#,
        r#"declare x=5 a=($x); probe args "[${a[0]}]"; declare z=7 > /dev/null; probe args "$z""#,
    ]);
}

#[test]
fn a_substitution_and_a_pipe_stage_change_their_own_copy_as_in_bash() {
    compare_all(&[
        r#"declare -A m=([a]=1); probe args "$(m[b]=2; echo ${#m[@]})" "${#m[@]}"; { m[c]=1; probe args "${#m[@]}"; } | cat; probe args "${#m[@]}""#,
        r#"declare -A m; printf 'a 1\nb 2\n' | while read -r k v; do m[$k]=$v; done; probe args "$(show)""#,
    ]);
}

#[test]
fn words_of_a_text_are_counted_and_printed_sorted() {
    let script = r#"text="the cat and the dog and the"; declare -A n; for w in $text; do ((n[$w]++)); done; for w in "${!n[@]}"; do echo "$w ${n[$w]}"; done | sort"#;
    compare(&format!("probe args \"$({script})\""));
    assert_eq!(output(script), "and 2\ncat 1\ndog 1\nthe 3");
}

#[test]
fn keys_come_out_in_the_order_they_were_first_set() {
    let script = r#"declare -A m=([z]=1 [b]=2 [y]=3); m[a]=4; m[z]=5; unset 'm[b]'; m[b]=6; echo "${!m[@]} ${m[*]}""#;
    assert_eq!(output(script), "z y a b 5 3 4 6");
}

#[test]
fn a_background_job_gets_its_own_table_in_the_same_order() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"declare -A m=([z]="it's" [a b]='' [c]=3); f() { local -A l=([q]=1); { l[r]=2; echo "${!l[@]}"; } & wait; }; { m[d]=4; echo "${!m[@]}:${m[z]}"; } & wait; f; echo "${#m[@]}""#,
        &invoker,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(
        outcome.output, "[1]\nz a b c d:it's\n[2]\nq r\n3",
        "{outcome:?}"
    );
}

#[test]
fn a_list_and_a_table_never_turn_into_each_other() {
    for (script, expected) in [
        (
            "a=(1 2); declare -A a; echo \"$? ${a[*]}\"",
            "dekopon-shell: declare: a: cannot convert indexed to associative array\n1 1 2",
        ),
        (
            "declare -A m=([k]=v); declare -a m; echo \"$? ${m[k]}\"",
            "dekopon-shell: declare: m: cannot convert associative to indexed array\n1 v",
        ),
        (
            "f() { local -A m; local -a m; echo $?; }; f",
            "dekopon-shell: local: m: cannot convert associative to indexed array\n1",
        ),
        (
            "a=(1 2); declare -A a=([k]=v); echo after",
            "dekopon-shell: a: cannot convert indexed to associative array",
        ),
        (
            "declare -A m; declare -a m=(1); echo after",
            "dekopon-shell: m: cannot convert associative to indexed array",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn an_empty_key_is_refused_and_a_counting_loop_goes_on() {
    for (script, exit, expected) in [
        (
            "declare -A m; k=; m[$k]=x; echo after",
            ExitCode::FAILURE,
            "dekopon-shell: m[]: bad array subscript",
        ),
        (
            "declare -A m; k=; echo \"[${m[$k]:-none}]\"",
            ExitCode::SUCCESS,
            "dekopon-shell: m[]: bad array subscript\n[none]",
        ),
        (
            "declare -A n; printf 'a\\n\\na\\n' | while read -r w; do ((n[$w]++)); done; echo ${n[a]} ${#n[@]}",
            ExitCode::SUCCESS,
            "dekopon-shell: n[]: bad array subscript\n2 1",
        ),
        (
            "declare -A m=([a]=1 b c); echo after",
            ExitCode::FAILURE,
            "dekopon-shell: m: 'b': must use subscript when assigning associative array: write `[b]=value`",
        ),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(outcome.exit_code, exit, "{script}");
    }
}

#[test]
fn data_in_a_subscript_runs_no_command() {
    for script in [
        r#"declare -A m=([a]=1); k='$(probe ran)'; ((m[$k]++)); unset "m[$k]" 'm[$(probe ran)]' "m[x$k]"; [[ -v m[x$k] ]]; echo "${m[$k]-none} ${#m[@]}""#,
        r#"declare -A m=([a]=1); k='${z:-$(probe ran)}'; unset "m[$k]"; [[ -v m[$k] || -v "m[$k]" ]]; echo "${m[$k]-none} ${#m[@]}""#,
    ] {
        let outcome = run(script);
        assert_eq!(outcome.output, "none 1", "{script}");
        assert_eq!(outcome.capability_calls, 0, "{script}");
    }
}

#[test]
fn a_flag_that_is_not_built_is_refused_by_name_before_anything_runs() {
    for command in ["declare", "local"] {
        for flag in [
            "-i", "-r", "-x", "-n", "-p", "-g", "-f", "-F", "-Z", "+A", "-gA",
        ] {
            let outcome = run(&format!("f() {{ {command} {flag} x=1; echo after; }}; f"));
            assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{outcome:?}");
            let named = if flag == "-gA" { "-g" } else { flag };
            assert!(
                outcome
                    .output
                    .starts_with(&format!("dekopon-shell: {command}: `{named}` is not ")),
                "{outcome:?}"
            );
            assert!(
                outcome
                    .output
                    .contains(&format!("{command} -A price=([tea]=3)"))
            );
            assert!(!outcome.output.contains("after"), "{outcome:?}");
        }
    }
    for (script, expected) in [
        ("declare", "no variable is named"),
        ("declare -A", "no variable is named"),
        (
            "declare -A m='([a]=1)'",
            "a list in quotes or in a variable is only text",
        ),
        ("declare 'm[k]=1'", "not a valid identifier"),
        ("declare -A m; m=(a 1 [b]=2)", "not both"),
        ("echo ${!x}", "`${!name[@]}` lists the keys"),
        ("( (echo hi) )", "subshells"),
        ("x=$((${n[a]} + 1))", "write `name`, or `n[key]`"),
    ] {
        assert!(
            output(script).contains(expected),
            "{script}: {}",
            output(script)
        );
    }
}

#[test]
fn what_a_refusal_says_to_write_runs() {
    for (script, expected) in [
        ("declare -A price=([tea]=3); echo ${price[tea]}", "3"),
        ("n=1; n=$(( n + 1 )); echo $n", "2"),
        (
            r#"declare -A NAME=([a]=1); for k in "${!NAME[@]}"; do echo "$k=${NAME[$k]}"; done"#,
            "a=1",
        ),
        (
            "declare -A m; [[ -v m[k] ]] || m[k]=word; echo ${m[k]}",
            "word",
        ),
        ("(( n++ )); echo $n", "1"),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn items_nested_too_deep_are_refused_and_never_overflow_the_stack() {
    let nested = |depth: usize, operators: usize, inner: &str| {
        (0..depth).fold(inner.to_owned(), |inner, _| {
            format!("a[{inner}{}]", "+0".repeat(operators))
        })
    };
    // Each item is a level, and so is every fourth operator of a sum around it.
    for (depth, operators, runs) in [
        (8, 0, true),
        (8, 7, true),
        (2, 60, true),
        (4, 60, false),
        (200, 0, false),
        (200, 3, false),
        (200, 7, false),
        (200, 60, false),
        (20_000, 0, false),
        (20_000, 60, false),
    ] {
        let item = nested(depth, operators, "0");
        for script in [
            format!("(({item}++)); echo ran"),
            format!("a[{item}]=1; echo ran"),
            format!("echo $(({item}{})) ran", "+0".repeat(operators)),
            format!("a=(1); k='{item}'; ((a[$k]++)); echo ran"),
            format!("a=(1); k='{item}'; [[ -v a[$k] ]]; echo ran"),
            format!("a=(1); k='{item}'; echo ${{a[$k]}} ran"),
        ] {
            let output = run(&script).output;
            let expected = if runs {
                output.ends_with("ran")
            } else {
                output.contains("nested deeper than 32 levels while running")
            };
            assert!(
                expected,
                "{depth} {operators} {}: {}",
                script.chars().take(60).collect::<String>(),
                output.chars().take(400).collect::<String>()
            );
        }
    }
    let sums = "+0".repeat(60);
    let keyed = (0..5).fold("0".to_owned(), |inner, _| format!("$((a[{inner}]{sums}))"));
    let refused = run(&format!("echo {keyed}")).output;
    assert!(
        refused.contains("nested deeper than 32 levels while running"),
        "{refused}"
    );
    for depth in [8, 200, 20_000] {
        // Text too deep to be read as a word is a key that isn't there.
        let removal = format!(
            "declare -A a; unset 'a[{}]'; echo ran",
            nested(depth, 0, "$0")
        );
        assert_eq!(output(&removal), "ran", "{depth}");
    }
}
