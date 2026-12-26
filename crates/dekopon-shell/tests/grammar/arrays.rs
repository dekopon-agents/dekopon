use super::ifs::compare;

#[test]
fn compound_assignments_build_arrays_as_in_bash() {
    for script in [
        r#"a=(x "y z" ''); probe args "${a[@]}"; probe args "$a" "${#a}" "${#a[@]}""#,
        "a=(x\n# c\ny); probe args \"${a[@]}\"",
        r#"a=([2]=x [0]=y z); probe args "${a[@]}"; probe args "$a" "${#a}" "${#a[@]}""#,
        r#"x='p q'; a=([2]=$x); probe args "${a[@]}" "${#a[@]}""#,
        r#"x='p q'; a=($x); probe args "${a[@]}""#,
        r#"IFS=,; x='p,q r'; a=($x); probe args "${a[@]}""#,
        r#"a=($(printf 'x y\nz')); probe args "${a[@]}""#,
        r#"f() { a=("$@"); probe args "${a[@]}" "${#a[@]}"; }; f 'p q' '' r"#,
    ] {
        compare(script);
    }
}

#[test]
fn appends_and_element_writes_edit_arrays_as_in_bash() {
    for script in [
        r#"a=(one two three); i=1; probe args "${a[i]}" "${a[i+1]}" "${a[-1]}" "${#a[i]}""#,
        r#"a=(p q r); i=1; probe args "${a[ i ]}" "${a[i + 1]}" "${a[$i - 1]}" "${a[i * 2]}" "${#a[5 % 3]}" "${a[7 % ${#a[@]}]}""#,
        "a=(p q r); probe args \"${a[1\n+ 1]}\" ${a[1 + 1]}",
        r#"a=(); probe args "${a[@]}" "${#a[@]}"; a+=(""); probe args "${a[@]}" "${#a[@]}""#,
        r#"a=([3]=z); a[1]+=v; a[1]+=w; probe args "${a[@]}" "${#a[@]}" "${a[-3]}""#,
        r#"a=(one two); a+=("${a[@]}"); probe args "${a[@]}" "${#a[@]}""#,
        r#"a=(); for x in 'one two' '' three; do a+=("$(printf '%s' "$x")"); done; probe args "${a[@]}""#,
        r#"a=(outer); f() { local a; a=(inner ""); a[0]+=' item'; probe args "${a[@]}"; }; f; probe args "${a[@]}""#,
        r#"a=(x y); a+=(w); probe args "${a[@]}""#,
        r#"a=(x y); a+=(); probe args "${a[@]}""#,
        r#"a=(x y z); a[1]=Q; probe args "${a[@]}""#,
        r#"a=(x y z); a[1]+=z; probe args "${a[@]}""#,
        r#"a=(x y z); a[-1]=Z; probe args "${a[@]}""#,
        r#"a=(x y z); i=0; a[i+1]=v; probe args "${a[@]}""#,
        r#"a=(x); a+=z; probe args "${a[@]}""#,
        r#"s=foo; s+=(bar); probe args "${s[@]}" "${#s[@]}""#,
        r#"s=foo; s[1]=bar; probe args "${s[@]}" "${#s[@]}""#,
        r#"unset u; u+=(a); u[3]+=b; probe args "${u[@]}" "${#u[@]}""#,
        r#"a=([3]=x); a+=(y); probe args "${a[@]}" "${#a[@]}" "${a[4]}""#,
        r#"a=(); a[${#a[@]}]=p; a[${#a[@]}]=q; probe args "${a[@]}""#,
    ] {
        compare(script);
    }
}

#[test]
fn scalar_writes_to_an_array_set_its_first_element_as_in_bash() {
    for script in [
        r#"a=(x y); a=v; probe args "${a[@]}""#,
        r#"a=(x y); for a in p q; do :; done; probe args "${a[@]}""#,
        r#"a=(x y); printf 'r\n' | read a; probe args "${a[@]}""#,
        r#"a=(x y); a=$(echo '[1, 2]'); probe args "${a[@]}""#,
        r#"a=(x y); b=$a; probe args "$b""#,
        r#"a=(x y); b=${a[@]}; probe args "$b""#,
        r#"a=(x y); IFS=,; b=${a[*]}; probe args "$b""#,
        r#"a=(3 4); probe args "$((a + 1))" "${a:-d}" "${a#3}""#,
    ] {
        compare(script);
    }
}
