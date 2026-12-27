use std::process::Command;

#[test]
#[ignore = "cargo test --locked -p dekopon-shell --lib record_bash_answers -- --ignored"]
fn record_bash_answers() {
    // An unquoted expansion must have no files to match.
    let empty = tempfile::tempdir().unwrap();
    let mut rows = Vec::new();
    for (name, text) in super::corpus::odd_texts() {
        for (place, script) in super::places(text) {
            let output = Command::new("bash")
                .current_dir(empty.path())
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("LC_ALL", "C.UTF-8")
                .args(["--noprofile", "--norc", "-c", &script])
                .output()
                .unwrap();
            let status = output.status.code().unwrap();
            assert!(
                matches!(status, 0 | 1) && output.stderr.is_empty(),
                "{name}/{place}: {output:?}"
            );
            let stdout = String::from_utf8(output.stdout).unwrap();
            serde_json::to_writer(&mut rows, &(name, place, status, stdout)).unwrap();
            rows.push(b'\n');
        }
    }
    let json = String::from_utf8(rows)
        .unwrap()
        .replace('\u{202e}', "\\u202e")
        .replace('\u{200f}', "\\u200f")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{85}', "\\u0085");
    std::fs::write("tests/odd_text/bash.jsonl", json).unwrap();
}
