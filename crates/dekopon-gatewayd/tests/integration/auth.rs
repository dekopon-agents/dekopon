#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::{
    path::PathBuf,
    process::{Command, Output},
};

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"))
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

const CREDENTIAL_FIXTURE: &str = concat!(
    r#"{"version":1,"access":"access-token-fixture","refresh":"refresh-token-fixture","#,
    r#""expiresAt":1700000000,"accountId":"acct-fixture"}"#,
    "\n"
);

const CREDENTIAL_FIXTURE_BASE64: &str = concat!(
    "eyJ2ZXJzaW9uIjoxLCJhY2Nlc3MiOiJhY2Nlc3MtdG9rZW4tZml4dHVyZSIsInJlZnJlc2giOiJy",
    "ZWZyZXNoLXRva2VuLWZpeHR1cmUiLCJleHBpcmVzQXQiOjE3MDAwMDAwMDAsImFjY291bnRJZCI6",
    "ImFjY3QtZml4dHVyZSJ9Cg=="
);

fn credential_fixture(directory: &std::path::Path, contents: &str) -> PathBuf {
    let path = directory.join("chatgpt-auth.json");
    std::fs::write(&path, contents).expect("write credential fixture");
    path
}

fn export(auth_file: &std::path::Path, arguments: &[&str]) -> Output {
    binary()
        .args(["auth", "chatgpt", "export", "--no-color", "--auth-file"])
        .arg(auth_file)
        .args(arguments)
        .output()
        .expect("CLI process starts")
}

#[test]
fn chatgpt_export_emits_secret_manifests_and_raw_credentials() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let auth_file = credential_fixture(directory.path(), CREDENTIAL_FIXTURE);

    let output = export(&auth_file, &["--expose-credential"]);

    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        format!(
            "# Exported by `dekopon-gatewayd auth chatgpt export`. This manifest carries a live ChatGPT access token and\n\
             # a rotating refresh token; base64 here is Kubernetes' encoding for `data`, not encryption.\n\
             #\n\
             # The refresh token rotates: whichever process refreshes next invalidates this copy. Seed it once\n\
             # into a writable directory, never overwrite a newer credential file with it, and re-export after\n\
             # a deliberate rotation.\n\
             apiVersion: v1\n\
             kind: Secret\n\
             metadata:\n  \
               name: dekopon-chatgpt-auth\n  \
               labels:\n    \
                 app.kubernetes.io/component: chatgpt-credential\n    \
                 app.kubernetes.io/managed-by: dekopon-auth-export\n    \
                 app.kubernetes.io/name: dekopon\n\
             type: Opaque\n\
             data:\n  \
               chatgpt-auth.json: {CREDENTIAL_FIXTURE_BASE64}\n"
        )
    );

    let output = export(
        &auth_file,
        &[
            "--expose-credential",
            "--namespace",
            "dekopon",
            "--secret-name",
            "chatgpt-seed",
        ],
    );

    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(stdout(&output).contains("  name: chatgpt-seed\n  namespace: dekopon\n"));

    let output = export(&auth_file, &["--expose-credential", "--format", "raw"]);

    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(stdout(&output), CREDENTIAL_FIXTURE);
    let diagnostics = stderr(&output);
    assert!(diagnostics.contains("rotates"), "{diagnostics}");
    assert!(diagnostics.contains("in the clear"), "{diagnostics}");
    assert!(!stdout(&output).contains("rotates"));
}

#[test]
fn chatgpt_export_rejects_quiet_before_reading_credentials() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let fixture = credential_fixture(directory.path(), CREDENTIAL_FIXTURE);
    let export = ["auth", "chatgpt", "export", "--expose-credential"];
    for auth_file in [fixture, directory.path().join("missing-auth.json")] {
        for format in [&[][..], &["--format", "raw"]] {
            for position in 1..=export.len() {
                let (before, after) = export.split_at(position);
                let output = binary()
                    .env_clear()
                    .args(before)
                    .arg("--quiet")
                    .args(after)
                    .args(format)
                    .arg("--auth-file")
                    .arg(&auth_file)
                    .output()
                    .expect("export starts");
                let diagnostics = stderr(&output);
                assert_eq!(
                    output.status.code(),
                    Some(2),
                    "{before:?} --quiet {after:?} {format:?} {auth_file:?}: {diagnostics}"
                );
                assert!(diagnostics.contains("--quiet"), "{diagnostics}");
                assert!(!diagnostics.contains("rotates"), "{diagnostics}");
                assert!(output.stdout.is_empty());
            }
        }
    }
}

#[test]
fn chatgpt_export_rejects_unusable_credentials() {
    for (contents, diagnostic) in [
        (None, "not logged in to ChatGPT"),
        (Some("{ not json"), "could not parse ChatGPT credentials"),
        (
            Some(r#"{"version":1,"access":"","refresh":"","expiresAt":0,"accountId":""}"#),
            "incomplete",
        ),
    ] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let auth_file = match contents {
            Some(contents) => credential_fixture(directory.path(), contents),
            None => directory.path().join("missing-auth.json"),
        };
        let output = export(&auth_file, &["--expose-credential"]);

        assert_eq!(output.status.code(), Some(1));
        assert!(stderr(&output).contains(diagnostic));
        assert!(stdout(&output).is_empty());
    }
}

#[test]
fn auth_isolated_from_gateway_config_transport_and_telemetry_discovery() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let auth_file = directory.path().join("missing-auth.json");
    let output = binary()
        .env_clear()
        .env(
            "DEKOPON_CONFIG",
            directory.path().join("absent-catalog.yaml"),
        )
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", "not an endpoint")
        .current_dir(directory.path())
        .arg("--config")
        .arg(directory.path())
        .args(["auth", "chatgpt", "status", "--auth-file"])
        .arg(&auth_file)
        .args(["-o", "json"])
        .output()
        .expect("gateway auth starts without any transport credential environment");
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(stderr(&output).is_empty(), "{}", stderr(&output));
    let status: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("only status JSON");
    assert_eq!(status["account"], "chatgpt");
    assert_eq!(status["credentialFile"], auth_file.display().to_string());
    assert_eq!(status["signedIn"], false);
    assert_eq!(status["expired"], false);
    assert!(!auth_file.exists());
}

#[test]
fn status_formats_and_logout_never_disclose_credentials() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let auth_file = credential_fixture(directory.path(), CREDENTIAL_FIXTURE);
    let quiet = binary()
        .env_clear()
        .args(["auth", "--quiet", "chatgpt", "status", "--auth-file"])
        .arg(&auth_file)
        .output()
        .expect("status starts");
    assert_eq!(quiet.status.code(), Some(0), "{}", stderr(&quiet));
    assert!(quiet.stdout.is_empty());

    for format in ["table", "name", "json", "yaml"] {
        let output = binary()
            .env_clear()
            .args(["auth", "chatgpt", "status", "--auth-file"])
            .arg(&auth_file)
            .args(["-o", format])
            .output()
            .expect("status starts");
        assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
        for token in [
            "access-token-fixture",
            "refresh-token-fixture",
            "acct-fixture",
        ] {
            assert!(!stdout(&output).contains(token));
            assert!(!stderr(&output).contains(token));
        }
        match format {
            "json" => {
                let status: serde_json::Value =
                    serde_json::from_slice(&output.stdout).expect("JSON");
                assert_eq!(status["signedIn"], true);
                assert_eq!(status["expired"], true);
            }
            "yaml" => {
                let status: serde_yaml::Value =
                    serde_yaml::from_slice(&output.stdout).expect("YAML");
                assert_eq!(status["signedIn"].as_bool(), Some(true));
                assert_eq!(status["expired"].as_bool(), Some(true));
            }
            "name" => assert_eq!(stdout(&output), "auth/chatgpt\n"),
            _ => assert!(stdout(&output).contains("signed in; refresh required")),
        }
    }
    let other = directory.path().join("other-client.json");
    std::fs::write(&other, "synthetic unrelated client").expect("other client fixture");
    for _ in 0..2 {
        let output = binary()
            .env_clear()
            .args(["auth", "chatgpt", "logout", "--auth-file"])
            .arg(&auth_file)
            .args(["-o", "json"])
            .output()
            .expect("logout starts");
        assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
        let status: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
        assert_eq!(status["signedIn"], false);
        assert_eq!(status["expired"], false);
        assert!(!auth_file.exists());
        assert_eq!(
            std::fs::read_to_string(&other).expect("other client remains"),
            "synthetic unrelated client"
        );
        assert!(!stdout(&output).contains("token-fixture"));
        assert!(!stderr(&output).contains("token-fixture"));
    }
}

#[test]
fn serving_requires_config_and_auth_flags_do_not_change_daemon_logging() {
    for arguments in [
        vec![],
        vec!["--quiet"],
        vec!["--output", "json"],
        vec!["get", "agents"],
    ] {
        let output = binary()
            .env_clear()
            .args(arguments)
            .output()
            .expect("usage starts");
        assert_eq!(output.status.code(), Some(2));
        assert!(stdout(&output).is_empty());
    }
    for operation in ["login", "status", "logout", "export"] {
        let output = binary()
            .env_clear()
            .args(["auth", "chatgpt", operation, "--help"])
            .output()
            .expect("help never starts device login");
        assert_eq!(output.status.code(), Some(0));
        assert!(stdout(&output).contains("--auth-file"));
        assert!(stderr(&output).is_empty());
        if operation == "export" {
            let help = stdout(&output);
            assert!(
                help.contains("prints real credential material in the clear"),
                "{help}"
            );
            assert!(help.contains("--expose-credential"), "{help}");
        }
    }
}

#[test]
fn malformed_credential_diagnostics_never_reflect_values() {
    use std::os::unix::fs::PermissionsExt;
    for field in ["version", "expiresAt"] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let marker = format!("synthetic-malformed-{field}-only");
        let mut document: serde_json::Value =
            serde_json::from_str(CREDENTIAL_FIXTURE).expect("fixture JSON");
        document[field] = marker.clone().into();
        let bytes = serde_json::to_vec(&document).expect("encode synthetic document");
        let path = directory.path().join("malformed.json");
        std::fs::write(&path, &bytes).expect("write synthetic credential");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .expect("private fixture");
        for command in ["status", "export"] {
            for verbosity in [None, Some("-v"), Some("-vv")] {
                let mut cli = binary();
                cli.env_clear()
                    .args(["auth", "chatgpt", command, "--no-color", "--auth-file"])
                    .arg(&path);
                if command == "export" {
                    cli.arg("--expose-credential");
                }
                if let Some(flag) = verbosity {
                    cli.arg(flag);
                }
                let output = cli.output().expect("CLI starts");
                let diagnostic = stderr(&output);
                assert_eq!(output.status.code(), Some(1));
                assert!(output.stdout.is_empty());
                for value in [
                    &marker,
                    "access-token-fixture",
                    "refresh-token-fixture",
                    "acct-fixture",
                ] {
                    assert!(!stdout(&output).contains(value));
                    assert!(!diagnostic.contains(value));
                }
                assert!(diagnostic.contains("could not parse ChatGPT credentials"));
                assert!(diagnostic.contains(path.to_str().expect("UTF-8 path")));
                assert!(diagnostic.contains("expected an object with integer `version`"));
                assert!(diagnostic.contains("at line 1, column "));
                if verbosity == Some("-vv") {
                    assert!(diagnostic.contains("category: Data"), "{diagnostic}");
                }
                assert_eq!(std::fs::read(&path).expect("read fixture"), bytes);
            }
        }
    }
}

#[test]
fn non_parse_credential_io_failure_keeps_cause_and_debug_context() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("loop.json");
    std::os::unix::fs::symlink(&path, &path).expect("self-referential symlink");
    let cause = std::fs::File::open(&path).expect_err("ELOOP").to_string();
    for command in ["status", "export"] {
        for verbosity in ["-v", "-vv"] {
            let mut cli = binary();
            cli.env_clear()
                .args([
                    "auth",
                    "chatgpt",
                    command,
                    verbosity,
                    "--no-color",
                    "--auth-file",
                ])
                .arg(&path);
            if command == "export" {
                cli.arg("--expose-credential");
            }
            let output = cli.output().expect("CLI starts");
            let diagnostic = stderr(&output);
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert!(diagnostic.contains("could not read ChatGPT credentials"));
            assert!(diagnostic.contains(path.to_str().expect("UTF-8 path")));
            assert!(diagnostic.contains(&format!("caused by: {cause}")));
            if verbosity == "-vv" {
                assert!(diagnostic.contains("debug:"));
                assert!(diagnostic.contains("ReadAuth"));
                assert!(diagnostic.contains("Os {"));
            }
            assert_eq!(std::fs::read_link(&path).expect("symlink survives"), path);
        }
    }
}

const STAND_IN_ADDRESS: &str =
    "https://claude.ai/oauth/authorize?code=true&client_id=made-up&state=made-up";
const STAND_IN_TOKEN: &str = "sk-ant-oat01-made-up-token-do-not-use";
const CODE_PROMPT: &str = "If the browser shows a code, paste it here and press Enter.";
const TTY_MARKER: &str = "made-up-marker-written-to-dev-tty";

const STAND_IN_CLAUDE: &str = r#"#!/bin/sh
umask 077
[ "$1" = setup-token ] || exit 64
printf '%s' "$CLAUDE_CONFIG_DIR" > "$RECORD/config-dir"
ls -ld "$CLAUDE_CONFIG_DIR" | cut -c1-10 > "$RECORD/config-mode"
printf '%s' "$$" > "$RECORD/pid"
if [ -t 0 ] && [ -t 1 ] && [ -t 2 ]; then echo yes > "$RECORD/terminal"; fi
echo "Welcome to the stand-in"
start=$(printf '%.40s' "$ADDRESS")
case "$MODE" in
  prepainted) printf '%100s\rSign in: %s' '' "$start"; sleep 0.2; printf '\033[2m%s\033[0m\n' "${ADDRESS#"$start"}" ;;
  *) printf 'Sign in: \033]8;;%s\007\033[2m%s\033[0m\n' "$ADDRESS" "$ADDRESS" ;;
esac
printf 'Paste code here if prompted > '
IFS= read -r code
printf '%s' "$code" > "$RECORD/code"
echo "Your OAuth token (valid for 1 year):"
case "$MODE" in
  none) echo "sk-ant-api03-some-other-form" ;;
  two) echo "$TOKEN"; echo "${TOKEN}2" ;;
  last) printf '%s' "$TOKEN"; exit 0 ;;
  rehomed) printf '%s\n\033[H' "$TOKEN"; exit 0 ;;
  spaced) printf 'token:\033[1C%s\033[1C(valid)\n' "$TOKEN" ;;
  prepainted) printf '%100s\r\033[1m%.18s' '' "$TOKEN"; sleep 0.2; printf '\033[31m%s\033[0m\n' "${TOKEN#??????????????????}" ;;
  split) printf '%.18s' "$TOKEN"; sleep 0.2; printf '\033[1m%s\033[0m\n' "${TOKEN#??????????????????}" ;;
  loading) for i in 1 2 3; do printf 'Loading...'; sleep 0.1; printf '\r\033[2K'; done; printf '%s\n' "$TOKEN" ;;
  repaint) sleep 0.5; printf '\033[H\033[2JYour OAuth token (valid for 1 year):\n\n%s\n' "$TOKEN" ;;
  fail) echo "$TOKEN"; exit 1 ;;
  tty) printf '%s\n' "$MARKER" > /dev/tty && echo yes > "$RECORD/tty"; echo "$TOKEN" ;;
  glued) printf '%.18s\342\200\246%s\n' "$TOKEN" "${TOKEN#??????????????????}" ;;
  help) echo "Help: https://docs.example.test/help?t=$TOKEN"; echo "$TOKEN" ;;
  *) printf '\033[1m%s\033[0m\n' "$TOKEN" ;;
esac
echo "Store this token securely."
case "$MODE" in
  leftover) echo '{}' > "$CLAUDE_CONFIG_DIR/settings.json"; echo '{}' > "$CLAUDE_CONFIG_DIR/$TOKEN" ;;
esac
exit 0
"#;

struct StandIn {
    directory: tempfile::TempDir,
}

impl StandIn {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt as _;
        let directory = tempfile::tempdir().expect("temporary directory");
        for child in ["bin", "record", "tokens"] {
            std::fs::create_dir(directory.path().join(child)).expect("stand-in directory");
        }
        let script = directory.path().join("bin/claude");
        std::fs::write(&script, STAND_IN_CLAUDE).expect("write stand-in claude");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
            .expect("stand-in claude is executable");
        Self { directory }
    }

    fn token_file(&self) -> PathBuf {
        self.directory.path().join("tokens/claude")
    }

    fn recorded(&self, name: &str) -> Option<String> {
        std::fs::read_to_string(self.directory.path().join("record").join(name)).ok()
    }

    fn login(&self, mode: &str) -> Output {
        self.login_with(self.command(mode, &self.token_file()))
    }

    fn login_with(&self, mut command: Command) -> Output {
        use std::io::Write as _;
        let mut child = command.spawn().expect("CLI process starts");
        child
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(b"made-up-code\n")
            .expect("type the code");
        child.wait_with_output().expect("CLI process finishes")
    }

    fn login_once_shown(&self, mode: &str) -> Output {
        use std::io::{Read as _, Write as _};
        let mut child = self.start(mode);
        let mut stderr = child.stderr.take().expect("piped stderr");
        let mut seen = Vec::new();
        let mut buffer = [0_u8; 4096];
        while !String::from_utf8_lossy(&seen).contains(STAND_IN_ADDRESS) {
            let mut fds = [rustix::event::PollFd::new(
                &stderr,
                rustix::event::PollFlags::IN,
            )];
            let timeout = rustix::event::Timespec {
                tv_sec: 30,
                tv_nsec: 0,
            };
            let ready = rustix::event::poll(&mut fds, Some(&timeout)).expect("poll stderr");
            let read = match ready {
                0 => 0,
                _ => stderr.read(&mut buffer).expect("read stderr"),
            };
            if read == 0 {
                child.kill().expect("stop the CLI");
                panic!(
                    "{mode}: address not shown before the code: {}",
                    String::from_utf8_lossy(&seen)
                );
            }
            seen.extend_from_slice(&buffer[..read]);
        }
        child
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(b"made-up-code\n")
            .expect("type the code");
        let mut output = child.wait_with_output().expect("CLI process finishes");
        stderr.read_to_end(&mut seen).expect("read stderr");
        output.stderr = seen;
        output
    }

    fn command(&self, mode: &str, token_file: &std::path::Path) -> Command {
        let mut command = binary();
        command.args(["auth", "claude", "login", "--no-color", "--token-file"]);
        command.arg(token_file);
        self.surround(&mut command, mode);
        command
    }

    fn surround(&self, command: &mut Command, mode: &str) {
        let path = std::env::var_os("PATH").unwrap_or_default();
        let mut paths = vec![self.directory.path().join("bin")];
        paths.extend(std::env::split_paths(&path));
        command
            .env("PATH", std::env::join_paths(paths).expect("PATH joins"))
            .env("RECORD", self.directory.path().join("record"))
            .env("MODE", mode)
            .env("ADDRESS", STAND_IN_ADDRESS)
            .env("TOKEN", STAND_IN_TOKEN)
            .env("MARKER", TTY_MARKER)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
    }

    fn start(&self, mode: &str) -> std::process::Child {
        self.command(mode, &self.token_file())
            .spawn()
            .expect("CLI process starts")
    }

    fn assert_config_removed(&self, context: &str) {
        let config = self
            .recorded("config-dir")
            .expect("stand-in saw CLAUDE_CONFIG_DIR");
        assert!(!config.is_empty(), "{context}");
        assert!(
            !std::path::Path::new(&config).exists(),
            "{context}: {config} remains"
        );
    }
}

fn shown(output: &Output) -> String {
    format!("{}{}", stdout(output), stderr(output))
}

fn assert_written(stand_in: &StandIn, output: &Output, context: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    assert_eq!(
        output.status.code(),
        Some(0),
        "{context}: {}",
        shown(output)
    );
    let token_file = stand_in.token_file();
    assert_eq!(
        std::fs::read_to_string(&token_file).expect("token file"),
        STAND_IN_TOKEN,
        "{context}"
    );
    let mode = std::fs::metadata(&token_file)
        .expect("token file")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600, "{context}");
    let shown = shown(output);
    assert!(shown.contains(STAND_IN_ADDRESS), "{context}: {shown}");
    assert_eq!(
        shown.matches("Sign in to Claude at").count(),
        1,
        "{context}: {shown}"
    );
    assert!(shown.contains(CODE_PROMPT), "{context}: {shown}");
    assert!(
        shown.contains(&token_file.display().to_string()),
        "{context}: {shown}"
    );
    for hidden in ["sk-ant-", "Welcome to the stand-in", "Store this token"] {
        assert!(!shown.contains(hidden), "{context}: {shown}");
    }
    assert_eq!(stand_in.recorded("code").as_deref(), Some("made-up-code"));
    assert_eq!(stand_in.recorded("terminal").as_deref(), Some("yes\n"));
    assert_eq!(
        stand_in.recorded("config-mode").as_deref(),
        Some("drwx------\n"),
        "{context}"
    );
    stand_in.assert_config_removed(context);
    let beside = std::fs::read_dir(token_file.parent().expect("parent"))
        .expect("token directory")
        .count();
    assert_eq!(
        beside, 1,
        "{context}: only the token file remains beside it"
    );
}

#[test]
fn claude_login_writes_the_token_privately_and_shows_only_the_address() {
    for mode in [
        "ok",
        "split",
        "loading",
        "repaint",
        "prepainted",
        "rehomed",
        "spaced",
        "last",
    ] {
        let stand_in = StandIn::new();

        let output = stand_in.login_once_shown(mode);

        assert_written(&stand_in, &output, mode);
        assert!(!shown(&output).contains("left files"), "{}", shown(&output));
    }
}

#[test]
fn claude_login_writes_a_readable_private_file_under_any_umask() {
    let stand_in = StandIn::new();
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "umask 0422 && exec \"$@\"", "sh"])
        .arg(env!("CARGO_BIN_EXE_dekopon-gatewayd"))
        .args(["auth", "claude", "login", "--no-color", "--token-file"])
        .arg(stand_in.token_file());
    stand_in.surround(&mut command, "ok");

    let output = stand_in.login_with(command);

    assert_written(&stand_in, &output, "umask 0422");
}

#[test]
fn claude_login_leaves_an_existing_file_alone_when_it_cannot_find_one_token() {
    for (mode, diagnostic) in [
        ("fail", "exit status: 1"),
        ("none", "no token found"),
        ("two", "more than one token"),
        ("glued", "not one printable ASCII word"),
        ("help", "not one printable ASCII word"),
    ] {
        let stand_in = StandIn::new();
        let token_file = stand_in.token_file();
        std::fs::write(&token_file, "previous token\n").expect("existing token file");

        let output = stand_in.login(mode);

        assert_eq!(output.status.code(), Some(1), "{mode}: {}", shown(&output));
        assert_eq!(
            std::fs::read(&token_file).expect("token file"),
            b"previous token\n",
            "{mode}"
        );
        let shown = shown(&output);
        assert!(shown.contains(diagnostic), "{mode}: {shown}");
        assert!(shown.contains(STAND_IN_ADDRESS), "{mode}: {shown}");
        for hidden in [
            "sk-ant-",
            "Welcome to the stand-in",
            "Store this token",
            "docs.example.test",
        ] {
            assert!(!shown.contains(hidden), "{mode}: {shown}");
        }
        stand_in.assert_config_removed(mode);
    }
}

#[test]
fn claude_login_names_the_files_claude_left_in_its_config_directory() {
    let stand_in = StandIn::new();

    let output = stand_in.login("leftover");

    assert_eq!(output.status.code(), Some(0), "{}", shown(&output));
    let stderr = stderr(&output);
    assert!(stderr.contains("now removed"), "{}", shown(&output));
    assert!(stderr.contains("\"settings.json\""), "{}", shown(&output));
    assert!(
        stderr.contains("\"[name holding a key, hidden]\""),
        "{}",
        shown(&output)
    );
    assert!(!stderr.contains("{}"), "{}", shown(&output));
    assert!(!shown(&output).contains("sk-ant-"), "{}", shown(&output));
    stand_in.assert_config_removed("leftover");
}

#[test]
fn claude_login_refuses_a_missing_directory_before_starting_claude() {
    let stand_in = StandIn::new();
    let missing = stand_in.directory.path().join("absent/claude");

    let output = stand_in.login_with(stand_in.command("ok", &missing));

    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("does not exist"),
        "{}",
        shown(&output)
    );
    assert!(!missing.parent().expect("parent").exists());
    assert_eq!(stand_in.recorded("pid"), None, "claude was started");
}

#[test]
fn claude_login_interrupted_stops_claude_and_writes_nothing() {
    let stand_in = StandIn::new();
    let token_file = stand_in.token_file();
    std::fs::write(&token_file, "previous token\n").expect("existing token file");
    let child = stand_in.start("ok");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let stand_in_pid = loop {
        if let Some(pid) = stand_in
            .recorded("pid")
            .and_then(|pid| pid.parse::<i32>().ok())
        {
            break pid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "stand-in never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    std::thread::sleep(std::time::Duration::from_millis(200));
    let pid = rustix::process::Pid::from_raw(i32::try_from(child.id()).expect("pid fits"))
        .expect("nonzero pid");
    rustix::process::kill_process(pid, rustix::process::Signal::INT).expect("interrupt the CLI");

    let output = child.wait_with_output().expect("CLI process finishes");

    assert_eq!(output.status.code(), Some(1), "{}", shown(&output));
    assert!(
        stderr(&output).contains("interrupted"),
        "{}",
        shown(&output)
    );
    assert_eq!(
        std::fs::read(&token_file).expect("token file"),
        b"previous token\n"
    );
    stand_in.assert_config_removed("interrupted");
    let stand_in_pid = rustix::process::Pid::from_raw(stand_in_pid).expect("nonzero pid");
    assert!(
        rustix::process::test_kill_process(stand_in_pid).is_err(),
        "stand-in still runs"
    );
}

#[test]
fn claude_login_without_claude_on_path_writes_nothing() {
    let stand_in = StandIn::new();
    let empty = stand_in.directory.path().join("record");

    let output = binary()
        .args(["auth", "claude", "login", "--no-color", "--token-file"])
        .arg(stand_in.token_file())
        .env("PATH", &empty)
        .env("TMPDIR", &empty)
        .output()
        .expect("CLI process starts");

    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("on PATH"), "{}", shown(&output));
    let left = |path: &std::path::Path| std::fs::read_dir(path).expect("directory").count();
    assert_eq!(left(&stand_in.token_file().with_file_name("")), 0);
    assert_eq!(left(&empty), 0, "the private CLAUDE_CONFIG_DIR is removed");
}

#[test]
fn claude_login_keeps_what_claude_writes_to_dev_tty_off_the_operators_terminal() {
    use std::io::{Read as _, Write as _};
    let stand_in = StandIn::new();
    let (mut operator, terminal) = pty_process::blocking::open().expect("operator terminal");
    operator
        .resize(pty_process::Size::new(24, 200))
        .expect("operator terminal size");
    let command = stand_in.command("tty", &stand_in.token_file());
    let mut child = pty_process::blocking::Command::from(command)
        .spawn(terminal)
        .expect("CLI process starts on the operator terminal");
    operator
        .write_all(b"made-up-code\r")
        .expect("type the code");

    let mut seen = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        let mut fds = [rustix::event::PollFd::new(
            &operator,
            rustix::event::PollFlags::IN,
        )];
        let timeout = rustix::event::Timespec {
            tv_sec: 30,
            tv_nsec: 0,
        };
        let ready = rustix::event::poll(&mut fds, Some(&timeout)).expect("poll operator terminal");
        assert!(
            ready > 0,
            "no output for 30s: {}",
            String::from_utf8_lossy(&seen)
        );
        match operator.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => seen.extend_from_slice(&buffer[..read]),
            Err(error) if error.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) => {
                break;
            }
            Err(error) => panic!("read operator terminal: {error}"),
        }
    }
    let status = child.wait().expect("CLI process finishes");

    let seen = String::from_utf8_lossy(&seen);
    assert!(status.success(), "{seen}");
    assert_eq!(stand_in.recorded("tty").as_deref(), Some("yes\n"), "{seen}");
    assert!(seen.contains(STAND_IN_ADDRESS), "{seen}");
    assert!(!seen.contains(TTY_MARKER), "{seen}");
    assert!(!seen.contains("sk-ant-"), "{seen}");
    assert_eq!(
        std::fs::read_to_string(stand_in.token_file()).expect("token file"),
        STAND_IN_TOKEN
    );
}

#[path = "../../../dekopon-brokerd/src/vm_login_tests/fixture.rs"]
mod vm_login;

#[expect(
    clippy::disallowed_methods,
    reason = "owner: test harness; bound: one current-thread runtime until the broker stops"
)]
#[tokio::test]
async fn claude_login_keeps_the_brokers_expiry_after_a_failed_replacement() {
    use dekopon_test_support::CaptureLayer;
    use std::os::unix::fs::PermissionsExt as _;
    use time::{OffsetDateTime, format_description::well_known::Rfc3339};
    use tracing_subscriber::prelude::*;

    let stand_in = StandIn::new();
    let dir = stand_in.directory.path().join("tokens");
    for path in [stand_in.directory.path(), &dir] {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let before = OffsetDateTime::now_utc().unix_timestamp();
    let output = stand_in.login("ok");
    assert_written(&stand_in, &output, "initial login");
    let after = OffsetDateTime::now_utc().unix_timestamp();
    let mut command = stand_in.command("fail", &stand_in.token_file());
    command.env("TOKEN", format!("{STAND_IN_TOKEN}-replacement"));
    let failed = stand_in.login_with(command);
    assert!(!failed.status.success());
    assert!(!shown(&failed).contains("sk-ant-"));
    assert_eq!(
        std::fs::read_to_string(stand_in.token_file()).unwrap(),
        STAND_IN_TOKEN
    );

    vm_login::configure(&dir, "127.0.0.1:8080", dekopon_brokerd::current_uid());
    let config = dir.join("broker.yaml");
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let boot = || capture.events_where("dekopon_brokerd", &[("message", "credential.expiry")]);
    let stop = async {
        while boot().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        dekopon_brokerd::run(config, stop, dekopon_brokerd::ShutdownDeadline::default()),
    )
    .await
    .expect("broker inspected the login")
    .expect("broker ran");
    let events = boot();
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].field("credential"),
        Some("drn:secret:anthropic/claude")
    );
    let expiry = OffsetDateTime::parse(events[0].field("expires_at").unwrap(), &Rfc3339).unwrap();
    assert!((before..=after).contains(&(expiry - time::Duration::days(365)).unix_timestamp()));
    assert!(!capture.text().contains("sk-ant-"));
}
