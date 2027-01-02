#![cfg(test)]
#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]

#[cfg(unix)]
mod access;

use std::{path::Path, process::Command};

use tempfile::TempDir;

const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
const OTHER_SUBJECT: &str = "drn:slack:user:t0123abc:u8xyz";

const CATALOG: &str = r"apiVersion: dekopon.dev/v1alpha1
kind: Agent
metadata:
  name: reviewer
spec:
  description: A fixture agent
  enabled: true
";

fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-console"));
    command.env_remove("DEKOPON_CONSOLE_SUBJECT");
    command.env_remove("DEKOPON_BROKER_UID");
    command
}

fn catalog() -> (TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().expect("create a catalog fixture");
    let path = directory.path().join("dekopon.yaml");
    std::fs::write(&path, CATALOG).expect("write the catalog fixture");
    (directory, path)
}

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn help_lists_every_flag_a_deployment_might_need() {
    let output = binary()
        .arg("--help")
        .output()
        .expect("the console binary starts");

    assert_eq!(output.status.code(), Some(0));
    let help = stdout(&output);
    for flag in [
        "--max-capability-calls",
        "--subject",
        "--agent",
        "--profile",
        "--profiles",
        "--idle",
        "--telemetry",
        "--socket",
        "--server-uid",
    ] {
        assert!(help.contains(flag), "{flag} is undocumented: {help}");
    }
    for removed in ["--structured", "--smoke-conversation"] {
        assert!(!help.contains(removed), "{removed} is gone: {help}");
    }
}

#[test]
fn run_help_shows_each_form_and_says_what_lasts_and_what_is_real() {
    let output = binary().args(["run", "--help"]).output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    let help = stdout(&output);
    for text in [
        " 'fs ls'\n",
        " - < script.sh\n",
        " --tool-text\n",
        "Effects are real",
        "is there for the next run",
    ] {
        assert!(help.contains(text), "{text}: {help}");
    }
    let limit = dekopon_process::Limits::default().timeout.as_secs();
    assert!(
        help.contains(&format!("124 when it is stopped after {limit} seconds")),
        "{help}"
    );
}

#[test]
fn the_view_without_a_terminal_names_the_command_that_needs_none() {
    let (_dir, config) = catalog();
    let output = binary()
        .args(["--subject", SUBJECT, "--config"])
        .arg(config)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("TTY"));
    assert!(stderr(&output).contains("`dekopon-console run`"));
}

#[test]
fn run_takes_a_script_or_the_tool_text_and_never_both_or_neither() {
    for arguments in [&["run"][..], &["run", "--tool-text", "echo hi"]] {
        let output = binary().args(arguments).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
        assert!(stdout(&output).is_empty());
    }
}

#[test]
fn the_call_bound_is_a_number_and_is_checked_at_the_command_line() {
    for value in ["lots", "0", "257"] {
        let output = binary()
            .args(["--max-capability-calls", value])
            .output()
            .expect("the console binary starts");
        assert_eq!(
            output.status.code(),
            Some(2),
            "accepted {value}: {}",
            stderr(&output)
        );
    }
}

#[test]
fn no_subject_refuses_before_it_touches_anything() {
    let output = binary().output().expect("the console binary starts");

    assert_eq!(output.status.code(), Some(1));
    let message = stderr(&output);
    assert!(message.contains("--subject"), "{message}");
    assert!(message.contains("DEKOPON_CONSOLE_SUBJECT"), "{message}");
    assert!(
        message.contains("defaultProfile"),
        "the refusal must name the authored identity route: {message}"
    );
}

#[test]
fn a_subject_no_service_could_issue_is_refused_at_the_command_line() {
    let output = binary()
        .args(["--subject", "sms.15550100000"])
        .output()
        .expect("the console binary starts");

    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn every_flag_together_passes_parsing_and_stops_at_the_tty_gate() {
    let (_directory, path) = catalog();
    let socket = Path::new("/nonexistent/dekopon/broker.sock");
    let output = binary()
        .args(["--config".as_ref(), path.as_os_str()])
        .args(["--socket".as_ref(), socket.as_os_str()])
        .args([
            "--subject",
            "drn:slack:user:t0123abc:u9xyz",
            "--max-capability-calls",
            "5",
        ])
        .output()
        .expect("the console binary starts");

    let message = stderr(&output);
    assert_ne!(
        output.status.code(),
        Some(2),
        "every one of these is a supported flag: {message}"
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(
        message.contains("TTY"),
        "the interactive command must refuse without a terminal before contacting broker: {message}"
    );
}

fn profile_fixture(text: &str) -> (TempDir, std::path::PathBuf, std::path::PathBuf) {
    let (dir, catalog) = catalog();
    let profiles = dir.path().join("profiles.yaml");
    std::fs::write(&profiles, text).expect("profiles fixture");
    (dir, catalog, profiles)
}

const PROFILE: &str = "defaultProfile: family\nprofiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n    maxCapabilityCalls: 3\n";

#[test]
fn authored_default_profile_is_accepted_without_subject() {
    let (_dir, catalog, profiles) = profile_fixture(PROFILE);
    let output = binary()
        .args(["--config".as_ref(), catalog.as_os_str()])
        .args(["--profiles".as_ref(), profiles.as_os_str()])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("TTY"), "{}", stderr(&output));
}

#[test]
fn explicit_profile_is_bound_to_its_agent() {
    let (_dir, catalog, profiles) = profile_fixture(PROFILE);
    let output = binary()
        .args(["--config".as_ref(), catalog.as_os_str()])
        .args(["--profiles".as_ref(), profiles.as_os_str()])
        .args(["--profile", "family", "--agent", "other"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("conflicts"), "{}", stderr(&output));
}

#[test]
fn explicit_subject_cannot_be_replaced_by_a_later_picker_profile() {
    let profiles_text = "profiles:\n  - name: first\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n  - name: second\n    agent: other\n    subject: drn:slack:user:t0123abc:u8xyz\n";
    let (_dir, catalog, profiles) = profile_fixture(profiles_text);
    let output = binary()
        .args(["--config".as_ref(), catalog.as_os_str()])
        .args(["--profiles".as_ref(), profiles.as_os_str()])
        .args(["--subject", "drn:slack:user:t0123abc:u7xyz"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let message = stderr(&output);
    assert!(
        message.contains("--subject") && message.contains("--profiles"),
        "{message}"
    );
    assert!(
        !message.contains("TTY"),
        "must refuse before opening the picker: {message}"
    );
}

#[test]
fn ambiguous_profiles_never_select_the_first_identity() {
    let duplicate = format!(
        "{}  - name: second\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n",
        PROFILE
    );
    let (_dir, catalog, profiles) = profile_fixture(&duplicate);
    let output = binary()
        .args(["--config".as_ref(), catalog.as_os_str()])
        .args(["--profiles".as_ref(), profiles.as_os_str()])
        .args(["--agent", "reviewer"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("multiple profiles"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn unknown_agent_and_profile_names_refuse_before_connecting() {
    let (_dir, catalog, profiles) = profile_fixture(PROFILE);
    let base = || {
        let mut cmd = binary();
        cmd.args(["--config".as_ref(), catalog.as_os_str()]);
        cmd.args(["--profiles".as_ref(), profiles.as_os_str()]);
        cmd
    };
    let unknown = base().args(["--agent", "missing"]).output().unwrap();
    assert!(
        stderr(&unknown).contains("unknown agent"),
        "{}",
        stderr(&unknown)
    );
    let unknown = base().args(["--profile", "missing"]).output().unwrap();
    assert!(
        stderr(&unknown).contains("unknown profile"),
        "{}",
        stderr(&unknown)
    );
}

#[test]
fn malformed_profile_document_and_missing_default_are_refused() {
    for text in [
        "defaultProfile: missing\nprofiles: []\n",
        "profiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n    maxCapabilityCalls: 0\n",
        "profiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n    scope: {kind: slack, transport: operator, conversation: {kind: directMessage, id: d0123abc}, trigger: message}\n",
        "profiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n    unknownField: true\n",
        "profiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n    model: test-model\n",
        "profiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n    maxSteps: 2\n",
        "profiles:\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n  - name: family\n    agent: reviewer\n    subject: drn:slack:user:t0123abc:u9xyz\n",
    ] {
        let (_dir, catalog, profiles) = profile_fixture(text);
        let output = binary()
            .args(["--config".as_ref(), catalog.as_os_str()])
            .args(["--profiles".as_ref(), profiles.as_os_str()])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            stderr(&output).contains("profile configuration"),
            "{}",
            stderr(&output)
        );
    }
}

#[test]
fn obsolete_profile_scope_is_refused_even_when_other_fields_are_valid() {
    let text = format!(
        "{PROFILE}    scope: {{kind: local, transport: console-smoke, conversation: {{kind: directMessage, id: console-smoke}}, trigger: message}}\n"
    );
    let (_dir, catalog, profiles) = profile_fixture(&text);
    let output = binary()
        .args(["--config".as_ref(), catalog.as_os_str()])
        .args(["--profiles".as_ref(), profiles.as_os_str()])
        .output()
        .unwrap();
    let message = stderr(&output);
    assert!(message.contains("profile configuration"), "{message}");
    assert!(message.contains("unknown field"), "{message}");
    assert!(!message.contains("TTY"), "{message}");
}

#[test]
fn no_terminal_refuses_direct_selection_without_contacting_broker() {
    let (_dir, catalog) = catalog();
    let output = binary()
        .args(["--config".as_ref(), catalog.as_os_str()])
        .args([
            "--subject",
            "drn:slack:user:t0123abc:u9xyz",
            "--agent",
            "reviewer",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("TTY"), "{}", stderr(&output));
}

#[test]
fn an_agents_directory_in_dekopon_config_loads_every_agent_and_its_instructions_file() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("..data");
    std::fs::create_dir(&data).unwrap();
    for (name, text) in [
        (
            "lange-family.yaml",
            "apiVersion: dekopon.dev/v1alpha1\nkind: Agent\nmetadata:\n  name: lange-family\nspec:\n  description: Family chat\n  instructionsFile: lange-family.md\n",
        ),
        ("lange-family.md", "Answer the family kindly.\n"),
        ("reviewer.yaml", CATALOG),
    ] {
        std::fs::write(data.join(name), text).unwrap();
        std::os::unix::fs::symlink(Path::new("..data").join(name), dir.path().join(name)).unwrap();
    }

    for agent in ["lange-family", "reviewer"] {
        let output = binary()
            .env("DEKOPON_CONFIG", dir.path())
            .args([
                "--subject",
                "drn:slack:user:t0123abc:u9xyz",
                "--agent",
                agent,
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(stderr(&output).contains("TTY"), "{}", stderr(&output));
    }
    let catalog = dekopon_config::LocalCatalog::load(dir.path()).unwrap();
    let family = catalog
        .agents()
        .find(|agent| agent.metadata.name == "lange-family")
        .unwrap();
    assert_eq!(
        family.spec.instructions.as_deref(),
        Some("Answer the family kindly.\n")
    );
}

#[test]
fn an_empty_catalog_refuses_before_terminal_setup() {
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty.yaml");
    std::fs::write(&empty, "").unwrap();
    let output = binary()
        .args(["--config".as_ref(), empty.as_os_str()])
        .args(["--subject", "drn:slack:user:t0123abc:u9xyz"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("configuration contains no resources"),
        "{}",
        stderr(&output)
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct PtyBroker {
    child: std::process::Child,
    dir: TempDir,
    socket: std::path::PathBuf,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for PtyBroker {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn pty_broker_fixture() -> PtyBroker {
    use std::os::unix::fs::PermissionsExt as _;
    let broker = dekopon_test_support::brokerd_path();
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = root.join("policy.cedar");
    let config = root.join("broker.yaml");
    let socket = root.join("broker.sock");
    let private = |path: &Path, bytes: &[u8]| {
        std::fs::write(path, bytes).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    };
    let providers = ["cli-probe-provider.wasm", "storage-probe-provider.wasm"].map(|name| {
        let component = root.join(name);
        private(
            &component,
            &std::fs::read(dekopon_test_support::provider_fixture(name)).unwrap(),
        );
        component
    });
    private(
        &policy,
        br#"@id("console-agent") permit(principal, action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"reviewer") when { context.via == "dekopon-console" };
@id("console-effects") permit(principal, action in [Dekopon::Action::"cli-probe.upper", Dekopon::Action::"storage-probe.run"], resource) when { context.via == "dekopon-console" && context.agent == "reviewer" };"#,
    );
    private(
        &config,
        serde_json::json!({
            "apiVersion": "dekopon.dev/brokerd/v1alpha1",
            "socketPath": socket,
            "policiesPath": policy,
            "providers": providers,
            "identities": [{
                "uid": rustix::process::geteuid().as_raw(),
                "principal": "dekopon-console",
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]},
            }],
            "principals": {
                "maintainer": {"subjects": [SUBJECT]},
                "second": {"subjects": [OTHER_SUBJECT]},
            },
            "storage": {
                "rootPath": root.join("storage"),
                "maxRootBytes": 67_108_864,
                "maxNamespaceBytes": 16_777_216,
                "maxFileBytes": 1_048_576,
                "maxOpenHandles": 64,
            },
            "capabilities": {
                "cli-probe": {
                    "constraints": {"timeoutMs": 30000},
                    "capabilities": {"cli-probe.upper": {}},
                },
                "storage-probe": {
                    "constraints": {"timeoutMs": 30000, "storage": {
                        "interface": "durable-files",
                        "access": "read-write",
                        "scope": "shared-conversation",
                    }},
                    "capabilities": {"storage-probe.run": {}},
                },
            },
        })
        .to_string()
        .as_bytes(),
    );
    let log = std::fs::File::create(dir.path().join("broker.log")).unwrap();
    let child = Command::new(broker)
        .arg("--config")
        .arg(&config)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    wait_for_broker(child, dir, socket, 300)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn wait_for_broker(
    child: std::process::Child,
    dir: TempDir,
    socket: std::path::PathBuf,
    polls: usize,
) -> PtyBroker {
    let mut broker = PtyBroker { child, dir, socket };
    for _ in 0..polls {
        if broker.socket.exists() {
            return broker;
        }
        if let Some(status) = broker.child.try_wait().unwrap() {
            panic!(
                "broker startup {status}: {}",
                std::fs::read_to_string(broker.dir.path().join("broker.log")).unwrap()
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    panic!("broker did not bind");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn broker_fixture_reaps_only_its_child_on_panic() {
    use rustix::process::{Pid, Signal, WaitOptions, kill_process, waitpid};
    use std::os::unix::net::UnixListener;

    let mut unrelated = PtyBroker {
        dir: tempfile::tempdir().unwrap(),
        socket: Default::default(),
        child: Command::new("sleep").arg("60").spawn().unwrap(),
    };
    for (script, bind, polls, expected) in [
        ("exec sleep 60", false, 1, "broker did not bind"),
        (
            "echo startup-marker; exit 37",
            false,
            300,
            "broker startup exit status: 37: startup-marker",
        ),
        ("exec sleep 60", true, 1, "check after bind"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("broker.sock");
        let _listener = bind.then(|| UnixListener::bind(&socket).unwrap());
        let log = std::fs::File::create(dir.path().join("broker.log")).unwrap();
        let child = Command::new("sh")
            .args(["-c", script])
            .stdout(log)
            .spawn()
            .unwrap();
        let pid = Pid::from_child(&child);
        let result = std::panic::catch_unwind(|| {
            let mut broker = wait_for_broker(child, dir, socket, polls);
            assert!(
                broker.child.try_wait().unwrap().is_some(),
                "check after bind"
            );
        });
        let observed = waitpid(Some(pid), WaitOptions::NOHANG);
        if let Ok(None) = observed {
            kill_process(pid, Signal::KILL).unwrap();
            waitpid(Some(pid), WaitOptions::empty()).unwrap();
        }
        let panic = result.unwrap_err();
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap();
        assert_eq!(message.trim_end(), expected);
        assert!(
            matches!(observed, Err(rustix::io::Errno::CHILD)),
            "waitpid after {expected}: {observed:?}"
        );
        assert!(unrelated.child.try_wait().unwrap().is_none());
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn pty_console(socket: &Path, catalog: &Path, direct: bool) -> String {
    use std::io::{Read as _, Write as _};
    use std::process::Stdio;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};
    let capture = tempfile::tempdir().unwrap();
    let transcript = capture.path().join("pty.log");
    let mut cmd = Command::new("script");
    #[cfg(target_os = "macos")]
    cmd.args([
        "-q",
        transcript.to_str().unwrap(),
        "sh",
        "-c",
        "stty cols 80 rows 24; exec \"$@\"",
        "sh",
        env!("CARGO_BIN_EXE_dekopon-console"),
    ]);
    #[cfg(target_os = "linux")]
    {
        let executable = env!("CARGO_BIN_EXE_dekopon-console").replace('\'', "'\\''");
        let command = format!(
            "stty cols 80 rows 24; exec '{executable}'{}",
            if direct { " --agent reviewer" } else { "" }
        );
        cmd.args(["-q", "-c", &command, transcript.to_str().unwrap()]);
    }
    cmd.env("DEKOPON_CONFIG", catalog)
        .env("DEKOPON_BROKER_SOCKET", socket)
        .env("DEKOPON_CONSOLE_SUBJECT", "drn:slack:user:t0123abc:u9xyz");
    #[cfg(target_os = "macos")]
    if direct {
        cmd.args(["--agent", "reviewer"]);
    }
    let mut child = cmd
        .env("TERM", "xterm-256color")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let output = Arc::new(Mutex::new(Vec::new()));
    let received = Arc::clone(&output);
    let mut stdout = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut chunk = [0; 4096];
        while let Ok(count) = stdout.read(&mut chunk) {
            if count == 0 {
                break;
            }
            received.lock().unwrap().extend_from_slice(&chunk[..count]);
        }
    });
    let mut stdin = child.stdin.take().unwrap();
    let mut expected = if direct { "reviewer:" } else { "picker" };
    let deadline = Instant::now() + Duration::from_secs(20);
    let observed = loop {
        let text = output.lock().unwrap().clone();
        let shown = String::from_utf8_lossy(&text);
        if shown.contains(expected) {
            if expected == "reviewer:" {
                stdin.write_all(b"probe upper --text typed\r").unwrap();
                expected = "TYPED";
                continue;
            }
            break shown.into_owned();
        }
        if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
            drop(child.kill());
            drop(child.wait());
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .unwrap();
            panic!(
                "PTY console did not display {expected}: {shown}; stderr: {stderr}; log: {}",
                String::from_utf8_lossy(&std::fs::read(&transcript).unwrap_or_default())
            );
        }
        std::thread::sleep(Duration::from_millis(30));
    };
    stdin.write_all(b"\x03").unwrap();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "PTY console exited {status}");
            break;
        }
        if Instant::now() >= deadline {
            drop(child.kill());
            drop(child.wait());
            panic!("console did not quit");
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    reader.join().unwrap();
    observed
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn exact_agent_runs_a_typed_command_while_omitted_agent_stays_in_picker() {
    let fixture = pty_broker_fixture();
    let (_dir, catalog) = catalog();
    let direct = pty_console(&fixture.socket, &catalog, true);
    assert!(
        direct.contains("reviewer:")
            && direct.contains("capabilities")
            && direct.contains("granted"),
        "direct selection did not open the broker leg: {direct}"
    );
    let picker = pty_console(&fixture.socket, &catalog, false);
    assert!(
        !picker.contains("reviewer:"),
        "bare selection opened a leg without picker action"
    );
}

#[test]
fn run_refuses_an_implicit_default_profile_before_broker_connection() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("agents.yaml");
    let profiles = dir.path().join("profiles.yaml");
    std::fs::write(&catalog, format!("{CATALOG}---\napiVersion: dekopon.dev/v1alpha1\nkind: Agent\nmetadata:\n  name: second\nspec:\n  description: Second agent\n  enabled: true\n")).unwrap();
    std::fs::write(&profiles, "defaultProfile: second-profile\nprofiles:\n  - name: second-profile\n    agent: second\n    subject: drn:slack:user:t0123abc:u9xyz\n").unwrap();
    let output = binary()
        .args(["run", "echo hi", "--config"])
        .arg(catalog)
        .arg("--profiles")
        .arg(profiles)
        .args(["--socket", "/nonexistent/broker.sock"])
        .output()
        .unwrap();
    let message = stderr(&output);
    assert_eq!(output.status.code(), Some(1), "{message}");
    assert!(
        message.contains("--agent") && message.contains("--profile"),
        "{message}"
    );
    assert!(
        !message.contains("connect") && !message.contains("broker.sock"),
        "{message}"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn run(fixture: &PtyBroker, subject: &str) -> Command {
    let mut command = binary();
    command
        .env(
            "DEKOPON_CONFIG",
            fixture.socket.with_file_name("agents.yaml"),
        )
        .env("DEKOPON_BROKER_SOCKET", &fixture.socket)
        .env(
            "DEKOPON_BROKER_UID",
            rustix::process::geteuid().as_raw().to_string(),
        )
        .env("DEKOPON_CONSOLE_SUBJECT", subject)
        .args(["run", "--agent", "reviewer"]);
    std::fs::write(fixture.socket.with_file_name("agents.yaml"), CATALOG).unwrap();
    command
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_whole_script_prints_what_the_agent_reads_and_exits_with_its_last_code() {
    use std::{io::Write as _, process::Stdio};
    let fixture = pty_broker_fixture();
    let script = "cat <<EOF\nfirst\n:asset second\nEOF\nfor word in one two; do\n  probe upper --text \"$word\"\ndone\nnosuch\n";
    let argument = run(&fixture, SUBJECT).arg(script).output().unwrap();
    let mut child = run(&fixture, SUBJECT)
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let piped = child.wait_with_output().unwrap();
    for output in [argument, piped] {
        assert_eq!(output.status.code(), Some(127), "{}", stderr(&output));
        assert_eq!(
            stdout(&output),
            "first\n:asset second\n{\"text\":\"ONE\"}\n{\"text\":\"TWO\"}\ndekopon-shell: nosuch: command not found\n"
        );
        assert_eq!(stderr(&output), "");
    }
    let quiet = run(&fixture, SUBJECT).arg(":asset").output().unwrap();
    assert_eq!(quiet.status.code(), Some(127), "{}", stdout(&quiet));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_file_one_run_leaves_is_there_for_the_same_persons_next_run_only() {
    let fixture = pty_broker_fixture();
    let storage = |subject| run(&fixture, subject).arg("storageprobe").output().unwrap();
    let first = storage(SUBJECT);
    assert_eq!(first.status.code(), Some(0), "{}", stdout(&first));
    let next = storage(SUBJECT);
    assert_ne!(next.status.code(), Some(0));
    assert_eq!(stdout(&next), "storage probe failed\n");
    let other = storage(OTHER_SUBJECT);
    assert_eq!(other.status.code(), Some(0), "{}", stdout(&other));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn long_output_is_shortened_as_a_turn_shortens_it() {
    let fixture = pty_broker_fixture();
    let output = run(&fixture, SUBJECT)
        .arg("jq -n 'range(20000)'")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(
        text.starts_with("Warning: truncated output (original token count: "),
        "{}",
        &text[..200]
    );
    assert!(text.contains(" tokens truncated…"));
    assert!(
        text.ends_with("not kept: this agent can't read the workspace; for a read, the missing part comes back by running it again through grep, head or tail]\n"),
        "{}",
        &text[text.len() - 300..]
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn the_tool_text_names_the_agents_words_and_runs_nothing() {
    let fixture = pty_broker_fixture();
    let output = run(&fixture, SUBJECT).arg("--tool-text").output().unwrap();
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(
        text.contains("Command words: probe, storageprobe."),
        "{text}"
    );
    for word in ["probe", "storageprobe"] {
        assert!(text.contains(&format!("--help for `{word}`:\n")), "{text}");
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_console_failure_is_one_line_on_stderr_and_nothing_on_stdout() {
    let fixture = pty_broker_fixture();
    let stranger = "drn:slack:user:t0123abc:u7xyz";
    let mut absent = run(&fixture, SUBJECT);
    absent.args(["--socket", "/nonexistent/broker.sock"]);
    let mut unknown = binary();
    unknown
        .env(
            "DEKOPON_CONFIG",
            fixture.socket.with_file_name("agents.yaml"),
        )
        .args(["run", "--agent", "nobody", "--subject", SUBJECT]);
    for (mut command, reason) in [
        (absent, "no broker found at /nonexistent/broker.sock"),
        (
            unknown,
            "unknown agent nobody in the catalog, which has: reviewer",
        ),
        (
            run(&fixture, stranger),
            "the broker refused agent reviewer for drn:slack:user:t0123abc:u7xyz; its log says why under message=broker.capabilities.refused",
        ),
    ] {
        let output = command.arg("echo hi").output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(stdout(&output), "");
        let message = stderr(&output);
        assert!(message.contains(reason), "{message}");
        assert_eq!(message.lines().count(), 1, "{message}");
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_collector_that_never_answers_leaves_the_scripts_own_code() {
    let fixture = pty_broker_fixture();
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let telemetry = fixture.socket.with_file_name("telemetry.yaml");
    for collector in [
        silent.local_addr().unwrap().to_string(),
        "127.0.0.1:9".to_owned(),
    ] {
        std::fs::write(
            &telemetry,
            format!("endpoint: http://{collector}\nexportTimeoutMs: 200\n"),
        )
        .unwrap();
        let output = run(&fixture, SUBJECT)
            .arg("--telemetry")
            .arg(&telemetry)
            .arg("nosuch")
            .output()
            .unwrap();
        let message = stderr(&output);
        assert!(
            message.contains("warning: telemetry flush/shutdown failed"),
            "{message}"
        );
        assert_eq!(output.status.code(), Some(127), "{message}");
        assert_eq!(
            stdout(&output),
            "dekopon-shell: nosuch: command not found\n"
        );
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn the_call_bound_limits_one_script() {
    let fixture = pty_broker_fixture();
    let output = run(&fixture, SUBJECT)
        .args(["--max-capability-calls", "1"])
        .arg("probe upper --text one; probe upper --text two")
        .output()
        .unwrap();
    assert_ne!(output.status.code(), Some(0));
    let text = stdout(&output);
    assert!(text.contains("ONE") && !text.contains("TWO"), "{text}");
}

#[test]
fn idle_starts_without_a_catalog_and_exits_on_sigterm() {
    let mut child = binary()
        .arg("--idle")
        .args(["--telemetry", "/nonexistent/ignored-by-idle.yaml"])
        .env("DEKOPON_BROKER_SOCKET", "/nonexistent/broker.sock")
        .env("DEKOPON_BROKER_UID", "65532")
        .env(
            "DEKOPON_CONSOLE_SUBJECT",
            "drn:discord:user::578258790881951745",
        )
        .env("DEKOPON_CONFIG", "/nonexistent/dekopon.yaml")
        .spawn()
        .expect("idle process starts");
    std::thread::sleep(std::time::Duration::from_secs(2));
    assert!(
        child.try_wait().unwrap().is_none(),
        "idle must remain alive without config or broker"
    );
    let signal = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(signal.success(), "send SIGTERM");
    let status = child.wait().expect("SIGTERM exits idle");
    assert!(status.success(), "idle must exit gracefully: {status}");
}

#[test]
fn invalid_telemetry_fails_before_startup_without_echoing_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("telemetry.yaml");
    for text in [
        "endpoint: http://user:synthetic-secret@localhost",
        "endpoint: http://localhost\nheaders: synthetic-secret",
        "endpoint: synthetic-secret\ntransport: invalid",
    ] {
        std::fs::write(&config, text).unwrap();
        let output = binary()
            .arg("--telemetry")
            .arg(&config)
            .arg("-vv")
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(stdout(&output).is_empty());
        assert!(stderr(&output).contains("telemetry"));
        assert!(!stderr(&output).contains("synthetic-secret"));
    }
}
