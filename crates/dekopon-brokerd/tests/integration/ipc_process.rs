#![allow(clippy::unwrap_used)]
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]

#[path = "../../src/observed.rs"]
mod observed;

use std::{
    fs,
    io::Read as _,
    os::unix::{
        fs::{MetadataExt as _, PermissionsExt as _, chown},
        process::CommandExt as _,
    },
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use dekopon_broker_protocol::{BrokerClient, ClientError, ERROR_UNAUTHENTICATED, FrameLimits};
use serde_json::json;

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().expect("inspect child exit").is_none() {
            self.0.kill().expect("stop fixture child");
        }
        self.0.wait().expect("reap fixture child");
    }
}

fn wait(command: &mut Command) -> std::process::Output {
    let stdout = tempfile::NamedTempFile::new().unwrap();
    let stderr = tempfile::NamedTempFile::new().unwrap();
    command
        .stdout(stdout.reopen().unwrap())
        .stderr(stderr.reopen().unwrap());
    let mut child = Process(command.spawn().unwrap());
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            return std::process::Output {
                status,
                stdout: fs::read(stdout.path()).unwrap(),
                stderr: fs::read(stderr.path()).unwrap(),
            };
        }
        if Instant::now() >= until {
            drop(child);
            panic!(
                "IPC client exceeded deadline\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&fs::read(stdout.path()).unwrap()),
                String::from_utf8_lossy(&fs::read(stderr.path()).unwrap()),
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test]
async fn sigterm_unlinks_admission_and_exits_zero() {
    let directory = tempfile::tempdir().unwrap();
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let socket = directory.path().join("broker.sock");
    let config = directory.path().join("broker.json");
    let provider = dekopon_test_support::provider_fixture("cli-probe-provider.wasm");
    fs::write(&config, serde_json::to_vec(&json!({
            "apiVersion": "dekopon.dev/brokerd/v1alpha1",
            "socketPath": socket,
            "providers": [provider],
            "identities": [{"uid": dekopon_brokerd::current_uid(), "principal": "caller", "actor": {"type": "service", "principal": "caller"}}],
            "serverLimits": {"shutdownGraceMs": 1100, "ioTimeoutMs": 500},
            "hostLimits": {"maxTimeoutMs": 100}
        })).unwrap()).unwrap();
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    let mut child = Process(
        Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .args(["--config", config.to_str().unwrap()])
            .stdin(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let until = Instant::now() + Duration::from_secs(30);
    while !socket.exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "broker failed to start"
        );
        assert!(Instant::now() < until, "broker readiness deadline");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let until = Instant::now() + Duration::from_secs(5);
    let stream = loop {
        match tokio::net::UnixStream::connect(&socket).await {
            Ok(stream) => break stream,
            Err(error) => {
                assert!(Instant::now() < until, "broker did not listen: {error}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    use tokio::io::AsyncWriteExt as _;
    let mut stream = stream;
    stream.write_all(&[0]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let status = Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "signal was delivered");
    let until = Instant::now() + Duration::from_millis(300);
    while socket.exists() {
        assert!(
            Instant::now() < until,
            "SIGTERM must unlink before the connection drains"
        );
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "connection is still active"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(stream);
    let until = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < until, "shutdown deadline");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(status.success(), "SIGTERM completed a clean bounded drain");
    assert!(!socket.exists(), "admission socket was removed on shutdown");
}

#[test]
fn an_over_deadline_connection_makes_the_broker_process_exit_nonzero() {
    const ROLE: &str = "DEKOPON_SHUTDOWN_PROCESS_CHILD";
    if std::env::var_os(ROLE).is_some() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let code = observed::finish(runtime, over_deadline_child());
        std::process::exit(if code == std::process::ExitCode::SUCCESS {
            0
        } else {
            1
        });
    }
    let mut child = Process(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ipc_process::an_over_deadline_connection_makes_the_broker_process_exit_nonzero",
                "--nocapture",
            ])
            .env(ROLE, "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let until = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < until, "process bounded shutdown");
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut diagnostic = String::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut diagnostic)
        .unwrap();
    assert!(!status.success(), "deadline exit: {diagnostic}");
    assert!(
        diagnostic.contains("broker connections did not finish within the shutdown grace period"),
        "nonzero exit is the broker's deadline refusal: {diagnostic}"
    );
}

#[test]
fn unavailable_stderr_preserves_the_broker_failure_exit_within_the_deadline() {
    use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};

    const ROLE: &str = "DEKOPON_UNAVAILABLE_STDERR_CHILD";
    const GRACE: Duration = Duration::from_secs(5);
    if std::env::var_os(ROLE).is_some() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let code = observed::finish(runtime, async {
            let deadline = dekopon_brokerd::ShutdownDeadline::default();
            deadline.start(GRACE);
            tokio::time::advance(GRACE).await;
            observed::observed(
                Install::new(Console {
                    format: ConsoleFormat::Json,
                    writer: ConsoleWriter::Stdout("bk-stdout"),
                    filter: ConsoleFilter::Directive("info".into()),
                }),
                async { Err::<(), _>(dekopon_brokerd::ServerError::ShutdownTimeout) },
                Some(deadline),
            )
            .await
        });
        std::process::exit(if code == std::process::ExitCode::SUCCESS {
            0
        } else {
            1
        });
    }
    let (reader, writer) = std::io::pipe().unwrap();
    let flags = fcntl_getfl(&writer).unwrap();
    fcntl_setfl(&writer, flags | OFlags::NONBLOCK).unwrap();
    let mut fill = &[0; 4096][..];
    loop {
        match rustix::io::write(&writer, fill) {
            Ok(_) => {}
            Err(rustix::io::Errno::AGAIN) if fill.len() > 1 => fill = &fill[..1],
            Err(rustix::io::Errno::AGAIN) => break,
            Err(error) => panic!("fill stderr pipe: {error}"),
        }
    }
    fcntl_setfl(&writer, flags).unwrap();
    for reader in [Some(reader), None] {
        let until = Instant::now() + GRACE;
        let mut child = Process(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "ipc_process::unavailable_stderr_preserves_the_broker_failure_exit_within_the_deadline",
                    "--nocapture",
                ])
                .env(ROLE, "1")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(writer.try_clone().unwrap())
                .spawn()
                .unwrap(),
        );
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < until,
                "stderr must not extend the shutdown deadline"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(
            status.code(),
            Some(1),
            "stderr availability must preserve the failure exit"
        );
        drop(reader);
    }
}

async fn over_deadline_child() -> std::process::ExitCode {
    use dekopon_broker_protocol::{BrokerResponse, ResponseEnvelope, read_frame};
    use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
    use dekopon_test_support::shutdown_on;
    use tokio::io::AsyncWriteExt as _;

    let directory = tempfile::tempdir().unwrap();
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let socket = directory.path().join("broker.sock");
    let config = directory.path().join("broker.json");
    let provider = dekopon_test_support::provider_fixture("cli-probe-provider.wasm");
    fs::write(&config, serde_json::to_vec(&json!({
        "apiVersion": "dekopon.dev/brokerd/v1alpha1",
        "socketPath": socket,
        "providers": [provider],
        "identities": [{"uid": dekopon_brokerd::current_uid(), "principal": "caller", "actor": {"type": "service", "principal": "caller"}}],
        "serverLimits": {"maxConnections": 1, "shutdownGraceMs": 1100, "ioTimeoutMs": 500},
        "hostLimits": {"maxTimeoutMs": 100}
    })).unwrap()).unwrap();
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    tokio::time::pause();
    let (clock_stop, mut clock_stopped) = tokio::sync::oneshot::channel();
    // A runnable task prevents Tokio's idle clock advance while readiness depends on real I/O.
    let clock = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut clock_stopped => break,
                () = tokio::task::yield_now() => {}
            }
        }
    });
    let deadline = dekopon_brokerd::ShutdownDeadline::default();
    let install = Install::new(Console {
        format: ConsoleFormat::Json,
        writer: ConsoleWriter::Stdout("bk-stdout"),
        filter: ConsoleFilter::Directive("info".into()),
    });
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(observed::observed(
        install,
        dekopon_brokerd::run(config, shutdown_on(stopped), deadline.clone()),
        Some(deadline.clone()),
    ));
    let mut stream = loop {
        if let Ok(stream) = tokio::net::UnixStream::connect(&socket).await {
            break stream;
        }
        assert!(!server.is_finished(), "broker failed before readiness");
        tokio::task::yield_now().await;
    };
    stream.write_all(&[0]).await.unwrap();
    let mut probe = tokio::net::UnixStream::connect(&socket).await.unwrap();
    let response = read_frame::<_, ResponseEnvelope>(&mut probe, FrameLimits::default())
        .await
        .unwrap();
    assert!(
        matches!(
            response.response,
            BrokerResponse::Error { code, .. } if code == dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED
        ),
        "the partial-frame connection owns the only admission permit"
    );
    stop.send(()).unwrap();
    while socket.exists() {
        assert!(!server.is_finished(), "broker exited before unlink");
        tokio::task::yield_now().await;
    }
    let fixed = deadline
        .get()
        .expect("unlink follows shutdown deadline start");
    tokio::time::advance(fixed - tokio::time::Instant::now()).await;
    let code = server.await.unwrap();
    clock_stop.send(()).unwrap();
    clock.await.unwrap();
    drop(stream);
    code
}

fn owned(path: &Path, uid: u32, gid: u32, mode: u32, root: bool) {
    if root {
        chown(path, Some(uid), Some(gid)).unwrap();
    }
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn ipc_process_boundary() {
    if let Ok(role) = std::env::var("DEKOPON_IPC_TEST_ROLE") {
        let socket = std::env::var("DEKOPON_IPC_TEST_SOCKET").unwrap();
        let uid: u32 = std::env::var("DEKOPON_IPC_TEST_SERVER_UID")
            .unwrap()
            .parse()
            .unwrap();
        if role == "unmapped" {
            let mut stream = tokio::net::UnixStream::connect(&socket).await.unwrap();
            let response = dekopon_broker_protocol::read_frame::<
                _,
                dekopon_broker_protocol::ResponseEnvelope,
            >(&mut stream, FrameLimits::default())
            .await
            .unwrap();
            assert!(
                matches!(response.response, dekopon_broker_protocol::BrokerResponse::Error { code, .. } if code == ERROR_UNAUTHENTICATED)
            );
            return;
        }
        let client = BrokerClient::new(
            socket,
            uid,
            FrameLimits {
                max_frame_bytes: 2 * 1024 * 1024,
                io_timeout: Duration::from_secs(2),
            },
        )
        .unwrap();
        let result = client
            .session_surface(Some(dekopon_broker_protocol::Attestation::for_subject(
                dekopon_core::AttestedSubject::one(
                    "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
                )
                .unwrap(),
                "chat-agent".parse().unwrap(),
            )))
            .await
            .map(|surface| surface.capabilities);
        match role.as_str() {
            "mapped" | "owner" => assert_eq!(result.expect("mapped OS peer accepted").len(), 1),
            "wrong-pin" | "wrong-group" => {
                assert!(matches!(result, Err(ClientError::UnsafeSocket)))
            }
            "wrong-server" => assert!(
                matches!(result, Err(ClientError::ServerIdentity { expected, actual }) if expected == uid && actual == 0)
            ),
            _ => panic!("unknown fixture role"),
        }
        if role == "mapped" && std::env::var_os("DEKOPON_IPC_TEST_PRIVATE").is_some() {
            let private =
                std::path::PathBuf::from(std::env::var("DEKOPON_IPC_TEST_PRIVATE").unwrap());
            for name in ["api-token", "broker.json", "storage/sentinel"] {
                assert_eq!(
                    fs::read(private.join(name)).unwrap_err().kind(),
                    std::io::ErrorKind::PermissionDenied,
                    "gateway cannot read {name}"
                );
                assert_eq!(
                    fs::OpenOptions::new()
                        .write(true)
                        .open(private.join(name))
                        .unwrap_err()
                        .kind(),
                    std::io::ErrorKind::PermissionDenied,
                    "gateway cannot write {name}"
                );
            }
            assert_eq!(
                fs::write(private.join("storage/forged"), b"no")
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::PermissionDenied
            );
            let parent = Path::new(&std::env::var("DEKOPON_IPC_TEST_SOCKET").unwrap())
                .parent()
                .unwrap()
                .to_path_buf();
            assert_eq!(
                fs::write(parent.join("forged"), b"no").unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied,
                "IPC group cannot replace listener"
            );
        }
        return;
    }
    let root = dekopon_brokerd::current_uid() == 0;
    if std::env::var_os("DEKOPON_REQUIRE_CROSS_UID").is_some() {
        assert!(
            root && cfg!(target_os = "linux"),
            "distinct-UID acceptance requires Linux root in a disposable container"
        );
    }
    let server_uid = if root {
        65532
    } else {
        dekopon_brokerd::current_uid()
    };
    let client_uid = if root { 65533 } else { server_uid };
    let gid = if root {
        65534
    } else {
        rustix::process::getegid().as_raw()
    };
    let directory = tempfile::tempdir().unwrap();
    owned(directory.path(), server_uid, gid, 0o755, root);
    let private = directory.path().join("private");
    let ipc = directory.path().join("ipc");
    fs::create_dir(&private).unwrap();
    fs::create_dir(&ipc).unwrap();
    owned(&private, server_uid, gid, 0o700, root);
    owned(&ipc, server_uid, gid, 0o710, root);
    let storage = private.join("storage");
    fs::create_dir(&storage).unwrap();
    owned(&storage, server_uid, gid, 0o700, root);
    fs::write(storage.join("sentinel"), "private storage").unwrap();
    owned(&storage.join("sentinel"), server_uid, gid, 0o600, root);
    let provider = private.join("cli-probe.wasm");
    fs::copy(
        dekopon_test_support::provider_fixture("cli-probe-provider.wasm"),
        &provider,
    )
    .unwrap();
    let secret = private.join("api-token");
    fs::write(&secret, "IPC-PRIVATE-SENTINEL").unwrap();
    let policy = private.join("policy.cedar");
    fs::write(&policy, r#"@id("cpetersen-may-prompt-chat-agent")
permit(principal == Dekopon::Principal::"cpetersen", action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"chat-agent");
@id("cpetersen-cli-probe-upper")
permit(principal == Dekopon::Principal::"cpetersen", action == Dekopon::Action::"cli-probe.upper", resource == Dekopon::Provider::"cli-probe");"#).unwrap();
    let socket = ipc.join("broker.sock");
    let config = private.join("broker.json");
    let mut identities = vec![
        json!({"uid": client_uid, "principal": "caller", "actor": {"type": "service", "principal": "caller"}, "attestor": {}}),
    ];
    if root {
        identities.push(json!({"uid": server_uid, "principal": "caller", "actor": {"type": "service", "principal": "caller"}, "attestor": {}}));
    }
    fs::write(&config, serde_json::to_vec(&json!({
        "apiVersion": "dekopon.dev/brokerd/v1alpha1", "socketPath": socket,
        "policiesPath": policy,
        "providers": [provider], "identities": identities,
        "principals": {"cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}},
        "capabilities": {"cli-probe": {"constraints": {"timeoutMs": 30000}, "capabilities": {"cli-probe.upper": {}}}}
    })).unwrap()).unwrap();
    for path in [&provider, &secret, &policy, &config] {
        owned(path, server_uid, gid, 0o600, root);
    }
    let settings = directory.path().join("gateway.d");
    fs::create_dir(&settings).unwrap();
    owned(&settings, 0, gid, 0o750, root);
    let file = settings.join("gateway.yaml");
    fs::write(
        &file,
        "apiVersion: dekopon.dev/gatewayd/v1alpha1\nmodels: {}\n",
    )
    .unwrap();
    owned(&file, 0, gid, 0o640, root);
    let mut check = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
    check
        .arg("check")
        .arg(&config)
        .arg("--gateway-config")
        .arg(&file);
    if root {
        check.uid(server_uid).gid(gid);
    }
    let report = wait(&mut check);
    assert!(report.status.success(), "broker check failed: {report:?}");
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
    command
        .args(["--config", config.to_str().unwrap()])
        .arg("--gateway-config")
        .arg(&settings)
        .env("RUST_LOG", "error")
        .stdin(Stdio::null());
    if root {
        command.uid(server_uid).gid(gid);
    }
    let mut broker = Process(command.spawn().unwrap());
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            broker.0.try_wait().unwrap().is_none(),
            "broker exited before ready"
        );
        if fs::symlink_metadata(&socket).is_ok_and(|m| m.permissions().mode() & 0o7777 == 0o660) {
            break;
        }
        assert!(Instant::now() < until, "broker socket readiness deadline");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let metadata = fs::symlink_metadata(&socket).unwrap();
    assert_eq!(metadata.uid(), server_uid);
    assert_eq!(metadata.gid(), gid);
    let run_client = |role: &str, uid: u32, pin: u32, socket: &Path| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "ipc_process::ipc_process_boundary",
                "--nocapture",
            ])
            .env("DEKOPON_IPC_TEST_ROLE", role)
            .env("DEKOPON_IPC_TEST_SOCKET", socket)
            .env("DEKOPON_IPC_TEST_SERVER_UID", pin.to_string())
            .stdin(Stdio::null());
        if root {
            command
                .uid(uid)
                .gid(gid)
                .env("DEKOPON_IPC_TEST_PRIVATE", &private);
        }
        dekopon_test_support::assert_child_test_passed(&wait(&mut command));
    };
    let mut probe = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
    probe.args(["probe", "--socket", socket.to_str().unwrap()]);
    if root {
        probe.uid(server_uid).gid(gid);
    }
    let probe = wait(&mut probe);
    assert!(probe.status.success(), "broker probe failed: {probe:?}");
    run_client("mapped", client_uid, server_uid, &socket);
    run_client("owner", server_uid, server_uid, &socket);
    run_client("wrong-pin", client_uid, server_uid.wrapping_add(1), &socket);
    if root {
        assert_ne!(client_uid, server_uid);
        run_client("unmapped", 65530, server_uid, &socket);
        let fake = ipc.join("counterfeit.sock");
        let listener = tokio::net::UnixListener::bind(&fake).unwrap();
        owned(&fake, server_uid, gid, 0o660, root);
        run_client("wrong-server", client_uid, server_uid, &fake);
        let (mut connection, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        use tokio::io::AsyncReadExt as _;
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), connection.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0,
            "wrong server receives no request bytes"
        );
        chown(&fake, None, Some(65529)).unwrap();
        run_client("wrong-group", client_uid, server_uid, &fake);
        println!(
            "DISTINCT-UID PASS: broker=65532 gateway=65533 IPC-group=65534; mapped, owner, unmapped, pin, live-peer, gid and private-file boundaries"
        );
    } else {
        println!(
            "OWNER-UID ONLY: distinct-UID acceptance was not exercised; run with DEKOPON_REQUIRE_CROSS_UID=1 in Linux root container"
        );
    }
}
