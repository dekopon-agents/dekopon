use dekopon_concurrency::{FileLock, FileLockError};
use sha2::{Digest as _, Sha256};
use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read as _, Seek as _},
    os::unix::{ffi::OsStrExt as _, process::CommandExt as _},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::OnceLock,
    time::{Duration, Instant},
};

const RELEASE: &str = "bash-5.2.37";
const SOURCE_URL: &str = "https://deb.debian.org/debian/pool/main/b/bash/bash_5.2.37.orig.tar.xz";
const SOURCE_SHA256: &str = "370704c9c859f4060b7df19055e43bb9b5fa09d887699cf6ba87885c5485d36a";
// Every setup command has a deadline, so a stalled build releases the lock other test processes wait on.
const PROBE_LIMIT: Duration = Duration::from_secs(10);
const STEP_LIMIT: Duration = Duration::from_secs(900);

#[must_use]
pub fn bash_52() -> &'static Path {
    static BASH: OnceLock<io::Result<PathBuf>> = OnceLock::new();
    BASH.get_or_init(|| select_bash(Command::new("bash"), build_bash))
        .as_deref()
        .unwrap_or_else(|error| panic!("Bash 5.2 fixture: {error}"))
}

fn select_bash(
    mut bash: Command,
    build: impl FnOnce() -> io::Result<PathBuf>,
) -> io::Result<PathBuf> {
    let probe = bounded(
        bash.args([
            "--noprofile",
            "--norc",
            "-c",
            r#"printf '%s.%s\0%s' "${BASH_VERSINFO[0]}" "${BASH_VERSINFO[1]}" "$BASH""#,
        ])
        .env_remove("BASH_ENV"),
        "probe the Bash on PATH",
        PROBE_LIMIT,
    );
    if let Ok(output) = probe
        && output.status.success()
        && let Some(path) = output.stdout.strip_prefix(b"5.2\0")
    {
        return fixture_io(
            "resolve the Bash 5.2 executable on PATH",
            Path::new(OsStr::from_bytes(path)).canonicalize(),
        );
    }
    build()
}

fn build_bash() -> io::Result<PathBuf> {
    let fixture = super::workspace_root()
        .join("target/test-fixtures")
        .join(RELEASE);
    fixture_io("create the fixture directory", fs::create_dir_all(&fixture))?;
    let lock = fixture_io(
        "open the build lock",
        File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(fixture.join("build.lock")),
    )?;
    let _lock = FileLock::new(
        "fixture.bash_build",
        STEP_LIMIT * 4,
        FileLock::HOLD_THRESHOLD,
    )
    .acquire_blocking(lock, None)
    .map_err(|error| match error {
        FileLockError::Refused(refused) => io::Error::new(io::ErrorKind::TimedOut, refused),
        FileLockError::Io(source) => source,
    })?;
    let binary = fixture.join("bash");
    if binary.is_file() {
        return Ok(binary);
    }

    let staging = fixture_io("stage the build", tempfile::tempdir_in(&fixture))?;
    let archive = staging.path().join("source.tar.xz");
    run(
        Command::new("curl")
            .args([
                "--disable",
                "--fail",
                "--silent",
                "--show-error",
                "--max-time",
                "120",
                "--user-agent",
                "dekopon-test-support",
                "--output",
            ])
            .arg(&archive)
            .arg(SOURCE_URL),
        "download the pinned source with curl",
    )?;
    let actual = fixture_io(
        "read the source for SHA-256 verification",
        source_sha256(&archive),
    )?;
    if actual != SOURCE_SHA256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "source SHA-256 mismatch for {SOURCE_URL}: expected {SOURCE_SHA256}, got {actual}"
            ),
        ));
    }
    run(
        Command::new("tar")
            .arg("-xf")
            .arg(&archive)
            .current_dir(staging.path()),
        "extract the verified source with tar",
    )?;
    let source = staging.path().join(RELEASE);
    // The oracle is noninteractive, so it can omit Readline and its termcap dependency.
    run(
        Command::new("./configure")
            .args(["--without-bash-malloc", "--disable-readline"])
            .current_dir(&source),
        "configure the source with a working C toolchain",
    )?;
    run(
        Command::new("make")
            .args(["-j4", "bash"])
            .current_dir(&source),
        "compile the source with make",
    )?;
    fixture_io(
        "publish the completed fixture",
        fs::rename(source.join("bash"), &binary),
    )?;
    Ok(binary)
}

fn source_sha256(path: &Path) -> io::Result<String> {
    let mut archive = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 8192];
    loop {
        let count = archive.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(hash
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn fixture_io<T>(step: &str, result: io::Result<T>) -> io::Result<T> {
    result.map_err(|error| io::Error::new(error.kind(), format!("could not {step}: {error}")))
}

fn bounded(command: &mut Command, step: &str, limit: Duration) -> io::Result<Output> {
    let mut stdout = fixture_io(step, tempfile::tempfile())?;
    let mut stderr = fixture_io(step, tempfile::tempfile())?;
    let mut child = fixture_io(
        step,
        command
            .stdin(Stdio::null())
            .stdout(fixture_io(step, stdout.try_clone())?)
            .stderr(fixture_io(step, stderr.try_clone())?)
            .process_group(0)
            .spawn(),
    )?;
    let deadline = Instant::now() + limit;
    let status = loop {
        if let Some(status) = fixture_io(step, child.try_wait())? {
            break status;
        }
        if Instant::now() >= deadline {
            // The step's own children, such as make's compilers, share its process group.
            let _group = Command::new("kill")
                .args(["-s", "KILL", "--", &format!("-{}", child.id())])
                .status();
            let _kill = child.kill();
            let _reap = child.wait();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("could not {step}: no exit within {}s", limit.as_secs()),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let read = |file: &mut File| -> io::Result<Vec<u8>> {
        file.rewind()?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    };
    Ok(Output {
        status,
        stdout: fixture_io(step, read(&mut stdout))?,
        stderr: fixture_io(step, read(&mut stderr))?,
    })
}

fn run(command: &mut Command, step: &str) -> io::Result<()> {
    let output = bounded(command, step, STEP_LIMIT)?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "could not {step} ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn incompatible_bash_on_path_uses_the_source_build() {
        let directory = tempfile::tempdir().expect("private PATH for the Bash probe");
        let bash = directory.path().join("bash");
        let built = directory.path().join("built-bash");
        for version in ["3.2", "5.3"] {
            fs::write(
                &bash,
                format!("#!/bin/sh\nprintf '{version}\\0%s' \"$0\"\n"),
            )
            .expect("write an incompatible Bash version probe");
            fs::set_permissions(&bash, fs::Permissions::from_mode(0o700))
                .expect("make the incompatible probe executable");
            let mut probe = Command::new("bash");
            probe.env("PATH", directory.path());
            assert_eq!(
                select_bash(probe, || Ok(built.clone())).expect("source build result"),
                built
            );
        }
    }
}
