use sha2::{Digest as _, Sha256};
use std::{
    ffi::OsStr,
    fs::{self, File},
    io::Read as _,
    os::unix::ffi::OsStrExt as _,
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
};

const RELEASE: &str = "bash-5.2.37";
const SOURCE_URL: &str = "https://deb.debian.org/debian/pool/main/b/bash/bash_5.2.37.orig.tar.xz";
const SOURCE_SHA256: &str = "370704c9c859f4060b7df19055e43bb9b5fa09d887699cf6ba87885c5485d36a";

#[must_use]
pub fn bash_52() -> &'static Path {
    static BASH: OnceLock<PathBuf> = OnceLock::new();
    BASH.get_or_init(|| select_bash(Command::new("bash"), build_bash))
}

fn select_bash(mut bash: Command, build: impl FnOnce() -> PathBuf) -> PathBuf {
    let probe = bash
        .args([
            "--noprofile",
            "--norc",
            "-c",
            r#"printf '%s.%s\0%s' "${BASH_VERSINFO[0]}" "${BASH_VERSINFO[1]}" "$BASH""#,
        ])
        .env_remove("BASH_ENV")
        .output();
    if let Ok(output) = probe
        && output.status.success()
        && let Some(path) = output.stdout.strip_prefix(b"5.2\0")
    {
        return Path::new(OsStr::from_bytes(path))
            .canonicalize()
            .expect("resolve the Bash 5.2 executable on PATH");
    }
    build()
}

fn build_bash() -> PathBuf {
    let fixture = super::workspace_root()
        .join("target/test-fixtures")
        .join(RELEASE);
    fs::create_dir_all(&fixture).expect("create the Bash 5.2 fixture directory");
    let lock = File::create(fixture.join("build.lock")).expect("open the Bash 5.2 build lock");
    lock.lock()
        .expect("lock the Bash 5.2 fixture across test processes");
    let binary = fixture.join("bash");
    if binary.is_file() {
        return binary;
    }

    let staging = tempfile::tempdir_in(&fixture).expect("stage the Bash 5.2 build");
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
    );
    let actual = source_sha256(&archive);
    assert_eq!(
        actual, SOURCE_SHA256,
        "Bash 5.2 source SHA-256 mismatch for {SOURCE_URL}"
    );
    run(
        Command::new("tar")
            .arg("-xf")
            .arg(&archive)
            .current_dir(staging.path()),
        "extract the verified source with tar",
    );
    let source = staging.path().join(RELEASE);
    run(
        Command::new("./configure")
            .arg("--without-bash-malloc")
            .current_dir(&source),
        "configure the source with a working C toolchain",
    );
    run(
        Command::new("make")
            .args(["-j4", "bash"])
            .current_dir(&source),
        "compile the source with make",
    );
    fs::rename(source.join("bash"), &binary).expect("publish the completed Bash 5.2 fixture");
    binary
}

fn source_sha256(path: &Path) -> String {
    let mut archive = File::open(path).expect("open the Bash 5.2 source for SHA-256 verification");
    let mut hash = Sha256::new();
    let mut buffer = [0; 8192];
    loop {
        let count = archive
            .read(&mut buffer)
            .expect("read the Bash 5.2 source for SHA-256 verification");
        if count == 0 {
            return hash
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
        }
        hash.update(&buffer[..count]);
    }
}

fn run(command: &mut Command, step: &str) {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("Bash 5.2 fixture could not {step}: {error}"));
    assert!(
        output.status.success(),
        "Bash 5.2 fixture could not {step} ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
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
            assert_eq!(select_bash(probe, || built.clone()), built);
        }
    }
}
