use std::{
    env,
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
};

/// The broker executable for integration fixtures.
///
/// A harness that ships prebuilt test executables without Cargo's build tree, such as
/// `scripts/shard-tests.py`, supplies its verified broker in `DEKOPON_TEST_BROKERD`.
/// Otherwise the first caller builds `dekopon-brokerd` into this test's target directory,
/// so a plain `cargo test` exercises the broker and a broken broker build fails the test.
#[must_use]
pub fn brokerd_path() -> &'static Path {
    static BROKERD: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    BROKERD
        .get_or_init(|| env::var_os("DEKOPON_TEST_BROKERD").map_or_else(build, supplied))
        .as_deref()
        .unwrap_or_else(|reason| panic!("{reason}"))
}

fn supplied(path: std::ffi::OsString) -> Result<PathBuf, String> {
    let path = PathBuf::from(path);
    if path.is_file() {
        Ok(path)
    } else {
        Err(format!(
            "DEKOPON_TEST_BROKERD is not a file: {}",
            path.display()
        ))
    }
}

fn build() -> Result<PathBuf, String> {
    let executable = env::current_exe().expect("locate the test executable");
    let target_dir = executable
        .parent()
        .filter(|dir| dir.ends_with("deps"))
        .and_then(Path::parent)
        .and_then(Path::parent)
        .expect("Cargo test executable is in the target directory's profile/deps");
    let cargo = env::var_os("CARGO").unwrap_or_else(|| env!("CARGO").into());

    // Cargo releases the build lock before running test executables.
    let mut command = Command::new(&cargo);
    // Per-test package metadata would make build scripts invalidate fingerprints across test binaries.
    for (key, _) in env::vars_os() {
        let name = key.as_encoded_bytes();
        if name.starts_with(b"CARGO_MANIFEST_") || name.starts_with(b"CARGO_PKG_") {
            command.env_remove(key);
        }
    }
    let output = command
        .current_dir(super::workspace_root())
        .args(["build", "-p", "dekopon-brokerd", "--locked", "--target-dir"])
        .arg(target_dir)
        .output()
        .map_err(|error| format!("could not start {cargo:?} to build dekopon-brokerd: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "cargo build -p dekopon-brokerd --locked failed ({}):\n{}\n{}",
            output.status,
            tail(&String::from_utf8_lossy(&output.stdout)),
            tail(&String::from_utf8_lossy(&output.stderr)),
        ));
    }

    let binary = target_dir
        .join("debug")
        .join(format!("dekopon-brokerd{}", env::consts::EXE_SUFFIX));
    if !binary.is_file() {
        return Err(format!("cargo build did not produce {}", binary.display()));
    }
    Ok(binary)
}

fn tail(output: &str) -> &str {
    const TAIL_BYTES: usize = 4096;
    &output[output.ceil_char_boundary(output.len().saturating_sub(TAIL_BYTES))..]
}
