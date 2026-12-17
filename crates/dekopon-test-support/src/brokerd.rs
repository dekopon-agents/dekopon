use std::{
    env,
    ffi::OsString,
    fs::File,
    io::{Read as _, Seek as _, SeekFrom},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
};

#[must_use]
pub fn brokerd_path() -> &'static Path {
    static BROKERD: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    BROKERD
        .get_or_init(|| env::var_os("DEKOPON_TEST_BROKERD").map_or_else(build, supplied))
        .as_deref()
        .unwrap_or_else(|reason| panic!("{reason}"))
}

fn supplied(path: OsString) -> Result<PathBuf, String> {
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
    let above_profile = executable
        .parent()
        .filter(|dir| dir.ends_with("deps"))
        .and_then(Path::parent)
        .and_then(Path::parent)
        .expect("Cargo test executable is in the target directory's profile/deps");
    // Cargo writes CACHEDIR.TAG only at the target root; under --target the profile sits in a triple directory.
    let (target_dir, triple) = if above_profile.join("CACHEDIR.TAG").is_file() {
        (above_profile, None)
    } else {
        let root = above_profile
            .parent()
            .expect("a target triple directory sits in the target root");
        (root, above_profile.file_name())
    };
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
    command
        .current_dir(super::workspace_root())
        .args(["build", "-p", "dekopon-brokerd", "--locked", "--target-dir"])
        .arg(target_dir);
    if let Some(triple) = triple {
        command.arg("--target").arg(triple);
    }
    let log_path = target_dir.join(format!("dekopon-brokerd-build-{}.log", std::process::id()));
    let log = File::create(&log_path)
        .map_err(|error| format!("could not create {}: {error}", log_path.display()))?;
    let status = log
        .try_clone()
        .map(Stdio::from)
        .and_then(|stdout| command.stdout(stdout).stderr(log).status())
        .map_err(|error| format!("could not start {cargo:?} to build dekopon-brokerd: {error}"))?;
    if !status.success() {
        return Err(format!(
            "cargo build -p dekopon-brokerd --locked failed ({status}):\n{}",
            tail(&log_path)
        ));
    }
    std::fs::remove_file(&log_path)
        .map_err(|error| format!("could not remove {}: {error}", log_path.display()))?;

    let binary = target_dir
        .join(triple.map_or_else(PathBuf::new, PathBuf::from))
        .join("debug")
        .join(format!("dekopon-brokerd{}", env::consts::EXE_SUFFIX));
    if !binary.is_file() {
        return Err(format!("cargo build did not produce {}", binary.display()));
    }
    Ok(binary)
}

fn tail(log: &Path) -> String {
    const TAIL_BYTES: u64 = 4096;
    let mut bytes = Vec::new();
    let read = File::open(log).and_then(|mut file| {
        let start = file.metadata()?.len().saturating_sub(TAIL_BYTES);
        file.seek(SeekFrom::Start(start))?;
        file.take(TAIL_BYTES).read_to_end(&mut bytes)
    });
    match read {
        Ok(_) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => format!("could not read {}: {error}", log.display()),
    }
}
