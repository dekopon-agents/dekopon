use std::{
    env,
    ffi::{OsStr, OsString},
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
    let targets = rustc_targets()?;
    let executable = env::current_exe().expect("locate the test executable");
    let (target_dir, triple) = layout(&executable, |name| {
        name.to_str()
            .is_some_and(|name| targets.iter().any(|target| target == name))
    })
    .expect("Cargo test executable is in the target directory's [triple/]profile/deps");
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

fn rustc_targets() -> Result<Vec<String>, String> {
    let rustc = env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let output = Command::new(&rustc)
        .current_dir(super::workspace_root())
        .args(["--print", "target-list"])
        .output()
        .map_err(|error| format!("could not start {rustc:?} to list targets: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{rustc:?} --print target-list failed ({})",
            output.status
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_owned)
        .collect())
}

fn layout(
    executable: &Path,
    is_target: impl Fn(&OsStr) -> bool,
) -> Option<(&Path, Option<&OsStr>)> {
    let above_profile = executable
        .parent()
        .filter(|dir| dir.ends_with("deps"))?
        .parent()?
        .parent()?;
    match above_profile.file_name().filter(|name| is_target(name)) {
        Some(triple) => Some((above_profile.parent()?, Some(triple))),
        None => Some((above_profile, None)),
    }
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

#[cfg(test)]
mod tests {
    use std::{ffi::OsStr, path::Path};

    use super::layout;

    const TRIPLE: &str = "x86_64-unknown-linux-gnu";

    fn is_triple(name: &OsStr) -> bool {
        name == TRIPLE
    }

    #[test]
    fn a_host_build_uses_the_directory_above_the_profile_as_the_target_root() {
        let executable = Path::new("/work/target/debug/deps/broker-0123");
        assert_eq!(
            layout(executable, is_triple),
            Some((Path::new("/work/target"), None))
        );
    }

    #[test]
    fn a_configured_target_build_passes_its_triple_and_the_root_above_it() {
        let executable = Path::new("/work/target/x86_64-unknown-linux-gnu/debug/deps/broker-0123");
        assert_eq!(
            layout(executable, is_triple),
            Some((Path::new("/work/target"), Some(OsStr::new(TRIPLE))))
        );
    }

    #[test]
    fn an_executable_outside_profile_deps_has_no_layout() {
        assert_eq!(
            layout(Path::new("/work/target/debug/broker"), is_triple),
            None
        );
    }
}
