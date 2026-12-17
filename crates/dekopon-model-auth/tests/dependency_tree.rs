#![allow(clippy::unwrap_used)]

use std::process::Command;

const FORBIDDEN: [&str; 3] = [
    "dekopon-telemetry",
    "dekopon-model-token-governor",
    "dekopon-model",
];

#[test]
fn the_build_carries_no_aws_telemetry_or_inference_crate() {
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| env!("CARGO").into()))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "-p",
            "dekopon-model-auth",
            "-e",
            "normal,build",
            "--prefix",
            "none",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tree = String::from_utf8(output.stdout).unwrap();
    let names: Vec<&str> = tree
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    assert!(names.contains(&"dekopon-model-auth") && names.contains(&"reqwest"));
    let carried: Vec<&str> = names
        .into_iter()
        .filter(|name| name.starts_with("aws-") || FORBIDDEN.contains(name))
        .collect();
    assert!(carried.is_empty(), "{carried:?}");
}
