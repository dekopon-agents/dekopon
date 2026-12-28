use std::{
    fs,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
};

use dekopon_core::private_file::replace_private_file;
use dekopon_test_support::provider_fixture;
use serde_json::{Value, json};

pub(super) const RUNNER_TOKEN: &str = "made-up-runner-token";

pub(super) fn configure(dir: &Path, runner: &str, uid: u32) {
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("private directory");
    let provider = dir.join("http-probe-provider.wasm");
    fs::copy(provider_fixture("http-probe-provider.wasm"), &provider).expect("component");
    fs::set_permissions(&provider, fs::Permissions::from_mode(0o600)).expect("private component");
    let mut broker: Value = serde_yaml::from_str(
        &example("broker.yaml")
            .replace(" vm:", " http-probe:")
            .replace("runner.example.internal", runner),
    )
    .expect("the example decodes");
    broker["identities"][0]["uid"] = json!(uid);
    broker["socketPath"] = json!("broker.sock");
    broker["providers"] = json!([provider]);
    broker["capabilities"]["http-probe"]["capabilities"]["http-probe.fetch"]["constraints"]["http"]
        ["allowPlaintextLoopback"] = json!(true);
    let map = example("secret-map.yaml.example")
        .replace("runner.example.internal", runner)
        .replace(
            "/home/you/.config/dekopon",
            dir.to_str().expect("UTF-8 path"),
        );
    for (name, contents) in [
        ("broker.yaml", broker.to_string()),
        ("policies.cedar", example("policies.cedar")),
        ("vm-runner", format!("{RUNNER_TOKEN}\n")),
        ("secret-map.yaml", map),
    ] {
        replace_private_file(&dir.join(name), contents.as_bytes()).expect("private fixture");
    }
}

fn example(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/vm-login")
        .join(name);
    fs::read_to_string(&path)
        .expect("example file")
        .replace("vm.exec", "http-probe.fetch")
        .replace(r#"Provider::"vm""#, r#"Provider::"http-probe""#)
}
