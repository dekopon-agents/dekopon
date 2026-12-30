# dekopon-provider-sdk

[Dekopon](https://github.com/dekopon-agents/dekopon) runs AI agents that act on real systems without
holding the keys. A provider gives those agents a new shell command. It's a WebAssembly component,
and this crate is how you write one in Rust.

## Write one

A `Provider` declares command words, a clap grammar and capabilities, usually a tuple of
`Capability` types. `propose` turns untrusted arguments into a proposal without host access.
Only calls the broker authorizes reach `run`.
Stdout is the result. On failure the capability sets the exit status and writes its message to stderr.

Copy the [`cli-probe` directory](https://github.com/dekopon-agents/dekopon/tree/main/examples/providers/cli-probe)
outside the repository. Keep the `cdylib` and `dekopon_provider_sdk::export!(CliProbe);`. In
`Cargo.toml`, remove the local `dekopon-provider-sdk` dependency and replace the whole `[lints]`
section with an empty `[workspace]`. In the copy, set the shell variable `version` to the SDK
version on crates.io so the testkit matches it exactly. Then run

```sh
cargo add "dekopon-provider-sdk@=$version"
cargo add --dev "dekopon-provider-sdk-testkit@=$version"
rustup target add wasm32-unknown-unknown
cargo install wasm-tools --locked
cargo build --locked --release --target wasm32-unknown-unknown
wasm-tools component new target/wasm32-unknown-unknown/release/dekopon_cli_probe_provider.wasm -o cli-probe-provider.wasm
```

- **There is no WASI.** A provider has no ambient access to files, sockets or the environment.
  It gets the handles it declares, such as `Http`, only during an authorized call in a fresh,
  memory-bounded sandbox.
- **Never set an `Authorization` header.** The broker refuses yours and adds the operator's login
  only after checking each request against the grant and Cedar policy. Trust the destination.
  It receives the login.
- **`Reuse::Derived` can skip your code.** After authorization the broker can replay stdout and
  name the file the gateway retained. Use it only when stdout and the one attached file depend
  solely on the input, the one input file's bytes, your settings and the component.
- **Skills you embed** with `dekopon_provider_sdk::skills!("my-provider/SKILL.md")` come from
  your crate's `skills/` directory. They are text for the model and grant nothing.

## Test it

Append this test to `src/lib.rs` and run `cargo test --locked --lib built_component`. The testkit
runs your component on the real broker host. For web calls you can script replies. `Native` runs a
capability without building the component.

```rust
#[test]
fn built_component() {
    use dekopon_provider_sdk_testkit::{Harness, conformance};
    let path = "cli-probe-provider.wasm";
    conformance::<CliProbe>(path).expect("component matches its declaration");
    let out = Harness::<CliProbe>::get(path)
        .call("cli-probe.upper", json!({"text": "hi"}))
        .expect("component runs");
    assert_eq!(out.status, 0, "{}", out.stderr);
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).expect("JSON output");
    assert_eq!(result, json!({"text": "HI"}));
}
```

## Install it

List the component under `providers` in the broker's configuration, give each capability you want
to use a constraint set and permit it in Cedar. The
[conditional writer](https://github.com/dekopon-agents/dekopon/tree/main/examples/conditional-write)
grants two of `http-probe`'s three capabilities. Run `dekopon-brokerd check broker.yaml` before
restarting the broker.

Licensed under MIT or Apache-2.0, at your option. [Report a vulnerability
privately](https://github.com/dekopon-agents/dekopon/security/advisories/new).
