fn main() -> Result<(), std::env::VarError> {
    // The broker fallback builds for the same target as the tests, so it needs Cargo's own value
    // rather than a guess from directory names.
    println!(
        "cargo:rustc-env=DEKOPON_TEST_SUPPORT_TARGET={}",
        std::env::var("TARGET")?
    );
    println!("cargo:rerun-if-changed=build.rs");
    Ok(())
}
