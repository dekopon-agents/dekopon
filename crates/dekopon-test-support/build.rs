fn main() -> Result<(), std::env::VarError> {
    println!(
        "cargo:rustc-env=DEKOPON_TEST_SUPPORT_TARGET={}",
        std::env::var("TARGET")?
    );
    println!("cargo:rerun-if-changed=build.rs");
    Ok(())
}
