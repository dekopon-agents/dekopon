fn main() {
    // The broker fallback builds for the same target as the tests, so it needs Cargo's own value
    // rather than a guess from directory names.
    println!(
        "cargo:rustc-env=DEKOPON_TEST_SUPPORT_TARGET={}",
        std::env::var("TARGET").expect("Cargo sets TARGET for build scripts")
    );
    println!("cargo:rerun-if-changed=build.rs");
}
