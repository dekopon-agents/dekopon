#[doc(hidden)]
#[cfg(target_os = "macos")]
pub use cap;

// macOS enforces no memory limit on a process, so a script's process limits its own allocator.
#[macro_export]
macro_rules! script_allocator {
    () => {
        #[cfg(target_os = "macos")]
        #[global_allocator]
        static ALLOCATOR: $crate::allocator::cap::Cap<::std::alloc::System> =
            $crate::allocator::cap::Cap::new(::std::alloc::System, usize::MAX);

        fn limit_allocator(further: u64) -> Result<(), String> {
            #[cfg(target_os = "macos")]
            {
                let further = usize::try_from(further).unwrap_or(usize::MAX);
                ALLOCATOR
                    .set_limit(ALLOCATOR.allocated().saturating_add(further))
                    .map_err(|()| {
                        "the script's process already holds more than its limit".to_owned()
                    })
            }
            #[cfg(not(target_os = "macos"))]
            Err(format!(
                "no allocator here can stop at {further} more bytes"
            ))
        }
    };
}
