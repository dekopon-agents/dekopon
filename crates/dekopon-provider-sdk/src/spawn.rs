use std::fmt;

use crate::provider::Stdin;

#[cfg(target_arch = "wasm32")]
mod bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "spawn-client",
        with: {
            "dekopon:stdio/streams@0.1.0": crate::export_bindings::dekopon::stdio::streams,
        },
        generate_all,
    });
}

pub enum ChildStdin {
    None,
    Inherit,
    Reader(Stdin),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpawnError {
    Busy,
}

impl fmt::Display for SpawnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Busy => "a child script is still running; wait on it first",
        })
    }
}

impl std::error::Error for SpawnError {}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Exit {
    pub status: u8,
    pub stderr: String,
    /// Microseconds from the child's start to its exit: the whole child, the shell's own work included.
    pub wall_micros: u64,
    /// Fuel the child's plugin calls consumed, summed. The shell's own work burns none.
    pub fuel: u64,
    /// The most memory any one of the child's plugin calls reached, not the shell's own.
    pub peak_memory_bytes: u64,
    /// Plugin calls that ran in the child or its own children. A refused call is not counted.
    pub calls: u32,
}

pub struct Child {
    pub stdout: Stdin,
    status: Status,
}

#[cfg(target_arch = "wasm32")]
use bindings::dekopon::spawn::run::Status;
#[cfg(not(target_arch = "wasm32"))]
struct Status {
    exit: Exit,
    _live: Live,
}

#[cfg(not(target_arch = "wasm32"))]
thread_local! {
    static LIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) struct Live(());

#[cfg(not(target_arch = "wasm32"))]
impl Live {
    pub(crate) fn claim() -> Option<Self> {
        LIVE.with(|live| (!live.replace(true)).then_some(Self(())))
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for Live {
    fn drop(&mut self) {
        LIVE.with(|live| live.set(false));
    }
}

impl Child {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn native(child: crate::provider::NativeChild, live: Live) -> Self {
        Self {
            stdout: Stdin::from_native(child.stdout),
            status: Status {
                exit: child.exit,
                _live: live,
            },
        }
    }

    /// ```compile_fail
    /// fn read_after_wait(child: dekopon_provider_sdk::provider::Child) {
    ///     let _exit = child.wait();
    ///     let _stdout = child.stdout;
    /// }
    /// ```
    #[must_use]
    pub fn wait(self) -> Exit {
        let Self { stdout, status } = self;
        drop(stdout);
        #[cfg(target_arch = "wasm32")]
        {
            let exit = Status::wait(status);
            Exit {
                status: exit.status,
                stderr: exit.stderr,
                wall_micros: exit.wall_micros,
                fuel: exit.fuel,
                peak_memory_bytes: exit.peak_memory_bytes,
                calls: exit.calls,
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            status.exit
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[test]
    fn native_child_slot_is_busy_until_wait_or_drop() {
        let first = Child::native(
            crate::provider::NativeChild {
                stdout: Box::new(std::io::empty()),
                exit: Exit::default(),
            },
            Live::claim().expect("first child"),
        );
        assert!(Live::claim().is_none());
        assert_eq!(first.wait().status, 0);
        let second = Child::native(
            crate::provider::NativeChild {
                stdout: Box::new(std::io::empty()),
                exit: Exit::default(),
            },
            Live::claim().expect("wait releases slot"),
        );
        assert!(Live::claim().is_none());
        drop(second);
        assert!(Live::claim().is_some());
    }
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn run(script: &str, stdin: ChildStdin) -> Result<Child, SpawnError> {
    use bindings::dekopon::spawn::run as wit;
    let stdin = match stdin {
        ChildStdin::None => wit::Stdin::None,
        ChildStdin::Inherit => wit::Stdin::Inherit,
        ChildStdin::Reader(reader) => wit::Stdin::Reader(reader.into_guest()),
    };
    match wit::run(script, stdin) {
        Ok(child) => Ok(Child {
            stdout: Stdin::from_guest(child.stdout),
            status: child.status,
        }),
        Err(wit::SpawnError::Busy) => Err(SpawnError::Busy),
    }
}
