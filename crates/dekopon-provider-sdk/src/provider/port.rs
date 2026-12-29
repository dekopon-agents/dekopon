use std::cell::RefCell;
use std::io;

use crate::storage::workspace::{
    EntryStat, Expect, Listing, Op, PoolUsage, StageFrom, StorageError,
};

use crate::web_socket::{NativeSocket, OpenError, Opening, denied};

pub(crate) fn open_web_socket(opening: &Opening) -> Result<NativeSocket, OpenError> {
    CURRENT.with_borrow_mut(|current| {
        current
            .as_mut()
            .ok_or_else(denied)?
            .open_web_socket(opening)
    })
}

pub trait Port {
    fn open_web_socket(&mut self, _opening: &Opening) -> Result<NativeSocket, OpenError> {
        Err(denied())
    }
    fn now_unix_millis(&mut self) -> u64;
    fn now_nanos(&mut self) -> u64;
    fn fill_random(&mut self, out: &mut [u8]);
    fn settings(&mut self) -> Option<String>;
    fn send(
        &mut self,
        request: crate::http::Request,
    ) -> Result<crate::http::Response, crate::http::HttpError>;
    fn stream(
        &mut self,
        request: crate::http::StreamedRequest<'_>,
    ) -> Result<crate::http::StreamedResponse, crate::http::HttpError>;
    #[cfg(feature = "native-test")]
    fn signed_download(
        &mut self,
        _request: &crate::signed_download::Request,
    ) -> Result<crate::signed_download::Response, crate::signed_download::DownloadError> {
        Err(crate::signed_download::DownloadError {
            code: crate::signed_download::ErrorCode::Denied,
        })
    }
    fn spawn(&mut self, script: &str, stdin: NativeChildStdin) -> NativeChild {
        drop(stdin);
        panic!("this native Port runs no child script: {script}");
    }
    fn workspace(&mut self) -> Option<&mut dyn NativeWorkspace> {
        None
    }
}

pub trait NativeWorkspace {
    fn open(&mut self, path: &str) -> Result<u32, StorageError>;
    fn stage(&mut self, path: &str, start: StageFrom) -> Result<u32, StorageError>;
    fn queue(&mut self, ops: &[Op]) -> Result<(), StorageError>;
    fn commit(
        &mut self,
        staged: u32,
        expect: Expect<&crate::storage::workspace::File>,
    ) -> Result<(), StorageError>;
    fn stat(&mut self, path: &str) -> Result<Option<EntryStat>, StorageError>;
    fn list(
        &mut self,
        dir: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<Listing, StorageError>;
    fn create_directory(&mut self, path: &str) -> Result<(), StorageError>;
    fn remove(&mut self, path: &str) -> Result<(), StorageError>;
    fn rename(&mut self, from: &str, to: &str) -> Result<(), StorageError>;
    fn usage(&mut self) -> PoolUsage;
    fn read_file(
        &mut self,
        file: u32,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Vec<u8>, StorageError>;
    fn stat_file(&mut self, file: u32) -> Result<EntryStat, StorageError>;
    fn drop_file(&mut self, file: u32);
    fn write_staged(&mut self, staged: u32, offset: u64, bytes: &[u8]) -> Result<(), StorageError>;
    fn read_staged(
        &mut self,
        staged: u32,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Vec<u8>, StorageError>;
    fn stat_staged(&mut self, staged: u32) -> Result<EntryStat, StorageError>;
    fn publish(&mut self, staged: u32) -> Result<(), StorageError>;
    fn discard(&mut self, staged: u32);
    fn drop_staged(&mut self, staged: u32);
}

pub enum NativeChildStdin {
    None,
    Inherit(Box<dyn io::Read>),
    Reader(Box<dyn io::Read>),
}

pub struct NativeChild {
    pub stdout: Box<dyn io::Read>,
    pub exit: crate::spawn::Exit,
}

thread_local! {
    static CURRENT: RefCell<Option<Box<dyn Port>>> = RefCell::new(None);
}

struct Restore(Option<Box<dyn Port>>);

impl Drop for Restore {
    fn drop(&mut self) {
        CURRENT.with(|current| {
            *current.borrow_mut() = self.0.take();
        });
    }
}

pub fn with_port<R>(port: impl Port + 'static, f: impl FnOnce() -> R) -> R {
    let previous = CURRENT.with(|current| current.replace(Some(Box::new(port))));
    let _restore = Restore(previous);
    f()
}

pub(super) fn require() -> Result<(), super::SdkFailure> {
    CURRENT
        .with_borrow(Option::is_some)
        .then_some(())
        .ok_or(super::SdkFailure::NativePortRequired)
}

#[expect(
    clippy::expect_used,
    reason = "native grants check the port before synchronous dispatch and nested with_port calls restore it"
)]
fn call<R>(work: impl FnOnce(&mut dyn Port) -> R) -> R {
    CURRENT.with_borrow_mut(|port| work(port.as_deref_mut().expect("native port granted")))
}

pub(crate) fn now_unix_millis() -> u64 {
    call(|port| port.now_unix_millis())
}

pub(crate) fn now_nanos() -> u64 {
    call(|port| port.now_nanos())
}

pub(crate) fn fill_random(out: &mut [u8]) {
    call(|port| port.fill_random(out))
}

pub(crate) fn settings() -> Option<String> {
    call(|port| port.settings())
}

fn http<R>(
    work: impl FnOnce(&mut dyn Port) -> Result<R, crate::http::HttpError>,
) -> Result<R, crate::http::HttpError> {
    CURRENT.with(|current| {
        let mut port = current.borrow_mut();
        work(port.as_deref_mut().ok_or_else(|| crate::http::HttpError {
            code: crate::http::HttpErrorCode::Denied,
            message: "install a native Port with with_port before making an HTTP request".into(),
        })?)
    })
}

pub(crate) fn send(
    request: crate::http::Request,
) -> Result<crate::http::Response, crate::http::HttpError> {
    http(|port| port.send(request))
}

pub(crate) fn stream(
    request: crate::http::StreamedRequest<'_>,
) -> Result<crate::http::StreamedResponse, crate::http::HttpError> {
    http(|port| port.stream(request))
}

pub(crate) fn spawn(script: &str, stdin: NativeChildStdin) -> NativeChild {
    call(|port| port.spawn(script, stdin))
}

#[cfg(feature = "native-test")]
pub(crate) fn signed_download(
    request: &crate::signed_download::Request,
) -> Result<crate::signed_download::Response, crate::signed_download::DownloadError> {
    CURRENT.with(|current| match current.borrow_mut().as_mut() {
        Some(port) => port.signed_download(request),
        None => Err(crate::signed_download::DownloadError {
            code: crate::signed_download::ErrorCode::Denied,
        }),
    })
}

pub(crate) mod workspace {
    use super::{CURRENT, NativeWorkspace};
    use crate::storage::workspace::{
        EntryStat, Expect, Listing, Op, PoolUsage, StageFrom, StorageError,
    };

    fn call<R>(
        work: impl FnOnce(&mut dyn NativeWorkspace) -> Result<R, StorageError>,
    ) -> Result<R, StorageError> {
        CURRENT.with(|current| {
            let mut port = current.borrow_mut();
            work(
                port.as_mut()
                    .and_then(|port| port.workspace())
                    .ok_or_else(|| StorageError {
                        path: String::new(),
                        failure: crate::storage::workspace::Failure::PermissionDenied,
                    })?,
            )
        })
    }

    // A handle can drop while the thread's Port is gone or mid-call; the host then reclaims it at
    // the invocation's finish.
    fn release(work: impl FnOnce(&mut dyn NativeWorkspace)) {
        CURRENT
            .try_with(|current| {
                if let Ok(mut port) = current.try_borrow_mut()
                    && let Some(workspace) = port.as_mut().and_then(|port| port.workspace())
                {
                    work(workspace);
                }
            })
            .unwrap_or_default();
    }

    pub(crate) fn granted() -> bool {
        CURRENT.with(|current| {
            current
                .borrow_mut()
                .as_mut()
                .is_some_and(|port| port.workspace().is_some())
        })
    }

    pub(crate) struct File(u32);

    impl File {
        pub(crate) fn handle(&self) -> u32 {
            self.0
        }
        pub(crate) fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, StorageError> {
            call(|host| host.read_file(self.0, offset, max_bytes))
        }
        pub(crate) fn stat(&self) -> Result<EntryStat, StorageError> {
            call(|host| host.stat_file(self.0))
        }
    }

    impl Drop for File {
        fn drop(&mut self) {
            release(|host| host.drop_file(self.0));
        }
    }

    pub(crate) struct StagedFile(u32);

    impl StagedFile {
        pub(crate) fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<(), StorageError> {
            call(|host| host.write_staged(self.0, offset, bytes))
        }
        pub(crate) fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, StorageError> {
            call(|host| host.read_staged(self.0, offset, max_bytes))
        }
        pub(crate) fn stat(&self) -> Result<EntryStat, StorageError> {
            call(|host| host.stat_staged(self.0))
        }
        pub(crate) fn publish(&self) -> Result<(), StorageError> {
            call(|host| host.publish(self.0))
        }
        pub(crate) fn commit(
            &self,
            expect: Expect<&crate::storage::workspace::File>,
        ) -> Result<(), StorageError> {
            call(|host| host.commit(self.0, expect))
        }
        pub(crate) fn discard(&self) {
            release(|host| host.discard(self.0));
        }
    }

    impl Drop for StagedFile {
        fn drop(&mut self) {
            release(|host| host.drop_staged(self.0));
        }
    }

    pub(crate) fn open(path: &str) -> Result<File, StorageError> {
        call(|host| host.open(path)).map(File)
    }
    pub(crate) fn stage(path: &str, start: StageFrom) -> Result<StagedFile, StorageError> {
        call(|host| host.stage(path, start)).map(StagedFile)
    }
    pub(crate) fn queue(ops: &[Op]) -> Result<(), StorageError> {
        call(|host| host.queue(ops))
    }
    pub(crate) fn stat(path: &str) -> Result<Option<EntryStat>, StorageError> {
        call(|host| host.stat(path))
    }
    pub(crate) fn list(
        dir: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<Listing, StorageError> {
        call(|host| host.list(dir, cursor, max_entries))
    }
    pub(crate) fn create_directory(path: &str) -> Result<(), StorageError> {
        call(|host| host.create_directory(path))
    }
    pub(crate) fn remove(path: &str) -> Result<(), StorageError> {
        call(|host| host.remove(path))
    }
    pub(crate) fn rename(from: &str, to: &str) -> Result<(), StorageError> {
        call(|host| host.rename(from, to))
    }
    pub(crate) fn usage() -> PoolUsage {
        #[expect(
            clippy::expect_used,
            reason = "Storage<Workspace> is granted only inside with_port after checking that the host provides a workspace"
        )]
        call(|host| Ok(host.usage())).expect("granted native workspace")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Fake(u64);
    impl Port for Fake {
        fn now_unix_millis(&mut self) -> u64 {
            self.0
        }
        fn now_nanos(&mut self) -> u64 {
            self.0
        }
        fn fill_random(&mut self, out: &mut [u8]) {
            out.fill(42);
        }
        fn settings(&mut self) -> Option<String> {
            Some(self.0.to_string())
        }
        fn send(
            &mut self,
            _: crate::http::Request,
        ) -> Result<crate::http::Response, crate::http::HttpError> {
            unreachable!()
        }
        fn stream(
            &mut self,
            _: crate::http::StreamedRequest<'_>,
        ) -> Result<crate::http::StreamedResponse, crate::http::HttpError> {
            unreachable!()
        }
    }
    #[test]
    fn native_requests_without_a_host_are_denied() {
        use crate::http::{HttpErrorCode, Request, StreamedRequest};
        let uri = "https://example.invalid/";
        assert_eq!(
            send(Request::new("GET", uri).unwrap()).unwrap_err().code,
            HttpErrorCode::Denied
        );
        assert_eq!(
            stream(StreamedRequest::new("GET", uri).unwrap())
                .unwrap_err()
                .code,
            HttpErrorCode::Denied
        );
        assert!(matches!(
            workspace::stat("file").unwrap_err().failure,
            crate::storage::workspace::Failure::PermissionDenied
        ));
        with_port(Fake(1), || {
            assert!(matches!(
                workspace::stat("file").unwrap_err().failure,
                crate::storage::workspace::Failure::PermissionDenied
            ))
        });
    }

    #[test]
    fn a_native_port_without_spawn_refuses_the_child() {
        let error = std::panic::catch_unwind(|| {
            with_port(Fake(1), || spawn("gh pr list", NativeChildStdin::None))
        })
        .err()
        .expect("default port refuses spawn");
        assert_eq!(
            error.downcast_ref::<String>().map(String::as_str),
            Some("this native Port runs no child script: gh pr list")
        );
    }

    #[test]
    fn nested_ports_restore_the_outer_value_even_on_panic() {
        with_port(Fake(1), || {
            assert_eq!(now_unix_millis(), 1);
            let caught = std::panic::catch_unwind(|| {
                with_port(Fake(2), || {
                    assert_eq!(now_unix_millis(), 2);
                    panic!("restore");
                })
            });
            assert!(caught.is_err());
            assert_eq!(now_unix_millis(), 1);
        });
        assert!(std::panic::catch_unwind(now_unix_millis).is_err());
    }
}
