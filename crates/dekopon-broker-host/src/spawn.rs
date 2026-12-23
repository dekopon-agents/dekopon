use std::os::fd::{AsFd as _, OwnedFd};

use dekopon_broker_protocol::{LeftWork, UpcallExit, UpcallStdin, UpcallStreams};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;
use tokio::sync::oneshot;
use wasmtime::component::Resource;

use crate::stdio::{ReaderResource, StdioTrap};
use crate::{
    StoreState,
    bindings::dekopon::{spawn0_1_0::run as v0_1, spawn0_2_0::run as wit},
};

const CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub(crate) enum SpawnTrap {
    #[error("this store has no gateway conversation to run a child script")]
    Unavailable,
    #[error("the child script is larger than the invocation input limit")]
    ScriptTooLarge,
    #[error("the gateway conversation ended before the child exited")]
    ConversationClosed,
    #[error("could not create the child's streams")]
    Streams { kind: std::io::ErrorKind },
}

#[derive(Debug)]
pub enum UpcallRequest {
    Script(ScriptRequest),
    LeftWork {
        work: LeftWork,
        login: Option<dekopon_core::SecretDrn>,
        delivered: oneshot::Sender<()>,
    },
}

#[derive(Debug)]
pub struct ScriptRequest {
    pub script: String,
    pub stdin: UpcallStdin,
    pub streams: UpcallStreams,
    pub reply: oneshot::Sender<UpcallExit>,
}

pub struct StatusResource;

#[derive(Debug, Default)]
pub(crate) struct SpawnState {
    pub(crate) upcalls:
        Option<dekopon_concurrency::Sender<UpcallRequest, dekopon_concurrency::Backpressure>>,
    max_script_bytes: usize,
    generation: u64,
    child: Option<Child>,
}

#[derive(Debug)]
struct Child {
    generation: u64,
    stdout: Option<UnixStream>,
    exit: oneshot::Receiver<UpcallExit>,
    pump: Option<tokio::task::AbortHandle>,
}

impl Drop for Child {
    fn drop(&mut self) {
        if let Some(pump) = &self.pump {
            pump.abort();
        }
    }
}

impl SpawnState {
    pub(crate) fn invoke(
        upcalls: Option<
            dekopon_concurrency::Sender<UpcallRequest, dekopon_concurrency::Backpressure>,
        >,
        max_script_bytes: usize,
    ) -> Self {
        Self {
            upcalls,
            max_script_bytes,
            ..Self::default()
        }
    }
}

fn streams_failed(error: std::io::Error) -> SpawnTrap {
    SpawnTrap::Streams { kind: error.kind() }
}

fn socket_pair() -> Result<(UnixStream, OwnedFd), SpawnTrap> {
    let (host, peer) = std::os::unix::net::UnixStream::pair().map_err(streams_failed)?;
    host.set_nonblocking(true).map_err(streams_failed)?;
    let host = UnixStream::from_std(host).map_err(streams_failed)?;
    Ok((host, peer.into()))
}

async fn pump(mut source: UnixStream, mut sink: UnixStream) {
    let mut buffer = vec![0; CHUNK_BYTES];
    while let Ok(count) = source.read(&mut buffer).await {
        if count == 0 || sink.write_all(&buffer[..count]).await.is_err() {
            break;
        }
    }
}

type ChildStdin = (
    UpcallStdin,
    Option<OwnedFd>,
    Option<(UnixStream, UnixStream)>,
);

impl StoreState {
    fn child_stdin(&mut self, stdin: wit::Stdin) -> wasmtime::Result<ChildStdin> {
        match stdin {
            wit::Stdin::None => Ok((UpcallStdin::None, None, None)),
            wit::Stdin::Inherit => match &self.stdio.stdin {
                Some(stream) => {
                    let shared = stream
                        .as_fd()
                        .try_clone_to_owned()
                        .map_err(streams_failed)?;
                    Ok((UpcallStdin::Inherit, Some(shared), None))
                }
                None => Ok((UpcallStdin::None, None, None)),
            },
            wit::Stdin::Reader(reader) => {
                let source = match self.table.delete(reader)? {
                    ReaderResource::Stdin => self.stdio.stdin.take(),
                    ReaderResource::Child(_) => None,
                };
                self.stdio.release();
                let (sink, read) = socket_pair()?;
                Ok((
                    UpcallStdin::Reader,
                    Some(read),
                    source.map(|source| (source, sink)),
                ))
            }
        }
    }

    pub(crate) async fn read_child(
        &mut self,
        generation: u64,
        length: usize,
    ) -> wasmtime::Result<Vec<u8>> {
        let Some(child) = self
            .spawn
            .child
            .as_mut()
            .filter(|child| child.generation == generation)
        else {
            return Ok(Vec::new());
        };
        let Some(stream) = child.stdout.as_mut() else {
            return Ok(Vec::new());
        };
        let mut buffer = vec![0; length];
        let parked = self.stdio.clock.park();
        let read = stream.read(&mut buffer).await;
        drop(parked);
        match read {
            Ok(count) => {
                buffer.truncate(count);
                if count == 0 {
                    child.stdout = None;
                }
                Ok(buffer)
            }
            Err(error) => {
                child.stdout = None;
                Err(StdioTrap::ChildOutputReadFailed { kind: error.kind() }.into())
            }
        }
    }
}

impl wit::Host for StoreState {
    async fn run(
        &mut self,
        script: String,
        stdin: wit::Stdin,
    ) -> wasmtime::Result<Result<wit::Child, wit::SpawnError>> {
        if self.spawn.upcalls.is_none() {
            return Err(SpawnTrap::Unavailable.into());
        }
        if self.spawn.child.is_some() {
            if let wit::Stdin::Reader(reader) = stdin {
                self.table.delete(reader)?;
                self.stdio.release();
            }
            return Ok(Err(wit::SpawnError::Busy));
        }
        if script.len() > self.spawn.max_script_bytes {
            return Err(SpawnTrap::ScriptTooLarge.into());
        }
        self.stdio.mint()?;
        self.stdio.mint()?;
        let (stdout, child_stdout) = socket_pair()?;
        let (kind, child_stdin, pumped) = self.child_stdin(stdin)?;
        let (reply, exit) = oneshot::channel();
        let request = UpcallRequest::Script(ScriptRequest {
            script,
            stdin: kind,
            streams: UpcallStreams {
                stdout: child_stdout,
                stdin: child_stdin,
            },
            reply,
        });
        let parked = self.stdio.clock.park();
        let sent = match &self.spawn.upcalls {
            Some(upcalls) => upcalls.send(request).await.is_ok(),
            None => false,
        };
        drop(parked);
        if !sent {
            return Err(SpawnTrap::ConversationClosed.into());
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: the child slot aborts it when the child is waited, abandoned or the store ends; bound: one pump per child, one child per invocation"
        )]
        let pump = pumped.map(|(source, sink)| tokio::spawn(pump(source, sink)).abort_handle());
        self.spawn.generation += 1;
        let generation = self.spawn.generation;
        self.spawn.child = Some(Child {
            generation,
            stdout: Some(stdout),
            exit,
            pump,
        });
        Ok(Ok(wit::Child {
            stdout: self.table.push(ReaderResource::Child(generation))?,
            status: self.table.push(StatusResource)?,
        }))
    }
}

impl StoreState {
    async fn child_exit(
        &mut self,
        status: Resource<StatusResource>,
    ) -> wasmtime::Result<UpcallExit> {
        self.table.delete(status)?;
        self.stdio.release();
        let mut child = self
            .spawn
            .child
            .take()
            .ok_or(SpawnTrap::ConversationClosed)?;
        let parked = self.stdio.clock.park();
        // The gateway writes the child's whole output before its status, so a guest that waits
        // before reading would deadlock against a full socket unless the host drains it first.
        if let Some(mut stdout) = child.stdout.take() {
            let mut discarded = vec![0; CHUNK_BYTES];
            while matches!(stdout.read(&mut discarded).await, Ok(count) if count > 0) {}
        }
        let exit = (&mut child.exit).await;
        drop(parked);
        Ok(exit.map_err(|_closed| SpawnTrap::ConversationClosed)?)
    }

    fn abandon_child(&mut self, status: Resource<StatusResource>) -> wasmtime::Result<()> {
        self.table.delete(status)?;
        self.stdio.release();
        self.spawn.child = None;
        Ok(())
    }
}

impl wit::HostStatus for StoreState {
    async fn wait(&mut self, status: Resource<StatusResource>) -> wasmtime::Result<wit::Exit> {
        let UpcallExit {
            status,
            stderr,
            usage,
        } = self.child_exit(status).await?;
        Ok(wit::Exit {
            status,
            stderr,
            wall_micros: usage.wall_micros,
            fuel: usage.fuel,
            peak_memory_bytes: usage.peak_memory_bytes,
            calls: usage.calls,
        })
    }

    async fn drop(&mut self, status: Resource<StatusResource>) -> wasmtime::Result<()> {
        self.abandon_child(status)
    }
}

impl v0_1::Host for StoreState {
    async fn run(
        &mut self,
        script: String,
        stdin: v0_1::Stdin,
    ) -> wasmtime::Result<Result<v0_1::Child, v0_1::SpawnError>> {
        let stdin = match stdin {
            v0_1::Stdin::None => wit::Stdin::None,
            v0_1::Stdin::Inherit => wit::Stdin::Inherit,
            v0_1::Stdin::Reader(reader) => wit::Stdin::Reader(reader),
        };
        Ok(match wit::Host::run(self, script, stdin).await? {
            Ok(wit::Child { stdout, status }) => Ok(v0_1::Child { stdout, status }),
            Err(wit::SpawnError::Busy) => Err(v0_1::SpawnError::Busy),
        })
    }
}

impl v0_1::HostStatus for StoreState {
    async fn wait(&mut self, status: Resource<StatusResource>) -> wasmtime::Result<v0_1::Exit> {
        let UpcallExit {
            status,
            stderr,
            usage: _,
        } = self.child_exit(status).await?;
        Ok(v0_1::Exit { status, stderr })
    }

    async fn drop(&mut self, status: Resource<StatusResource>) -> wasmtime::Result<()> {
        self.abandon_child(status)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{
        BrokerHostLimits, BrokerHostOptions, Runtime, clock::ClockState, http::HttpState,
        settings::SettingsState, storage::StorageState,
    };

    use super::{Child, ScriptRequest, SpawnState, SpawnTrap, UpcallRequest, wit};

    fn script(request: Option<UpcallRequest>) -> ScriptRequest {
        match request.expect("upcall queued") {
            UpcallRequest::Script(script) => script,
            UpcallRequest::LeftWork { work, .. } => panic!("expected a script, got {work:?}"),
        }
    }

    #[tokio::test]
    async fn one_live_child_is_busy_and_abandoning_status_closes_stdout() {
        use std::io::Write as _;
        use wit::{Host as _, HostStatus as _};

        let runtime =
            Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default()).unwrap();
        let http = HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5)).unwrap();
        let mut store = runtime
            .store_for_provider(
                "test-provider",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::describe(),
            )
            .unwrap();
        let (send, mut receive) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
        store.data_mut().spawn = SpawnState::invoke(Some(send), 4);
        let oversized = store
            .data_mut()
            .run("12345".into(), wit::Stdin::None)
            .await
            .expect_err("script byte limit");
        assert!(
            oversized
                .downcast_ref::<SpawnTrap>()
                .is_some_and(|error| matches!(error, SpawnTrap::ScriptTooLarge))
        );
        let first = store
            .data_mut()
            .run("1234".into(), wit::Stdin::None)
            .await
            .unwrap()
            .unwrap();
        let request = script(receive.recv().await);
        assert!(matches!(
            store
                .data_mut()
                .run("next".into(), wit::Stdin::None)
                .await
                .unwrap(),
            Err(wit::SpawnError::Busy)
        ));
        store.data_mut().drop(first.status).await.unwrap();
        assert!(
            store.data_mut().read_child(1, 8).await.unwrap().is_empty(),
            "abandoned child reader is stale"
        );
        let mut stdout = std::os::unix::net::UnixStream::from(request.streams.stdout);
        assert_eq!(
            stdout.write(b"x").unwrap_err().kind(),
            std::io::ErrorKind::BrokenPipe
        );
        assert!(
            store
                .data_mut()
                .run("next".into(), wit::Stdin::None)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn inherited_stdin_is_duplicated_and_reader_stdin_is_pumped_to_eof() {
        use crate::stdio::ReaderResource;
        use std::io::{Read as _, Write as _};
        use tokio::net::UnixStream;
        use wit::{Host as _, HostStatus as _};

        let runtime =
            Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default()).unwrap();
        let http = HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5)).unwrap();
        let mut store = runtime
            .store_for_provider(
                "test-provider",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::describe(),
            )
            .unwrap();
        let (send, mut receive) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
        store.data_mut().spawn = SpawnState::invoke(Some(send), 32);
        let (parent, mut feeder) = std::os::unix::net::UnixStream::pair().unwrap();
        parent.set_nonblocking(true).unwrap();
        store.data_mut().stdio.stdin = Some(UnixStream::from_std(parent).unwrap());
        feeder.write_all(b"inherited").unwrap();
        feeder.shutdown(std::net::Shutdown::Write).unwrap();
        let first = store
            .data_mut()
            .run("one".into(), wit::Stdin::Inherit)
            .await
            .unwrap()
            .unwrap();
        let request = script(receive.recv().await);
        assert_eq!(request.stdin, dekopon_broker_protocol::UpcallStdin::Inherit);
        let mut inherited = std::os::unix::net::UnixStream::from(request.streams.stdin.unwrap());
        let mut bytes = Vec::new();
        inherited.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"inherited");
        store.data_mut().drop(first.status).await.unwrap();
        let (source, mut feeder) = std::os::unix::net::UnixStream::pair().unwrap();
        source.set_nonblocking(true).unwrap();
        store.data_mut().stdio.stdin = Some(UnixStream::from_std(source).unwrap());
        feeder.write_all(b"pumped").unwrap();
        feeder.shutdown(std::net::Shutdown::Write).unwrap();
        let reader = store.data_mut().table.push(ReaderResource::Stdin).unwrap();
        let second = store
            .data_mut()
            .run("two".into(), wit::Stdin::Reader(reader))
            .await
            .unwrap()
            .unwrap();
        let request = script(receive.recv().await);
        assert_eq!(request.stdin, dekopon_broker_protocol::UpcallStdin::Reader);
        let read = std::os::unix::net::UnixStream::from(request.streams.stdin.unwrap());
        let bytes = tokio::task::spawn_blocking(move || {
            let mut read = read;
            let mut bytes = Vec::new();
            read.read_to_end(&mut bytes).unwrap();
            bytes
        })
        .await
        .unwrap();
        assert_eq!(bytes, b"pumped");
        assert!(
            store.data().stdio.stdin.is_none(),
            "reader consumes parent stdin"
        );
        store.data_mut().drop(second.status).await.unwrap();
    }

    #[tokio::test]
    async fn a_failed_child_output_read_traps_naming_it_and_a_clean_close_still_ends_it() {
        use crate::stdio::tests::{breaking_stream, read, store};
        use crate::stdio::{ReaderResource, StdioTrap};

        let mut store = store();
        let reader = store
            .data_mut()
            .table
            .push(ReaderResource::Child(1))
            .unwrap();
        let (stdout, peer) = breaking_stream(b"partial output");
        let (_reply, exit) = tokio::sync::oneshot::channel();
        store.data_mut().spawn.child = Some(Child {
            generation: 1,
            stdout: Some(stdout),
            exit,
            pump: None,
        });
        assert_eq!(read(&mut store, &reader).await.unwrap(), b"partial output");
        drop(peer);
        let error = read(&mut store, &reader)
            .await
            .expect_err("a broken child output is not its end");
        assert!(
            matches!(
                error.downcast_ref::<StdioTrap>(),
                Some(StdioTrap::ChildOutputReadFailed {
                    kind: std::io::ErrorKind::ConnectionReset
                })
            ),
            "{error:?}"
        );
        assert_eq!(
            error.root_cause().to_string(),
            "reading the child script's output failed: connection reset"
        );

        let (stdout, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
        stdout.set_nonblocking(true).unwrap();
        std::io::Write::write_all(&mut peer, b"whole output").unwrap();
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        let (_reply, exit) = tokio::sync::oneshot::channel();
        store.data_mut().spawn.child = Some(Child {
            generation: 1,
            stdout: Some(tokio::net::UnixStream::from_std(stdout).unwrap()),
            exit,
            pump: None,
        });
        assert_eq!(read(&mut store, &reader).await.unwrap(), b"whole output");
        assert!(read(&mut store, &reader).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn spawn_refusal_is_typed_and_does_not_poison_the_host() {
        use wit::Host as _;

        let runtime = Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default())
            .expect("runtime");
        let http = HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5))
            .expect("disabled HTTP");
        let mut store = runtime
            .store_for_provider(
                "test-provider",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::describe(),
            )
            .expect("store");
        for _ in 0..2 {
            let error = store
                .data_mut()
                .run("echo child".to_owned(), wit::Stdin::None)
                .await
                .expect_err("staged host refuses child");
            assert!(error.downcast_ref::<SpawnTrap>().is_some());
        }
    }
}
