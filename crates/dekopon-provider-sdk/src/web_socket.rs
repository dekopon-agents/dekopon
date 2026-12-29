use crate::provider::{ImportSet, Needs, SdkFailure, Stdin, sealed};
use std::{collections::VecDeque, marker::PhantomData};

mod bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "websocket-client",
        with: {
            "dekopon:stdio/streams@0.1.0": crate::export_bindings::dekopon::stdio::streams,
            "dekopon:asset/asset@0.1.0": crate::asset::bindings::dekopon::asset::asset,
        },
        generate_all,
    });
}

pub use bindings::dekopon::http1_1_0::client::{ErrorCode, Header, HttpError};
use bindings::dekopon::http1_1_0::websocket as wit;
pub use wit::{
    CloseFrame, Ended, Event, Limit, Message, OpenError, Opening, Refusal, WrongSubprotocol,
};

pub struct WebSocket(PhantomData<()>);

impl sealed::Needs for WebSocket {
    fn grant() -> Result<Self, SdkFailure> {
        Ok(Self(PhantomData))
    }
}
impl Needs for WebSocket {
    const IMPORTS: ImportSet = ImportSet::HTTP.union(ImportSet::WEB_SOCKET);
}

pub struct Connection {
    #[cfg(target_arch = "wasm32")]
    inner: wit::Socket,
    #[cfg(not(target_arch = "wasm32"))]
    inner: NativeSocket,
    subprotocol: Option<String>,
    waiting: VecDeque<Message>,
}

impl WebSocket {
    pub fn open(&self, opening: Opening) -> Result<Connection, OpenError> {
        #[cfg(target_arch = "wasm32")]
        let wit::Opened {
            socket: inner,
            subprotocol,
        } = wit::open(&opening)?;
        #[cfg(not(target_arch = "wasm32"))]
        let (inner, subprotocol) = {
            let mut socket = crate::provider::port::open_web_socket(&opening)?;
            let subprotocol = socket.subprotocol.take();
            (socket, subprotocol)
        };
        Ok(Connection {
            inner,
            subprotocol,
            waiting: VecDeque::new(),
        })
    }
}

impl Connection {
    #[must_use]
    pub fn subprotocol(&self) -> Option<&str> {
        self.subprotocol.as_deref()
    }

    pub fn send(&mut self, message: Message) -> Result<(), Ended> {
        while let wit::Sent::ReceiveFirst = self.inner.send(&message)? {
            match self.inner.next(None) {
                Event::Message(message) => self.waiting.push_back(message),
                Event::Ended(end) => return Err(end),
                Event::Input(_) | Event::InputEnded => return Err(Ended::Protocol),
            }
        }
        Ok(())
    }

    #[expect(
        clippy::should_implement_trait,
        reason = "socket events include a repeating terminal event"
    )]
    pub fn next(&mut self) -> Event {
        self.waiting
            .pop_front()
            .map_or_else(|| self.inner.next(None), Event::Message)
    }

    pub fn next_or_input(&mut self, input: &mut Stdin, max: u32) -> Event {
        if let Some(message) = self.waiting.pop_front() {
            return Event::Message(message);
        }
        #[cfg(target_arch = "wasm32")]
        {
            self.inner.next(Some(&wit::Input {
                reader: input.reader(),
                max,
            }))
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner.next(Some((input, max)))
        }
    }

    #[must_use]
    pub fn close(self) -> Ended {
        #[cfg(target_arch = "wasm32")]
        {
            wit::Socket::close(self.inner)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner.close()
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn denied() -> OpenError {
    OpenError::Failed(HttpError {
        code: ErrorCode::Denied,
        message: "configure a WebSocket script for this host".into(),
    })
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub enum Step {
    Hear,
    Say(Message),
    Reply(fn(&Message) -> Message),
    End(Ended),
}

#[cfg(not(target_arch = "wasm32"))]
pub struct NativeSocket {
    pub subprotocol: Option<String>,
    pub steps: VecDeque<Step>,
    pub heard: Option<std::sync::mpsc::SyncSender<Message>>,
}

#[cfg(not(target_arch = "wasm32"))]
impl NativeSocket {
    fn send(&mut self, message: &Message) -> Result<wit::Sent, Ended> {
        match self.steps.front() {
            Some(Step::Say(_)) => return Ok(wit::Sent::ReceiveFirst),
            Some(Step::End(ended)) => return Err(ended.clone()),
            Some(Step::Reply(reply)) => {
                let response = reply(message);
                self.steps.pop_front();
                self.steps.push_front(Step::Say(response));
            }
            Some(Step::Hear) => {
                self.steps.pop_front();
            }
            None => return Err(Ended::Lost),
        }
        if let Some(heard) = &self.heard
            && let Err(error) = heard.try_send(message.clone())
        {
            crate::provider::write_stderr(&format!("WebSocket capture failed: {error}\n"));
            return Err(Ended::Lost);
        }
        Ok(wit::Sent::Accepted)
    }

    fn next(&mut self, input: Option<(&mut Stdin, u32)>) -> Event {
        use std::io::Read as _;
        match self.steps.pop_front() {
            Some(Step::End(ended)) => {
                self.steps.push_front(Step::End(ended.clone()));
                Event::Ended(ended)
            }
            Some(Step::Say(message)) => Event::Message(message),
            Some(step @ (Step::Hear | Step::Reply(_))) => {
                self.steps.push_front(step);
                let Some((reader, max)) = input else {
                    return Event::Ended(Ended::Protocol);
                };
                let mut bytes = vec![0; max.min(256 * 1024) as usize];
                match reader.read(&mut bytes) {
                    Ok(0) => Event::InputEnded,
                    Ok(n) => {
                        bytes.truncate(n);
                        Event::Input(bytes)
                    }
                    Err(error) => {
                        crate::provider::write_stderr(&format!(
                            "WebSocket input failed: {}\n",
                            error.kind()
                        ));
                        Event::Ended(Ended::Lost)
                    }
                }
            }
            None => Event::Ended(Ended::Lost),
        }
    }

    fn close(self) -> Ended {
        self.steps
            .into_iter()
            .find_map(|step| match step {
                Step::End(end) => Some(end),
                Step::Hear | Step::Say(_) | Step::Reply(_) => None,
            })
            .unwrap_or(Ended::Lost)
    }
}
