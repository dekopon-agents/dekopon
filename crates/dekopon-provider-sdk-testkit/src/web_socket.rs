pub use dekopon_provider_sdk::web_socket::Step;
use dekopon_provider_sdk::{
    provider::{Header, Request},
    web_socket::{Ended, Message, NativeSocket, OpenError},
};
use futures_util::{SinkExt as _, StreamExt as _};
use parking_lot::Mutex;
use std::{io, sync::mpsc};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{Message as Frame, handshake::server, protocol::CloseFrame},
};

#[derive(Clone)]
pub struct SocketScript {
    pub hostname: String,
    pub answer: ScriptedAnswer,
}

#[derive(Clone)]
pub enum ScriptedAnswer {
    Accept {
        subprotocol: Option<String>,
        steps: Vec<Step>,
        heard: Option<mpsc::SyncSender<Message>>,
    },
    Refuse(OpenError),
}

impl SocketScript {
    pub fn accept(
        hostname: impl Into<String>,
        subprotocol: Option<&str>,
        steps: impl IntoIterator<Item = Step>,
    ) -> Self {
        Self {
            hostname: hostname.into(),
            answer: ScriptedAnswer::Accept {
                subprotocol: subprotocol.map(str::to_owned),
                steps: steps.into_iter().collect(),
                heard: None,
            },
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "owner: scripted peer; bound: at most one capture per step"
    )]
    pub fn record(&mut self) -> mpsc::Receiver<Message> {
        let capacity = match &self.answer {
            ScriptedAnswer::Accept { steps, .. } => steps.len(),
            ScriptedAnswer::Refuse(_) => 0,
        };
        let (sender, receiver) = mpsc::sync_channel(capacity);
        if let ScriptedAnswer::Accept { heard, .. } = &mut self.answer {
            *heard = Some(sender);
        }
        receiver
    }

    pub fn refuse(hostname: impl Into<String>, error: OpenError) -> Self {
        Self {
            hostname: hostname.into(),
            answer: ScriptedAnswer::Refuse(error),
        }
    }
}

impl ScriptedAnswer {
    pub(crate) fn open(self) -> Result<NativeSocket, OpenError> {
        match self {
            Self::Accept {
                subprotocol,
                steps,
                heard,
            } => Ok(NativeSocket {
                subprotocol,
                steps: steps.into(),
                heard,
            }),
            Self::Refuse(error) => Err(error),
        }
    }
}

fn frame(message: Message) -> Frame {
    match message {
        Message::Text(text) => Frame::text(text),
        Message::Binary(bytes) => Frame::binary(bytes),
    }
}

pub(crate) async fn serve(
    tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    peer: NativeSocket,
    origin: &str,
    captured: &Mutex<Option<Request>>,
) -> io::Result<()> {
    let NativeSocket {
        subprotocol,
        steps,
        heard: capture,
    } = peer;
    let protocol = subprotocol
        .map(|s| s.parse())
        .transpose()
        .map_err(io::Error::other)?;
    let mut socket = accept_hdr_async(
        tls,
        |req: &server::Request, mut response: server::Response| {
            *captured.lock() = Some(Request {
                method: req.method().to_string(),
                uri: format!("{origin}{}", req.uri()),
                headers: req
                    .headers()
                    .iter()
                    .map(|(name, value)| Header {
                        name: name.to_string(),
                        value: value.as_bytes().to_vec(),
                    })
                    .collect(),
                body: vec![],
            });
            if let Some(protocol) = protocol {
                response
                    .headers_mut()
                    .insert("sec-websocket-protocol", protocol);
            }
            Ok(response)
        },
    )
    .await
    .map_err(io::Error::other)?;
    for step in steps {
        let reply = match step {
            Step::Say(message) => message,
            Step::Hear | Step::Reply(_) => {
                let heard = match socket.next().await.transpose().map_err(io::Error::other)? {
                    Some(Frame::Text(text)) => Message::Text(text.to_string()),
                    Some(Frame::Binary(bytes)) => Message::Binary(bytes.to_vec()),
                    _ => return Err(io::Error::other("expected a message from the provider")),
                };
                if let Some(sender) = &capture {
                    sender.try_send(heard.clone()).map_err(io::Error::other)?;
                }
                if let Step::Reply(reply) = step {
                    reply(&heard)
                } else {
                    continue;
                }
            }
            Step::End(Ended::Peer(end)) => {
                return socket
                    .close(end.map(|f| CloseFrame {
                        code: f.code.into(),
                        reason: f.reason.into(),
                    }))
                    .await
                    .map_err(io::Error::other);
            }
            Step::End(Ended::Lost) => break,
            Step::End(Ended::Limit(_) | Ended::Protocol | Ended::LoginEchoed) => {
                return Err(io::Error::other(
                    "only a native script can synthesize a broker refusal",
                ));
            }
        };
        socket.send(frame(reply)).await.map_err(io::Error::other)?;
    }
    Ok(())
}
