use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::Parser,
    provider::{Capability, Code, Failure, Proposal, Provider, Stdout, Usage, WebSocket, stdin},
    web_socket::{Ended, Event, Message, Opening},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::io::{self, Write as _};

pub struct SocketProbe;
pub struct Exchange;

#[derive(Parser, Deserialize, Serialize, JsonSchema)]
#[command(
    name = "socketprobe",
    version = "0.1.0",
    about = "Exchange piped bytes over one authorized WebSocket",
    after_help = "Example: echo hello | socketprobe https://example.internal/echo"
)]
#[serde(deny_unknown_fields)]
pub struct Input {
    uri: String,
    #[arg(long)]
    #[serde(default)]
    abandon: bool,
}

impl Provider for SocketProbe {
    const ID: &'static str = "socket-probe";
    const COMMAND_WORDS: &'static [&'static str] = &["socketprobe"];
    const DESCRIPTION: &'static str = "Exercises one broker-authorized WebSocket";
    type Args = Input;
    type Capabilities = (Exchange,);
    fn propose(input: Input, _: bool) -> Result<Proposal<Self>, Usage> {
        Ok(Proposal::to::<Exchange>(input))
    }
}

pub struct Output(io::Error);
impl std::fmt::Display for Output {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl Failure for Output {
    fn code(&self) -> Code {
        Code::new("output")
    }
}

impl Capability for Exchange {
    type Provider = SocketProbe;
    const NAME: &'static str = "exchange";
    const DESCRIPTION: &'static str = "Send input and print the peer's messages and close code";
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::High;
    type Input = Input;
    type Needs = WebSocket;
    type Error = Output;

    fn run(input: Input, ws: WebSocket, out: &mut Stdout) -> Result<(), Output> {
        exchange(input, ws, out).map_err(Output)
    }
}

fn exchange(input: Input, ws: WebSocket, out: &mut Stdout) -> io::Result<()> {
    let mut socket = match ws.open(Opening {
        uri: input.uri,
        headers: vec![],
        subprotocols: vec!["echo.v1".into()],
    }) {
        Ok(socket) => socket,
        Err(error) => return writeln!(out, "{error:?}"),
    };
    if input.abandon {
        std::mem::forget(socket);
        return Ok(());
    }
    writeln!(out, "{}", socket.subprotocol().unwrap_or("none"))?;
    let mut pipe = stdin();
    if pipe.is_none()
        && let Err(end) = socket.send(Message::Text("hello".into()))
    {
        return writeln!(out, "{end:?}");
    }
    let end = loop {
        let event = match pipe.as_mut() {
            Some(reader) => socket.next_or_input(reader, 4096),
            None => socket.next(),
        };
        match event {
            Event::Input(bytes) => {
                if let Err(end) = socket.send(Message::Binary(bytes)) {
                    break end;
                }
            }
            Event::InputEnded => pipe = None,
            Event::Message(Message::Text(text)) => writeln!(out, "{text}")?,
            Event::Message(Message::Binary(bytes)) => out.write_all(&bytes)?,
            Event::Ended(end) => break end,
        }
    };
    let _closed = socket.close();
    match end {
        Ended::Peer(Some(frame)) => writeln!(out, "{} {}", frame.code, frame.reason),
        other @ (Ended::Peer(None)
        | Ended::Lost
        | Ended::Limit(_)
        | Ended::Protocol
        | Ended::LoginEchoed) => writeln!(out, "{other:?}"),
    }
}

#[cfg(target_arch = "wasm32")]
dekopon_provider_sdk::export!(SocketProbe);
