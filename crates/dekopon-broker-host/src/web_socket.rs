use crate::{StoreState, bindings::dekopon::http1_1_0::websocket as wit, http::map_error};
use dekopon_http_host::{Header, web_socket as ws};
use wasmtime::component::Resource;

pub struct SocketResource;

fn ended(value: ws::Ended) -> wit::Ended {
    match value {
        ws::Ended::Peer(frame) => wit::Ended::Peer(frame.map(|f| wit::CloseFrame {
            code: f.code,
            reason: f.reason,
        })),
        ws::Ended::Lost => wit::Ended::Lost,
        ws::Ended::Protocol => wit::Ended::Protocol,
        ws::Ended::LoginEchoed => wit::Ended::LoginEchoed,
        ws::Ended::Limit(limit) => wit::Ended::Limit(match limit {
            ws::Limit::OpenMs => wit::Limit::MaxOpenMs,
            ws::Limit::SilentMs => wit::Limit::MaxSilentMs,
            ws::Limit::SentBytes => wit::Limit::MaxSentBytes,
            ws::Limit::ReceivedBytes => wit::Limit::MaxReceivedBytes,
            ws::Limit::MessageBytes => wit::Limit::MaxMessageBytes,
        }),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the invocation has no open WebSocket")]
struct NoSocket;

impl wit::Host for StoreState {
    async fn open(
        &mut self,
        opening: wit::Opening,
    ) -> wasmtime::Result<Result<wit::Opened, wit::OpenError>> {
        let result = self
            .http
            .client
            .open_socket(ws::Opening {
                uri: opening.uri,
                headers: opening
                    .headers
                    .into_iter()
                    .map(|h| Header {
                        name: h.name,
                        value: h.value,
                    })
                    .collect(),
                subprotocols: opening.subprotocols,
            })
            .await;
        if self.http.client.socket().is_none() {
            self.limits.release_socket();
        }
        self.limits.check_responses()?;
        Ok(match result {
            Ok(subprotocol) => Ok(wit::Opened {
                socket: self.table.push(SocketResource)?,
                subprotocol,
            }),
            Err(error) => Err(match error {
                ws::OpenError::Busy => wit::OpenError::Busy,
                ws::OpenError::Failed(error) => wit::OpenError::Failed(map_error(error)),
                ws::OpenError::Refused { status, body } => {
                    wit::OpenError::Refused(wit::Refusal { status, body })
                }
                ws::OpenError::NotUpgraded { status } => wit::OpenError::NotUpgraded(status),
                ws::OpenError::WrongSubprotocol { status, chosen } => {
                    wit::OpenError::WrongSubprotocol(wit::WrongSubprotocol { status, chosen })
                }
            }),
        })
    }
}

impl wit::HostSocket for StoreState {
    async fn send(
        &mut self,
        socket: Resource<SocketResource>,
        message: wit::Message,
    ) -> wasmtime::Result<Result<wit::Sent, wit::Ended>> {
        self.table.get(&socket)?;
        let _parked = self.stdio.clock.park();
        Ok(self
            .http
            .client
            .socket()
            .ok_or(NoSocket)?
            .send(match message {
                wit::Message::Text(text) => ws::Message::Text(text),
                wit::Message::Binary(bytes) => ws::Message::Binary(bytes),
            })
            .await
            .map(|sent| match sent {
                ws::Sent::Accepted => wit::Sent::Accepted,
                ws::Sent::ReceiveFirst => wit::Sent::ReceiveFirst,
            })
            .map_err(ended))
    }

    async fn next(
        &mut self,
        socket: Resource<SocketResource>,
        input: Option<wit::Input>,
    ) -> wasmtime::Result<wit::Event> {
        self.table.get(&socket)?;
        let _parked = self.stdio.clock.park();
        let reader = input
            .map(|input| {
                self.table
                    .get(&input.reader)
                    .map(|reader| (reader, input.max))
            })
            .transpose()?;
        let read = async {
            match reader {
                Some((reader, max)) => reader.read(&mut self.stdio, &mut self.spawn, max).await,
                None => std::future::pending().await,
            }
        };
        Ok(
            match self
                .http
                .client
                .socket()
                .ok_or(NoSocket)?
                .next(read)
                .await?
            {
                ws::Event::Message(message) => wit::Event::Message(match message {
                    ws::Message::Text(text) => wit::Message::Text(text),
                    ws::Message::Binary(bytes) => wit::Message::Binary(bytes),
                }),
                ws::Event::Input(bytes) => wit::Event::Input(bytes),
                ws::Event::InputEnded => wit::Event::InputEnded,
                ws::Event::Ended(reason) => wit::Event::Ended(ended(reason)),
            },
        )
    }

    async fn close(&mut self, socket: Resource<SocketResource>) -> wasmtime::Result<wit::Ended> {
        self.table.delete(socket)?;
        let _parked = self.stdio.clock.park();
        let result = self.http.client.close_socket().await.ok_or(NoSocket)?;
        self.limits.release_socket();
        Ok(ended(result))
    }

    async fn drop(&mut self, socket: Resource<SocketResource>) -> wasmtime::Result<()> {
        self.table.delete(socket)?;
        self.http.client.end_socket().await;
        self.limits.release_socket();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
