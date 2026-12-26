use std::sync::Arc;

use dekopon_broker_protocol::Conversation;
use dekopon_core::RemoteText;
use serde_json::Value;
use tokio::time::Instant;

use super::{API_VERSION, Call, DiscordDriver, Route, decode, snowflake, snowflake_time};
use crate::transport::{
    TransportError,
    catchup::{Opened, PAGES, RETRY, Readback, Request},
    marks,
};

const PAGE_SIZE: usize = 100;

#[derive(Clone, Copy)]
enum Cursor {
    Latest,
    Before(u64),
    Done,
}

pub(super) struct Chat {
    conversation: Conversation,
    mark: String,
    through: u64,
    cursor: Cursor,
    pages: usize,
    retry_at: Option<Instant>,
    rows: Vec<Value>,
}

impl Readback for Chat {
    type Driver = DiscordDriver;
    type Cache = ();
    type Place = Conversation;
    type Live = super::Routed;
    const FINISHED: &'static str = "gateway_discord_catchup";

    fn open(marks: marks::ChatMarks, _: Opened) -> Option<Self> {
        let mark = marks.newest()?.to_owned();
        let marks::Kind::Discord(conversation) = marks.kind else {
            return None;
        };
        let through = mark.parse().ok()?;
        Some(Self {
            conversation,
            mark,
            through,
            cursor: Cursor::Latest,
            pages: 0,
            retry_at: None,
            rows: Vec::new(),
        })
    }

    fn newest(&self) -> Option<&str> {
        Some(&self.mark)
    }

    fn finished(&self) -> bool {
        match self.cursor {
            Cursor::Latest | Cursor::Before(_) => false,
            Cursor::Done => true,
        }
    }

    fn ready_at(
        &self,
        driver: &DiscordDriver,
        chat: &marks::ChatKey,
        now: Instant,
    ) -> Option<Instant> {
        if self.finished() {
            return None;
        }
        let route = Route::new(Call::FetchHistory, &chat.channel);
        let ready = self.retry_at.unwrap_or(now);
        Some(
            driver
                .rest_cooldown(&route)
                .map_or(ready, |pause| (now + pause).max(ready)),
        )
    }

    fn request(
        &self,
        driver: &Arc<DiscordDriver>,
        chat: &marks::ChatKey,
        _: Opened,
    ) -> Option<Request> {
        let channel = chat.channel.clone();
        let before = match self.cursor {
            Cursor::Latest => None,
            Cursor::Before(id) => Some(id),
            Cursor::Done => return None,
        };
        let driver = Arc::clone(driver);
        Some(Box::pin(
            async move { driver.history(&channel, before).await },
        ))
    }

    fn page(
        &mut self,
        _: &DiscordDriver,
        (chat, transport, opened): (&marks::ChatKey, &str, Opened),
        (): &mut (),
        result: Result<Value, TransportError>,
    ) {
        match result.and_then(|page| self.accept(page, chat, transport, opened)) {
            Ok(()) => self.retry_at = None,
            Err(error) if self.retry_at.is_none() => {
                self.retry_at = Some(Instant::now() + RETRY);
                tracing::debug!(event = "gateway_discord_catchup_retry", transport, channel = %chat.channel, error = %error);
            }
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_discord_catchup_read_failed", class: error.category(),
                    error: &error, transport, channel = %chat.channel
                );
                self.cursor = Cursor::Done;
                self.rows.clear();
            }
        }
    }

    fn abandoned(transport: &str, chat: &marks::ChatKey) {
        dekopon_core::warn_event!(
            event: "gateway_discord_catchup_abandoned", class: "live-wait-limit",
            transport, channel = %chat.channel
        );
    }

    fn release(self, _: bool) -> (Self::Place, Vec<Value>) {
        (self.conversation, self.rows)
    }
}

impl Chat {
    fn accept(
        &mut self,
        body: Value,
        chat: &marks::ChatKey,
        transport: &str,
        opened: Opened,
    ) -> Result<(), TransportError> {
        let Value::Array(rows) = body else {
            return Err(TransportError::Response);
        };
        if rows.len() > PAGE_SIZE {
            return Err(TransportError::Response);
        }
        let before = match self.cursor {
            Cursor::Latest => None,
            Cursor::Before(id) => Some(id),
            Cursor::Done => return Err(TransportError::Response),
        };
        let mut oldest = None;
        let page = rows
            .into_iter()
            .map(|row| {
                let id = row["id"]
                    .as_str()
                    .and_then(snowflake)
                    .filter(|id| before.is_none_or(|before| *id < before))
                    .ok_or(TransportError::Response)?;
                if row["channel_id"].as_str() != Some(chat.channel.as_str()) {
                    return Err(TransportError::Response);
                }
                oldest = Some(oldest.map_or(id, |prior: u64| prior.min(id)));
                Ok((id, row))
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.rows.extend(page.into_iter().filter_map(|(id, row)| {
            (id > self.through && snowflake_time(id) <= opened.0).then_some(row)
        }));
        self.pages += 1;
        let next = oldest.filter(|id| *id > self.through);
        self.cursor = match next {
            Some(id) if self.pages < PAGES => Cursor::Before(id),
            Some(_) => {
                dekopon_core::warn_event!(
                    event: "gateway_discord_catchup_capped", class: "read-limit",
                    transport, channel = %chat.channel, pages.capped = true
                );
                Cursor::Done
            }
            None => Cursor::Done,
        };
        Ok(())
    }
}

impl DiscordDriver {
    async fn history(&self, channel: &str, before: Option<u64>) -> Result<Value, TransportError> {
        let route = Route::new(Call::FetchHistory, channel);
        let mut request = self
            .http
            .get(format!(
                "{}/api/v{API_VERSION}/channels/{channel}/messages",
                self.endpoint
            ))
            .header("authorization", format!("Bot {}", self.token.expose()))
            .query(&[("limit", PAGE_SIZE)]);
        if let Some(before) = before {
            request = request.query(&[("before", before)]);
        }
        let response = self.send_rest(&route, request).await?;
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            self.rate_limit(&route, response).await?;
        } else if status.is_success() {
            return decode(response).await;
        }
        Err(TransportError::Service {
            code: RemoteText::numbered("http-", i64::from(status.as_u16())),
        })
    }
}
