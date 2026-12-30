use std::sync::Arc;

use dekopon_broker_protocol::Conversation;
use dekopon_core::RemoteText;
use serde_json::Value;
use tokio::time::Instant;

use super::{
    API_VERSION, BotRole, Call, DiscordDriver, LookupFailure, Lookups, RateLimitRetry, Route,
    Routed, decode, snowflake, snowflake_time,
};
use crate::transport::{
    TransportError,
    catchup::{self, Look, Opened, PAGES, RETRY, Readback, Request},
    marks,
};

pub(super) const PAGE_SIZE: usize = 100;

#[derive(Clone, Copy)]
enum Cursor {
    Latest,
    Before(u64),
    Done,
}

enum Roles {
    Unneeded,
    Pending {
        after: Option<Instant>,
        retry: RateLimitRetry,
    },
    Finished,
}

pub(super) struct Chat {
    bot: String,
    conversation: Conversation,
    mark: String,
    through: u64,
    cursor: Cursor,
    pages: usize,
    retry_at: Option<Instant>,
    rows: Vec<Value>,
    roles: Roles,
}

impl Look<Chat> {
    pub(super) fn guild_conversation(&self, guild: &str, channel: &str) -> Option<&Conversation> {
        let conversation = &self
            .reading(&marks::ChatKey::discord(channel))?
            .conversation;
        (conversation.container.as_deref() == Some(guild)).then_some(conversation)
    }
}

impl Readback for Chat {
    type Driver = DiscordDriver;
    type Cache = Lookups<BotRole>;
    type Place = Conversation;
    type Live = super::Routed;
    catchup::report!("gateway.discord.catchup");

    fn open(marks: marks::ChatMarks, _: Opened, bot: &str) -> Option<Self> {
        let mark = marks.newest()?.to_owned();
        let marks::Kind::Discord(conversation) = marks.kind else {
            return None;
        };
        let through = mark.parse().ok()?;
        Some(Self {
            bot: bot.to_owned(),
            conversation,
            mark,
            through,
            cursor: Cursor::Latest,
            pages: 0,
            retry_at: None,
            rows: Vec::new(),
            roles: Roles::Unneeded,
        })
    }

    fn newest(&self) -> Option<&str> {
        Some(&self.mark)
    }

    fn held(&mut self, message: &Routed) {
        if message.unresolved_role.is_some() {
            self.need_roles();
        }
    }

    fn cooldown_until(&mut self, driver: &DiscordDriver) -> Option<Instant> {
        let Roles::Pending { after, .. } = &mut self.roles else {
            return None;
        };
        if after.is_none() {
            *after = role_cooldown(driver, &self.conversation);
        }
        *after
    }

    fn finished(&self, cache: &Self::Cache) -> bool {
        match self.cursor {
            Cursor::Latest | Cursor::Before(_) => false,
            Cursor::Done => match self.roles {
                Roles::Unneeded | Roles::Finished => true,
                Roles::Pending { .. } => self
                    .conversation
                    .container
                    .as_ref()
                    .is_none_or(|guild| cache.values.contains_key(guild)),
            },
        }
    }

    fn ready_at(
        &self,
        driver: &DiscordDriver,
        chat: &marks::ChatKey,
        now: Instant,
    ) -> Option<Instant> {
        if let Cursor::Done = self.cursor {
            return match self.roles {
                Roles::Pending { after, .. } => Some(after.unwrap_or(now)),
                Roles::Unneeded | Roles::Finished => None,
            };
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
        transport: &str,
        _: Opened,
    ) -> Option<Request> {
        let driver = Arc::clone(driver);
        let before = match self.cursor {
            Cursor::Latest => None,
            Cursor::Before(id) => Some(id),
            Cursor::Done => {
                let guild = self.conversation.container.clone()?;
                let transport = transport.to_owned();
                return Some(Box::pin(async move {
                    driver
                        .guild_roles(&guild, &transport)
                        .await
                        .map_err(|error| match error {
                            LookupFailure::RateLimited => TransportError::RestCooldown,
                            LookupFailure::Transient | LookupFailure::Permanent => {
                                TransportError::Response
                            }
                        })
                }));
            }
        };
        let channel = chat.channel.clone();
        Some(Box::pin(
            async move { driver.history(&channel, before).await },
        ))
    }

    fn page(
        &mut self,
        driver: &DiscordDriver,
        (chat, transport, opened): (&marks::ChatKey, &str, Opened),
        cache: &mut Self::Cache,
        result: Result<Value, TransportError>,
    ) {
        if let Cursor::Done = self.cursor {
            if let Roles::Pending { after, retry } = &mut self.roles
                && let Err(TransportError::RestCooldown) = &result
                && retry.take()
            {
                *after = role_cooldown(driver, &self.conversation);
                return;
            }
            match result {
                Ok(body) => {
                    if let Some(guild) = &self.conversation.container
                        && let Some(role) = BotRole::read(&body, &self.bot, transport)
                    {
                        cache.insert(guild.clone(), role);
                    }
                }
                Err(error) => dekopon_core::warn_event!(
                    event: "gateway_discord_catchup_role_unresolved", class: error.category(),
                    error: &error, transport, channel = %chat.channel
                ),
            }
            self.roles = Roles::Finished;
            return;
        }
        match result.and_then(|page| self.accept(page, chat, transport, opened)) {
            Ok(()) => self.retry_at = None,
            Err(error) if self.retry_at.is_none() => {
                self.retry_at = Some(Instant::now() + RETRY);
                tracing::debug!(name: "gateway.discord.catchup.retry", transport, channel = %chat.channel, error = %error, "gateway.discord.catchup.retry");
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
    fn need_roles(&mut self) {
        if let Roles::Unneeded = self.roles
            && self.conversation.container.is_some()
        {
            self.roles = Roles::Pending {
                after: None,
                retry: RateLimitRetry::Once,
            };
        }
    }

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
        for (id, row) in page {
            if id > self.through && snowflake_time(id) <= opened.0 {
                if row["mention_roles"]
                    .as_array()
                    .is_some_and(|roles| !roles.is_empty())
                {
                    self.need_roles();
                }
                self.rows.push(row);
            }
        }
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

fn role_cooldown(driver: &DiscordDriver, conversation: &Conversation) -> Option<Instant> {
    let guild = conversation.container.as_deref()?;
    driver
        .rest_cooldowns
        .lock()
        .until(&Route::new(Call::FetchRoles, guild))
        .filter(|until| *until > Instant::now())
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
        let response = self.send_rest(&route, request, None).await?;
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
