use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Json,
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::{IntoResponse as _, Response},
};
use dekopon_broker_protocol::{
    AskedRequest, Attestation, BrokerClient, ClientError, ERROR_FOREIGN_CAPABILITY, SendQuestion,
    TraceParent, gateway_control::MAIL_WHO_OPERATION,
};
use dekopon_core::{CapabilityId, InvocationId, ProviderId};
use serde_json::json;
use thiserror::Error;

use crate::store::MailAddress;

use super::{REQUEST_BYTES, UNSIGNED, stored};
use crate::control::{
    Control, inline_schema,
    subagents::{decode, plain, signed_body, text, usage},
};

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Sends {
    /// The request that would send mail to another agent of the same person.
    same_person: Template,
    /// The request that would send mail to another person's agent.
    across: Template,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Template {
    /// The asking provider's own capability that makes this request.
    #[schemars(with = "String")]
    capability: CapabilityId,
    method: String,
    /// `{agent}`, `{person}` and `{from}` are replaced here; every other brace stays.
    url: String,
    /// The headers the provider itself sets, each with its one value. Nothing is replaced here.
    #[serde(default)]
    headers: BTreeMap<String, String>,
    /// `{agent}`, `{person}` and `{from}` are replaced here; every other brace stays.
    body: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct Reachable {
    /// The address, written the way a send names it.
    to: String,
    /// What the agent is for, from its configuration; absent once it has left the configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    about: Option<String>,
}

struct Ask<'a> {
    client: BrokerClient,
    claim: &'a Attestation,
    trace_parent: TraceParent,
    invocation: InvocationId,
    provider: ProviderId,
    from: &'a MailAddress,
}

#[derive(Debug, Error)]
enum Unanswered {
    #[error("a request is over {REQUEST_BYTES} bytes with its names filled in; shorten it")]
    TooLarge,
    #[error("the broker could not be asked")]
    Broker(#[from] ClientError),
}

impl Template {
    fn filled(&self, from: &str, to: &MailAddress) -> Result<AskedRequest, Unanswered> {
        let names = [
            ("{agent}", to.agent.as_str()),
            ("{person}", to.principal.as_str()),
            ("{from}", from),
        ];
        let url = fill(&self.url, names);
        let body = fill(&self.body, names);
        if url.len() + body.len() > REQUEST_BYTES {
            return Err(Unanswered::TooLarge);
        }
        Ok(AskedRequest {
            method: self.method.clone(),
            url,
            headers: self.headers.clone(),
            body,
        })
    }

    async fn passing(
        &self,
        ask: &Ask<'_>,
        to: &[MailAddress],
    ) -> Result<Vec<MailAddress>, Unanswered> {
        let from = ask.from.to_string();
        let mut passing = Vec::new();
        for batch in to.chunks(SendQuestion::MAX_REQUESTS) {
            let requests = batch
                .iter()
                .map(|to| self.filled(&from, to))
                .collect::<Result<_, _>>()?;
            let passes = ask
                .client
                .would_pass(
                    ask.claim,
                    ask.trace_parent,
                    ask.invocation.clone(),
                    SendQuestion {
                        provider: ask.provider.clone(),
                        capability: self.capability.clone(),
                        requests,
                    },
                )
                .await?;
            passing.extend(
                batch
                    .iter()
                    .zip(passes)
                    .filter(|(_, passes)| *passes)
                    .map(|(to, _)| to.clone()),
            );
        }
        Ok(passing)
    }
}

// One pass: replacing word by word would fill `{{agent}}` twice for an agent named `from`.
fn fill(template: &str, names: [(&str, &str); 3]) -> String {
    let mut filled = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(brace) = rest.find('{') {
        let (before, from_brace) = rest.split_at(brace);
        filled.push_str(before);
        rest = if let Some((after, name)) = names
            .iter()
            .find_map(|(word, name)| Some((from_brace.strip_prefix(word)?, name)))
        {
            filled.push_str(name);
            after
        } else {
            filled.push('{');
            &from_brace[1..]
        };
    }
    filled.push_str(rest);
    filled
}

pub(in crate::control) async fn who(
    State(state): State<Arc<Control>>,
    request: Request<Body>,
) -> Response {
    let (scope, bytes) = match signed_body(&state, request, MAIL_WHO_OPERATION, REQUEST_BYTES).await
    {
        Ok(signed) => signed,
        Err(response) => return response,
    };
    let invocation = scope.invocation.clone();
    let Some(call) = state.calls.parent(&scope) else {
        return text(
            StatusCode::NOT_FOUND,
            "ask who you can write to from a turn or a job".to_owned(),
        );
    };
    let (Some(claim), Some(provider)) = (&call.claim, scope.provider.clone()) else {
        dekopon_core::warn_event!(event: "gateway_mail_who_failed", class: "unnamed-provider");
        return unavailable();
    };
    let Sends {
        same_person,
        across,
    } = match decode(&bytes) {
        Ok(sends) => sends,
        Err(error) => {
            tracing::debug!(%error, "gateway.mail.who.invalid");
            return usage(
                r#"send {"samePerson": request, "across": request}, each {"capability", "method", "url", "headers", "body"}"#,
            );
        }
    };
    let from = MailAddress::from(scope);
    let candidates = {
        let state = Arc::clone(&state);
        let from = from.clone();
        match stored(move || state.mail.store.others(&from)).await {
            Ok(candidates) => candidates,
            Err(response) => return response,
        }
    };
    let (own, others) = candidates
        .split_at(candidates.partition_point(|candidate| candidate.principal == from.principal));
    let answer = async {
        let ask = Ask {
            client: state.children.client()?,
            claim,
            trace_parent: call.origin.identifiers.trace_parent(),
            invocation: invocation.clone(),
            provider,
            from: &from,
        };
        let mut passing = same_person.passing(&ask, own).await?;
        passing.extend(across.passing(&ask, others).await?);
        Ok(passing)
    };
    let passing = match answer.await {
        Ok(passing) => passing,
        Err(error @ Unanswered::TooLarge) => {
            return text(StatusCode::BAD_REQUEST, error.to_string());
        }
        Err(Unanswered::Broker(ClientError::Remote { code, message }))
            if code == ERROR_FOREIGN_CAPABILITY =>
        {
            return text(StatusCode::FORBIDDEN, message);
        }
        Err(error @ Unanswered::Broker(_)) => {
            dekopon_core::warn_event!(
                event: "gateway_mail_who_failed",
                class: "broker",
                error: &error
            );
            return unavailable();
        }
    };
    tracing::info!(
        event = "gateway_mail_who",
        invocation = %invocation,
        mail.from = %from,
        asked = candidates.len(),
        passed = passing.len(),
        "gateway.mail.who"
    );
    let generation = state.generation.load();
    let reachable = passing
        .iter()
        .map(|to| Reachable {
            to: to.as_seen_by(&from.principal).to_string(),
            about: generation
                .routes
                .routes()
                .iter()
                .find(|route| route.agent == to.agent)
                .map(|route| route.description.clone()),
        })
        .collect::<Vec<_>>();
    Json(reachable).into_response()
}

fn unavailable() -> Response {
    text(
        StatusCode::SERVICE_UNAVAILABLE,
        "who you can write to could not be checked; try again later".to_owned(),
    )
}

pub(in crate::control) fn describe() -> serde_json::Value {
    json!({
        "post": {
            "operationId": "listReachableMailboxes",
            "summary": "List each mailbox the authenticated agent could send to now, the same person's first",
            "description": format!("Sign as {MAIL_WHO_OPERATION}. Send the two requests a send would make, with {{agent}}, {{person}} and {{from}} where the names go. Each is filled in for every mailbox but the caller's own and decided as the real send would be; none is sent. A filled-in URL and body are at most {REQUEST_BYTES} bytes together. A listed mailbox can still be full or its server can refuse."),
            "security": [{"brokerAssertion": []}],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": inline_schema::<Sends>()}}
            },
            "responses": {
                "200": {
                    "description": "The addresses a send would reach, or an empty list",
                    "content": {"application/json": {"schema": inline_schema::<Vec<Reachable>>()}}
                },
                "400": plain("Invalid requests"),
                "401": {"description": UNSIGNED},
                "403": plain("A request names another provider's capability"),
                "404": plain("No live call for the assertion's invocation"),
                "503": plain("The mailboxes, the broker or the verifier clock is unavailable")
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::fill;

    #[test]
    fn only_the_three_exact_words_are_filled_and_each_once() {
        let names = [
            ("{agent}", "from"),
            ("{person}", "bob"),
            ("{from}", "writer@alice"),
        ];
        for (template, filled) in [
            ("/{agent}@{person}", "/from@bob"),
            ("{{agent}}", "{from}"),
            (r#"{"a":{"to":"{agent}"}}"#, r#"{"a":{"to":"from"}}"#),
            ("{Agent} {agent } {agents} {", "{Agent} {agent } {agents} {"),
            ("é{from}é{}", "éwriter@aliceé{}"),
            ("", ""),
        ] {
            assert_eq!(fill(template, names), filled, "{template}");
        }
    }
}
