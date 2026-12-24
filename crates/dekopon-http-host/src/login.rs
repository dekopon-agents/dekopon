use dekopon_capability::SecretUseGrant;
use dekopon_concurrency::{Backpressure, Queue, Receiver, Sender};
use dekopon_core::ProviderFailureDetail;
use tokio::{sync::oneshot, time::timeout};

use super::{
    AssertionScope, BoundCredential, BufferedHttpClient, DEFAULT_HTTPS_PORT, ErrorCode, HttpError,
    PreparedRequest, authority_matches, canonical_host, destination_denied, http_error,
    secret_allows_request, secret_raw_path_is_ambiguous, single_content_type,
};

pub const SECRET_UNBOUND: &str = "secret-unbound";
pub const SECRET_DENIED: &str = "secret-denied";
pub const LOGIN_UNBOUND: &str = "this command's login isn't set up here";
pub const LOGIN_CLOSED: &str = "this login isn't open to the person asking";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LoginRefusal {
    Unbound { host: String },
    Closed,
    Failed(UnusableLogin),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnusableLogin {
    pub code: &'static str,
    pub detail: Option<ProviderFailureDetail>,
}

#[derive(Clone)]
pub enum HostLogin {
    Credential(Box<BoundCredential>),
    Nothing(Box<SecretUseGrant>),
}

struct Destination {
    host: String,
    port: u16,
    scheme: String,
}

impl Destination {
    fn new(request: &PreparedRequest) -> Self {
        let url = &request.url;
        Self {
            host: request.host.clone(),
            port: url.port_or_known_default().unwrap_or(DEFAULT_HTTPS_PORT),
            scheme: url.scheme().to_owned(),
        }
    }

    fn reaches(&self, allowed: &str) -> bool {
        authority_matches(allowed, &self.host, self.port, &self.scheme)
    }

    fn label(&self) -> String {
        let host = canonical_host(&self.host);
        match (self.scheme.as_str(), self.port) {
            ("https", 443) | ("http", 80) => host.into_owned(),
            (_, port) => format!("{host}:{port}"),
        }
    }
}

pub struct LoginRequest {
    destination: Destination,
    reply: oneshot::Sender<Result<HostLogin, LoginRefusal>>,
}

impl LoginRequest {
    #[must_use]
    pub fn reaches(&self, allowed: &str) -> bool {
        self.destination.reaches(allowed)
    }

    #[must_use]
    pub fn host(&self) -> String {
        self.destination.label()
    }

    pub fn answer(self, login: Result<HostLogin, LoginRefusal>) {
        // A request that hit its deadline or left with its peer no longer waits for the answer.
        let _gone = self.reply.send(login);
    }
}

pub struct HostLogins(Sender<LoginRequest, Backpressure>);

impl HostLogins {
    #[must_use]
    pub fn queue() -> (Self, Receiver<LoginRequest>) {
        let (sender, requests) = Queue::backpressure("http.logins", 1);
        (Self(sender), requests)
    }
}

pub(super) fn refused(refusal: LoginRefusal) -> HttpError {
    let error = match &refusal {
        LoginRefusal::Unbound { host } => {
            destination_denied(format!("{LOGIN_UNBOUND} for {host}"), LOGIN_UNBOUND)
        }
        LoginRefusal::Closed => http_error(ErrorCode::Denied, LOGIN_CLOSED),
        LoginRefusal::Failed(_) => http_error(
            ErrorCode::Internal,
            "this command's login could not be used",
        ),
    };
    HttpError {
        login: Some(Box::new(refusal)),
        ..error
    }
}

impl BufferedHttpClient {
    #[must_use]
    pub fn with_host_logins(mut self, logins: HostLogins) -> Self {
        self.logins = Some(logins);
        self
    }

    pub(super) fn forget_picked_login(&mut self) {
        if self.logins.is_some() {
            self.credential = None;
            self.secret_grant = None;
        }
    }

    pub(super) async fn settle_login(
        &mut self,
        raw_uri: &str,
        prepared: &PreparedRequest,
        streamed: bool,
    ) -> Result<(), HttpError> {
        let Some(logins) = &self.logins else {
            return Ok(());
        };
        let destination = Destination::new(prepared);
        let gone = || {
            http_error(
                ErrorCode::Internal,
                "the broker stopped choosing logins for this call",
            )
        };
        let remaining = self.remaining()?;
        let (reply, answer) = oneshot::channel();
        let asked = async {
            logins
                .0
                .send(LoginRequest { destination, reply })
                .await
                .map_err(|_closed| gone())?;
            answer.await.map_err(|_closed| gone())
        };
        let login = timeout(remaining, dekopon_concurrency::wait("http.login", asked))
            .await
            .map_err(|_elapsed| {
                http_error(
                    ErrorCode::Timeout,
                    "this command's login took longer than the request may",
                )
            })??
            .map_err(refused)?;
        match login {
            HostLogin::Credential(credential) => {
                if secret_raw_path_is_ambiguous(raw_uri) {
                    return Err(ambiguous_path());
                }
                self.secret_grant = credential
                    .secret_binding
                    .as_ref()
                    .map(|identity| identity.grant.clone());
                self.credential = Some(*credential);
                let assertion = self.assertion_scope();
                check_attested_body(
                    assertion,
                    streamed,
                    single_content_type(&prepared.headers),
                    &prepared.body,
                )?;
                check_scope(self.secret_grant.as_ref(), assertion, prepared, streamed)
            }
            HostLogin::Nothing(scope) if secret_allows_request(&scope, prepared) => Ok(()),
            HostLogin::Nothing(_) => Err(http_error(
                ErrorCode::Denied,
                "request is outside what this host's `sink: none` binding allows",
            )),
        }
    }
}

pub(super) fn check_attested_body(
    assertion: Option<&AssertionScope>,
    streamed: bool,
    content_type: Option<&str>,
    body: &[u8],
) -> Result<(), HttpError> {
    if assertion.is_some_and(AssertionScope::carries_body)
        && (streamed
            || !content_type.is_some_and(dekopon_core::strict_json::is_json)
            || dekopon_core::strict_json::object(body).is_err())
    {
        return Err(http_error(
            ErrorCode::Denied,
            "an attested request body must be a strict JSON object",
        ));
    }
    Ok(())
}

pub(super) fn check_scope(
    secret: Option<&SecretUseGrant>,
    assertion: Option<&AssertionScope>,
    request: &PreparedRequest,
    streamed: bool,
) -> Result<(), HttpError> {
    if let Some(secret) = secret {
        let destination = Destination::new(request);
        if !secret
            .allowed_hosts
            .iter()
            .any(|allowed| destination.reaches(allowed))
        {
            return Err(refused(LoginRefusal::Unbound {
                host: destination.label(),
            }));
        }
        if !secret_allows_request(secret, request) {
            return Err(http_error(
                ErrorCode::Denied,
                "request is outside this secret's authorized HTTP scope",
            ));
        }
    }
    if assertion.is_some_and(|scope| !scope.permits(request, streamed)) {
        return Err(http_error(
            ErrorCode::Denied,
            "request is outside the assertion scope",
        ));
    }
    Ok(())
}

pub(super) fn ambiguous_path() -> HttpError {
    http_error(
        ErrorCode::Denied,
        "secret-bearing request path uses prohibited encoding or separators",
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use dekopon_capability::HttpConstraints;
    use dekopon_test_support::LoopbackServer;

    use super::{
        super::{HttpHostCeilings, PolicyViolation, Request},
        BufferedHttpClient, ErrorCode, HostLogins, LoginRefusal,
    };

    fn client(server: &LoopbackServer, logins: HostLogins) -> BufferedHttpClient {
        BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: vec![server.authority().to_owned()],
                allowed_methods: vec!["GET".to_owned()],
                max_requests: 4,
                max_request_bytes: 4096,
                max_response_bytes: 4096,
                allow_plaintext_loopback: true,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            },
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("client")
        .with_host_logins(logins)
    }

    fn request(server: &LoopbackServer) -> Request {
        Request {
            method: "GET".to_owned(),
            uri: server.url().to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_login_that_never_arrives_times_each_request_out_and_sends_nothing() {
        let server = LoopbackServer::stalled();
        let (logins, _never_served) = HostLogins::queue();
        let mut client = client(&server, logins);

        for _ in 0..3 {
            let error = client.send(request(&server)).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Timeout);
        }

        assert!(server.recorded().is_empty());
    }

    #[tokio::test]
    async fn a_request_whose_login_nobody_chooses_any_more_fails_without_being_sent() {
        let server = LoopbackServer::stalled();
        let (logins, requests) = HostLogins::queue();
        drop(requests);

        let error = client(&server, logins)
            .send(request(&server))
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Internal);
        assert!(server.recorded().is_empty());
    }

    #[tokio::test]
    async fn a_refused_login_ends_the_call_with_the_host_it_was_missing_for() {
        let server = LoopbackServer::stalled();
        let (logins, mut requests) = HostLogins::queue();
        let mut client = client(&server, logins);

        let (sent, ()) = tokio::join!(client.send(request(&server)), async {
            let asked = requests.recv().await.expect("a login request");
            assert!(asked.reaches(server.authority()));
            let host = asked.host();
            asked.answer(Err(LoginRefusal::Unbound { host }));
        });

        assert_eq!(sent.unwrap_err().code, ErrorCode::Denied);
        let Some(PolicyViolation::Denied(denial)) = client.policy_violation() else {
            panic!("expected a denial");
        };
        assert_eq!(denial.unbound_login_host(), Some(server.authority()));
        assert!(server.recorded().is_empty());
    }
}
