use std::fmt;

use dekopon_capability::SecretUseGrant;
use dekopon_concurrency::{Backpressure, Queue, Receiver, Sender};
use dekopon_core::{ProviderFailureDetail, SecretDrn};
use reqwest::Method;
use tokio::{sync::oneshot, time::timeout};

use super::{
    AssertionScope, BoundCredential, BufferedHttpClient, DEFAULT_HTTPS_PORT, ErrorCode, HttpError,
    PreparedRequest, authority_matches, canonical_host, destination_denied, http_error,
    secret_raw_path_is_ambiguous, single_content_type,
};

pub const SECRET_UNBOUND: &str = "secret-unbound";
pub const SECRET_DENIED: &str = "secret-denied";
pub const LOGIN_UNBOUND: &str = "this command's login isn't set up here";
pub const LOGIN_CLOSED: &str = "this login isn't open to the person asking";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LoginRefusal {
    Unbound { host: String },
    Outside { login: AskedLogin, only_query: bool },
    Closed,
    Failed(UnusableLogin),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AskedLogin {
    Sends(SecretDrn),
    SendsNothing,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct RefusedLogin {
    pub(super) refusal: LoginRefusal,
    pub(super) asked: AskedScope,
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

#[derive(Clone, Debug, Eq, PartialEq)]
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

#[derive(Clone, Eq, PartialEq)]
pub struct AskedScope {
    method: String,
    destination: Destination,
    path: String,
    query: bool,
}

// The path is as the guest sent it, so it can hold a key it was never meant to.
impl fmt::Debug for AskedScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("AskedScope").finish_non_exhaustive()
    }
}

impl AskedScope {
    pub(super) fn new(request: &PreparedRequest) -> Self {
        Self {
            method: request.method.as_str().to_owned(),
            destination: Destination::new(request),
            path: request.url.path().to_owned(),
            query: request.url.query().is_some(),
        }
    }

    #[must_use]
    pub fn covered_by(&self, login: &SecretUseGrant) -> bool {
        self.covered_but_for_query(login) && (login.allow_query || !self.query)
    }

    fn within(self, scope: &SecretUseGrant, login: AskedLogin) -> Result<(), HttpError> {
        if self.covered_by(scope) {
            return Ok(());
        }
        let only_query = self.covered_but_for_query(scope);
        Err(refused(LoginRefusal::Outside { login, only_query }, self))
    }

    fn covered_but_for_query(&self, login: &SecretUseGrant) -> bool {
        login
            .allowed_paths
            .iter()
            .any(|rule| rule.matches(&self.path))
            && login.allowed_methods.contains(&self.method)
            && self.reaches(login)
    }

    fn reaches(&self, login: &SecretUseGrant) -> bool {
        login
            .allowed_hosts
            .iter()
            .any(|allowed| self.destination.reaches(allowed))
    }
}

pub(super) fn select<'a, T>(
    logins: &'a [T],
    hosts: impl Fn(&T) -> &[String],
    host: &str,
    port: u16,
    scheme: &str,
) -> Option<&'a T> {
    let mut fallback = None;
    for login in logins {
        for allowed in hosts(login) {
            if authority_matches(allowed, host, port, scheme) {
                if !allowed.starts_with("*.") {
                    return Some(login);
                }
                fallback.get_or_insert(login);
            }
        }
    }
    fallback
}

pub struct LoginRequest {
    destination: Destination,
    reply: oneshot::Sender<Result<HostLogin, LoginRefusal>>,
}

impl LoginRequest {
    #[must_use]
    pub fn select<'a, T>(&self, logins: &'a [T], hosts: impl Fn(&T) -> &[String]) -> Option<&'a T> {
        let Destination { host, port, scheme } = &self.destination;
        select(logins, hosts, host, *port, scheme)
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

pub struct HostLogins {
    requests: Sender<LoginRequest, Backpressure>,
    grants: Vec<SecretUseGrant>,
}

impl HostLogins {
    #[must_use]
    pub fn queue(grants: Vec<SecretUseGrant>) -> (Self, Receiver<LoginRequest>) {
        let (sender, requests) = Queue::backpressure("http.logins", 1);
        (
            Self {
                requests: sender,
                grants,
            },
            requests,
        )
    }

    pub(super) fn grants(&self) -> &[SecretUseGrant] {
        &self.grants
    }
}

pub(super) fn refused(refusal: LoginRefusal, asked: AskedScope) -> HttpError {
    let error = match &refusal {
        LoginRefusal::Unbound { host } => {
            destination_denied(format!("{LOGIN_UNBOUND} for {host}"), LOGIN_UNBOUND)
        }
        LoginRefusal::Outside { login, .. } => http_error(
            ErrorCode::Denied,
            match login {
                AskedLogin::Sends(_) => "request is outside this secret's authorized HTTP scope",
                AskedLogin::SendsNothing => {
                    "request is outside what this host's `sink: none` binding allows"
                }
            },
        ),
        LoginRefusal::Closed => http_error(ErrorCode::Denied, LOGIN_CLOSED),
        LoginRefusal::Failed(_) => http_error(
            ErrorCode::Internal,
            "this command's login could not be used",
        ),
    };
    HttpError {
        login: Some(Box::new(RefusedLogin { refusal, asked })),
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
            self.secret_grant = None;
            for value in self
                .credential
                .take()
                .into_iter()
                .flat_map(|credential| credential.echo_values)
            {
                if !self.earlier_logins.contains(&value) {
                    self.earlier_logins.push(value);
                }
            }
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
                .requests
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
            .map_err(|refusal| refused(refusal, AskedScope::new(prepared)))?;
        match login {
            HostLogin::Credential(credential) => {
                self.secret_grant = credential
                    .secret_binding
                    .as_ref()
                    .map(|identity| identity.grant.clone());
                // Installed before any refusal, so the refused address is checked against this key.
                self.credential = Some(*credential);
                let assertion = self.assertion_scope();
                if secret_raw_path_is_ambiguous(raw_uri, assertion) {
                    return Err(ambiguous_path());
                }
                check_attested_body(
                    assertion,
                    &prepared.method,
                    streamed,
                    single_content_type(&prepared.headers),
                    &prepared.body,
                )?;
                check_scope(self.secret_grant.as_ref(), assertion, prepared, streamed)
            }
            HostLogin::Nothing(scope) => {
                AskedScope::new(prepared).within(&scope, AskedLogin::SendsNothing)
            }
        }
    }
}

pub(super) fn check_attested_body(
    assertion: Option<&AssertionScope>,
    method: &Method,
    streamed: bool,
    content_type: Option<&str>,
    body: &[u8],
) -> Result<(), HttpError> {
    if assertion.is_none_or(|scope| scope.aws.is_some())
        || (body.is_empty() && !matches!(*method, Method::POST | Method::PATCH))
    {
        return Ok(());
    }
    let deny = |message: &str| http_error(ErrorCode::Denied, message);
    if streamed {
        return Err(deny("send a buffered body with an attested request"));
    }
    let media = content_type
        .ok_or_else(|| deny("send exactly one content-type with an attested request body"))?
        .trim()
        .parse::<mime::Mime>()
        .map_err(|error| deny(&format!("send a valid content-type: {error}")))?;
    if dekopon_core::strict_json::is_json(media.essence_str()) {
        dekopon_core::strict_json::object(body).map_err(|error| {
            deny(&format!(
                "send application/json as a strict JSON object: {error}"
            ))
        })?;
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
        let asked = AskedScope::new(request);
        if !asked.reaches(secret) {
            let host = asked.destination.label();
            return Err(refused(LoginRefusal::Unbound { host }, asked));
        }
        asked.within(secret, AskedLogin::Sends(secret.secret.clone()))?;
    }
    if assertion.is_some()
        && (request.url.scheme() != "https"
            || streamed
            || (matches!(request.method, Method::GET | Method::HEAD) && !request.body.is_empty()))
    {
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

    use dekopon_capability::{HttpConstraints, HttpPathRule, SecretUseGrant};
    use dekopon_concurrency::Receiver;
    use dekopon_core::{SecretBytes, SecretSinkKind};
    use dekopon_test_support::LoopbackServer;

    use super::{
        super::{
            Header, HttpHostCeilings, Part, PolicyViolation, Request, StreamedRequest,
            asset::AssetDirectory,
        },
        BoundCredential, BufferedHttpClient, ErrorCode, HostLogin, HostLogins, LoginRefusal,
        LoginRequest,
    };

    const KEYS: [&str; 2] = ["made-up-first-host-key", "made-up-other-host-key"];

    fn client(server: &LoopbackServer, logins: HostLogins) -> BufferedHttpClient {
        client_for(&[server], logins)
    }

    fn client_for(servers: &[&LoopbackServer], logins: HostLogins) -> BufferedHttpClient {
        BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: servers
                    .iter()
                    .map(|server| server.authority().to_owned())
                    .collect(),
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

    fn login_grant(server: &LoopbackServer, header: Option<&str>) -> SecretUseGrant {
        SecretUseGrant {
            secret: "drn:secret:example/login".parse().expect("DRN"),
            sink: match header {
                Some(_) => SecretSinkKind::HttpHeader,
                None => SecretSinkKind::HttpBearer,
            },
            basic_username: None,
            header: header.map(str::to_owned),
            allowed_hosts: vec![server.authority().to_owned()],
            allowed_methods: vec!["GET".to_owned()],
            allowed_paths: vec![HttpPathRule::SegmentPrefix {
                path: "/".to_owned(),
            }],
            allow_query: false,
            max_injections: 2,
            binding_id: server.authority().to_owned(),
            map_revision: None,
        }
    }

    async fn answer_each_host(mut asked: Receiver<LoginRequest>, grants: &[SecretUseGrant]) {
        let pairs = grants.iter().zip(KEYS).collect::<Vec<_>>();
        while let Some(request) = asked.recv().await {
            let (grant, key) = request
                .select(&pairs, |(grant, _)| &grant.allowed_hosts)
                .expect("a login for this host");
            let key = SecretBytes::new(key.as_bytes().to_vec());
            let credential = match grant.header {
                Some(_) => BoundCredential::secret_header(key, grant),
                None => BoundCredential::secret_bearer(key, grant),
            };
            request.answer(Ok(HostLogin::Credential(Box::new(
                credential.expect("credential"),
            ))));
        }
    }

    fn answer(header: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nX-Seen: {header}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[tokio::test]
    async fn one_call_carries_each_hosts_own_login_in_turn_and_counts_each_ones_uses() {
        let first = LoopbackServer::sequence([answer("-", "ok"), answer("-", "ok")]);
        let other = LoopbackServer::once(&answer("-", "ok"));
        let grants = [&first, &other].map(|server| login_grant(server, None));
        let (logins, asked) = HostLogins::queue(grants.to_vec());
        let mut client = client_for(&[&first, &other], logins);

        let calls = async {
            for server in [&first, &other, &first] {
                assert_eq!(client.send(request(server)).await.unwrap().status, 200);
            }
            let spent = client.send(request(&first)).await.unwrap_err();
            assert_eq!(spent.code, ErrorCode::HostCallLimit);
            drop(client);
        };
        tokio::join!(calls, answer_each_host(asked, &grants));

        for (server, own, others, count) in
            [(&first, KEYS[0], KEYS[1], 2), (&other, KEYS[1], KEYS[0], 1)]
        {
            let heard = server.recorded();
            assert_eq!(heard.len(), count);
            for request in heard {
                let request = String::from_utf8_lossy(&request).into_owned();
                assert!(request.contains(&format!("Bearer {own}\r\n")), "{request}");
                assert!(!request.contains(others), "{request}");
            }
        }
    }

    #[tokio::test]
    async fn a_key_an_earlier_request_carried_is_refused_when_another_host_echoes_it() {
        for (header, body) in [(KEYS[0], "ok"), ("-", KEYS[0])] {
            let first = LoopbackServer::once(&answer("-", "ok"));
            let other = LoopbackServer::sequence([answer(header, body), answer(header, body)]);
            let grants = [&first, &other].map(|server| login_grant(server, None));
            let (logins, asked) = HostLogins::queue(grants.to_vec());
            let mut client = client_for(&[&first, &other], logins);
            let root = tempfile::tempdir().unwrap();
            let directory = AssetDirectory::new(root.path().to_owned(), 65536);

            let calls = async {
                assert_eq!(client.send(request(&first)).await.unwrap().status, 200);
                let sent = client.send(request(&other)).await.unwrap_err();
                let streamed = client
                    .stream(
                        StreamedRequest {
                            method: "GET".to_owned(),
                            uri: other.url().to_owned(),
                            headers: Vec::new(),
                            body: vec![Part::Literal(Vec::new())],
                        },
                        &directory,
                    )
                    .await
                    .err()
                    .expect("the streamed echo is refused");
                drop(client);
                [sent, streamed]
            };
            let (refused, ()) = tokio::join!(calls, answer_each_host(asked, &grants));

            for error in refused {
                assert_eq!(error, crate::stream::echoed());
            }
        }
    }

    #[tokio::test]
    async fn a_guest_header_the_hosts_login_owns_is_refused_before_policy_reads_it() {
        let keyed = LoopbackServer::stalled();
        let plain = LoopbackServer::once(&answer("-", "ok"));
        let grants = [
            login_grant(&keyed, Some("x-service-key")),
            login_grant(&plain, None),
        ];
        let (logins, asked) = HostLogins::queue(grants.to_vec());
        let (judged, read) = std::sync::mpsc::channel();
        let mut client = client_for(&[&keyed, &plain], logins).with_request_authorizer(
            std::sync::Arc::new(move |facts| {
                judged.send(facts.host).expect("the test still listens");
                Ok(())
            }),
        );
        let forged = |server| Request {
            headers: vec![Header {
                name: "X-Service-KEY".to_owned(),
                value: b"forged".to_vec(),
            }],
            ..request(server)
        };

        let calls = async {
            let refused = client.send(forged(&keyed)).await.unwrap_err();
            assert_eq!(refused.code, ErrorCode::InvalidHeader);
            assert!(read.try_recv().is_err(), "policy never saw the header");
            assert_eq!(client.send(forged(&plain)).await.unwrap().status, 200);
            assert_eq!(read.try_iter().count(), 1);
            drop(client);
        };
        tokio::join!(calls, answer_each_host(asked, &grants));

        assert!(keyed.recorded().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_login_that_never_arrives_times_each_request_out_and_sends_nothing() {
        let server = LoopbackServer::stalled();
        let (logins, _never_served) = HostLogins::queue(Vec::new());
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
        let (logins, requests) = HostLogins::queue(Vec::new());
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
        let (logins, mut requests) = HostLogins::queue(Vec::new());
        let mut client = client(&server, logins);

        let (sent, ()) = tokio::join!(client.send(request(&server)), async {
            let asked = requests.recv().await.expect("a login request");
            assert!(asked.destination.reaches(server.authority()));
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
