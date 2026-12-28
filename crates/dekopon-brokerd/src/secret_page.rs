use std::{
    fmt::Write as _,
    io::{self, Write as _},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State, rejection::BytesRejection},
    http::StatusCode,
    response::{Html, IntoResponse as _, Response},
    routing::get,
};
use dekopon_brokerd::{HARD_MAX_SOURCE_RESPONSE_BYTES, LoginNotice, SecretSlot, SecretSlotError};
use dekopon_concurrency::{Mutex, OffloadError, offload};
use dekopon_core::{SecretBytes, error_chain};
use ring::rand::{SecureRandom as _, SystemRandom};
use tokio::{sync::Notify, task::JoinSet, time::timeout};
use url::Url;

// A form sends a line break as six bytes, so any key the slot could take gets the slot's answer.
const MAX_BODY_BYTES: usize = 7 * HARD_MAX_SOURCE_RESPONSE_BYTES;
const LAST_ANSWERS: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub(crate) enum SecretPageError {
    #[error(
        "--url (or DEKOPON_SECRET_PAGE_URL) must be an address such as https://dekopon.example.com"
    )]
    Malformed(#[source] url::ParseError),
    #[error("--url (or DEKOPON_SECRET_PAGE_URL) must start with http:// or https://")]
    Scheme,
    #[error(
        "--url (or DEKOPON_SECRET_PAGE_URL) must have no user name, password, ? or #, because \
         everyone who gets the link sees them"
    )]
    Extra,
    #[error("could not make a random link")]
    Random,
    #[error(
        "cannot open the page on {listen}; another link may still be open there and ends by itself"
    )]
    Taken {
        listen: SocketAddr,
        #[source]
        source: io::Error,
    },
    #[error("cannot open the page on {listen}")]
    Listen {
        listen: SocketAddr,
        #[source]
        source: io::Error,
    },
    #[error("could not print the link")]
    Print(#[source] io::Error),
    #[error("closing the link failed")]
    Worker(#[from] OffloadError),
    #[error("nobody used the link within {expires}; run the command again for a new one")]
    Unused { expires: humantime::Duration },
}

fn public_base(text: &str) -> Result<Url, SecretPageError> {
    let base = Url::parse(text).map_err(SecretPageError::Malformed)?;
    if !matches!(base.scheme(), "http" | "https") {
        return Err(SecretPageError::Scheme);
    }
    let extra = !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some();
    if extra {
        return Err(SecretPageError::Extra);
    }
    Ok(base)
}

#[derive(Clone, Copy)]
enum Link {
    Open,
    Used(LoginNotice),
    Expired,
}

enum Refusal {
    Used,
    Expired,
    Slot(SecretSlotError),
}

struct Page {
    slot: SecretSlot,
    link: Mutex<Link>,
    saved: Notify,
    ended: Notify,
}

impl Page {
    fn save(&self, key: &SecretBytes) -> Result<LoginNotice, Refusal> {
        // Held while the file is written, so one key wins and the time limit can't pass in between.
        let mut link = self.link.lock();
        let (placed, notice) = match *link {
            Link::Open => self.slot.store(key).map_err(Refusal::Slot)?,
            Link::Used(_) => return Err(Refusal::Used),
            Link::Expired => return Err(Refusal::Expired),
        };
        *link = Link::Used(notice);
        crate::warn_unless_synced(&placed);
        self.saved.notify_one();
        Ok(notice)
    }

    fn end(&self) -> Link {
        let mut link = self.link.lock();
        match *link {
            Link::Open => *link = Link::Expired,
            Link::Used(_) | Link::Expired => {}
        }
        *link
    }
}

pub(crate) async fn serve(
    slot: SecretSlot,
    listen: SocketAddr,
    url: Option<&str>,
    expires: humantime::Duration,
) -> Result<LoginNotice, SecretPageError> {
    let url = url.map(public_base).transpose()?;
    let path = random_path()?;
    let refused = |source: io::Error| {
        if source.kind() == io::ErrorKind::AddrInUse {
            SecretPageError::Taken { listen, source }
        } else {
            SecretPageError::Listen { listen, source }
        }
    };
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(refused)?;
    let base = match url {
        Some(url) => url.to_string(),
        None => format!("http://{}", listener.local_addr().map_err(refused)?),
    };
    let page = Arc::new(Page {
        slot,
        link: Mutex::new("secret_page.link", Link::Open),
        saved: Notify::new(),
        ended: Notify::new(),
    });
    let app = Router::new()
        .route(&path, get(form).post(paste))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(Arc::clone(&page));
    let ending = Arc::clone(&page);
    let mut server = JoinSet::new();
    server.spawn(
        axum::serve(listener, app)
            .with_graceful_shutdown(async move { ending.ended.notified().await })
            .into_future(),
    );
    let mut stdout = io::stdout();
    writeln!(stdout, "{}{path}", base.trim_end_matches('/'))
        .and_then(|()| stdout.flush())
        .map_err(SecretPageError::Print)?;

    let _saved_or_late = timeout(*expires, page.saved.notified()).await;
    let closing = Arc::clone(&page);
    let link = offload(move || closing.end()).await?;
    page.ended.notify_one();
    // The server waits for every open connection, and a silent one would hold it forever.
    let _done_or_held = timeout(LAST_ANSWERS, server.join_next()).await;
    match link {
        Link::Used(notice) => Ok(notice),
        Link::Open | Link::Expired => Err(SecretPageError::Unused { expires }),
    }
}

fn random_path() -> Result<String, SecretPageError> {
    let mut random = [0_u8; 24];
    SystemRandom::new()
        .fill(&mut random)
        .map_err(|ring::error::Unspecified| SecretPageError::Random)?;
    let mut path = "/secret/".to_owned();
    for byte in random {
        let _infallible = write!(path, "{byte:02x}");
    }
    Ok(path)
}

async fn form(State(page): State<Arc<Page>>) -> Response {
    ask(&page, StatusCode::OK, "")
}

async fn paste(State(page): State<Arc<Page>>, body: Result<Bytes, BytesRejection>) -> Response {
    let body = match body {
        Ok(body) => body,
        Err(refused) => {
            let problem = format!("not saved: {}", refused.body_text());
            return ask(&page, refused.status(), &problem);
        }
    };
    let key = url::form_urlencoded::parse(&body)
        .find(|(name, _)| name == "key")
        // A form sends every line break as CRLF.
        .map(|(_, key)| key.replace("\r\n", "\n"))
        .unwrap_or_default();
    let key = SecretBytes::new(key.into_bytes());
    let saving = Arc::clone(&page);
    let cause = match offload(move || saving.save(&key)).await {
        Ok(Ok(notice)) => {
            return reply(
                StatusCode::OK,
                &format!(
                    "<p>Saved{}. Nobody can read the key back here, and this link no longer works.</p>",
                    escape(&notice.to_string())
                ),
            );
        }
        Ok(Err(Refusal::Used)) => {
            return reply(
                StatusCode::GONE,
                "<p>Not saved: this link was already used.</p>",
            );
        }
        Ok(Err(Refusal::Expired)) => {
            return reply(
                StatusCode::GONE,
                "<p>Not saved: this link has expired. Ask for a new one.</p>",
            );
        }
        Ok(Err(Refusal::Slot(refused @ SecretSlotError::Unusable { .. }))) => {
            let problem = refused.to_string();
            return ask(&page, StatusCode::UNPROCESSABLE_ENTITY, &problem);
        }
        Ok(Err(Refusal::Slot(failed))) => error_chain(&failed),
        Err(failed) => error_chain(&failed),
    };
    // The cause names a private path, so it goes to whoever runs the command and not to the page.
    eprintln!("dekopon-brokerd: {cause}; the link is still open");
    ask(
        &page,
        StatusCode::INTERNAL_SERVER_ERROR,
        "not saved: the key could not be written. Tell whoever sent you this link, then try again.",
    )
}

fn ask(page: &Page, status: StatusCode, problem: &str) -> Response {
    let [wanted, logins, recipients, problem] = [
        page.slot.wanted(),
        &page.slot.logins(),
        &page.slot.recipients(),
        problem,
    ]
    .map(escape);
    reply(
        status,
        &format!(
            "<p>For <b>{logins}</b>, sent to <b>{recipients}</b>.</p>\
             <p role=alert>{problem}</p>\
             <form method=post><p><label for=key>{wanted}</label></p>\
             <p><textarea id=key name=key rows=6 cols=60 required autofocus autocomplete=off \
             autocapitalize=off spellcheck=false></textarea></p>\
             <p><button>Save</button></p></form>\
             <p>This link takes one key, once. Nobody can read it back here.</p>"
        ),
    )
}

fn reply(status: StatusCode, body: &str) -> Response {
    let headers = [
        ("cache-control", "no-store"),
        ("referrer-policy", "no-referrer"),
        ("x-robots-tag", "noindex"),
        (
            "content-security-policy",
            "default-src 'none'; form-action 'self'; frame-ancestors 'none'",
        ),
    ];
    let page = format!(
        "<!doctype html><html lang=en><meta charset=utf-8>\
         <meta name=viewport content=\"width=device-width\">\
         <title>Give dekopon a key</title><h1>Give dekopon a key</h1>{body}</html>"
    );
    (status, headers, Html(page)).into_response()
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
