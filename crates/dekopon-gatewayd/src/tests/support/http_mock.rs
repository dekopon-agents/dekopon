use crate::tests::*;

pub(crate) struct HttpMock {
    pub(crate) base: String,
    pub(crate) calls: Arc<Mutex<Vec<(String, String)>>>,
    headers: Arc<Mutex<Vec<String>>>,
}

impl HttpMock {
    pub(crate) fn calls(&self) -> Vec<(String, String)> {
        self.calls.lock().clone()
    }

    pub(crate) fn headers(&self) -> Vec<String> {
        self.headers.lock().clone()
    }
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "a mock that cannot finish writing its canned response leaves the transport under \
              test without one, which is what the calling test already asserts on"
)]
pub(crate) fn serve_http<R>(respond: R) -> String
where
    R: Fn(&str, &str, &str) -> Vec<u8> + Send + Sync + 'static,
{
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("mock endpoint binds");
    let address = listener.local_addr().expect("mock endpoint address");
    listener
        .set_nonblocking(true)
        .expect("mock endpoint is pollable");
    let listener = tokio::net::TcpListener::from_std(listener).expect("mock endpoint adopts");
    tokio::spawn(async move {
        let respond = Arc::new(respond);
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let respond = Arc::clone(&respond);
            tokio::spawn(async move {
                let mut stream = stream;
                let Some((path, headers, body)) = read_http_request_parts(&mut stream).await else {
                    return;
                };
                let response = respond(&path, &headers, &body);
                use tokio::io::AsyncWriteExt as _;
                let _ = stream.write_all(&response).await;
                let _ = stream.flush().await;
            });
        }
    });
    format!("http://{address}")
}

pub(crate) fn spawn_http_mock<H>(handler: H) -> HttpMock
where
    H: Fn(&str, &str) -> Value + Send + Sync + 'static,
{
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let headers = Arc::new(Mutex::new(Vec::new()));
    let recorded_headers = Arc::clone(&headers);
    let base = serve_http(move |path, request_headers, body| {
        recorded.lock().push((path.to_owned(), body.to_owned()));
        recorded_headers.lock().push(request_headers.to_owned());
        let encoded = serde_json::to_vec(&handler(path, body)).expect("mock response serializes");
        let mut response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            encoded.len()
        )
        .into_bytes();
        response.extend_from_slice(&encoded);
        response
    });
    HttpMock {
        base,
        calls,
        headers,
    }
}

pub(crate) struct RawHttpMock {
    pub(crate) base: String,
    pub(crate) calls: Arc<Mutex<Vec<(String, String)>>>,
}

impl RawHttpMock {
    pub(crate) fn calls(&self) -> Vec<(String, String)> {
        self.calls.lock().clone()
    }
}

pub(crate) fn spawn_raw_http_mock<H>(handler: H) -> RawHttpMock
where
    H: Fn(&str) -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
{
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let base = serve_http(move |path, headers, _body| {
        recorded.lock().push((path.to_owned(), headers.to_owned()));
        let (status, content_type, body) = handler(path);
        let reason = if status == 200 { "OK" } else { "Not Found" };
        let mut response = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(&body);
        response
    });
    RawHttpMock { base, calls }
}

pub(crate) async fn read_http_request_parts(
    stream: &mut tokio::net::TcpStream,
) -> Option<(String, String, String)> {
    use tokio::io::AsyncReadExt as _;
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 1024];
    let header_end = loop {
        let count = stream.read(&mut buffer).await.ok()?;
        if count == 0 {
            return None;
        }
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8(bytes[..header_end].to_vec()).ok()?;
    let path = headers
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .to_owned();
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while bytes.len() - header_end < content_length {
        let count = stream.read(&mut buffer).await.ok()?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    let body = String::from_utf8_lossy(&bytes[header_end..]).into_owned();
    Some((path, headers, body))
}
