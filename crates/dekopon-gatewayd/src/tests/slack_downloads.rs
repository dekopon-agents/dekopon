use super::*;

fn spawn_redirecting_http_mock<H>(handler: H) -> RawHttpMock
where
    H: Fn(&str) -> (u16, Vec<(String, String)>, Vec<u8>) + Send + Sync + 'static,
{
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let base = serve_http(move |path, headers, _body| {
        recorded.lock().push((path.to_owned(), headers.to_owned()));
        let (status, extra, body) = handler(path);
        let reason = match status {
            200 => "OK",
            302 => "Found",
            _ => "Not Found",
        };
        let mut head = format!("HTTP/1.1 {status} {reason}\r\n");
        for (name, value) in extra {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str(&format!(
            "Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        ));
        let mut response = head.into_bytes();
        response.extend_from_slice(&body);
        response
    });
    RawHttpMock { base, calls }
}

#[test]
fn a_download_url_away_from_slack_is_not_followed() {
    use crate::transport::slack::is_slack_file_url;

    // The transport's credential client refuses redirects globally, but every hop this code follows
    // by hand must check the real host itself, since a prefix comparison would accept a lookalike
    // domain.
    assert!(is_slack_file_url(
        "https://files.slack.com/f/F0123/shot.png",
        config::SLACK_ENDPOINT
    ));
    assert!(is_slack_file_url(
        "https://scientist.slack.com/files-pri/T0123-F0123/shot.png",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_file_url(
        "https://files.slack.com.evil.test/f/F0123/shot.png",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_file_url(
        "https://evil.test/?x=files.slack.com",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_file_url(
        "https://files.slack.com@evil.test/f/F0123",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_file_url(
        "http://files.slack.com/f/F0123",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_file_url(
        "https://files.slack.com:8443/f/F0123",
        config::SLACK_ENDPOINT
    ));
    assert!(is_slack_file_url(
        "http://127.0.0.1:9000/files/shot.png",
        "http://127.0.0.1:9000"
    ));
    assert!(!is_slack_file_url(
        "http://127.0.0.1:9001/files/shot.png",
        "http://127.0.0.1:9000"
    ));
    assert!(!is_slack_file_url(
        "https://files.slack.com/f/F0123/shot.png",
        "http://127.0.0.1:9000"
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_download_sends_the_bot_token_to_no_other_host() {
    let elsewhere = spawn_raw_http_mock(|_| (200, "image/png", b"foreign bytes".to_vec()));
    let foreign = format!("{}/f/F0123/shot.png", elsewhere.base);
    let offsite = foreign.clone();
    let base = Arc::new(Mutex::new(String::new()));
    let response_base = Arc::clone(&base);
    let files = spawn_redirecting_http_mock(move |path| match path {
        "/f/F0123/shot.png" => (200, Vec::new(), b"slack bytes".to_vec()),
        "/f/F0123/redirect.png" => (
            302,
            vec![(
                "location".to_owned(),
                format!("{}/f/F0123/shot.png", response_base.lock()),
            )],
            Vec::new(),
        ),
        "/f/F0123/offsite.png" => (
            302,
            vec![("location".to_owned(), offsite.clone())],
            Vec::new(),
        ),
        other => panic!("unexpected Slack file call: {other}"),
    });
    *base.lock() = files.base.clone();
    let transport = slack(&files.base);
    let fetcher = transport
        .asset_fetcher()
        .expect("Slack fetches its own attachments");
    let source = |url: String| AssetSourceRef::Slack {
        file_id: "F0123".to_owned(),
        url,
    };

    let direct = fetcher
        .fetch(&source(format!("{}/f/F0123/shot.png", files.base)), 1024)
        .await
        .expect("the file host answers the first request");
    assert_eq!(direct, b"slack bytes");
    assert!(matches!(
        fetcher
            .fetch(&source(format!("{}/f/F0123/shot.png", files.base)), 10)
            .await,
        Err(TransportError::AssetTooLarge {
            size: 11,
            limit: 10
        })
    ));
    let redirected = fetcher
        .fetch(
            &source(format!("{}/f/F0123/redirect.png", files.base)),
            1024,
        )
        .await
        .expect("the one hop to another path on the file host is followed");
    assert_eq!(redirected, b"slack bytes");
    let served = files.calls().len();

    fetcher
        .fetch(&source(foreign), 1024)
        .await
        .expect_err("a first URL on a foreign host is refused");
    fetcher
        .fetch(&source(format!("{}/f/F0123/offsite.png", files.base)), 1024)
        .await
        .expect_err("a redirect to a foreign host is refused");
    fetcher
        .fetch(
            &source(format!(
                "http://user:pass@{}/f/F0123/shot.png",
                files
                    .base
                    .strip_prefix("http://")
                    .expect("a loopback mock base")
            )),
            1024,
        )
        .await
        .expect_err("userinfo in the authority is refused");

    assert!(
        elsewhere.calls().is_empty(),
        "no request reached the foreign host, so no bearer token left the process"
    );
    assert_eq!(
        files.calls().len(),
        served + 1,
        "only the refused redirect's own request was made"
    );
    assert!(
        files.calls()[0]
            .1
            .to_ascii_lowercase()
            .contains("authorization: bearer xoxb-test-bot-token"),
        "the file host does receive the token: {:?}",
        files.calls()[0].1
    );
}
