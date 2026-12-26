use std::time::Duration;

use dekopon_capability::HttpConstraints;

use super::support::{address, grant};
use crate::{
    BufferedHttpClient, ErrorCode, HttpHostCeilings, PlaintextHostError, PlaintextHosts, Request,
    plaintext_permitted,
};

fn plaintext_hosts(entries: &[&str]) -> PlaintextHosts {
    PlaintextHosts::new(entries).expect("valid fixture host list")
}

#[test]
fn plaintext_reaches_loopback_with_an_empty_allow_list() {
    let empty = PlaintextHosts::default();
    assert!(empty.is_empty());
    assert!(plaintext_permitted(
        "http",
        "localhost",
        &[address("127.0.0.1", 8080)],
        &empty
    ));
    assert!(plaintext_permitted(
        "http",
        "::1",
        &[address("::1", 8080)],
        &empty
    ));
    assert!(!plaintext_permitted(
        "http",
        "rpi.lan",
        &[address("192.168.1.20", 5080)],
        &empty
    ));
}

#[test]
fn plaintext_reaches_a_listed_host_and_nothing_else() {
    let allowed = plaintext_hosts(&["rpi.lan", "openobserve.openobserve.svc"]);
    assert!(plaintext_permitted(
        "http",
        "rpi.lan",
        &[address("192.168.1.20", 5080)],
        &allowed
    ));
    assert!(plaintext_permitted(
        "http",
        "openobserve.openobserve.svc",
        &[address("10.43.7.9", 5080)],
        &allowed
    ));
    for refused in ["evil.rpi.lan", "rpi.lan.evil.test", "lan", "rpi"] {
        assert!(
            !plaintext_permitted("http", refused, &[address("192.168.1.20", 5080)], &allowed),
            "{refused} is not listed"
        );
    }
}

#[test]
fn listed_plaintext_hosts_match_case_insensitively() {
    let allowed = plaintext_hosts(&["RPi.LAN"]);
    assert!(plaintext_permitted(
        "http",
        "rpi.lan",
        &[address("192.168.1.20", 5080)],
        &allowed
    ));
    assert!(allowed.contains("RPI.LAN"));
    assert_eq!(allowed.iter().collect::<Vec<_>>(), vec!["rpi.lan"]);
}

#[test]
fn a_listed_host_does_not_relax_https_or_mixed_loopback_answers() {
    let allowed = plaintext_hosts(&["rpi.lan"]);
    assert!(plaintext_permitted(
        "https",
        "api.example.test",
        &[address("93.184.216.34", 443)],
        &allowed
    ));
    assert!(!plaintext_permitted(
        "http",
        "split.example.test",
        &[address("127.0.0.1", 80), address("93.184.216.34", 80)],
        &allowed
    ));
}

#[test]
fn plaintext_host_entries_must_be_bare_hostnames() {
    for (entry, expected) in [
        ("", PlaintextHostError::Empty),
        ("   ", PlaintextHostError::Empty),
        (
            "http://rpi.lan",
            PlaintextHostError::Scheme {
                entry: "http://rpi.lan".to_owned(),
            },
        ),
        (
            "rpi.lan/ingest",
            PlaintextHostError::Path {
                entry: "rpi.lan/ingest".to_owned(),
            },
        ),
        (
            "rpi.lan:5080",
            PlaintextHostError::Port {
                entry: "rpi.lan:5080".to_owned(),
            },
        ),
        (
            "::1",
            PlaintextHostError::Port {
                entry: "::1".to_owned(),
            },
        ),
        (
            "*.lan",
            PlaintextHostError::Wildcard {
                entry: "*.lan".to_owned(),
            },
        ),
        (
            "rpi lan",
            PlaintextHostError::InvalidHost {
                entry: "rpi lan".to_owned(),
            },
        ),
        (
            "user@rpi.lan",
            PlaintextHostError::InvalidHost {
                entry: "user@rpi.lan".to_owned(),
            },
        ),
        (
            ".rpi.lan",
            PlaintextHostError::InvalidHost {
                entry: ".rpi.lan".to_owned(),
            },
        ),
        (
            "rpi.lan.",
            PlaintextHostError::InvalidHost {
                entry: "rpi.lan.".to_owned(),
            },
        ),
    ] {
        let error = PlaintextHosts::new([entry]).expect_err("{entry} must be refused");
        assert_eq!(error, expected, "{entry}");
    }
    PlaintextHosts::new(["rpi.lan", "http://other.lan"])
        .expect_err("a single invalid entry must refuse the list");
    assert!(plaintext_hosts(&["  rpi.lan  "]).contains("rpi.lan"));
    assert!(plaintext_hosts(&["192.168.1.20"]).contains("192.168.1.20"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_listed_plaintext_host_still_needs_the_authorization_to_allow_it() {
    let ceilings = HttpHostCeilings {
        plaintext_hosts: plaintext_hosts(&["api.example.test"]),
        ..HttpHostCeilings::default()
    };
    let mut client = BufferedHttpClient::authorized(
        HttpConstraints {
            allow_plaintext_loopback: false,
            ..grant("api.example.test:80".to_owned(), "GET")
        },
        ceilings.clone(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "http://api.example.test/".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("a constraint set that forbids plaintext still forbids it");
    assert_eq!(error.code, ErrorCode::Denied);
    assert_eq!(error.message, "plaintext HTTP is not authorized");

    let mut client = BufferedHttpClient::authorized(
        grant("other.example.test:80".to_owned(), "GET"),
        ceilings,
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "http://api.example.test/".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("a listed host the grant does not name is still not a destination");
    assert_eq!(error.code, ErrorCode::Denied);
    assert_eq!(
        error.message,
        "api.example.test:80 isn't open to this command here. Open: other.example.test:80"
    );
}
