use std::time::Duration;

use dekopon_capability::{HttpConstraints, HttpConstraintsError};

use super::support::grant;
use crate::{BufferedHttpClient, ConfigurationError, HttpHostCeilings};

#[test]
fn rejects_zero_or_overbroad_configuration() {
    let error = BufferedHttpClient::disabled(
        HttpHostCeilings {
            max_headers: 0,
            ..HttpHostCeilings::default()
        },
        Duration::from_secs(1),
    )
    .expect_err("zero native ceiling must fail");
    assert_eq!(
        error,
        ConfigurationError::ZeroCeiling {
            field: "max_headers"
        }
    );

    let error = BufferedHttpClient::authorized(
        HttpConstraints {
            max_requests: 33,
            ..grant("api.example.test".to_owned(), "GET")
        },
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect_err("grant cannot exceed native ceiling");
    assert_eq!(error, ConfigurationError::GrantExceedsCeiling);

    let error = BufferedHttpClient::disabled(HttpHostCeilings::default(), Duration::MAX)
        .expect_err("unrepresentable runtime deadline must fail");
    assert_eq!(error, ConfigurationError::TimeoutOverflow);
}

#[test]
fn rejects_grant_entries_no_authority_can_match() {
    for host in [
        " api.example.test",
        "a/b",
        "",
        "*",
        "a.*.com",
        "*example.com",
        "*.example.com:8443",
        "*.example.com:443",
        "*.",
        "*..example.com",
        "*.example..com",
        "*.-example.com",
        "*.example.com.",
        "*.example.com/path",
        "*.*.example.com",
        "*.127.0.0.1",
        "*.example%2ecom",
        "*.user@example.com",
        "*.example.com#fragment",
    ] {
        let error = BufferedHttpClient::authorized(
            grant(host.to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect_err("an invalid host must not configure a client");
        assert_eq!(
            error,
            ConfigurationError::InvalidGrant {
                source: HttpConstraintsError::InvalidHosts {
                    hosts: vec![host.to_owned()]
                }
            }
        );
    }

    let error = BufferedHttpClient::authorized(
        grant("api.example.test".to_owned(), "GET POST"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect_err("an inexact method must not configure a client");
    assert_eq!(
        error,
        ConfigurationError::InvalidGrant {
            source: HttpConstraintsError::InvalidMethod {
                value: "GET POST".to_owned()
            }
        }
    );
}
