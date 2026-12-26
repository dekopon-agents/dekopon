use crate::{ErrorCode, bounded_message, map_reqwest_error};

#[test]
fn client_builder_failures_are_setup_failures_not_protocol_failures() {
    let error = reqwest::Client::new()
        .get("not an absolute url")
        .build()
        .expect_err("the builder rejects a non-absolute URL");
    assert!(error.is_builder());
    assert_eq!(map_reqwest_error(error).code, ErrorCode::Internal);
}

#[test]
fn bounds_and_sanitizes_error_messages() {
    let message = bounded_message(&format!("line one\n{}", "x".repeat(400)));
    assert!(message.len() <= 256);
    assert!(!message.contains('\n'));
}
