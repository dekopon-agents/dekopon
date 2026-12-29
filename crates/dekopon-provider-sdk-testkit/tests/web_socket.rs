#[path = "../../../examples/providers/socket-probe/src/lib.rs"]
mod probe;
use dekopon_provider_sdk::web_socket::{CloseFrame, Ended, Message, OpenError, Refusal, Step};
use dekopon_provider_sdk_testkit::{Harness, Native, SocketScript, conformance};
use probe::SocketProbe;
use serde_json::json;

const COMPONENT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/providers/socket-probe-provider.wasm"
);
const CALL: &str = "socket-probe.exchange";
const HOST: &str = "api.example";

#[test]
fn one_script_plays_the_same_to_native_code_and_a_component() {
    conformance::<SocketProbe>(COMPONENT).expect("probe imports match");
    let mut script = SocketScript::accept(
        HOST,
        Some("echo.v1"),
        [
            Step::Reply(|message| match message {
                Message::Text(text) => Message::Text(text.to_uppercase()),
                Message::Binary(bytes) => Message::Binary(bytes.clone()),
            }),
            Step::End(Ended::Peer(Some(CloseFrame {
                code: 4000,
                reason: "done".into(),
            }))),
        ],
    );
    let heard = script.record();
    let native = Native::<SocketProbe>::new().web_socket(script.clone());
    let output = native.call(
        CALL,
        &json!({"uri":format!("https://{HOST}/echo")}).to_string(),
    );
    assert_eq!(output.stdout, b"echo.v1\nHELLO\n4000 done\n");
    let run = Harness::<SocketProbe>::get(COMPONENT).web_socket(script);
    let uri = format!("{}/echo", run.origin().expect("TLS origin"));
    let component = run.call(CALL, json!({"uri":uri})).expect("component runs");
    assert_eq!(output.stdout, component.stdout);
    for _ in 0..2 {
        assert!(
            matches!(heard.try_recv().expect("sent message"), Message::Text(text) if text == "hello")
        );
    }
    assert!(heard.try_recv().is_err());
    assert_eq!(component.http_calls.len(), 1);
    let request = component.http_request.expect("opening request");
    assert_eq!(request.uri, uri);
    assert!(!request.headers.iter().any(|h| h.name == "authorization"));
    assert_eq!(
        component.http_calls[0]
            .web_socket
            .as_ref()
            .expect("socket accounting")
            .close_code,
        Some(4000)
    );
}

#[test]
fn a_send_told_to_receive_first_keeps_messages_in_order() {
    let script = SocketScript::accept(
        HOST,
        Some("echo.v1"),
        [
            Step::Say(Message::Text("one".into())),
            Step::Say(Message::Text("two".into())),
            Step::Hear,
            Step::End(Ended::Lost),
        ],
    );
    let output = Native::<SocketProbe>::new()
        .web_socket(script)
        .call(CALL, &json!({"uri":format!("https://{HOST}/")}).to_string());
    assert_eq!(output.stdout, b"echo.v1\none\ntwo\nEnded::Lost\n");
}

#[test]
fn a_scripted_refusal_reaches_both_guests() {
    let script = SocketScript::refuse(
        HOST,
        OpenError::Refused(Refusal {
            status: 403,
            body: b"no".to_vec(),
        }),
    );
    let native = Native::<SocketProbe>::new()
        .web_socket(script.clone())
        .call(CALL, &json!({"uri":format!("https://{HOST}/")}).to_string());
    let run = Harness::<SocketProbe>::get(COMPONENT).web_socket(script);
    let uri = format!("{}/", run.origin().expect("TLS origin"));
    let component = run.call(CALL, json!({"uri":uri})).expect("refused opening");
    assert_eq!(native.stdout, component.stdout);
    assert_eq!(component.http_calls[0].status, Some(403));
}
