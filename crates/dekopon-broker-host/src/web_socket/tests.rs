#[path = "../../tests/fixture/web_socket.rs"]
mod fixture;

use crate::{
    BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry, CommandRunOutcome, Streams,
    asset::AssetInputs,
};
use dekopon_http_host::web_socket::End;
use dekopon_test_support::provider_fixture;
use fixture::Peer;
use futures_util::{SinkExt as _, StreamExt as _};
use std::{os::unix::net::UnixStream, time::Duration};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::tungstenite::Message;

async fn exchange(peer: &Peer, inputs: AssetInputs, abandon: bool) -> End {
    let registry = BrokerProviderRegistry::load_with_options(
        [provider_fixture("socket-probe-provider.wasm")],
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            loopback_https_pin: Some(peer.pin.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let output = registry.providers[0]
        .invoke(
            None,
            &"socket-probe.exchange".parse().unwrap(),
            &serde_json::json!({"uri":peer.uri, "abandon":abandon}),
            &peer.constraints,
            None,
            Default::default(),
            None,
            inputs,
            None,
        )
        .await
        .unwrap();
    assert_eq!(output.http_calls.len(), 1);
    output.http_calls[0].web_socket.as_ref().unwrap().end
}

fn pipe() -> (std::os::fd::OwnedFd, tokio::net::UnixStream) {
    let (a, b) = UnixStream::pair().unwrap();
    b.set_nonblocking(true).unwrap();
    (a.into(), tokio::net::UnixStream::from_std(b).unwrap())
}

#[tokio::test]
async fn waiting_for_a_message_or_input_spends_no_provider_time() {
    let peer = Peer::bind().await;
    let (stdout, _output) = pipe();
    let inputs = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout,
        }),
        ..Default::default()
    };
    let server = async {
        let mut socket = peer.accept().await;
        assert_eq!(
            socket.next().await.unwrap().unwrap(),
            Message::text("hello")
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(12)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        socket.close(None).await.unwrap();
    };
    let (end, result) = tokio::join!(
        exchange(&peer, inputs, false),
        timeout(Duration::from_secs(30), server)
    );
    result.unwrap();
    assert_eq!(end, End::PeerClosed);
}

#[tokio::test]
async fn a_message_arriving_first_loses_no_input() {
    let peer = Peer::bind().await;
    let (stdout, mut output) = pipe();
    let (stdin, mut writer) = pipe();
    let inputs = AssetInputs {
        streams: Some(Streams {
            stdin: Some(stdin),
            stdout,
        }),
        ..Default::default()
    };
    let server = async {
        let mut socket = peer.accept().await;
        socket.send(Message::text("first")).await.unwrap();
        let mut received = [0; 14];
        output.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"echo.v1\nfirst\n");
        writer.write_all(b"input").await.unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap(),
            Message::binary(b"input".to_vec())
        );
        socket.close(None).await.unwrap();
    };
    let (end, result) = tokio::join!(
        exchange(&peer, inputs, false),
        timeout(Duration::from_secs(30), server)
    );
    result.unwrap();
    assert_eq!(end, End::PeerClosed);
}

#[tokio::test]
async fn an_open_stream_is_closed_before_assets_drain() {
    let peer = Peer::bind().await;
    let inputs = AssetInputs::default();
    let jobs = inputs.jobs.clone();
    let (release, held) = oneshot::channel();
    let (started, running) = oneshot::channel();
    let job = jobs.run(move || {
        started.send(()).unwrap();
        held.blocking_recv().unwrap();
        Ok(())
    });
    tokio::pin!(job);
    tokio::select! {
        _ = &mut job => panic!("job finished before release"),
        result = running => result.unwrap(),
    }
    let server = async {
        let mut socket = peer.accept().await;
        assert!(matches!(
            timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap(),
            None | Some(Err(_))
        ));
        release.send(()).unwrap();
        job.await.unwrap();
    };
    let (end, result) = tokio::join!(
        exchange(&peer, inputs, true),
        timeout(Duration::from_secs(30), server)
    );
    result.unwrap();
    assert_eq!(end, End::CallEnded);
}

#[tokio::test]
async fn a_component_built_with_the_previous_sdk_loads_and_runs() {
    let registry = BrokerProviderRegistry::load(
        [
            provider_fixture("gh-provider.wasm"),
            provider_fixture("follow-provider.wasm"),
        ],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    for manifest in registry.manifests() {
        let outcome = registry
            .run_command(&manifest.command_words[0], &["--help".into()], false)
            .await
            .unwrap();
        assert!(
            matches!(outcome,CommandRunOutcome::Rendered{stdout,status:0,..} if !stdout.is_empty())
        );
    }
}
