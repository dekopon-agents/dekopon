use std::{
    io::IoSlice,
    mem::MaybeUninit,
    os::fd::{AsFd as _, OwnedFd},
};

use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
use tokio::{io::Interest, net::UnixStream};

use crate::{
    AssetEncoding, AssetRow, BrokerRequest, DescriptorStream, FrameLimits, MAX_ASSET_DESCRIPTORS,
    MAX_DESCRIPTORS_PER_FRAME, NewAsset, ProtocolError, RequestEnvelope, ResponseEnvelope,
    StreamDescriptors, Streams, validate_response_descriptors,
};

fn files(count: usize) -> Vec<std::fs::File> {
    (0..count)
        .map(|_| std::fs::File::open("/dev/null").expect("open fixture"))
        .collect()
}

async fn raw_frame(stream: &UnixStream, bytes: &[u8], files: &[std::fs::File]) {
    let descriptors: Vec<_> = files.iter().map(|file| file.as_fd()).collect();
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(200))];
    loop {
        stream.writable().await.expect("writable fixture");
        let mut ancillary = SendAncillaryBuffer::new(&mut space);
        assert!(ancillary.push(SendAncillaryMessage::ScmRights(&descriptors)));
        match stream.try_io(Interest::WRITABLE, || {
            sendmsg(
                stream,
                &[IoSlice::new(bytes)],
                &mut ancillary,
                SendFlags::empty(),
            )
            .map_err(std::io::Error::from)
        }) {
            Ok(count) => {
                assert_eq!(count, bytes.len());
                return;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("fixture sendmsg: {error}"),
        }
    }
}

#[tokio::test]
async fn invoke_round_trips_five_close_on_exec_descriptors() {
    let (writer, reader) = UnixStream::pair().expect("socket pair");
    let mut writer = DescriptorStream::new(writer);
    let mut reader = DescriptorStream::new(reader);
    let directory = tempfile::tempdir().expect("fixture directory");
    let files: Vec<_> = (0..MAX_DESCRIPTORS_PER_FRAME)
        .map(|index| {
            let path = directory.path().join(index.to_string());
            std::fs::write(&path, index.to_string()).expect("fixture bytes");
            std::fs::File::open(path).expect("read-only fixture")
        })
        .collect();
    let descriptors: Vec<_> = files.iter().map(|file| file.as_fd()).collect();
    let request = RequestEnvelope::invoke(None, super::invocation(), vec![], 4, None);
    writer
        .write_frame(&request, &descriptors, FrameLimits::default())
        .await
        .expect("write frame");
    let (actual, received): (RequestEnvelope, Vec<OwnedFd>) = reader
        .read_frame(FrameLimits::default())
        .await
        .expect("read frame");
    assert_eq!(actual, request);
    assert_eq!(received.len(), MAX_DESCRIPTORS_PER_FRAME);
    for (index, descriptor) in received.into_iter().enumerate() {
        assert!(
            rustix::io::fcntl_getfd(&descriptor)
                .expect("descriptor flags")
                .contains(rustix::io::FdFlags::CLOEXEC)
        );
        let file = std::fs::File::from(descriptor);
        let mut bytes = [0];
        std::os::unix::fs::FileExt::read_exact_at(&file, &mut bytes, 0).expect("positional read");
        assert_eq!(&bytes, index.to_string().as_bytes());
        assert!(std::os::unix::fs::FileExt::write_at(&file, b"x", 0).is_err());
    }
}

fn inode(descriptor: &impl std::os::fd::AsFd) -> u64 {
    rustix::fs::fstat(descriptor).expect("fstat fixture").st_ino as u64
}

#[tokio::test]
async fn five_assets_and_both_stream_ends_share_one_frame_and_split_apart() {
    let (writer, reader) = UnixStream::pair().expect("socket pair");
    let mut writer = DescriptorStream::new(writer);
    let mut reader = DescriptorStream::new(reader);
    let assets = files(MAX_ASSET_DESCRIPTORS);
    let (stdin, _stdin_peer) = std::os::unix::net::UnixStream::pair().expect("stdin pair");
    let (stdout, _stdout_peer) = std::os::unix::net::UnixStream::pair().expect("stdout pair");
    let streams = StreamDescriptors { stdin: true };
    let descriptors: Vec<_> = assets
        .iter()
        .map(|file| file.as_fd())
        .chain([stdin.as_fd(), stdout.as_fd()])
        .collect();
    assert_eq!(descriptors.len(), MAX_ASSET_DESCRIPTORS + streams.count());
    let request = RequestEnvelope::invoke(None, super::invocation(), vec![], 0, Some(streams));
    writer
        .write_frame(&request, &descriptors, FrameLimits::default())
        .await
        .expect("write frame");
    let (actual, mut received): (RequestEnvelope, Vec<OwnedFd>) = reader
        .read_frame(FrameLimits::default())
        .await
        .expect("read frame");
    assert_eq!(actual, request);
    let BrokerRequest::Invoke {
        streams: Some(shape),
        ..
    } = actual.request
    else {
        panic!("the stream shape travels with the invoke");
    };
    let split = Streams::split_from(&mut received, shape).expect("stream ends split off");
    assert_eq!(received.len(), MAX_ASSET_DESCRIPTORS);
    assert_eq!(inode(&split.stdin.expect("stdin end")), inode(&stdin));
    assert_eq!(inode(&split.stdout), inode(&stdout));
    assert_eq!(inode(&received[0]), inode(&assets[0]));
}

#[test]
fn stream_split_refuses_a_sixth_asset_and_a_missing_end() {
    let owned = |count| -> Vec<OwnedFd> { files(count).into_iter().map(OwnedFd::from).collect() };
    let mut six = owned(MAX_ASSET_DESCRIPTORS + 1 + 2);
    assert!(matches!(
        Streams::split_from(&mut six, StreamDescriptors { stdin: true }),
        Err(ProtocolError::TooManyDescriptors)
    ));
    let mut one = owned(1);
    assert!(matches!(
        Streams::split_from(&mut one, StreamDescriptors { stdin: true }),
        Err(ProtocolError::MissingStreamDescriptors)
    ));
    let mut none = owned(0);
    assert!(matches!(
        Streams::split_from(&mut none, StreamDescriptors { stdin: false }),
        Err(ProtocolError::MissingStreamDescriptors)
    ));
}

fn run_descriptor_test(child: &str, name: &str) {
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", name])
        .env(child, "1")
        .output()
        .expect("isolated descriptor count test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success()
            && stdout.trim_end().lines().next_back().is_some_and(|line| {
                line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; ")
            }),
        "expected one passing child test ({})\nstdout:\n{stdout}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn sixteen_descriptors_are_refused_and_every_one_is_closed() {
    #[cfg(target_os = "linux")]
    {
        const CHILD: &str = "DEKOPON_SIXTEEN_DESCRIPTORS_CHILD";
        if std::env::var_os(CHILD).is_none() {
            run_descriptor_test(
                CHILD,
                "tests::asset_descriptors::sixteen_descriptors_are_refused_and_every_one_is_closed",
            );
            return;
        }
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            let (writer, reader) = UnixStream::pair().expect("socket pair");
            let mut reader = DescriptorStream::new(reader);
            let files = files(16);
            #[cfg(target_os = "linux")]
            let count = || {
                std::fs::read_dir("/proc/self/fd")
                    .expect("fd directory")
                    .count()
            };
            #[cfg(target_os = "linux")]
            let before = count();
            raw_frame(&writer, &[0, 0, 0, 2, b'{', b'}'], &files).await;
            assert!(matches!(
                reader
                    .read_frame::<serde_json::Value>(FrameLimits::default())
                    .await,
                Err(ProtocolError::TooManyDescriptors)
            ));
            #[cfg(target_os = "linux")]
            assert_eq!(count(), before);
        });
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn two_hundred_descriptors_arrive_untruncated_on_linux() {
    let (writer, reader) = UnixStream::pair().expect("socket pair");
    let mut reader = DescriptorStream::new(reader);
    reader.descriptor_limit = 200;
    let files = files(200);
    raw_frame(&writer, &[0, 0, 0, 2, b'{', b'}'], &files).await;
    let (value, received) = reader
        .read_frame::<serde_json::Value>(FrameLimits::default())
        .await
        .expect("all descriptors arrive without CTRUNC");
    assert_eq!(value, serde_json::json!({}));
    assert_eq!(received.len(), 200);
}

#[test]
fn a_truncated_descriptor_receive_is_refused_and_leaves_none_open() {
    const CHILD: &str = "DEKOPON_TRUNCATED_DESCRIPTORS_CHILD";
    if std::env::var_os(CHILD).is_none() {
        run_descriptor_test(
            CHILD,
            "tests::asset_descriptors::a_truncated_descriptor_receive_is_refused_and_leaves_none_open",
        );
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            use std::{collections::BTreeSet, os::unix::fs::MetadataExt as _};

            let (writer, reader) = UnixStream::pair().expect("socket pair");
            let mut reader = DescriptorStream::new(reader);
            reader.receive_capacity = 2;
            let directory = tempfile::tempdir().expect("fixture directory");
            let files: Vec<_> = (0..MAX_DESCRIPTORS_PER_FRAME)
                .map(|index| {
                    std::fs::File::create(directory.path().join(index.to_string()))
                        .expect("distinct fixture")
                })
                .collect();
            let sent: Vec<_> = files.iter().map(inode).collect();
            raw_frame(&writer, &[0, 0, 0, 2, b'{', b'}'], &files).await;
            drop(files);
            assert!(matches!(
                reader
                    .read_frame::<serde_json::Value>(FrameLimits::default())
                    .await,
                Err(ProtocolError::DescriptorsTruncated)
            ));
            let open: BTreeSet<_> = std::fs::read_dir("/dev/fd")
                .expect("fd directory")
                .filter_map(|entry| std::fs::metadata(entry.ok()?.path()).ok())
                .map(|metadata| metadata.ino())
                .filter(|inode| sent.contains(inode))
                .collect();
            let delivered: BTreeSet<_> = reader.delivered_inodes.iter().copied().collect();
            let undelivered: BTreeSet<_> = sent
                .iter()
                .copied()
                .filter(|inode| !delivered.contains(inode))
                .collect();
            assert!(!delivered.is_empty() && !undelivered.is_empty());
            assert!(
                open.is_disjoint(&delivered),
                "delivered descriptors left open: delivered {delivered:?}, open {open:?}"
            );
            #[cfg(target_os = "macos")]
            assert_eq!(open, undelivered);
            #[cfg(target_os = "linux")]
            assert!(open.is_empty());
        });
}

#[tokio::test]
async fn too_many_outgoing_descriptors_are_refused_before_writing() {
    let (writer, _reader) = UnixStream::pair().expect("socket pair");
    let mut writer = DescriptorStream::new(writer);
    let files = files(MAX_DESCRIPTORS_PER_FRAME + 1);
    let descriptors: Vec<_> = files.iter().map(|file| file.as_fd()).collect();
    assert!(matches!(
        writer
            .write_frame(&(), &descriptors, FrameLimits::default())
            .await,
        Err(ProtocolError::TooManyDescriptors)
    ));
}

#[tokio::test]
async fn descriptor_cap_applies_across_all_reads_of_one_frame() {
    let (writer, reader) = UnixStream::pair().expect("socket pair");
    let mut reader = DescriptorStream::new(reader);
    let files = files(MAX_DESCRIPTORS_PER_FRAME / 2 + 1);
    raw_frame(&writer, &[0, 0, 0, 2], &files).await;
    raw_frame(&writer, b"{}", &files).await;
    assert!(matches!(
        reader
            .read_frame::<serde_json::Value>(FrameLimits::default())
            .await,
        Err(ProtocolError::TooManyDescriptors)
    ));
}

#[test]
fn sends_keep_numeric_ids_and_only_accept_checked_names() {
    use crate::AssetSend;
    use serde_json::json;
    let sends = vec![
        AssetSend::Unnamed(7),
        AssetSend::Named {
            id: 2,
            name: "days.txt".to_owned().try_into().unwrap(),
        },
    ];
    let reply = ResponseEnvelope::invocation(super::failed_with_detail(), vec![], vec![], sends);
    let mut wire = serde_json::to_value(&reply).unwrap();
    assert_eq!(
        wire["response"]["sent"],
        json!([7, {"id": 2, "name": "days.txt"}])
    );
    assert_eq!(
        serde_json::from_value::<ResponseEnvelope>(wire.clone()).unwrap(),
        reply
    );
    for invalid in [
        json!({"id": 2, "name": "a/b"}),
        json!({"id": 2, "name": "a", "extra": true}),
    ] {
        wire["response"]["sent"][1] = invalid;
        assert!(serde_json::from_value::<ResponseEnvelope>(wire.clone()).is_err());
    }
}

#[test]
fn asset_metadata_is_strict_and_sends_remaining_is_camel_case() {
    let request = RequestEnvelope::invoke(None, super::invocation(), vec![], 4, None);
    let value = serde_json::to_value(request).expect("request JSON");
    assert_eq!(value["request"]["sendsRemaining"], 4);
    let mut row = serde_json::json!({
        "id": 1, "contentType": "image/png", "encoding": "identity",
        "bytes": 0, "origin": "chat", "sent": false
    });
    serde_json::from_value::<AssetRow>(row.clone()).expect("typed row");
    row["authority"] = true.into();
    assert!(serde_json::from_value::<AssetRow>(row).is_err());
    let mut output = serde_json::json!({
        "descriptor": 0, "contentType": "image/png", "encoding": "base64",
        "bytes": 0, "sha256": "0".repeat(64)
    });
    serde_json::from_value::<NewAsset>(output.clone()).expect("typed output");
    output["authority"] = true.into();
    assert!(serde_json::from_value::<NewAsset>(output).is_err());
}

#[test]
fn asset_row_roundtrip_distinguishes_unknown_zero_and_known_length() {
    for bytes in [None, Some(0), Some(1234)] {
        let row = AssetRow {
            id: 1,
            content_type: "image/jpeg".into(),
            encoding: AssetEncoding::Identity,
            bytes,
            origin: "chat".into(),
            sent: false,
            derived: None,
        };
        let json = serde_json::to_value(&row).unwrap();
        assert_eq!(json["bytes"], serde_json::to_value(bytes).unwrap());
        assert_eq!(serde_json::from_value::<AssetRow>(json).unwrap(), row);
    }
}

#[test]
fn typed_rows_and_response_indexes_are_exact() {
    let row = AssetRow {
        id: 1,
        content_type: "image/png".into(),
        encoding: AssetEncoding::Identity,
        bytes: Some(0),
        origin: "chat".into(),
        sent: false,
        derived: None,
    };
    let request = RequestEnvelope::invoke(
        None,
        super::invocation(),
        vec![row; MAX_ASSET_DESCRIPTORS + 1],
        4,
        None,
    );
    assert!(matches!(
        request.request.validate(),
        Err(ProtocolError::TooManyAssetRows)
    ));
    let asset = NewAsset {
        descriptor: 0,
        content_type: "image/png".into(),
        encoding: AssetEncoding::Identity,
        bytes: 0,
        sha256: "0".repeat(64),
        derivation: None,
    };
    let response = ResponseEnvelope::invocation(
        super::failed_with_detail(),
        vec![asset.clone()],
        vec![],
        vec![],
    );
    validate_response_descriptors(&response.response, 1).expect("exact descriptor index");
    for count in [0, 2] {
        assert!(matches!(
            validate_response_descriptors(&response.response, count),
            Err(ProtocolError::DescriptorIndex)
        ));
    }
    let response = ResponseEnvelope::invocation(
        super::failed_with_detail(),
        vec![asset.clone(), asset.clone()],
        vec![],
        vec![],
    );
    assert!(matches!(
        validate_response_descriptors(&response.response, 2),
        Err(ProtocolError::DescriptorIndex)
    ));
    let mut wrong = asset;
    wrong.descriptor = 1;
    let response =
        ResponseEnvelope::invocation(super::failed_with_detail(), vec![wrong], vec![], vec![]);
    assert!(matches!(
        validate_response_descriptors(&response.response, 1),
        Err(ProtocolError::DescriptorIndex)
    ));
    let response =
        ResponseEnvelope::capabilities(vec![], vec![], std::collections::BTreeMap::new());
    assert!(matches!(
        validate_response_descriptors(&response.response, 1),
        Err(ProtocolError::UnexpectedDescriptors)
    ));
}

#[test]
fn a_workspace_lease_requires_exactly_one_descriptor() {
    let mut reply =
        ResponseEnvelope::capabilities(vec![], vec![], std::collections::BTreeMap::new());
    validate_response_descriptors(&reply.response, 0).unwrap();
    let crate::BrokerResponse::Capabilities {
        workspace_lease, ..
    } = &mut reply.response
    else {
        panic!("expected capabilities");
    };
    *workspace_lease = true;
    validate_response_descriptors(&reply.response, 1).unwrap();
    for count in [0, 2] {
        assert!(matches!(
            validate_response_descriptors(&reply.response, count),
            Err(ProtocolError::UnexpectedDescriptors)
        ));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn rejected_frames_close_every_received_descriptor() {
    const CHILD: &str = "DEKOPON_DESCRIPTOR_COUNT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        run_descriptor_test(
            CHILD,
            "tests::asset_descriptors::rejected_frames_close_every_received_descriptor",
        );
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            let (writer, reader) = UnixStream::pair().expect("socket pair");
            let mut reader = DescriptorStream::new(reader);
            let files = files(5);
            let count = || {
                std::fs::read_dir("/proc/self/fd")
                    .expect("fd directory")
                    .count()
            };
            let before = count();
            raw_frame(&writer, &[0, 0, 0, 1, b'!'], &files).await;
            assert!(matches!(
                reader
                    .read_frame::<RequestEnvelope>(FrameLimits::default())
                    .await,
                Err(ProtocolError::Deserialize { .. })
            ));
            assert_eq!(count(), before);
            raw_frame(&writer, &[0, 0, 0, 0], &files).await;
            assert!(matches!(
                reader
                    .read_frame::<RequestEnvelope>(FrameLimits::default())
                    .await,
                Err(ProtocolError::EmptyFrame)
            ));
            assert_eq!(count(), before);
            raw_frame(&writer, &u32::MAX.to_be_bytes(), &files).await;
            assert!(matches!(
                reader
                    .read_frame::<RequestEnvelope>(FrameLimits::default())
                    .await,
                Err(ProtocolError::FrameTooLarge { .. })
            ));
            assert_eq!(count(), before);
            raw_frame(&writer, &[0, 0, 0, 2], &self::files(16)).await;
            assert!(matches!(
                reader
                    .read_frame::<RequestEnvelope>(FrameLimits::default())
                    .await,
                Err(ProtocolError::TooManyDescriptors)
            ));
            assert_eq!(count(), before);
            let response =
                ResponseEnvelope::capabilities(vec![], vec![], std::collections::BTreeMap::new());
            let mut writer = DescriptorStream::new(writer);
            let descriptors: Vec<_> = files.iter().map(|file| file.as_fd()).collect();
            writer
                .write_frame(&response, &descriptors, FrameLimits::default())
                .await
                .expect("write frame");
            let (response, received): (ResponseEnvelope, _) = reader
                .read_frame(FrameLimits::default())
                .await
                .expect("typed frame");
            assert!(matches!(
                validate_response_descriptors(&response.response, received.len()),
                Err(ProtocolError::UnexpectedDescriptors)
            ));
            drop(received);
            assert_eq!(count(), before);
        });
}
