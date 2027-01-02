use super::*;
use crate::transport::{MAX_INBOUND_TEXT_BYTES, bound_inbound};

fn asset(id: u64, name: &str, mime: &str, size: Option<u64>) -> AssetRef {
    AssetRef {
        id,
        name: name.into(),
        mime: mime.into(),
        size,
        source: Some(AssetSourceRef::Slack {
            file_id: "F-private".into(),
            url: "https://files.slack.com/private/bearer-source".into(),
        }),
        arrived: SystemTime::UNIX_EPOCH,
        encoding: AssetEncoding::Identity,
        decoded_size: None,
        sent: false,
    }
}

fn inventory(count: u64) -> Registered {
    Registered {
        inventory: (1..=count)
            .map(|id| asset(id, &format!("file-{id}.png"), "image/png", Some(1024)))
            .collect(),
        arrived: vec![count],
        ..Registered::empty()
    }
}

#[test]
fn a_forty_attachment_conversation_lists_all_forty() {
    let note = reference_note(
        &inventory(40),
        NativeInputs::ALL,
        TextReader::AssetCat,
        MAX_INBOUND_TEXT_BYTES,
    );
    assert_eq!(
        (note.listed, note.omitted, note.bytes),
        (40, 0, note.text.len())
    );
    for id in 1..=40 {
        assert!(note.text.contains(&format!("chat-asset:{id} —")));
    }
}

#[test]
fn a_note_that_would_cross_the_inbound_limit_omits_the_oldest_and_keeps_the_new_arrival() {
    let text = "x".repeat(15 * 1024);
    let note = reference_note(
        &inventory(200),
        NativeInputs::ALL,
        TextReader::AssetCat,
        MAX_INBOUND_TEXT_BYTES - text.len() - 2,
    );
    assert_eq!((note.listed, note.omitted), (15, 185));
    let prompt = format!("{text}\n\n{}", note.text);
    assert_eq!(bound_inbound(&prompt), prompt);
    assert!(
        note.text
            .contains("chat-asset:200 — file-200.png (image/png, 1 KB) — attached to this message")
    );
    assert!(note.text.contains(&format!(
        "{} older files, chat-asset:1 to chat-asset:{},",
        note.omitted, note.omitted
    )));
    assert!(
        note.text
            .lines()
            .nth(1)
            .is_some_and(|line| line.contains("older files"))
    );
    let listed = note
        .text
        .lines()
        .filter_map(|line| line.trim().strip_prefix("chat-asset:"))
        .map(|line| line.split(' ').next().unwrap().parse::<usize>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(listed, ((note.omitted + 1)..=200).collect::<Vec<_>>());
}

#[test]
fn the_files_of_one_message_are_listed_in_the_order_they_were_sent() {
    let registered = Registered {
        inventory: ["open.png", "closed.png", "half.png"]
            .into_iter()
            .zip(1..)
            .map(|(name, id)| asset(id, name, "image/png", Some(12 * 1024)))
            .collect(),
        arrived: vec![1, 2, 3],
        ..Registered::empty()
    };
    let note = reference_note(
        &registered,
        NativeInputs::ALL,
        TextReader::AssetCat,
        MAX_INBOUND_TEXT_BYTES,
    );
    assert_eq!(
        note.text,
        "[gateway: files in this conversation\n  chat-asset:1 — open.png (image/png, 12 KB) — attached to this message\n  chat-asset:2 — closed.png (image/png, 12 KB) — attached to this message\n  chat-asset:3 — half.png (image/png, 12 KB) — attached to this message\n  Call fetch_chat_asset with the number to look at an image or document.]"
    );
}

#[test]
fn a_note_without_room_for_its_header_lists_the_newest_arrivals_in_order() {
    let mut registered = inventory(200);
    registered.arrived = vec![198, 199, 200];
    let line = |id: usize| NoteLine::Shown.render(&registered.inventory[id - 1], true);
    let omission = "\n  198 older files, chat-asset:1 to chat-asset:198, are not listed for space.";
    let expected = format!("{omission}{}{}", line(199), line(200));
    let note = reference_note(
        &registered,
        NativeInputs::ALL,
        TextReader::AssetCat,
        expected.len(),
    );
    assert_eq!(note.text, expected);
    assert_eq!(
        (note.listed, note.omitted, note.bytes),
        (2, 198, expected.len())
    );
}

#[test]
fn the_file_list_offers_commands_only_within_the_uploads_transfer_limit() {
    let telegram = |id: u64, size| AssetRef {
        source: Some(AssetSourceRef::Telegram {
            file_id: id.to_string(),
        }),
        ..asset(id, "clip.mp4", "video/mp4", size)
    };
    let mib = 1024 * 1024;
    let registered = Registered {
        inventory: vec![
            telegram(1, Some(8 * mib)),
            telegram(2, None),
            asset(3, "clip.mp4", "video/mp4", Some(9 * mib)),
            asset(4, "photo.png", "image/png", Some(15 * mib)),
            asset(5, "over.pdf", "application/pdf", Some(100 * mib + 1)),
            asset(6, "page.pdf", "application/pdf", Some(1024)),
        ],
        arrived: vec![6],
        ..Registered::empty()
    };
    let note = reference_note(
        &registered,
        NativeInputs::ALL,
        TextReader::AssetCat,
        MAX_INBOUND_TEXT_BYTES,
    );
    assert_eq!(
        note.text,
        format!(
            "{NOTE_HEADER}\
             \n  chat-asset:1 — clip.mp4 (video/mp4, 8.0 MB) — not readable here; a command can take it as chat-asset:1\
             \n  chat-asset:2 — clip.mp4 (video/mp4, size unknown) — not readable here; a command can take it as chat-asset:2\
             \n  chat-asset:3 — clip.mp4 (video/mp4, 9.0 MB) — not readable here; a command can take it as chat-asset:3\
             \n  chat-asset:4 — photo.png (image/png, 15.0 MB) — too large to look at (over 8.0 MB); a command can take it as chat-asset:4\
             \n  chat-asset:5 — over.pdf (application/pdf, 104857601 bytes) — exceeds the 104857600-byte transfer limit. Ask for a smaller upload or an extract.\
             \n  chat-asset:6 — page.pdf (application/pdf, 1 KB) — attached to this message{NOTE_FOOTER}]"
        )
    );
}

#[test]
fn only_listed_files_the_model_can_open_get_a_fetch_hint() {
    let mut clip = asset(2, "clip.ogg", "audio/ogg", Some(9 * 1024 * 1024));
    clip.source = Some(AssetSourceRef::Generated {
        capability: "audio.edit".into(),
        invocation: "clip".into(),
        derivation: None,
    });
    let registered = Registered {
        inventory: vec![asset(1, "small.png", "image/png", Some(1024)), clip],
        arrived: vec![],
        ..Registered::empty()
    };
    let ogg = [AudioFormat::Ogg].into_iter().collect();
    let inputs = NativeInputs {
        audio: ogg,
        ..NativeInputs::ALL
    };
    let note =
        |inputs, budget| reference_note(&registered, inputs, TextReader::Absent, budget).text;
    let large = "\n  chat-asset:2 — clip.ogg (audio/ogg, 9.0 MB) — too large to hear (over 8.0 MB); a command can take it as chat-asset:2";
    assert_eq!(
        note(inputs, MAX_INBOUND_TEXT_BYTES),
        format!(
            "{NOTE_HEADER}\n  chat-asset:1 — small.png (image/png, 1 KB){large}{NOTE_FOOTER_AUDIO}]"
        )
    );
    let short = format!(
        "{NOTE_HEADER}\n  1 older files, chat-asset:1 to chat-asset:1, are not listed for space.{large}]"
    );
    assert_eq!(note(inputs, short.len()), short);
    let listener = NativeInputs {
        listener: ogg,
        ..NativeInputs::ALL
    };
    assert_eq!(note(listener, short.len()), short);
    let wav = NativeInputs {
        audio: [AudioFormat::Wav].into_iter().collect(),
        ..NativeInputs::ALL
    };
    assert!(
        note(wav, MAX_INBOUND_TEXT_BYTES).contains("this agent's model hears wav audio, not ogg")
    );
}

#[test]
fn audio_advice_distinguishes_the_model_limit_from_the_transfer_limit() {
    let limit = MAX_MODEL_MEDIA_BYTES;
    let clip = |id, size| asset(id, "clip.ogg", "audio/ogg", Some(size));
    let registered = Registered {
        inventory: vec![
            clip(1, 1024),
            clip(2, limit + 1),
            AssetRef {
                source: Some(AssetSourceRef::Telegram {
                    file_id: "clip".into(),
                }),
                ..clip(3, limit + 1)
            },
            AssetRef {
                source: Some(AssetSourceRef::WhatsApp {
                    media_id: "clip".into(),
                    mime: "audio/ogg".into(),
                }),
                ..clip(4, limit + 1)
            },
        ],
        arrived: vec![],
        ..Registered::empty()
    };
    let inputs = NativeInputs {
        audio: [AudioFormat::Ogg].into_iter().collect(),
        ..NativeInputs::ALL
    };
    let note = reference_note(
        &registered,
        inputs,
        TextReader::Absent,
        MAX_INBOUND_TEXT_BYTES,
    );
    let refusal =
        "exceeds the 8388608-byte transfer limit. Ask for a smaller upload or an extract.";
    assert_eq!(
        note.text,
        format!(
            "{NOTE_HEADER}\
             \n  chat-asset:1 — clip.ogg (audio/ogg, 1 KB)\
             \n  chat-asset:2 — clip.ogg (audio/ogg, 8.0 MB) — too large to hear (over 8.0 MB); a command can take it as chat-asset:2\
             \n  chat-asset:3 — clip.ogg (audio/ogg, 8388609 bytes) — {refusal}\
             \n  chat-asset:4 — clip.ogg (audio/ogg, 8388609 bytes) — {refusal}{NOTE_FOOTER_AUDIO}]"
        )
    );
}

#[test]
fn a_file_the_chat_gave_no_type_is_offered_to_the_viewer_and_to_commands() {
    let file = asset(1, "notes.txt", "application/octet-stream", Some(7168));
    for reader in [TextReader::AssetCat, TextReader::Absent] {
        assert_eq!(
            NoteLine::for_asset(&file, NativeInputs::ALL, reader).render(&file, true),
            "\n  chat-asset:1 — notes.txt (application/octet-stream, 7 KB) — the chat did not say what type this is; fetch_chat_asset opens it if it is text, an image or a document, and a command can take it as chat-asset:1 — attached to this message"
        );
    }
}

#[test]
fn the_cat_predicate_matches_the_provider_asset_cat_and_its_label_limits() {
    let long_svg = format!(
        "image/svg+xml; x={}",
        "a".repeat(256 - "image/svg+xml; x=".len())
    );
    assert_eq!(long_svg.len(), 256);
    for (mime, expected) in [
        ("text/x-python", true),
        ("text/yaml", true),
        ("application/ld+json", true),
        ("Text/Plain; charset=utf-8", true),
        ("application/yaml", false),
        ("image/svg+xml", true),
        ("image/svg+xml; charset=utf-8", true),
        ("image/svg+xml-extra", false),
        ("image/svg", false),
        ("image/png", false),
        ("image/heic", false),
        ("image/svg+xml; x=*", false),
        ("text/plain; x=*", false),
        ("text/plain; x=\u{7f}", false),
        ("text/plain; x=\u{e9}", false),
        (long_svg.as_str(), false),
        ("application/xml", true),
        ("application/javascript", true),
        ("application/x-www-form-urlencoded", true),
        ("application/soap+xml", true),
        ("invalid", false),
    ] {
        assert_eq!(cat_reads(mime), expected, "{mime}");
    }
    assert_eq!(
        NoteLine::for_asset(
            &asset(1, "plain.txt", "text/plain", None),
            NativeInputs::ALL,
            TextReader::AssetCat
        ),
        NoteLine::Shown
    );
    assert_eq!(
        NoteLine::for_asset(
            &asset(1, "plain.txt", "Text/Plain; charset=utf-8", None),
            NativeInputs::ALL,
            TextReader::AssetCat
        ),
        NoteLine::Cat
    );
}

#[test]
fn an_svg_is_read_with_asset_cat_only_when_the_leg_holds_it_and_the_label_is_in_limits() {
    let svg = |label: &str| Registered {
        inventory: vec![asset(2, "dekopon-diagram.svg", label, Some(19 * 1024))],
        arrived: vec![2],
        ..Registered::empty()
    };
    let line = |label: &str, reader| {
        reference_note(
            &svg(label),
            NativeInputs::ALL,
            reader,
            MAX_INBOUND_TEXT_BYTES,
        )
        .text
    };
    for label in [
        "image/svg+xml",
        "image/svg+xml; charset=utf-8",
        "text/x-python",
    ] {
        assert!(line(label, TextReader::AssetCat).contains(&format!(
            "chat-asset:2 — dekopon-diagram.svg ({label}, 19 KB) — read with `asset cat chat-asset:2` — attached to this message"
        )));
        assert!(line(label, TextReader::Absent).contains(&format!(
            "chat-asset:2 — dekopon-diagram.svg ({label}, 19 KB) — not readable here; a command can take it as chat-asset:2 — attached to this message"
        )));
    }
    let long = format!(
        "image/svg+xml; x={}",
        "a".repeat(256 - "image/svg+xml; x=".len())
    );
    for label in [
        "image/svg+xml; x=*",
        long.as_str(),
        "image/svg+xml-extra",
        "image/heic",
    ] {
        let text = line(label, TextReader::AssetCat);
        assert!(
            text.contains("not readable here; a command can take it as chat-asset:2"),
            "{text}"
        );
        assert!(!text.contains("asset cat"), "{text}");
    }
}

#[test]
fn the_whole_note_uses_the_frozen_line_templates() {
    let mut hidden = asset(5, "report.pdf", "application/pdf", None);
    hidden.source = None;
    let lines = [
        (
            NoteLine::Shown,
            asset(6, "chart.png", "image/png", Some(88 * 1024)),
            true,
        ),
        (NoteLine::Refused(Unreadable::Invisible), hidden, false),
        (
            NoteLine::Refused(Unreadable::Unsupported),
            asset(4, "recording.mov", "video/quicktime", Some(43307008)),
            false,
        ),
        (
            NoteLine::Refused(Unreadable::ImagesOff),
            asset(3, "photo.jpg", "image/jpeg", Some(1259000)),
            false,
        ),
        (
            NoteLine::Cat,
            asset(2, "notes.py", "text/x-python", Some(3072)),
            false,
        ),
        (
            NoteLine::Shown,
            asset(1, "screenshot.png", "image/png", Some(214 * 1024)),
            false,
        ),
    ];
    let mut text = NOTE_HEADER.to_owned();
    for (kind, asset, arrived) in lines {
        text.push_str(&kind.render(&asset, arrived));
    }
    text.push_str(NOTE_FOOTER);
    text.push(']');
    assert_eq!(
        text,
        "[gateway: files in this conversation\n  chat-asset:6 — chart.png (image/png, 88 KB) — attached to this message\n  report.pdf (application/pdf, size unknown) — the gateway cannot see this file at all\n  chat-asset:4 — recording.mov (video/quicktime, 41.3 MB) — not readable here; a command can take it as chat-asset:4\n  chat-asset:3 — photo.jpg (image/jpeg, 1.2 MB) — this agent's model cannot be shown images\n  chat-asset:2 — notes.py (text/x-python, 3 KB) — read with `asset cat chat-asset:2`\n  chat-asset:1 — screenshot.png (image/png, 214 KB)\n  Call fetch_chat_asset with the number to look at an image or document.]"
    );
}

#[test]
fn a_short_note_counts_omitted_unavailable_files_without_promising_access() {
    let store = retention_tests::store(1024);
    let access = retention_tests::access("restored");
    let mut files = inventory(2).inventory;
    files.push(asset(3, "photo.heic", "image/heic", Some(1024)));
    for file in &mut files {
        file.source = Some(AssetSourceRef::Generated {
            capability: "image.edit".into(),
            invocation: file.id.to_string(),
            derivation: None,
        });
    }
    store.restore(&access, files, 4, Instant::now());
    let registered = store.assets_for_access(&access, Vec::new(), Instant::now());
    let expected = format!(
        "{NOTE_HEADER}\n  2 older files, chat-asset:1 to chat-asset:2, are not listed for space.\n  chat-asset:3 — photo.heic — unavailable]"
    );
    let note = reference_note(
        &registered,
        NativeInputs::ALL,
        TextReader::Absent,
        expected.len(),
    );
    assert_eq!(note.text, expected);
    assert_eq!(
        (note.listed, note.omitted, note.bytes),
        (1, 2, expected.len())
    );
}

#[test]
fn a_tiny_note_shrinks_before_it_drops() {
    let registered = inventory(200);
    let line = NoteLine::Shown.render(&registered.inventory[199], true);
    let omission = "\n  199 older files, chat-asset:1 to chat-asset:199, are not listed for space.";
    let budget = line.len() + omission.len();
    let note = reference_note(&registered, NativeInputs::ALL, TextReader::AssetCat, budget);
    assert_eq!(note.text, format!("{omission}{line}"));
    assert_eq!((note.listed, note.omitted), (1, 199));
    let dropped = reference_note(&registered, NativeInputs::ALL, TextReader::AssetCat, 1);
    assert_eq!(
        (
            dropped.text.as_str(),
            dropped.listed,
            dropped.omitted,
            dropped.bytes
        ),
        ("", 0, 200, 0)
    );
}
