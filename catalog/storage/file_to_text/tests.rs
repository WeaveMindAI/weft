//! FileToText self-tests: a text file comes out as its text, one too big
//! a part at a time with nothing lost between two parts; a picture, and
//! bytes that are not text, are refused naming the file.

use serde_json::json;

use weft::storage::{wire_weight, MAX_WIRE_VALUE_BYTES};
use weft::{FakeRig, NodeTest, WeftResult, WeftType};

use super::{Checked, FileToTextNode, Named, Part};

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("reads_a_text_file", reads),
        NodeTest::fake("a_big_file_comes_out_part_by_part_whole", part_by_part),
        NodeTest::fake("keep_end_sends_the_last_part", keep_end),
        NodeTest::fake("the_edges_of_a_file", edges),
        NodeTest::fake("text_declared_file_holds_the_rest_of_the_file", declared_file),
        NodeTest::fake("a_text_copied_a_piece_at_a_time_keeps_its_characters", pieces),
        NodeTest::fake("a_character_cut_by_a_part_is_left_out_of_it", cut_characters),
        NodeTest::fake("refuses_a_picture", refuses_media),
        NodeTest::fake("refuses_bytes_that_are_not_text", refuses_binary),
    ]
}

async fn reads(rig: FakeRig) -> WeftResult<()> {
    let file = rig.store_file("notes.md", "text/markdown", "# héllo\n".as_bytes().to_vec());
    let outcome = rig.run(&FileToTextNode, json!({ "file": file })).await.ok()?;
    assert_eq!(outcome.output("text")?, &json!("# héllo\n"));
    assert_eq!(outcome.output("hasMore")?, &json!(false));
    assert!(!outcome.outputs.contains_key("nextByte"), "the end has no next part");
    Ok(())
}

/// About 300 KB of characters of one to four bytes and of newlines, which
/// JSON writes as two: every part fits a wire and none splits a character.
fn long_text() -> String {
    (0..25_000).map(|n| format!("é{n}\n\u{1F4E7}日")).collect()
}

async fn part_by_part(rig: FakeRig) -> WeftResult<()> {
    let text = long_text();
    let file = rig.store_file("log.txt", "text/plain", text.clone().into_bytes());
    rig.wire_output("nextByte");
    let (mut read, mut at, mut parts) = (String::new(), json!(0), 0);
    loop {
        let outcome = rig.run(&FileToTextNode, json!({ "file": file, "startByte": at })).await.ok()?;
        let part = outcome.output("text")?;
        assert!(wire_weight(part) <= MAX_WIRE_VALUE_BYTES);
        read.push_str(part.as_str().expect("text"));
        parts += 1;
        let next = outcome.outputs.get("nextByte").cloned();
        assert_eq!(outcome.output("hasMore")?, &json!(next.is_some()));
        match next {
            Some(next) => at = next,
            None => break,
        }
    }
    assert!(read == text, "the parts put together are the file");
    assert!(parts > 2, "{parts}");
    Ok(())
}

async fn keep_end(rig: FakeRig) -> WeftResult<()> {
    let text = long_text();
    let file = rig.store_file("log.txt", "text/plain", text.clone().into_bytes());
    let outcome = rig.run(&FileToTextNode, json!({ "file": file, "keep": "end" })).await.ok()?;
    let part = outcome.output("text")?.as_str().expect("text");
    assert!(text.ends_with(part) && part.len() > 80_000, "{}", part.len());
    assert!(wire_weight(part) <= MAX_WIRE_VALUE_BYTES);
    assert_eq!(outcome.output("hasMore")?, &json!(false));
    // Nothing before `startByte` is read, whichever end is kept.
    let short = rig.store_file("short.txt", "text/plain", b"one two".to_vec());
    let outcome = rig.run(&FileToTextNode, json!({ "file": short, "startByte": 4, "keep": "end" })).await.ok()?;
    assert_eq!(outcome.output("text")?, &json!("two"));
    Ok(())
}

async fn edges(rig: FakeRig) -> WeftResult<()> {
    let empty = rig.store_file("empty.txt", "text/plain", Vec::new());
    let outcome = rig.run(&FileToTextNode, json!({ "file": empty })).await.ok()?;
    assert_eq!((outcome.output("text")?, outcome.output("hasMore")?), (&json!(""), &json!(false)));
    let file = rig.store_file("abc.txt", "text/plain", b"abc".to_vec());
    let outcome = rig.run(&FileToTextNode, json!({ "file": file, "startByte": 3 })).await.ok()?;
    assert_eq!(outcome.output("text")?, &json!(""), "starting at the end reads nothing");
    let err = rig.run(&FileToTextNode, json!({ "file": file, "startByte": 4 })).await.failure()?;
    assert!(err.contains("`startByte` is 4, and 'abc.txt' holds 3 bytes"), "{err}");
    // Exactly what a wire carries, then one character more.
    let full = "x".repeat(MAX_WIRE_VALUE_BYTES - 2);
    for (more, has_more) in [("", false), ("y", true)] {
        let file = rig.store_file("full.txt", "text/plain", format!("{full}{more}").into_bytes());
        let outcome = rig.run(&FileToTextNode, json!({ "file": file })).await.ok()?;
        assert_eq!(outcome.output("text")?, &json!(full));
        assert_eq!(outcome.output("hasMore")?, &json!(has_more));
    }
    Ok(())
}

async fn declared_file(rig: FakeRig) -> WeftResult<()> {
    let text = long_text();
    let file = rig.store_file("log.txt", "text/plain", text.clone().into_bytes());
    rig.output_type("text", WeftType::file());
    let outcome = rig.run(&FileToTextNode, json!({ "file": file, "startByte": 2 })).await.ok()?;
    let stored = weft::StoredFile::from_value(outcome.output("text")?)?;
    assert_eq!(&rig.stored_bytes(&stored.key)?[..], &text.as_bytes()[2..]);
    assert_eq!((stored.filename.as_str(), stored.mime_type.as_str()), ("log.txt", "text/plain"));
    assert_eq!(outcome.output("hasMore")?, &json!(false));
    // From the file's very end, and what is not text is refused the same.
    let done = rig.run(&FileToTextNode, json!({ "file": file, "startByte": text.len() })).await.ok()?;
    let nothing = weft::StoredFile::from_value(done.output("text")?)?;
    assert!(rig.stored_bytes(&nothing.key)?.is_empty());
    let nul = rig.store_file("data.bin", "application/octet-stream", vec![b'a', b'b', 0, b'c']);
    let err = rig.run(&FileToTextNode, json!({ "file": nul })).await.failure()?;
    assert!(err.contains("'data.bin'") && err.contains("NUL byte at 2"), "{err}");
    Ok(())
}

/// Read a piece at a time: a character split between two pieces is whole,
/// one that began before the read is left out, and a file ending inside a
/// character is no text.
async fn pieces(_rig: FakeRig) -> WeftResult<()> {
    let read = async |from: u64, pieces: &[&[u8]]| {
        let rest: Vec<_> = pieces.iter().map(|piece| Ok(bytes::Bytes::copy_from_slice(piece))).collect();
        let mut checked = Checked {
            rest: Box::pin(futures::stream::iter(rest)),
            filename: "f".into(),
            mime_type: "text/plain".into(),
            held: Vec::new(),
            at: from,
            inside: if from == 0 { 0 } else { 3 },
        };
        let mut read = Vec::new();
        while let Some(piece) = checked.next().await? {
            assert!(std::str::from_utf8(&piece).is_ok(), "whole characters: {piece:?}");
            read.extend_from_slice(&piece);
        }
        WeftResult::Ok(String::from_utf8(read).expect("text"))
    };
    let text = "a日b\u{1F4E7}".as_bytes();
    let one_by_one: Vec<&[u8]> = text.chunks(1).collect();
    assert_eq!(read(0, &one_by_one).await?, "a日b\u{1F4E7}");
    assert_eq!(read(2, &one_by_one[2..]).await?, "b\u{1F4E7}");
    for (from, broken) in [(0, &text[..3]), (0, &text[2..]), (5, &[b'b', 0x97][..])] {
        assert!(read(from, &[broken]).await.is_err(), "{from} {broken:?}");
    }
    Ok(())
}

async fn cut_characters(_rig: FakeRig) -> WeftResult<()> {
    let name = Named { filename: "f", mime_type: "text/plain" };
    let bytes = "a日b".as_bytes();
    assert_eq!(name.part_of(&bytes[2..], 2, false)?, Part { text: "b", at: 4, goes_on: false });
    assert_eq!(name.part_of(&bytes[..3], 0, true)?, Part { text: "a", at: 0, goes_on: true });
    // The same half character at the file's very end, or at its start, is
    // no text.
    assert!(name.part_of(&bytes[..3], 0, false).is_err());
    assert!(name.part_of(&bytes[2..], 0, false).is_err());
    Ok(())
}

async fn refuses_media(rig: FakeRig) -> WeftResult<()> {
    let file = rig.store_file("cat.png", "image/png", b"PNG".to_vec());
    let err = rig.run(&FileToTextNode, json!({ "file": file })).await.failure()?;
    assert!(err.contains("'cat.png' is an image (image/png), not text"), "{err}");
    Ok(())
}

async fn refuses_binary(rig: FakeRig) -> WeftResult<()> {
    let invalid = rig.store_file("blob.bin", "application/octet-stream", vec![b'a', 0xff, 0xfe]);
    let err = rig.run(&FileToTextNode, json!({ "file": invalid })).await.failure()?;
    assert!(err.contains("'blob.bin'") && err.contains("byte 1 is not UTF-8"), "{err}");
    let nul = rig.store_file("data.bin", "application/octet-stream", vec![b'a', b'b', 0, b'c']);
    let err = rig.run(&FileToTextNode, json!({ "file": nul, "startByte": 1 })).await.failure()?;
    assert!(err.contains("NUL byte at 2"), "where it is in the file: {err}");
    Ok(())
}
