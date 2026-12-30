//! SlackGetThread self-tests: the whole thread unless asked to page,
//! then one page a call, in order, with Slack's cursor for the next.

use serde_json::json;

use weft::{fixture_spec, FakeRig, LiveRig, NodeTest, WeftResult};

use crate::slack_delete_message::SlackDeleteMessageNode;
use crate::slack_send_message::SlackSendMessageNode;

use super::SlackGetThreadNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("with_no_page_size_it_reads_the_whole_thread_in_order", whole),
        NodeTest::fake("a_whole_thread_heavier_than_a_wire_fails_saying_how_to_page", heavy_whole),
        NodeTest::fake("a_page_token_without_a_page_size_is_refused", token_alone),
        NodeTest::fake("a_rate_limit_names_slacks_limit_on_young_apps_and_the_way_out", rate_limited),
        NodeTest::fake("a_call_reads_one_page_and_hands_out_the_next_cursor", pages),
        NodeTest::fake("a_page_heavier_than_a_wire_is_read_again_smaller", heavy_page),
        NodeTest::live("one_real_thread_read_then_delete", "slack", live_thread).with_fixture(
            fixture_spec(
                "SLACK_CHANNEL_ID",
                "Channel id",
                "The channel the test posts in; invite the connected bot to it first.",
            ),
        ),
    ]
}

/// Post a parent and a threaded reply into the fixture channel, read
/// the thread back, then delete both posts: self-cleaning.
async fn live_thread(rig: LiveRig) -> WeftResult<()> {
    let channel = rig.fixture("SLACK_CHANNEL_ID")?;
    let account = || rig.access("slack");
    let parent = rig
        .run(
            &SlackSendMessageNode,
            json!({
                "account": account(),
                "channel": channel,
                "text": "weft node test: thread parent",
            }),
        )
        .await
        .ok()?;
    let parent_ts = parent.output("ts")?.as_str().expect("parent ts").to_string();
    let reply = rig
        .run(
            &SlackSendMessageNode,
            json!({
                "account": account(),
                "channel": channel,
                "text": "weft node test: thread reply",
                "threadTs": parent_ts,
            }),
        )
        .await
        .ok()?;
    let reply_ts = reply.output("ts")?.as_str().expect("reply ts").to_string();
    let thread = rig
        .run(
            &SlackGetThreadNode,
            json!({ "account": account(), "channel": channel, "ts": parent_ts }),
        )
        .await
        .ok()?;
    // Harvest, then DELETE both messages, then assert: the deletes are
    // the cleanup and must not be skipped by a failing assertion.
    let count = thread.output("count")?.as_f64().expect("message count");
    for ts in [reply_ts, parent_ts] {
        rig.run(
            &SlackDeleteMessageNode,
            json!({ "account": account(), "channel": channel, "ts": ts }),
        )
        .await
        .ok()?;
    }
    assert!(count >= 2.0, "the parent and its reply are in the thread, got {count}");
    Ok(())
}

const REPLIES: &str = "/api/conversations.replies?channel=C1&ts=1.0&limit=2";
/// What a read of the whole thread asks: Slack's pages of 200.
const WHOLE: &str = "/api/conversations.replies?channel=C1&ts=1.0&limit=200";

/// A program that sets neither `pageSize` nor `pageToken` gets every
/// message, across Slack's pages, and is told there is nothing more.
async fn whole(rig: FakeRig) -> WeftResult<()> {
    rig.respond(
        "GET",
        WHOLE,
        json!({
            "ok": true,
            "messages": [{ "ts": "1.0", "text": "parent" }, { "ts": "1.1", "text": "first" }],
            "response_metadata": { "next_cursor": "cur2" },
        }),
    );
    rig.respond("GET", &format!("{WHOLE}&cursor=cur2"), json!({ "ok": true, "messages": [{ "ts": "1.2", "text": "second" }] }));
    let outcome = rig
        .run(&SlackGetThreadNode, json!({ "account": rig.access("slack"), "channel": "C1", "ts": "1.0" }))
        .await
        .ok()?;
    assert_eq!(outcome.outputs["count"], json!(3.0));
    assert_eq!(outcome.outputs["messages"][0]["text"], json!("parent"), "parent first");
    assert_eq!(outcome.outputs["messages"][2]["text"], json!("second"));
    assert_eq!(outcome.outputs["hasMore"], json!(false));
    assert_eq!(outcome.outputs["nextPageToken"], json!(""));
    Ok(())
}

/// A whole thread that does not fit a wire is never handed out in
/// part: the node fails, and says how to read it a page at a time.
async fn heavy_whole(rig: FakeRig) -> WeftResult<()> {
    let messages: Vec<_> = (0..3).map(|i| json!({ "ts": format!("1.{i}"), "text": "n".repeat(40 * 1024) })).collect();
    rig.respond("GET", WHOLE, json!({ "ok": true, "messages": messages, "response_metadata": { "next_cursor": "cur2" } }));
    let err = rig
        .run(&SlackGetThreadNode, json!({ "account": rig.access("slack"), "channel": "C1", "ts": "1.0" }))
        .await
        .failure()?;
    assert!(err.contains("at most 100 KB") && err.contains("set `pageSize`") && err.contains("`nextPageToken`"), "{err}");
    assert_eq!(rig.requests().len(), 1, "it stops reading once the thread is too heavy");
    Ok(())
}

/// An app Slack holds to 15 messages a page and one request a minute
/// meets a 429 at the second page of a whole read: the failure says
/// that limit in plain words, and how to read the thread anyway.
async fn rate_limited(rig: FakeRig) -> WeftResult<()> {
    rig.respond(
        "GET",
        WHOLE,
        json!({ "ok": true, "messages": [{ "ts": "1.0", "text": "parent" }], "response_metadata": { "next_cursor": "cur2" } }),
    );
    rig.respond_status("GET", &format!("{WHOLE}&cursor=cur2"), 429, json!({ "ok": false, "error": "ratelimited" }));
    let err = rig
        .run(&SlackGetThreadNode, json!({ "account": rig.access("slack"), "channel": "C1", "ts": "1.0" }))
        .await
        .failure()?;
    for said in ["15 messages a page", "one request a minute", "`pageSize`", "`nextPageToken`", "not under that limit"] {
        assert!(err.contains(said), "missing '{said}': {err}");
    }
    assert_eq!(rig.requests().len(), 2, "the refused page is not asked for again");
    Ok(())
}

/// A cursor with no page size is a miswired paged read: refused before
/// Slack is asked anything.
async fn token_alone(rig: FakeRig) -> WeftResult<()> {
    let err = rig
        .run(
            &SlackGetThreadNode,
            json!({ "account": rig.access("slack"), "channel": "C1", "ts": "1.0", "pageToken": "cur2" }),
        )
        .await
        .failure()?;
    assert!(err.contains("set `pageSize`"), "{err}");
    assert!(rig.requests().is_empty(), "nothing was asked of Slack");
    Ok(())
}

/// Each call reads one page of the thread, and the next one is read
/// with the cursor Slack handed out for it: a thread of any length is
/// reachable, a page at a time.
async fn pages(rig: FakeRig) -> WeftResult<()> {
    rig.respond(
        "GET",
        REPLIES,
        json!({
            "ok": true,
            "messages": [{ "ts": "1.0", "text": "parent" }, { "ts": "1.1", "text": "first" }],
            "response_metadata": { "next_cursor": "cur2" },
        }),
    );
    rig.respond(
        "GET",
        &format!("{REPLIES}&cursor=cur2"),
        json!({ "ok": true, "messages": [{ "ts": "1.2", "text": "second" }] }),
    );
    let page = |token: &str| {
        rig.run(
            &SlackGetThreadNode,
            json!({ "account": rig.access("slack"), "channel": "C1", "ts": "1.0", "pageSize": 2, "pageToken": token }),
        )
    };
    let first = page("").await.ok()?;
    assert_eq!(first.outputs["count"], json!(2.0));
    assert_eq!(first.outputs["messages"][0]["text"], json!("parent"), "parent first");
    assert_eq!(first.outputs["nextPageToken"], json!("cur2"));
    assert_eq!(first.outputs["hasMore"], json!(true), "Slack said there is more");
    assert_eq!(rig.requests().len(), 1, "one call reads one page, never the next one too");
    let second = page("cur2").await.ok()?;
    assert_eq!(second.outputs["messages"], json!([{ "ts": "1.2", "text": "second" }]));
    assert_eq!(second.outputs["nextPageToken"], json!(""));
    assert_eq!(second.outputs["hasMore"], json!(false));
    Ok(())
}

/// Three messages of 40 KB weigh more than a wire: the page is asked for
/// again, half of what it held, and what goes on is that answer with its
/// own cursor. Nothing is skipped.
async fn heavy_page(rig: FakeRig) -> WeftResult<()> {
    let messages: Vec<_> = (0..3).map(|i| json!({ "ts": format!("1.{i}"), "text": "n".repeat(40 * 1024) })).collect();
    let page = |limit: usize| format!("/api/conversations.replies?channel=C1&ts=1.0&limit={limit}");
    let answer = |n: usize, next: &str| json!({ "ok": true, "messages": messages[..n], "response_metadata": { "next_cursor": next } });
    rig.respond("GET", &page(3), answer(3, "cur4"));
    rig.respond("GET", &page(1), answer(1, "cur2"));
    let outcome = rig
        .run(
            &SlackGetThreadNode,
            json!({ "account": rig.access("slack"), "channel": "C1", "ts": "1.0", "pageSize": 3 }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["messages"], json!(messages[..1]));
    assert_eq!(outcome.outputs["nextPageToken"], json!("cur2"));
    Ok(())
}
