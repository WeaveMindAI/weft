//! SlackGetThread: read a thread's messages, in order (parent first,
//! as Slack returns it). With neither `pageSize` nor `pageToken` set it
//! reads the whole thread, and fails when that is more than the 100 KB
//! a wire carries, saying how to page. With `pageSize` set, one call
//! reads one `conversations.replies` page and hands out Slack's own
//! cursor for the next, the way the Google list nodes page.

use async_trait::async_trait;
use serde_json::Value;

use weft::node::NodeOutput;
use weft::reqwest_middleware::ClientWithMiddleware;
use weft::{Access, RunContext, Node, NodeManifest, WeftError, WeftResult};

use super::api;

#[derive(NodeManifest)]
pub struct SlackGetThreadNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for SlackGetThreadNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let access: Access = ctx.inputs.get("account")?;
        let channel: String = ctx.inputs.get("channel")?;
        let ts: String = ctx.inputs.get("ts")?;
        let page_size: Option<u64> = ctx.inputs.opt("pageSize")?;
        let page_token = ctx.inputs.opt::<String>("pageToken")?.filter(|t| !t.is_empty());
        let client = ctx.client(&access).await?;

        let (messages, next) = match (page_size, page_token) {
            (None, None) => (whole_thread(&ctx, &client, channel, ts).await.map_err(say_the_limit)?, None),
            (None, Some(_)) => weft::node_bail!(
                "`pageToken` reads the next page of a paged read: set `pageSize` to what its first page used"
            ),
            (Some(size), token) => one_page(&ctx, &client, channel, ts, size, token).await.map_err(say_the_limit)?,
        };
        let count = messages.len() as f64;
        ctx.pulse_downstream(
            NodeOutput::new()
                .set("messages", Value::Array(messages))
                .set("count", count)
                .set("hasMore", next.is_some())
                .set("nextPageToken", next.unwrap_or_default()),
        )
        .await
    }
}

/// How to read a thread too long for one value.
const PAGE_IT: &str = "set `pageSize` and read it a page at a time, wiring `nextPageToken` into the next call's `pageToken` while `hasMore` is true";

/// What Slack's rate limit most often means for this read, and the way out.
const HELD_APP: &str = "Slack says this app is asking too often. An app that is not in Slack's Marketplace, created or \
    installed after May 29, 2025, is limited to 15 messages a page and one request a minute, so it cannot read a \
    thread of more than 15 messages in one call. Set `pageSize` to 15 or less and read one page a minute, wiring \
    `nextPageToken` into the next call's `pageToken`, or connect a Slack app that is not under that limit";

/// A failure that is Slack's rate limit (a 429, or its `ratelimited`
/// code), with what to do about it. The call is never sent again here:
/// the wait Slack asks for is a minute a page.
fn say_the_limit(err: WeftError) -> WeftError {
    err.reworded(|why| match why.contains("answered 429") || why.contains("ratelimited") {
        true => format!("{why}. {HELD_APP}"),
        false => why,
    })
}

/// Every message of the thread. Fails as soon as what it holds weighs
/// more than a wire, or past the shared paging cap: never a part of the
/// thread handed out as if it were the whole.
async fn whole_thread(ctx: &RunContext, client: &ClientWithMiddleware, channel: String, ts: String) -> WeftResult<Vec<Value>> {
    let mut messages: Vec<Value> = Vec::new();
    api::paged::<()>(
        client,
        "conversations.replies",
        &[("channel", channel), ("ts", ts)],
        "/messages",
        PAGE_IT,
        |page| {
            messages.extend(page.iter().cloned());
            match ctx.over_wire("messages", &messages) {
                Some(weight) => Err(weft::node_error(format!(
                    "call conversations.replies: the thread weighs more than {weight}; {PAGE_IT}, or declare \
                     `messages` `File` (`-> (messages: File)`) to get it whole as a stored file"
                ))),
                None => Ok(None),
            }
        },
    )
    .await?;
    Ok(messages)
}

/// One page of at most `size` messages, from `token` on (the start of
/// the thread without one), and Slack's cursor for the next.
async fn one_page(
    ctx: &RunContext,
    client: &ClientWithMiddleware,
    channel: String,
    ts: String,
    size: u64,
    token: Option<String>,
) -> WeftResult<(Vec<Value>, Option<String>)> {
    // A page too heavy for `messages` is asked for again, smaller, from the
    // same cursor: `limit` is only the most messages one answer holds, and
    // every answer says where the next one starts.
    let mut size = size;
    let (messages, answer) = loop {
        let mut query = vec![("channel", channel.clone()), ("ts", ts.clone()), ("limit", size.to_string())];
        query.extend(token.clone().map(|cursor| ("cursor", cursor)));
        let mut answer = api::get(client, "conversations.replies", &query).await?;
        let Some(Value::Array(messages)) = answer.get_mut("messages").map(Value::take) else {
            weft::node_bail!("call conversations.replies: the answer carries no messages array");
        };
        let Some(weight) = ctx.over_wire("messages", &messages) else { break (messages, answer) };
        let half = messages.len() as u64 / 2;
        if half == 0 || half >= size {
            weft::node_bail!(
                "call conversations.replies: a page of {} messages weighs {weight}; declare `messages` `File` \
                 (`-> (messages: File)`) to get it whole as a stored file",
                messages.len()
            );
        }
        size = half;
    };
    // Slack sends an empty cursor, or none, after the last page.
    let next = answer["response_metadata"]["next_cursor"].as_str().filter(|t| !t.is_empty()).map(str::to_string);
    Ok((messages, next))
}
