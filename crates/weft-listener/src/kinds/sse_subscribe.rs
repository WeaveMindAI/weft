//! Server-Sent Events handler. Opens a long-lived GET to the
//! configured URL with `Accept: text/event-stream`, parses SSE
//! message blocks per https://html.spec.whatwg.org/multipage/server-sent-events.html,
//! and hands every matching event to the fire sink
//! (`crate::fire_sink`). Reconnects with exponential backoff up to 60s on failures.


use anyhow::Result;
use futures_util::StreamExt;
use serde_json::Value;
use tokio::task::JoinHandle;
use tracing::{info, warn};
// `Duration` and backoff sleeps live in `super::event_source::Backoff`.
use weft_core::primitive::{SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::{Signal, SseSubscribe};

use weft_core::signal::listener_protocol::{ProcessOutcome, ProcessTarget};
use crate::registry::RegisteredSignal;

use super::event_source::Backoff;
use async_trait::async_trait;

use super::{BetweenFires, KindHandler, LiveCtx, SpawnCtx};
use weft_core::live::{LiveFeed, LiveItem};

pub struct SseSubscribeHandler;

#[async_trait]
impl KindHandler for SseSubscribeHandler {
    fn tag(&self) -> &'static str {
        SseSubscribe::TAG
    }

    fn between_fires(&self, _spec: &SignalSpec, _kind_state: &Value) -> Result<BetweenFires> {
        Ok(BetweenFires::Holds)
    }

    fn compute_routing(&self, _spec: &SignalSpec) -> Result<SignalRouting> {
        Ok(SignalRouting {
            surface: SignalSurface::Internal,
            auth: SignalAuth::None,
            auth_config: Value::Null,
        })
    }

    async fn spawn_task(
        &self,
        spec: &SignalSpec,
        _stored: super::RowState,
        ctx: SpawnCtx,
    ) -> Result<Option<JoinHandle<()>>> {
        let sse: SseSubscribe = serde_json::from_value(spec.config.clone())
            .map_err(|e| anyhow::anyhow!("malformed sse_subscribe spec: {e}"))?;
        Ok(Some(spawn_loop(sse.url, sse.event_name, spec.clone(), ctx)))
    }

    fn process_entry(
        &self,
        _sig: &RegisteredSignal,
        payload: Value,
    ) -> ProcessOutcome {
        // An SSE event (raised internally by spawn_loop via
        // `sink.fire`) routes to the entry trigger.
        ProcessOutcome {
            value: payload,
            target: ProcessTarget::Entry,
        }
    }

    /// Nothing calls in, so there is no address to show: the display
    /// is what this signal is listening to and whether the loop
    /// holding it is healthy right now.
    fn live(&self, ctx: &LiveCtx<'_>) -> LiveFeed {
        let sig = ctx.sig;
        let cfg = match super::config_for_display::<SseSubscribe>(sig, "Listening to") {
            Ok(cfg) => cfg,
            Err(feed) => return feed,
        };
        let mut items: Vec<LiveItem> =
            super::configured_url_item("Listening to", &cfg.url).into_iter().collect();
        items.push(LiveItem::text("Event", cfg.event_name));
        items.extend(super::serving_item(sig));
        LiveFeed::new(items)
    }

    fn render(&self, _token: &str, _sig: &RegisteredSignal) -> Result<Option<Value>> {
        Ok(None)
    }
}

/// One parsed SSE message. `event` defaults to "message" per spec
/// when no `event:` line is present. `data` is the concatenation of
/// every `data:` line in the block (with `\n` separators per spec),
/// trimmed of the trailing newline.
struct SseMessage {
    event: String,
    data: String,
}

/// Find the first SSE block boundary in `buf` as `(offset, len)`:
/// the byte offset where the delimiter starts and its length. Per the
/// WHATWG event-stream spec a block ends on ANY of `\r\n\r\n`, `\n\n`,
/// or `\r\r` (a CRLF-emitting server never produces `\n\n`, so a
/// `\n\n`-only scan would buffer forever and never dispatch). Earliest
/// match wins; `\r\n\r\n` is checked first so it isn't mis-split as
/// `\r\r` + leftover. Pure byte search: safe regardless of UTF-8
/// framing since all delimiters are ASCII.
fn find_block_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    let crlf2 = buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| (p, 4));
    let lf2 = buf.windows(2).position(|w| w == b"\n\n").map(|p| (p, 2));
    let cr2 = buf.windows(2).position(|w| w == b"\r\r").map(|p| (p, 2));
    // Earliest boundary wins. The three delimiters can't start at the
    // same offset (the byte after the first `\r`/`\n` differs), so
    // earliest-offset alone is unambiguous; no length tie-break needed.
    [crlf2, lf2, cr2].into_iter().flatten().min_by_key(|(pos, _)| *pos)
}

/// The most bytes one event may take before its blank line, the cap a
/// framed stream's unit has: a stream that sends more without ending an
/// event is not one this trigger can read, and keeping it would grow
/// without bound.
const MAX_EVENT_BYTES: usize = weft_core::signal::stream_listen::MAX_UNIT_BYTES;

/// The bytes received and not yet cut into events. Bytes, so a
/// multi-byte UTF-8 sequence split across two chunks is whole again
/// before it is decoded.
#[derive(Default)]
struct Received(Vec<u8>);

impl Received {
    fn push(&mut self, chunk: &[u8]) {
        self.0.extend_from_slice(chunk);
    }

    /// The next whole block, without its blank line: `Ok(None)` while it
    /// is still arriving, `Err` with why once more than
    /// [`MAX_EVENT_BYTES`] came with no blank line to end it.
    fn next_block(&mut self) -> Result<Option<Vec<u8>>, String> {
        match find_block_boundary(&self.0) {
            Some((at, _)) if at > MAX_EVENT_BYTES => Err(oversized(at)),
            Some((at, delim_len)) => {
                let mut block: Vec<u8> = self.0.drain(..at + delim_len).collect();
                block.truncate(at);
                Ok(Some(block))
            }
            None if self.0.len() > MAX_EVENT_BYTES => Err(oversized(self.0.len())),
            None => Ok(None),
        }
    }
}

fn oversized(n: usize) -> String {
    format!(
        "the stream sent {n} bytes without the blank line that ends an event, over the \
         {MAX_EVENT_BYTES}-byte cap for one event; either this address does not answer a \
         server-sent-event stream, or one of its events is too large for this trigger"
    )
}

/// Parse one SSE message block (the text between two block
/// boundaries) into a typed message. Returns None if the block
/// carried no `data:` line (per spec, those blocks are dispatched
/// as events with no data, but for our purposes there's nothing to
/// fire on, so we skip).
fn parse_message(block: &str) -> Option<SseMessage> {
    let mut event = String::from("message");
    let mut data = String::new();
    let mut saw_data = false;
    for line in block.lines() {
        // Comments per spec: line starts with ':'. Skip.
        if line.starts_with(':') {
            continue;
        }
        // Field is everything before the first colon; value is
        // everything after (with at most one leading space stripped).
        let (field, value) = match line.find(':') {
            Some(idx) => {
                let (f, rest) = line.split_at(idx);
                let v = &rest[1..]; // strip the ':'
                (f, v.strip_prefix(' ').unwrap_or(v))
            }
            None => (line, ""), // field with empty value, per spec
        };
        match field {
            "event" => {
                if !value.is_empty() {
                    event = value.to_string();
                }
            }
            "data" => {
                if saw_data {
                    data.push('\n');
                }
                data.push_str(value);
                saw_data = true;
            }
            // id/retry/unknown: ignore.
            _ => {}
        }
    }
    if saw_data {
        Some(SseMessage { event, data })
    } else {
        None
    }
}

fn spawn_loop(
    url: String,
    event_filter: String,
    spec: SignalSpec,
    ctx: SpawnCtx,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff = Backoff::new();
        // What it is doing, where the node's display reads it
        // (`serving_item`), said when that changes.
        let mut said = super::event_source::Said::new(super::serving_sink(&ctx));
        loop {
            // The connection and the address are kept between connects
            // (`crate::reach`); a refusal fetches the credential again, a
            // failed connect to an infra endpoint asks where it is again.
            let (client, fresh) = match crate::listener_access::client_for(&spec.access, &spec.written_hosts, &url, &ctx).await {
                Ok(c) => c,
                Err(e) => {
                    warn!(target: "weft_listener::sse_subscribe", %url, error = %format!("{e:#}"), "connection resolve failed");
                    if super::held_attempt_failed("connection resolve failed", e, &mut said, &mut backoff, &ctx.fire).await.is_break() {
                        return;
                    }
                    continue;
                }
            };
            let resp = match client
                .get(&url)
                .header("Accept", "text/event-stream")
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => {
                    info!(target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(), "SSE connected");
                    said.up("connected");
                    r
                }
                Ok(r) => {
                    let status = r.status();
                    // Only a connection's credential can be refused.
                    let refused = spec.access.is_some() && crate::listener_access::is_refusal(r).await;
                    if refused && fresh {
                        let why = format!("the endpoint refused the connection's credential, fetched just now ({status})");
                        said.stopped(&why);
                        ctx.fire.give_up(&why).await;
                        return;
                    }
                    warn!(target: "weft_listener::sse_subscribe", %url, %status, "non-success; retrying");
                    if refused {
                        crate::listener_access::refused(&ctx);
                    }
                    said.down(format!("the endpoint answered {status}"));
                    backoff.wait_then_climb().await;
                    continue;
                }
                Err(e) => {
                    let e = weft_core::access::client::send_error(e);
                    warn!(target: "weft_listener::sse_subscribe", %url, error = %e, "connect failed; retrying");
                    said.down(format!("connect failed: {e}"));
                    backoff.wait_then_climb().await;
                    continue;
                }
            };

            let connected_at = std::time::Instant::now();
            let mut stream = resp.bytes_stream();
            let mut received = Received::default();
            loop {
                let chunk = match stream.next().await {
                    Some(Ok(bytes)) => bytes,
                    Some(Err(e)) => {
                        warn!(target: "weft_listener::sse_subscribe", %url, error = %e, "stream error");
                        break;
                    }
                    None => {
                        info!(target: "weft_listener::sse_subscribe", %url, "stream ended; reconnecting");
                        break;
                    }
                };
                received.push(&chunk);
                loop {
                    let block_bytes = match received.next_block() {
                        Ok(Some(block)) => block,
                        Ok(None) => break,
                        // Connecting again would read the same stream
                        // the same way, so the trigger stops with why.
                        Err(why) => {
                            warn!(target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(), %why, "giving up on this stream");
                            said.stopped(&why);
                            ctx.fire.give_up(&why).await;
                            return;
                        }
                    };
                    let block = match std::str::from_utf8(&block_bytes) {
                        Ok(s) => s,
                        Err(e) => {
                            warn!(
                                target: "weft_listener::sse_subscribe",
                                %url, error = %e,
                                "invalid UTF-8 in SSE block; skipping"
                            );
                            continue;
                        }
                    };
                    let Some(msg) = parse_message(block) else {
                        continue;
                    };
                    // event_filter empty => "match every event" (today's
                    // sentinel). Otherwise filter on the actual SSE
                    // event name from the `event:` line.
                    if !event_filter.is_empty() && msg.event != event_filter {
                        continue;
                    }
                    let payload = super::event_source::coerce_text_payload(&msg.data);
                    // An SSE event has no replay cursor; the delivery
                    // outcome is already logged by the fire path.
                    let _ = ctx.fire.fire(payload, "sse_subscribe").await;
                }
            }

            // The stream dropped (ended or errored). Reconnect on the
            // same backoff ladder as connect failures, so a flapping
            // endpoint (accepts then immediately resets) doesn't get
            // hammered at a fixed 1/s. A connection that stayed up long
            // enough to be healthy resets the ladder.
            said.down("the stream dropped");
            backoff.reset_if_healthy(connected_at.elapsed());
            backoff.wait_then_climb().await;
        }
    })
}

inventory::submit!(&SseSubscribeHandler as &dyn KindHandler);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_message_basic() {
        let m = parse_message("event: tick\ndata: {\"n\":1}").expect("msg");
        assert_eq!(m.event, "tick");
        assert_eq!(m.data, "{\"n\":1}");
    }

    #[test]
    fn parse_message_default_event_name() {
        let m = parse_message("data: hello").expect("msg");
        assert_eq!(m.event, "message");
        assert_eq!(m.data, "hello");
    }

    #[test]
    fn parse_message_multiline_data() {
        let m = parse_message("data: line1\ndata: line2").expect("msg");
        assert_eq!(m.data, "line1\nline2");
    }

    #[test]
    fn parse_message_skips_comments_and_unknown() {
        let m = parse_message(": heartbeat\nid: 7\nretry: 500\nevent: foo\ndata: bar")
            .expect("msg");
        assert_eq!(m.event, "foo");
        assert_eq!(m.data, "bar");
    }

    #[test]
    fn parse_message_no_data_yields_none() {
        // Per spec a block with no `data:` is dispatched as an empty
        // event; we have nothing to fire so we skip.
        assert!(parse_message("event: ping").is_none());
    }

    #[test]
    fn block_boundary_matches_all_spec_delimiters() {
        // LF (the common case), CRLF (the bug: a CRLF server used to
        // never fire because only `\n\n` was scanned), and bare CR.
        assert_eq!(find_block_boundary(b"data: a\n\nrest"), Some((7, 2)));
        assert_eq!(find_block_boundary(b"data: a\r\n\r\nrest"), Some((7, 4)));
        assert_eq!(find_block_boundary(b"data: a\r\rrest"), Some((7, 2)));
        // No complete boundary yet: keep buffering.
        assert_eq!(find_block_boundary(b"data: a\n"), None);
        assert_eq!(find_block_boundary(b"data: a\r\n"), None);
    }

    /// Events come out whole, one per blank line, however the chunks
    /// were cut, and what is left waits for its own blank line.
    #[test]
    fn received_bytes_are_cut_into_events_at_each_blank_line() {
        let mut received = Received::default();
        received.push(b"data: a\n\ndata: b\r\n\r\ndata: par");
        assert_eq!(received.next_block().unwrap().as_deref(), Some(&b"data: a"[..]));
        assert_eq!(received.next_block().unwrap().as_deref(), Some(&b"data: b"[..]));
        assert_eq!(received.next_block().unwrap(), None, "the third is still arriving");
        received.push(b"tial\n\n");
        assert_eq!(received.next_block().unwrap().as_deref(), Some(&b"data: partial"[..]));
        assert_eq!(received.next_block().unwrap(), None);
    }

    /// A stream that never ends an event is refused once it is past the
    /// cap, saying so, and an event of exactly the cap still passes.
    #[test]
    fn a_stream_past_the_cap_with_no_blank_line_is_refused() {
        let mut received = Received::default();
        received.push(&vec![b'a'; MAX_EVENT_BYTES]);
        assert_eq!(received.next_block().unwrap(), None, "at the cap it is still arriving");
        received.push(b"a");
        let why = received.next_block().unwrap_err();
        assert!(why.contains("without the blank line that ends an event"), "{why}");
        assert!(why.contains(&(MAX_EVENT_BYTES + 1).to_string()), "{why}");

        // The blank line arriving in the same chunk as the excess does
        // not let the oversized event through.
        let mut late = Received::default();
        let mut bytes = vec![b'a'; MAX_EVENT_BYTES + 1];
        bytes.extend_from_slice(b"\n\n");
        late.push(&bytes);
        assert!(late.next_block().is_err());

        let mut whole = Received::default();
        let mut bytes = vec![b'a'; MAX_EVENT_BYTES];
        bytes.extend_from_slice(b"\n\n");
        whole.push(&bytes);
        assert_eq!(whole.next_block().unwrap().map(|b| b.len()), Some(MAX_EVENT_BYTES));
    }

    #[test]
    fn block_boundary_prefers_crlf_over_truncating_to_cr() {
        // A `\r\n\r\n` at offset 0 must report len 4, not be mis-split
        // as `\r\r`-like; the drain offset depends on this.
        assert_eq!(find_block_boundary(b"\r\n\r\nx"), Some((0, 4)));
    }
}
