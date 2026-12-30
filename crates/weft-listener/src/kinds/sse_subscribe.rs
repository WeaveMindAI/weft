//! Server-Sent Events handler. Opens a long-lived GET to the
//! configured URL with `Accept: text/event-stream`, parses SSE
//! message blocks per https://html.spec.whatwg.org/multipage/server-sent-events.html,
//! and hands every matching event to the fire sink
//! (`crate::fire_sink`). Reconnects with exponential backoff up to 60s on failures.
//!
//! A stream that numbers its events (`id:`) is picked up where it was
//! left: the task remembers the id of the last event it handed on
//! ([`LastEventId`]) and sends it back as `Last-Event-ID` when it
//! connects again, so a source that keeps its recent events sends what
//! came meanwhile. The id is kept in memory only (no write per event): a
//! task that starts again (weft restarted, another holder took the signal)
//! asks from now, and what the source sent in between is missed. An event
//! with an id of its own fires under that id's name ([`event_name`]), so
//! one the source sends again starts no second durable run.
//!
//! An event that finds no room in its trigger's queue is asked for again
//! when it has an id of its own and an id came before it: the stream is
//! opened again from that earlier id at the source's next new event. An
//! event with no id, or the first event of a stream that gave no id yet,
//! cannot be asked for again: it is lost, and the log says so. Asking is
//! worth one try per source ([`Asking`]): a source that does not send the
//! asked event again keeps none, so from then on the stream stays open
//! and says each event it could not hand on as lost.
//!
//! A source whose ids start over (a counter back at 1 after it restarts)
//! and that then says the same thing under the same id sends, as far as
//! anything here can tell, the same event: a durable trigger starts no
//! second run for it, and the listener's log says an event was taken for
//! one already handed over (`crate::fire_sink`).


use anyhow::Result;
use futures_util::StreamExt;
use serde_json::Value;
use tokio::task::JoinHandle;
use tracing::{info, warn};
// `Duration` and backoff sleeps live in `super::event_source::Backoff`.
use weft_core::primitive::{SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::{Signal, SseSubscribe};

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

/// The value of a block's own `id:` line, as the event-stream spec reads
/// it: the last one when there are several, and none when the value holds
/// a NUL (the spec ignores that line). `Some("")` is an id set to
/// nothing, which is how a source says "forget the last id".
fn block_id(block: &str) -> Option<&str> {
    block
        .lines()
        .filter_map(|line| match line.split_once(':') {
            Some(("id", value)) => Some(value.strip_prefix(' ').unwrap_or(value)),
            None if line == "id" => Some(""),
            _ => None,
        })
        .rfind(|id| !id.contains('\0'))
}

/// The id of the last event handed on, as the spec's "last event ID"
/// goes: every block that carries an `id:` sets it, whether or not it
/// fired (a comment-only keep-alive with an id, an event of another
/// name), and an empty `id:` clears it. Kept for the life of the task,
/// across its connections.
#[derive(Debug, Default, Clone, PartialEq)]
struct LastEventId(String);

impl LastEventId {
    fn passed(&mut self, block: &str) {
        if let Some(id) = block_id(block) {
            self.0 = id.to_string();
        }
    }

    /// What to send as `Last-Event-ID` when connecting: nothing while no
    /// id is kept, or when the id cannot travel in a header.
    fn header(&self) -> Option<reqwest::header::HeaderValue> {
        if self.0.is_empty() {
            return None;
        }
        reqwest::header::HeaderValue::from_bytes(self.0.as_bytes()).ok()
    }
}

/// The name an event with an id of its own fires under
/// ([`crate::event_context::FireContext::fire_as`]): the stream, the id,
/// and a hash of what the event says (its name and data). The same event
/// sent again (after a reconnect that asked from an earlier id) says the
/// same and is the same event; an id a source gives twice to two events
/// (a counter that starts over when the source restarts) names two. An
/// event without an `id:` line has no name: the id of an earlier event is
/// not its own.
fn event_name(url: &str, block: &str, msg: &SseMessage) -> Option<String> {
    let says = weft_core::project::hash::sha256_hex(format!("{}\n{}", msg.event, msg.data).as_bytes());
    block_id(block).filter(|id| !id.is_empty()).map(|id| format!("{url}\n{id}\n{says}"))
}

/// What a stream knows of the event it asked its source for again, kept
/// across its connections: one name and two counts, whatever the source
/// sends and however long its trigger's queue stays full.
///
/// An event that was not handed on (its trigger's queue had no room, or
/// the hand-over failed) is asked for again by opening the stream from
/// the last event that was handed on (`Last-Event-ID`). That is worth one
/// try per source: a source that keeps its events sends the asked one
/// first, and one that keeps none goes on with whatever is new. So if
/// the first event of a connection that asked is another one, the asked
/// event is lost, the stream says so, and from then on it stays connected
/// and says each event it could not hand on as lost, rather than closing
/// a stream that loses everything sent while it is closed.
///
/// Behind an event that found no room, a source that keeps its events
/// sends the same ones again on every connection, in the same order, so
/// they are counted, not remembered: the first `behind` of them were sent
/// before, and the one after them is news, worth opening the stream for.
#[derive(Debug, Default)]
struct Asking {
    /// The event not handed on that the source is asked for again.
    event: Option<String>,
    /// How many events with an id the source has sent behind it so far.
    behind: usize,
    /// The source did not send an asked event again: it keeps none.
    keeps_none: bool,
    /// This connection has not shown yet whether the asked event comes
    /// back.
    unanswered: bool,
    /// An event of this connection found no room: nothing behind it is
    /// handed on until the stream is opened again.
    refused: bool,
    /// How many events with an id this connection sent behind it.
    seen: usize,
}

/// What to do with an event a connection read.
#[derive(Debug, PartialEq)]
enum Read {
    /// Hand it on.
    Offer,
    /// The asked event did not come back first (named here): it is lost,
    /// the source keeps none, and this event is handed on.
    NotSentAgain(String),
    /// Behind one that found no room, and sent before: nothing to do.
    SentAgain,
    /// Behind one that found no room, and new: open the stream again.
    New,
    /// Behind one that found no room, with no id: it cannot be told from
    /// any other, so it is lost.
    Unnamed,
}

impl Asking {
    /// A connection opened.
    fn opened(&mut self) {
        self.unanswered = self.event.is_some();
        self.refused = false;
        self.seen = 0;
    }

    /// An event with the name `name` (none without an id) was read.
    fn read(&mut self, name: Option<&str>) -> Read {
        if self.unanswered {
            // An event without an id says nothing of what the source keeps.
            let Some(name) = name else { return Read::Offer };
            self.unanswered = false;
            if self.event.as_deref() != Some(name) {
                self.keeps_none = true;
                self.behind = 0;
                return Read::NotSentAgain(self.event.take().expect("a connection that asked"));
            }
            return Read::Offer;
        }
        if !self.refused {
            return Read::Offer;
        }
        if name.is_none() {
            return Read::Unnamed;
        }
        self.seen += 1;
        if self.seen <= self.behind {
            return Read::SentAgain;
        }
        self.behind = self.seen;
        Read::New
    }

    /// The event `name` was not handed on and the source can be told
    /// where to start again. `false`: the source keeps none, so asking is
    /// no use and the event is lost. With `no_room`, the events behind it
    /// on this connection are not handed on either.
    fn not_handed(&mut self, name: &str, no_room: bool) -> bool {
        if self.keeps_none {
            return false;
        }
        if self.event.as_deref() != Some(name) {
            self.event = Some(name.to_string());
            self.behind = 0;
        }
        self.refused = no_room;
        self.seen = 0;
        true
    }

    /// The event `name` is dealt with.
    fn handed_on(&mut self, name: &str) {
        if self.event.as_deref() == Some(name) {
            self.event = None;
            self.behind = 0;
        }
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
        let mut last_id = LastEventId::default();
        let mut asking = Asking::default();
        // Why the stream is opened again, when weft closed it itself.
        let mut closed_by_weft: Option<&'static str> = None;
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
            let mut request = client.get(&url).header("Accept", "text/event-stream");
            if let Some(id) = last_id.header() {
                request = request.header("Last-Event-ID", id);
            }
            let resp = match request.send().await {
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
            asking.opened();
            // A new connection asks from the last event handed on.
            ctx.room.asked();
            'connection: loop {
                let next = tokio::select! {
                    next = stream.next() => next,
                    // The trigger's queue, which had been full, has room
                    // again: open the stream again from the last event
                    // handed on, which brings back the one that found
                    // none, without waiting for the source's next event.
                    () = ctx.room.made(), if asking.refused => {
                        info!(target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(), "its trigger's queue has room again; connecting again to ask for the event that found none");
                        closed_by_weft = Some("opened again to ask for an event its trigger's queue had no room for");
                        break 'connection;
                    }
                };
                let chunk = match next {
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
                    // event_filter empty => "match every event" (today's
                    // sentinel). Otherwise filter on the actual SSE
                    // event name from the `event:` line.
                    let msg = parse_message(block).filter(|msg| event_filter.is_empty() || msg.event == event_filter);
                    let Some(msg) = msg else {
                        // Behind an event that found no room, the id stays
                        // at the event before that one.
                        if !asking.refused {
                            last_id.passed(block);
                        }
                        continue;
                    };
                    let name = event_name(&url, block, &msg);
                    // Behind an event that found no room, an event the
                    // source had not sent before is this stream's next
                    // look: it is opened again from the last event handed
                    // on, which brings back the one that found no room,
                    // and this one after it. An event it sends again is
                    // no news, so nothing is opened for it and a full
                    // queue costs one connection per new event. No timer
                    // opens one either.
                    match asking.read(name.as_deref()) {
                        Read::Offer => {}
                        // Said once a connection, in the log and on the
                        // trigger's line in `weft status`: the place
                        // asked from was of no use to this source.
                        Read::NotSentAgain(lost) => {
                            ctx.fire
                                .may_have_missed(&format!(
                                    "the stream was opened again to ask for an event that had not been handed on ({lost}), and its source did \
                                     not send it again: that event is lost, and so is whatever the source sent while the stream was closed. \
                                     This source keeps no events, so from now on the stream stays open and an event that cannot be handed \
                                     on is lost"
                                ))
                                .await;
                        }
                        Read::New => {
                            info!(target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(), "connecting again to ask for the event that found no room in its trigger's queue");
                            closed_by_weft = Some("opened again to ask for an event its trigger's queue had no room for");
                            break 'connection;
                        }
                        Read::SentAgain => continue,
                        Read::Unnamed => {
                            warn!(
                                target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(),
                                "an event with no id arrived behind one that found no room in its trigger's queue; the source cannot be asked for it again, so it is lost"
                            );
                            continue;
                        }
                    }
                    let payload = super::event_source::coerce_text_payload(&msg.data);
                    // Said before the offer: room made while it is under
                    // way is then heard once it comes back refused.
                    ctx.room.offering();
                    // The delivery outcome is already logged by the fire path.
                    let outcome = match &name {
                        Some(name) => ctx.fire.fire_as(payload, "sse_subscribe", name).await,
                        None => ctx.fire.fire(payload, "sse_subscribe").await,
                    };
                    // An event not handed on is asked for again only when
                    // the source can be told where to start (an id came
                    // before it), the event can be told from the others
                    // when it comes back (it has an id of its own), and
                    // the source is not known to keep no events.
                    let no_room = outcome == crate::event_context::FireOutcome::NoRoom;
                    if no_room || outcome == crate::event_context::FireOutcome::EnqueueFailed {
                        match (&name, last_id.header()) {
                            (Some(name), Some(_)) if asking.not_handed(name, no_room) => {
                                if no_room {
                                    continue;
                                }
                                // The id stays at the event before it, and the
                                // stream is opened again from there.
                                warn!(target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(), "an event could not be handed on; connecting again to ask for it from the last one that was");
                                closed_by_weft = Some("opened again to ask for an event that could not be handed on");
                                break 'connection;
                            }
                            (Some(_), Some(_)) => warn!(
                                target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(),
                                "an event was not handed on, and its source does not send events again when asked; the event is lost"
                            ),
                            (None, _) => warn!(
                                target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(),
                                "an event was not handed on and it has no id of its own, so the source cannot be asked for it again; the event is lost"
                            ),
                            (Some(_), None) => warn!(
                                target: "weft_listener::sse_subscribe", %url, token = %ctx.fire.token(),
                                "an event was not handed on and the stream gave no id before it to ask again from; the event is lost"
                            ),
                        }
                    }
                    // Only the event kept back above waits for room.
                    ctx.room.asked();
                    if let Some(name) = &name {
                        asking.handed_on(name);
                    }
                    last_id.passed(block);
                }
            }

            // The stream dropped (ended or errored). Reconnect on the
            // same backoff ladder as connect failures, so a flapping
            // endpoint (accepts then immediately resets) doesn't get
            // hammered at a fixed 1/s. A connection that stayed up long
            // enough to be healthy resets the ladder.
            said.down(closed_by_weft.take().unwrap_or("the stream dropped"));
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

    /// A block's id is its own `id:` line, the last of them, and none
    /// when the line holds a NUL; `data:` that merely contains "id:" is
    /// not one.
    #[test]
    fn a_blocks_id_is_its_own_id_line() {
        assert_eq!(block_id("id: 7\ndata: a"), Some("7"));
        assert_eq!(block_id("id:7\ndata: a"), Some("7"));
        assert_eq!(block_id("id: 7\nid: 8\ndata: a"), Some("8"));
        assert_eq!(block_id("data: id: 7"), None);
        assert_eq!(block_id("data: a"), None);
        assert_eq!(block_id("id\ndata: a"), Some(""));
        assert_eq!(block_id("id:\ndata: a"), Some(""));
        assert_eq!(block_id("id: 7\nid: bad\0\ndata: a"), Some("7"), "an id holding a NUL is ignored");
    }

    /// The last id follows every block that carries one, is kept past
    /// blocks that carry none, and an empty `id:` clears it: nothing is
    /// sent as `Last-Event-ID` then.
    #[test]
    fn the_last_event_id_follows_the_spec() {
        let mut last = LastEventId::default();
        assert_eq!(last.header(), None, "nothing to ask from before the first id");
        last.passed("id: 41\ndata: a");
        last.passed("data: b");
        assert_eq!(last.header().unwrap(), "41", "an event without an id keeps the last one");
        last.passed(": keep-alive\nid: 42");
        assert_eq!(last.header().unwrap(), "42", "a block that fires nothing still moves it");
        last.passed("id:\ndata: c");
        assert_eq!(last.header(), None, "an empty id clears it");
        last.passed("id: caf\u{e9}\ndata: d");
        assert_eq!(last.header().unwrap().as_bytes(), "caf\u{e9}".as_bytes());
    }

    /// Behind an event that found no room, on a source that sends its
    /// events again, only an event it had not sent before opens the
    /// stream again, however often the others come back.
    #[test]
    fn only_an_event_not_sent_before_is_news() {
        let mut asking = Asking::default();
        asking.opened();
        assert_eq!(asking.read(Some("e1")), Read::Offer);
        assert!(asking.not_handed("e1", true), "e1 found no room");
        assert_eq!(asking.read(None), Read::Unnamed);
        assert_eq!(asking.read(Some("e2")), Read::New, "the stream is opened again for it");

        asking.opened();
        assert_eq!(asking.read(Some("e1")), Read::Offer, "the asked event came back first");
        assert!(asking.not_handed("e1", true), "and found no room again");
        assert_eq!(asking.read(Some("e2")), Read::SentAgain, "sent again on this connection");
        assert_eq!(asking.read(Some("e3")), Read::New);

        asking.opened();
        assert_eq!(asking.read(Some("e1")), Read::Offer);
        asking.handed_on("e1");
        assert_eq!(asking.read(Some("e2")), Read::Offer, "nothing waits behind one handed on");
        assert_eq!((asking.event.as_deref(), asking.behind), (None, 0), "and nothing is kept of it");
    }

    /// Asking is worth one try: a source that answers with another event
    /// keeps none. The asked event is lost, said once, and from then on
    /// nothing is asked for again and nothing is held back.
    #[test]
    fn a_source_that_does_not_send_the_asked_event_again_is_not_asked_twice() {
        let mut asking = Asking::default();
        asking.opened();
        assert!(asking.not_handed("e6", true));
        assert_eq!(asking.read(Some("e7")), Read::New);

        asking.opened();
        assert_eq!(asking.read(None), Read::Offer, "an event without an id says nothing of what the source keeps");
        assert_eq!(asking.read(Some("e8")), Read::NotSentAgain("e6".into()));
        assert_eq!(asking.read(Some("e9")), Read::Offer);
        assert!(!asking.not_handed("e9", true), "no use asking: it is lost");
        assert_eq!(asking.read(Some("e10")), Read::Offer, "and the events behind it are handed on");
        assert_eq!((asking.event.as_deref(), asking.behind), (None, 0), "nothing is kept");

        // A connection that drops for its own reasons asks for nothing.
        asking.opened();
        assert_eq!(asking.read(Some("e11")), Read::Offer);
    }

    /// An event is named by its own id on its stream, and has no name
    /// without one.
    #[test]
    fn an_event_is_named_by_its_own_id_and_what_it_says() {
        let named = |url: &str, block: &str| event_name(url, block, &parse_message(block).expect("an event"));
        let name = named("https://a.test/events", "id: 7\ndata: a").unwrap();
        // Sent again after a reconnect, however its lines are ordered.
        assert_eq!(Some(&name), named("https://a.test/events", "data: a\nid: 7").as_ref());
        // A source that gives an id twice (its counter started over)
        // sends two events, and so does one that names it otherwise.
        assert_ne!(Some(&name), named("https://a.test/events", "id: 7\ndata: b").as_ref());
        assert_ne!(Some(&name), named("https://a.test/events", "id: 7\nevent: other\ndata: a").as_ref());
        assert_ne!(Some(&name), named("https://a.test/events", "id: 8\ndata: a").as_ref());
        assert_ne!(Some(&name), named("https://b.test/events", "id: 7\ndata: a").as_ref());
        assert_eq!(named("https://a.test/events", "data: a"), None);
        assert_eq!(named("https://a.test/events", "id:\ndata: a"), None);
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
