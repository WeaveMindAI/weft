//! The raw-pipe engine: dial a TCP (usually TLS) address, run the
//! declared connect dialogue, cut the byte stream into units by the
//! declared framing, answer the declared replies, fire on the
//! declared pattern, reconnect on drop via the shared backoff ladder.
//! The sibling of [`crate::socket_engine`] one level down the stack:
//! where that engine speaks WebSocket, this one speaks nothing at
//! all; every byte that goes out was declared in the spec.
//!
//! The caller supplies the same two closures as the socket engine:
//! `prepare` runs at the start of every connect cycle (values come from
//! the connection as this process keeps it, fetched again once the
//! connection changed, so a rotated password heals on reconnect), and
//! `on_event` receives each fired unit's payload.
//!
//! A stream that numbers its items ([`PlanPlace`]) is driven another
//! way once its dialogue completed: the engine reads where the stream
//! stands from the dialogue, asks for the items after the last one
//! handed on (at once, and each time a unit matches the fire pattern),
//! and hands their numbers to its caller ([`Place`]), which keeps the
//! place and fires.

use std::time::Instant;

use futures_util::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::JoinHandle;
use tokio::time::{interval, Duration, MissedTickBehavior};
use tracing::{info, warn};

use weft_core::signal::Framing;

use crate::kinds::event_source::{Backoff, Said};
use crate::kinds::ServingReport;

pub use crate::socket_engine::PrepareError;

/// While the connect dialogue is incomplete, say so this often. The
/// problem with a step whose `until` never matches is SILENCE, not
/// duration (a slow sign-in or a peer that answers in its own time is
/// legitimate and user-controlled), so the engine never tears the
/// pipe down for taking long; it keeps waiting and keeps naming what
/// it waits for.
pub const DIALOGUE_BREADCRUMB_SECS: u64 = 60;

/// One compiled dialogue step: the frame to send, and the pattern
/// that completes the step.
pub struct PlanStep {
    pub send: Vec<u8>,
    pub until: regex::bytes::Regex,
}

/// One compiled acknowledgement rule.
pub struct PlanReply {
    pub when: regex::bytes::Regex,
    pub frame: Vec<u8>,
}

/// One connect cycle's plan: everything interpolated and compiled.
pub struct StreamPlan {
    /// `host:port` to dial.
    pub address: String,
    /// The private addresses the dial may reach: the signal's
    /// (`crate::kinds::SpawnCtx::hosts`), and the one its connection's
    /// owner typed (`crate::listener_access::Stored::pipe_hosts`).
    pub hosts: std::sync::Arc<weft_core::outside::PrivateHosts>,
    pub tls: bool,
    pub framing: Framing,
    pub script: Vec<PlanStep>,
    /// What the service refuses a step of the dialogue with: it ends the
    /// cycle, with the unit as the reason.
    pub script_fails: Option<regex::bytes::Regex>,
    /// What the service refuses the dialogue's credentials with: it ends
    /// the cycle and is told to the caller ([`OnRefused`]).
    pub credential_refused: Option<regex::bytes::Regex>,
    pub replies: Vec<PlanReply>,
    pub heartbeat: Option<Vec<u8>>,
    pub heartbeat_secs: u64,
    pub fire: regex::bytes::Regex,
    /// Set for a stream that numbers its items.
    pub place: Option<PlanPlace>,
}

/// Writes the frames of an ask for the items after a number.
pub type AskFrames = Box<dyn Fn(u64) -> Result<Vec<Vec<u8>>, String> + Send + Sync>;

/// How a numbered stream says where it stands and is asked for what came
/// after a number (`weft_core::signal::StreamPlace`, compiled).
pub struct PlanPlace {
    pub numbering: regex::bytes::Regex,
    pub next: regex::bytes::Regex,
    pub item: regex::bytes::Regex,
    /// The frames that ask for the items after a number, one per step.
    pub ask: AskFrames,
    /// What completes each step of the ask.
    pub ask_until: Vec<regex::bytes::Regex>,
    /// What the service refuses an ask with: it ends the cycle.
    pub ask_fails: Option<regex::bytes::Regex>,
}

/// How many of the items an ask found are handed to the keeper at a
/// time ([`Place::found`]), which writes the place after each lot. An
/// item costs two calls to hand over (the broker, then its worker) and
/// the place one write, so ten keeps the writes at one call in twenty,
/// and a stop in the middle of a long burst offers at most nine items
/// again. The pipe is read between two lots.
const HAND_ON_AT_ONCE: usize = 10;

/// What became of the items handed to [`Place::found`].
#[derive(Debug, PartialEq)]
pub struct Found {
    /// The number to ask after next: the last item handed on.
    pub after: u64,
    /// `false` when an item was not taken because its trigger's queue of
    /// waiting events is full: the place stays before it, and it is asked
    /// for again as soon as the queue has room (the task is told,
    /// `crate::registry::RoomWait`), or by the ask the stream's next
    /// announcement brings, or the next connection's. No timer asks: a
    /// full queue must not keep an install that does nothing else awake.
    pub room: bool,
}

/// Why a numbered stream's cycle ends.
#[derive(Debug, PartialEq)]
pub enum PlaceEnd {
    /// Dial again and ask from where the place stands (said why).
    Reconnect(String),
    /// The stream is no longer this task's to read, or cannot be read
    /// on: the task ends (said why).
    Stop(String),
}

/// The keeper of a numbered stream's place: the engine reads numbers off
/// the pipe, the keeper remembers and fires.
pub trait Place: Send {
    /// The connect dialogue completed on a stream that says it numbers
    /// its items under `numbering` and gives its next one `next`.
    /// Answers the number to ask after.
    fn connected<'a>(&'a mut self, numbering: &'a str, next: u64) -> BoxFuture<'a, Result<u64, PlaceEnd>>;
    /// Some of the items an ask found after the number last answered,
    /// ascending and in order, lot after lot. Answers the number to ask
    /// after next.
    fn found<'a>(&'a mut self, numbers: Vec<u64>) -> BoxFuture<'a, Result<Found, PlaceEnd>>;
}

type Prepare = Box<dyn FnMut() -> BoxFuture<'static, Result<StreamPlan, PrepareError>> + Send>;
type OnEvent = Box<dyn FnMut(serde_json::Value) -> BoxFuture<'static, ()> + Send>;
/// Told that the service refused the credentials of the plan last
/// prepared, with why. Answers whether preparing again can bring other
/// ones (`Continue`: dial again) or the same would be sent again
/// (`Break`: the task ends, said why).
pub type OnRefused = Box<dyn FnMut(String) -> BoxFuture<'static, std::ops::ControlFlow<()>> + Send>;

/// Either side of the TLS decision, as one read/write object.
trait Pipe: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Pipe for T {}

/// Run the engine until aborted (or a fatal prepare error). `target`
/// names the driving kind in every log line. `report` is where the
/// node's display reads what the engine is doing, said when it changes
/// (see `socket_engine`).
pub fn spawn(
    mut prepare: Prepare,
    mut on_event: OnEvent,
    mut place: Option<Box<dyn Place>>,
    mut on_refused: OnRefused,
    target: &'static str,
    report: ServingReport,
    room: std::sync::Arc<crate::registry::RoomWait>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff = Backoff::new();
        let mut said = Said::new(report);
        loop {
            let plan = match prepare().await {
                Ok(p) => p,
                Err(PrepareError::Transient(e)) => {
                    warn!(target: "weft_listener::stream_engine", kind = target, error = %format!("{e:#}"), "connect preparation failed; retrying");
                    said.down(format!("connect preparation failed: {e:#}"));
                    backoff.wait_then_climb().await;
                    continue;
                }
                Err(PrepareError::Fatal(e)) => {
                    warn!(target: "weft_listener::stream_engine", kind = target, error = %format!("{e:#}"), "connect preparation fails the same every time; giving up on this pipe");
                    said.stopped(format!("{e:#}"));
                    return;
                }
            };

            let mut pipe = match dial(&plan).await {
                Ok(p) => {
                    // Not said up yet: a pipe is up once its dialogue
                    // completed ([`run_cycle`] says it), so a refused
                    // sign-in never shows as connected.
                    info!(target: "weft_listener::stream_engine", kind = target, address = %plan.address, "pipe connected");
                    p
                }
                Err(e) => {
                    warn!(target: "weft_listener::stream_engine", kind = target, address = %plan.address, error = %format!("{e:#}"), "connect failed; retrying");
                    said.down(format!("connect failed: {e:#}"));
                    backoff.wait_then_climb().await;
                    continue;
                }
            };
            let connected_at = Instant::now();

            // `run_cycle` returns only when the pipe dropped or
            // misbehaved, and says which; the loop dials again.
            // A new connection asks from the place kept, whatever waited.
            room.asked();
            let why = match run_cycle(&plan, &mut pipe, &mut on_event, &mut place, &mut said, target, &room).await {
                CycleEnd::Dropped(why) => why,
                CycleEnd::Refused(why) => {
                    warn!(target: "weft_listener::stream_engine", kind = target, %why, "the service refused the credentials of the connect dialogue");
                    if on_refused(why.clone()).await.is_break() {
                        said.stopped(why);
                        return;
                    }
                    why
                }
                CycleEnd::Stopped(why) => {
                    info!(target: "weft_listener::stream_engine", kind = target, %why, "the pipe is no longer this task's to hold; stopping");
                    said.stopped(why);
                    return;
                }
            };
            said.down(why);

            backoff.reset_if_healthy(connected_at.elapsed());
            backoff.wait_then_climb().await;
        }
    })
}

/// How one connected pipe's cycle ended, with why: the same words the log
/// line carries, so the node's display can say it too.
enum CycleEnd {
    /// The pipe dropped or misbehaved: dial again on the backoff ladder.
    Dropped(String),
    /// A numbered stream's keeper ended the task ([`PlaceEnd::Stop`]).
    Stopped(String),
    /// The service refused the credentials the dialogue signed in with
    /// (`StreamPlan::credential_refused`).
    Refused(String),
}

/// What a unit of the connect dialogue says of a refusal, if anything.
fn dialogue_refused(plan: &StreamPlan, step: usize, unit: &[u8]) -> Option<CycleEnd> {
    let said = || String::from_utf8_lossy(unit).trim().to_string();
    if plan.credential_refused.as_ref().is_some_and(|refused| refused.is_match(unit)) {
        return Some(CycleEnd::Refused(format!("the service refused the credentials at step {} of the connect dialogue: {}", step + 1, said())));
    }
    plan.script_fails
        .as_ref()
        .is_some_and(|fails| fails.is_match(unit))
        .then(|| CycleEnd::Dropped(format!("the service refused step {} of the connect dialogue: {}", step + 1, said())))
}

impl From<PlaceEnd> for CycleEnd {
    fn from(end: PlaceEnd) -> Self {
        match end {
            PlaceEnd::Reconnect(why) => CycleEnd::Dropped(why),
            PlaceEnd::Stop(why) => CycleEnd::Stopped(why),
        }
    }
}

/// Where a numbered stream's cycle stands ([`PlanPlace`]).
#[derive(Default)]
struct Placing {
    /// What the connect dialogue said so far.
    numbering: Option<String>,
    next: Option<u64>,
    /// The number of the last item handed on, once the keeper said it.
    after: u64,
    /// The ask under way: its frames, the step it waits on, the numbers
    /// found so far, and whether a unit matched the fire pattern
    /// meanwhile (so it asks once more when done).
    asking: Option<Ask>,
    /// The items the last ask found that the keeper has not been handed
    /// yet, ascending. No ask runs while there are some.
    pending: std::collections::VecDeque<u64>,
    /// A unit matched the fire pattern while items were pending: ask once
    /// more when none are.
    owed: bool,
}

struct Ask {
    frames: Vec<Vec<u8>>,
    step: usize,
    found: Vec<u64>,
    again: bool,
}

/// The first group of `pattern` in `unit`, as text.
fn group(pattern: &regex::bytes::Regex, unit: &[u8]) -> Option<String> {
    let found = pattern.captures(unit)?.get(1)?;
    Some(String::from_utf8_lossy(found.as_bytes()).into_owned())
}

impl Placing {
    /// Read what a unit of the connect dialogue says of where the stream
    /// stands.
    fn hear_dialogue(&mut self, place: &PlanPlace, unit: &[u8]) {
        if let Some(numbering) = group(&place.numbering, unit) {
            self.numbering = Some(numbering);
        }
        if let Some(next) = group(&place.next, unit).and_then(|n| n.parse().ok()) {
            self.next = Some(next);
        }
    }

    /// Start asking for the items after the last one handed on.
    async fn ask(&mut self, place: &PlanPlace, pipe: &mut Box<dyn Pipe>) -> Result<(), CycleEnd> {
        let frames = (place.ask)(self.after).map_err(|e| CycleEnd::Dropped(format!("the ask cannot be written: {e}")))?;
        let first = frames.first().ok_or_else(|| CycleEnd::Dropped("the stream's place has nothing to ask with".into()))?;
        pipe.write_all(first).await.map_err(|e| CycleEnd::Dropped(format!("ask send failed: {e}")))?;
        self.asking = Some(Ask { frames, step: 0, found: Vec::new(), again: false });
        self.owed = false;
        Ok(())
    }

    /// Hand the keeper the next lot of pending items, then ask again if
    /// that was the last of them and something was announced meanwhile.
    async fn hand_on(&mut self, place: &PlanPlace, pipe: &mut Box<dyn Pipe>, keeper: &mut dyn Place, room: &crate::registry::RoomWait) -> Result<(), CycleEnd> {
        let lot: Vec<u64> = self.pending.drain(..self.pending.len().min(HAND_ON_AT_ONCE)).collect();
        // Said before the offer: room made while it is under way is then
        // heard once it comes back refused.
        room.offering();
        let found = keeper.found(lot).await?;
        self.after = found.after;
        if !found.room {
            // What is left comes after the item that found no room, and
            // the ask that brings that one back brings it too.
            self.pending.clear();
            self.owed = false;
            return Ok(());
        }
        room.asked();
        match self.pending.is_empty() && self.owed {
            true => self.ask(place, pipe).await,
            false => Ok(()),
        }
    }

    /// The connect dialogue completed: tell the keeper where the stream
    /// stands, and ask for what came since the place it keeps.
    async fn connected(&mut self, place: &PlanPlace, pipe: &mut Box<dyn Pipe>, keeper: &mut dyn Place) -> Result<(), CycleEnd> {
        let (Some(numbering), Some(next)) = (self.numbering.as_deref(), self.next) else {
            return Err(CycleEnd::Dropped(format!(
                "the connect dialogue never said where the stream stands (nothing matched `{}` and `{}`), so its place cannot be kept",
                place.numbering, place.next
            )));
        };
        self.after = keeper.connected(numbering, next).await?;
        self.ask(place, pipe).await
    }

    /// There may be items after the last one handed on (the stream
    /// announced some, or its trigger's queue has room again): ask now,
    /// or once the ask or the hand-over under way is done.
    async fn ask_soon(&mut self, place: &PlanPlace, pipe: &mut Box<dyn Pipe>) -> Result<(), CycleEnd> {
        if let Some(ask) = &mut self.asking {
            ask.again = true;
            return Ok(());
        }
        if self.pending.is_empty() {
            return self.ask(place, pipe).await;
        }
        self.owed = true;
        Ok(())
    }

    /// One unit received once the dialogue completed.
    async fn hear(&mut self, plan: &StreamPlan, place: &PlanPlace, pipe: &mut Box<dyn Pipe>, unit: &[u8]) -> Result<(), CycleEnd> {
        let fired = plan.fire.is_match(unit);
        let Some(ask) = &mut self.asking else {
            return match fired {
                true => self.ask_soon(place, pipe).await,
                false => Ok(()),
            };
        };
        ask.again |= fired;
        if place.ask_fails.as_ref().is_some_and(|fails| fails.is_match(unit)) {
            return Err(CycleEnd::Dropped(format!(
                "the service refused the ask for what came after item {}: {}",
                self.after,
                String::from_utf8_lossy(unit)
            )));
        }
        if let Some(number) = group(&place.item, unit).and_then(|n| n.parse::<u64>().ok()) {
            ask.found.push(number);
        }
        if !place.ask_until.get(ask.step).is_some_and(|until| until.is_match(unit)) {
            return Ok(());
        }
        ask.step += 1;
        if let Some(next) = ask.frames.get(ask.step) {
            return pipe.write_all(next).await.map_err(|e| CycleEnd::Dropped(format!("ask send failed: {e}")));
        }
        let Ask { mut found, again, .. } = self.asking.take().expect("an ask is under way");
        found.retain(|number| *number > self.after);
        found.sort_unstable();
        found.dedup();
        // Handed to the keeper lot by lot from the cycle's loop
        // ([`Self::hand_on`]), which reads the pipe in between.
        self.pending.extend(found);
        match (again, self.pending.is_empty()) {
            (true, true) => self.ask(place, pipe).await,
            (true, false) => {
                self.owed = true;
                Ok(())
            }
            (false, _) => Ok(()),
        }
    }
}

/// Drive one connected pipe until it drops or misbehaves; the caller
/// reconnects on the backoff ladder either way. Dialogue first (with
/// a periodic breadcrumb naming what it still waits on), then steady
/// state (heartbeat + fires). Answers how the cycle ended, and why.
async fn run_cycle(
    plan: &StreamPlan,
    pipe: &mut Box<dyn Pipe>,
    on_event: &mut OnEvent,
    keeper: &mut Option<Box<dyn Place>>,
    said: &mut Said,
    target: &'static str,
    room: &crate::registry::RoomWait,
) -> CycleEnd {
    let mut buf: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut step = 0usize;
    let mut placing = Placing::default();
    let dialogue_started = Instant::now();
    let mut breadcrumb = interval(Duration::from_secs(DIALOGUE_BREADCRUMB_SECS));
    breadcrumb.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate first tick; the breadcrumb reports a
    // WAIT, not the start.
    breadcrumb.tick().await;

    match plan.script.first() {
        Some(first) => {
            if let Err(e) = pipe.write_all(&first.send).await {
                warn!(target: "weft_listener::stream_engine", kind = target, error = %e, "dialogue send failed; reconnecting");
                return CycleEnd::Dropped(format!("dialogue send failed: {e}"));
            }
        }
        // No dialogue: the dialed pipe is all there is to being up.
        None => said.up("connected"),
    }

    let mut ticker = interval(Duration::from_secs(plan.heartbeat_secs.max(1)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate first tick so the heartbeat does not fire
    // the instant steady state begins.
    ticker.tick().await;

    let mut chunk = [0u8; 16 * 1024];
    loop {
        let script_done = step >= plan.script.len();
        let handing = !placing.pending.is_empty();
        // In this order: the pipe is read before the next lot of pending
        // items is handed on, so a long burst never leaves it unread.
        tokio::select! {
            biased;
            _ = breadcrumb.tick(), if !script_done || placing.asking.is_some() => {
                if let (Some(ask), Some(place)) = (&placing.asking, &plan.place) {
                    warn!(
                        target: "weft_listener::stream_engine", kind = target,
                        step = ask.step,
                        waiting_on = %place.ask_until.get(ask.step).map(|until| until.as_str()).unwrap_or_default(),
                        "asking what came since the last item is still waiting on this step's pattern; \
                         holding the pipe and continuing to wait"
                    );
                    continue;
                }
                warn!(
                    target: "weft_listener::stream_engine", kind = target,
                    step,
                    waiting_on = %plan.script[step].until,
                    outstanding_secs = dialogue_started.elapsed().as_secs(),
                    "the connect dialogue is still waiting on this step's pattern; \
                     holding the pipe and continuing to wait"
                );
            }
            // An ask under way is a dialogue of its own: the heartbeat
            // waits for it rather than writing into the middle of it.
            _ = ticker.tick(), if script_done && plan.heartbeat.is_some() && placing.asking.is_none() => {
                if let Some(frame) = &plan.heartbeat {
                    if let Err(e) = pipe.write_all(frame).await {
                        warn!(target: "weft_listener::stream_engine", kind = target, error = %e, "heartbeat send failed; reconnecting");
                        return CycleEnd::Dropped(format!("heartbeat send failed: {e}"));
                    }
                }
            }
            read = pipe.read(&mut chunk) => {
                match read {
                    Ok(0) => {
                        info!(target: "weft_listener::stream_engine", kind = target, "pipe closed; reconnecting");
                        return CycleEnd::Dropped("pipe closed".to_string());
                    }
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    Err(e) => {
                        warn!(target: "weft_listener::stream_engine", kind = target, error = %e, "pipe error; reconnecting");
                        return CycleEnd::Dropped(format!("pipe error: {e}"));
                    }
                }
                loop {
                    let (unit, used) = match plan.framing.split(&buf) {
                        Ok(Some(cut)) => cut,
                        Ok(None) => break,
                        Err(e) => {
                            warn!(target: "weft_listener::stream_engine", kind = target, error = %e, "unframeable stream; reconnecting");
                            return CycleEnd::Dropped(format!("unframeable stream: {e}"));
                        }
                    };
                    buf.drain(..used);
                    let in_dialogue = step < plan.script.len();
                    if in_dialogue {
                        if let Some(end) = dialogue_refused(plan, step, &unit) {
                            if let CycleEnd::Dropped(why) = &end {
                                warn!(target: "weft_listener::stream_engine", kind = target, %why, "the connect dialogue was refused; reconnecting");
                            }
                            return end;
                        }
                    }
                    if let Err(e) = handle_unit(plan, pipe, &unit, &mut step, on_event).await {
                        warn!(target: "weft_listener::stream_engine", kind = target, error = %e, "reply/dialogue send failed; reconnecting");
                        return CycleEnd::Dropped(format!("reply/dialogue send failed: {e}"));
                    }
                    if in_dialogue && step >= plan.script.len() {
                        info!(target: "weft_listener::stream_engine", kind = target, "the connect dialogue completed");
                        said.up("connected");
                    }
                    let (Some(place), Some(keeper)) = (&plan.place, keeper.as_deref_mut()) else { continue };
                    let placed = match in_dialogue {
                        true => {
                            placing.hear_dialogue(place, &unit);
                            match step >= plan.script.len() {
                                true => placing.connected(place, pipe, keeper).await,
                                false => Ok(()),
                            }
                        }
                        false => placing.hear(plan, place, pipe, &unit).await,
                    };
                    if let Err(end) = placed {
                        return place_ended(end, target);
                    }
                }
            }
            // Its trigger's queue, which had been full, has room again:
            // ask for the item that found none, and what came after it.
            () = room.made(), if script_done => {
                let Some(place) = &plan.place else { continue };
                if let Err(end) = placing.ask_soon(place, pipe).await {
                    return place_ended(end, target);
                }
            }
            // Nothing to read right now: the next lot of pending items.
            _ = std::future::ready(()), if handing => {
                let (Some(place), Some(keeper)) = (&plan.place, keeper.as_deref_mut()) else { continue };
                if let Err(end) = placing.hand_on(place, pipe, keeper, room).await {
                    return place_ended(end, target);
                }
            }
        }
    }
}

/// A numbered stream's cycle ending, said in the log when it reconnects.
fn place_ended(end: CycleEnd, target: &'static str) -> CycleEnd {
    if let CycleEnd::Dropped(why) = &end {
        warn!(target: "weft_listener::stream_engine", kind = target, %why, "the numbered stream's cycle ended; reconnecting");
    }
    end
}

/// One received unit: acks first (a slow ack drops lines on strict
/// peers), then dialogue progress, then (dialogue done) the fire.
async fn handle_unit(
    plan: &StreamPlan,
    pipe: &mut Box<dyn Pipe>,
    unit: &[u8],
    step: &mut usize,
    on_event: &mut OnEvent,
) -> std::io::Result<()> {
    for reply in &plan.replies {
        if reply.when.is_match(unit) {
            pipe.write_all(&reply.frame).await?;
        }
    }
    if let Some(current) = plan.script.get(*step) {
        if current.until.is_match(unit) {
            *step += 1;
            if let Some(next) = plan.script.get(*step) {
                pipe.write_all(&next.send).await?;
            }
        }
        // Units during the dialogue are protocol chatter, never
        // events: the fire pattern only listens once signed in.
        return Ok(());
    }
    // A numbered stream fires per item, from its ask ([`Placing`]).
    if plan.place.is_none() && plan.fire.is_match(unit) {
        on_event(unit_payload(unit)).await;
    }
    Ok(())
}

/// A fired unit as the JSON payload the fire pipeline carries: UTF-8
/// text as a string, anything else as base64.
pub fn unit_payload(unit: &[u8]) -> serde_json::Value {
    use base64::Engine as _;
    match std::str::from_utf8(unit) {
        Ok(text) => serde_json::Value::String(text.to_string()),
        Err(_) => serde_json::Value::String(
            base64::engine::general_purpose::STANDARD.encode(unit),
        ),
    }
}

/// Dial the plan's address through its list of private hosts, wrapping in
/// TLS when asked, through the shared pipe helper (system trust roots, ring
/// provider).
async fn dial(plan: &StreamPlan) -> anyhow::Result<Box<dyn Pipe>> {
    if !plan.tls {
        return Ok(Box::new(weft_core::net::tcp_connect_on(&plan.hosts, &plan.address).await.map_err(|e| anyhow::anyhow!(e))?));
    }
    Ok(Box::new(
        weft_core::net::tls_connect_on(&plan.hosts, &plan.address)
            .await
            .map_err(|e| anyhow::anyhow!(e))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pipe is dialed at a private address its signal's list opens, and at
    /// no other, under TLS or not.
    #[tokio::test]
    async fn a_pipe_opens_only_where_its_list_says() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let plan = |address: String, tls: bool, listed: &[String]| StreamPlan {
            address,
            hosts: weft_core::outside::opening_nothing().opening_written(listed.iter().map(String::as_str)).unwrap(),
            tls,
            framing: Framing::Delimiter { bytes: "\n".into() },
            script: Vec::new(),
            replies: Vec::new(),
            heartbeat: None,
            heartbeat_secs: 60,
            fire: regex::bytes::Regex::new("x").unwrap(),
            script_fails: None,
            credential_refused: None,
            place: None,
        };
        let at = listener.local_addr().unwrap().to_string();
        dial(&plan(at.clone(), false, std::slice::from_ref(&at))).await.unwrap();
        for tls in [false, true] {
            let why = dial(&plan(at.clone(), tls, &[])).await.err().expect("refused").to_string();
            assert!(why.contains("private_hosts"), "{why}");
            let why = dial(&plan("169.254.0.1:993".into(), tls, &[])).await.err().expect("refused").to_string();
            assert!(why.contains("weft did not call '169.254.0.1:993'"), "{why}");
        }
    }

    #[test]
    fn unit_payloads_are_text_or_base64() {
        assert_eq!(
            unit_payload(b"* 3 EXISTS"),
            serde_json::Value::String("* 3 EXISTS".into())
        );
        // Invalid UTF-8 rides as base64.
        assert_eq!(
            unit_payload(&[0x30, 0xff, 0x00]),
            serde_json::Value::String("MP8A".into())
        );
    }
}
