//! A held signal's events on their way to its worker.
//!
//! A kind that reads events for several signals off one connection (a
//! socket its credential shares) cannot wait on one signal's worker
//! before it reads the next frame. So each signal has a queue here
//! ([`EventQueues::open`]): its events are handed to its worker one after
//! another, in the order they came, on a task of their own, and a worker
//! slow to take one holds up that signal's events and no other's.
//!
//! What sits in a queue was already acknowledged to its source and is
//! only in memory, so a queue is small ([`QUEUED_AT_MOST`]), and nothing
//! in it outlives the claim it was read under: before a holder lets a
//! claim go (it hands the signal over, or it stops), it has what is left
//! put in the trigger's queue in the database, which the next holder's
//! install hands over ([`EventQueues::hand_on`]). A trigger taken down is
//! the other end: its queue here is offered to the install like any event
//! arriving at that moment, which keeps it when the take-down keeps held
//! work and refuses it otherwise, as it does an event already parked.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use serde_json::Value;
use tokio::sync::{mpsc, watch, Notify};

use crate::event_context::{FireContext, FireOutcome};

/// How many events of one signal wait here, in memory, behind the one
/// being handed to its worker. Small on purpose: their source has
/// already been told they arrived, so they are gone if this process
/// dies. One more than this goes to the trigger's queue in the database
/// ([`EventQueue::take`]).
pub const QUEUED_AT_MOST: usize = 8;

/// Why an event went to its trigger's queue in the database instead of
/// waiting here.
const TOO_FAST: &str = "its worker takes events slower than they arrive";
const HOLDER_LETS_GO: &str = "the process that read it is letting its trigger's connection go";

/// Every queue open in this process.
#[derive(Default)]
pub struct EventQueues {
    open: DashMap<u64, Open>,
    made: AtomicU64,
    /// Told each time an event leaves a queue, and when a queue's task
    /// ends.
    moved: Notify,
}

struct Open {
    token: String,
    /// Set when the claim the queue's events were read under is about to
    /// be let go: what is left goes straight to the database's queue.
    letting_go: watch::Sender<bool>,
    /// The events taken off the source and not handed on yet: the one
    /// being handed over, the ones behind it, and one its source is
    /// still putting in.
    left: Arc<AtomicUsize>,
}

/// One event on its way, under a name made as it was taken off its source:
/// every try to hand it on is the same event, so it starts one run
/// whichever of them the worker took.
struct Named {
    name: String,
    event: Value,
}

/// One signal's queue, as the kind that reads its events holds it. The
/// queue's task ends once every copy of this is dropped and what was
/// queued is handed on.
#[derive(Clone)]
pub struct EventQueue {
    events: mpsc::Sender<Named>,
    fire: FireContext,
    target: &'static str,
    left: Arc<AtomicUsize>,
    queues: Arc<EventQueues>,
}

impl EventQueues {
    /// Open the queue of the signal `fire` fires for: its events are handed
    /// on one after another, in order, on a task that ends once the queue
    /// is closed (every copy of the answer dropped) and empty. `target` is
    /// the kind's tag, for the log.
    pub fn open(self: &Arc<Self>, fire: FireContext, target: &'static str) -> EventQueue {
        let (events, mut queued) = mpsc::channel::<Named>(QUEUED_AT_MOST);
        let (letting_go, hurried) = watch::channel(false);
        let left = Arc::new(AtomicUsize::new(0));
        let id = self.made.fetch_add(1, Ordering::Relaxed);
        self.open.insert(id, Open { token: fire.token().to_string(), letting_go, left: left.clone() });
        let queues = self.clone();
        let (handing, mut hurried) = (fire.clone(), hurried);
        let handed = left.clone();
        tokio::spawn(async move {
            while let Some(event) = queued.recv().await {
                hand_on(&handing, event, target, &mut hurried).await;
                queues.gone(&handed);
            }
            queues.open.remove(&id);
            queues.moved.notify_waiters();
        });
        EventQueue { events, fire, target, left, queues: self.clone() }
    }

    /// One event counted in `left` is no longer this process's to hand on.
    fn gone(&self, left: &AtomicUsize) {
        left.fetch_sub(1, Ordering::AcqRel);
        self.moved.notify_waiters();
    }

    /// Have what is left in the queues of `tokens` put in their triggers'
    /// queues in the database, and wait for it, `within` at most: called
    /// once the signals stopped here (their source is read no more) and BEFORE
    /// their claims are let go, since the install takes an event only from
    /// the holder that still claims its signal. Answers, for each signal
    /// with events still not handed on at the limit, how many: they are
    /// lost once the claim goes, and the caller says so.
    pub async fn hand_on(&self, tokens: &[String], within: Duration) -> Vec<(String, usize)> {
        let ids: Vec<u64> = self.open.iter().filter(|open| tokens.contains(&open.token)).map(|open| *open.key()).collect();
        for id in &ids {
            if let Some(open) = self.open.get(id) {
                open.letting_go.send_replace(true);
            }
        }
        let left = || -> Vec<(String, usize)> {
            ids.iter()
                .filter_map(|id| self.open.get(id))
                .map(|open| (open.token.clone(), open.left.load(Ordering::Acquire)))
                .filter(|(_, left)| *left > 0)
                .collect()
        };
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let moved = self.moved.notified();
            tokio::pin!(moved);
            moved.as_mut().enable();
            let still = left();
            if still.is_empty() || tokio::time::timeout_at(deadline, moved).await.is_err() {
                return still;
            }
        }
    }
}

impl EventQueue {
    /// Take one event of the signal off its source without waiting on its
    /// worker: into the queue when there is room. When the queue is full
    /// (its worker takes events slower than they come), the event goes to
    /// its trigger's queue in the database, which keeps it until a worker
    /// has room; it is handed over from there, so it can come after one
    /// that arrives later. Only when that write fails too does the caller
    /// wait for room here: what it reads next is read late, and none is
    /// lost.
    pub async fn take(&self, event: Value) {
        use mpsc::error::TrySendError;
        if !self.fire.takes(&event) {
            return;
        }
        // Counted from here, so a holder letting the claim go waits for
        // this one too, wherever it ends up.
        self.left.fetch_add(1, Ordering::AcqRel);
        let event = Named { name: uuid::Uuid::new_v4().to_string(), event };
        let event = match self.events.try_send(event) {
            // The queue's task counts it out once it is handed on.
            Ok(()) => return,
            // The task ends only once every sender is gone.
            Err(TrySendError::Closed(_)) => return self.queues.gone(&self.left),
            Err(TrySendError::Full(event)) => event,
        };
        let token = self.fire.token();
        tracing::warn!(
            target: "weft_listener::event_queue", kind = self.target, %token,
            "a signal's events come faster than its worker takes them; this one goes to its trigger's queue"
        );
        match self.fire.queue(event.event.clone(), self.target, &event.name, TOO_FAST).await {
            FireOutcome::EnqueueFailed => {
                tracing::error!(
                    target: "weft_listener::event_queue", kind = self.target, %token,
                    "an event could not be put in its trigger's queue; its source is read no further until this signal has room"
                );
                if self.events.send(event).await.is_ok() {
                    return;
                }
            }
            FireOutcome::NoRoom => lost(&self.fire, self.target),
            FireOutcome::Fired | FireOutcome::Filtered | FireOutcome::NotHeld | FireOutcome::UnknownSignal => {}
        }
        self.queues.gone(&self.left);
    }
}

/// Hand one event on until it is taken (by its worker, or by its
/// trigger's queue in the database) or refused as no longer this
/// process's. One that could be neither handed over nor parked (the
/// install's database out of reach) is tried again, the same event, after
/// a wait that grows: going on to the next would lose it, and the queue
/// filling behind it is what makes its source wait. Once the claim is
/// about to be let go, the worker is not waited on any more: the event
/// goes straight to the database's queue. One handed to the worker at
/// that moment is parked under the same id, so it starts one run.
///
/// One its trigger's queue had no room for is lost ([`lost`]).
async fn hand_on(fire: &FireContext, Named { name, event }: Named, target: &'static str, letting_go: &mut watch::Receiver<bool>) {
    let mut backoff = crate::kinds::event_source::Backoff::new();
    loop {
        let outcome = if *letting_go.borrow() {
            fire.queue(event.clone(), target, &name, HOLDER_LETS_GO).await
        } else {
            tokio::select! {
                outcome = fire.fire_as(event.clone(), target, &name) => outcome,
                () = let_go(letting_go) => continue,
            }
        };
        match outcome {
            FireOutcome::EnqueueFailed => {}
            FireOutcome::NoRoom => return lost(fire, target),
            FireOutcome::Fired | FireOutcome::Filtered | FireOutcome::NotHeld | FireOutcome::UnknownSignal => return,
        }
        tracing::warn!(
            target: "weft_listener::event_queue", kind = target, token = %fire.token(),
            "an event could be neither handed to its worker nor put in its trigger's queue; trying the same one again"
        );
        if *letting_go.borrow() {
            backoff.wait_then_climb().await;
        } else {
            tokio::select! {
                () = backoff.wait_then_climb() => {}
                () = let_go(letting_go) => {}
            }
        }
    }
}

/// An event had to wait and its trigger's queue of waiting events is full.
/// Its source was already told it arrived, so it cannot be asked again:
/// the event is lost, and only this says so.
fn lost(fire: &FireContext, target: &'static str) {
    tracing::error!(
        target: "weft_listener::event_queue", kind = target, token = %fire.token(),
        "an event found no room in its trigger's queue, and its source cannot be asked for it again; the event is lost"
    );
}

/// Resolves once the queue's claim is about to be let go.
async fn let_go(letting_go: &mut watch::Receiver<bool>) {
    if letting_go.wait_for(|go| *go).await.is_err() {
        // The queue's entry is gone, so nobody will say it.
        std::future::pending::<()>().await;
    }
}
