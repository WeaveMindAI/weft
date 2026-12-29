//! What a waiter hears of rows changing, and its view of whatever tells
//! it: the database's notifications in a process that opens the database
//! (`weft_task_store::pg_signal::PgSignalWatch`, which holds the one
//! `LISTEN` connection), the broker's line in one that does not
//! (`weft_broker_client::line`). The row is the truth; a notification
//! only says when to look. Every waiter follows the same recipe:
//! subscribe, read the row, wait for a signal that concerns it (or a
//! recheck, or its deadline), read the row again.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::broadcast;

use crate::stopping::Deadline;

/// What a waiter hears: one notification, or "every waiter should look
/// at its row again" because notifications may have been lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Heard {
    Signal { channel: &'static str, payload: Arc<str> },
    Recheck,
    /// Listening again after a connection lost while nothing in the
    /// process was busy (`weft_task_store::pg_signal::Listening::WhileBusy`): only another process's
    /// writes may have gone unheard meanwhile, so a
    /// waiter or a copy that keeps anything from before looks again as on
    /// a [`Heard::Recheck`]. A role's loops do not: what concerns them was
    /// rung by the process that wrote it (`weft_task_store::drain`).
    Resumed,
    /// The listening connection is gone: nothing is heard until a
    /// [`Heard::Recheck`] says it listens again. A waiter that reads its
    /// row anyway has nothing to do; a copy of rows kept in memory
    /// (`crate::held_copy`) stops trusting itself until then.
    Lost,
}

/// One waiter's view of the watch.
pub struct Subscription {
    rx: broadcast::Receiver<Heard>,
    listening: Arc<AtomicBool>,
}

/// Any source of what a watch hears; a test drives a waiter by sending
/// into the other end. It counts as listening.
impl From<broadcast::Receiver<Heard>> for Subscription {
    fn from(rx: broadcast::Receiver<Heard>) -> Self {
        Self::with_listening(rx, Arc::new(AtomicBool::new(true)))
    }
}

impl Subscription {
    /// A subscription whose watch's listening state is `listening` (a
    /// test sets it as a watch's pump would).
    pub fn with_listening(rx: broadcast::Receiver<Heard>, listening: Arc<AtomicBool>) -> Self {
        Self { rx, listening }
    }

    /// Whether the watch listens right now (see
    /// `weft_task_store::pg_signal::PgSignalWatch`'s `listening`).
    pub fn listening(&self) -> bool {
        self.listening.load(Ordering::Acquire)
    }
}

impl Subscription {
    /// The next thing heard. Falling behind is a recheck; the watch
    /// stopping is an error, loudly, since nothing would ever wake the
    /// waiter again.
    pub async fn next(&mut self) -> Result<Heard> {
        match self.rx.recv().await {
            Ok(heard) => Ok(heard),
            Err(broadcast::error::RecvError::Lagged(_)) => Ok(Heard::Recheck),
            Err(broadcast::error::RecvError::Closed) => {
                anyhow::bail!("the Postgres signal listener stopped")
            }
        }
    }

    /// Forget everything heard so far, for a waiter about to look at
    /// every row anyway: what it already heard is covered by that look,
    /// and only what arrives after it is a reason to look again.
    pub fn clear(&mut self) -> Result<()> {
        loop {
            match self.rx.try_recv() {
                Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(broadcast::error::TryRecvError::Empty) => return Ok(()),
                Err(broadcast::error::TryRecvError::Closed) => {
                    anyhow::bail!("the Postgres signal listener stopped")
                }
            }
        }
    }

    /// Wait, however long it takes, for a reason to read the row again: a
    /// signal that `concerns` (given its channel and payload) says is
    /// ours, or a recheck.
    pub async fn woken(&mut self, concerns: impl Fn(&str, &str) -> bool) -> Result<()> {
        loop {
            if wakes(&self.next().await?, &concerns) {
                return Ok(());
            }
        }
    }

    /// Wait for a reason to read the row again: a signal that `concerns`
    /// (given its channel and payload) says is ours, or a recheck.
    /// `false` when `deadline` passed first (an instant, or a held wait's
    /// [`Deadline`], which also passes once its copy is stopping).
    pub async fn woken_before(
        &mut self,
        deadline: impl Into<Deadline>,
        concerns: impl Fn(&str, &str) -> bool,
    ) -> Result<bool> {
        let deadline = deadline.into();
        let passed = deadline.passed();
        tokio::pin!(passed);
        loop {
            // What was heard first, as a timeout would: a wake already
            // there when the deadline comes still wakes.
            tokio::select! {
                biased;
                heard = self.next() => {
                    if wakes(&heard?, &concerns) {
                        return Ok(true);
                    }
                }
                () = &mut passed => return Ok(false),
            }
        }
    }
}

/// Whether `heard` is a reason for a waiter to look again.
fn wakes(heard: &Heard, concerns: &impl Fn(&str, &str) -> bool) -> bool {
    match heard {
        Heard::Recheck | Heard::Resumed => true,
        // The recheck that follows a reconnect is what wakes the waiter.
        Heard::Lost => false,
        Heard::Signal { channel, payload } => concerns(channel, payload),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::*;

    fn signal(channel: &'static str, payload: &str) -> Heard {
        Heard::Signal { channel, payload: payload.into() }
    }

    #[test]
    fn a_recheck_wakes_every_waiter() {
        assert!(wakes(&Heard::Recheck, &|_: &str, _: &str| false));
        assert!(wakes(&Heard::Resumed, &|_: &str, _: &str| false));
    }

    #[test]
    fn a_signal_wakes_only_the_waiter_it_concerns() {
        let concerns = |c: &str, p: &str| c == "a" && p == "x";
        assert!(wakes(&signal("a", "x"), &concerns));
        assert!(!wakes(&signal("a", "y"), &concerns));
        assert!(!wakes(&signal("b", "x"), &concerns));
    }

    #[tokio::test]
    async fn clearing_forgets_what_was_heard_and_keeps_listening() {
        let (tx, rx) = broadcast::channel(8);
        let mut subscription = Subscription::from(rx);
        tx.send(signal("a", "x")).unwrap();
        tx.send(Heard::Recheck).unwrap();
        subscription.clear().unwrap();
        tx.send(signal("a", "y")).unwrap();
        assert_eq!(subscription.next().await.unwrap(), signal("a", "y"));
        drop(tx);
        assert!(subscription.clear().is_err(), "a stopped watch is loud");
    }

    /// A held wait ends the moment its copy starts stopping, long before
    /// its deadline, answering as the deadline would; a wait on a copy
    /// that runs waits its whole deadline, and one whose copy was already
    /// stopping ends at once.
    #[tokio::test(start_paused = true)]
    async fn a_held_wait_ends_as_its_copy_starts_stopping() {
        let (tx, rx) = broadcast::channel(8);
        let stopping = crate::stopping::Stopping::new();
        let held = Deadline::at(Instant::now() + Duration::from_secs(60)).or_stop(&stopping);
        let mut subscription = Subscription::from(rx);
        let started = Instant::now();
        let waiting = tokio::spawn(async move { subscription.woken_before(held, |_: &str, _: &str| false).await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waiting.is_finished(), "a copy that runs keeps holding");
        stopping.begin();
        assert!(!waiting.await.unwrap().unwrap(), "ended as its deadline would");
        assert_eq!(started.elapsed(), Duration::from_secs(1), "at the stop, not the deadline");

        let mut subscription = Subscription::from(tx.subscribe());
        let started = Instant::now();
        let held = Deadline::at(Instant::now() + Duration::from_secs(60)).or_stop(&stopping);
        assert!(!subscription.woken_before(held, |_: &str, _: &str| false).await.unwrap());
        assert_eq!(started.elapsed(), Duration::ZERO, "already stopping");

        let started = Instant::now();
        let unheld = Deadline::at(Instant::now() + Duration::from_secs(60));
        assert!(!subscription.woken_before(unheld, |_: &str, _: &str| false).await.unwrap());
        assert_eq!(started.elapsed(), Duration::from_secs(60), "a wait not held for a caller ignores the stop");
    }
}
