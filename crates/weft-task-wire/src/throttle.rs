//! Counting what holds a process back and saying it without flooding its
//! log: a wait for a database connection (`weft_task_store::throttle`,
//! which also writes the count down), a call the broker answered busy
//! (`weft_broker_client`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How often a process says it is being held back, at most: once at the
/// first wait, then once this long after with the waits since.
pub const SAY_EVERY: Duration = Duration::from_secs(60);

/// Waits counted in one process, said at most once a [`SAY_EVERY`].
pub struct Tally {
    waits: AtomicU64,
    /// When the waits were last said; `None` before the first.
    said: Mutex<Option<Instant>>,
}

impl Tally {
    pub const fn new() -> Self {
        Self { waits: AtomicU64::new(0), said: Mutex::new(None) }
    }

    /// Count one wait at `now`. Answers the waits to say, counting this
    /// one, when it is time to say them ([`due`]); `None` otherwise.
    pub fn note(&self, now: Instant) -> Option<u64> {
        self.waits.fetch_add(1, Ordering::Relaxed);
        let mut said = self.said.lock().expect("throttle tally");
        if !due(*said, now) {
            return None;
        }
        *said = Some(now);
        Some(self.waits.swap(0, Ordering::Relaxed))
    }
}

impl Default for Tally {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether waits are said at `now`, last said at `said`: the first at
/// once, then once a [`SAY_EVERY`].
pub fn due(said: Option<Instant>, now: Instant) -> bool {
    said.is_none_or(|said| now.saturating_duration_since(said) >= SAY_EVERY)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The first wait is said at once; the ones after it within a minute
    /// are only counted, and said together with the one that comes a
    /// minute on.
    #[test]
    fn waits_are_said_at_once_then_once_a_minute_with_their_count() {
        let tally = Tally::new();
        let start = Instant::now();
        assert_eq!(tally.note(start), Some(1), "the first is said at once");
        for s in 1..60 {
            assert_eq!(tally.note(start + Duration::from_secs(s)), None, "within the minute: counted only");
        }
        assert_eq!(tally.note(start + SAY_EVERY), Some(60), "a minute on: every wait since, this one with them");
        assert_eq!(tally.note(start + SAY_EVERY + Duration::from_secs(1)), None);
    }

    #[test]
    fn a_wait_is_due_first_and_then_a_minute_after_the_last_said() {
        let now = Instant::now();
        assert!(due(None, now));
        assert!(!due(Some(now), now + SAY_EVERY - Duration::from_millis(1)));
        assert!(due(Some(now), now + SAY_EVERY));
    }
}
