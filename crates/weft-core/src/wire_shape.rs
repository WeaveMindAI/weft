//! A call to the broker whose JSON parses but is not in the shape the
//! broker reads, and how the broker answers it.
//!
//! An update runs with every part of weft switched off, so the install's
//! roles always run one weft. A worker is the exception: its program image
//! is the one the weft of its project's last build built, until the
//! project is resynced. When an update changed a message a worker sends
//! the broker, its body still parses as JSON but no longer as the type the
//! broker takes. The broker reads every call one way, `weft_broker::wire_shape::Json` (and
//! `Query` for a query string), and answers one of another shape one
//! way: [`UNREADABLE_SHAPE`], with a body naming the fix
//! ([`unreadable_shape`]), which the worker's client turns into
//! `weft_broker_client::WorkerOutdated`. The broker also says it in its own
//! log, at most once every [`SAY_EVERY`] for each sender ([`OnceAWhile`]):
//! a busy route of an outdated worker is refused on every call, and one
//! line now and then says it all.

use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use lru::LruCache;
use serde::de::DeserializeOwned;

/// The status a call whose body is JSON but not in the shape its reader
/// reads is answered (a field of another type, one missing, a variant it
/// does not know). `426 Upgrade Required` says what is true: one side has
/// to be brought up to date before this call can work, and no other
/// answer of weft's own parts uses it, so the status alone tells the
/// sender which answer this is.
// SYNC: UNREADABLE_SHAPE <-> crates/weft-broker/src/wire.rs (the broker's answer), crates/weft-broker-client/src/client.rs (WorkerOutdated), crates/weft-engine/src/storage.rs (status_err)
pub const UNREADABLE_SHAPE: http::StatusCode = http::StatusCode::UPGRADE_REQUIRED;

/// The body of the broker's [`UNREADABLE_SHAPE`] answer: what happened,
/// the fix, and what could not be read (`why`, serde's own words).
pub fn unreadable_shape(why: &str) -> String {
    format!(
        "this request is in a shape this weft does not read, so it most likely comes from a worker an older weft built: \
         run `weft resync` on its project to rebuild it ({why})"
    )
}

/// Why a body did not read.
#[derive(Debug)]
pub enum Unreadable {
    /// It is not JSON at all (cut short, not text): no weft sends that,
    /// so it is the caller's own mistake, answered `400`.
    NotJson(serde_json::Error),
    /// JSON of another shape: [`UNREADABLE_SHAPE`].
    OtherShape(serde_json::Error),
}

/// `bytes` read as a `T`, or why not.
pub fn read_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Unreadable> {
    serde_json::from_slice(bytes).map_err(|e| match e.classify() {
        serde_json::error::Category::Data => Unreadable::OtherShape(e),
        _ => Unreadable::NotJson(e),
    })
}

/// How often a log says that one sender's calls do not read.
pub const SAY_EVERY: Duration = Duration::from_secs(600);

/// How many senders a [`OnceAWhile`] remembers having said. Bounded, so
/// a flood of senders cannot grow its memory; one forgotten is said again.
const KEPT: usize = 1024;

/// When a log last said a thing for each key (a sender, a project),
/// so it says it at most once every while. Only a thing to say touches
/// it: a call that went right never does.
pub struct OnceAWhile<K: Hash + Eq> {
    every: Duration,
    said: Mutex<LruCache<K, Instant>>,
}

impl<K: Hash + Eq> OnceAWhile<K> {
    /// Says each key's thing at most once every `every`.
    pub fn new(every: Duration) -> Self {
        Self { every, said: Mutex::new(LruCache::new(NonZeroUsize::new(KEPT).expect("non-zero"))) }
    }

    /// Whether to say it for `key` now, marking it said.
    pub fn now(&self, key: K) -> bool {
        self.at(key, Instant::now())
    }

    /// Whether to say it for `key` at `now`, marking it said.
    pub fn at(&self, key: K, now: Instant) -> bool {
        let mut said = self.said.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if said.get(&key).is_some_and(|at| now.duration_since(*at) < self.every) {
            return false;
        }
        said.put(key, now);
        true
    }
}

impl<K: Hash + Eq> Default for OnceAWhile<K> {
    /// Once every [`SAY_EVERY`].
    fn default() -> Self {
        Self::new(SAY_EVERY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_body_of_another_shape_is_told_from_one_that_is_not_json() {
        assert!(matches!(read_json::<Vec<u32>>(br#"{"a":1}"#), Err(Unreadable::OtherShape(_))));
        assert!(matches!(read_json::<Vec<u32>>(br#"[1,"#), Err(Unreadable::NotJson(_))));
        assert!(matches!(read_json::<Vec<u32>>(b"not json"), Err(Unreadable::NotJson(_))));
        assert_eq!(read_json::<Vec<u32>>(b"[1,2]").unwrap(), vec![1, 2]);
    }

    #[test]
    fn the_answer_names_the_fix() {
        assert!(unreadable_shape("x").contains("`weft resync`"));
    }

    #[test]
    fn each_key_is_said_once_a_while() {
        let said = OnceAWhile::new(SAY_EVERY);
        let now = Instant::now();
        assert!(said.at(1, now));
        assert!(!said.at(1, now + Duration::from_secs(1)));
        assert!(said.at(2, now + Duration::from_secs(1)), "another key is said on its own");
        assert!(said.at(1, now + SAY_EVERY), "said again once the while is over");
    }
}
