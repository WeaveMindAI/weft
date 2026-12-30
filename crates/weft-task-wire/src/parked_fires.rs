//! An event as it waits in its trigger's queue, and when it is tried
//! again: what a worker's door and the install's door both hand to the
//! one park (`weft_task_store::parked_fires::park`, which owns the
//! `parked_fire` table).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use weft_core::instance::InstanceId;

/// The channel an event parked for a trigger is announced on, with its
/// project's id, and an answer handed to a run a worker drives, with that
/// run (`crate::runs::run_payload`): the dispatcher's drain wakes on it,
/// and the broker pushes the second down the line of the run's worker,
/// which then reads the run's answers.
// SYNC: PARKED_FIRE_CHANNEL <-> 'weft_parked_fire' in parked_fire_notify (weft_task_store::parked_fires::GROUP), weft_broker_client::line::LINE_CHANNELS, crates/weft-broker/src/line.rs (audience)
pub const PARKED_FIRE_CHANNEL: &str = "weft_parked_fire";

pub use weft_core::door_fire::{UnclockedWait, WaitsOn};

/// What a queued event waits on that no clock brings, as
/// `parked_fire.waits_for` holds it (`<kind>: <reason>`): a value its
/// instance has not given, infra the run reads, connections the install
/// has not picked, or a hand-over that kept failing ([`UnclockedWait`]).
/// Shown per trigger by `weft status` and `ctx.instances().list()`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct WaitsFor {
    pub on: UnclockedWait,
    /// Why, as whoever parked it said (an instance's refusal names each
    /// field; a failure is its error).
    pub reason: String,
}

impl WaitsFor {
    /// What it waits on, for the kinds a clock does not bring.
    pub fn new(on: WaitsOn, reason: &str) -> Option<Self> {
        on.unclocked().map(|on| WaitsFor { on, reason: reason.to_string() })
    }

    /// Read `parked_fire.waits_for`.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let (kind, reason) = text.split_once(": ").ok_or_else(|| anyhow::anyhow!("'{text}' names no kind"))?;
        WaitsOn::parse(kind)
            .and_then(|on| Self::new(on, reason))
            .ok_or_else(|| anyhow::anyhow!("'{kind}' is nothing a queued event waits on without a clock"))
    }
}

impl From<WaitsFor> for String {
    fn from(waits: WaitsFor) -> String {
        format!("{}: {}", waits.on.as_str(), waits.reason)
    }
}

impl TryFrom<String> for WaitsFor {
    type Error = anyhow::Error;
    fn try_from(text: String) -> anyhow::Result<Self> {
        Self::parse(&text)
    }
}

/// Seconds after which a hand-over that failed is tried again, in a row:
/// past the last, the event stops ([`WaitsOn::Failure`]).
const FAILURE_RETRIES_SECS: [i64; 2] = [5, 20];

/// How many times a worker of the project coming alive starts a stopped
/// queue again when nothing is taken in between: three, as many as the
/// hand-overs in a row that stop it. One worker that starts and does not
/// take the event can be chance (a slow start, a machine under load);
/// three in a row say the program cannot serve it, and each further try
/// would start that program once more, for ever, on an install nobody
/// uses. Past them only what a person does starts the queue again.
pub const WORKER_BACK_RESTARTS: u32 = 3;

/// The `failures` of a stopped head from which a worker coming alive no
/// longer starts its queue again: the hand-overs that stopped it, then
/// [`WORKER_BACK_RESTARTS`] more that each failed. The count is of
/// failures in a row, so an event taken (the next head starts at none)
/// or one that waited on anything else sets it back.
pub const STOPPED_FOR_GOOD_AT: u32 = FAILURE_RETRIES_SECS.len() as u32 + 1 + WORKER_BACK_RESTARTS;

/// What the reason of a head stopped for good ends with: shown on its
/// trigger by `weft status`.
pub const STOPPED_FOR_GOOD: &str = "a worker of the project came back several times and it failed each time, so a worker coming back \
                                    no longer tries it: fix what fails, then run `weft activate`, or build the project again";

/// When, and on what, a queued event is tried again: the columns a park
/// writes and a drain stamps on a head it could not hand over.
#[derive(Debug, Clone, PartialEq)]
pub struct Turn {
    pub attempts: u32,
    pub not_before: i64,
    pub waits_for: Option<WaitsFor>,
    pub failures: u32,
}

impl Turn {
    /// The turn of an event that waited for room `attempts` times and
    /// failed `failures` times in a row before, and now waits on `on`
    /// for `reason`, at `now` (unix seconds):
    ///   - room or its trigger: after its backoff, which grows with each
    ///     wait (the sweep leaves a parked trigger's queue alone, and the
    ///     activation that brings it back hands it over whatever its
    ///     clock says);
    ///   - its instance, infra or picks: on that, never on a clock;
    ///   - a failure: [`FAILURE_RETRIES_SECS`] later, and past the last
    ///     it stops until something that may fix it hands it over; from
    ///     [`STOPPED_FOR_GOOD_AT`] failures its reason says a worker
    ///     coming back is no longer one of those.
    pub fn next(attempts: u32, failures: u32, on: WaitsOn, reason: &str, now: i64) -> Self {
        match on {
            WaitsOn::Room | WaitsOn::Trigger => {
                let attempts = attempts.saturating_add(1);
                Turn { attempts, not_before: now + park_backoff_secs(attempts), waits_for: None, failures: 0 }
            }
            WaitsOn::Instance | WaitsOn::Infra | WaitsOn::Picks => Turn { attempts, not_before: now, waits_for: WaitsFor::new(on, reason), failures: 0 },
            WaitsOn::Failure => {
                let failures = failures.saturating_add(1);
                match usize::try_from(failures - 1).ok().and_then(|tried| FAILURE_RETRIES_SECS.get(tried)) {
                    Some(after) => Turn { attempts, not_before: now + after, waits_for: None, failures },
                    None if failures >= STOPPED_FOR_GOOD_AT => {
                        Turn { attempts, not_before: now, waits_for: WaitsFor::new(on, &format!("{reason} ({STOPPED_FOR_GOOD})")), failures }
                    }
                    None => Turn { attempts, not_before: now, waits_for: WaitsFor::new(on, reason), failures },
                }
            }
        }
    }
}

/// An event as it waits in its trigger's queue: what
/// `weft_task_store::parked_fires::park` writes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Waiting {
    /// The event's identity: the run it starts is
    /// `weft_core::door_fire::run_of_fire(fire_id)`, so an event handed
    /// over again (a drain retried after a crash, a park that raced its
    /// own start) is born once.
    pub fire_id: uuid::Uuid,
    /// What the trigger wakes with.
    pub payload: Value,
    /// Who sent it, for a trigger somebody outside calls
    /// (`weft_core::door_fire::DoorFire::caller`): what its per-caller
    /// limit counts when it is handed over.
    pub caller: Option<String>,
    /// The instance whose run sent it
    /// (`weft_core::door_fire::DoorFire::sender_instance`).
    pub sender_instance: Option<InstanceId>,
    /// How many times it waited for room to run. Drives the backoff
    /// ([`park_backoff_secs`]).
    pub attempts: u32,
    /// Not handed over before this instant (unix seconds).
    pub not_before: i64,
    /// Set while it waits on something no clock brings ([`WaitsFor`]).
    pub waits_for: Option<WaitsFor>,
    /// How many hand-overs of it failed in a row.
    pub failures: u32,
    /// An answer (`is_resume`) that is a person skipping the wait, not a
    /// value: `payload` is then null and unread. Always false for an
    /// entry's event.
    pub skipped: bool,
}

impl Waiting {
    /// The answer this is, when it answers a waiting run.
    pub fn answer(&self) -> weft_core::primitive::WaitAnswer {
        stored_answer(self.payload.clone(), self.skipped)
    }
}

/// An answer as a row holds it (`payload`, `skipped`) and back: the one
/// spelling of a skip in this table.
pub fn answer_row(answer: &weft_core::primitive::WaitAnswer) -> (Value, bool) {
    match answer {
        weft_core::primitive::WaitAnswer::Given { value } => (value.clone(), false),
        weft_core::primitive::WaitAnswer::Skipped => (Value::Null, true),
    }
}

/// A stored answer as the run takes it: a skip, or the value given.
pub fn stored_answer(payload: Value, skipped: bool) -> weft_core::primitive::WaitAnswer {
    match skipped {
        true => weft_core::primitive::WaitAnswer::Skipped,
        false => weft_core::primitive::WaitAnswer::Given { value: payload },
    }
}

/// Seconds an event waits before its `attempts`-th try for room: 1, 2,
/// 4, ... doubling, capped at five minutes. Room comes back as the
/// program's runs end or a limit's window does, so the first try is
/// almost at once; one that keeps finding none settles at the cap, and
/// the dispatcher's parked-fire sweep picks it up when due.
pub fn park_backoff_secs(attempts: u32) -> i64 {
    const CAP_SECS: i64 = 300;
    if attempts == 0 {
        return 0;
    }
    1i64.checked_shl(attempts - 1).unwrap_or(CAP_SECS).min(CAP_SECS)
}

fn now_unix() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64)
}

/// An event that could not become a run now, as it waits: it waited for
/// room `attempts` times before, and now waits on `on` for `reason`
/// ([`Turn::next`]). A wait no clock brings is said here and not written
/// by the park (`weft_task_store::parked_fires::park`).
pub fn waiting(
    fire_id: uuid::Uuid,
    payload: Value,
    caller: Option<String>,
    sender_instance: Option<InstanceId>,
    attempts: u32,
    on: WaitsOn,
    reason: &str,
) -> Waiting {
    let Turn { attempts, not_before, waits_for, failures } = Turn::next(attempts, 0, on, reason, now_unix());
    Waiting { fire_id, payload, caller, sender_instance, attempts, not_before, waits_for, failures, skipped: false }
}

/// An answer to a waiting run, as it waits until the run can take it: a
/// value, or a person's skip. Handed over as soon as its run's trigger
/// takes work.
pub fn waiting_answer(fire_id: uuid::Uuid, answer: weft_core::primitive::WaitAnswer) -> Waiting {
    let (payload, skipped) = answer_row(&answer);
    Waiting { fire_id, payload, caller: None, sender_instance: None, attempts: 0, not_before: now_unix(), waits_for: None, failures: 0, skipped }
}

#[cfg(test)]
mod park_backoff_tests {
    use super::*;

    /// 1, 2, 4, ... doubling from the first failed route, capped at five
    /// minutes, and never overflowing on an absurd count.
    #[test]
    fn backoff_doubles_from_one_second_and_caps() {
        assert_eq!(park_backoff_secs(0), 0);
        assert_eq!(park_backoff_secs(1), 1);
        assert_eq!(park_backoff_secs(2), 2);
        assert_eq!(park_backoff_secs(5), 16);
        assert_eq!(park_backoff_secs(9), 256);
        assert_eq!(park_backoff_secs(10), 300);
        assert_eq!(park_backoff_secs(40), 300);
        assert_eq!(park_backoff_secs(u32::MAX), 300);
    }

    /// An event waiting for room or its trigger waits its backoff, longer
    /// each time; one waiting on its instance, its infra or its picks is
    /// never due on a clock.
    #[test]
    fn an_event_waits_on_what_parked_it() {
        let now = 1_000;
        let room = Turn::next(3, 0, WaitsOn::Room, "full", now);
        assert_eq!((room.attempts, room.not_before, room.waits_for), (4, now + 8, None));
        let trigger = Turn::next(3, 2, WaitsOn::Trigger, "parked", now);
        assert_eq!(trigger, Turn { attempts: 4, not_before: now + 8, waits_for: None, failures: 0 }, "a failure streak ends");
        for (on, unclocked) in [
            (WaitsOn::Instance, UnclockedWait::Instance),
            (WaitsOn::Infra, UnclockedWait::Infra),
            (WaitsOn::Picks, UnclockedWait::Picks),
        ] {
            let turn = Turn::next(3, 0, on, "why", now);
            assert_eq!(turn.waits_for, Some(WaitsFor { on: unclocked, reason: "why".into() }));
            assert_eq!(turn.attempts, 3, "waiting on an event is no try for room");
        }
    }

    /// A hand-over that fails is tried again after 5 then 20 seconds,
    /// and the third failure in a row stops it until something hands it
    /// over.
    #[test]
    fn a_failing_event_tries_twice_more_then_stops() {
        let now = 1_000;
        let first = Turn::next(0, 0, WaitsOn::Failure, "unreachable", now);
        assert_eq!((first.failures, first.not_before, first.waits_for), (1, now + 5, None));
        let second = Turn::next(0, first.failures, WaitsOn::Failure, "unreachable", now);
        assert_eq!((second.failures, second.not_before, second.waits_for), (2, now + 20, None));
        let third = Turn::next(0, second.failures, WaitsOn::Failure, "unreachable", now);
        assert_eq!(third.waits_for, Some(WaitsFor { on: UnclockedWait::Failure, reason: "unreachable".into() }));
        // Each start through a worker coming back that fails counts on,
        // and the one that uses the last of them says what is left to do.
        let mut turn = third;
        while turn.failures + 1 < STOPPED_FOR_GOOD_AT {
            turn = Turn::next(0, turn.failures, WaitsOn::Failure, "unreachable", now);
            assert_eq!(turn.waits_for.as_ref().map(|waits| waits.reason.as_str()), Some("unreachable"));
        }
        let last = Turn::next(0, turn.failures, WaitsOn::Failure, "unreachable", now);
        assert_eq!(last.failures, STOPPED_FOR_GOOD_AT);
        assert_eq!(last.waits_for.map(|waits| waits.reason), Some(format!("unreachable ({STOPPED_FOR_GOOD})")));
    }

    /// What an event waits on reads back as it was written, and nothing
    /// a clock brings is ever written.
    #[test]
    fn waits_for_reads_back_as_written() {
        let waits = WaitsFor::new(WaitsOn::Instance, "instance 'ada' at 'answer': 'key' is not filled").unwrap();
        let text = String::from(waits.clone());
        assert_eq!(text, "instance: instance 'ada' at 'answer': 'key' is not filled");
        assert_eq!(WaitsFor::parse(&text).unwrap(), waits);
        assert!(WaitsFor::new(WaitsOn::Room, "full").is_none());
        assert!(WaitsFor::parse("room: full").is_err());
        assert!(WaitsFor::parse("no kind").is_err());
    }

    /// A park reads back on the broker as the worker sent it, what it
    /// waits on included.
    #[test]
    fn a_park_reads_back_as_sent() {
        let now = waiting(uuid::Uuid::nil(), Value::Null, None, None, 0, WaitsOn::Picks, "pick a connection");
        let wire = serde_json::to_value(&now).unwrap();
        assert_eq!(wire["waits_for"], serde_json::json!("picks: pick a connection"));
        assert_eq!(serde_json::from_value::<Waiting>(wire).unwrap(), now);
    }
}
