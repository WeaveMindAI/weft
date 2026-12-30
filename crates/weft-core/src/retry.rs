//! Trying a node again after a failure that may pass by itself (`_retry`).
//!
//! Four things live here, and nothing else knows them:
//! - what a program writes ([`Policy`], read off the reserved
//!   [`CONFIG_KEY`] of a node's config) and its bounds, which make an
//!   endless retry impossible to write;
//! - what a failure says about itself ([`Temporary`], carried by
//!   [`crate::error::WeftError::Temporary`]), and how weft's own doors
//!   read it off an HTTP answer or a transport error, never off a
//!   message's words;
//! - what a try did, or may have done, that a new one would do again
//!   ([`Effects`]);
//! - the one decision ([`decide`]): try again after how long, or fail
//!   now and why.
//!
//! The rule behind all of it: a try is followed by another only when weft
//! KNOWS nothing outside was done, or the node's author said doing it
//! twice is safe. Whatever is not known is final, and the failure names
//! it.
//!
//! How a try is run again is the engine's (`weft-engine` `run_driver.rs`):
//! the firing waits on a timer like any wait of the run, then its body
//! runs again from the top, as a paused one does.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The reserved config key a node's retry is written under. The ONE
/// definition: the compiler's reserved-key list and its checks, and the
/// engine's reader, all name this.
// SYNC: CONFIG_KEY <-> packages/weft-graph/src/webview/lib/node-retry.ts (RETRY_CONFIG_KEY)
pub const CONFIG_KEY: &str = "_retry";

/// The most tries a node may ask for beyond its first.
// SYNC: MAX_TIMES, DEFAULT_LONGEST_WAIT_SECS, MAX_LONGEST_WAIT_SECS <->
// packages/weft-graph/src/webview/lib/node-retry.ts (same names)
pub const MAX_TIMES: u32 = 10;
/// The longest one wait between two tries when the node names none.
pub const DEFAULT_LONGEST_WAIT_SECS: u64 = 300;
/// The longest wait a node may name: a day.
pub const MAX_LONGEST_WAIT_SECS: u64 = 86_400;
/// The wait before the second try, doubling for each one after.
pub const FIRST_WAIT: Duration = Duration::from_secs(1);

/// What a node's `_retry` asks for: `_retry: 3`, or
/// `_retry: { times: 3, longestWaitSecs: 600 }`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    /// How many more tries after the first (1 to [`MAX_TIMES`]).
    pub times: u32,
    /// The longest one wait between two tries, in seconds.
    pub longest_wait_secs: u64,
}

impl Policy {
    /// Read a written `_retry`, refusing anything out of bounds with
    /// what to write instead.
    pub fn parse(value: &Value) -> Result<Self, String> {
        let times_of = |value: &Value| -> Result<u32, String> {
            match value.as_u64() {
                Some(times) if (1..=u64::from(MAX_TIMES)).contains(&times) => Ok(times as u32),
                _ => Err(format!(
                    "the number of extra tries must be a whole number from 1 to {MAX_TIMES}, and is {value}. \
                     To not retry at all, leave `{CONFIG_KEY}` out"
                )),
            }
        };
        match value {
            Value::Number(_) => Ok(Self { times: times_of(value)?, longest_wait_secs: DEFAULT_LONGEST_WAIT_SECS }),
            Value::Object(fields) => {
                if let Some(unknown) = fields.keys().find(|key| !matches!(key.as_str(), "times" | "longestWaitSecs")) {
                    return Err(format!("'{unknown}' is not a field of `{CONFIG_KEY}`: it takes `times` and `longestWaitSecs`"));
                }
                let times = times_of(fields.get("times").ok_or_else(|| format!("`{CONFIG_KEY}` written with braces needs `times`"))?)?;
                let longest_wait_secs = match fields.get("longestWaitSecs") {
                    None => DEFAULT_LONGEST_WAIT_SECS,
                    Some(secs) => match secs.as_u64() {
                        Some(secs) if (1..=MAX_LONGEST_WAIT_SECS).contains(&secs) => secs,
                        _ => {
                            return Err(format!(
                                "`longestWaitSecs` must be a whole number of seconds from 1 to {MAX_LONGEST_WAIT_SECS} (a day), and is {secs}"
                            ))
                        }
                    },
                };
                Ok(Self { times, longest_wait_secs })
            }
            other => Err(format!(
                "`{CONFIG_KEY}` takes the number of extra tries (`{CONFIG_KEY}: 3`), or \
                 `{CONFIG_KEY}: {{ \"times\": 3, \"longestWaitSecs\": 600 }}` to also say the longest wait between two tries; found {other}"
            )),
        }
    }

    /// How many times the node runs at most.
    pub fn tries(&self) -> u32 {
        self.times + 1
    }

    pub fn longest_wait(&self) -> Duration {
        Duration::from_secs(self.longest_wait_secs)
    }
}

/// What a failure that may pass by itself says about itself: the typed
/// fact a retry is decided on. Its fields are private, so one saying that
/// nothing was done comes from two places only: weft's own doors, which
/// saw the refusal, and a node about its own failure
/// ([`Self::nothing_done`], [`crate::error::temporary`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Temporary {
    retry_after: Option<Duration>,
    /// The call that failed is taken as having done nothing. What a lost
    /// call may have done stands in the try's [`Effects`], marked by the
    /// layer that sent it.
    refused: bool,
    /// What weft does not know and nothing marks, finishing "not tried
    /// again: ...".
    unknown: Option<&'static str>,
}

/// What a node says with [`Temporary::maybe_done`].
const ANSWER_LOST: &str = "the answer was lost after the request went out, so it may have been carried out";

impl Temporary {
    /// It was refused for now, and nothing was done: said by whoever saw
    /// the refusal. A new try may follow.
    pub const fn nothing_done() -> Self {
        Self { retry_after: None, refused: true, unknown: None }
    }

    /// The request went out and its answer was lost, so it may have been
    /// carried out: tried again only on a node that says doing it twice
    /// is safe (`features.safeToRepeat`).
    pub const fn maybe_done() -> Self {
        Self::not_known(ANSWER_LOST)
    }

    pub(crate) const fn not_known(what: &'static str) -> Self {
        Self { retry_after: None, refused: false, unknown: Some(what) }
    }

    /// A call whose layer marks in the try's [`Effects`] what it may have
    /// done: `refused` when it is known to have done nothing.
    #[cfg(feature = "runtime")]
    pub(crate) const fn marked(refused: bool) -> Self {
        Self { retry_after: None, refused, unknown: None }
    }

    /// The same fact of a call that is harmless to make again.
    #[cfg(feature = "runtime")]
    pub(crate) const fn harmless(self) -> Self {
        Self { unknown: None, ..self }
    }

    /// Whoever refused asked to be left alone this long (`Retry-After`).
    pub const fn after(self, wait: Duration) -> Self {
        Self { retry_after: Some(wait), ..self }
    }

    pub const fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// Whether the call that failed is taken as having done nothing: it was
    /// turned away, or answered 503.
    pub const fn is_refusal(&self) -> bool {
        self.refused
    }

    /// What weft does not know about it, in words.
    pub const fn unknown(&self) -> Option<&'static str> {
        self.unknown
    }

    /// A node failure carrying `message` and this fact.
    pub fn failure(self, message: impl std::fmt::Display) -> crate::error::WeftError {
        crate::error::WeftError::Temporary { message: message.to_string(), fact: self }
    }
}

/// A program call a try made whose id names what it makes (a run it
/// starts, a project it declares: `ProgramCall::names_its_result`), as the
/// next try is held to it ([`FailedTry::calls`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MadeCall {
    /// The call's place among its firing's program calls.
    pub number: u32,
    /// The call's name, for the message.
    pub name: String,
    /// What it asked, as a digest.
    pub content: String,
}

/// One try of a firing that failed and was followed by another: what
/// the run's record keeps of it (`RunEvent::NodeTryFailed`), and what
/// the views show.
// SYNC: FailedTry <-> packages/weft-graph/src/protocol.ts RetryWait, crates/weft-core/src/live_event.rs DispatcherEvent::NodeTryFailed
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedTry {
    /// Which try failed, counted from 1.
    pub attempt: u32,
    /// How many tries the node gets in all.
    pub tries: u32,
    pub error: String,
    /// How long the firing waits before its next try.
    pub wait_ms: u64,
    pub at_unix: u64,
    /// The program calls the firing's tries made that name what they make:
    /// the next try makes the same ones, and finds what those made. After
    /// any other call that changes something there is no next try.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub calls: Vec<MadeCall>,
}

/// What to do about a failed try.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Run the body again once `wait` has passed.
    Again { wait: Duration },
    /// The failure stands. `note` says why no try follows, for the
    /// person reading the failure.
    Final { note: String },
}

/// A try that failed, as [`decide`] looks at it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Tried<'a> {
    /// How many of the firing's tries failed before this one.
    pub failed_before: u32,
    /// What the failure says about itself, `None` for one that would not
    /// pass by itself.
    pub fact: Option<&'a Temporary>,
    /// What the node says about itself (`features.safeToRepeat`).
    pub safe_to_repeat: bool,
    /// What this try gave the rest of the run that cannot be taken back
    /// (an output sent, a stream item taken), finishing "this try had
    /// already ...". Nothing excuses it.
    pub left_behind: Option<&'a str>,
    /// What this try did outside the run that a new one would do again
    /// ([`Effects::first`]), or may, said the same way. A node whose work
    /// is safe to do twice is excused.
    pub did: Option<&'a str>,
}

/// What a node's author can do about a failure that is final because of
/// what the try did, or may have done.
const WAYS_OUT: &str = "The node's author can have it tried again by saying that doing its work twice is safe \
     (`features.safeToRepeat` in its metadata.json for the whole node, `weft::retry::SafeToRepeat` on one request), or \
     by keeping its progress, so a new try carries on after what is done (`once` on what `ctx.keep` gives)";

/// Decide what follows a try that failed, for a node that set `_retry`.
/// `roll`: a number in `0.0..1.0`, the randomness of the wait, rolled by
/// the caller so this stays a pure function.
pub fn decide(policy: &Policy, tried: &Tried<'_>, roll: f64) -> Verdict {
    let Tried { failed_before, fact, safe_to_repeat, left_behind, did } = *tried;
    if failed_before >= policy.times {
        let tries = policy.tries();
        return Verdict::Final { note: format!("try {tries} of {tries}") };
    }
    let Some(fact) = fact else {
        return Verdict::Final { note: "not tried again: this failure would not pass by itself".into() };
    };
    if let Some(what) = left_behind {
        return Verdict::Final { note: format!("not tried again: this try had already {what}") };
    }
    if let Some(unknown) = fact.unknown.filter(|_| !safe_to_repeat) {
        return Verdict::Final { note: format!("not tried again: {unknown}. {WAYS_OUT}") };
    }
    if let Some(what) = did.filter(|_| !safe_to_repeat) {
        return Verdict::Final {
            note: format!("not tried again: a new try runs the whole node again, and this one had already {what}. {WAYS_OUT}"),
        };
    }
    let longest = policy.longest_wait();
    if let Some(asked) = fact.retry_after.filter(|asked| asked.as_secs() > MAX_LONGEST_WAIT_SECS) {
        return Verdict::Final {
            note: format!(
                "not tried again: the service asked to be left alone for {} s, longer than weft waits between two \
                 tries ({MAX_LONGEST_WAIT_SECS} s, a day)",
                asked.as_secs()
            ),
        };
    }
    if let Some(asked) = fact.retry_after.filter(|asked| *asked > longest) {
        return Verdict::Final {
            note: format!(
                "not tried again: the service asked to be left alone for {} s, longer than this node's longest wait of \
                 {} s; to wait that long, write `{CONFIG_KEY}: {{ \"times\": {}, \"longestWaitSecs\": {} }}`",
                asked.as_secs(),
                policy.longest_wait_secs,
                policy.times,
                asked.as_secs().max(1),
            ),
        };
    }
    let wait = own_wait(failed_before, longest, roll);
    Verdict::Again { wait: fact.retry_after.map_or(wait, |asked| asked.max(wait)) }
}

/// The wait weft picks before the try after `failed_before` failed ones:
/// [`FIRST_WAIT`] doubling per failed try, never over `longest`, the
/// upper half of it random (`roll` in `0.0..1.0`) so many runs refused
/// at once do not all come back at once.
fn own_wait(failed_before: u32, longest: Duration, roll: f64) -> Duration {
    let doubled = FIRST_WAIT.saturating_mul(2u32.saturating_pow(failed_before.min(30)));
    let ceiling = doubled.min(longest);
    let half = ceiling / 2;
    half + half.mul_f64(roll.clamp(0.0, 1.0))
}

/// The number a retry's wait takes among its firing's waits
/// (`RunEvent::SuspensionRegistered.wait_index`), for the wait after try
/// `attempt` (from 1). Counted down from the top, where a body's own
/// waits (counted up from zero, `crate::run::saved::Counters`) never
/// reach, so a body run again never meets it under one of its own
/// numbers.
pub fn wait_index(attempt: u32) -> u32 {
    u32::MAX - attempt
}

/// Whether a wait numbered `wait_index` is a retry's ([`wait_index`]).
pub fn is_retry_wait(wait_index: u32) -> bool {
    wait_index >= u32::MAX - (MAX_TIMES + 1)
}

/// What a person reads about a failed try that is followed by another.
// SYNC: waiting_line, human_wait <-> packages/weft-graph/src/webview/lib/node-retry.ts waitingLine, humanWait
pub fn waiting_line(tried: &FailedTry) -> String {
    format!(
        "try {} of {} failed, next try in {}: {}",
        tried.attempt,
        tried.tries,
        human_wait(tried.wait_ms),
        tried.error
    )
}

/// A wait in the unit a person would say it in.
pub fn human_wait(wait_ms: u64) -> String {
    match wait_ms {
        ms if ms < 1_000 => format!("{ms} ms"),
        ms if ms < 120_000 => format!("{} s", ms.div_ceil(1_000)),
        ms => format!("{} min", ms.div_ceil(60_000)),
    }
}

#[cfg(feature = "runtime")]
mod effects;
#[cfg(feature = "runtime")]
mod reading;
#[cfg(feature = "runtime")]
pub use effects::{current, in_a_body, of_answer, of_busy_answer, of_unanswered, watched, Effects, Paid};
#[cfg(feature = "runtime")]
pub(crate) use effects::{acting, acting_unless, marks_whoever_calls, note_unplaced, watch, watch_whoever_calls, OnceStep, Seen};
#[cfg(feature = "runtime")]
pub(crate) use reading::{follow, note_followed, of_code, of_outside, read, UNSEEN_CALL};
#[cfg(feature = "runtime")]
pub use reading::{failed_answer, failed_call, follow_redirects, is_read, of_transport, retry_after, with_hops, Lost, SafeToRepeat};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn policy(times: u32) -> Policy {
        Policy { times, longest_wait_secs: DEFAULT_LONGEST_WAIT_SECS }
    }

    const BUSY: Temporary = Temporary::nothing_done();

    /// A try the service was too busy for, after `failed_before` others.
    fn busy(failed_before: u32) -> Tried<'static> {
        Tried { failed_before, fact: Some(&BUSY), ..Tried::default() }
    }

    #[test]
    fn a_plain_number_is_the_extra_tries() {
        assert_eq!(Policy::parse(&json!(3)).unwrap(), policy(3));
        assert_eq!(policy(3).tries(), 4);
        assert_eq!(
            Policy::parse(&json!({ "times": 2, "longestWaitSecs": 600 })).unwrap(),
            Policy { times: 2, longest_wait_secs: 600 }
        );
    }

    /// The bounds are what makes an endless retry impossible to write.
    #[test]
    fn out_of_bounds_is_refused_saying_what_to_write() {
        for bad in [json!(0), json!(11), json!(-1), json!(1.5), json!("3"), json!(true), json!([3])] {
            Policy::parse(&bad).expect_err(&bad.to_string());
        }
        let e = Policy::parse(&json!(0)).unwrap_err();
        assert!(e.contains("from 1 to 10") && e.contains("leave `_retry` out"), "{e}");
        let e = Policy::parse(&json!({ "times": 2, "longestWaitSecs": 86_401 })).unwrap_err();
        assert!(e.contains("86400"), "{e}");
        let e = Policy::parse(&json!({ "times": 2, "forever": true })).unwrap_err();
        assert!(e.contains("'forever'"), "{e}");
        let e = Policy::parse(&json!({ "longestWaitSecs": 5 })).unwrap_err();
        assert!(e.contains("needs `times`"), "{e}");
    }

    #[test]
    fn a_final_failure_is_never_tried_again() {
        let verdict = decide(&policy(3), &Tried { safe_to_repeat: true, ..Tried::default() }, 0.5);
        assert!(matches!(&verdict, Verdict::Final { note } if note.contains("would not pass by itself")), "{verdict:?}");
    }

    #[test]
    fn the_waits_grow_and_stay_under_the_longest() {
        let wait = |failed_before, roll| match decide(&policy(10), &busy(failed_before), roll) {
            Verdict::Again { wait } => wait,
            other => panic!("{other:?}"),
        };
        // Half fixed, half random.
        assert_eq!(wait(0, 0.0), Duration::from_millis(500));
        assert_eq!(wait(0, 1.0), Duration::from_secs(1));
        assert_eq!(wait(1, 0.0), Duration::from_secs(1));
        assert_eq!(wait(3, 1.0), Duration::from_secs(8));
        // 2^9 s is over the 300 s default.
        assert_eq!(wait(9, 1.0), Duration::from_secs(300));
    }

    #[test]
    fn the_last_try_failing_is_final_and_says_which_it_was() {
        assert!(matches!(decide(&policy(3), &busy(2), 0.0), Verdict::Again { .. }));
        // Whatever the last failure is, that no try is left is the reason.
        for fact in [Some(&BUSY), None] {
            let verdict = decide(&policy(3), &Tried { failed_before: 3, fact, ..Tried::default() }, 0.0);
            assert_eq!(verdict, Verdict::Final { note: "try 4 of 4".into() });
        }
    }

    #[test]
    fn retry_after_wins_when_longer_and_is_refused_past_the_longest_wait() {
        let asked = |secs| Temporary::nothing_done().after(Duration::from_secs(secs));
        let decide = |policy: &Policy, failed_before, fact, roll| {
            super::decide(policy, &Tried { failed_before, fact: Some(&fact), ..Tried::default() }, roll)
        };
        assert_eq!(decide(&policy(3), 0, asked(30), 1.0), Verdict::Again { wait: Duration::from_secs(30) });
        // Shorter than weft's own wait: weft's stands.
        assert_eq!(decide(&policy(9), 5, asked(2), 1.0), Verdict::Again { wait: Duration::from_secs(32) });
        let verdict = decide(&policy(3), 0, asked(3600), 0.0);
        assert!(
            matches!(&verdict, Verdict::Final { note } if note.contains("3600 s") && note.contains("\"longestWaitSecs\": 3600")),
            "{verdict:?}"
        );
        let patient = Policy { times: 3, longest_wait_secs: 3600 };
        assert_eq!(decide(&patient, 0, asked(3600), 0.0), Verdict::Again { wait: Duration::from_secs(3600) });
        // Past what `longestWaitSecs` takes, writing a longer one is no way out.
        let verdict = decide(&policy(3), 0, asked(90_000), 0.0);
        assert!(
            matches!(&verdict, Verdict::Final { note } if note.contains("90000 s") && note.contains("longer than weft waits") && !note.contains("longestWaitSecs")),
            "{verdict:?}"
        );
    }

    #[test]
    fn a_lost_answer_is_tried_again_only_where_twice_is_safe() {
        let lost = Temporary::maybe_done();
        let tried = Tried { fact: Some(&lost), ..Tried::default() };
        let verdict = decide(&policy(3), &tried, 0.0);
        assert!(matches!(&verdict, Verdict::Final { note } if note.contains("the answer was lost") && note.contains("safeToRepeat")), "{verdict:?}");
        assert!(matches!(decide(&policy(3), &Tried { safe_to_repeat: true, ..tried }, 0.0), Verdict::Again { .. }));
    }

    #[test]
    fn a_try_that_left_something_behind_is_not_run_again() {
        let tried = Tried { safe_to_repeat: true, left_behind: Some("sent output on 'text'"), ..busy(0) };
        assert_eq!(
            decide(&policy(3), &tried, 0.0),
            Verdict::Final { note: "not tried again: this try had already sent output on 'text'".into() }
        );
    }

    /// The whole body runs again, so what it did before the call that
    /// failed would be done twice; the note says what and both ways out.
    #[test]
    fn a_try_that_did_something_is_run_again_only_where_twice_is_safe() {
        let tried = Tried { did: Some("sent a POST request to 'bank'"), ..busy(0) };
        let verdict = decide(&policy(3), &tried, 0.0);
        assert!(
            matches!(&verdict, Verdict::Final { note } if note.contains("already sent a POST request to 'bank'")
                && note.contains("features.safeToRepeat") && note.contains("ctx.keep")),
            "{verdict:?}"
        );
        assert!(matches!(decide(&policy(3), &Tried { safe_to_repeat: true, ..tried }, 0.0), Verdict::Again { .. }));
    }

    #[test]
    fn a_retry_wait_never_takes_a_number_a_body_reaches() {
        for attempt in 1..=MAX_TIMES {
            assert!(is_retry_wait(wait_index(attempt)));
        }
        assert!(!is_retry_wait(0) && !is_retry_wait(1_000_000));
        assert_ne!(wait_index(1), wait_index(2));
    }

    #[test]
    fn a_failed_try_reads_in_plain_words() {
        let tried = FailedTry { attempt: 2, tries: 4, error: "the service answered 429".into(), wait_ms: 30_000, at_unix: 0, calls: vec![] };
        assert_eq!(waiting_line(&tried), "try 2 of 4 failed, next try in 30 s: the service answered 429");
        assert_eq!(human_wait(500), "500 ms");
        assert_eq!(human_wait(600_000), "10 min");
    }

    #[test]
    fn a_failed_try_round_trips() {
        let tried = FailedTry { attempt: 1, tries: 4, error: "boom".into(), wait_ms: 750, at_unix: 9, calls: vec![] };
        let written = serde_json::to_value(&tried).unwrap();
        assert_eq!(written, json!({ "attempt": 1, "tries": 4, "error": "boom", "wait_ms": 750, "at_unix": 9 }));
        assert_eq!(serde_json::from_value::<FailedTry>(written).unwrap(), tried);
    }
}

#[cfg(all(test, feature = "runtime"))]
mod door_tests;
