//! What a local install asks its workers, and what they answer.
//!
//! A worker on a person's machine is a plain process with no platform
//! watching it, so weft asks it itself: how it is, and to hand the
//! project's port to its new version, give it up or take it. One question
//! is one datagram on the loopback address in `worker::ASK_LISTEN_ENV`, and
//! so is its answer. A datagram needs no connection, so a worker that has no
//! file left to open answers like any other, and so it does when the runtime
//! that asks is not the one that started it.
//!
//! Both are signed with the worker's own key ([`mint_key`]), made with its
//! name before it starts, and the key itself is never sent. So a question
//! means something only to the worker it is for, an answer proves which
//! worker gave it, and a program that took the port learns nothing. A
//! question also stops counting after [`QUESTION_HOLDS_SECS`]: one a worker
//! reads long after weft gave up on it changes nothing.

use std::path::{Path, PathBuf};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use weft_core::signed_token::{self, SignedClaims};

/// The most bytes one question or answer takes.
pub const MOST_BYTES: usize = 4096;

/// How long a question counts, in seconds.
const QUESTION_HOLDS_SECS: i64 = 10;

/// The most characters of a reason an answer carries, well inside
/// [`MOST_BYTES`] however they are escaped.
const MOST_REASON_CHARS: usize = 300;

/// What weft asks. The answer is always how the worker is once it did it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ask {
    HowAreYou,
    /// Stop accepting on the project's port, so another can take it.
    GiveUpPort,
    TakePort,
    /// Offer the project's port to the version told to receive it under the
    /// same id, and go on accepting there until that one does. Answered once
    /// the other can come for it.
    OfferPort(uuid::Uuid),
    /// Receive the project's port from the version that offers it.
    ReceivePort(uuid::Uuid),
}

/// Why a worker told to take the project's port, to receive it or to offer
/// it did not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotTaken {
    /// Another program holds it.
    HeldElsewhere,
    Failed(String),
}

impl NotTaken {
    pub fn failed(why: &str) -> Self {
        Self::Failed(why.chars().take(MOST_REASON_CHARS).collect())
    }
}

/// How a worker is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answer {
    /// How many runs it drives.
    pub driving: u64,
    /// It was told to stop, or stopped itself, and finishes its runs.
    pub stopping: bool,
    /// It accepts the project's callers on the project's port.
    pub holds_port: bool,
    /// For how long, in seconds, no thread its nodes run on was free: 0
    /// when one was since weft last asked.
    pub threads_held_secs: u64,
    /// Told to take the project's port, to receive it or to offer it, why it
    /// did not.
    pub not_taken: Option<NotTaken>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Question {
    id: String,
    ask: Ask,
    exp: i64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Answered {
    to: String,
    answer: Answer,
    exp: i64,
}

impl SignedClaims for Question {
    fn exp(&self) -> i64 {
        self.exp
    }
}

impl SignedClaims for Answered {
    fn exp(&self) -> i64 {
        self.exp
    }
}

/// Where the port offered as `at` ([`Ask::OfferPort`]) is handed over: a
/// socket file, in the folder every program of the machine has, since the
/// name of a socket file may be no longer than about 100 bytes and an
/// install's folder can be. The worker that offers makes it and removes
/// it; weft, which chose `at`, removes what one killed meanwhile left.
pub fn meeting_at(at: uuid::Uuid) -> PathBuf {
    Path::new("/tmp").join(format!("weft-port-{}.sock", at.simple()))
}

/// A key for one worker.
pub fn mint_key() -> String {
    format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple())
}

fn read<C: SignedClaims + DeserializeOwned>(key: &str, bytes: &[u8]) -> Option<C> {
    signed_token::validate(key.as_bytes(), std::str::from_utf8(bytes).ok()?, now_unix(), "question").ok()
}

fn now_unix() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("system clock past UNIX_EPOCH").as_secs() as i64
}

/// One question to the worker whose key is `key`: its id, which the answer
/// names, and the datagram.
pub fn question(key: &str, ask: Ask) -> (String, String) {
    let id = uuid::Uuid::new_v4().simple().to_string();
    let datagram = signed_token::mint(key.as_bytes(), &Question { id: id.clone(), ask, exp: now_unix() + QUESTION_HOLDS_SECS });
    (id, datagram)
}

/// The question in `bytes` (its id and what it asks), when it is for the
/// worker whose key is `key` and still counts.
pub fn read_question(key: &str, bytes: &[u8]) -> Option<(String, Ask)> {
    read::<Question>(key, bytes).map(|question| (question.id, question.ask))
}

/// The datagram that answers the question `id`.
pub fn answer(key: &str, id: String, answer: Answer) -> String {
    signed_token::mint(key.as_bytes(), &Answered { to: id, answer, exp: now_unix() + QUESTION_HOLDS_SECS })
}

/// The answer in `bytes`, when the worker whose key is `key` gave it to the
/// question `id`.
pub fn read_answer(key: &str, id: &str, bytes: &[u8]) -> Option<Answer> {
    read::<Answered>(key, bytes).filter(|answered| answered.to == id).map(|answered| answered.answer)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A question reads only under the key of the worker it is for, its
    /// answer only as the answer to it, and neither carries the key.
    #[test]
    fn a_question_and_its_answer_read_only_between_weft_and_that_worker() {
        let (key, other) = (mint_key(), mint_key());
        let (id, asked) = question(&key, Ask::TakePort);
        assert_eq!(read_question(&key, asked.as_bytes()), Some((id.clone(), Ask::TakePort)));
        assert_eq!(read_question(&other, asked.as_bytes()), None, "another worker's");

        let said = Answer { driving: 2, not_taken: Some(NotTaken::HeldElsewhere), ..Answer::default() };
        let answered = answer(&key, id.clone(), said.clone());
        assert_eq!(read_answer(&key, &id, answered.as_bytes()), Some(said));
        assert_eq!(read_answer(&key, "another question", answered.as_bytes()), None);
        assert_eq!(read_answer(&other, &id, answered.as_bytes()), None);
        assert_eq!(read_answer(&key, &id, asked.as_bytes()), None, "a question sent back is no answer");
        assert!(!asked.contains(&key) && !answered.contains(&key));
    }

    /// A question a worker reads long after it was sent asks nothing.
    #[test]
    fn an_old_question_no_longer_counts() {
        let key = mint_key();
        let old = signed_token::mint(key.as_bytes(), &Question { id: "1".into(), ask: Ask::GiveUpPort, exp: now_unix() - 1 });
        assert_eq!(read_question(&key, old.as_bytes()), None);
    }

    /// The longest reason still fits one datagram.
    #[test]
    fn the_longest_answer_fits_a_datagram() {
        let not_taken = Some(NotTaken::failed(&"\u{1}".repeat(10_000)));
        let said = Answer { driving: u64::MAX, stopping: true, holds_port: true, threads_held_secs: u64::MAX, not_taken };
        assert!(answer(&mint_key(), question("k", Ask::HowAreYou).0, said).len() <= MOST_BYTES);
    }
}
