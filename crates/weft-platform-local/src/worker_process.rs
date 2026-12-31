//! One worker process weft started, as this life of the runtime knows it,
//! and what it is doing.
//!
//! There is one [`Worker`] per process the install's registry names,
//! whichever life of the runtime started it, and one answer to what it is
//! doing, [`State`]:
//!
//! | state | what it is | calls go to it | ended by |
//! |---|---|---|---|
//! | starting | spawned, no answer yet | no: its callers wait behind the start | its own start, past the deadline |
//! | serving | runs and takes calls | yes | told to stop, once idle |
//! | stuck | answers, and its nodes have held every one of its threads for [`STUCK_AFTER`] | yes | its nodes, or a person: `weft status` shows it and says how |
//! | draining | takes no new call, finishes its runs | no | itself, however long that takes |
//! | hung | runs, and left [`MISSES_TO_HANG`] questions in a row unanswered | no | weft: killed |
//! | gone | process ended | no | nothing left; cleared away |
//!
//! The answer comes from the process alone: whether it is there, and what
//! it says when weft asks it (`weft_process::ask`). It answers whatever its
//! nodes do, and until its last run ended. So one that is stuck still says
//! so (a run may be computing for hours, and weft never ends it for that),
//! and one that goes on giving no answer is neither busy nor finishing. Its
//! lease says whose the runs are, never whether it is alive: the lease of a
//! worker with nothing to do has run out, and the lease of one whose runs
//! all wait on a person holds for days without it.
//!
//! One question with no answer proves nothing (the machine may be loaded).
//! So the first one starts a watch (`runner`), which asks again and again
//! until an answer comes or the worker is hung, and which exists only that
//! long. A question counts as unanswered only when weft itself ran all the
//! while it waited ([`answer_in_time`]): when weft was held up, or could
//! not ask at all, nothing was learned about the worker.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;
use weft_process::ask::{self, Answer, Ask};
use weft_process::worker::STUCK_AFTER;

use crate::processes::Exit;
use crate::registry::Entry;

/// How long a worker gets to answer one question. In real time whatever the
/// install's clock factor, like everything here: how long a loaded machine
/// keeps a process from answering does not scale.
// SYNC: ANSWER_WITHIN > RECEIVE_WITHIN, and 2 * ANSWER_WITHIN < OFFER_HOLDS <-> crates/weft-engine/src/front_port.rs RECEIVE_WITHIN, OFFER_HOLDS
pub(crate) const ANSWER_WITHIN: Duration = Duration::from_secs(5);

/// How many questions in a row a worker leaves unanswered before it is
/// hung.
pub(crate) const MISSES_TO_HANG: u32 = 6;

/// How long a worker answers nothing before it is hung: as long as the runs
/// of a worker that went away are left alone before they are carried on
/// elsewhere (its lease, and the margin past it).
pub(crate) const HUNG_AFTER: Duration = Duration::from_secs(2 * weft_task_wire::worker_door::WORKER_LEASE_SECS as u64);

const _: () = assert!(HUNG_AFTER.as_secs() == MISSES_TO_HANG as u64 * ANSWER_WITHIN.as_secs());

/// Why a worker's answer did not come.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NoReply {
    /// Nothing listens there: its runs ended, its records are written, and
    /// only its exit is left (or it is still starting).
    Refused,
    /// It did not answer in time.
    Silent,
    /// Weft could not ask, or was held up while it waited: why. It says
    /// nothing of the worker.
    NotAsked(String),
}

impl std::fmt::Display for NoReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NoReply::Refused => write!(f, "nothing listens at its address"),
            NoReply::Silent => write!(f, "it did not reply in time"),
            NoReply::NotAsked(why) => write!(f, "weft could not ask it: {why}"),
        }
    }
}

/// Weft's own questions to a worker.
#[async_trait]
pub(crate) trait AskWorker: Send + Sync {
    /// Ask the worker at `address` (`<ip>:<port>`), whose key is `key`.
    async fn ask(&self, address: &str, key: &str, ask: Ask) -> Result<Answer, NoReply>;
}

/// Asked with datagrams (`weft_process::ask`), each question on a socket of
/// its own.
pub(crate) struct UdpAsk {
    from: std::net::IpAddr,
}

impl UdpAsk {
    pub fn new() -> Self {
        Self { from: std::net::Ipv4Addr::LOCALHOST.into() }
    }

    /// Asking from an address the machine does not have, so every question
    /// fails before it leaves, the way it does with no file or port left to
    /// ask with.
    #[cfg(test)]
    pub fn failing_to_ask() -> Self {
        Self { from: std::net::IpAddr::from([192, 0, 2, 1]) }
    }
}

/// What a socket's error says: that nothing listens at the other end, or
/// that weft could not ask.
fn no_reply(e: std::io::Error) -> NoReply {
    match e.kind() {
        std::io::ErrorKind::ConnectionRefused => NoReply::Refused,
        _ => NoReply::NotAsked(e.to_string()),
    }
}

#[async_trait]
impl AskWorker for UdpAsk {
    async fn ask(&self, address: &str, key: &str, ask: Ask) -> Result<Answer, NoReply> {
        let socket = tokio::net::UdpSocket::bind((self.from, 0)).await.map_err(no_reply)?;
        // Connected, so only the worker's address is heard, and one where
        // nothing listens says so.
        socket.connect(address).await.map_err(no_reply)?;
        let (id, question) = ask::question(key, ask);
        socket.send(question.as_bytes()).await.map_err(no_reply)?;
        answer_in_time(async {
            let mut bytes = [0; ask::MOST_BYTES];
            loop {
                let read = socket.recv(&mut bytes).await.map_err(no_reply)?;
                // Anything else is not this worker's word on this question.
                if let Some(answer) = ask::read_answer(key, &id, &bytes[..read]) {
                    return Ok(answer);
                }
            }
        })
        .await
    }
}

/// `answer`, when it comes within [`ANSWER_WITHIN`]. The wait is cut in
/// slices, and one that lasted far longer than it was set for means weft
/// itself was not running (its process stopped, the machine out of breath):
/// a wait with one in it says nothing of the worker.
pub(crate) async fn answer_in_time(answer: impl Future<Output = Result<Answer, NoReply>>) -> Result<Answer, NoReply> {
    const SLICE: Duration = Duration::from_millis(250);
    const HELD_UP: Duration = Duration::from_secs(1);
    tokio::pin!(answer);
    let mut held_up = Duration::ZERO;
    for _ in 0..ANSWER_WITHIN.as_millis() / SLICE.as_millis() {
        let began = Instant::now();
        tokio::select! {
            // An answer that came while weft was held up is still heard.
            biased;
            answer = &mut answer => return answer,
            () = tokio::time::sleep(SLICE) => {}
        }
        held_up = held_up.max(began.elapsed().saturating_sub(SLICE));
    }
    match held_up > HELD_UP {
        true => Err(NoReply::NotAsked(format!("weft itself did not run for {}s while it waited", held_up.as_secs()))),
        false => Err(NoReply::Silent),
    }
}

/// What a worker is doing (see the module doc). One still starting is in
/// no slot yet: its callers wait behind its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    /// It takes calls; how many runs it drives, when it said.
    Serving { driving: Option<u64> },
    Stuck,
    Draining,
    /// Only a watch finds this ([`MISSES_TO_HANG`]).
    Hung,
    Gone,
}

impl State {
    /// What a worker that runs is doing, from what it `said` just now and
    /// whether it left its slot (`leaving`).
    pub fn of(said: &Result<Answer, NoReply>, leaving: bool) -> Self {
        match said {
            _ if leaving => State::Draining,
            Ok(answer) if answer.stopping => State::Draining,
            Ok(answer) if answer.threads_held_secs >= STUCK_AFTER.as_secs() => State::Stuck,
            Ok(answer) => State::Serving { driving: Some(answer.driving) },
            Err(NoReply::Refused) => State::Draining,
            Err(NoReply::Silent | NoReply::NotAsked(_)) => State::Serving { driving: None },
        }
    }
}

/// Whether a worker holds its project's port, from what it last said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Port {
    No,
    /// It did not say: an earlier life's not asked yet, or one that was
    /// told to take the port, hand it over or give it up and has not
    /// answered since.
    Unknown,
    Yes,
}

/// What this life knows of a process it started itself.
pub(crate) struct Here {
    /// Where its calls go.
    pub base_url: String,
    /// The project's worker key, which those calls present.
    pub bearer: String,
    /// `Some` once its process ended.
    pub exit: tokio::sync::watch::Receiver<Option<Exit>>,
}

/// One worker process weft started.
pub(crate) struct Worker {
    pub pid: u32,
    /// Its process has a name of its own (`entry.name`), its slot's unless
    /// a worker that left that slot still has it.
    pub entry: Entry,
    /// `None` for a worker an earlier life of the runtime started.
    pub here: Option<Here>,
    port: parking_lot::Mutex<Port>,
    /// A call got no answer from it: asked how it is before the next call
    /// goes to it.
    pub look: AtomicBool,
    /// It left its slot for good: no call goes to it any more, and it is
    /// looked after until its process is gone.
    pub leaving: AtomicBool,
    /// It is stopping, by its own word or because weft told it to: it is
    /// told no more, and its end is no surprise.
    pub stopping: AtomicBool,
    /// Its process is gone, with everything it started and left; it is
    /// known until its lease is ended (`runner::Leases`).
    pub gone: AtomicBool,
    /// Whether a watch is asking it again and again, since it gave no
    /// answer.
    watched: tokio::sync::watch::Sender<bool>,
    /// How many answers it gave.
    pub answers: AtomicU64,
    /// For how long its nodes had held every one of its threads, in
    /// seconds, when it last answered.
    threads_held_secs: AtomicU64,
    /// Calls handed out and not yet finished.
    pub holds: AtomicUsize,
    pub last_used: parking_lot::Mutex<std::time::Instant>,
    /// Kept up however idle (the project's `min_instances` is above 0),
    /// for as long as it is the worker the project's calls go to
    /// (`Workers::keep_only_current_warm`): until its settings or program
    /// change, or, for one without the port, until its program becomes the
    /// front, which takes its calls from then on. A front is kept up
    /// besides, for as long as it is the front.
    pub keep_warm: AtomicBool,
}

impl Worker {
    /// The process `pid`, which this life just started for `entry`.
    pub fn started(pid: u32, entry: Entry, here: Here, now: std::time::Instant) -> Self {
        Self::known(pid, entry, Some(here), Port::No, now)
    }

    /// A process an earlier life started, unless `entry` has none: one
    /// that life wrote down before the start and died before it could add
    /// the process, which ended with it (`weft_process::worker::name`). No
    /// call goes to it.
    pub fn left_by_an_earlier_life(entry: Entry, now: std::time::Instant) -> Option<Self> {
        // One a weft from before workers could be asked started may hold
        // the project's port too, and cannot say.
        let port = if entry.port.is_some() || entry.address.is_none() { Port::Unknown } else { Port::No };
        let worker = Self::known(entry.pid?, entry, None, port, now);
        worker.leaving.store(true, Ordering::SeqCst);
        worker.gone.store(worker.entry.killed, Ordering::SeqCst);
        Some(worker)
    }

    fn known(pid: u32, entry: Entry, here: Option<Here>, port: Port, now: std::time::Instant) -> Self {
        Self {
            pid,
            entry,
            here,
            port: parking_lot::Mutex::new(port),
            look: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            gone: AtomicBool::new(false),
            watched: tokio::sync::watch::Sender::new(false),
            answers: AtomicU64::new(0),
            threads_held_secs: AtomicU64::new(0),
            holds: AtomicUsize::new(0),
            last_used: parking_lot::Mutex::new(now),
            keep_warm: AtomicBool::new(false),
        }
    }

    /// The slot it fills or left (`Workers::name_of`): what calls look it
    /// up by, and whose gate is held by whoever changes anything of it.
    pub fn slot(&self) -> &str {
        self.entry.slot.as_deref().unwrap_or(&self.entry.name)
    }

    /// What the registry keeps of it.
    pub fn written(&self) -> Entry {
        Entry { killed: self.gone(), ..self.entry.clone() }
    }

    /// Whether its process is known to have ended. An earlier life's says
    /// nothing here: its pid is looked up (`Workers::runs`).
    pub fn ended(&self) -> bool {
        self.gone() || self.here.as_ref().is_some_and(|here| here.exit.borrow().is_some())
    }

    pub fn gone(&self) -> bool {
        self.gone.load(Ordering::SeqCst)
    }

    pub fn leaving(&self) -> bool {
        self.leaving.load(Ordering::SeqCst)
    }

    /// A watch of it begins, unless one is under way: whether it does.
    pub fn watch_begins(&self) -> bool {
        self.watched.send_if_modified(|watched| !std::mem::replace(watched, true))
    }

    pub fn watch_ended(&self) {
        self.watched.send_replace(false);
    }

    /// Wait until no watch asks it any more: it answered, or it is gone.
    pub async fn unwatched(&self) {
        // The sender is this worker's own, so it is there all along.
        let _ = self.watched.subscribe().wait_for(|watched| !watched).await;
    }

    /// It is about to be told `ask`: until it answers, only it knows
    /// whether it holds the port.
    pub fn told(&self, ask: Ask) {
        if ask != Ask::HowAreYou {
            *self.port.lock() = Port::Unknown;
        }
    }

    /// Note what it `answer`ed.
    pub fn heard(&self, answer: &Answer) {
        *self.port.lock() = if answer.holds_port { Port::Yes } else { Port::No };
        self.threads_held_secs.store(answer.threads_held_secs, Ordering::SeqCst);
        if answer.stopping {
            self.stopping.store(true, Ordering::SeqCst);
        }
        self.answers.fetch_add(1, Ordering::SeqCst);
    }

    /// Another worker of the project just took its port, so this one does
    /// not hold it.
    pub fn lost_port(&self) {
        *self.port.lock() = Port::No;
    }

    pub fn holds_port(&self) -> bool {
        *self.port.lock() == Port::Yes
    }

    pub fn may_hold_port(&self) -> bool {
        *self.port.lock() != Port::No && !self.ended()
    }

    /// For how long its nodes had held every one of its threads when it
    /// last answered, once that is [`STUCK_AFTER`], whether it still takes
    /// calls or not.
    pub fn stuck_for(&self) -> Option<Duration> {
        let held = Duration::from_secs(self.threads_held_secs.load(Ordering::SeqCst));
        (held >= STUCK_AFTER && !self.ended()).then_some(held)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What each answer means, for a worker in its slot. One that left it
    /// is draining, whatever it says.
    #[test]
    fn a_state_is_what_the_worker_says() {
        let up = |driving, stopping, threads_held_secs| Ok(Answer { driving, stopping, threads_held_secs, ..Answer::default() });
        for (said, state) in [
            (up(2, false, 0), State::Serving { driving: Some(2) }),
            (up(2, false, STUCK_AFTER.as_secs() - 1), State::Serving { driving: Some(2) }),
            (up(2, false, STUCK_AFTER.as_secs()), State::Stuck),
            (up(2, true, STUCK_AFTER.as_secs()), State::Draining),
            (Err(NoReply::Silent), State::Serving { driving: None }),
            (Err(NoReply::Refused), State::Draining),
            (Err(NoReply::NotAsked("no file left".into())), State::Serving { driving: None }),
        ] {
            assert_eq!(State::of(&said, false), state, "{said:?}");
            assert_eq!(State::of(&said, true), State::Draining, "{said:?}, having left its slot");
        }
    }

    /// Where nothing listens is told apart from a question weft itself
    /// could not send.
    #[tokio::test]
    async fn only_an_address_where_nothing_listens_is_refused() {
        let closed = std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        assert_eq!(UdpAsk::new().ask(&closed.to_string(), "k", Ask::HowAreYou).await, Err(NoReply::Refused));

        let there = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let failed = UdpAsk::failing_to_ask().ask(&there.local_addr().unwrap().to_string(), "k", Ask::HowAreYou).await;
        assert!(matches!(failed, Err(NoReply::NotAsked(_))), "{failed:?}");
    }

    /// Only the worker the question is for is heard: an answer under
    /// another key, from whoever took its port, is passed over.
    #[tokio::test]
    async fn an_answer_under_another_key_is_no_answer() {
        let there = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = there.local_addr().unwrap().to_string();
        let answering = async {
            let mut bytes = [0; ask::MOST_BYTES];
            let (read, from) = there.recv_from(&mut bytes).await.unwrap();
            let (id, _) = ask::read_question("k", &bytes[..read]).unwrap();
            for (key, driving) in [("another", 1), ("k", 2)] {
                let answer = ask::answer(key, id.clone(), Answer { driving, ..Answer::default() });
                there.send_to(answer.as_bytes(), from).await.unwrap();
            }
        };
        let asker = UdpAsk::new();
        let (said, ()) = tokio::join!(asker.ask(&address, "k", Ask::HowAreYou), answering);
        assert_eq!(said.unwrap().driving, 2);
    }

    /// A wait weft slept through says nothing of the worker; the same wait
    /// with weft running does; and an answer that came while weft slept is
    /// heard.
    #[tokio::test(start_paused = true)]
    async fn a_silence_weft_slept_through_is_no_silence_of_the_worker() {
        assert_eq!(answer_in_time(std::future::pending()).await, Err(NoReply::Silent));

        let asked = tokio::spawn(answer_in_time(std::future::pending()));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(60)).await;
        let said = asked.await.unwrap();
        assert!(matches!(said, Err(NoReply::NotAsked(_))), "{said:?}");

        let asked = tokio::spawn(answer_in_time(async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(Answer::default())
        }));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(asked.await.unwrap(), Ok(Answer::default()));
    }
}
