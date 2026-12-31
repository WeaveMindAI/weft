//! The project's own port, on the worker that is a local project's front.
//!
//! The front listens twice: on a loopback port like every worker, where
//! weft reaches it, and on the project's own address ([`FRONT_LISTEN_ENV`]),
//! where its callers do. It starts without that port and takes it when
//! weft says so ([`FrontPort::take`]), once it serves.
//!
//! When a new version becomes the front, the old one hands it the
//! listening socket itself: [`FrontPort::offer`] opens a meeting point
//! ([`meeting_at`]) and sends the socket to the new one, which comes there
//! for it ([`FrontPort::receive`]) and accepts on it from then on. The port
//! is never closed, and the callers waiting in the system's queue wait on
//! for whoever accepts next, so nobody is refused, cut off or held up. The
//! old front goes on accepting until the new one said it does: a new one
//! that ends before that changes nothing. Once it said so, only the new one
//! has the socket open, so the port closes with it like any worker's.
//!
//! A port that cannot be handed over that way is given up
//! ([`FrontPort::release`]): closed at once, for another to bind. Either
//! way the calls the old front already holds on that port run to their end
//! and its runs go on. A caller it had taken by then is served here too,
//! even when no thread was free yet or its request is still on its way, for
//! as long as [`STUCK_AFTER`]: past it, a caller whose first request's
//! headers are not whole is let go of. Once they are, its body is read
//! however slowly it comes.
//!
//! A worker that is stopping bears no run, and a caller that connected here
//! is one no other version will hear. So a front told to stop first gives
//! the port up, and stops only once every caller it had taken has its run
//! or its answer ([`FrontPort::leave`]), for as long as that same time.
//!
//! The port is taken, listened on and given up on the worker's io thread
//! (`crate::ask_port`), so none of it waits for a node. A caller's
//! connection goes from there straight to a task of its own on the threads
//! the nodes run on, which serves it like any other.

use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::Context as _;
use axum::extract::connect_info::ConnectInfo;
use axum::{Extension, Router};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, Interest};
use tokio::net::{UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;
use tower::Layer as _;
use weft_core::in_flight::{InFlight, InFlightToken};
use weft_process::ask::meeting_at;
use weft_process::worker::STUCK_AFTER;

use crate::caller_conn::CallerSocket;
use crate::listen::PortHeld;

/// How long an offer of the port waits for the new version to come for it:
/// longer than weft waits for the answers of both. Once it came, there is
/// no limit: it either takes the port or goes away.
// SYNC: OFFER_HOLDS > 2 * ANSWER_WITHIN > RECEIVE_WITHIN <-> crates/weft-platform-local/src/worker_process.rs ANSWER_WITHIN
const OFFER_HOLDS: Duration = Duration::from_secs(12);

/// How long the new version waits to be sent the port, so it says it was
/// not while weft still waits for its answer.
const RECEIVE_WITHIN: Duration = Duration::from_secs(3);

/// What the new version says once it accepts on the port.
const TAKEN: &[u8] = b"1";

/// The variable naming the project's own address (`<ip>:<port>`), set on
/// the worker that is the project's front.
pub const FRONT_LISTEN_ENV: &str = weft_process::worker::FRONT_LISTEN_ENV;

/// The most connections accepted and not yet picked up: past it, callers
/// wait in the system's own queue, so a worker whose threads are held does
/// not run out of files on them.
const MOST_WAITING: usize = 128;

/// How long until another try once a connection could not be accepted (no
/// file left to open), or too many wait.
const ACCEPT_AGAIN: Duration = Duration::from_millis(100);

pub struct FrontPort {
    addr: SocketAddr,
    app: Router,
    /// The worker is stopping: every listener closes.
    stopping: CancellationToken,
    /// The runtime the calls are served on.
    main: tokio::runtime::Handle,
    /// How long after the port was given up a caller that had connected may
    /// still be served here. Past it, no thread is free or the caller has not
    /// sent its first request's headers whole, and it is let go of, to call
    /// the version that has the port.
    grace: Duration,
    /// One change of who holds the port at a time.
    changing: tokio::sync::Mutex<()>,
    /// `None` while this worker does not hold the port.
    held: Mutex<Option<Held>>,
    /// The listener and every connection still served.
    in_hand: Arc<InFlight>,
    /// The callers whose call has neither a run nor an answer yet
    /// ([`Arrival`]).
    arriving: Arc<InFlight>,
}

/// A caller on the project's port, on the requests of its connection:
/// counted among the arriving ones from the moment it connects until its
/// first call was seen to, and again for each later call.
#[derive(Clone)]
pub(crate) struct Arrival {
    /// The connection's own, until its first call takes it.
    connected: Arc<Mutex<Option<InFlightToken>>>,
    arriving: Arc<InFlight>,
}

impl Arrival {
    fn new(arriving: &Arc<InFlight>) -> Self {
        Self { connected: Arc::new(Mutex::new(Some(arriving.token()))), arriving: arriving.clone() }
    }

    /// One call of this caller, arriving for as long as the token is held:
    /// until its run is born, or it is turned away.
    pub(crate) fn call(&self) -> InFlightToken {
        self.connected.lock().take().unwrap_or_else(|| self.arriving.token())
    }
}

/// The port, held.
struct Held {
    /// Cancelled to give the port up.
    release: CancellationToken,
    /// Ends once the listener is closed here.
    accepting: tokio::task::JoinHandle<()>,
    /// The listener, for as long as this worker accepts on it.
    listener: Weak<TcpListener>,
    /// Another version accepts on it now ([`hand_over`]).
    handed: Arc<AtomicBool>,
    /// The offer of the port under way, which holds the listener too.
    offer: tokio::task::JoinSet<()>,
}

/// One connection accepted, until its task picks it up.
type Accepted = Arc<Mutex<Option<std::net::TcpStream>>>;

impl FrontPort {
    /// The address [`FRONT_LISTEN_ENV`] names, when it is set.
    pub fn address_from_env() -> anyhow::Result<Option<SocketAddr>> {
        crate::listen::address_from_env(FRONT_LISTEN_ENV)
    }

    /// The project's port at `addr`, not held yet: `app` is served there,
    /// on the runtime this is called on, from [`Self::take`] until the port
    /// is given up or the worker stops.
    pub fn at(addr: SocketAddr, app: Router, stopping: CancellationToken) -> Arc<Self> {
        Self::with_grace(addr, app, stopping, STUCK_AFTER)
    }

    pub(crate) fn with_grace(addr: SocketAddr, app: Router, stopping: CancellationToken, grace: Duration) -> Arc<Self> {
        Arc::new(Self {
            grace,
            addr,
            app,
            stopping,
            main: tokio::runtime::Handle::current(),
            changing: tokio::sync::Mutex::new(()),
            held: Mutex::new(None),
            in_hand: InFlight::new("project port"),
            arriving: InFlight::new("arriving caller"),
        })
    }

    /// Whether this worker accepts callers on the project's port now.
    pub fn held(&self) -> bool {
        self.held.lock().as_ref().is_some_and(|held| !held.accepting.is_finished())
    }

    /// Give the project's port up: nothing is accepted there from now on,
    /// and this answers once the listener is closed, so the port is free.
    /// The calls already in hand run to their end. Whether this worker
    /// held it: one that handed it over does not any more.
    pub async fn release(&self) -> bool {
        let _one = self.changing.lock().await;
        let Some(mut held) = self.held.lock().take() else {
            return false;
        };
        let accepted = !held.accepting.is_finished();
        held.release.cancel();
        // An error is the task gone, and the listener with it.
        let _ = held.accepting.await;
        held.offer.shutdown().await;
        if !accepted || held.handed.load(Ordering::SeqCst) {
            return false;
        }
        tracing::info!(target: "weft_engine::front_port", addr = %self.addr, "gave the project's port up to its new version; the calls in hand go on");
        true
    }

    /// Take the project's port, accepting on the runtime this is called on.
    /// Already held is fine; another program holding it is [`PortHeld`]. A
    /// worker that is stopping takes nothing.
    pub async fn take(self: &Arc<Self>) -> anyhow::Result<Result<(), PortHeld>> {
        // Asked first: a worker that stops closed the port it held.
        anyhow::ensure!(!self.stopping.is_cancelled(), "this worker is stopping and takes no port");
        let _one = self.changing.lock().await;
        if self.held() {
            return Ok(Ok(()));
        }
        match crate::listen::try_bind(self.addr).await? {
            Ok(listener) => self.hold(listener.into_std()?)?,
            Err(held) => return Ok(Err(held)),
        }
        tracing::info!(target: "weft_engine::front_port", addr = %self.addr, "took the project's port");
        Ok(Ok(()))
    }

    /// Offer the project's port, which this worker holds, to the version
    /// that comes to `at`'s meeting point for it ([`Self::receive`]). This
    /// answers once the point is there, and the worker goes on accepting
    /// until the other one does. An offer made before is over.
    pub async fn offer(&self, at: uuid::Uuid) -> anyhow::Result<()> {
        let _one = self.changing.lock().await;
        let mut held = self.held.lock();
        let held = held.as_mut().filter(|held| !held.accepting.is_finished());
        let (held, listener) =
            held.and_then(|held| held.listener.upgrade().map(|listener| (held, listener))).context("it does not hold the project's port")?;
        let meeting = Meeting::open(at)?;
        held.offer.abort_all();
        held.offer.spawn(hand_over(meeting, listener, held.release.clone(), held.handed.clone()));
        Ok(())
    }

    /// Take the project's port from the version that offers it at `at`'s
    /// meeting point ([`Self::offer`]), accepting on the runtime this is
    /// called on. Already held is fine. On an error this worker does not
    /// hold it, and the other one still does.
    pub async fn receive(self: &Arc<Self>, at: uuid::Uuid) -> anyhow::Result<()> {
        anyhow::ensure!(!self.stopping.is_cancelled(), "this worker is stopping and takes no port");
        let _one = self.changing.lock().await;
        if self.held() {
            return Ok(());
        }
        let sent = async {
            let from = UnixStream::connect(meeting_at(at)).await.context("nobody offers the project's port")?;
            anyhow::ensure!(is_ours(&from)?, "the project's port was offered by another user's program");
            let listener = from.async_io(Interest::READABLE, || receive_listener(&from)).await.context("receive the project's port")?;
            anyhow::Ok((from, listener))
        };
        let (mut from, listener) = tokio::time::timeout(RECEIVE_WITHIN, sent).await.context("the version before did not send the project's port in time")??;
        let at = listener.local_addr()?;
        anyhow::ensure!(at == self.addr, "the version before listens on {at}, and the project's port is {}", self.addr);
        self.hold(listener)?;
        // Said last: until then the other one accepts too. One that is gone
        // accepts nothing either way.
        if let Err(e) = from.write_all(TAKEN).await {
            tracing::debug!(target: "weft_engine::front_port", error = %e, "the version before went away as it handed its port over");
        }
        tracing::info!(target: "weft_engine::front_port", addr = %self.addr, "took the project's port over from the version before");
        Ok(())
    }

    /// Accept on `listener`, the project's port, from now on.
    fn hold(self: &Arc<Self>, listener: TcpListener) -> std::io::Result<()> {
        let listener = Arc::new(listener);
        // SAFETY: the listener owns its descriptor, and keeps the same one
        // open at least until the `AsyncFd`, which holds it, is dropped.
        let accepts_on = unsafe { AsyncFd::register(listener.clone()) }?;
        let release = self.stopping.child_token();
        let handed = Arc::new(AtomicBool::new(false));
        let accepting = tokio::spawn(self.clone().accept(accepts_on, release.clone(), handed.clone()));
        *self.held.lock() = Some(Held { release, accepting, listener: Arc::downgrade(&listener), handed, offer: tokio::task::JoinSet::new() });
        Ok(())
    }

    /// Accept on `listener` until `release`.
    async fn accept(self: Arc<Self>, listener: AsyncFd<Arc<TcpListener>>, release: CancellationToken, handed: Arc<AtomicBool>) {
        let mut waiting: Vec<Accepted> = Vec::new();
        // Cancelled once the grace after `release` is over.
        let over = CancellationToken::new();
        let hand_over = |(stream, peer)| {
            let one: Accepted = Arc::new(Mutex::new(Some(stream)));
            let arrival = Arrival::new(&self.arriving);
            self.main.spawn(serve_one(self.app.clone(), one.clone(), peer, arrival, release.clone(), over.clone(), self.in_hand.token()));
            one
        };
        loop {
            waiting.retain(|one| one.lock().is_some());
            let accepted = async {
                if waiting.len() >= MOST_WAITING {
                    tokio::time::sleep(ACCEPT_AGAIN).await;
                    return None;
                }
                accept_one(&listener).await
            };
            tokio::select! {
                biased;
                () = release.cancelled() => break,
                accepted = accepted => waiting.extend(accepted.map(hand_over)),
            }
        }
        // Closing the listener resets the callers that connected and were
        // not accepted yet, so they are taken first. Handed over, it stays
        // open, and they are the new version's.
        while !handed.load(Ordering::SeqCst) && waiting.len() < MOST_WAITING {
            match take_waiting(listener.get_ref()) {
                Ok(accepted) => waiting.push(hand_over(accepted)),
                Err(e) if caller_left(&e) => {}
                Err(_none_left) => break,
            }
        }
        drop(listener);
        let grace = self.grace;
        tokio::spawn(async move {
            tokio::time::sleep(grace).await;
            over.cancel();
            for one in waiting {
                one.lock().take();
            }
        });
    }

    /// For a worker told to stop, before it does: give the port up, and
    /// answer once every caller that had connected here has its run or its
    /// answer. One that sends nothing, or whose run is not born for want of
    /// a free thread, is waited for no longer than the grace.
    pub async fn leave(&self) {
        self.release().await;
        if tokio::time::timeout(self.grace, self.arriving.wait_zero()).await.is_err() {
            tracing::info!(target: "weft_engine::front_port", callers = self.arriving.count(), "stopping with callers on the project's port whose call never started a run");
        }
    }

    /// Wait until every call that came in on the project's port ended:
    /// for a worker that is stopping.
    pub async fn drained(&self) {
        self.in_hand.wait_zero().await;
    }
}

/// A meeting point ([`meeting_at`]), open. Dropped, its file goes with it.
struct Meeting {
    there: UnixListener,
    path: PathBuf,
}

impl Meeting {
    fn open(at: uuid::Uuid) -> anyhow::Result<Self> {
        let path = meeting_at(at);
        let there = UnixListener::bind(&path).with_context(|| format!("open {}", path.display()))?;
        Ok(Self { there, path })
    }
}

impl Drop for Meeting {
    fn drop(&mut self) {
        // Gone already when weft removed it first: the handover was over.
        if let Err(e) = std::fs::remove_file(&self.path).or_else(|e| if e.kind() == std::io::ErrorKind::NotFound { Ok(()) } else { Err(e) }) {
            tracing::warn!(target: "weft_engine::front_port", path = %self.path.display(), error = %e, "could not remove the file a port was handed over at");
        }
    }
}

/// Whether the program at the other end of `stream` runs as this worker's
/// user: another user's is never sent the port, nor believed to have it.
fn is_ours(stream: &UnixStream) -> std::io::Result<bool> {
    // SAFETY: geteuid(2) takes nothing and always succeeds.
    Ok(stream.peer_cred()?.uid() == unsafe { libc::geteuid() })
}

/// Hand `listener` to the version that comes to `meeting`, and stop
/// accepting on it here (`release`, once `handed` says why) as soon as that
/// one does. When nobody comes, or the one that came goes away first, this
/// worker goes on accepting. Over the moment the worker gives the port up
/// or stops.
async fn hand_over(meeting: Meeting, listener: Arc<TcpListener>, release: CancellationToken, handed: Arc<AtomicBool>) {
    let handing = async {
        let to = async {
            loop {
                let (to, _) = meeting.there.accept().await?;
                if is_ours(&to)? {
                    return std::io::Result::Ok(to);
                }
            }
        };
        let mut to = tokio::time::timeout(OFFER_HOLDS, to).await.context("no new version came for it")??;
        to.async_io(Interest::WRITABLE, || send_listener(&to, &listener)).await.context("send it")?;
        // Read however long it takes: the one that has the listener now
        // either accepts on it, or is gone and closes this.
        let mut said = [0; TAKEN.len()];
        to.read_exact(&mut said).await.context("the new version went away before it took it")?;
        anyhow::Ok(())
    };
    tokio::select! {
        biased;
        () = release.cancelled() => {}
        done = handing => match done {
            Ok(()) => {
                handed.store(true, Ordering::SeqCst);
                release.cancel();
                tracing::info!(target: "weft_engine::front_port", "handed the project's port to its new version; the calls in hand go on");
            }
            Err(e) => tracing::warn!(target: "weft_engine::front_port", error = %format!("{e:#}"), "the project's port was not handed over; this version goes on serving it"),
        },
    }
}

/// Room for the note one descriptor travels in, lined up as the system
/// wants it.
type NoteRoom = [u64; 4];

/// The bytes that note takes.
fn note_len() -> libc::c_uint {
    // SAFETY: only counts.
    let len = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as libc::c_uint) };
    assert!(len as usize <= size_of::<NoteRoom>());
    len
}

/// Send `listener` itself, not a copy of what it hears, to the program at
/// the other end of `to`: both have the same socket open from then on.
fn send_listener(to: &UnixStream, listener: &TcpListener) -> std::io::Result<()> {
    let mut byte = [0u8; 1];
    let mut bytes = libc::iovec { iov_base: byte.as_mut_ptr().cast(), iov_len: byte.len() };
    let mut note: NoteRoom = Default::default();
    // SAFETY: `message` names memory of this frame, which outlives the call,
    // and the one note in it fits its room (`note_len`).
    let sent = unsafe {
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &mut bytes;
        message.msg_iovlen = 1;
        message.msg_control = note.as_mut_ptr().cast();
        message.msg_controllen = note_len() as _;
        let head = libc::CMSG_FIRSTHDR(&message);
        (*head).cmsg_level = libc::SOL_SOCKET;
        (*head).cmsg_type = libc::SCM_RIGHTS;
        (*head).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as libc::c_uint) as _;
        libc::CMSG_DATA(head).cast::<RawFd>().write_unaligned(listener.as_raw_fd());
        libc::sendmsg(to.as_raw_fd(), &message, 0)
    };
    match sent {
        -1 => Err(std::io::Error::last_os_error()),
        _ => Ok(()),
    }
}

/// The listener the program at the other end of `from` sent
/// ([`send_listener`]).
fn receive_listener(from: &UnixStream) -> std::io::Result<TcpListener> {
    // A program this worker starts must not keep the port open after it.
    #[cfg(target_os = "linux")]
    const CLOSED_IN_CHILDREN: libc::c_int = libc::MSG_CMSG_CLOEXEC;
    // A Mac has no such flag: marked below, once it is here.
    #[cfg(not(target_os = "linux"))]
    const CLOSED_IN_CHILDREN: libc::c_int = 0;
    let mut byte = [0u8; 1];
    let mut bytes = libc::iovec { iov_base: byte.as_mut_ptr().cast(), iov_len: byte.len() };
    let mut note: NoteRoom = Default::default();
    // SAFETY: `message` names memory of this frame, which outlives the call.
    // The system wrote whatever note is read, whose descriptor is this
    // process's own from then on.
    let received = unsafe {
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &mut bytes;
        message.msg_iovlen = 1;
        message.msg_control = note.as_mut_ptr().cast();
        message.msg_controllen = note_len() as _;
        if libc::recvmsg(from.as_raw_fd(), &mut message, CLOSED_IN_CHILDREN) == -1 {
            return Err(std::io::Error::last_os_error());
        }
        let head = libc::CMSG_FIRSTHDR(&message);
        if head.is_null() || (*head).cmsg_level != libc::SOL_SOCKET || (*head).cmsg_type != libc::SCM_RIGHTS {
            // Closed before it sent it, or this worker has no file left to
            // open.
            return Err(std::io::Error::other("the listening socket did not come with it"));
        }
        OwnedFd::from_raw_fd(libc::CMSG_DATA(head).cast::<RawFd>().read_unaligned())
    };
    #[cfg(not(target_os = "linux"))]
    // SAFETY: sets a flag on a descriptor this frame owns.
    if unsafe { libc::fcntl(received.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(TcpListener::from(received))
}

/// The next connection on `listener`; `None` when there was none to take,
/// after a wait if the worker has no file left to take it with.
async fn accept_one(listener: &AsyncFd<Arc<TcpListener>>) -> Option<(std::net::TcpStream, SocketAddr)> {
    let taken = match listener.readable().await {
        Ok(mut ready) => match ready.try_io(|listener| take_waiting(listener.get_ref())) {
            Ok(taken) => taken,
            // Another wake than a connection's.
            Err(_would_block) => return None,
        },
        Err(e) => Err(e),
    };
    match taken {
        Ok(accepted) => Some(accepted),
        Err(e) if caller_left(&e) => None,
        Err(e) => {
            tracing::error!(target: "weft_engine::front_port", error = %e, "could not accept a call on the project's port; trying again");
            tokio::time::sleep(ACCEPT_AGAIN).await;
            None
        }
    }
}

/// The connection waiting on `listener`, ready to be served.
fn take_waiting(listener: &TcpListener) -> std::io::Result<(std::net::TcpStream, SocketAddr)> {
    let (stream, peer) = listener.accept()?;
    stream.set_nonblocking(true)?;
    Ok((stream, peer))
}

/// Whether a connection could not be taken because its caller left first.
fn caller_left(e: &std::io::Error) -> bool {
    matches!(e.kind(), std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionRefused)
}

/// `app`, noting in `called` that a request reached it.
#[derive(Clone)]
struct Called<S> {
    app: S,
    called: Arc<AtomicBool>,
}

impl<R, S: tower::Service<R>> tower::Service<R> for Called<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), S::Error>> {
        self.app.poll_ready(cx)
    }

    fn call(&mut self, request: R) -> S::Future {
        self.called.store(true, Ordering::SeqCst);
        self.app.call(request)
    }
}

/// Serve the connection `one` holds, the way `axum::serve` serves the
/// worker's other port: once the port is given up or the worker stops, the
/// call in hand ends and no other is read from it. The first call's headers
/// are read even then, until `over`: its caller connected here and no other
/// version will hear it.
async fn serve_one(
    app: Router,
    one: Accepted,
    peer: SocketAddr,
    arrival: Arrival,
    release: CancellationToken,
    over: CancellationToken,
    _in_hand: InFlightToken,
) {
    // Let go of already: the port was given up before a thread was free.
    let Some(stream) = one.lock().take() else { return };
    let stream = match tokio::net::TcpStream::from_std(stream) {
        Ok(stream) => stream,
        Err(e) => {
            tracing::error!(target: "weft_engine::front_port", error = %e, "could not serve a call on the project's port");
            return;
        }
    };
    // hyper, told to finish, closes a connection it has read nothing from
    // (`graceful_shutdown`), so it is given one only once a byte is there.
    let mut first = [0; 1];
    let sent = tokio::select! {
        biased;
        sent = stream.peek(&mut first) => sent,
        () = over.cancelled() => return,
    };
    // The caller left without a word.
    if !matches!(sent, Ok(1..)) {
        return;
    }
    let app = Extension(arrival).layer(Extension(ConnectInfo(CallerSocket::of(&stream, peer.ip()))).layer(app));
    let called = Arc::new(AtomicBool::new(false));
    let app = Called { app, called: called.clone() };
    let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
    builder.http2().enable_connect_protocol();
    let connection = builder.serve_connection_with_upgrades(TokioIo::new(stream), hyper_util::service::TowerToHyperService::new(app));
    tokio::pin!(connection);
    let ended = tokio::select! {
        // First, so what the caller sent is read before `release` counts.
        biased;
        ended = connection.as_mut() => ended,
        () = release.cancelled() => {
            connection.as_mut().graceful_shutdown();
            tokio::select! {
                biased;
                ended = connection.as_mut() => ended,
                () = over.cancelled() => {
                    if !called.load(Ordering::SeqCst) {
                        return;
                    }
                    connection.await
                }
            }
        }
    };
    if let Err(e) = ended {
        tracing::trace!(target: "weft_engine::front_port", error = %e, "a connection on the project's port ended on an error");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask_port::tests::free_tcp;

    async fn answers(addr: SocketAddr) -> bool {
        reqwest::get(format!("http://{addr}/hello")).await.is_ok_and(|answer| answer.status().is_success())
    }

    /// The handover: the port is free the moment `release` answers, a
    /// call already in hand on it still gets its answer, and the worker
    /// takes the port back when told.
    #[tokio::test]
    async fn a_released_port_is_free_at_once_and_the_call_in_hand_finishes() {
        weft_core::net::install_crypto_provider();
        let go = Arc::new(tokio::sync::Notify::new());
        let wait = go.clone();
        let arrived = Arc::new(tokio::sync::Notify::new());
        let arriving = arrived.clone();
        let app = Router::new().route("/hello", axum::routing::get(|| async { "hi" })).route(
            "/slow",
            axum::routing::get(move || {
                let (wait, arriving) = (wait.clone(), arriving.clone());
                async move {
                    arriving.notify_one();
                    wait.notified().await;
                    "done"
                }
            }),
        );
        let addr = free_tcp();
        let front = FrontPort::at(addr, app, CancellationToken::new());
        assert!(!answers(addr).await && !front.held(), "a front starts without the project's port");
        assert_eq!(front.take().await.unwrap(), Ok(()));
        assert!(answers(addr).await && front.held());

        let in_hand = tokio::spawn(async move { reqwest::get(format!("http://{addr}/slow")).await.unwrap().text().await.unwrap() });
        // The slow call is on the worker before the port is given up.
        arrived.notified().await;
        assert!(front.release().await && !front.held());
        let next = tokio::net::TcpListener::bind(addr).await.expect("the port is free as soon as the release answered");
        assert!(!front.release().await, "given up once");
        assert_eq!(front.take().await.unwrap(), Err(PortHeld(addr)), "another program holds it now");

        go.notify_one();
        assert_eq!(in_hand.await.unwrap(), "done", "the call in hand ran to its end");

        drop(next);
        assert_eq!(front.take().await.unwrap(), Ok(()));
        assert!(answers(addr).await, "it serves on the port again");
        front.stopping.cancel();
        front.drained().await;
        assert!(!front.held() && front.take().await.is_err(), "a stopping worker takes no port");
    }

    /// What `caller` is answered on the project's port.
    async fn answered(mut caller: tokio::net::TcpStream) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        caller.write_all(b"GET /hello HTTP/1.1\r\nhost: here\r\nconnection: close\r\n\r\n").await.unwrap();
        let mut answer = String::new();
        caller.read_to_string(&mut answer).await.unwrap();
        answer
    }

    /// Wait until `front` accepted a caller: the system says a connection is
    /// open to the caller a moment before the listener has it.
    async fn taken(front: &FrontPort) {
        while front.in_hand.count() == 0 {
            tokio::task::yield_now().await;
        }
    }

    fn hello() -> Router {
        Router::new().route("/hello", axum::routing::get(|| async { "hi" }))
    }

    // A caller an idle worker had taken, whose request comes only after the
    // port was given up, is answered.
    weft_core::stress_test! {
        name: a_request_that_comes_just_after_the_release_is_answered,
        runs: 50,
        worker_threads: 4,
        async fn body() {
            let addr = free_tcp();
            let front = FrontPort::at(addr, hello(), CancellationToken::new());
            assert_eq!(front.take().await.unwrap(), Ok(()));
            let caller = tokio::net::TcpStream::connect(addr).await.unwrap();
            taken(&front).await;
            assert!(front.release().await);
            let answer = answered(caller).await;
            assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("hi"), "{answer:?}");
            front.drained().await;
        }
    }

    /// A caller that had connected and that the worker had not accepted
    /// yet when the port was given up is answered too.
    #[tokio::test]
    async fn a_caller_still_in_the_systems_queue_at_the_release_is_answered() {
        for _ in 0..50 {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            let queue = listener.try_clone().unwrap();
            let front = FrontPort::at(addr, hello(), CancellationToken::new());
            front.hold(listener).unwrap();
            // Nothing else runs on this thread until the release, so the
            // caller stays in the queue it is waited into here.
            let caller = std::net::TcpStream::connect(addr).unwrap();
            let mut there = libc::pollfd { fd: std::os::fd::AsRawFd::as_raw_fd(&queue), events: libc::POLLIN, revents: 0 };
            // SAFETY: one descriptor, open, in a struct this frame owns.
            assert_eq!(unsafe { libc::poll(&mut there, 1, 20_000) }, 1);
            drop(queue);
            assert!(front.release().await);
            caller.set_nonblocking(true).unwrap();
            let answer = answered(tokio::net::TcpStream::from_std(caller).unwrap()).await;
            assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("hi"), "{answer:?}");
        }
    }

    /// Hand the port from `old` to `new`, and wait until only `new` has it.
    async fn hand(old: &FrontPort, new: &Arc<FrontPort>) {
        let at = uuid::Uuid::new_v4();
        old.offer(at).await.unwrap();
        new.receive(at).await.unwrap();
        assert!(new.held());
        while old.held() || meeting_at(at).exists() {
            tokio::task::yield_now().await;
        }
    }

    // The port goes back and forth between two versions while callers call
    // without a break: every one of them is answered. Given up at the end,
    // it is free: no version kept the socket open.
    weft_core::stress_test! {
        name: a_port_handed_over_refuses_and_cuts_off_nobody,
        runs: 10,
        worker_threads: 4,
        async fn body() {
            let addr = free_tcp();
            let (one, two) = (FrontPort::at(addr, hello(), CancellationToken::new()), FrontPort::at(addr, hello(), CancellationToken::new()));
            assert_eq!(one.take().await.unwrap(), Ok(()));
            let over = CancellationToken::new();
            let callers: Vec<_> = (0..4)
                .map(|_| {
                    let over = over.clone();
                    tokio::spawn(async move {
                        while !over.is_cancelled() {
                            let caller = tokio::net::TcpStream::connect(addr).await.expect("the port is never closed");
                            let answer = answered(caller).await;
                            assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("hi"), "{answer:?}");
                        }
                    })
                })
                .collect();
            for _ in 0..10 {
                hand(&one, &two).await;
                hand(&two, &one).await;
            }
            over.cancel();
            for caller in callers {
                caller.await.unwrap();
            }
            assert!(one.release().await && !two.release().await);
            tokio::net::TcpListener::bind(addr).await.expect("nobody has the port open any more");
        }
    }

    /// A new version that was sent the port and goes away before it takes
    /// it leaves the old one serving, and nobody else can take that offer.
    #[tokio::test]
    async fn a_new_version_that_goes_away_leaves_the_port_with_the_old_one() {
        weft_core::net::install_crypto_provider();
        let addr = free_tcp();
        let (one, two) = (FrontPort::at(addr, hello(), CancellationToken::new()), FrontPort::at(addr, hello(), CancellationToken::new()));
        assert_eq!(one.take().await.unwrap(), Ok(()));
        let at = uuid::Uuid::new_v4();
        one.offer(at).await.unwrap();
        let from = UnixStream::connect(meeting_at(at)).await.unwrap();
        let sent = from.async_io(Interest::READABLE, || receive_listener(&from)).await.unwrap();
        assert_eq!(sent.local_addr().unwrap(), addr);
        drop((from, sent));
        while meeting_at(at).exists() {
            tokio::task::yield_now().await;
        }
        assert!(one.held() && answers(addr).await);
        assert!(two.receive(at).await.is_err() && !two.held());
        hand(&one, &two).await;
        assert!(answers(addr).await, "and the next offer goes through");
    }

    /// An offer nobody came for keeps nothing open: the port given up, or
    /// its worker stopped, is closed at once, so no caller waits on a port
    /// nobody accepts on.
    #[tokio::test]
    async fn a_port_on_offer_closes_with_its_worker() {
        let addr = free_tcp();
        let front = FrontPort::at(addr, hello(), CancellationToken::new());
        let at = uuid::Uuid::new_v4();
        assert!(front.offer(at).await.is_err() && !meeting_at(at).exists(), "it holds no port to offer");
        assert_eq!(front.take().await.unwrap(), Ok(()));
        front.offer(at).await.unwrap();
        assert!(front.release().await);
        drop(tokio::net::TcpListener::bind(addr).await.expect("free as soon as the release answered"));
        assert!(!meeting_at(at).exists());

        assert_eq!(front.take().await.unwrap(), Ok(()));
        front.offer(at).await.unwrap();
        front.stopping.cancel();
        let closed = async {
            while tokio::net::TcpListener::bind(addr).await.is_err() || meeting_at(at).exists() {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), closed).await.expect("closed long before the offer would end");
    }

    /// A caller that connected and never sends anything keeps the worker
    /// for the grace and no longer.
    #[tokio::test]
    async fn a_caller_that_sends_nothing_holds_nobody_up_past_the_grace() {
        let addr = free_tcp();
        let grace = Duration::from_millis(300);
        let front = FrontPort::with_grace(addr, Router::new(), CancellationToken::new(), grace);
        assert_eq!(front.take().await.unwrap(), Ok(()));
        let _silent = tokio::net::TcpStream::connect(addr).await.unwrap();
        taken(&front).await;
        let began = std::time::Instant::now();
        assert!(front.release().await);
        tokio::time::timeout(Duration::from_secs(20), front.drained()).await.expect("let go of after the grace");
        assert!(began.elapsed() >= grace, "it had the grace to send its request");
    }

    /// A caller that stops half way through its request's headers holds the
    /// worker for the grace and no longer; one whose body comes slowly after
    /// them is still heard to the end.
    #[tokio::test]
    async fn a_request_that_never_becomes_whole_holds_nobody_up_past_the_grace() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let addr = free_tcp();
        let grace = Duration::from_millis(300);
        let app = Router::new().route("/say", axum::routing::post(|body: String| async move { body }));
        let front = FrontPort::with_grace(addr, app, CancellationToken::new(), grace);
        assert_eq!(front.take().await.unwrap(), Ok(()));
        let mut slow = tokio::net::TcpStream::connect(addr).await.unwrap();
        slow.write_all(b"POST /say HTTP/1.1\r\nhost: here\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhe").await.unwrap();
        let mut stalled = tokio::net::TcpStream::connect(addr).await.unwrap();
        stalled.write_all(b"POST /say HTTP/1.1\r\nho").await.unwrap();
        while front.in_hand.count() < 2 {
            tokio::task::yield_now().await;
        }
        assert!(front.release().await);
        let mut left = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(20), stalled.read_to_end(&mut left)).await.expect("let go of after the grace");
        assert!(left.is_empty(), "{left:?}");
        tokio::time::sleep(2 * grace).await;
        slow.write_all(b"llo").await.unwrap();
        let mut answer = String::new();
        slow.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("hello"), "{answer:?}");
        tokio::time::timeout(Duration::from_secs(20), front.drained()).await.expect("nobody is left");
    }

    /// A caller on the project's port reaches the program the way one on
    /// the worker's own port does: who it is is known, and a socket opens.
    #[tokio::test]
    async fn a_caller_is_known_and_can_open_a_socket() {
        use axum::extract::ws::WebSocketUpgrade;
        use futures::StreamExt as _;
        let app = Router::new().route(
            "/ws",
            axum::routing::get(|ConnectInfo(caller): ConnectInfo<CallerSocket>, ws: WebSocketUpgrade| async move {
                ws.on_upgrade(move |mut socket| async move {
                    let _ = socket.send(axum::extract::ws::Message::Text(caller.peer().to_string().into())).await;
                })
            }),
        );
        let addr = free_tcp();
        let front = FrontPort::at(addr, app, CancellationToken::new());
        assert_eq!(front.take().await.unwrap(), Ok(()));
        let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap().into_text().unwrap().as_str(), "127.0.0.1");
    }
}
