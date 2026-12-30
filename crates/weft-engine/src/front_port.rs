//! The project's own port, on the worker that is a local project's front.
//!
//! The front listens twice: on a loopback port like every worker, where
//! weft reaches it, and on the project's own address ([`FRONT_LISTEN_ENV`]),
//! where its callers do. It starts without that port and takes it when
//! weft says so ([`FrontPort::take`]), once it serves. When a new version
//! becomes the front, weft tells the old one to give the port up
//! ([`FrontPort::release`]): it stops accepting there at once, so the new
//! front binds straight away, while the calls it already holds on that
//! port run to their end and its runs go on. A caller that had connected
//! by then is served here too, even when no thread was free yet or its
//! request is still on its way, for as long as [`STUCK_AFTER`].
//!
//! The port is taken, listened on and given up on the worker's io thread
//! (`crate::ask_port`), so none of it waits for a node. A caller's
//! connection goes from there straight to a task of its own on the threads
//! the nodes run on, which serves it like any other.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::connect_info::ConnectInfo;
use axum::{Extension, Router};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use tokio::io::unix::AsyncFd;
use tokio_util::sync::CancellationToken;
use tower::Layer as _;
use weft_core::in_flight::{InFlight, InFlightToken};
use weft_process::worker::STUCK_AFTER;

use crate::caller_conn::CallerSocket;
use crate::listen::PortHeld;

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
    /// still be served here. Past it, no thread is free or the caller sent
    /// nothing, and it is let go of, to call the version that has the port.
    grace: Duration,
    /// One change of who holds the port at a time.
    changing: tokio::sync::Mutex<()>,
    /// `None` while this worker does not hold the port.
    held: Mutex<Option<Held>>,
    /// The listener and every connection still served.
    in_hand: Arc<InFlight>,
}

/// The port, held.
struct Held {
    /// Cancelled to give the port up.
    release: CancellationToken,
    /// Ends once the listener is closed.
    accepting: tokio::task::JoinHandle<()>,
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
        })
    }

    /// Whether this worker accepts callers on the project's port now.
    pub fn held(&self) -> bool {
        self.held.lock().as_ref().is_some_and(|held| !held.accepting.is_finished())
    }

    /// Give the project's port up: nothing is accepted there from now on,
    /// and this answers once the listener is closed, so the port is free.
    /// The calls already in hand run to their end. Whether this worker
    /// held it.
    pub async fn release(&self) -> bool {
        let _one = self.changing.lock().await;
        let Some(held) = self.held.lock().take() else {
            return false;
        };
        held.release.cancel();
        // An error is the task gone, and the listener with it.
        let _ = held.accepting.await;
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

    /// Accept on `listener`, the project's port, from now on.
    fn hold(self: &Arc<Self>, listener: std::net::TcpListener) -> std::io::Result<()> {
        // SAFETY: the listener owns its descriptor, and keeps the same one
        // open until the `AsyncFd` that owns it is dropped.
        let listener = unsafe { AsyncFd::register(listener) }?;
        let release = self.stopping.child_token();
        let accepting = tokio::spawn(self.clone().accept(listener, release.clone()));
        *self.held.lock() = Some(Held { release, accepting });
        Ok(())
    }

    /// Accept on `listener` until `release`.
    async fn accept(self: Arc<Self>, listener: AsyncFd<std::net::TcpListener>, release: CancellationToken) {
        let mut waiting: Vec<Accepted> = Vec::new();
        // Cancelled once the grace after `release` is over.
        let over = CancellationToken::new();
        let hand_over = |(stream, peer)| {
            let one: Accepted = Arc::new(Mutex::new(Some(stream)));
            self.main.spawn(serve_one(self.app.clone(), one.clone(), peer, release.clone(), over.clone(), self.in_hand.token()));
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
        // not accepted yet, so they are taken first.
        while waiting.len() < MOST_WAITING {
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

    /// Wait until every call that came in on the project's port ended:
    /// for a worker that is stopping.
    pub async fn drained(&self) {
        self.in_hand.wait_zero().await;
    }
}

/// The next connection on `listener`; `None` when there was none to take,
/// after a wait if the worker has no file left to take it with.
async fn accept_one(listener: &AsyncFd<std::net::TcpListener>) -> Option<(std::net::TcpStream, SocketAddr)> {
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
fn take_waiting(listener: &std::net::TcpListener) -> std::io::Result<(std::net::TcpStream, SocketAddr)> {
    let (stream, peer) = listener.accept()?;
    stream.set_nonblocking(true)?;
    Ok((stream, peer))
}

/// Whether a connection could not be taken because its caller left first.
fn caller_left(e: &std::io::Error) -> bool {
    matches!(e.kind(), std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionRefused)
}

/// Serve the connection `one` holds, the way `axum::serve` serves the
/// worker's other port: once the port is given up or the worker stops, the
/// call in hand ends and no other is read from it. The first call is read
/// even then, until `over`: its caller connected here and no other version
/// will hear it.
async fn serve_one(app: Router, one: Accepted, peer: SocketAddr, release: CancellationToken, over: CancellationToken, _in_hand: InFlightToken) {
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
    let app = Extension(ConnectInfo(CallerSocket::of(&stream, peer.ip()))).layer(app);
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
            connection.await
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
        caller.write_all(b"GET /hello HTTP/1.1\r\nhost: here\r\n\r\n").await.unwrap();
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
