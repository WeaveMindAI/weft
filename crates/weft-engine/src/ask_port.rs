//! Where a local install asks its worker how it is, and tells it about the
//! project's port (`crate::front_port`): `weft_process::ask` has the
//! questions and why they are datagrams.
//!
//! The answer has to come whatever the worker's nodes do, so everything it
//! takes runs on the worker's io thread (`crate::context::io_runtime`): a
//! node that holds every other thread for minutes keeps nobody waiting for
//! it, and the project's port moves all the same. It answers from the
//! moment the worker serves until its last run ended and its last record
//! was written, so a worker told to stop still says it is finishing.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;
use weft_process::ask::{self, Answer, Ask, NotTaken};
use weft_process::worker::{ASK_KEY_ENV, ASK_LISTEN_ENV};

use crate::front_port::FrontPort;
use crate::listen::PortHeld;

/// Whether the threads the worker's nodes run on are free, asked only when
/// weft asks: a worker nobody asks spends nothing on it.
struct Threads {
    main: tokio::runtime::Handle,
    /// When the task still waiting for a free thread was handed over.
    waiting: Arc<Mutex<Option<Instant>>>,
}

impl Threads {
    fn new(main: tokio::runtime::Handle) -> Self {
        Self { main, waiting: Arc::default() }
    }

    /// For how long no thread was free to run the task the last look
    /// handed over; zero when one was, and another is handed over.
    fn held_for(&self) -> Duration {
        let mut waiting = self.waiting.lock();
        if let Some(since) = *waiting {
            return since.elapsed();
        }
        *waiting = Some(Instant::now());
        let ran = self.waiting.clone();
        self.main.spawn(async move { *ran.lock() = None });
        Duration::ZERO
    }
}

/// How many runs the worker drives, and whether it is stopping.
pub type AtWork = Box<dyn Fn() -> (u64, bool) + Send + Sync>;

/// What answers weft.
pub struct Asked {
    at_work: AtWork,
    /// The project's port, on the worker that is a local project's front.
    front: Option<Arc<FrontPort>>,
    threads: Threads,
}

impl Asked {
    /// Called on the runtime the worker's nodes run on.
    pub fn new(at_work: AtWork, front: Option<Arc<FrontPort>>) -> Self {
        Self { at_work, front, threads: Threads::new(tokio::runtime::Handle::current()) }
    }

    async fn answer(&self, ask: Ask) -> Answer {
        let not_taken = match (ask, &self.front) {
            (Ask::HowAreYou, _) | (Ask::GiveUpPort, None) => None,
            (Ask::GiveUpPort, Some(front)) => {
                front.release().await;
                None
            }
            (Ask::TakePort | Ask::OfferPort(_) | Ask::ReceivePort(_), None) => Some(NotTaken::failed("it was not started as its project's front")),
            (Ask::OfferPort(at), Some(front)) => front.offer(at).await.err().map(|e| NotTaken::failed(&format!("{e:#}"))),
            (Ask::ReceivePort(at), Some(front)) => front.receive(at).await.err().map(|e| NotTaken::failed(&format!("{e:#}"))),
            (Ask::TakePort, Some(front)) => match front.take().await {
                Ok(Ok(())) => None,
                Ok(Err(PortHeld(_))) => Some(NotTaken::HeldElsewhere),
                Err(e) => Some(NotTaken::failed(&format!("{e:#}"))),
            },
        };
        let (driving, stopping) = (self.at_work)();
        Answer {
            driving,
            stopping,
            holds_port: self.front.as_ref().is_some_and(|front| front.held()),
            threads_held_secs: self.threads.held_for().as_secs(),
            not_taken,
        }
    }
}

/// The port, open. Dropped, it closes: this worker has nothing left to do
/// but exit.
pub struct AskPort {
    answering: tokio::task::AbortHandle,
}

impl Drop for AskPort {
    fn drop(&mut self) {
        self.answering.abort();
    }
}

impl AskPort {
    /// Answer on the address [`ASK_LISTEN_ENV`] names, from the runtime
    /// `io`; `None` when it is not set (a cloud platform watches its
    /// workers itself). A port already taken ends the process the way the
    /// worker's own does (`crate::listen`).
    pub async fn open_from_env(io: &tokio::runtime::Handle, asked: Asked) -> anyhow::Result<Option<Self>> {
        let Some(addr) = crate::listen::address_from_env(ASK_LISTEN_ENV)? else { return Ok(None) };
        let key = std::env::var(ASK_KEY_ENV).map_err(|_| anyhow::anyhow!("{ASK_LISTEN_ENV} is set and {ASK_KEY_ENV}, the key it answers with, is not"))?;
        Ok(Some(Self::open(io, addr, key, asked).await?))
    }

    async fn open(io: &tokio::runtime::Handle, addr: SocketAddr, key: String, asked: Asked) -> anyhow::Result<Self> {
        // Opened on `io` too: a socket is woken by the runtime it was
        // opened on.
        let opened = io.spawn(tokio::net::UdpSocket::bind(addr)).await.map_err(|e| anyhow::anyhow!("open {addr}: {e}"))?;
        let socket = match opened {
            Ok(socket) => socket,
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => crate::listen::end_port_held(addr),
            Err(e) => anyhow::bail!("could not listen on {addr}: {e}"),
        };
        let answering = io.spawn(async move {
            let mut bytes = [0; ask::MOST_BYTES];
            loop {
                let (read, from) = match socket.recv_from(&mut bytes).await {
                    Ok(got) => got,
                    // What a caller that went away leaves behind, never
                    // this socket's end.
                    Err(e) => {
                        tracing::debug!(target: "weft_engine::ask_port", %addr, error = %e, "a question could not be read");
                        tokio::task::yield_now().await;
                        continue;
                    }
                };
                // Not weft's, or too old to count: no answer.
                let Some((id, ask)) = ask::read_question(&key, &bytes[..read]) else { continue };
                let answer = ask::answer(&key, id, asked.answer(ask).await);
                if let Err(e) = socket.send_to(answer.as_bytes(), from).await {
                    tracing::debug!(target: "weft_engine::ask_port", %addr, error = %e, "an answer could not be sent");
                }
            }
        });
        Ok(Self { answering: answering.abort_handle() })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::net::{TcpListener, UdpSocket};

    pub(crate) const KEY: &str = "the worker's key";

    /// Weft, asking from a thread of its own with no runtime.
    pub(crate) struct Weft(UdpSocket);

    impl Weft {
        pub(crate) fn asking(worker: SocketAddr) -> Self {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.connect(worker).unwrap();
            // No answer comes at all when a held thread was needed for it.
            socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            Self(socket)
        }

        pub(crate) fn ask(&self, ask: Ask) -> std::io::Result<Answer> {
            let (id, question) = ask::question(KEY, ask);
            self.0.send(question.as_bytes())?;
            let mut bytes = [0; ask::MOST_BYTES];
            let read = self.0.recv(&mut bytes)?;
            Ok(ask::read_answer(KEY, &id, &bytes[..read]).expect("this worker's answer to this question"))
        }
    }

    /// An address this test alone listens on, though nothing holds it now:
    /// its port is below the ones the system gives out by itself, so no
    /// other test is given it, and is picked by this process's id.
    fn own_address(free: impl Fn(SocketAddr) -> bool) -> SocketAddr {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        loop {
            let nth = std::process::id().wrapping_mul(64).wrapping_add(NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst));
            let at = SocketAddr::from(([127, 0, 0, 1], 10_000 + (nth % 20_000) as u16));
            if free(at) {
                return at;
            }
        }
    }

    pub(crate) fn free_udp() -> SocketAddr {
        own_address(|at| UdpSocket::bind(at).is_ok())
    }

    pub(crate) fn free_tcp() -> SocketAddr {
        own_address(|at| TcpListener::bind(at).is_ok())
    }

    fn idle() -> AtWork {
        Box::new(|| (0, false))
    }

    /// A worker whose nodes run on [`THREADS`] threads, answering weft at
    /// `weft`'s address, and its project's callers at `project`.
    struct Fronted {
        main: tokio::runtime::Runtime,
        _port: AskPort,
        weft: Weft,
        project: SocketAddr,
    }

    const THREADS: usize = 2;

    impl Fronted {
        fn up(front: impl FnOnce(SocketAddr, axum::Router, tokio_util::sync::CancellationToken) -> Arc<FrontPort>) -> Self {
            let worker = Self::without_the_port(free_tcp(), front);
            assert!(worker.weft.ask(Ask::TakePort).unwrap().holds_port);
            worker
        }

        fn without_the_port(project: SocketAddr, front: impl FnOnce(SocketAddr, axum::Router, tokio_util::sync::CancellationToken) -> Arc<FrontPort>) -> Self {
            let io = crate::context::io_runtime().unwrap();
            let main = tokio::runtime::Builder::new_multi_thread().worker_threads(THREADS).enable_all().build().unwrap();
            let at = free_udp();
            let app = axum::Router::new().route("/", axum::routing::get(|| async { "hi" }));
            let port = main.block_on(async {
                let front = front(project, app, tokio_util::sync::CancellationToken::new());
                AskPort::open(&io, at, KEY.into(), Asked::new(idle(), Some(front))).await.unwrap()
            });
            Self { main, _port: port, weft: Weft::asking(at), project }
        }

        /// Hold every thread the nodes run on, by code that never yields,
        /// until what this gives back is dropped.
        fn hold_threads(&self) -> std::sync::mpsc::Sender<()> {
            let (held, holding) = std::sync::mpsc::channel();
            let (let_go, wait) = std::sync::mpsc::channel::<()>();
            let wait = Arc::new(std::sync::Mutex::new(wait));
            for _ in 0..THREADS {
                let (held, wait) = (held.clone(), wait.clone());
                self.main.spawn(async move {
                    held.send(()).unwrap();
                    let _ = wait.lock().unwrap().recv();
                });
            }
            for _ in 0..THREADS {
                holding.recv().unwrap();
            }
            let_go
        }

        fn caller(&self) -> std::net::TcpStream {
            let caller = std::net::TcpStream::connect(self.project).unwrap();
            caller.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            caller
        }
    }

    /// A worker that computes for a few seconds as its port moves loses
    /// nobody: the caller it had taken is answered once a thread is free.
    #[test]
    fn a_caller_of_a_worker_busy_for_a_moment_is_answered_after_the_port_moved() {
        use std::io::{Read as _, Write as _};
        let worker = Fronted::up(FrontPort::at);
        let let_go = worker.hold_threads();
        let mut caller = worker.caller();
        caller.write_all(b"GET / HTTP/1.1\r\nhost: here\r\n\r\n").unwrap();
        assert!(!worker.weft.ask(Ask::GiveUpPort).unwrap().holds_port);
        std::thread::sleep(Duration::from_secs(2));
        drop(let_go);
        let mut answer = String::new();
        caller.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("hi"), "{answer:?}");
    }

    /// Every thread the nodes run on is held by code that never yields.
    /// The worker says so, and how long it has been; its port still
    /// changes hands both ways; and a caller it had accepted and answered
    /// nothing is let go of after the grace, to call the next version.
    #[test]
    fn a_worker_whose_every_thread_is_held_answers_and_moves_its_port() {
        let worker = Fronted::up(|at, app, stopping| FrontPort::with_grace(at, app, stopping, Duration::from_millis(500)));
        let (weft, project) = (&worker.weft, worker.project);
        let let_go = worker.hold_threads();
        let mut caller = worker.caller();
        weft.ask(Ask::HowAreYou).unwrap();
        std::thread::sleep(Duration::from_millis(1100));
        assert!(weft.ask(Ask::HowAreYou).unwrap().threads_held_secs >= 1, "it says its threads are held");

        assert!(!weft.ask(Ask::GiveUpPort).unwrap().holds_port);
        let next = TcpListener::bind(project).expect("the port is free for the new version");
        let left = std::io::Read::read(&mut caller, &mut [0; 1]);
        assert!(matches!(left, Ok(0)) || left.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset), "the caller is let go of");
        assert_eq!(weft.ask(Ask::TakePort).unwrap().not_taken, Some(NotTaken::HeldElsewhere));
        drop(next);
        assert!(weft.ask(Ask::TakePort).unwrap().holds_port, "and it takes the port back");

        drop(let_go);
    }

    /// The port is handed over with every thread of both versions held by
    /// their nodes, and the new one answers its callers once it has one
    /// free.
    #[test]
    fn a_port_is_handed_over_with_every_thread_of_both_versions_held() {
        use std::io::{Read as _, Write as _};
        let old = Fronted::up(FrontPort::at);
        let new = Fronted::without_the_port(old.project, FrontPort::at);
        let _old_threads = old.hold_threads();
        let let_go = new.hold_threads();
        let at = uuid::Uuid::new_v4();
        assert_eq!(old.weft.ask(Ask::OfferPort(at)).unwrap().not_taken, None);
        assert!(new.weft.ask(Ask::ReceivePort(at)).unwrap().holds_port);
        while old.weft.ask(Ask::HowAreYou).unwrap().holds_port {}
        let mut caller = new.caller();
        caller.write_all(b"GET / HTTP/1.1\r\nhost: here\r\nconnection: close\r\n\r\n").unwrap();
        drop(let_go);
        let mut answer = String::new();
        caller.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("hi"), "{answer:?}");
    }

    /// Two workers were given one port: only the one it is for answers a
    /// question, so weft never takes one for the other.
    #[tokio::test]
    async fn a_question_for_another_worker_gets_no_answer() {
        let at = free_udp();
        let io = crate::context::io_runtime().unwrap();
        let _port = AskPort::open(&io, at, "another worker's key".into(), Asked::new(idle(), None)).await.unwrap();
        let weft = Weft::asking(at);
        weft.0.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
        assert_eq!(weft.ask(Ask::HowAreYou).unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }

    /// A worker with no file left to open answers all the same, and says
    /// why it cannot take the port.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_worker_out_of_files_still_answers() {
        let at = free_udp();
        let io = crate::context::io_runtime().unwrap();
        let front = FrontPort::at(free_tcp(), axum::Router::new(), tokio_util::sync::CancellationToken::new());
        let _port = AskPort::open(&io, at, KEY.into(), Asked::new(idle(), Some(front))).await.unwrap();
        let weft = Weft::asking(at);
        let mut before = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: both calls take a limit this frame owns.
        unsafe {
            assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut before), 0);
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &libc::rlimit { rlim_cur: 256, ..before }), 0);
        }
        let mut files = Vec::new();
        while let Ok(file) = std::fs::File::open("/dev/null") {
            files.push(file);
        }
        let (asked, told) = (weft.ask(Ask::HowAreYou), weft.ask(Ask::TakePort));
        drop(files);
        // SAFETY: as above.
        unsafe { assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &before), 0) };
        assert_eq!(asked.unwrap(), Answer::default());
        assert!(matches!(told.unwrap().not_taken, Some(NotTaken::Failed(_))));
    }

    /// Once the worker has nothing left to do, nothing answers there.
    #[tokio::test]
    async fn the_port_closes_with_the_work() {
        let at = free_udp();
        let io = crate::context::io_runtime().unwrap();
        let port = AskPort::open(&io, at, KEY.into(), Asked::new(idle(), None)).await.unwrap();
        let weft = Weft::asking(at);
        weft.ask(Ask::HowAreYou).unwrap();
        let answering = port.answering.clone();
        drop(port);
        while !answering.is_finished() {
            tokio::task::yield_now().await;
        }
        assert_eq!(weft.ask(Ask::HowAreYou).unwrap_err().kind(), std::io::ErrorKind::ConnectionRefused);
    }
}
