//! Addresses a program is handed from outside, and the ones it may not
//! reach by default.
//!
//! A program calls addresses it did not write: a link in a mail, a URL
//! a caller posts, one a model picked. Any of them can name this
//! machine, the private network around it, or the cloud's metadata
//! service, and a call there reaches what only the inside should. So
//! every HTTP client weft hands a node ([`guarded`]) refuses those
//! addresses unless the person who runs the program opened them
//! ([`PrivateHosts`]): by listing the host (`[network] private_hosts`
//! in `weft.toml`), or by writing it in the program itself
//! ([`HostEntry::written_private`], read off the compiled program at
//! build). Link-local addresses and a cloud's metadata service are
//! never reached, whoever wrote them ([`never_reached`]).
//!
//! The check is on the address a connection actually reaches, in three
//! places that share one list:
//!
//! - a name is resolved by [`GuardedResolver`], which hands the
//!   connector only the addresses that may be reached, so what was
//!   checked is what is connected to;
//! - every connection, a redirect hop's included, is checked again once
//!   it is open, before a byte of the request is written
//!   ([`ConnectedCheck`]): this is the one that covers an address
//!   written as numbers;
//! - [`PrivateHosts::check_url`] refuses an address that is private as
//!   written before anything is dialed, where the URL is in hand (a
//!   redirect hop, a client's first request, the fake test rig).
//!
//! The cost is one address check per connection: a pooled connection is
//! not checked again.
//!
//! An opening belongs to whoever it was made for. A list can stand on
//! another ([`PrivateHosts::opening`]): the address somebody typed into
//! a connection opens for that connection's client alone, and a
//! program's list opens for the calls a shared process makes for that
//! program. Each list has its own client, so a connection one list
//! opened is never reused under another.
//!
//! A client that refuses uses no proxy. Through one, the address weft
//! checks would be the proxy's, never the one the request reaches, and a
//! proxy on the private network would have every call refused. So a
//! worker's calls do not read `HTTP_PROXY` and its kin ([`guarded`]),
//! and one that has any set says so once in its log. The same goes for
//! what the listener sends for a program ([`opening_nothing`]). A list
//! that refuses nothing ([`process`] in weft's own services) keeps the
//! proxy its environment names.
//!
//! The calls weft's own services make for a connection (signing it in,
//! renewing it, subscribing to its events) belong to no program's list:
//! [`services`] holds them.
//!
//! A socket that is not HTTP (a WebSocket, a mail server's pipe) is
//! dialed through [`PrivateHosts::connect`], which checks it the same
//! way.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};

use hyper_util::client::legacy::connect::{Connection, HttpInfo};

pub use crate::hosts::{never_reached, private_reason, HostEntry};
use crate::hosts::{canonical, LINK_LOCAL, THIS_MACHINE};

pub mod services;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The ports of one private address an allowed name resolved to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ports {
    Any,
    Only(BTreeSet<u16>),
}

impl Ports {
    pub(crate) fn of(port: Option<u16>) -> Self {
        port.map_or(Ports::Any, |port| Ports::Only(BTreeSet::from([port])))
    }

    pub(crate) fn with(self, other: Ports) -> Self {
        match (self, other) {
            (Ports::Only(mut a), Ports::Only(b)) => {
                a.extend(b);
                Ports::Only(a)
            }
            _ => Ports::Any,
        }
    }

    pub(crate) fn holds(&self, port: u16) -> bool {
        match self {
            Ports::Any => true,
            Ports::Only(ports) => ports.contains(&port),
        }
    }
}

/// Who opens a list's hosts, which is what a refusal points at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WayOut {
    /// The person who runs the program, in its `weft.toml`.
    WeftToml,
    /// The author of a node test, on its rig, standing for the program's
    /// `weft.toml`.
    TestRig,
}

/// The private hosts a process may reach: what the person who runs the
/// program listed (`[network] private_hosts` in `weft.toml`), the
/// addresses weft itself handed the program (its own infra's
/// endpoints), and the address a connection's owner typed for it (a
/// recipe's `base_url`). Empty, every private address is refused.
#[derive(Debug, Default)]
pub struct PrivateHosts {
    /// Set on the list of a process that runs no program
    /// ([`process`], until [`Self::guard_a_program`]): nothing is refused.
    runs_no_program: std::sync::atomic::AtomicBool,
    /// Set on the list of a node test (a fake rig's, or the test
    /// server's process): its refusals name the rig's way out.
    runs_tests: std::sync::atomic::AtomicBool,
    /// The list this one stands on ([`Self::opening`]): what it opens,
    /// this one opens too.
    parent: Option<Arc<PrivateHosts>>,
    entries: RwLock<BTreeSet<HostEntry>>,
    /// The lists standing on this one, by what they add, so the same
    /// opening is one list and one client however often it is asked for.
    openings: Mutex<Vec<(BTreeSet<HostEntry>, Arc<PrivateHosts>)>>,
    /// This list's clients, built at their first use.
    clients: std::sync::OnceLock<Clients>,
    /// The private addresses an allowed NAME resolved to, with the ports
    /// its entries open: what lets the check on the open connection,
    /// which sees an address and no name, pass them.
    resolved: Mutex<HashMap<IpAddr, Ports>>,
}

impl PrivateHosts {
    /// A list allowing `entries`, each as [`HostEntry::parse`] reads it.
    pub fn of<'a>(entries: impl IntoIterator<Item = &'a str>) -> Result<Self, String> {
        let hosts = Self::default();
        for entry in entries {
            hosts.allow(entry)?;
        }
        Ok(hosts)
    }

    /// The empty list of a fake node test, whose refusals also name the
    /// rig's own way to open a host.
    pub fn of_a_test_rig() -> Self {
        Self { runs_tests: std::sync::atomic::AtomicBool::new(true), ..Self::default() }
    }

    fn way_out(&self) -> WayOut {
        match &self.parent {
            Some(parent) => parent.way_out(),
            None if self.runs_tests.load(std::sync::atomic::Ordering::Relaxed) => WayOut::TestRig,
            None => WayOut::WeftToml,
        }
    }

    /// This list refusing `host` at `port`, which stands for `ip` when it
    /// is a name whose address is known.
    fn refused(&self, host: &str, port: Option<u16>, ip: Option<IpAddr>, why: &'static str) -> Refused {
        let entry = HostEntry::at(host, port);
        let never = entry.as_ref().is_some_and(HostEntry::never_reached) || ip.is_some_and(never_reached);
        Refused { host: host.to_string(), entry, ip, why, way_out: (!never).then(|| self.way_out()) }
    }

    /// Allow one more host, written as in `weft.toml`.
    pub fn allow(&self, written: &str) -> Result<(), String> {
        self.allow_entry(HostEntry::parse(written)?);
        Ok(())
    }

    /// Allow the host and port of `url`: an address weft handed the
    /// program itself, or one the owner of a connection typed for it. A
    /// text that is no URL allows nothing (whoever calls it fails on its
    /// own).
    pub fn allow_url(&self, url: &str) {
        if let Some(entry) = HostEntry::exactly(url) {
            self.allow_entry(entry);
        }
    }

    /// Take back what [`Self::allow_url`] opened: the address now belongs
    /// to somebody else.
    pub fn forget_url(&self, url: &str) {
        if let Some(entry) = HostEntry::exactly(url) {
            self.entries.write().unwrap().remove(&entry);
        }
    }

    fn allow_entry(&self, entry: HostEntry) {
        // Read first: after the first call for an address the write lock
        // is never taken again, and this runs once per opened connection.
        if self.entries.read().unwrap().contains(&entry) {
            return;
        }
        self.entries.write().unwrap().insert(entry);
    }

    /// From now on this list refuses: the process runs a program. The
    /// worker says so as it starts, before it loads one.
    pub fn guard_a_program(&self) {
        self.runs_no_program.store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// [`Self::guard_a_program`] for the process that runs live node
    /// tests: a node under test is refused what it is refused in a
    /// program.
    pub fn guard_node_tests(&self) {
        self.runs_tests.store(true, std::sync::atomic::Ordering::Relaxed);
        self.guard_a_program();
    }

    fn refuses_nothing(&self) -> bool {
        match &self.parent {
            Some(parent) => parent.refuses_nothing(),
            None => self.runs_no_program.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    fn opens(&self, host: &str, port: Option<u16>) -> bool {
        self.entries.read().unwrap().iter().any(|entry| entry.opens(host, port))
            || self.parent.as_ref().is_some_and(|parent| parent.opens(host, port))
    }

    /// The ports this list opens on the name `name`, when it lists it.
    fn ports_of(&self, name: &str) -> Option<Ports> {
        let own = self.entries.read().unwrap().iter().filter(|entry| entry.host() == name).map(|entry| Ports::of(entry.port())).reduce(Ports::with);
        let above = self.parent.as_ref().and_then(|parent| parent.ports_of(name));
        match (own, above) {
            (Some(own), Some(above)) => Some(own.with(above)),
            (own, above) => own.or(above),
        }
    }

    /// A list that opens what this one opens and `entries` besides, for
    /// one owner of them: a connection whose address somebody typed, a
    /// program a shared process calls for. It has its own client, so
    /// what it opens is reached by nobody else. The same entries give
    /// the same list; with none, this list itself.
    pub fn opening(self: &Arc<Self>, entries: impl IntoIterator<Item = HostEntry>) -> Arc<PrivateHosts> {
        let entries: BTreeSet<HostEntry> = entries.into_iter().collect();
        if entries.is_empty() {
            return self.clone();
        }
        let mut openings = self.openings.lock().unwrap();
        if let Some((_, kept)) = openings.iter().find(|(of, _)| *of == entries) {
            return kept.clone();
        }
        let made = Arc::new(PrivateHosts { parent: Some(self.clone()), entries: RwLock::new(entries.clone()), ..PrivateHosts::default() });
        // The oldest goes when the list is full: whoever still holds it
        // keeps using it, and the next asker gets a new one.
        if openings.len() == OPENINGS_KEPT {
            openings.remove(0);
        }
        openings.push((entries, made.clone()));
        made
    }

    /// [`Self::opening`] for hosts written as `weft.toml` writes them: a
    /// program's `private_hosts`, as a shared process is handed them.
    pub fn opening_written<'a>(self: &Arc<Self>, written: impl IntoIterator<Item = &'a str>) -> Result<Arc<PrivateHosts>, String> {
        let entries = written.into_iter().map(HostEntry::parse).collect::<Result<Vec<_>, _>>()?;
        Ok(self.opening(entries))
    }

    /// [`Self::opening`] for the host and port of `url`, an address the
    /// owner of a connection typed for it. A text that is no URL opens
    /// nothing (whoever calls it fails on its own).
    pub fn opening_for_url(self: &Arc<Self>, url: &str) -> Arc<PrivateHosts> {
        self.opening(HostEntry::exactly(url))
    }

    /// This list's HTTP client: connection establishment bounded, no
    /// total timeout (streams run long), redirects followed and checked
    /// at every hop ([`guarded`]).
    pub fn client(self: &Arc<Self>) -> &reqwest::Client {
        &self.clients().following
    }

    /// The same client following no redirect: whoever sends through it
    /// follows them itself, deciding at each hop what the next request
    /// still carries (`crate::access::client::AuthMiddleware`).
    pub fn client_following_nothing(self: &Arc<Self>) -> &reqwest::Client {
        &self.clients().following_nothing
    }

    fn clients(self: &Arc<Self>) -> &Clients {
        self.clients.get_or_init(|| {
            // The clients are kept by the list, so they hold it weakly:
            // a list nobody uses any more goes, its clients with it.
            let base = || {
                guarded_by(crate::net::http_client(), Held::Weakly(Arc::downgrade(self)))
                    .connect_timeout(std::time::Duration::from_secs(10))
                    // Some APIs (GitHub) refuse UA-less requests outright.
                    .user_agent("weft")
            };
            Clients {
                following: base().build().expect("client construction only parses defaults"),
                following_nothing: base()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .expect("client construction only parses defaults"),
            }
        })
    }

    /// Open a TCP connection to `host:port` for something that is not
    /// HTTP (a WebSocket, a mail server), checked as a guarded client
    /// checks its own: a name by what it resolves to, an address as
    /// written, and the open connection once more.
    pub async fn connect(self: &Arc<Self>, host: &str, port: u16) -> std::io::Result<tokio::net::TcpStream> {
        let refused = |refused: Refused| std::io::Error::other(refused);
        let addrs = self.addresses(host, port).await?;
        let mut last = None;
        for addr in addrs {
            match tokio::net::TcpStream::connect(addr).await {
                Ok(stream) => {
                    self.check_connected(stream.peer_addr()?).map_err(refused)?;
                    return Ok(stream);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("`addresses` answers at least one"))
    }

    /// The addresses `host:port` may be dialed at, for a library that
    /// opens its own connection: handed these instead of the name, it
    /// connects to what was checked. Refused when none may be, and an
    /// error when the name has none: a library handed an empty list
    /// could look the name up itself.
    pub async fn addresses(&self, host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
        let refused = |refused: Refused| std::io::Error::other(refused);
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = bare.parse::<IpAddr>() {
            let addr = SocketAddr::new(ip, port);
            self.check_written(addr).map_err(refused)?;
            return Ok(vec![addr]);
        }
        self.check_name(bare, Some(port)).map_err(refused)?;
        let found: Vec<SocketAddr> = tokio::net::lookup_host((bare, port)).await?.collect();
        let asked = HostEntry::at(bare, Some(port));
        some_address(host, self.admit_resolved(bare, found).map_err(|e| refused(e.on_the_port_of(asked)))?)
    }

    /// The hosts this list itself opens, as `weft.toml` writes them.
    pub fn written(&self) -> Vec<String> {
        self.entries.read().unwrap().iter().map(HostEntry::to_string).collect()
    }

    /// Refuse a metadata service's name, whatever it resolves to. (A name
    /// no entry holds is none of theirs.)
    fn check_name(&self, name: &str, port: Option<u16>) -> Result<(), Refused> {
        let never = HostEntry::at(name, port).is_some_and(|entry| entry.never_reached());
        match !self.refuses_nothing() && never {
            true => Err(self.refused(name, port, None, LINK_LOCAL)),
            false => Ok(()),
        }
    }

    /// Refuse the address `addr` as somebody wrote it, in numbers.
    fn check_written(&self, addr: SocketAddr) -> Result<(), Refused> {
        if self.refuses_nothing() {
            return Ok(());
        }
        let ip = canonical(addr.ip());
        match private_reason(ip) {
            Some(why) if never_reached(ip) || !self.opens(&ip.to_string(), Some(addr.port())) => {
                Err(self.refused(&ip.to_string(), Some(addr.port()), None, why))
            }
            _ => Ok(()),
        }
    }

    /// Refuse `url` when the address it WRITES is private and not
    /// allowed: an address in numbers, `localhost`, or a metadata
    /// service's name. Any other name is passed here and judged when it
    /// is resolved. Pure, so the fake test rig asks it too.
    pub fn check_url(&self, url: &url::Url) -> Result<(), Refused> {
        if self.refuses_nothing() {
            return Ok(());
        }
        let port = url.port_or_known_default();
        let of_ip = |ip: IpAddr| (canonical(ip).to_string(), Some(canonical(ip)), private_reason(ip));
        let (host, ip, why) = match url.host() {
            Some(url::Host::Ipv4(ip)) => of_ip(IpAddr::V4(ip)),
            Some(url::Host::Ipv6(ip)) => of_ip(IpAddr::V6(ip)),
            Some(url::Host::Domain(name)) => {
                self.check_name(name, port)?;
                let name = name.trim_end_matches('.').to_ascii_lowercase();
                let local = name == "localhost" || name.ends_with(".localhost");
                (name, None, local.then_some(THIS_MACHINE))
            }
            None => return Ok(()),
        };
        match why {
            Some(why) if ip.is_some_and(never_reached) || !self.opens(&host, port) => Err(self.refused(&host, port, ip, why)),
            _ => Ok(()),
        }
    }

    /// The addresses of `addrs`, what `name` resolved to, a connection
    /// may be opened to. An allowed name keeps them all but the ones
    /// nothing opens ([`never_reached`]); any other keeps its public
    /// ones. Refused when none is left.
    pub(crate) fn admit_resolved(&self, name: &str, addrs: Vec<SocketAddr>) -> Result<Vec<SocketAddr>, Refused> {
        if self.refuses_nothing() {
            return Ok(addrs);
        }
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        self.check_name(&name, None)?;
        let ports = self.ports_of(&name);
        let mut shut = None;
        let kept: Vec<SocketAddr> = addrs
            .into_iter()
            .filter(|addr| {
                let ip = canonical(addr.ip());
                let Some(why) = private_reason(ip) else { return true };
                if ports.is_some() && !never_reached(ip) {
                    return true;
                }
                // One a line in weft.toml opens says more than one
                // nothing opens.
                if shut.is_none_or(|(before, _)| never_reached(before)) {
                    shut = Some((ip, why));
                }
                false
            })
            .collect();
        if let Some(ports) = ports {
            let mut resolved = self.resolved.lock().unwrap();
            for ip in kept.iter().map(|addr| canonical(addr.ip())).filter(|ip| private_reason(*ip).is_some()) {
                let ports = match resolved.remove(&ip) {
                    Some(before) => before.with(ports.clone()),
                    None => ports.clone(),
                };
                resolved.insert(ip, ports);
            }
        }
        match shut {
            Some((ip, why)) if kept.is_empty() => Err(self.refused(&name, None, Some(ip), why)),
            _ => Ok(kept),
        }
    }

    /// Whether the open connection to `addr` may be used.
    fn check_connected(&self, addr: SocketAddr) -> Result<(), Refused> {
        if self.refuses_nothing() {
            return Ok(());
        }
        let ip = canonical(addr.ip());
        let Some(why) = private_reason(ip) else { return Ok(()) };
        let port = addr.port();
        let by_name = self.resolved.lock().unwrap().get(&ip).is_some_and(|ports| ports.holds(port));
        if !never_reached(ip) && (by_name || self.opens(&ip.to_string(), Some(port))) {
            return Ok(());
        }
        Err(self.refused(&ip.to_string(), Some(port), None, why))
    }
}

/// `found`, what `host` resolved to, or that it resolved to nothing.
fn some_address(host: &str, found: Vec<SocketAddr>) -> std::io::Result<Vec<SocketAddr>> {
    match found.is_empty() {
        true => Err(std::io::Error::new(std::io::ErrorKind::NotFound, format!("'{host}' resolved to no address"))),
        false => Ok(found),
    }
}

/// A private address weft did not let a program reach. Its text names
/// the host and the lines that open it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// The host as it was asked for.
    host: String,
    /// The host, and the port when it is known: the entry that opens it.
    /// `None` for a host no list can name (a `{host}` nothing filled).
    pub entry: Option<HostEntry>,
    /// The address the host stands for, when it is a name.
    pub ip: Option<IpAddr>,
    why: &'static str,
    /// Who can open it; `None` when nobody can ([`never_reached`]).
    way_out: Option<WayOut>,
}

impl Refused {
    /// This refusal naming the port too, when it is of the host `asked`
    /// names: the line to add then opens that port and no other.
    pub(crate) fn on_the_port_of(self, asked: Option<HostEntry>) -> Self {
        match (&self.entry, &asked) {
            (Some(entry), Some(at)) if entry.port().is_none() && entry.host() == at.host() => Self { entry: asked, ..self },
            _ => self,
        }
    }

    /// The refusal inside `error`, when a refused address is why a call
    /// failed: a client's error wraps it several layers deep.
    pub fn in_error<'e>(error: &'e (dyn std::error::Error + 'static)) -> Option<&'e Refused> {
        let mut at = Some(error);
        while let Some(error) = at {
            if let Some(refused) = error.downcast_ref::<Refused>() {
                return Some(refused);
            }
            // An `io::Error` made around another error answers that
            // error's source as its own, so the one it holds is asked
            // for by name.
            if let Some(held) = error.downcast_ref::<std::io::Error>().and_then(std::io::Error::get_ref) {
                if let Some(refused) = held.downcast_ref::<Refused>() {
                    return Some(refused);
                }
            }
            at = error.source();
        }
        None
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Refused { host, entry, ip, why, way_out } = self;
        let leads = match ip {
            Some(ip) if host.parse::<IpAddr>().is_err() => format!("the name leads to {why} ({ip})"),
            Some(ip) => format!("it is {why} ({ip})"),
            None => format!("it is {why}"),
        };
        let Some(entry) = entry else {
            return write!(
                f,
                "weft did not call '{host}': {leads}. No host name has every character of it, so no `private_hosts` entry \
                 opens it. Look at what built the address: a placeholder nothing filled reads like this, and a name with \
                 accents or other scripts has to be written in its xn-- form"
            );
        };
        let Some(way_out) = way_out else {
            return write!(f, "weft did not call '{entry}': {leads}. A program never reaches such an address, and no setting opens it");
        };
        let one_port = match entry.port() {
            Some(_) => String::new(),
            None => format!(" (\"{entry}:<port>\" opens one port only)"),
        };
        write!(
            f,
            "weft did not call '{entry}': {leads}, and a program reaches such an address \
             only when its weft.toml lists it. If this program is meant to call it, add \"{entry}\" to \
             `private_hosts` under `[network]` in weft.toml and build again{one_port}. In a weft.toml \
             with no such list yet, these two lines make it:\n\n[network]\nprivate_hosts = [\"{entry}\"]\n"
        )?;
        match way_out {
            WayOut::WeftToml => Ok(()),
            WayOut::TestRig => write!(f, "\nThis is a node test: `rig.allow_private_host(\"{entry}\")` opens it here, in place of weft.toml.\n"),
        }
    }
}

impl std::error::Error for Refused {}

/// What a run may call although no list opens it: the addresses weft
/// itself runs for it (its program's infra, the store its files are in).
/// Asked only about an address the list refused, so a call that is let
/// through never pays for it.
#[async_trait::async_trait]
pub trait OwnAddresses: Send + Sync {
    /// The list that opens `url` for this run, when it is one of its own.
    async fn hosts_for(&self, url: &url::Url) -> Option<Arc<PrivateHosts>>;
}

/// What one caller's calls may reach: a list, and the addresses weft
/// runs for the run they are made in.
#[derive(Clone)]
pub struct Reach {
    hosts: Arc<PrivateHosts>,
    own: Option<Arc<dyn OwnAddresses>>,
}

impl Reach {
    /// What `hosts` opens, and nothing else.
    pub fn of(hosts: &Arc<PrivateHosts>) -> Self {
        Self { hosts: hosts.clone(), own: None }
    }

    /// This reach, and the addresses `own` answers for.
    pub fn with_own(self, own: Arc<dyn OwnAddresses>) -> Self {
        Self { own: Some(own), ..self }
    }

    /// The list, without the run's own addresses.
    pub fn hosts(&self) -> &Arc<PrivateHosts> {
        &self.hosts
    }

    /// This reach over another list.
    pub fn over(&self, hosts: Arc<PrivateHosts>) -> Self {
        Self { hosts, own: self.own.clone() }
    }

    /// The list a call to `url` goes through: this one, or the run's own
    /// when this one refuses an address weft runs for it.
    pub async fn hosts_for(&self, url: &url::Url) -> Result<Arc<PrivateHosts>, Refused> {
        let Err(refused) = self.hosts.check_url(url) else { return Ok(self.hosts.clone()) };
        match &self.own {
            Some(own) if refused.entry.as_ref().is_some_and(|entry| !entry.never_reached()) => own.hosts_for(url).await.ok_or(refused),
            _ => Err(refused),
        }
    }
}

/// The list of the process: a worker runs one program, whose
/// `weft.toml` fills it when the worker loads the program.
///
/// It refuses once the process says it runs a program
/// ([`PrivateHosts::guard_a_program`], the worker's first act). The
/// refusal's way out is the program's `weft.toml`, and weft's own
/// services (the broker, the dispatcher) run no program and read none,
/// so a refusal of their own calls would name a lever that does not
/// exist for them: this list refuses them nothing. A call a service
/// makes for a program (a trigger's poll, in the listener) is never
/// checked against it, but against that program's own list, on
/// [`opening_nothing`].
pub fn process() -> &'static Arc<PrivateHosts> {
    static HOSTS: std::sync::OnceLock<Arc<PrivateHosts>> = std::sync::OnceLock::new();
    HOSTS.get_or_init(|| {
        Arc::new(PrivateHosts { runs_no_program: std::sync::atomic::AtomicBool::new(true), ..PrivateHosts::default() })
    })
}

/// A list that refuses every private address, in every process: what a
/// process shared by several programs opens each program's own list on
/// ([`PrivateHosts::opening_written`]). It never stands on [`process`],
/// which in such a process refuses nothing.
pub fn opening_nothing() -> &'static Arc<PrivateHosts> {
    static HOSTS: std::sync::OnceLock<Arc<PrivateHosts>> = std::sync::OnceLock::new();
    HOSTS.get_or_init(Arc::default)
}

/// `builder` with the three checks of this module on `hosts`. It sets
/// the redirect policy (ten hops at most, each checked), so a caller
/// that wants another sets its own after this and checks the hops
/// itself.
pub fn guarded(builder: reqwest::ClientBuilder, hosts: &Arc<PrivateHosts>) -> reqwest::ClientBuilder {
    guarded_by(builder, Held::Strongly(hosts.clone()))
}

fn guarded_by(builder: reqwest::ClientBuilder, hosts: Held) -> reqwest::ClientBuilder {
    let at_redirect = hosts.clone();
    // Through a proxy the checks below would see the proxy's address,
    // never the one the request reaches (module doc). A list that
    // refuses nothing has nothing to see.
    let builder = match hosts.list().is_ok_and(|hosts| hosts.refuses_nothing()) {
        true => builder,
        false => {
            say_a_proxy_is_not_used();
            builder.no_proxy()
        }
    };
    builder
        .dns_resolver(GuardedResolver(hosts.clone()))
        .connector_layer(ConnectedCheck(hosts))
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            match at_redirect.list().map(|hosts| hosts.check_url(attempt.url())) {
                Ok(Ok(())) => crate::retry::follow(attempt),
                Ok(Err(refused)) => attempt.error(refused),
                Err(gone) => attempt.error(gone),
            }
        }))
}

/// How a client holds the list it checks against: a client the list
/// keeps holds it weakly, or neither would ever go.
#[derive(Clone)]
enum Held {
    Strongly(Arc<PrivateHosts>),
    Weakly(std::sync::Weak<PrivateHosts>),
}

impl Held {
    /// The list, or why nothing is sent: it is gone, which whoever sends
    /// through one of its clients prevents by holding the list
    /// (`crate::access::client::OutsideGuard` does).
    fn list(&self) -> Result<Arc<PrivateHosts>, ListGone> {
        match self {
            Held::Strongly(hosts) => Ok(hosts.clone()),
            Held::Weakly(hosts) => hosts.upgrade().ok_or(ListGone),
        }
    }
}

#[derive(Debug)]
struct ListGone;

impl std::fmt::Display for ListGone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("weft no longer holds the list of private hosts this client checks against, so it did not send (a bug in weft)")
    }
}

impl std::error::Error for ListGone {}

/// How many redirects a guarded client follows before it gives up.
pub const MAX_REDIRECTS: usize = 10;

/// How many lists one list keeps standing on it ([`PrivateHosts::opening`]).
const OPENINGS_KEPT: usize = 64;

/// The two clients of one list ([`PrivateHosts::client`]).
#[derive(Debug)]
struct Clients {
    following: reqwest::Client,
    following_nothing: reqwest::Client,
}

/// Say once, in the log, that a proxy this process was told about is not
/// used for the calls weft checks.
fn say_a_proxy_is_not_used() {
    static SAID: std::sync::Once = std::sync::Once::new();
    SAID.call_once(|| {
        let set: Vec<&str> = ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"]
            .into_iter()
            .filter(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
            .collect();
        if !set.is_empty() {
            tracing::warn!(
                target: "weft_core::outside",
                "{} is set, and the calls a program makes do not go through it: weft checks the address each call reaches, which a proxy would hide",
                set.join(", ")
            );
        }
    });
}

/// Resolves a name with the system's resolver and hands on only the
/// addresses its list admits.
struct GuardedResolver(Held);

impl reqwest::dns::Resolve for GuardedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let hosts = self.0.list();
        Box::pin(async move {
            let hosts = hosts?;
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            let admitted = hosts.admit_resolved(name.as_str(), addrs)?;
            Ok(Box::new(admitted.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Who judges the address an open connection reached.
pub(crate) trait JudgesConnections: Clone + Send + 'static {
    fn judge(&self, reached: SocketAddr) -> Result<(), BoxError>;
}

impl JudgesConnections for Held {
    fn judge(&self, reached: SocketAddr) -> Result<(), BoxError> {
        Ok(self.list()?.check_connected(reached)?)
    }
}

/// The connector layer that checks each connection once it is open.
#[derive(Clone)]
pub(crate) struct ConnectedCheck<J>(pub(crate) J);

impl<S, J: Clone> tower::Layer<S> for ConnectedCheck<J> {
    type Service = CheckedConnector<S, J>;

    fn layer(&self, inner: S) -> Self::Service {
        CheckedConnector { inner, judge: self.0.clone() }
    }
}

#[derive(Clone)]
pub(crate) struct CheckedConnector<S, J> {
    inner: S,
    judge: J,
}

impl<S, J, Request> tower::Service<Request> for CheckedConnector<S, J>
where
    S: tower::Service<Request, Error = BoxError>,
    S::Response: Connection + Send,
    S::Future: Send + 'static,
    J: JudgesConnections,
{
    type Response = S::Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let connecting = self.inner.call(request);
        let judge = self.judge.clone();
        Box::pin(async move {
            let connection = connecting.await?;
            let mut extras = http::Extensions::new();
            connection.connected().get_extras(&mut extras);
            // A connection that does not say where it landed cannot be
            // checked, so it is not used.
            let Some(info) = extras.get::<HttpInfo>() else {
                return Err("weft could not tell which address this connection reached, so it did not use it".into());
            };
            judge.judge(info.remote_addr())?;
            Ok(connection)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    #[test]
    fn private_addresses_are_told_from_public_ones_in_every_spelling() {
        for private in [
            "127.0.0.1", "127.8.9.1", "0.0.0.0", "10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.20",
            "100.64.0.1", "100.100.100.200", "169.254.169.254", "198.18.0.1", "224.0.0.1", "255.255.255.255",
            "::1", "::", "fd00:ec2::254", "fc00::1", "fe80::1", "fec0::1", "ff02::1",
            // An IPv6 address that stands for a private IPv4 one.
            "::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "::127.0.0.1", "64:ff9b::a00:1",
            "2002:7f00:1::", "2002:c0a8:101::1", "::ffff:0:127.0.0.1", "::ffff:0:169.254.169.254",
            "64:ff9b:1:7f00:0:100::", "64:ff9b:1:a00:0:100::",
        ] {
            assert!(private_reason(ip(private)).is_some(), "{private} is private");
        }
        for public in [
            "1.1.1.1", "8.8.8.8", "172.32.0.1", "100.128.0.1", "192.0.2.1", "203.0.113.9", "2606:4700::1111",
            "::ffff:8.8.8.8", "64:ff9b::808:808", "2002:808:808::1", "::ffff:0:8.8.8.8", "64:ff9b:1:808:8:800::",
        ] {
            assert_eq!(private_reason(ip(public)), None, "{public} is public");
        }
    }

    /// The entry that opens what `refused` refused.
    fn asked(refused: &Refused) -> String {
        refused.entry.as_ref().expect("a host a list can name").to_string()
    }

    /// A host no list can name is refused where it leads inside, as any
    /// other is, and the refusal offers no line that could not be read.
    #[test]
    fn a_host_no_list_can_name_is_judged_like_any_other() {
        let hosts = PrivateHosts::default();
        for url in ["http://{host}/mint", "http://{{host}}:8000/x"] {
            hosts.allow_url(url);
            assert_eq!(hosts.written(), Vec::<String>::new(), "{url} opens nothing");
        }
        let at = |ip: &str| SocketAddr::new(ip.parse().unwrap(), 0);
        let resolved = hosts.admit_resolved("{host}", vec![at("10.0.0.1")]).unwrap_err();
        let written = hosts.check_url(&"http://{x}.localhost/".parse().unwrap()).unwrap_err();
        for refused in [resolved, written] {
            let said = refused.to_string();
            assert!(said.contains("Look at what built the address") && !said.contains("[network]"), "{said}");
        }
        assert_eq!(hosts.admit_resolved("{host}", vec![at("1.1.1.1")]).unwrap(), vec![at("1.1.1.1")]);
    }

    #[test]
    fn an_entry_reads_a_host_with_or_without_a_port() {
        let parse = |text: &str| HostEntry::parse(text).unwrap().to_string();
        assert_eq!(parse("LocalHost:11434"), "localhost:11434");
        assert_eq!(parse("nas.local."), "nas.local");
        assert_eq!(parse("metadata:80"), "metadata:80", "one word may be anybody's machine");
        assert_eq!(parse("192.168.1.20:9000"), "192.168.1.20:9000");
        assert_eq!(parse("::1"), "::1");
        assert_eq!(parse("[::1]:8080"), "[::1]:8080");
        assert_eq!(parse("::ffff:127.0.0.1"), "127.0.0.1");
        for bad in ["", "http://localhost:11434", "localhost/v1", "localhost:port", "[::1", "a b", "169.254.169.254", "metadata.google.internal:80"] {
            let why = HostEntry::parse(bad).unwrap_err();
            assert!(why.contains("localhost:11434"), "the refusal shows the spelling: {why}");
        }
    }

    #[test]
    fn a_private_address_as_written_is_refused_until_its_host_and_port_are_allowed() {
        let hosts = PrivateHosts::default();
        let url = |text: &str| url::Url::parse(text).unwrap();
        for private in [
            "http://localhost:11434/v1", "http://LOCALHOST./x", "http://api.localhost/x", "http://127.0.0.1:8080/",
            "http://[::1]/", "http://[::ffff:10.0.0.1]/", "http://169.254.169.254/latest/meta-data", "https://10.0.0.5/",
        ] {
            assert!(hosts.check_url(&url(private)).is_err(), "{private} is refused");
        }
        // A name is judged when it resolves, not here.
        for passed in ["https://api.example.com/x", "http://db.internal:5432/"] {
            assert!(hosts.check_url(&url(passed)).is_ok(), "{passed} is passed on");
        }
        hosts.allow("localhost:11434").unwrap();
        assert!(hosts.check_url(&url("http://localhost:11434/v1")).is_ok());
        assert!(hosts.check_url(&url("http://localhost:11435/v1")).is_err(), "an entry with a port opens that port only");
        hosts.allow("10.0.0.5").unwrap();
        assert!(hosts.check_url(&url("https://10.0.0.5/")).is_ok());
        assert!(hosts.check_url(&url("http://[::ffff:10.0.0.5]:81/")).is_ok(), "one address, whatever its spelling");
        hosts.allow_url("http://127.0.0.1:8080/base");
        assert!(hosts.check_url(&url("http://127.0.0.1:8080/")).is_ok());
        assert!(hosts.check_url(&url("http://127.0.0.1:8081/")).is_err());
    }

    /// What a program writes opens its exact host and port when the text
    /// itself is private; a public-looking name opens nothing, since its
    /// owner decides where it leads, and neither does a metadata service.
    #[test]
    fn a_written_address_opens_only_when_its_text_is_private() {
        let opened = |text: &str| HostEntry::written_private(text).map(|entry| entry.to_string());
        for (written, entry) in [
            ("http://localhost:11434/v1", "localhost:11434"), ("http://api.localhost:3000", "api.localhost:3000"),
            ("https://192.168.1.20/x", "192.168.1.20:443"), ("ws://[::1]:8080/s", "[::1]:8080"),
            ("http://nas:9000/bucket", "nas:9000"), ("http://NAS.local./", "nas.local:80"),
            ("http://db.internal:81/", "db.internal:81"), (" http://box.home.arpa ", "box.home.arpa:80"),
            // The whole text is the address, with no scheme.
            ("localhost:11434", "localhost:11434"), (" 192.168.1.20:9000 ", "192.168.1.20:9000"), ("NAS.local:5432", "nas.local:5432"),
            ("[::1]:8080", "[::1]:8080"), ("redis:6379", "redis:6379"), ("postgres://app@db.lan:5432/app", "db.lan:5432"),
        ] {
            assert_eq!(opened(written).as_deref(), Some(entry), "{written}");
        }
        for nothing in [
            "https://feed.example.com/rss", "http://nas.mycompany.com:9000", "https://1.1.1.1/", "see http://localhost:1/",
            "see localhost:11434", "localhost:11434 is up", "localhost:11434, nas.local:80", "1.1.1.1:80", "nas.mycompany.com:9000",
            // No port: opening it would open them all.
            "localhost", "nas.local", "192.168.1.20", "::1", "[::1]", "nas.local:",
            // No address at all.
            "16:9", "10:30", "12:30:45", "10.5:80", "a:b:80", "localhost:http", "localhost:70000",
            "metadata.google.internal:80", "169.254.169.254:80", "[fe80::1]:80",
            "http://metadata.google.internal/x", "http://metadata.goog/", "http://instance-data.ec2.internal/",
            "http://169.254.169.254/latest", "http://[fd00:ec2::254]/", "http://[fe80::1]/", "custom://localhost/", "",
            // A template, before anything filled it.
            "http://{{host}}:8000/x", "http://{host}/mint", "{{host}}:8000",
        ] {
            assert_eq!(opened(nothing), None, "{nothing}");
        }
    }

    /// Link-local and metadata addresses stay shut to a list, a typed
    /// address and a name that resolves there, and the refusal offers no
    /// setting.
    #[tokio::test]
    async fn a_metadata_address_is_never_reached() {
        let process = Arc::new(PrivateHosts::default());
        for host in ["169.254.169.254", "metadata.google.internal", "[fd00:ec2::254]", "[::ffff:169.254.169.254]"] {
            assert!(process.allow(host).is_err(), "{host} is not listed");
            let url = format!("http://{host}/latest/meta-data");
            for hosts in [process.clone(), process.opening_for_url(&url)] {
                let refused = hosts.check_url(&url::Url::parse(&url).unwrap()).unwrap_err().to_string();
                assert!(refused.contains("no setting opens it") && !refused.contains("weft.toml"), "{refused}");
                let err = hosts.connect(host, 80).await.unwrap_err();
                assert!(Refused::in_error(&err).is_some(), "{host}: {err:?}");
            }
        }
        // A listed name keeps its other addresses, and an open connection
        // to a link-local one is dropped.
        process.allow("nas.local").unwrap();
        let at = |text: &str| SocketAddr::new(ip(text), 80);
        assert_eq!(process.admit_resolved("nas.local", vec![at("169.254.169.254"), at("10.0.0.1")]).unwrap(), vec![at("10.0.0.1")]);
        assert!(process.admit_resolved("nas.local", vec![at("169.254.169.254")]).is_err());
        assert!(process.check_connected(at("169.254.169.254")).is_err());
    }

    /// The process's own list refuses nothing until the process says it
    /// runs a program: weft's own services read no `weft.toml`, so a
    /// refusal there would name a way out they do not have.
    #[test]
    fn a_list_refuses_only_once_its_process_runs_a_program() {
        let hosts = PrivateHosts { runs_no_program: std::sync::atomic::AtomicBool::new(true), ..PrivateHosts::default() };
        let here = url::Url::parse("http://127.0.0.1:8080/").unwrap();
        let addr = SocketAddr::new(ip("127.0.0.1"), 8080);
        assert!(hosts.check_url(&here).is_ok());
        assert_eq!(hosts.admit_resolved("nas.local", vec![addr]).unwrap(), vec![addr]);
        assert!(hosts.check_connected(addr).is_ok());
        hosts.guard_a_program();
        assert!(hosts.check_url(&here).is_err());
        assert!(hosts.admit_resolved("nas.local", vec![addr]).is_err());
        assert!(hosts.check_connected(addr).is_err());
    }

    /// A program's list in a shared process refuses on its own: the
    /// process's list, which refuses nothing, has no say in it.
    #[test]
    fn a_programs_list_refuses_in_a_process_that_runs_none() {
        let url: url::Url = "http://127.0.0.1:8000/x".parse().unwrap();
        assert!(process().check_url(&url).is_ok(), "the process's own calls");
        assert!(opening_nothing().check_url(&url).is_err());
        let program = opening_nothing().opening_written(["127.0.0.1:8000"]).unwrap();
        assert!(program.check_url(&url).is_ok());
        assert!(program.check_url(&"http://127.0.0.1:8001/x".parse().unwrap()).is_err());
        assert!(opening_nothing().check_url(&url).is_err(), "what one program opens stays its own");
    }

    #[test]
    fn a_name_with_no_address_is_an_error_and_never_an_empty_list() {
        let none = some_address("nas.example", Vec::new()).unwrap_err();
        assert_eq!((none.kind(), none.to_string()), (std::io::ErrorKind::NotFound, "'nas.example' resolved to no address".to_string()));
        assert_eq!(some_address("nas.example", vec![([10, 0, 0, 5], 80).into()]).unwrap().len(), 1);
    }

    #[test]
    fn the_refusal_names_the_host_and_the_lines_that_open_it() {
        let refused = PrivateHosts::default().check_url(&url::Url::parse("http://localhost:11434/v1/chat").unwrap()).unwrap_err();
        let text = refused.to_string();
        assert!(text.contains("'localhost:11434'"), "{text}");
        assert!(text.contains("this machine"), "{text}");
        assert!(text.contains("[network]\nprivate_hosts = [\"localhost:11434\"]"), "{text}");
        // Wrapped in other errors, it is still found.
        let wrapped = std::io::Error::other(refused.clone());
        assert_eq!(Refused::in_error(&wrapped), Some(&refused));
    }

    #[test]
    fn a_name_keeps_its_public_addresses_and_is_refused_with_none() {
        let hosts = PrivateHosts::default();
        let addr = |text: &str| SocketAddr::new(ip(text), 0);
        // A name answering both a public and a private address (a DNS
        // answer built to slip one in) is connected to the public one.
        let kept = hosts.admit_resolved("mixed.example", vec![addr("10.0.0.1"), addr("1.1.1.1")]).unwrap();
        assert_eq!(kept, vec![addr("1.1.1.1")]);
        let refused = hosts.admit_resolved("Inside.Example.", vec![addr("10.0.0.1"), addr("::1")]).unwrap_err();
        assert_eq!(asked(&refused), "inside.example");
        assert_eq!(refused.ip, Some(ip("10.0.0.1")));
        assert!(refused.to_string().contains("the name leads to an address on a private network (10.0.0.1)"), "{refused}");
        assert!(refused.to_string().contains("private_hosts = [\"inside.example\"]"), "{refused}");
        assert!(refused.to_string().contains("\"inside.example:<port>\""), "{refused}");
    }

    #[test]
    fn an_allowed_name_opens_what_it_resolves_to_on_its_ports_only() {
        let hosts = PrivateHosts::of(["nas.local:9000"]).unwrap();
        let resolved = vec![SocketAddr::new(ip("192.168.1.20"), 0)];
        assert_eq!(hosts.admit_resolved("nas.local", resolved.clone()).unwrap(), resolved);
        assert!(hosts.check_connected(SocketAddr::new(ip("192.168.1.20"), 9000)).is_ok());
        assert!(hosts.check_connected(SocketAddr::new(ip("192.168.1.20"), 22)).is_err(), "another port stays shut");
        assert!(hosts.check_connected(SocketAddr::new(ip("192.168.1.21"), 9000)).is_err(), "another address stays shut");
        assert!(hosts.check_connected(SocketAddr::new(ip("1.1.1.1"), 443)).is_ok(), "a public address needs no entry");
        // A second entry for the name with no port opens every port.
        hosts.allow("nas.local").unwrap();
        hosts.admit_resolved("nas.local", resolved).unwrap();
        assert!(hosts.check_connected(SocketAddr::new(ip("192.168.1.20"), 22)).is_ok());
    }

    /// A server on this machine answering `200 here` on `/`, and a
    /// redirect to `to` on `/hop`.
    async fn local_server(to: Option<String>) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { return };
                let to = to.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
                    let mut read = vec![0u8; 2048];
                    let n = socket.read(&mut read).await.unwrap_or(0);
                    let asked = String::from_utf8_lossy(&read[..n]).into_owned();
                    let answer = match (&to, asked.starts_with("GET /hop")) {
                        (Some(to), true) => format!("HTTP/1.1 302 Found\r\nlocation: {to}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"),
                        _ => "HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\nhere".to_string(),
                    };
                    let _ = socket.write_all(answer.as_bytes()).await;
                });
            }
        });
        addr
    }

    fn client(hosts: &Arc<PrivateHosts>) -> reqwest::Client {
        guarded(crate::net::http_client(), hosts).build().unwrap()
    }

    #[tokio::test]
    async fn a_guarded_client_reaches_this_machine_only_where_it_is_allowed() {
        let addr = local_server(None).await;
        let hosts = Arc::new(PrivateHosts::default());
        let http = client(&hosts);
        // Written as numbers: the open connection is what is checked.
        let err = http.get(format!("http://{addr}/")).send().await.unwrap_err();
        let refused = Refused::in_error(&err).unwrap_or_else(|| panic!("a refusal, not {err:?}"));
        assert_eq!(asked(refused), addr.to_string());
        // Written as a name: the resolver refuses before any connection.
        let err = http.get(format!("http://localhost:{}/", addr.port())).send().await.unwrap_err();
        assert_eq!(Refused::in_error(&err).map(asked).as_deref(), Some("localhost"));

        hosts.allow(&format!("localhost:{}", addr.port())).unwrap();
        let body = http.get(format!("http://localhost:{}/", addr.port())).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "here");
        hosts.allow(&addr.to_string()).unwrap();
        let body = http.get(format!("http://{addr}/")).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "here");
    }

    #[tokio::test]
    async fn a_redirect_into_a_private_address_is_refused_at_the_hop() {
        let inside = local_server(None).await;
        let front = local_server(Some(format!("http://127.0.0.1:{}/", inside.port()))).await;
        // The first address is allowed; where it sends the call is not.
        let hosts = Arc::new(PrivateHosts::of([front.to_string().as_str()]).unwrap());
        let err = client(&hosts).get(format!("http://{front}/hop")).send().await.unwrap_err();
        assert!(err.is_redirect(), "refused as a redirect: {err:?}");
        assert_eq!(Refused::in_error(&err).map(asked), Some(inside.to_string()));
        hosts.allow(&inside.to_string()).unwrap();
        let body = client(&hosts).get(format!("http://{front}/hop")).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "here");
    }

    /// What a list standing on another opens is reached through its own
    /// client and no other: not the list under it, not a second list
    /// standing on the same one.
    #[tokio::test]
    async fn an_opening_is_reached_by_its_own_list_alone() {
        let addr = local_server(None).await;
        let other = local_server(None).await;
        let process = Arc::new(PrivateHosts::default());
        let typed = process.opening_for_url(&format!("http://{addr}/v1"));
        let elsewhere = process.opening_for_url(&format!("http://{other}/v1"));

        let body = typed.client().get(format!("http://{addr}/")).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "here");
        // The connection the opening just made stays its own: the list
        // under it and the other opening are refused the same address.
        for (who, hosts) in [("the list under it", &process), ("another opening", &elsewhere)] {
            let err = hosts.client().get(format!("http://{addr}/")).send().await.unwrap_err();
            assert!(Refused::in_error(&err).is_some(), "{who} is refused: {err:?}");
            let err = hosts.client_following_nothing().get(format!("http://{addr}/")).send().await.unwrap_err();
            assert!(Refused::in_error(&err).is_some(), "{who} is refused: {err:?}");
            assert!(hosts.connect("127.0.0.1", addr.port()).await.is_err(), "{who} opens no socket there");
        }
        assert!(process.check_url(&url::Url::parse(&format!("http://{addr}/")).unwrap()).is_err());
        // What the list under it opens, the opening reaches too.
        process.allow(&other.to_string()).unwrap();
        let body = typed.client().get(format!("http://{other}/")).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "here");

        // The same entries are one list, and no entry is the list itself.
        assert!(Arc::ptr_eq(&typed, &process.opening_for_url(&format!("http://{addr}/other/path"))));
        assert!(Arc::ptr_eq(&process, &process.opening([])));
        assert!(Arc::ptr_eq(&process, &process.opening_for_url("not a url")));
    }

    /// A list nobody holds goes, its clients with it: the list keeps
    /// its clients, so they must not keep it.
    #[tokio::test]
    async fn a_list_nobody_holds_is_let_go() {
        let process = Arc::new(PrivateHosts::default());
        let weak = {
            let mut last = None;
            // More than the list keeps, so the first ones are pushed out.
            for port in 0..(OPENINGS_KEPT as u16 + 2) {
                let opening = process.opening_for_url(&format!("http://127.0.0.1:{}/", 20000 + port));
                opening.client();
                last.get_or_insert_with(|| Arc::downgrade(&opening));
            }
            last.unwrap()
        };
        assert!(weak.upgrade().is_none(), "the first opening went once it was pushed out and dropped");
        assert_eq!(process.openings.lock().unwrap().len(), OPENINGS_KEPT);
    }

    /// A socket that is not HTTP is checked as a request is: an address
    /// in numbers, and a name by what it resolves to.
    #[tokio::test]
    async fn a_socket_is_refused_where_a_request_would_be() {
        let addr = local_server(None).await;
        let hosts = Arc::new(PrivateHosts::default());
        let err = hosts.connect("127.0.0.1", addr.port()).await.unwrap_err();
        assert_eq!(Refused::in_error(&err).map(asked), Some(addr.to_string()));
        let err = hosts.connect("localhost", addr.port()).await.unwrap_err();
        let refused = Refused::in_error(&err).unwrap_or_else(|| panic!("a refusal, not {err:?}"));
        assert_eq!(asked(refused), format!("localhost:{}", addr.port()));
        assert!(refused.ip.is_some(), "the refusal says what the name stands for");
        let err = hosts.connect("[::ffff:127.0.0.1]", addr.port()).await.unwrap_err();
        assert!(Refused::in_error(&err).is_some(), "an IPv6 spelling of this machine is refused: {err:?}");

        hosts.allow(&format!("localhost:{}", addr.port())).unwrap();
        hosts.connect("localhost", addr.port()).await.expect("the listed name and port connect");
        assert!(hosts.connect("127.0.0.1", addr.port()).await.is_err(), "the name was listed, not the number");
    }

    /// A process that runs no program keeps the proxy its environment
    /// names, so weft's own services go out the way they always did; once
    /// it refuses, its calls go straight to the address it checked.
    #[tokio::test]
    async fn a_client_that_refuses_nothing_keeps_the_environments_proxy() {
        let proxy = local_server(None).await;
        // Read by reqwest as it builds a client, and a test is a process
        // of its own under nextest.
        std::env::set_var("HTTP_PROXY", format!("http://{proxy}"));
        std::env::remove_var("NO_PROXY");
        std::env::remove_var("no_proxy");
        let services = Arc::new(PrivateHosts { runs_no_program: std::sync::atomic::AtomicBool::new(true), ..PrivateHosts::default() });
        // No such host exists, so only the proxy can have answered.
        let body = client(&services).get("http://service.invalid/").send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "here");
        assert!(client(&Arc::new(PrivateHosts::default())).get("http://service.invalid/").send().await.is_err());
        std::env::remove_var("HTTP_PROXY");
    }
}
