//! The calls weft's own services (the broker, the listener, the
//! dispatcher) make to addresses somebody named: a service's recipe, a
//! signal's configuration, the address a person typed into a connection.
//! Every one goes through an [`Outside`], HTTP or a raw dial alike.
//!
//! What it reaches ([`Rules`]):
//! - never a link-local address or a cloud's metadata service;
//! - on the behalf of the install's owner ([`for_owner`]), everything
//!   else: what they connected or wrote may sit on any network the
//!   install is joined to, their projects' infra included;
//! - on a visitor's ([`for_visitor`]), the same from a local install, and
//!   from a cloud install no private address but the hosts its owner
//!   lists (`privateHosts`) and the one host the program's author wrote
//!   in the address called ([`Outside::also_at`]).
//!
//! The check is on the address a connection reaches: a name is resolved
//! here and only the addresses that pass are dialed ([`Resolver`]), an
//! address written in numbers is checked before the call and at each
//! redirect, and a connection once more when it opens
//! ([`ConnectedCheck`]), before the request is written. A pooled
//! connection is not checked again.
//!
//! Calls to weft's own parts (another role, the object store, Google's
//! APIs, the service's own identity) are addressed by the install's
//! configuration and do not come through here.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, OnceLock};

use reqwest_middleware::ClientWithMiddleware;

use super::{never_reached, private_reason, ConnectedCheck, HostEntry, JudgesConnections, Ports};
use crate::hosts::{canonical, LINK_LOCAL};
use crate::access::client::{AppliedStep, AuthMiddleware};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Which private addresses an install's services may call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rules {
    Local,
    Cloud {
        /// The private hosts the install's owner opened to visitors.
        private_hosts: Vec<HostEntry>,
    },
}

/// An address a service did not call. Its text names the host as it was
/// written, never what it resolved to: whoever reads it may be a visitor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// The host as written; none on a connection already open, which
    /// knows only the address it reached ([`WrittenCheck`] names it).
    entry: Option<HostEntry>,
    why: &'static str,
    /// Whether the install's owner can open it.
    opens: bool,
}

impl Refused {
    /// Refuse `entry`. One the owner can open says how in the install's
    /// log: whoever reads the refusal itself may not run the install.
    /// `entry` is `None` for a host no entry can name.
    fn of(entry: Option<HostEntry>, (why, opens): (&'static str, bool)) -> Self {
        let refused = Self { entry, why, opens };
        if let Some(how) = refused.how_to_open() {
            tracing::warn!(target: "weft_core::outside", "{how}");
        }
        refused
    }

    /// What the install's owner does to have it called.
    fn how_to_open(&self) -> Option<String> {
        let Refused { entry: Some(entry), why, opens } = self else { return None };
        // SYNC: private_hosts <-> deploy/terraform/gcp/variables.tf (the variable this names)
        opens.then(|| {
            format!(
                "weft did not call '{entry}' for an instance: it leads to {why}. If your program's instances may \
                 reach it, add \"{entry}\" to `private_hosts` in deploy/terraform/gcp/variables.tf and run the \
                 install workflow again"
            )
        })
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
            if let Some(refused) = error.downcast_ref::<std::io::Error>().and_then(std::io::Error::get_ref).and_then(|held| held.downcast_ref()) {
                return Some(refused);
            }
            // So does the client's around what a middleware answered.
            if let Some(refused) = error.downcast_ref().and_then(|error| match error {
                reqwest_middleware::Error::Middleware(held) => held.downcast_ref(),
                reqwest_middleware::Error::Reqwest(_) => None,
            }) {
                return Some(refused);
            }
            at = error.source();
        }
        None
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Refused { entry, why, opens } = self;
        match entry {
            Some(entry) => write!(f, "weft did not call '{entry}': it leads to {why}")?,
            None => write!(f, "weft did not call this address: it leads to {why}")?,
        }
        if *opens {
            write!(f, ". Ask whoever runs this site to allow it")
        } else {
            write!(f, ", and weft never calls one")
        }
    }
}

impl std::error::Error for Refused {}

/// What decides whether one address is called, for one kind of caller.
#[derive(Debug)]
struct Reach {
    rules: Rules,
    /// Whether the calls are made on the install owner's behalf.
    for_owner: bool,
    /// Whether this process's calls go through a proxy its environment
    /// names.
    proxied: bool,
    /// The private addresses a listed NAME resolved to, with the ports
    /// its entries open: the check on an open connection sees an address
    /// and no name.
    resolved: Mutex<HashMap<IpAddr, Ports>>,
}

impl Reach {
    /// Why `ip` is not called, and whether the owner could open it;
    /// `listed` says they did.
    fn refusal(&self, ip: IpAddr, listed: bool) -> Option<(&'static str, bool)> {
        let ip = canonical(ip);
        let why = private_reason(ip);
        if never_reached(ip) {
            return Some((LINK_LOCAL, false));
        }
        if self.rules == Rules::Local || self.for_owner || listed {
            return None;
        }
        why.map(|why| (why, true))
    }

    fn entries(&self) -> &[HostEntry] {
        match &self.rules {
            Rules::Local => &[],
            Rules::Cloud { private_hosts } => private_hosts,
        }
    }

    fn lists(&self, host: &str, port: Option<u16>) -> bool {
        self.entries().iter().any(|entry| entry.opens(host, port))
    }

    /// Refuse the address `url` WRITES: one in numbers, or a metadata
    /// service's name. Any other name is judged by what it resolves to.
    fn check_written(&self, url: &url::Url) -> Result<(), Refused> {
        HostEntry::of_url(url).map_or(Ok(()), |entry| self.check_entry(entry))
    }

    fn check_entry(&self, entry: HostEntry) -> Result<(), Refused> {
        let refusal = match entry.host().parse::<IpAddr>() {
            Ok(ip) => self.refusal(ip, self.lists(entry.host(), entry.port())),
            Err(_) => entry.never_reached().then_some((LINK_LOCAL, false)),
        };
        refusal.map_or(Ok(()), |refusal| Err(Refused::of(Some(entry), refusal)))
    }

    /// The addresses of `addrs`, what `name` resolved to, that may be
    /// called at `port`; refused when none is. Without a port (a client's
    /// resolver is not told it), a name listed at some port passes, and
    /// [`Self::name_to_look_up`] is what judged the call's.
    fn admit(&self, name: &str, port: Option<u16>, addrs: Vec<SocketAddr>) -> Result<Vec<SocketAddr>, Refused> {
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        let ports = self
            .entries()
            .iter()
            .filter(|entry| entry.host() == name && (port.is_none() || entry.opens(&name, port)))
            .map(|entry| Ports::of(entry.port()))
            .reduce(Ports::with);
        let mut refused = None;
        let mut admitted = Vec::with_capacity(addrs.len());
        for addr in addrs {
            match self.refusal(addr.ip(), ports.is_some()) {
                Some(why) => refused = Some(why),
                None => admitted.push(addr),
            }
        }
        if let Some(ports) = ports {
            let mut resolved = self.resolved.lock().expect("changed only in whole steps");
            for ip in admitted.iter().map(|addr| canonical(addr.ip())).filter(|ip| private_reason(*ip).is_some()) {
                let ports = match resolved.remove(&ip) {
                    Some(before) => before.with(ports.clone()),
                    None => ports.clone(),
                };
                resolved.insert(ip, ports);
            }
        }
        match refused {
            Some(refusal) if admitted.is_empty() => Err(Refused::of(HostEntry::at(&name, port), refusal)),
            _ => Ok(admitted),
        }
    }

    /// Refuse the open connection to `addr`.
    fn check_connected(&self, addr: SocketAddr) -> Result<(), Refused> {
        let (ip, port) = (canonical(addr.ip()), addr.port());
        let listed = self.lists(&ip.to_string(), Some(port))
            || self.resolved.lock().expect("changed only in whole steps").get(&ip).is_some_and(|ports| ports.holds(port));
        self.refusal(ip, listed).map_or(Ok(()), |(why, opens)| Err(Refused { entry: None, why, opens }))
    }

    /// The name and port of `url` this process looks up for the check
    /// alone: through a proxy, whose own the connection is, and for a name
    /// listed at other ports than this one, which the client's resolver,
    /// told no port, lets through.
    fn name_to_look_up(&self, url: &url::Url) -> Option<(String, u16)> {
        let url::Host::Domain(name) = url.host()? else { return None };
        let port = url.port_or_known_default()?;
        let elsewhere = || {
            let host = name.trim_end_matches('.').to_ascii_lowercase();
            !self.for_owner && !self.lists(&host, Some(port)) && self.entries().iter().any(|entry| entry.host() == host)
        };
        (self.proxied || elsewhere()).then(|| (name.to_string(), port))
    }

    /// Whether a redirect may be followed to `url`. A redirect is decided
    /// without waiting, so a name looked up for the check is looked up on
    /// this thread.
    fn check_hop(&self, url: &url::Url) -> Result<(), Refused> {
        self.check_written(url)?;
        let Some((name, port)) = self.name_to_look_up(url) else { return Ok(()) };
        let look = || std::net::ToSocketAddrs::to_socket_addrs(&(name.as_str(), port)).map(|found| found.collect());
        let many_threads = tokio::runtime::Handle::try_current()
            .is_ok_and(|runtime| runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        let found: std::io::Result<Vec<SocketAddr>> = if many_threads { tokio::task::block_in_place(look) } else { look() };
        self.admit_found(&name, port, found)
    }

    /// Judge what a name looked up for the check resolved to. One that
    /// does not resolve here fails the call itself, or is the proxy's to
    /// answer for.
    fn admit_found(&self, name: &str, port: u16, found: std::io::Result<Vec<SocketAddr>>) -> Result<(), Refused> {
        match found {
            Ok(addrs) => self.admit(name, Some(port), addrs).map(|_| ()),
            Err(_) => Ok(()),
        }
    }
}

/// How weft's services call an address somebody named, for one kind of
/// caller ([`for_owner`], [`for_visitor`]).
#[derive(Clone)]
pub struct Outside {
    reach: Arc<Reach>,
    http: reqwest::Client,
    /// What a signed-in call goes out with. It follows no redirect: the
    /// sign-in above it does ([`AuthMiddleware`]), so a hop to another
    /// host leaves the credentials behind.
    following_nothing: reqwest::Client,
    /// Those that call one more host, by that host ([`Self::also_at`]).
    also: Arc<Mutex<HashMap<HostEntry, Outside>>>,
}

/// The most hosts one process keeps a caller's [`Outside::also_at`] for:
/// past it they are all made again as they are used.
const ALSO_KEPT: usize = 256;

impl Outside {
    fn new(rules: Rules, for_owner: bool, proxied: bool) -> Self {
        // A visitor's calls from a cloud go through no proxy: the address
        // checked would be the proxy's. Every other keeps the one the
        // owner's network may need, and checks what each call names
        // besides.
        let proxied = proxied && (for_owner || rules == Rules::Local);
        let reach = Arc::new(Reach { rules, for_owner, proxied, resolved: Mutex::default() });
        let client = |redirects: reqwest::redirect::Policy| {
            let mut builder = crate::net::http_client()
                .connect_timeout(std::time::Duration::from_secs(10))
                // Some APIs (GitHub) refuse UA-less requests outright.
                .user_agent("weft")
                .dns_resolver(Resolver(reach.clone()))
                .connector_layer(ConnectedCheck(reach.clone()))
                .redirect(redirects);
            if !proxied {
                builder = builder.no_proxy();
            }
            builder.build().expect("client construction only parses defaults")
        };
        let hops = reach.clone();
        let http = client(reqwest::redirect::Policy::custom(move |attempt| match hops.check_hop(attempt.url()) {
            Ok(()) => crate::retry::follow(attempt),
            Err(refused) => attempt.error(refused),
        }));
        let following_nothing = client(reqwest::redirect::Policy::none());
        Self { reach, http, following_nothing, also: Arc::default() }
    }

    /// The same caller, who may also call `written`, the host the
    /// program's author wrote in the address about to be called (`None`:
    /// a visitor's value has a part in it). That host and port alone: a
    /// redirect or an answer's address that leads elsewhere is judged as
    /// this caller's. Its connections are its own, so one opened to an
    /// author's address never carries a call to a visitor's.
    pub fn also_at(&self, written: Option<HostEntry>) -> Outside {
        let (Some(written), Rules::Cloud { private_hosts }, false) = (written, &self.reach.rules, self.reach.for_owner) else {
            return self.clone();
        };
        let public = written.host().parse::<IpAddr>().is_ok_and(|ip| private_reason(ip).is_none());
        if public || self.reach.lists(written.host(), written.port()) {
            return self.clone();
        }
        let mut also = self.also.lock().expect("changed only in whole steps");
        if let Some(outside) = also.get(&written) {
            return outside.clone();
        }
        if also.len() >= ALSO_KEPT {
            also.clear();
        }
        let hosts = private_hosts.iter().cloned().chain([written.clone()]).collect();
        let outside = Outside::new(Rules::Cloud { private_hosts: hosts }, false, false);
        also.insert(written, outside.clone());
        outside
    }

    /// A client that signs nothing in.
    pub fn client(&self) -> ClientWithMiddleware {
        reqwest_middleware::ClientBuilder::new(self.http.clone()).with(WrittenCheck(self.reach.clone())).build()
    }

    /// A client that applies `steps` (already resolved against the
    /// connection's values) to every request.
    pub fn signed_in(&self, steps: Vec<AppliedStep>) -> ClientWithMiddleware {
        reqwest_middleware::ClientBuilder::new(self.following_nothing.clone())
            .with(AuthMiddleware::new(steps))
            // Under the sign-in, which may set the address and follows
            // the redirects, so every hop is checked here too.
            .with(WrittenCheck(self.reach.clone()))
            .build()
    }

    /// Open a TCP connection to `address` (`host:port`), for what is not
    /// a plain HTTP call (a WebSocket, a mail server's pipe).
    pub async fn dial(&self, address: &str) -> std::io::Result<tokio::net::TcpStream> {
        let unread = || std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("'{address}' is not an address, written host:port"));
        let (host, port) = address.rsplit_once(':').ok_or_else(unread)?;
        let port: u16 = port.parse().map_err(|_| unread())?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let addrs = match host.parse::<IpAddr>() {
            Ok(ip) => {
                let entry = HostEntry::at(host, Some(port)).expect("an address is always an entry");
                self.reach.check_entry(entry).map_err(std::io::Error::other)?;
                vec![SocketAddr::new(ip, port)]
            }
            Err(_) => {
                let found = tokio::net::lookup_host((host, port)).await?.collect();
                self.reach.admit(host, Some(port), found).map_err(std::io::Error::other)?
            }
        };
        let mut last = std::io::Error::new(std::io::ErrorKind::NotFound, format!("'{host}' resolved to no address"));
        for addr in addrs {
            match tokio::net::TcpStream::connect(addr).await {
                Ok(stream) => return Ok(stream),
                Err(e) => last = e,
            }
        }
        Err(last)
    }
}

/// What a process's services call with: one per kind of caller, so a
/// connection opened for one is never used for the other.
struct Both {
    owner: Outside,
    visitor: Outside,
}

impl Both {
    fn of(rules: Rules) -> Self {
        let proxied = proxy_variables().next().is_some();
        Self { owner: Outside::new(rules.clone(), true, proxied), visitor: Outside::new(rules, false, proxied) }
    }
}

static SERVICES: OnceLock<Both> = OnceLock::new();

fn services() -> &'static Both {
    SERVICES.get_or_init(|| Both::of(Rules::Local))
}

/// Set what this process's services may call, as the process starts.
/// Panics when they already called something: those calls went out under
/// other rules.
pub fn set_rules(rules: Rules) {
    if let Rules::Cloud { .. } = &rules {
        let unused: Vec<&str> = proxy_variables().collect();
        if !unused.is_empty() {
            tracing::warn!(target: "weft_core::outside", "{} is set, and the calls weft makes for an instance's connection go through no proxy: weft checks the address each one reaches", unused.join(", "));
        }
    }
    assert!(SERVICES.set(Both::of(rules)).is_ok(), "the rules for outside calls are set once, before any call");
}

/// The variables naming a proxy that are set for this process.
fn proxy_variables() -> impl Iterator<Item = &'static str> {
    ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"]
        .into_iter()
        .filter(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

/// Calls made for whoever runs the install: their own connections, and
/// the addresses their programs write.
pub fn for_owner() -> &'static Outside {
    &services().owner
}

/// Calls made for somebody else: a program's instance connecting its
/// account, an address a request names.
pub fn for_visitor() -> &'static Outside {
    &services().visitor
}

/// Calls through a connection of `instance`'s, or of the owner's (`None`).
pub fn on_behalf_of(instance: Option<&crate::instance::InstanceId>) -> &'static Outside {
    match instance {
        Some(_) => for_visitor(),
        None => for_owner(),
    }
}

/// Refuses an address as a request writes it, before anything is dialed,
/// and names the host on a refusal of the connection it opened.
struct WrittenCheck(Arc<Reach>);

#[async_trait::async_trait]
impl reqwest_middleware::Middleware for WrittenCheck {
    async fn handle(
        &self,
        req: reqwest::Request,
        extensions: &mut http::Extensions,
        next: reqwest_middleware::Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        let refused = |refused: Refused| reqwest_middleware::Error::Middleware(anyhow::Error::new(refused));
        self.0.check_written(req.url()).map_err(refused)?;
        if let Some((name, port)) = self.0.name_to_look_up(req.url()) {
            let found = tokio::net::lookup_host((name.as_str(), port)).await.map(|found| found.collect());
            self.0.admit_found(&name, port, found).map_err(refused)?;
        }
        let called = HostEntry::of_url(req.url());
        next.run(req, extensions).await.map_err(|error| match (Refused::in_error(&error), called) {
            (Some(Refused { entry: None, why, opens }), Some(called)) => refused(Refused::of(Some(called), (why, *opens))),
            _ => error,
        })
    }
}

/// Resolves a name and hands on only the addresses that may be called.
struct Resolver(Arc<Reach>);

impl reqwest::dns::Resolve for Resolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let reach = self.0.clone();
        Box::pin(async move {
            let found = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            let admitted = reach.admit(name.as_str(), None, found)?;
            Ok(Box::new(admitted.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

impl JudgesConnections for Arc<Reach> {
    fn judge(&self, reached: SocketAddr) -> Result<(), BoxError> {
        Ok(self.check_connected(reached)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn cloud(hosts: &[&str]) -> Rules {
        Rules::Cloud { private_hosts: hosts.iter().map(|host| HostEntry::parse(host).unwrap()).collect() }
    }

    fn owner(rules: Rules) -> Outside {
        Outside::new(rules, true, false)
    }

    fn visitor(rules: Rules) -> Outside {
        Outside::new(rules, false, false)
    }

    fn written(outside: &Outside, url: &str) -> Result<(), Refused> {
        outside.reach.check_written(&url.parse().unwrap())
    }

    fn resolved(outside: &Outside, name: &str, ips: &[&str]) -> Result<Vec<String>, Refused> {
        let addrs = ips.iter().map(|ip| SocketAddr::new(ip.parse().unwrap(), 0)).collect();
        outside.reach.admit(name, None, addrs).map(|kept| kept.iter().map(|addr| addr.ip().to_string()).collect())
    }

    /// The entry the install's log tells the owner to add.
    fn to_list(refused: &Refused) -> String {
        refused.how_to_open().unwrap().split('"').nth(1).unwrap().to_string()
    }

    /// The text a failed call leaves behind.
    async fn why(client: ClientWithMiddleware, url: &str) -> String {
        crate::access::client::send_error(client.get(url).send().await.expect_err("the call is refused"))
    }

    /// A loopback server answering every request `answer`, and how many
    /// requests it read.
    async fn serve(answer: String) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut read = vec![0u8; 8192];
                let n = socket.read(&mut read).await.unwrap_or(0);
                if n > 0 {
                    log.lock().unwrap().push(String::from_utf8_lossy(&read[..n]).lines().next().unwrap().to_string());
                    let _ = socket.write_all(answer.as_bytes()).await;
                }
            }
        });
        (addr, seen)
    }

    fn ok() -> String {
        "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nhi".into()
    }

    fn hop(to: &str) -> String {
        format!("HTTP/1.1 302 Found\r\nlocation: {to}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
    }

    /// No install calls a link-local or metadata address, whoever asks,
    /// however it is spelled, and whatever the owner listed.
    #[test]
    fn a_link_local_or_metadata_address_is_never_called() {
        for never in ["169.254.169.254", "metadata.google.internal", "fd00:ec2::254"] {
            assert!(HostEntry::parse(never).is_err(), "{never} is no entry of a list");
        }
        let listed = cloud(&["somewhere.example"]);
        for outside in [owner(Rules::Local), visitor(Rules::Local), owner(listed.clone()), visitor(listed)] {
            for url in [
                "http://169.254.169.254/x",
                "http://169.254.0.1:8080/",
                "http://2852039166/",
                "http://0xa9.0xfe.0xa9.0xfe/",
                "http://[fe80::1]/",
                "http://[fd00:ec2::254]/",
                "http://[fd20:ce::254]/",
                "http://[::ffff:169.254.169.254]/",
                "http://[::ffff:0:a9fe:a9fe]/",
                "http://[::169.254.169.254]/",
                "http://[64:ff9b::a9fe:a9fe]/",
                "http://[64:ff9b:1:a9fe:a9:fe00::]/",
                "http://[2002:a9fe:a9fe::1]/",
                "http://metadata.google.internal/x",
                "http://METADATA.google.internal./x",
            ] {
                let refused = written(&outside, url).expect_err(url);
                assert!(refused.how_to_open().is_none() && !refused.to_string().contains("Ask"), "{url}: {refused}");
            }
            for ip in ["169.254.169.254", "fe80::1", "fd00:ec2::254", "::ffff:169.254.169.254"] {
                assert!(resolved(&outside, "somewhere.example", &[ip]).is_err(), "a name leading to {ip}");
                assert!(outside.reach.check_connected(SocketAddr::new(ip.parse().unwrap(), 80)).is_err(), "a connection to {ip}");
            }
        }
    }

    /// A local install, for anybody, and a cloud install, for its owner
    /// and with nothing listed, call the services on their own machine and
    /// networks (a cloud's project infra included), by address and by
    /// name, and a name that also answers link-locally (as a device on the
    /// network does) is called at its other address.
    #[test]
    fn a_local_install_and_a_clouds_owner_call_their_networks() {
        for outside in [owner(Rules::Local), visitor(Rules::Local), owner(cloud(&[]))] {
            for url in [
                "http://127.0.0.1:11434/v1",
                "http://localhost:11434/v1",
                "http://192.168.1.20:9000/",
                "http://10.0.0.5/",
                "http://10.10.0.7:3000/events",
                "http://100.64.0.7/",
                "http://[::1]:8080/",
                "http://[fd12::5]/",
                "https://api.example.com/",
            ] {
                assert_eq!(written(&outside, url), Ok(()), "{url}");
            }
            // Some VPN clients answer every name with an address of this
            // reserved block, and carry the call themselves.
            assert_eq!(resolved(&outside, "api.example.com", &["198.18.0.9"]).unwrap(), ["198.18.0.9"]);
            assert_eq!(resolved(&outside, "nas.local", &["fe80::5", "192.168.1.20"]).unwrap(), ["192.168.1.20"]);
            assert_eq!(outside.reach.check_connected("10.0.0.5:8443".parse().unwrap()), Ok(()));
        }
    }

    /// A cloud install calls public addresses for a visitor, and no
    /// private one its owner did not list, its project infra included; the
    /// refusal sends them to whoever runs the site, and the log names the
    /// setting.
    #[test]
    fn a_cloud_install_calls_no_private_address_nobody_listed_for_a_visitor() {
        let outside = visitor(cloud(&[]));
        for url in ["http://127.0.0.1/", "http://10.10.0.7:3000/events", "http://10.10.16.3/", "http://192.168.1.20:9000/", "http://100.64.0.7/", "http://[::1]/", "http://[fd12::5]/"] {
            let refused = written(&outside, url).expect_err(url);
            let host = url.parse().ok().as_ref().and_then(HostEntry::of_url).unwrap().to_string();
            assert!(refused.how_to_open().unwrap().contains(&format!("add \"{host}\" to `private_hosts`")), "{refused:?}");
            let shown = refused.to_string();
            assert!(shown.contains("Ask whoever runs this site to allow it") && !shown.contains("terraform"), "{shown}");
        }
        let refused = resolved(&outside, "idp.corp.example", &["10.0.0.5"]).unwrap_err().to_string();
        assert!(refused.contains("'idp.corp.example'") && !refused.contains("10.0.0.5"), "{refused}");
        assert_eq!(resolved(&outside, "localhost", &["127.0.0.1"]).map_err(|r| r.opens), Err(true));
        assert_eq!(written(&outside, "https://shop-1.example.com/admin"), Ok(()));
        assert_eq!(resolved(&outside, "shop-1.example.com", &["203.0.113.9"]).unwrap(), ["203.0.113.9"]);
        assert_eq!(resolved(&outside, "both.example.com", &["10.0.0.5", "203.0.113.9"]).unwrap(), ["203.0.113.9"]);
    }

    /// A host the owner lists is called for a visitor, on the ports they
    /// listed, by the name or the address they wrote and no other.
    #[test]
    fn a_listed_private_host_is_called_from_a_cloud_install() {
        let outside = visitor(cloud(&["idp.corp.example:8443", "192.168.1.20"]));
        assert_eq!(written(&outside, "http://192.168.1.20:9000/"), Ok(()));
        let at = |port| SocketAddr::new("10.0.0.5".parse().unwrap(), port);
        assert!(outside.reach.check_connected(at(8443)).is_err(), "nothing resolved to it yet");
        assert!(resolved(&outside, "other.example", &["10.0.0.5"]).is_err());
        assert_eq!(resolved(&outside, "IDP.corp.example.", &["10.0.0.5"]).unwrap(), ["10.0.0.5"]);
        assert_eq!(outside.reach.check_connected(at(8443)), Ok(()));
        assert!(outside.reach.check_connected(at(22)).is_err(), "its listed port alone");
        assert!(written(&outside, "http://10.0.0.5:8443/").is_err(), "the name was listed, not the address");
    }

    /// A name listed at one port is refused at another before anything
    /// connects, by the first call, a redirect and a raw dial alike, and
    /// the refusal and the log name the host as it was written, never what
    /// it resolved to.
    #[tokio::test]
    async fn a_name_listed_at_another_port_is_refused_by_name() {
        let (inside, reached) = serve(ok()).await;
        let asked = format!("localhost:{}", inside.port());
        let outside = visitor(cloud(&["localhost:1"]));
        let names_it = |refused: &Refused| {
            assert_eq!(to_list(refused), asked);
            let shown = refused.to_string();
            assert!(shown.contains(&format!("'{asked}'")) && !shown.contains("127.0.0.1") && !shown.contains("::1"), "{shown}");
        };

        let error = outside.client().get(format!("http://{asked}/x")).send().await.unwrap_err();
        names_it(Refused::in_error(&error).expect("refused"));
        let hop_to: url::Url = format!("http://{asked}/x").parse().unwrap();
        names_it(&outside.reach.check_hop(&hop_to).unwrap_err());
        let error = outside.dial(&asked).await.unwrap_err();
        names_it(Refused::in_error(&error).expect("refused"));
        assert!(reached.lock().unwrap().is_empty());

        // A connection that is already open knows no name.
        let refused = outside.reach.check_connected(inside).unwrap_err();
        assert!(!refused.to_string().contains("127.0.0.1") && refused.how_to_open().is_none(), "{refused}");

        visitor(cloud(&[&asked])).client().get(format!("http://{asked}/x")).send().await.unwrap();
        visitor(cloud(&[&asked])).dial(&asked).await.unwrap();
    }

    /// Only a cloud's full metadata names are refused as written: a
    /// machine named with the bare word is judged by its address.
    #[test]
    fn a_machine_that_shares_a_metadata_word_is_judged_by_its_address() {
        for name in ["metadata", "instance-data"] {
            for outside in [owner(Rules::Local), owner(cloud(&[])), visitor(Rules::Local), visitor(cloud(&[name]))] {
                assert_eq!(written(&outside, &format!("http://{name}/x")), Ok(()), "{name}");
                assert_eq!(resolved(&outside, name, &["192.168.1.20"]).unwrap(), ["192.168.1.20"], "{name}");
                assert!(resolved(&outside, name, &["169.254.169.254"]).is_err(), "{name}");
            }
        }
        for name in ["metadata.goog", "instance-data.ec2.internal", "metadata.google.internal"] {
            assert!(written(&owner(Rules::Local), &format!("http://{name}/x")).is_err(), "{name}");
        }
    }

    /// A visitor's call to an address the author wrote reaches that host
    /// at that port, by address and by name, and no other; the visitor's
    /// other calls still do not, and a link-local address is never one.
    #[tokio::test]
    async fn a_visitors_call_reaches_the_one_host_the_author_wrote() {
        let entry = |text: &str| Some(HostEntry::parse(text).unwrap());
        let outside = visitor(cloud(&["listed.example"]));
        let at = outside.also_at(entry("10.0.0.5:8080"));
        assert_eq!(written(&at, "http://10.0.0.5:8080/x"), Ok(()));
        for elsewhere in ["http://10.0.0.5/x", "http://10.0.0.6:8080/x", "http://127.0.0.1:8080/x"] {
            assert!(written(&at, elsewhere).is_err(), "{elsewhere}");
        }
        assert!(written(&outside, "http://10.0.0.5:8080/x").is_err());
        assert_eq!(resolved(&at, "listed.example", &["10.0.0.9"]).unwrap(), ["10.0.0.9"]);

        let named = outside.also_at(entry("infra.corp.example:9000"));
        assert_eq!(resolved(&named, "infra.corp.example", &["10.0.0.7"]).unwrap(), ["10.0.0.7"]);
        assert!(resolved(&named, "other.example", &["10.0.0.7"]).is_err());
        assert!(resolved(&outside, "infra.corp.example", &["10.0.0.7"]).is_err());
        assert_eq!(named.reach.check_connected("10.0.0.7:9000".parse().unwrap()), Ok(()));
        assert!(named.reach.check_connected("10.0.0.7:22".parse().unwrap()).is_err());

        for never in ["169.254.169.254:80", "metadata.google.internal:80"] {
            let host = HostEntry::of_url(&format!("http://{never}").parse().unwrap());
            assert!(host.is_some(), "{never}");
            assert!(written(&outside.also_at(host), &format!("http://{never}/x")).is_err(), "{never}");
        }

        // One per host, and none where there is nothing to open.
        assert!(Arc::ptr_eq(&at.reach, &outside.also_at(entry("10.0.0.5:8080")).reach));
        for (caller, host) in [(&outside, None), (&outside, entry("1.1.1.1:443")), (&owner(cloud(&[])), entry("10.0.0.5:80")), (&visitor(Rules::Local), entry("10.0.0.5:80"))] {
            assert!(Arc::ptr_eq(&caller.reach, &caller.also_at(host).reach));
        }

        let (inside, reached) = serve(ok()).await;
        let (first, _) = serve(hop(&format!("http://{inside}/x"))).await;
        let at_first = visitor(cloud(&[])).also_at(entry(&first.to_string()));
        assert!(why(at_first.client(), &format!("http://{first}/")).await.contains(&format!("'{inside}'")));
        assert!(reached.lock().unwrap().is_empty(), "a redirect elsewhere is the visitor's");
        visitor(cloud(&[])).also_at(entry(&inside.to_string())).dial(&inside.to_string()).await.unwrap();
    }

    /// A name is judged each time it is resolved, and the connection it
    /// led to once more: one that passed and now leads to a link-local
    /// address is refused at both, whoever asks.
    #[test]
    fn a_name_that_comes_to_lead_elsewhere_is_judged_again() {
        for outside in [owner(Rules::Local), visitor(Rules::Local), owner(cloud(&[])), visitor(cloud(&["moved.example"]))] {
            assert_eq!(resolved(&outside, "moved.example", &["203.0.113.9"]).unwrap(), ["203.0.113.9"]);
            assert!(resolved(&outside, "moved.example", &["169.254.169.254"]).is_err());
            assert!(outside.reach.check_connected("169.254.169.254:80".parse().unwrap()).is_err());
        }
        let outside = visitor(cloud(&[]));
        assert!(resolved(&outside, "moved.example", &["203.0.113.9"]).is_ok());
        assert!(resolved(&outside, "moved.example", &["10.0.0.5"]).is_err());
        assert!(outside.reach.check_connected("10.0.0.5:80".parse().unwrap()).is_err());
    }

    /// The refusal is what a caller reads out of a real client's error, at
    /// the first address and at a redirect, and a refused address gets no
    /// request.
    #[tokio::test]
    async fn a_client_refuses_the_first_address_and_every_redirect() {
        let (inside, reached) = serve(ok()).await;
        let refusing = visitor(cloud(&[]));
        for url in [format!("http://{inside}/x"), format!("http://localhost:{}/x", inside.port())] {
            let why = why(refusing.client(), &url).await;
            assert!(why.starts_with("weft did not call"), "{why}");
        }
        // Without the check on the address as written, the open
        // connection is still refused.
        let error = refusing.http.get(format!("http://{inside}/x")).send().await.unwrap_err();
        assert!(Refused::in_error(&error).is_some(), "{error:?}");

        for to in [format!("http://{inside}/x"), "http://169.254.169.254/x".to_string(), format!("http://localhost:{}/x", inside.port())] {
            let (first, _) = serve(hop(&to)).await;
            let why = why(visitor(cloud(&[&first.to_string()])).client(), &format!("http://{first}/")).await;
            assert!(why.starts_with("weft did not call"), "{to}: {why}");
        }
        for outside in [owner(Rules::Local), visitor(Rules::Local), owner(cloud(&[]))] {
            let (first, _) = serve(hop("http://169.254.169.254/x")).await;
            let refused = why(outside.client(), &format!("http://{first}/")).await;
            assert!(refused.contains("never calls one"), "{refused}");
        }
        assert!(reached.lock().unwrap().is_empty(), "a refused address gets no request: {reached:?}");

        // A redirect to an allowed address is followed.
        for outside in [owner(Rules::Local), owner(cloud(&[]))] {
            let (first, _) = serve(hop(&format!("http://{inside}/moved"))).await;
            let answer = outside.client().get(format!("http://{first}/")).send().await.unwrap();
            assert_eq!(answer.text().await.unwrap(), "hi");
        }
    }

    /// The address a sign-in step sets is the one checked.
    #[tokio::test]
    async fn a_signed_in_client_checks_the_address_its_sign_in_sets() {
        let (inside, reached) = serve(ok()).await;
        let steps = || vec![AppliedStep::BaseUrl { value: format!("http://{inside}") }];
        let refused = why(visitor(cloud(&[])).signed_in(steps()), "https://api.example.com/v1").await;
        assert!(refused.contains("127.0.0.1"), "{refused}");
        assert!(reached.lock().unwrap().is_empty());
        owner(Rules::Local).signed_in(steps()).get("https://api.example.com/v1").send().await.unwrap();
        assert_eq!(reached.lock().unwrap().len(), 1);
    }

    /// What a sign-in adds, a header of the provider's own included, goes
    /// to the host it was made for: a redirect elsewhere arrives without
    /// it, one within the host keeps it, and one to a private address is
    /// refused as the first address would be.
    #[tokio::test]
    async fn a_redirect_elsewhere_leaves_the_sign_in_behind() {
        async fn keyed(to: Option<String>) -> (SocketAddr, Arc<Mutex<Vec<bool>>>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let log = seen.clone();
            tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut read = vec![0u8; 8192];
                    let n = socket.read(&mut read).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&read[..n]).to_string();
                    log.lock().unwrap().push(request.contains("x-api-key: the-key"));
                    let answer = match &to {
                        Some(to) if request.starts_with("GET /start") => hop(to),
                        _ => ok(),
                    };
                    let _ = socket.write_all(answer.as_bytes()).await;
                }
            });
            (addr, seen)
        }
        let steps = || vec![AppliedStep::Header { name: "x-api-key".into(), value: "the-key".into() }];
        let (elsewhere, seen_elsewhere) = keyed(None).await;
        let (away, seen_away) = keyed(Some(format!("http://{elsewhere}/landed"))).await;
        let (home, seen_home) = keyed(Some("/landed".into())).await;

        let client = owner(Rules::Local).signed_in(steps());
        assert_eq!(client.get(format!("http://{away}/start")).send().await.unwrap().text().await.unwrap(), "hi");
        assert_eq!((seen_away.lock().unwrap().clone(), seen_elsewhere.lock().unwrap().clone()), (vec![true], vec![false]));
        client.get(format!("http://{home}/start")).send().await.unwrap();
        assert_eq!(*seen_home.lock().unwrap(), [true, true]);

        let visitors = visitor(cloud(&[&away.to_string()])).signed_in(steps());
        let refused = why(visitors, &format!("http://{away}/start")).await;
        assert!(refused.contains(&elsewhere.to_string()), "{refused}");
        assert_eq!(seen_elsewhere.lock().unwrap().len(), 1, "a refused hop gets no request");
    }

    /// A raw dial follows the same rules.
    #[tokio::test]
    async fn a_raw_dial_follows_the_same_rules() {
        let (inside, _) = serve(ok()).await;
        let by_name = format!("localhost:{}", inside.port());
        for address in [inside.to_string(), by_name.clone(), "169.254.169.254:80".into()] {
            let refused = visitor(cloud(&[])).dial(&address).await.unwrap_err();
            assert!(Refused::in_error(&refused).is_some(), "{address}: {refused}");
        }
        assert!(Refused::in_error(&owner(Rules::Local).dial("[fe80::1]:80").await.unwrap_err()).is_some());
        for address in [inside.to_string(), by_name.clone()] {
            owner(Rules::Local).dial(&address).await.unwrap();
            owner(cloud(&[])).dial(&address).await.unwrap();
            visitor(cloud(&["localhost", "127.0.0.1"])).dial(&address).await.unwrap();
        }
        assert!(owner(Rules::Local).dial("no-port").await.is_err());
    }

    /// A local install, and a cloud install for its owner, keep the proxy
    /// their environment names, and still check what each call names; a
    /// cloud install uses none for a visitor.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_proxy_carries_calls_and_hides_no_address() {
        let (proxy, carried) = serve(ok()).await;
        // Read as each client is built, in this test's own process.
        std::env::set_var("HTTP_PROXY", format!("http://{proxy}"));
        std::env::remove_var("NO_PROXY");
        std::env::remove_var("no_proxy");
        for (outside, sent) in [(Outside::new(Rules::Local, false, true), 1), (Outside::new(cloud(&[]), true, true), 2)] {
            let answer = outside.client().get("http://service.invalid/x").send().await.unwrap();
            assert_eq!(answer.text().await.unwrap(), "hi");
            for url in ["http://169.254.169.254/x", "http://metadata.google.internal/x"] {
                assert!(why(outside.client(), url).await.contains("never calls one"), "{url}");
            }
            let hop_to: url::Url = "http://metadata.google.internal/x".parse().unwrap();
            assert!(outside.reach.check_hop(&hop_to).is_err());
            assert_eq!(carried.lock().unwrap().len(), sent, "none of those went to the proxy");
        }

        let refused = why(Outside::new(cloud(&[]), false, true).client(), "http://localhost:9/x").await;
        assert!(refused.starts_with("weft did not call"), "{refused}");
        assert_eq!(carried.lock().unwrap().len(), 2, "a visitor's call from a cloud goes to no proxy");
    }

    /// Until a process says otherwise its services follow a local
    /// install's rules; a cloud's are set once, before any call.
    #[tokio::test]
    async fn the_process_follows_the_rules_it_was_given() {
        set_rules(cloud(&[]));
        assert!(written(for_owner(), "http://10.10.0.7/").is_ok());
        assert!(written(for_visitor(), "http://10.10.0.7/").is_err());
        let instance: crate::instance::InstanceId = "user-42".parse().unwrap();
        assert!(std::ptr::eq(on_behalf_of(Some(&instance)), for_visitor()));
        assert!(std::ptr::eq(on_behalf_of(None), for_owner()));
    }
}
