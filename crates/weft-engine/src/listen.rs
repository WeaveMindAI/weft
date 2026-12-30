//! Where a worker (and the node-test server) listens: `0.0.0.0:<port>` in
//! a container, whose network is its own, and the address
//! [`LISTEN_ENV`] names when it runs as a plain process on a person's
//! machine, where any port it takes is the machine's (the local runner
//! passes `127.0.0.1`). There, weft asks the worker how it is on a second
//! port (`crate::ask_port`), and a project's front listens on the
//! project's own address besides (`crate::front_port`), for its callers.
//!
//! A port already taken is the one failure the runner that started the
//! worker has to tell apart from a broken worker, so it ends the process
//! with its own exit code and one line on stderr, [`BIND_FAILED_EXIT`]
//! and [`BIND_FAILED_LINE`].

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

/// The variable naming the IP address to listen on.
pub const LISTEN_ENV: &str = weft_process::worker::LISTEN_ENV;

/// The exit code of a worker whose port is already taken: the platform's
/// own, which a runner that started it on that port reads.
pub const BIND_FAILED_EXIT: i32 = weft_process::worker::WORKER_PORT_TAKEN_EXIT;

/// The start of the one line a worker whose port is taken prints to
/// stderr, followed by the address it tried.
pub const BIND_FAILED_LINE: &str = weft_process::worker::WORKER_PORT_TAKEN_LINE;

/// The address to listen on for `port`, from [`LISTEN_ENV`] when it is set.
fn address(listen: Option<&str>, port: u16) -> anyhow::Result<SocketAddr> {
    let ip = match listen {
        None => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        Some(listen) => listen
            .trim()
            .parse::<IpAddr>()
            .map_err(|_| anyhow::anyhow!("{LISTEN_ENV} is `{listen}`, which is not an IP address"))?,
    };
    Ok(SocketAddr::new(ip, port))
}

/// The whole address (`<ip>:<port>`) the variable `name` holds, when it is
/// set.
pub(crate) fn address_from_env(name: &str) -> anyhow::Result<Option<SocketAddr>> {
    match std::env::var(name) {
        Err(_) => Ok(None),
        Ok(addr) => Ok(Some(addr.trim().parse().map_err(|_| anyhow::anyhow!("{name} is `{addr}`, which is not an address (`<ip>:<port>`)"))?)),
    }
}

/// Take `port` on the address [`LISTEN_ENV`] names. A port already taken
/// ends the process (see the module doc); any other failure is returned.
pub async fn bind(port: u16) -> anyhow::Result<tokio::net::TcpListener> {
    let addr = address(std::env::var(LISTEN_ENV).ok().as_deref(), port)?;
    match try_bind(addr).await? {
        Ok(listener) => Ok(listener),
        Err(PortHeld(addr)) => end_port_held(addr),
    }
}

/// `addr` is held by another program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortHeld(pub SocketAddr);

/// Take `addr`, or say that another program holds it.
pub async fn try_bind(addr: SocketAddr) -> anyhow::Result<Result<tokio::net::TcpListener, PortHeld>> {
    match tokio::net::TcpListener::bind(addr).await {
        Ok(listener) => Ok(Ok(listener)),
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => Ok(Err(PortHeld(addr))),
        Err(error) => Err(anyhow::anyhow!("could not listen on {addr}: {error}")),
    }
}

/// End the process the way a worker whose port is taken does (see the
/// module doc).
pub fn end_port_held(addr: SocketAddr) -> ! {
    eprintln!("{BIND_FAILED_LINE} {addr}");
    std::process::exit(BIND_FAILED_EXIT);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_address_is_every_interface_unless_one_is_named() {
        assert_eq!(address(None, 8080).unwrap(), "0.0.0.0:8080".parse().unwrap());
        assert_eq!(address(Some("127.0.0.1"), 8080).unwrap(), "127.0.0.1:8080".parse().unwrap());
        assert_eq!(address(Some("::1"), 9).unwrap(), "[::1]:9".parse().unwrap());
        assert!(address(Some("localhost"), 8080).is_err(), "a name is not an address");
    }
}
