//! Addresses that reach the inside: this machine, the private network
//! around it, a cloud's metadata service. What tells them from public
//! ones ([`private_reason`]), how a person writes the hosts they open
//! ([`HostEntry`]) and which hosts a program's author wrote ([`written`])
//! live here; [`services`] holds weft's own services to them.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

#[cfg(feature = "runtime")]
pub mod services;
#[cfg(feature = "runtime")]
pub mod written;

/// Why `ip` is not an address a program reaches by default, in plain
/// words that finish "it is ...", or `None` for a public address.
///
/// IPv6 forms that carry an IPv4 address (IPv4-mapped `::ffff:a.b.c.d`,
/// the older `::a.b.c.d`, NAT64 `64:ff9b::/96`, 6to4 `2002::/16`) are
/// read as the IPv4 address they reach.
pub fn private_reason(ip: IpAddr) -> Option<&'static str> {
    match ip {
        IpAddr::V4(v4) => v4_reason(v4),
        IpAddr::V6(v6) => {
            if v6.is_loopback() || v6.is_unspecified() {
                return Some(THIS_MACHINE);
            }
            if let Some(v4) = embedded_v4(v6) {
                return v4_reason(v4);
            }
            let first = v6.segments()[0];
            if first & 0xfe00 == 0xfc00 {
                Some(PRIVATE_NETWORK)
            } else if first & 0xffc0 == 0xfe80 {
                Some(LINK_LOCAL)
            } else if first & 0xffc0 == 0xfec0 {
                Some(PRIVATE_NETWORK)
            } else if first & 0xff00 == 0xff00 {
                Some(RESERVED)
            } else {
                None
            }
        }
    }
}

const THIS_MACHINE: &str = "this machine";
const PRIVATE_NETWORK: &str = "an address on a private network";
const LINK_LOCAL: &str = "a link-local address, where a cloud keeps its metadata service";
const RESERVED: &str = "a reserved address";

fn v4_reason(ip: Ipv4Addr) -> Option<&'static str> {
    let [a, b, c, _] = ip.octets();
    if a == 0 || ip.is_loopback() {
        Some(THIS_MACHINE)
    } else if ip.is_private() || (a == 100 && b & 0xc0 == 64) {
        // 100.64.0.0/10 is the range carriers and overlay networks
        // share, and some clouds keep internal services in it.
        Some(PRIVATE_NETWORK)
    } else if ip.is_link_local() {
        Some(LINK_LOCAL)
    } else if (a == 192 && b == 0 && c == 0) || (a == 198 && b & 0xfe == 18) || a >= 224 {
        Some(RESERVED)
    } else {
        None
    }
}

/// The IPv4 address an IPv6 address stands for, when it is one of the
/// forms that carry one.
fn embedded_v4(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let s = ip.segments();
    let low = || Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
    // Mapped (`::ffff:a.b.c.d`) and compatible (`::a.b.c.d`), then the
    // NAT64 prefix (`64:ff9b::/96`): all three carry it in the low bits.
    let mapped = s[..5] == [0; 5] && (s[5] == 0xffff || s[5] == 0);
    let nat64 = s[0] == 0x64 && s[1] == 0xff9b && s[2..6] == [0; 4];
    if mapped || nat64 {
        Some(low())
    } else if s[..4] == [0; 4] && s[4] == 0xffff && s[5] == 0 {
        // IPv4-translated (`::ffff:0:a.b.c.d`).
        Some(low())
    } else if s[0] == 0x64 && s[1] == 0xff9b && s[2] == 1 {
        // The local NAT64 prefix (`64:ff9b:1::/48`): sixteen bits before
        // the reserved byte, sixteen after it.
        Some(Ipv4Addr::new((s[3] >> 8) as u8, s[3] as u8, s[4] as u8, (s[5] >> 8) as u8))
    } else if s[0] == 0x2002 {
        Some(Ipv4Addr::new((s[1] >> 8) as u8, s[1] as u8, (s[2] >> 8) as u8, s[2] as u8))
    } else {
        None
    }
}

/// `ip` as one spelling: an IPv4-mapped IPv6 address is its IPv4 one.
fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        v4 => v4,
    }
}

/// One host a program may reach although it is private: a name or an
/// address, with one port or all of them. Written `localhost:11434`,
/// `nas.local`, `192.168.1.20:9000`, `[::1]:8080`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct HostEntry {
    /// Lowercase; an address in its one spelling, without brackets.
    host: String,
    port: Option<u16>,
}

impl HostEntry {
    /// Read one entry as written, or say what is wrong with it.
    pub fn parse(written: &str) -> Result<Self, String> {
        let text = written.trim();
        let bad = |why: &str| format!("'{written}' is not a host weft can allow: {why}. Write a host, or a host and a port: \"localhost:11434\"");
        if text.is_empty() {
            return Err(bad("it is empty"));
        }
        if text.contains("://") || text.contains('/') {
            return Err(bad("it is an address with a scheme or a path, and only the host and port count"));
        }
        if let Ok(ip) = text.parse::<IpAddr>() {
            return Ok(Self { host: canonical(ip).to_string(), port: None });
        }
        let (host, port) = match text.strip_prefix('[') {
            Some(rest) => {
                let (ip, after) = rest.split_once(']').ok_or_else(|| bad("its '[' is never closed"))?;
                let port = match after.strip_prefix(':') {
                    Some(port) => Some(port),
                    None if after.is_empty() => None,
                    None => return Err(bad("something follows the ']' that is not a port")),
                };
                let ip: Ipv6Addr = ip.parse().map_err(|_| bad("what is between the brackets is not an IPv6 address"))?;
                (canonical(IpAddr::V6(ip)).to_string(), port)
            }
            None => match text.rsplit_once(':') {
                Some((host, port)) => (host.to_ascii_lowercase(), Some(port)),
                None => (text.to_ascii_lowercase(), None),
            },
        };
        let port = match port {
            Some(port) => Some(port.parse::<u16>().map_err(|_| bad("its port is not a number from 0 to 65535"))?),
            None => None,
        };
        let host = host.trim_end_matches('.').to_string();
        if host.is_empty() || !host.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':')) {
            return Err(bad("its host has a character no host name has"));
        }
        let host = host.parse::<IpAddr>().map_or(host, |ip| canonical(ip).to_string());
        Ok(Self { host, port })
    }

    /// The host and port `url` names, as the entry that allows exactly
    /// it; `None` for a URL with no host.
    pub fn of_url(url: &url::Url) -> Option<Self> {
        let host = match url.host()? {
            url::Host::Domain(name) => name.trim_end_matches('.').to_ascii_lowercase(),
            url::Host::Ipv4(ip) => ip.to_string(),
            url::Host::Ipv6(ip) => canonical(IpAddr::V6(ip)).to_string(),
        };
        Some(Self { host, port: url.port_or_known_default() })
    }

    /// The host and port `address` names: a URL's, or a bare `host:port`.
    /// `None` for one that is no host to call, a placeholder say: the URL
    /// parser takes `{host}` for a name, and [`Self::parse`] does not.
    pub fn of_address(address: &str) -> Option<Self> {
        let named = match address.contains("://") {
            true => Self::of_url(&url::Url::parse(address).ok()?),
            false => Self::parse(address).ok(),
        };
        named.filter(|entry| entry.port.is_some() && Self::parse(&entry.to_string()).is_ok())
    }

    #[cfg(feature = "runtime")]
    fn opens(&self, host: &str, port: Option<u16>) -> bool {
        self.host == host && (self.port.is_none() || self.port == port)
    }
}

impl TryFrom<String> for HostEntry {
    type Error = String;

    fn try_from(written: String) -> Result<Self, String> {
        Self::parse(&written)
    }
}

impl From<HostEntry> for String {
    fn from(entry: HostEntry) -> Self {
        entry.to_string()
    }
}

impl std::fmt::Display for HostEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.port, self.host.contains(':')) {
            (Some(port), true) => write!(f, "[{}]:{port}", self.host),
            (Some(port), false) => write!(f, "{}:{port}", self.host),
            (None, _) => f.write_str(&self.host),
        }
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
            "2002:7f00:1::", "2002:c0a8:101::1", "::ffff:0:a00:1", "64:ff9b:1:a00:0:100::",
        ] {
            assert!(private_reason(ip(private)).is_some(), "{private} is private");
        }
        for public in [
            "1.1.1.1", "8.8.8.8", "172.32.0.1", "100.128.0.1", "192.0.2.1", "203.0.113.9", "2606:4700::1111",
            "::ffff:8.8.8.8", "64:ff9b::808:808", "2002:808:808::1", "::ffff:0:808:808",
            "64:ff9b:1:808:8:800::",
        ] {
            assert_eq!(private_reason(ip(public)), None, "{public} is public");
        }
    }

    #[test]
    fn an_entry_reads_a_host_with_or_without_a_port() {
        let parse = |text: &str| HostEntry::parse(text).unwrap().to_string();
        assert_eq!(parse("LocalHost:11434"), "localhost:11434");
        assert_eq!(parse("nas.local."), "nas.local");
        assert_eq!(parse("192.168.1.20:9000"), "192.168.1.20:9000");
        assert_eq!(parse("::1"), "::1");
        assert_eq!(parse("[::1]:8080"), "[::1]:8080");
        assert_eq!(parse("::ffff:127.0.0.1"), "127.0.0.1");
        for bad in ["", "http://localhost:11434", "localhost/v1", "localhost:port", "[::1", "a b"] {
            let why = HostEntry::parse(bad).unwrap_err();
            assert!(why.contains("localhost:11434"), "the refusal shows the spelling: {why}");
        }
        // It is kept as it is written.
        for text in ["10.0.0.5:8443", "[fd12::5]:80", "nas.local"] {
            let entry = HostEntry::parse(text).unwrap();
            assert_eq!(serde_json::to_value(&entry).unwrap(), text);
            assert_eq!(serde_json::from_value::<HostEntry>(text.into()).unwrap(), entry);
        }
    }
}
