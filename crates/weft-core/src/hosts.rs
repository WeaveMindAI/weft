//! Which hosts are private, read off how they are written or off the
//! address they resolve to: the one definition the compiler, a
//! connection's steps and the guard on a program's calls
//! (`crate::outside`) share. It opens no socket, so a build with no
//! runtime (the editor's own compile) has it too.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

/// Why `ip` is not an address a program reaches by default, in plain
/// words that finish "it is ...", or `None` for a public address.
///
/// IPv6 forms that carry an IPv4 address (IPv4-mapped `::ffff:a.b.c.d`,
/// the older `::a.b.c.d`, translated `::ffff:0:a.b.c.d`, NAT64
/// `64:ff9b::/96` and its local `64:ff9b:1::/48`, 6to4 `2002::/16`) are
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

pub(crate) const THIS_MACHINE: &str = "this machine";
const PRIVATE_NETWORK: &str = "an address on a private network";
pub(crate) const LINK_LOCAL: &str = "a link-local address, where a cloud keeps its metadata service";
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
    // Mapped (`::ffff:a.b.c.d`), compatible (`::a.b.c.d`) and
    // translated (`::ffff:0:a.b.c.d`), then the NAT64 prefix
    // (`64:ff9b::/96`): all four carry it in the low bits.
    let mapped = s[..5] == [0; 5] && (s[5] == 0xffff || s[5] == 0);
    let translated = s[..4] == [0; 4] && s[4] == 0xffff && s[5] == 0;
    let nat64 = s[0] == 0x64 && s[1] == 0xff9b && s[2..6] == [0; 4];
    if mapped || translated || nat64 {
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

/// The metadata addresses that are not link-local.
const METADATA_V6: [Ipv6Addr; 2] =
    [Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254), Ipv6Addr::new(0xfd20, 0xce, 0, 0, 0, 0, 0, 0x254)];

/// The names a cloud gives its metadata service, refused as written:
/// where a call goes through a proxy, the name is the proxy's to resolve.
/// A name of one word (`metadata`) may be anybody's machine, so it is
/// judged by what it resolves to.
// SYNC: the hosts weft never calls <-> deploy/terraform/gcp/variables.tf (the second validation of private_hosts)
const METADATA_NAMES: [&str; 3] = ["metadata.google.internal", "metadata.goog", "instance-data.ec2.internal"];

/// Whether `ip` is one no list, program or connection opens: a
/// link-local address or a cloud's metadata service. A call there
/// answers with the machine's own credentials.
pub fn never_reached(ip: IpAddr) -> bool {
    private_reason(ip) == Some(LINK_LOCAL) || matches!(ip, IpAddr::V6(v6) if METADATA_V6.contains(&v6))
}

/// The endings public DNS never hands out (RFC 6761, RFC 6762 appendix G,
/// RFC 8375, and ICANN's `.internal`): a name under one is on somebody's
/// own network, and no stranger decides where it leads.
const PRIVATE_ENDINGS: [&str; 10] =
    [".localhost", ".local", ".internal", ".lan", ".home.arpa", ".home", ".corp", ".private", ".intranet", ".test"];

/// `ip` as one spelling: an IPv4-mapped IPv6 address is its IPv4 one.
pub(crate) fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        v4 => v4,
    }
}

/// One host a program may reach although it is private: a name or an
/// address, with one port or all of them. Written `localhost:11434`,
/// `nas.local`, `192.168.1.20:9000`, `[::1]:8080`. Made by [`Self::at`]
/// alone, so every one reads back from its own text.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct HostEntry {
    /// Lowercase; an address in its one spelling, without brackets.
    host: String,
    port: Option<u16>,
}

/// Why `written` is no entry of a list.
fn not_an_entry(written: &str, why: &str) -> String {
    format!("'{written}' is not a host weft can allow: {why}. Write a host, or a host and a port: \"localhost:11434\"")
}

impl HostEntry {
    /// The entry of `host` (no brackets) at `port`; `None` for a host
    /// with a character no host name has, like the `{{host}}` a template
    /// still holds.
    pub(crate) fn at(host: &str, port: Option<u16>) -> Option<Self> {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Some(Self { host: canonical(ip).to_string(), port });
        }
        let named = !host.is_empty() && host.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
        named.then_some(Self { host, port })
    }

    #[cfg(feature = "runtime")]
    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    #[cfg(feature = "runtime")]
    pub(crate) fn port(&self) -> Option<u16> {
        self.port
    }

    /// Read one entry as written, or say what is wrong with it.
    pub fn parse(written: &str) -> Result<Self, String> {
        let entry = Self::read(written)?;
        match entry.never_reached() {
            true => Err(not_an_entry(written, &format!("it is {LINK_LOCAL}, and weft never calls one"))),
            false => Ok(entry),
        }
    }

    /// The host and port `written` spells, one nothing opens included.
    fn read(written: &str) -> Result<Self, String> {
        let text = written.trim();
        let bad = |why: &str| not_an_entry(written, why);
        if text.is_empty() {
            return Err(bad("it is empty"));
        }
        if text.contains("://") || text.contains('/') {
            return Err(bad("it is an address with a scheme or a path, and only the host and port count"));
        }
        let (host, port) = match text.strip_prefix('[') {
            // An IPv6 address with no brackets has no port.
            None if text.parse::<IpAddr>().is_ok() => (text, None),
            Some(rest) => {
                let (ip, after) = rest.split_once(']').ok_or_else(|| bad("its '[' is never closed"))?;
                let port = match after.strip_prefix(':') {
                    Some(port) => Some(port),
                    None if after.is_empty() => None,
                    None => return Err(bad("something follows the ']' that is not a port")),
                };
                ip.parse::<Ipv6Addr>().map_err(|_| bad("what is between the brackets is not an IPv6 address"))?;
                (ip, port)
            }
            None => match text.rsplit_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (text, None),
            },
        };
        let port = match port {
            Some(port) => Some(port.parse::<u16>().map_err(|_| bad("its port is not a number from 0 to 65535"))?),
            None => None,
        };
        Self::at(host, port).ok_or_else(|| bad("its host is empty or has a character no host name has (write a name with accents or other scripts in its xn-- form)"))
    }

    /// Whether this host is one nothing opens ([`never_reached`]): a
    /// link-local or metadata address, or a metadata service's name.
    pub fn never_reached(&self) -> bool {
        match self.host.parse::<IpAddr>() {
            Ok(ip) => never_reached(ip),
            Err(_) => METADATA_NAMES.contains(&self.host.as_str()),
        }
    }

    /// Whether this host is private as it is written: a private address
    /// in numbers, `localhost`, a name with no dot (`nas`), or one under
    /// an ending public DNS never hands out (`nas.local`). Any other name
    /// is public until it resolves, and its owner decides where it leads.
    pub fn is_private_as_written(&self) -> bool {
        match self.host.parse::<IpAddr>() {
            Ok(ip) => private_reason(ip).is_some(),
            Err(_) => !self.host.contains('.') || PRIVATE_ENDINGS.iter().any(|ending| self.host.ends_with(ending)),
        }
    }

    /// The host and port `text` names, when the whole of it is one
    /// address: a URL, or a host and a port (`localhost:11434`). `None`
    /// for anything else: words around an address, a host with no port
    /// (it would stand for every port), and digits that only look like
    /// one (`16:9`, `10:30`).
    pub fn whole_address(text: &str) -> Option<Self> {
        let text = text.trim();
        if let Some(entry) = url::Url::parse(text).ok().as_ref().and_then(Self::of_url) {
            return entry.port.is_some().then_some(entry);
        }
        if text.contains('/') {
            return None;
        }
        let entry = Self::read(text).ok()?;
        let is_ip = entry.host.parse::<IpAddr>().is_ok();
        let is_name = !entry.host.rsplit('.').next().is_some_and(|last| last.chars().all(|c| c.is_ascii_digit()));
        (entry.port.is_some() && (is_ip || is_name)).then_some(entry)
    }

    /// The host and port `text` opens for the program it is written in:
    /// a whole address ([`Self::whole_address`]) naming a private host
    /// ([`Self::is_private_as_written`]). A public-looking name opens
    /// nothing even when it resolves to a private address: whoever owns
    /// the name could aim it at the inside. What
    /// [`Self::never_reached`] is opens nothing either.
    pub fn written_private(text: &str) -> Option<Self> {
        Self::whole_address(text).filter(|entry| !entry.never_reached() && entry.is_private_as_written())
    }

    /// The entry of `url` when it opens exactly one host and port.
    #[cfg(feature = "runtime")]
    pub(crate) fn exactly(url: &str) -> Option<Self> {
        url::Url::parse(url).ok().as_ref().and_then(Self::of_url).filter(|entry| entry.port.is_some())
    }

    /// The host and port `url` names, as the entry that allows exactly
    /// it; `None` for a URL with no host, and for one whose host no entry
    /// names ([`Self::at`]: a URL's host may hold a `{`). A guard asked
    /// about a URL looks at its host itself, never at this being `None`.
    pub fn of_url(url: &url::Url) -> Option<Self> {
        let host = match url.host()? {
            url::Host::Domain(name) => name.to_string(),
            url::Host::Ipv4(ip) => ip.to_string(),
            url::Host::Ipv6(ip) => ip.to_string(),
        };
        Self::at(&host, url.port_or_known_default())
    }

    pub(crate) fn opens(&self, host: &str, port: Option<u16>) -> bool {
        self.host == host && (self.port.is_none() || self.port == port)
    }

    /// Whether listing this one opens `other` too.
    pub fn covers(&self, other: &HostEntry) -> bool {
        self.opens(&other.host, other.port)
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

    /// Whatever text an entry is read from, its own text reads back as it:
    /// a list is stored as text and read again where it opens.
    #[test]
    fn every_entry_reads_back_from_its_own_text() {
        let texts = [
            "http://localhost:11434/v1", "http://api.localhost:3000", "https://192.168.1.20/x", "ws://[::1]:8080/s", "http://nas:9000/bucket",
            "http://NAS.local./", " http://box.home.arpa ", "localhost:11434", "NAS.local:5432", "[::1]:8080", "postgres://app@db.lan:5432/app",
            "http://[::ffff:10.0.0.1]:81/", "my_box:80", "10.5:80", "nas.local", "::1", "[::1]", "192.168.1.20", "https://models.example/v1",
            "http://169.254.169.254/latest", "http://b\u{fc}cher.local/",
        ];
        for text in texts {
            let of_url = url::Url::parse(text.trim()).ok().as_ref().and_then(HostEntry::of_url);
            let read: Vec<HostEntry> = [of_url, HostEntry::read(text).ok(), HostEntry::whole_address(text)].into_iter().flatten().collect();
            assert!(!read.is_empty(), "{text}");
            for entry in read {
                assert_eq!(HostEntry::read(&entry.to_string()).as_ref(), Ok(&entry), "{text}");
            }
        }
    }

    /// A URL may write what no host name holds, and a host is never two
    /// words around a colon.
    #[test]
    fn a_host_no_name_has_is_no_entry() {
        for text in ["http://{{host}}:8000/x", "http://{host}/mint", "http://{host}.localhost/", "http://nas~1/", "custom://%7Bhost%7D:80/"] {
            let url = url::Url::parse(text).unwrap();
            assert!(url.host().is_some(), "{text}");
            assert_eq!(HostEntry::of_url(&url), None, "{text}");
            assert_eq!((HostEntry::whole_address(text), HostEntry::exactly(text)), (None, None), "{text}");
        }
        for text in ["{{host}}:8000", "a:b:80", ".", ":80"] {
            assert!(HostEntry::parse(text).is_err(), "{text}");
            assert_eq!(HostEntry::whole_address(text), None, "{text}");
        }
    }
}
