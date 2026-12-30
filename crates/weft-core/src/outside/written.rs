//! Which hosts a program's author wrote, told apart from the ones a
//! visitor's value reached.

use std::collections::BTreeSet;

use serde_json::Value;

use super::HostEntry;
use crate::project::{NodeDefinition, ProjectDefinition};

/// A value longer than this is content, never an address.
const LONGEST_ADDRESS: usize = 2048;

/// What a program's author wrote on one node that can name a host: whole
/// addresses, and hosts and ports written apart. It tells an address of
/// theirs from one a visitor's value reached
/// ([`crate::primitive::SignalSpec::note_written`]).
#[derive(Debug, Clone, Default)]
pub struct Written {
    hosts: BTreeSet<HostEntry>,
    ports: BTreeSet<u16>,
}

impl Written {
    /// What `node` of `program` writes: its own values, the fallback of a
    /// field each instance fills (never what an instance filled in), and
    /// the declared default an input left without a value takes.
    pub fn of_node(program: &ProjectDefinition, node: &NodeDefinition) -> Self {
        let mut written = Self::default();
        node.written_values().filter_map(authors).for_each(|value| written.read(value));
        for input in &node.inputs {
            let Some(default) = &input.default else { continue };
            let given = match node.written_value(&input.name).and_then(authors) {
                None | Some(Value::Null) => false,
                Some(Value::String(text)) => !text.trim().is_empty(),
                Some(_) => true,
            };
            let wired = || program.edges.iter().any(|edge| edge.target == node.id && edge.target_port() == input.name);
            if !given && !wired() {
                written.read(default);
            }
        }
        written
    }

    fn read(&mut self, value: &Value) {
        match value {
            Value::String(text) if text.len() <= LONGEST_ADDRESS => {
                if let Ok(port) = text.parse() {
                    self.ports.insert(port);
                }
                let host = HostEntry::of_address(text).or_else(|| HostEntry::parse(text).ok());
                self.hosts.extend(host);
            }
            Value::Number(number) => {
                let port = number.as_f64().filter(|n| n.fract() == 0.0 && (0.0..=f64::from(u16::MAX)).contains(n));
                self.ports.extend(port.map(|port| port as u16));
            }
            Value::Array(items) => items.iter().for_each(|item| self.read(item)),
            Value::Object(fields) => fields.values().for_each(|field| self.read(field)),
            _ => {}
        }
    }

    /// The address of infra the program runs, which is the author's too.
    pub fn add_url(&mut self, url: &str) {
        self.hosts.extend(url::Url::parse(url).ok().as_ref().and_then(HostEntry::of_url));
    }

    /// The host `address` names, when the author wrote it: with its port,
    /// or with the port written apart, or at the port of the address's scheme.
    /// That last one only for an address or a name with a dot: a single
    /// word on a node is as likely a setting as a host.
    fn host_in(&self, address: &str) -> Option<HostEntry> {
        let named = HostEntry::of_address(address)?;
        let apart = || {
            let whole = named.host.contains(['.', ':']);
            (named.port.is_some_and(|port| self.ports.contains(&port)) || (whole && at_its_schemes_port(address)))
                && self.hosts.contains(&HostEntry { host: named.host.clone(), port: None })
        };
        (self.hosts.contains(&named) || apart()).then_some(named)
    }

    /// The hosts the addresses in `value` name that the author wrote.
    pub(crate) fn hosts_in(&self, value: &Value) -> BTreeSet<HostEntry> {
        match value {
            Value::String(text) if text.len() <= LONGEST_ADDRESS => {
                self.host_in(text).into_iter().collect()
            }
            Value::Array(items) => items.iter().flat_map(|item| self.hosts_in(item)).collect(),
            Value::Object(fields) => fields.values().flat_map(|field| self.hosts_in(field)).collect(),
            _ => BTreeSet::new(),
        }
    }
}

/// What of a value written on a node is its author's: the fallback of one
/// each instance fills, the value itself otherwise.
fn authors(value: &Value) -> Option<&Value> {
    match crate::instance::as_instance_filled(value) {
        Some(filled) => filled.fallback,
        None => Some(value),
    }
}

/// Whether `address` is a web URL at its scheme's own port, as the parser
/// that names its host reads it.
fn at_its_schemes_port(address: &str) -> bool {
    url::Url::parse(address).is_ok_and(|url| ["http", "https", "ws", "wss"].contains(&url.scheme()) && url.port().is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An address is the author's when its host and port are ones they
    /// wrote, whole or apart, or their infra's, wherever it sits in what
    /// is read; any other is not.
    #[test]
    fn an_address_is_told_by_the_host_and_port_its_author_wrote() {
        let mut written = Written::default();
        written.read(&serde_json::json!({
            "feed": "http://10.0.0.5:8080/feed", "host": "mail.corp.example", "port": 993.0, "deep": [{ "at": "10.0.0.6:22" }]
        }));
        written.add_url("http://10.10.0.7:3000");
        let found = |text: &str| written.hosts_in(&serde_json::json!({ "a": [text] })).into_iter().map(String::from).collect::<Vec<_>>();
        for (address, host) in [
            ("http://10.0.0.5:8080/other?x={y}", "10.0.0.5:8080"),
            ("mail.corp.example:993", "mail.corp.example:993"),
            ("10.0.0.6:22", "10.0.0.6:22"),
            ("http://10.10.0.7:3000/events", "10.10.0.7:3000"),
        ] {
            assert_eq!(found(address), [host], "{address}");
        }
        for address in ["http://10.0.0.5/feed", "http://10.0.0.9:8080/feed", "mail.corp.example:22", "10.0.0.6:993", "{host}:993", "text"] {
            assert!(found(address).is_empty(), "{address}");
        }
    }

    /// A host written with no port is the author's at the port the scheme
    /// of the address built from it implies, and at no port that address
    /// names itself.
    #[test]
    fn a_host_written_without_a_port_is_called_at_its_schemes() {
        let mut written = Written::default();
        written.read(&serde_json::json!({ "host": "10.0.0.5", "name": "feeds.corp.example", "six": "fd12::5", "mode": "database" }));
        for (address, host) in [
            ("http://10.0.0.5/feed", "10.0.0.5:80"),
            ("https://10.0.0.5?since=1", "10.0.0.5:443"),
            ("ws://feeds.corp.example/live", "feeds.corp.example:80"),
            ("wss://user@feeds.corp.example/live", "feeds.corp.example:443"),
            ("https://[fd12::5]/feed", "[fd12::5]:443"),
            ("https://10.0.0.5:443/feed", "10.0.0.5:443"),
        ] {
            assert_eq!(written.host_in(address).map(String::from).as_deref(), Some(host), "{address}");
        }
        for address in [
            "http://10.0.0.5:8080/feed", "http:///10.0.0.5:8080/feed", "http://\\10.0.0.5:8080/feed", "http://\t/10.0.0.5:8080/feed",
            "http://10.0.0.5:443/feed", "https://[fd12::5]:8080/feed", "ftp://10.0.0.5/feed", "10.0.0.5:443", "https://10.0.0.6/feed", "https://database/feed",
        ] {
            assert_eq!(written.host_in(address), None, "{address}");
        }
    }

    /// A host still to be filled in is nobody's, and what is noted on a
    /// signal always reads back.
    #[test]
    fn a_placeholder_is_no_host() {
        let mut written = Written::default();
        let value = serde_json::json!({
            "body": "http://{{host}}:8000/api", "mint": "http://{host}/mint", "url": "http://10.0.0.5:8080/feed", "six": "http://[fd12::5]:81/",
        });
        written.read(&value);
        let hosts = written.hosts_in(&value);
        assert_eq!(hosts.iter().cloned().map(String::from).collect::<Vec<_>>(), ["10.0.0.5:8080", "[fd12::5]:81"]);
        let read: BTreeSet<HostEntry> = serde_json::from_value(serde_json::to_value(&hosts).unwrap()).unwrap();
        assert_eq!(read, hosts);
    }

    /// Braces in a URL's query are the URL's own text.
    #[test]
    fn a_url_with_braces_in_its_query_is_read_as_a_url() {
        let mut written = Written::default();
        let feed = r#"http://10.0.0.5:8080/feed?filter={"state":"open"}"#;
        written.read(&feed.into());
        assert_eq!(written.host_in(feed).map(String::from).as_deref(), Some("10.0.0.5:8080"));
    }

    /// An input nobody gave a value takes its declared default, which is
    /// the author's; one that is written, or wired, does not.
    #[test]
    fn a_port_left_at_its_default_is_the_authors() {
        let filled = crate::instance::instance_filled_literal;
        for (port, wired, opens) in [
            (None, false, true),
            (Some(Value::Null), false, true),
            (Some(" ".into()), false, true),
            (Some(filled(None)), false, true),
            (Some(filled(Some(22.into()))), false, false),
            (Some(22.into()), false, false),
            (None, true, false),
        ] {
            let mut literals = serde_json::json!({ "host": "mail.corp.example" });
            if let Some(port) = &port {
                literals["port"] = port.clone();
            }
            let edges = if wired { serde_json::json!([{ "id": "e", "source": "ports", "target": "mail", "sourceHandle": "out", "targetHandle": "port" }]) } else { serde_json::json!([]) };
            let program: ProjectDefinition = serde_json::from_value(serde_json::json!({
                "id": uuid::Uuid::nil(), "groups": [], "edges": edges,
                "nodes": [{
                    "id": "mail", "nodeType": "Mail", "position": { "x": 0.0, "y": 0.0 }, "outputs": [], "portLiterals": literals,
                    "inputs": [
                        { "name": "host", "portType": "String", "required": true },
                        { "name": "port", "portType": "Number", "required": false, "default": 993 }
                    ]
                }]
            }))
            .unwrap();
            let written = Written::of_node(&program, &program.nodes[0]);
            assert_eq!(written.host_in("mail.corp.example:993").is_some(), opens, "{port:?} wired {wired}");
        }
    }
}
