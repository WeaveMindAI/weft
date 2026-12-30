//! Which cargo dependencies of a node can reach outside weft without weft
//! seeing it. weft watches what a body does through `ctx`; a library that
//! opens its own connections, or starts its own programs, goes past it. A
//! program that sets `_retry` on a node has its body run again, so a node
//! with such a library has to say what it does there first
//! (`features.declaresOutsideWork`).
//!
//! What is read is what the node declares, never its code: a library not
//! listed here counts as one that can.

/// A library that reaches nothing outside by itself.
struct Quiet {
    name: &'static str,
    /// The cargo features that make it reach outside after all.
    unless: &'static [&'static str],
    /// Whether its default features hold one of those.
    unless_default: bool,
}

const fn quiet(name: &'static str) -> Quiet {
    Quiet { name, unless: &[], unless_default: false }
}

const QUIET: &[Quiet] = &[
    quiet("anyhow"),
    quiet("async-trait"),
    quiet("base64"),
    quiet("bytes"),
    quiet("chrono"),
    quiet("chrono-tz"),
    quiet("csv"),
    quiet("futures"),
    quiet("hex"),
    quiet("hmac"),
    Quiet { name: "lettre", unless: &["smtp-transport", "sendmail-transport", "file-transport"], unless_default: true },
    quiet("mail-parser"),
    quiet("rand"),
    quiet("regex"),
    quiet("rust_decimal"),
    quiet("serde"),
    quiet("serde_json"),
    quiet("sha2"),
    quiet("thiserror"),
    Quiet { name: "tokio", unless: &["net", "process", "fs", "full"], unless_default: false },
    quiet("tracing"),
    quiet("url"),
    quiet("uuid"),
];

/// Whether the dependency `name`, written `spec` in a `[dependencies]`
/// table, can reach outside on its own.
pub(crate) fn can_reach_outside(name: &str, spec: &toml::Value) -> bool {
    // `alias = { package = "real" }`: the crate is the real one.
    let name = spec.get("package").and_then(toml::Value::as_str).unwrap_or(name);
    let Some(quiet) = QUIET.iter().find(|quiet| quiet.name == name) else { return true };
    let default = spec.get("default-features").and_then(toml::Value::as_bool).unwrap_or(true);
    let mut features = spec.get("features").and_then(toml::Value::as_array).into_iter().flatten().filter_map(toml::Value::as_str);
    (quiet.unless_default && default) || features.any(|feature| quiet.unless.contains(&feature))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reaching(table: &str) -> Vec<String> {
        let table: toml::Table = toml::from_str(table).unwrap();
        table.iter().filter(|(name, spec)| can_reach_outside(name, spec)).map(|(name, _)| name.clone()).collect()
    }

    #[test]
    fn a_library_not_known_to_be_quiet_can_reach_outside() {
        assert_eq!(reaching("regex = \"1\"\nreqwest = \"0.13\"\ntokio = \"1\"\nserde = { version = \"1\", features = [\"derive\"] }"), ["reqwest"]);
        assert_eq!(reaching("regex = { package = \"smtp-anything\", version = \"1\" }"), ["regex"]);
    }

    #[test]
    fn a_feature_can_make_a_quiet_library_reach_outside() {
        for feature in ["net", "process", "fs", "full"] {
            assert_eq!(reaching(&format!("tokio = {{ version = \"1\", features = [\"rt\", \"{feature}\"] }}")), ["tokio"], "{feature}");
        }
        assert_eq!(reaching("lettre = \"0.11\""), ["lettre"]);
        assert!(reaching("lettre = { version = \"0.11\", default-features = false, features = [\"builder\"] }").is_empty());
        assert_eq!(reaching("lettre = { version = \"0.11\", default-features = false, features = [\"smtp-transport\"] }"), ["lettre"]);
    }
}
