//! What a worker links holds only what a worker runs. A database driver,
//! a cloud SDK, the server side of a token or a control-plane crate
//! entering it fails here, naming the path it came in by.
//!
//! The graph is read from `Cargo.lock` and the worker crates' manifests,
//! with no cargo call: no network, no registry cache, and every platform's
//! dependencies are in it. The lock lists, for an outside crate, what any
//! workspace member's features make it depend on, so the walk reaches at
//! least what a worker links, sometimes more.

use std::collections::{BTreeMap, BTreeSet};

use weft_compiler::codegen::{EmitPaths, WORKSPACE_HACK_CRATE};

/// The workspace crates a worker links, and no other.
const WORKER_CRATES: [&str; 8] = [
    "weft-broker-client",
    "weft-core",
    "weft-engine",
    "weft-journal",
    "weft-node-derive",
    "weft-process",
    "weft-providers",
    "weft-task-wire",
];

/// The outside crates the generated worker and its workspace crates name
/// in their own manifests. It changes only when one of those manifests
/// gains or loses a dependency, never on a version bump.
const DIRECT_OUTSIDE_CRATES: [&str; 54] = [
    "anyhow",
    "async-trait",
    "axum",
    "base64",
    "bytes",
    "chrono",
    "chrono-tz",
    "clap",
    "cron",
    "ed25519-dalek",
    "fancy-regex",
    "futures",
    "hex",
    "hmac",
    "http",
    "http-body",
    "http-body-util",
    "hyper-util",
    "indexmap",
    "inferno",
    "inventory",
    "libc",
    "lru",
    "p256",
    "parking_lot",
    "percent-encoding",
    "pprof",
    "proc-macro-crate",
    "proc-macro2",
    "quote",
    "regex",
    "reqwest",
    "reqwest-middleware",
    "rustls-native-certs",
    "serde",
    "serde_json",
    "sha1",
    "sha2",
    "similar",
    "socket2",
    "syn",
    "thiserror",
    "tikv-jemallocator",
    "tokio",
    "tokio-rustls",
    "tokio-stream",
    "tokio-tungstenite",
    "tokio-util",
    "tower",
    "tracing",
    "tracing-subscriber",
    "url",
    "uuid",
    "zstd",
];

/// Why an outside crate has no place in a worker, when it has none: the
/// families a worker reaches through the broker instead, wherever in the
/// graph one turns up.
fn forbidden(name: &str) -> Option<&'static str> {
    let name = name.replace('_', "-");
    let starts = |prefixes: &[&str]| prefixes.iter().any(|prefix| name.starts_with(prefix));
    let holds = |parts: &[&str]| parts.iter().any(|part| name.contains(part));
    if holds(&["postgres", "sqlite", "mysql", "mongodb"])
        || starts(&["sqlx", "diesel", "sea-orm", "sea-query", "tiberius", "redis", "scylla", "clickhouse", "libsql", "duckdb", "deadpool", "bb8", "r2d2"])
    {
        return Some("a database driver or pool: a worker reaches the database through the broker");
    }
    // `aws-lc-*` is a cryptography library, no SDK.
    if (starts(&["aws-", "google-cloud", "gcloud", "gcp-", "azure", "rusoto", "opendal", "object-store", "cloud-storage"])) && !name.starts_with("aws-lc-") {
        return Some("a cloud SDK: a worker reaches storage through the broker");
    }
    if starts(&["jsonwebtoken", "jwt", "josekit", "biscuit"]) {
        return Some("server-side token code (`weft-jwt`)");
    }
    if name == "tar" {
        return Some("the control plane's build context packing");
    }
    None
}

/// One package of the lock: a workspace crate when the lock names no
/// source for it.
struct Package {
    name: String,
    version: String,
    source: Option<String>,
    /// The lock's entries: `name`, `name version` or `name version (source)`.
    dependencies: Vec<String>,
}

/// The dependency graph a build of the workspace resolves.
struct Graph {
    packages: Vec<Package>,
    /// For each workspace crate, the package names its manifest asks a
    /// build for: `[dependencies]` and `[build-dependencies]`, every
    /// `[target.*]` variant included. Cargo ignores the dev-dependencies
    /// of a path dependency, so they are not in a worker.
    compiled: BTreeMap<String, BTreeSet<String>>,
}

fn table<'a>(value: &'a toml::Value, key: &str) -> Option<&'a toml::value::Table> {
    value.get(key).and_then(toml::Value::as_table)
}

impl Graph {
    /// `manifest` gives a workspace crate's `Cargo.toml` by package name.
    fn read(lock: &str, root_manifest: &str, manifest: impl Fn(&str) -> String) -> Graph {
        let lock: toml::Value = toml::from_str(lock).expect("Cargo.lock is TOML");
        let text = |package: &toml::Value, key: &str| package.get(key).and_then(toml::Value::as_str).map(str::to_string);
        let packages: Vec<Package> = lock["package"]
            .as_array()
            .expect("the lock's packages")
            .iter()
            .map(|package| Package {
                name: text(package, "name").expect("a package's name"),
                version: text(package, "version").expect("a package's version"),
                source: text(package, "source"),
                dependencies: package.get("dependencies").and_then(toml::Value::as_array).map(|deps| deps.iter().map(|dep| dep.as_str().expect("a dependency entry").to_string()).collect()).unwrap_or_default(),
            })
            .collect();
        let root: toml::Value = toml::from_str(root_manifest).expect("the root manifest is TOML");
        let shared = table(&root, "workspace").and_then(|workspace| workspace.get("dependencies")).and_then(toml::Value::as_table).cloned().unwrap_or_default();
        // The package a dependency key stands for: its own `package`, the
        // workspace entry's when it is `workspace = true`, else the key.
        let package_of = |key: &str, spec: &toml::Value| {
            let renamed = |spec: &toml::Value| spec.get("package").and_then(toml::Value::as_str).map(str::to_string);
            renamed(spec).or_else(|| shared.get(key).and_then(renamed)).unwrap_or_else(|| key.to_string())
        };
        let mut compiled = BTreeMap::new();
        for package in packages.iter().filter(|package| package.source.is_none()) {
            let manifest: toml::Value = toml::from_str(&manifest(&package.name)).unwrap_or_else(|e| panic!("{}'s manifest: {e}", package.name));
            let mut homes = vec![&manifest];
            homes.extend(table(&manifest, "target").into_iter().flat_map(|targets| targets.values()));
            let mut names = BTreeSet::new();
            for home in homes {
                for deps in ["dependencies", "build-dependencies"].into_iter().filter_map(|key| table(home, key)) {
                    names.extend(deps.iter().map(|(key, spec)| package_of(key, spec)));
                }
            }
            compiled.insert(package.name.clone(), names);
        }
        Graph { packages, compiled }
    }

    /// The package a lock entry names.
    fn resolve(&self, entry: &str) -> &Package {
        let mut parts = entry.splitn(3, ' ');
        let (name, version, source) = (parts.next().unwrap_or_default(), parts.next(), parts.next().map(|source| source.trim_matches(['(', ')'])));
        let mut found = self.packages.iter().filter(|package| package.name == name && version.is_none_or(|version| package.version == version) && source.is_none_or(|source| package.source.as_deref() == Some(source)));
        match (found.next(), found.next()) {
            (Some(package), None) => package,
            _ => panic!("the lock entry `{entry}` names no single package"),
        }
    }

    /// Every package a build of `seeds` compiles, each with the path it is
    /// reached by. The workspace-hack crate is left out: a worker gets an
    /// empty one.
    fn closure(&self, seeds: &[String]) -> BTreeMap<String, (bool, Vec<String>)> {
        let mut reached: BTreeMap<String, (bool, Vec<String>)> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut stack: Vec<(&Package, Vec<String>)> = Vec::new();
        for seed in seeds {
            let named: Vec<&Package> = self.packages.iter().filter(|package| &package.name == seed).collect();
            assert!(!named.is_empty(), "the lock has no package `{seed}`");
            stack.extend(named.into_iter().map(|package| (package, vec![seed.clone()])));
        }
        while let Some((package, path)) = stack.pop() {
            if !seen.insert((&package.name, &package.version, &package.source)) {
                continue;
            }
            reached.entry(package.name.clone()).or_insert_with(|| (package.source.is_none(), path.clone()));
            for entry in &package.dependencies {
                let dependency = self.resolve(entry);
                let compiled = self.compiled.get(&package.name).is_none_or(|names| names.contains(&dependency.name));
                if !compiled || dependency.name == WORKSPACE_HACK_CRATE {
                    continue;
                }
                let mut path = path.clone();
                path.push(dependency.name.clone());
                stack.push((dependency, path));
            }
        }
        reached
    }

    /// What in `seeds`' closure a worker must not link, one line each.
    fn intruders(&self, seeds: &[String]) -> Vec<String> {
        self.closure(seeds)
            .into_iter()
            .filter_map(|(name, (local, path))| {
                let why = match local {
                    true if WORKER_CRATES.contains(&name.as_str()) => return None,
                    true => "a workspace crate no worker runs",
                    false => forbidden(&name)?,
                };
                Some(format!("{name} ({why}), by {}", path.join(" -> ")))
            })
            .collect()
    }

    /// The outside crates `seeds` and the workspace crates they reach name
    /// themselves.
    fn direct_outside(&self, seeds: &[String]) -> BTreeSet<String> {
        let closure = self.closure(seeds);
        let outside = |name: &String| closure.get(name).is_some_and(|(local, _)| !local);
        let named_by_crates = closure.iter().filter(|(_, (local, _))| *local).flat_map(|(name, _)| self.compiled[name].iter());
        seeds.iter().chain(named_by_crates).filter(|name| outside(name)).cloned().collect()
    }
}

/// What the generated worker's own manifest depends on: the generator's
/// list, a workspace crate by its folder name.
fn worker_manifest_dependencies(root: &std::path::Path) -> Vec<String> {
    weft_compiler::codegen::fixed_worker_deps(&EmitPaths::Container { project_root: root.to_path_buf() })
        .into_iter()
        .map(|(name, spec)| match spec.get("path").and_then(toml::Value::as_str) {
            Some(path) => std::path::Path::new(path).file_name().and_then(|dir| dir.to_str()).expect("a crate folder").to_string(),
            None => name,
        })
        .collect()
}

#[test]
fn a_worker_links_only_what_it_runs() {
    let root = weft_compiler::build::resolve_weft_root().expect("the weft root");
    let read = |path: std::path::PathBuf| std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let graph = Graph::read(&read(root.join("Cargo.lock")), &read(root.join("Cargo.toml")), |name| read(root.join("crates").join(name).join("Cargo.toml")));
    let seeds = worker_manifest_dependencies(&root);
    for engine_crate in weft_compiler::codegen::WORKER_ENGINE_CRATES {
        assert!(seeds.iter().any(|seed| seed == engine_crate), "the worker's manifest names {engine_crate}");
    }
    let intruders = graph.intruders(&seeds);
    assert!(intruders.is_empty(), "a worker would link what it must not:\n{}", intruders.join("\n"));
    let linked: Vec<String> = graph.closure(&seeds).into_iter().filter(|(_, (local, _))| *local).map(|(name, _)| name).collect();
    assert_eq!(linked, WORKER_CRATES, "the worker's crates changed: confirm a worker runs each, then update the list");
    assert_eq!(weft_compiler::codegen::worker_workspace_crates(&root).expect("the closure"), WORKER_CRATES, "what is staged and hashed is what the lock links");
    let direct: Vec<String> = graph.direct_outside(&seeds).into_iter().collect();
    assert_eq!(direct, DIRECT_OUTSIDE_CRATES, "what a worker's crates depend on changed: confirm a worker needs each new crate, then update the list");
}

/// A forbidden crate is named with the path it came in by, whether it is
/// a workspace crate or an outside one, and whatever version of a crate
/// leads to it. A dev-dependency's tree is not walked.
#[test]
fn an_intruder_is_named_with_its_path() {
    let lock = r#"
        version = 4
        [[package]]
        name = "weft-engine"
        version = "0.1.0"
        dependencies = ["weft-journal", "tempfile", "bytes 1.0.0", "weft-workspace-hack"]
        [[package]]
        name = "weft-journal"
        version = "0.1.0"
        dependencies = ["weft-task-store", "bytes 2.0.0 (registry+https://example.test/index)"]
        [[package]]
        name = "weft-task-store"
        version = "0.1.0"
        dependencies = ["tokio-postgres"]
        [[package]]
        name = "weft-workspace-hack"
        version = "0.1.0"
        dependencies = ["tar"]
        [[package]]
        name = "tokio-postgres"
        version = "0.7.0"
        source = "registry+https://example.test/index"
        [[package]]
        name = "tar"
        version = "0.4.0"
        source = "registry+https://example.test/index"
        [[package]]
        name = "tempfile"
        version = "3.0.0"
        source = "registry+https://example.test/index"
        dependencies = ["aws-sdk-s3"]
        [[package]]
        name = "aws-sdk-s3"
        version = "1.0.0"
        source = "registry+https://example.test/index"
        [[package]]
        name = "bytes"
        version = "1.0.0"
        source = "registry+https://example.test/index"
        [[package]]
        name = "bytes"
        version = "2.0.0"
        source = "registry+https://example.test/index"
        dependencies = ["sqlx_core"]
        [[package]]
        name = "sqlx_core"
        version = "0.8.0"
        source = "registry+https://example.test/index"
    "#;
    let root_manifest = r#"
        [workspace.dependencies]
        store = { path = "crates/weft-task-store", package = "weft-task-store" }
    "#;
    let manifest = |name: &str| match name {
        "weft-engine" => "[dependencies]\nweft-journal = { path = \"../weft-journal\" }\nbytes = \"1\"\nweft-workspace-hack = \"0.1\"\n[dev-dependencies]\ntempfile = \"3\"\n",
        "weft-journal" => "[dependencies]\nstore = { workspace = true }\n[target.'cfg(windows)'.build-dependencies]\nbytes = \"2\"\n",
        "weft-task-store" => "[dependencies]\ntokio-postgres = \"0.7\"\n",
        _ => "",
    }
    .to_string();
    let graph = Graph::read(lock, root_manifest, manifest);
    let seeds = ["weft-engine".to_string()];
    assert_eq!(
        graph.intruders(&seeds),
        [
            "sqlx_core (a database driver or pool: a worker reaches the database through the broker), by weft-engine -> weft-journal -> bytes -> sqlx_core",
            "tokio-postgres (a database driver or pool: a worker reaches the database through the broker), by weft-engine -> weft-journal -> weft-task-store -> tokio-postgres",
            "weft-task-store (a workspace crate no worker runs), by weft-engine -> weft-journal -> weft-task-store",
        ]
    );
    assert_eq!(graph.direct_outside(&seeds).into_iter().collect::<Vec<_>>(), ["bytes", "tokio-postgres"]);
}

/// Each family a worker reaches through the broker is refused by name,
/// and the crates a worker does link are not.
#[test]
fn the_families_a_worker_must_not_link_are_refused() {
    for name in ["tokio-postgres", "postgres-types", "deadpool", "sqlx", "sqlx-core", "diesel", "rusqlite", "libsqlite3-sys", "mysql_async", "mongodb", "redis", "bb8", "aws-sdk-s3", "aws_config", "google-cloud-storage", "azure_storage_blobs", "object_store", "jsonwebtoken", "jwt-simple", "tar"] {
        assert!(forbidden(name).is_some(), "{name} is refused");
    }
    for name in ["aws-lc-rs", "aws-lc-sys", "target-lexicon", "tokio", "rustls", "ring", "starlark"] {
        assert!(forbidden(name).is_none(), "{name} is no intruder");
    }
    for name in DIRECT_OUTSIDE_CRATES {
        assert!(forbidden(name).is_none(), "{name} is no intruder");
    }
}
