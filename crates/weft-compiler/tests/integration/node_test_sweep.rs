//! The node-self-test SWEEP: runs every stdlib node's basic + fake
//! tests as part of the ordinary workspace test suite. Node tests are
//! written once, in each node's `tests.rs`; this test builds the
//! per-package test binary for every stdlib package that declares any
//! (through the same emit + cargo-build helper `weft test-node` uses)
//! and runs its `run-all`. Also the end-to-end proof of the whole
//! emit -> build -> list -> run mechanism on real catalog packages.
//!
//! Live tests never run here (they need credentials and can spend
//! money; `weft test-node --live` is their door).
//!
//! On a developer's machine a package whose tests passed is not run
//! again until something that can change their outcome moves
//! ([`pass_key`]): the sweep writes each pass down under the target dir
//! and skips the packages whose record still holds. CI keeps no record
//! and reads none (`$CI`), so there every package runs every time.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use sha2::{Digest, Sha256};
use weft_catalog::FsCatalog;
use weft_compiler::hash::{hash_path, DISK};

use crate::rig::stdlib;

/// What does not depend on the package in a [`pass_key`], read once per
/// sweep.
struct Surroundings {
    /// The code that writes a package's test crate, builds it and reads
    /// its report: this crate (its tests included, so this file too) and
    /// the catalog crate it reads packages through. The rig the tests
    /// run on (`weft_core::node_test`, the engine) is in the worker
    /// workspace, which `node_test_content_hash` covers.
    sweep_code: String,
    /// The compiler cargo will run, as it names itself (`rustc -vV`: its
    /// version, its commit, its host, its LLVM). The pin in
    /// `rust-toolchain.toml` is in `node_test_content_hash`; this is the
    /// compiler that pin (or an override on this machine) resolves to.
    compiler: String,
    /// What this process's environment hands the build and the tests
    /// ([`counted_env`]).
    build_env: String,
    /// Every cargo configuration file the build reads ([`cargo_configs`]):
    /// flags, a linker, profile settings and `[env]` set there.
    cargo_config: String,
}

/// The environment variables in `vars` a pass is filed under, one
/// `NAME=value` per line: the ones that are known to reach the build
/// (flags, the compiler and its wrappers, the dev profile, another
/// target) or the tests (weft's own settings, all named `WEFT_`).
fn counted_env(vars: impl Iterator<Item = (String, String)>) -> String {
    let mut counted: Vec<String> = vars
        .filter(|(name, _)| {
            name.ends_with("RUSTFLAGS")
                || name.starts_with("CARGO_PROFILE_DEV_")
                || name.starts_with("WEFT_")
                || ["RUSTC", "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "CARGO_BUILD_TARGET"].contains(&name.as_str())
        })
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    counted.sort();
    counted.join("\n")
}

/// The cargo configuration files a build in `build_root` reads, each as
/// its path and content: `.cargo/config.toml` (and the older
/// `.cargo/config`) in that folder and every folder above it, then the
/// ones in `cargo_home`.
fn cargo_configs(build_root: &Path, cargo_home: &Path) -> String {
    let mut read = String::new();
    let folders = build_root.ancestors().map(|folder| folder.join(".cargo")).chain(std::iter::once(cargo_home.to_path_buf()));
    for folder in folders {
        for name in ["config.toml", "config"] {
            if let Ok(content) = std::fs::read_to_string(folder.join(name)) {
                read.push_str(&format!("{}\n{content}\n", folder.join(name).display()));
            }
        }
    }
    read
}

/// Cargo's home: `$CARGO_HOME`, or `.cargo` in the home folder.
fn cargo_home() -> PathBuf {
    std::env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cargo")))
        .expect("CARGO_HOME or HOME is set")
}

impl Surroundings {
    /// Read them for a build made in `build_root`.
    fn read(weft_root: &Path, build_root: &Path) -> Self {
        let mut hasher = Sha256::new();
        for crate_name in ["weft-compiler", "weft-catalog"] {
            hash_path(&mut hasher, crate_name, &weft_root.join("crates").join(crate_name), &DISK)
                .unwrap_or_else(|e| panic!("hash crates/{crate_name}: {e:#}"));
        }
        let rustc = Command::new("rustc").arg("-vV").current_dir(weft_root).output().expect("run rustc -vV");
        assert!(rustc.status.success(), "rustc -vV failed: {}", String::from_utf8_lossy(&rustc.stderr));
        Self {
            sweep_code: weft_compiler::hash::hex(&hasher.finalize()),
            compiler: String::from_utf8_lossy(&rustc.stdout).into_owned(),
            build_env: counted_env(std::env::vars()),
            cargo_config: cargo_configs(build_root, &cargo_home()),
        }
    }
}

/// What a recorded pass of `package`'s node tests is filed under: what
/// can change their outcome and can be read from here. A record whose key
/// no longer matches is a package to run.
///
/// `node_test_content_hash` is the package's test server's own name: the
/// package's files (every node, every `tests.rs`) and those of the
/// packages it uses, the catalog's type registry, the recipes it
/// publishes, the workspace it links (weft-core's test rig and the
/// engine among them, `Cargo.lock`) and the toolchain pin. The
/// [`Surroundings`] add what that name leaves out because a test server
/// does not need it: the code that emits, builds and judges the test
/// crate, the compiler, cargo's configuration files and the environment
/// variables known to reach the build or the tests.
///
/// What a record does not hold, so a pass under it is this machine's
/// word and CI's full run is the proof:
/// - which other packages were built beside this one. Cargo unifies
///   features across the packages of one build, so a package built alone
///   can get a shared dependency with fewer features than in the full
///   sweep, exactly as `weft test-node <package>` builds it;
/// - an environment variable outside [`counted_env`] that a build script
///   or a node's test reads (a C compiler's `CC` and `CFLAGS`, a variable
///   a test looks up by a name of its own);
/// - what a test reaches outside its process: the clock, the network, a
///   file outside the package, a system library.
fn pass_key(catalog: &FsCatalog, package: &str, around: &Surroundings) -> String {
    let content = weft_compiler::build::node_test_content_hash(catalog, package)
        .unwrap_or_else(|e| panic!("hash package '{package}': {e}"));
    let mut hasher = Sha256::new();
    for part in ["weft-node-sweep-pass-v2", &content, &around.sweep_code, &around.compiler, &around.build_env, &around.cargo_config] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    weft_compiler::hash::hex(&hasher.finalize())
}

/// Where the sweep keeps the passes it recorded, one file per package
/// holding its [`pass_key`]. Under the target dir, so `cargo clean`
/// forgets them. `None` in CI, which runs every package every time.
fn pass_records(scratch: &Path) -> Option<PathBuf> {
    std::env::var_os("CI").is_none().then(|| scratch.join("node-test-sweep-passed"))
}

/// Whether `package`'s tests passed under `key` on this machine already.
fn passed_already(records: Option<&Path>, package: &str, key: &str) -> bool {
    records.is_some_and(|records| std::fs::read_to_string(records.join(package)).is_ok_and(|recorded| recorded == key))
}

fn run_package(binary: &Path, package: &str) {

    let out = Command::new(binary)
        .arg("run-all")
        .output()
        .unwrap_or_else(|e| panic!("run {}: {e}", binary.display()));
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    // Exit code 1 is "a test failed" WITH a report; anything else
    // without parseable JSON is the binary crashing, and the report
    // parse below surfaces it with both streams attached.
    let report: serde_json::Value =
        serde_json::from_str(weft_core::node_test::report_line(&stdout).unwrap_or(""))
            .unwrap_or_else(|e| {
                panic!(
                    "parse '{package}' run-all report (exit {:?}): {e}\nstdout:\n{stdout}\nstderr:\n{stderr}",
                    out.status.code(),
                )
            });
    assert!(
        report["passed"].as_bool() == Some(true),
        "package '{package}' node tests failed:\n{report:#}"
    );
    let ran = report["tests"].as_array().map(Vec::len).unwrap_or(0);
    assert!(ran > 0, "package '{package}' has a tests.rs but ran zero tests");
    eprintln!("package '{package}': {ran} node tests passed");
}

/// A record holds for the key it was written under and no other, and
/// with no record folder (CI) nothing ever counts as passed.
#[test]
fn a_recorded_pass_holds_only_for_its_key() {
    let dir = tempfile::tempdir().expect("temp dir");
    std::fs::write(dir.path().join("slack"), "key-1").unwrap();
    assert!(passed_already(Some(dir.path()), "slack", "key-1"));
    assert!(!passed_already(Some(dir.path()), "slack", "key-2"), "a moved key is a package to run");
    assert!(!passed_already(Some(dir.path()), "web", "key-1"), "a package with no record runs");
    assert!(!passed_already(None, "slack", "key-1"), "with no records kept, every package runs");
}

/// The key moves with the package's own files and with nothing of
/// another package's, and with each of the surroundings.
#[test]
fn a_pass_key_moves_with_what_can_change_the_outcome() {
    let weft_root = weft_catalog::weft_repo_root().expect("weft root");
    let project = tempfile::tempdir().expect("temp dir");
    for package in ["slack", "logic"] {
        crate::rig::copy_dir(
            &weft_catalog::stdlib_root().expect("stdlib root").join(package),
            &project.path().join("nodes").join(package),
        );
    }
    let catalog = || FsCatalog::discover(&project.path().join("nodes")).expect("project catalog");
    let read = || Surroundings::read(&weft_root, project.path());
    let around = read();
    let before = (pass_key(&catalog(), "slack", &around), pass_key(&catalog(), "logic", &around));
    assert_eq!(before.0, pass_key(&catalog(), "slack", &around), "the same files read the same");

    let edited = project.path().join("nodes/slack/find_user/mod.rs");
    let mut source = std::fs::read_to_string(&edited).expect("slack's find_user node");
    source.push_str("\n// edited\n");
    std::fs::write(&edited, source).unwrap();
    assert_ne!(before.0, pass_key(&catalog(), "slack", &around), "an edit to the package moves its key");
    assert_eq!(before.1, pass_key(&catalog(), "logic", &around), "and leaves another package's alone");

    for moved in [
        Surroundings { sweep_code: "other".into(), ..read() },
        Surroundings { compiler: "rustc 0.0.0".into(), ..read() },
        Surroundings { build_env: "RUSTFLAGS=-Copt-level=3".into(), ..read() },
        Surroundings { cargo_config: "[build]\nrustflags = [\"-Copt-level=3\"]".into(), ..read() },
    ] {
        assert_ne!(before.1, pass_key(&catalog(), "logic", &moved));
    }
}

/// The environment a pass is filed under holds what reaches the build
/// or the tests and nothing that changes from one run to the next.
#[test]
fn the_counted_environment_is_flags_the_compiler_and_wefts_own_settings() {
    let vars = [
        ("WEFT_RUN_CAP_SECS", "5"),
        ("RUSTC_WRAPPER", "sccache"),
        ("CARGO_ENCODED_RUSTFLAGS", "-Cdebuginfo=0"),
        ("CARGO_PROFILE_DEV_DEBUG", "0"),
        ("NEXTEST_RUN_ID", "a-new-one-every-run"),
        ("PATH", "/usr/bin"),
        ("CARGO_PKG_NAME", "weft-compiler"),
    ];
    let counted = counted_env(vars.iter().map(|(name, value)| (name.to_string(), value.to_string())));
    assert_eq!(counted, "CARGO_ENCODED_RUSTFLAGS=-Cdebuginfo=0\nCARGO_PROFILE_DEV_DEBUG=0\nRUSTC_WRAPPER=sccache\nWEFT_RUN_CAP_SECS=5");
}

/// A cargo configuration file moves what a pass is filed under wherever
/// cargo would read it from: the build's folder, a folder above it, or
/// cargo's home.
#[test]
fn every_cargo_configuration_file_the_build_reads_is_counted() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (build_root, home) = (dir.path().join("checkout/target/tmp"), dir.path().join("home/.cargo"));
    std::fs::create_dir_all(&build_root).unwrap();
    std::fs::create_dir_all(&home).unwrap();
    let none = cargo_configs(&build_root, &home);
    let mut seen = vec![none.clone()];
    for config in [dir.path().join("checkout/.cargo/config.toml"), build_root.join(".cargo/config"), home.join("config.toml")] {
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        std::fs::write(&config, "[build]\nrustflags = [\"-Ctarget-cpu=native\"]\n").unwrap();
        let now = cargo_configs(&build_root, &home);
        assert!(!seen.contains(&now), "{} is read", config.display());
        seen.push(now);
    }
}

// SYNC: this test's name <-> scripts/run-compiler-tests.sh, scripts/check-change.sh, .github/workflows/ci.yml
#[test]
fn every_stdlib_node_test_passes() {
    let catalog = stdlib();
    let weft_root = weft_catalog::weft_repo_root().expect("weft root");
    // Packages whose nodes declare any `tests.rs`: the catalog's own
    // predicate, so this sweep and `weft test-node` select identically.
    let mut packages: Vec<String> = catalog
        .packages()
        .filter(|pkg| catalog.package_declares_tests(pkg).expect("a tests.rs it can look at"))
        .map(|pkg| pkg.name.clone())
        .collect();
    packages.sort();
    assert!(
        !packages.is_empty(),
        "no stdlib package declares node tests; the sweep should never be vacuous"
    );

    // The emitted crates live in cargo's per-crate integration-test
    // scratch dir, but they build into the workspace's OWN target dir
    // (the scratch dir's parent), so everything the workspace build just
    // compiled with the same features is reused instead of compiled a
    // second time. Only what the packages change is compiled: their own
    // crates and dependencies, the weft crates (this graph turns on fewer
    // of their features than the whole workspace does), and the
    // third-party crates whose features the packages widen.
    let scratch = Path::new(env!("CARGO_TARGET_TMPDIR"));

    // The keys are read before anything is built, and a pass is recorded
    // only if its key reads the same once the tests have run: a file
    // edited while the sweep was going never gets a pass it did not earn.
    let records = pass_records(scratch);
    let around = Surroundings::read(&weft_root, scratch);
    let keys: BTreeMap<String, String> = packages.iter().map(|package| (package.clone(), pass_key(catalog, package, &around))).collect();
    let (skipped, packages): (Vec<String>, Vec<String>) =
        packages.iter().cloned().partition(|package| passed_already(records.as_deref(), package, &keys[package]));
    if !skipped.is_empty() {
        eprintln!(
            "{} package(s) passed already and nothing that can change their tests moved since: {}",
            skipped.len(),
            skipped.join(", ")
        );
    }
    if packages.is_empty() {
        return;
    }
    let dirs = weft_compiler::build::TestBuildDirs {
        crates_root: scratch.join("node-test-sweep"),
        target_dir: scratch.parent().expect("the scratch dir sits in the target dir").to_path_buf(),
    };
    // Every package emitted before any builds, so cargo unifies
    // features across them: the same shape `weft test-node` uses.
    let workspace = weft_compiler::build::prepare_test_workspace(catalog, &packages, &dirs)
        .unwrap_or_else(|e| panic!("prepare the test workspace: {e}"));
    let binaries = weft_compiler::build::build_node_test_binaries(&workspace)
        .unwrap_or_else(|e| panic!("build the node-test binaries: {e}"));
    // Every package's binary runs at once: they share nothing, and one
    // after another the sweep is the slowest test in the workspace.
    std::thread::scope(|scope| {
        for package in &packages {
            let binary = binaries
                .get(package)
                .unwrap_or_else(|| panic!("no binary built for '{package}'"));
            scope.spawn(move || {
                run_package(binary, package);
                // Same as `weft test-node`: the binary is an output, not a
                // cache, and keeping 29 of them left 3.2GB in every dev's
                // target/tmp for nothing. Relinking costs no measurable time.
                weft_compiler::build::drop_built_binary(binary);
            });
        }
    });

    // Every package that ran passed (a failure panicked above).
    let Some(records) = records else { return };
    let after = Surroundings::read(&weft_root, scratch);
    std::fs::create_dir_all(&records).unwrap_or_else(|e| panic!("create {}: {e}", records.display()));
    for package in &packages {
        let key = &keys[package];
        if pass_key(catalog, package, &after) == *key {
            std::fs::write(records.join(package), key).unwrap_or_else(|e| panic!("record the pass of '{package}': {e}"));
        } else {
            eprintln!("package '{package}' changed while its tests ran, so its pass is not recorded");
        }
    }
}
