//! What cargo really writes into a build folder is what weft's cleanups
//! read. Each cleanup is tested beside its code against folders made by
//! hand; here the cargo this workspace pins builds a tiny workspace, so a
//! cargo that lays its build folder out differently fails these tests
//! before it fails a worker build.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use weft_platform_local::cargo_cache;

/// A workspace of three crates with no outside dependency: `dep-tiny`,
/// `weft-tiny` (it has a build script, and is built against `dep-tiny`),
/// and the program `tiny-prog`, built against both.
struct Tiny {
    dir: tempfile::TempDir,
}

impl Tiny {
    fn new() -> Self {
        let tiny = Self { dir: tempfile::tempdir().unwrap() };
        tiny.write("Cargo.toml", "[workspace]\nmembers = [\"dep-tiny\", \"weft-tiny\", \"tiny-prog\"]\nresolver = \"2\"\n");
        tiny.version("0.1.0");
        tiny.write("dep-tiny/src/lib.rs", "pub fn one() -> u32 { 1 }\n");
        tiny.write(
            "weft-tiny/Cargo.toml",
            "[package]\nname = \"weft-tiny\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[dependencies]\ndep-tiny = { path = \"../dep-tiny\" }\n",
        );
        tiny.write("weft-tiny/build.rs", "fn main() { println!(\"cargo:rerun-if-changed=build.rs\"); }\n");
        tiny.write("weft-tiny/src/lib.rs", "pub fn two() -> u32 { dep_tiny::one() + 1 }\n");
        tiny.write(
            "tiny-prog/Cargo.toml",
            "[package]\nname = \"tiny-prog\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[dependencies]\ndep-tiny = { path = \"../dep-tiny\" }\nweft-tiny = { path = \"../weft-tiny\" }\n",
        );
        tiny.write("tiny-prog/src/main.rs", "fn main() { assert_eq!(dep_tiny::one() + weft_tiny::two(), 3); }\n");
        tiny
    }

    fn write(&self, rel: &str, text: &str) {
        let path = self.dir.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    /// Give `dep-tiny` the version `version`. Cargo compiles a new version
    /// of it, and everything built against it, under new names, and
    /// leaves the old ones beside them.
    fn version(&self, version: &str) {
        self.write("dep-tiny/Cargo.toml", &format!("[package]\nname = \"dep-tiny\"\nversion = \"{version}\"\nedition = \"2021\"\n"));
    }

    fn target(&self) -> PathBuf {
        self.dir.path().join("target")
    }

    fn release(&self) -> PathBuf {
        self.target().join("release")
    }

    /// Build it into `target` with the cargo that runs this test, and give
    /// the messages it wrote.
    fn build_in(&self, target: &Path) -> Vec<u8> {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let out = std::process::Command::new(cargo)
            .args(["build", "--release", "--offline", "--message-format=json-render-diagnostics", "--target-dir"])
            .arg(target)
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        out.stdout
    }

    fn build(&self) -> Vec<u8> {
        self.build_in(&self.target())
    }

    /// Two builds, the second of a newer `dep-tiny`, so the folder holds
    /// two generations of what changed. The second build's messages.
    fn built_twice(&self) -> Vec<u8> {
        self.build();
        self.version("0.2.0");
        self.build()
    }
}

fn messages(bytes: &[u8]) -> Vec<serde_json::Value> {
    bytes.split(|b| *b == b'\n').filter_map(|line| serde_json::from_slice(line).ok()).collect()
}

/// Whether the build that wrote `bytes` compiled nothing.
fn compiled_nothing(bytes: &[u8]) -> bool {
    let artifacts: Vec<_> = messages(bytes).into_iter().filter(|m| m["reason"] == "compiler-artifact").collect();
    !artifacts.is_empty() && artifacts.iter().all(|m| m["fresh"] == true)
}

/// The program the build that wrote `bytes` linked.
fn program(bytes: &[u8]) -> PathBuf {
    messages(bytes).iter().filter_map(|m| m["executable"].as_str().map(PathBuf::from)).next_back().expect("the build linked a program")
}

/// The hash of every unit folder in `release` (`build/<package>/<hash>/`).
fn units(release: &Path) -> BTreeSet<String> {
    let names = |dir: PathBuf| std::fs::read_dir(dir).into_iter().flatten().flatten().filter(|entry| entry.path().is_dir());
    names(release.join("build")).flat_map(|package| names(package.path())).map(|unit| unit.file_name().to_string_lossy().into_owned()).collect()
}

/// Every file under `dir`.
fn files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        if entry.path().is_dir() {
            files(&entry.path(), found);
        } else {
            found.push(entry.path());
        }
    }
}

/// A compile lane's sweep: the units read off the build's messages are
/// the ones cargo needs, so keeping only them drops the older generation
/// and the next build compiles nothing.
#[test]
fn a_cache_kept_to_what_its_build_used_compiles_nothing_again() {
    let tiny = Tiny::new();
    let second = tiny.built_twice();
    let release = tiny.release();
    let used = cargo_cache::used_units(&second, &release).unwrap();
    let swept = cargo_cache::keep_used(&release, &used).unwrap();
    assert!(swept.units >= 3, "the older dep-tiny, weft-tiny and tiny-prog go: {swept:?}");
    assert_eq!(units(&release), used, "what is left is what the build reported");
    assert!(compiled_nothing(&tiny.build()));
}

/// A checkout's trim: the fingerprints cargo wrote say which units are
/// the newest of their kind, and the next build compiles nothing.
#[test]
fn a_target_trimmed_to_the_newest_of_each_piece_compiles_nothing_again() {
    let tiny = Tiny::new();
    let second = tiny.built_twice();
    let release = tiny.release();
    let before = units(&release);
    let swept = cargo_cache::drop_superseded(&tiny.target()).unwrap();
    assert!(swept.units >= 3, "the older dep-tiny, weft-tiny and tiny-prog go: {swept:?}");
    let after = units(&release);
    assert_eq!(before.len() - after.len(), swept.units);
    assert!(cargo_cache::used_units(&second, &release).unwrap().is_subset(&after), "nothing the last build used went");
    assert!(compiled_nothing(&tiny.build()));
}

/// An image build's sweep (the script) leaves what the lane's sweep
/// leaves, and the next build compiles nothing.
#[test]
fn the_sweep_script_keeps_what_its_build_used() {
    let tiny = Tiny::new();
    let second = tiny.built_twice();
    let release = tiny.release();
    let script = tiny.dir.path().join("sweep.sh");
    std::fs::write(&script, weft_compiler::worker_image::CACHE_GC_SCRIPT).unwrap();
    let written = tiny.dir.path().join("messages.json");
    std::fs::write(&written, &second).unwrap();
    let before = units(&release);
    let out = std::process::Command::new("sh").arg(&script).arg("this-build").arg(&release).arg(&written).output().unwrap();
    assert!(out.status.success() && out.stderr.is_empty(), "{}", String::from_utf8_lossy(&out.stderr));
    let after = units(&release);
    assert!(after.len() < before.len(), "the older generation goes");
    assert_eq!(after, cargo_cache::used_units(&second, &release).unwrap());
    assert!(compiled_nothing(&tiny.build()));
}

/// Dropping a built binary removes both of its names, so its bytes are
/// freed, and the next build links it again.
#[test]
fn a_dropped_binary_leaves_no_copy_and_is_linked_again() {
    let tiny = Tiny::new();
    let binary = program(&tiny.build());
    let size = std::fs::metadata(&binary).unwrap().len();
    weft_compiler::build::drop_built_binary(&binary);
    let mut left = Vec::new();
    files(&tiny.release(), &mut left);
    let copies: Vec<_> = left.iter().filter(|file| std::fs::metadata(file).is_ok_and(|m| m.len() == size)).collect();
    assert!(copies.is_empty(), "{copies:?}");
    let again = program(&tiny.build());
    assert_eq!(again, binary);
    assert!(std::process::Command::new(&again).status().unwrap().success());
}

/// The builder base's split puts weft's own packages in one half and
/// every other in the other, and a build from the two halves put back
/// together compiles nothing.
#[test]
fn the_builder_base_split_keeps_every_unit_fresh() {
    let tiny = Tiny::new();
    tiny.build();
    let out = tiny.dir.path().join("out");
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/docker/worker-builder-base-split.sh");
    let split = std::process::Command::new("sh").arg(script).arg(tiny.target()).arg(&out).output().unwrap();
    assert!(split.status.success(), "{}", String::from_utf8_lossy(&split.stderr));
    let packages = |half: &str| -> BTreeSet<String> {
        std::fs::read_dir(out.join(half).join("release/build")).unwrap().flatten().map(|entry| entry.file_name().to_string_lossy().into_owned()).collect()
    };
    assert_eq!(packages("weft"), ["weft-tiny".to_string()].into());
    assert_eq!(packages("vendor"), ["dep-tiny".to_string(), "tiny-prog".to_string()].into());

    // The image copies the dependencies' half, then weft's, into one folder.
    let together = tiny.dir.path().join("together");
    std::fs::create_dir_all(&together).unwrap();
    for half in ["vendor", "weft"] {
        let copied = std::process::Command::new("cp").arg("-a").arg(out.join(half).join(".")).arg(&together).status().unwrap();
        assert!(copied.success());
    }
    assert!(compiled_nothing(&tiny.build_in(&together)));
}
