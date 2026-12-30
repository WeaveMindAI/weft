//! Whether the `cargo` this process would compile with is one weft builds
//! with. weft pins one Rust toolchain (`rust-toolchain.toml` at its root),
//! and rustup's `cargo` picks the pin by itself in a folder that carries
//! it. A `cargo` from elsewhere (Homebrew's, a distribution's) does not,
//! and a build with another version fails deep in the compile, or leaves
//! a cache laid out in a way weft cannot read. So the question is asked
//! by name: once when a local install's runtime starts (a warning, since
//! a project on the standard worker never compiles), and before each
//! build (a refusal).

use std::path::Path;
use std::process::Stdio;

/// weft's toolchain pin, as this program was built with it.
const PIN_FILE: &str = include_str!("../../../rust-toolchain.toml");

/// The file name rustup reads the pin from.
pub const PIN_FILE_NAME: &str = "rust-toolchain.toml";

/// The channel the pin names (`1.101.0`, or `nightly-2026-12-01`).
pub fn pinned_channel() -> &'static str {
    channel_of(PIN_FILE).expect("weft's rust-toolchain.toml names a channel")
}

/// The channel a build in `dir` compiles with: the pin rustup finds
/// there, in `dir` or a folder above it. A build folder carries the pin
/// of the weft it was made from, which is the one `cargo` answers for,
/// whatever this program was built with. With no pin on the way up,
/// this program's own.
pub fn channel_for(dir: &Path) -> String {
    dir.ancestors()
        .find_map(|folder| std::fs::read_to_string(folder.join(PIN_FILE_NAME)).ok())
        .and_then(|pin| channel_of(&pin).map(str::to_string))
        .unwrap_or_else(|| pinned_channel().to_string())
}

fn channel_of(pin: &str) -> Option<&str> {
    pin.lines()
        .filter_map(|line| line.trim().strip_prefix("channel"))
        .find_map(|rest| rest.trim_start().strip_prefix('=')?.trim().strip_prefix('"')?.split('"').next())
}

/// What asking `cargo --version` gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CargoAnswer {
    /// No `cargo` on the `PATH`.
    Missing,
    /// What it printed (`cargo 1.101.0 (abc 2026-11-20)`).
    Said(String),
    /// It ran and failed; what it wrote.
    Failed(String),
}

/// What [`CargoAnswer`] means for a build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cargo {
    /// The pinned one.
    Ready,
    /// rustup's, with the pinned toolchain not downloaded yet: the first
    /// build downloads it.
    Downloads,
    Missing,
    /// Another version, so not rustup's.
    Other { found: String },
    Failed { said: String },
}

/// Read `answer` against the pinned `channel`. Only a plain version pin
/// (`1.101.0`) is compared: a nightly's `cargo --version` names a commit
/// date, never the channel.
pub fn judge(channel: &str, answer: &CargoAnswer) -> Cargo {
    match answer {
        CargoAnswer::Missing => Cargo::Missing,
        CargoAnswer::Failed(said) if said.contains("is not installed") => Cargo::Downloads,
        CargoAnswer::Failed(said) => Cargo::Failed { said: said.trim().to_string() },
        CargoAnswer::Said(said) => {
            let plain = channel.split('.').count() == 3 && channel.split('.').all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit()));
            let version = said.split_whitespace().nth(1).unwrap_or_default();
            if !plain || version == channel {
                Cargo::Ready
            } else {
                Cargo::Other { found: said.trim().to_string() }
            }
        }
    }
}

impl Cargo {
    /// What is wrong and what to do about it, when a build pinned to
    /// `channel` cannot use this `cargo`; `None` when it can.
    pub fn problem(&self, channel: &str) -> Option<String> {
        match self {
            Cargo::Ready | Cargo::Downloads => None,
            Cargo::Missing => Some(
                "`cargo` is not on the PATH weft's runtime has, and a local install compiles on this machine every project \
                 with nodes of its own or an edited standard node (a project on the standard worker runs without it). \
                 Install Rust with rustup (https://rustup.rs), which picks the toolchain weft pins, then run `./setup.sh` \
                 again so the runtime gets the new PATH"
                    .to_string(),
            ),
            Cargo::Other { found } => Some(format!(
                "the `cargo` on the PATH weft's runtime has is `{found}`, and weft builds with Rust {channel}. rustup's \
                 cargo picks {channel} by itself; this one is not rustup's (Homebrew's or a distribution's is the usual \
                 one), so it would compile with a version weft was not built for. Put rustup's (https://rustup.rs, \
                 `~/.cargo/bin`) first on your PATH, then run `./setup.sh` again so the runtime gets that PATH"
            )),
            Cargo::Failed { said } => Some(format!(
                "`cargo --version` fails on the PATH weft's runtime has: {said}. weft builds with Rust {channel} through \
                 rustup (https://rustup.rs); once `cargo --version` works in your shell, run `./setup.sh` again so the \
                 runtime gets that PATH"
            )),
        }
    }
}

/// Ask the `cargo` on this process's `PATH` for its version, from `dir`
/// (which carries the pin, so rustup's answers for the pinned toolchain).
/// Asking downloads nothing: rustup says a pinned toolchain it does not
/// have is not installed, and the build's own first step downloads it,
/// with what rustup prints in the build's log.
pub async fn ask(dir: &Path) -> CargoAnswer {
    let mut command = tokio::process::Command::new("cargo");
    command.arg("--version").current_dir(dir).stdin(Stdio::null()).kill_on_drop(true).env("RUSTUP_AUTO_INSTALL", "0");
    match command.output().await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => CargoAnswer::Missing,
        Err(e) => CargoAnswer::Failed(e.to_string()),
        Ok(out) if out.status.success() => CargoAnswer::Said(String::from_utf8_lossy(&out.stdout).trim().to_string()),
        Ok(out) => CargoAnswer::Failed(String::from_utf8_lossy(&out.stderr).trim().to_string()),
    }
}

/// The check a local install's runtime makes once as it starts: what a
/// build would find, said in its log by name, without downloading
/// anything. `scratch` is a folder of the install's the pin is written to.
pub async fn at_start(scratch: &Path) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(scratch).await.map_err(|e| anyhow::anyhow!("create {}: {e}", scratch.display()))?;
    let pin = scratch.join(PIN_FILE_NAME);
    tokio::fs::write(&pin, PIN_FILE).await.map_err(|e| anyhow::anyhow!("write {}: {e}", pin.display()))?;
    match judge(pinned_channel(), &ask(scratch).await).problem(pinned_channel()) {
        Some(problem) => tracing::warn!(target: "weft_platform_local::toolchain_check", "{problem}"),
        None => tracing::debug!(target: "weft_platform_local::toolchain_check", channel = pinned_channel(), "cargo is ready for builds"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pin_names_its_channel() {
        assert_eq!(channel_of("# a note\n[toolchain]\nchannel = \"1.101.0\"\nprofile = \"minimal\"\n"), Some("1.101.0"));
        assert_eq!(channel_of("[toolchain]\nchannel=\"nightly-2026-12-01\"\n"), Some("nightly-2026-12-01"));
        assert!(!pinned_channel().is_empty());
    }

    /// The pinned cargo is ready; another version, a missing one and one
    /// that fails are each named with what to do; a pinned toolchain
    /// rustup has not downloaded yet is no problem.
    #[test]
    fn each_cargo_is_told_apart_by_name() {
        let said = |text: &str| CargoAnswer::Said(text.to_string());
        assert_eq!(judge("1.101.0", &said("cargo 1.101.0 (abc 2026-11-20)")), Cargo::Ready);
        assert_eq!(judge("1.101.0", &said("cargo 1.99.1 (Homebrew)")), Cargo::Other { found: "cargo 1.99.1 (Homebrew)".into() });
        assert_eq!(judge("nightly-2026-12-01", &said("cargo 1.103.0-nightly (abc 2026-11-30)")), Cargo::Ready, "a nightly names no channel");
        assert_eq!(judge("1.101.0", &CargoAnswer::Missing), Cargo::Missing);
        let absent = CargoAnswer::Failed("error: toolchain '1.101.0-x86_64-unknown-linux-gnu' is not installed".into());
        assert_eq!(judge("1.101.0", &absent), Cargo::Downloads);
        assert_eq!(judge("1.101.0", &CargoAnswer::Failed("boom\n".into())), Cargo::Failed { said: "boom".into() });

        assert_eq!(Cargo::Ready.problem("1.101.0"), None);
        assert_eq!(Cargo::Downloads.problem("1.101.0"), None);
        let other = Cargo::Other { found: "cargo 1.99.1 (Homebrew)".into() }.problem("1.101.0").unwrap();
        assert!(other.contains("cargo 1.99.1 (Homebrew)") && other.contains("1.101.0") && other.contains("rustup") && other.contains("./setup.sh"), "{other}");
        let missing = Cargo::Missing.problem("1.101.0").unwrap();
        assert!(missing.contains("not on the PATH") && missing.contains("rustup") && missing.contains("./setup.sh"), "{missing}");
        assert!(Cargo::Failed { said: "boom".into() }.problem("1.101.0").unwrap().contains("boom"));
    }

    /// A build is judged against the pin of its own folder, in it or
    /// above it, which is the one `cargo` answers for there; a folder
    /// with none on the way up falls to this program's.
    #[test]
    fn a_build_folder_is_judged_by_its_own_pin() {
        let dir = tempfile::tempdir().unwrap();
        let build = dir.path().join("build/crate");
        std::fs::create_dir_all(&build).unwrap();
        std::fs::write(dir.path().join("build").join(PIN_FILE_NAME), "[toolchain]\nchannel = \"1.50.0\"\n").unwrap();
        assert_eq!(channel_for(&build), "1.50.0");
        let said = CargoAnswer::Said("cargo 1.50.0 (abc 2021-01-01)".into());
        assert_eq!(judge(&channel_for(&build), &said), Cargo::Ready, "the folder's pin, not this program's");
    }
}
