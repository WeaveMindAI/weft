//! Infra: what an infra node asks for, checked and resolved the same way
//! for every platform.
//!
//! - `types`: the spec a node's `provision_infra` returns.
//! - `health`: the health rules a spec carries, and the built-in ones.
//! - `resolve`: check a spec and resolve its images, pure, one hash per
//!   unit (what an apply compares to decide what to replace).
//! - `status`: the lifecycle state of one infra node copy.
//! - `install`: which install a process belongs to.
//! - `wire`: what the install's infra endpoints answer (doors, logs).
//! - `handle`: the value an infra node emits so other nodes reach it.
//! - `action`: the action envelope an infra endpoint speaks.
//!
//! The dispatcher never runs infra: it routes lifecycle commands, and the
//! project's supervisor applies them through the platform's `InfraHost`.

pub mod action;
pub mod bake;
mod handle;
pub mod health;
mod install;
pub mod resolve;
pub mod run_gate;
mod status;
pub mod types;
pub mod wire;

pub use handle::{InfraHandle, INFRA_MARKER_KEY};
pub use install::{data_dir, mark_unresolved, ended_file, env_file_values, env_line, secrets_file, write_whole, SECRETS_FILE, Install, Wanted, WantedFrom, E2E_CELL_PREFIX, INSTALL_ENV, INSTALL_LABEL, MAX_INSTALL_NAME};
pub use resolve::{
    public_path, public_url, resolve, resolve_image, unit_image_refs, NodeRef, ResolveError, ResolvedNode,
    ResolvedUnit, VALUES_URL_ENV,
};
pub use status::{InfraNodeStatus, LastRestart, RestartCause};
pub use types::*;

/// A string as a resource-name segment may hold it: lowercase letters and
/// digits, runs of anything else collapsed to one `-`, none at either end.
/// The caller bounds the length.
pub fn name_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut last_dash = false;
    for c in s.chars() {
        let lc = c.to_ascii_lowercase();
        if lc.is_ascii_alphanumeric() {
            out.push(lc);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_segment_keeps_only_what_a_name_may_hold() {
        assert_eq!(name_segment("Foo_Bar-123"), "foo-bar-123");
        assert_eq!(name_segment("a/b/c"), "a-b-c");
        assert_eq!(name_segment("--leading--"), "leading");
        assert_eq!(name_segment("@src:setup.store"), "src-setup-store");
    }
}
