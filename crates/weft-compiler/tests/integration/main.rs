//! Every integration test of this crate, in one binary: each module was
//! once a test file of its own, and one binary links the dependency tree
//! once instead of once per file.
//!
//! `scripts/run-compiler-tests.sh` (CI and `scripts/check-change.sh`) runs
//! them all as threads of one process, so the standard library's catalog is
//! read once for them all (`rig::stdlib`). A test here therefore changes
//! nothing the process shares: no environment variable, no current folder,
//! no process-wide registry.

mod access_types;
mod broken_parts;
mod computer_includes;
mod enrich_tests;
mod file_contents;
mod fires_with;
mod gated_fire;
mod highlighting_vocabulary;
mod include_cuts;
mod install_rules;
mod none_of_lists;
mod loop_cuts;
mod metadata_ports;
mod infra_image_enum;
mod node_test_sweep;
mod parser_multiline_object;
mod parser_tests;
mod passthrough_include;
mod per_instance;
mod rechecks;
mod rig;
mod start_feeders;
mod test_crate_emit;
mod type_rules_tests;
mod validate_tests;
mod worker_closure;
mod worker_isolation;
