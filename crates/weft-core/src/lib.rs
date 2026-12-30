// First, so every module below can use the macros it exports.
mod wire_enum;

// Runtime modules: the run context, buses, storage streaming, caller
// connections, cancellation, timer signals, and signed routing tokens. Pull
// tokio/futures/bytes (no wasm32 support), so they are gated behind the
// `runtime` feature (default on). The browser WASM parse build turns `runtime`
// off and compiles only the pure type layer below.
#[cfg(feature = "runtime")]
pub mod bus;
#[cfg(feature = "runtime")]
pub mod caller;
pub mod checkout;
#[cfg(feature = "runtime")]
pub mod content_cache;
pub mod access;
pub mod activation;
pub mod arrival;
pub mod builds;
#[cfg(feature = "runtime")]
pub mod caller_token;
pub mod door_fire;
pub mod casing;
pub mod comma_list;
// What a program carries for the text of a file it names: a marker
// naming the stored content, put back by the worker that reads it.
pub mod content;
#[cfg(feature = "runtime")]
pub mod cancellation;
#[cfg(feature = "runtime")]
pub mod deadline;
#[cfg(feature = "runtime")]
pub mod context;
pub mod deactivation;
pub mod deref;
pub mod error;
#[cfg(feature = "runtime")]
pub mod file_lock;
pub mod frames;
pub mod frontend;
#[cfg(feature = "runtime")]
pub mod generator;
#[cfg(feature = "runtime")]
pub mod images;
#[cfg(feature = "runtime")]
pub mod in_flight;
#[cfg(feature = "runtime")]
pub mod shared;
pub mod infra;
pub mod install;
pub mod instance;
pub mod instance_door;
pub mod live;
pub mod hosts;
#[cfg(feature = "runtime")]
pub mod live_event;
pub mod maintenance;
pub mod migrate;
pub mod needs;
pub mod picks;
pub mod ports;
#[cfg(feature = "runtime")]
pub mod liveness;
#[cfg(feature = "runtime")]
pub mod net;
pub mod node;
#[cfg(feature = "runtime")]
pub mod node_test;
#[cfg(feature = "runtime")]
pub mod outside;
pub mod primitive;
pub mod program;
pub mod project;
pub mod projects;
pub mod pulse;
pub mod record_ref;
pub mod retry;
pub mod route;
pub mod rules;
pub mod run;
pub mod run_flags;
pub mod run_id;
pub mod run_settings;
pub mod run_spec;
pub mod secret;
#[cfg(feature = "runtime")]
pub mod seeding;
// The predicate submodule is wire-pure and always available (the
// `SignalSpec` wire type in `primitive` carries `Vec<Predicate>`); the
// rest of the module (kind registry, typed kinds) is runtime-only and
// gated inside the module.
pub mod signal;
// Signal-token values and their at-rest hash: minted by the dispatcher
// (`weft token mint`) and the broker (a program's instance token).
pub mod signal_token;
// The sealing key's variable and the one check of a value given for it.
#[cfg(feature = "runtime")]
pub mod sealing_key;
#[cfg(feature = "runtime")]
pub mod signed_token;
// Mostly pure (key grammar, wire types, marker builders: the compiler needs
// them, so the WASM parse build compiles them too); only its byte-stream
// aliases are runtime-gated, inside the module.
pub mod storage;
// What every channel's messages look like once written down: the one
// recording policy (mode and window), the one trim rule, and the one
// meaning of "ephemeral" a bus and a live caller conversation both answer
// to. The policy is pure (the language gives nodes its settings); what
// records a payload is runtime-gated inside the module.
pub mod stream_journal;
// The steps that carry a stored JSON document from an older weft's shape
// to today's.
pub mod stored;
pub mod tag;
pub mod take_down;
pub mod task;
pub mod time_scale;
pub mod versions;
pub mod working_copy;
pub mod workers;
pub mod weft_type;
#[cfg(feature = "runtime")]
pub mod wire_shape;

// Hosts the `stress_test!` macro (`#[macro_export]`). The macro is
// available to every workspace crate's tests; its expansion uses
// `futures::FutureExt::catch_unwind`, so consuming crates need
// `futures` as a dev-dependency. The module itself compiles
// unconditionally so the macro export is visible to downstream
// crates (a `#[cfg(test)]` gate here would only export the macro
// when weft-core's own tests build, which would defeat the purpose).
mod test_support;

/// Truncate a user-supplied string to at most `max_bytes` bytes,
/// walking back to a UTF-8 char boundary (a raw byte slice would
/// panic mid-character), and append a "[truncated, original N bytes]"
/// suffix. Each caller picks the cap its own channel needs (Postgres
/// NOTIFY producers, error previews, log fields); the shared helper
/// exists so no call site re-grows the boundary-panic bug.
pub fn truncate_user_string(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... [truncated, original {} bytes]", &s[..end], s.len())
}

/// True if `s` is a plain Rust identifier (`[A-Za-z_][A-Za-z0-9_]*`).
/// Every name codegen interpolates into generated Rust source (a
/// node's `node_type`, a shared file's module stem) must pass this,
/// so a bad name fails at discovery/emit with the offending file
/// named instead of surfacing as a confusing rustc error deep inside
/// generated code. Also the grammar of every bare name the language
/// admits (ports, entry keys, connection segments), via the
/// compiler's `is_bare_ident` re-export. Lives in the pure type layer
/// so the parse-only build (which carries no catalog crate) has it too.
/// SYNC: bare-ident grammar <->
///       packages/weft-graph/src/webview/lib/utils/port-specs.ts (isValidFieldKey)
pub fn is_rust_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// True if `s` can name a Rust module as written: a plain identifier
/// ([`is_rust_identifier`]) that is neither a keyword (strict, reserved,
/// or one a later edition takes) nor `_`. Codegen writes a module per
/// node (its type in snake_case: `Loop` is `loop`) and per shared file
/// of a package, so the catalog refuses a package holding a name that
/// fails this.
pub fn is_rust_module_name(s: &str) -> bool {
    const KEYWORDS: &[&str] = &[
        "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn", "for", "if", "impl",
        "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return", "self", "static", "struct",
        "super", "Self", "trait", "true", "type", "unsafe", "use", "where", "while", "async", "await", "dyn", "abstract",
        "become", "box", "do", "final", "macro", "override", "priv", "typeof", "unsized", "virtual", "yield", "try",
        "gen",
    ];
    is_rust_identifier(s) && s != "_" && !KEYWORDS.contains(&s)
}

// Re-export `inventory` so the `register_signal_kind!` macro
// expanded in third-party crates (or other workspace crates) can
// reach the same crate version without adding a direct dep.
pub use async_trait;
pub use inventory;

// Re-export `serde_json` so code the `NodeManifest` derive GENERATES
// into node crates (the typed-inputs struct: structural inputs fall
// back to `Value`) reaches the same crate version without every node
// package declaring the dep.
pub use serde_json;

// Re-export `reqwest_middleware` so node code can NAME the client type
// `ctx.client` / `OpenedConnection::client` hand back (e.g. a helper fn
// taking `&weft::reqwest_middleware::ClientWithMiddleware`) without
// every node package declaring the dep.
#[cfg(feature = "runtime")]
pub use reqwest_middleware;

// Same reason for `reqwest` itself: a helper taking the RESPONSE type
// (`weft::reqwest::Response`) must be nameable without every node
// package declaring the dep.
#[cfg(feature = "runtime")]
pub use reqwest;

#[cfg(feature = "runtime")]
pub use bus::{
    BusCursor, BusEntry, BusEntryKind, BusHandle, BusInner, BusLookupError, BusOptions,
    BusRegistry, RegisterError, SendError,
};
#[cfg(feature = "runtime")]
pub use liveness::{
    FiringLocation, WaitId, WaitLiveness, WaitSource,
};
#[cfg(feature = "runtime")]
pub use generator::{Generator, StreamEnd, TryNext};
#[cfg(feature = "runtime")]
pub use cancellation::CancellationFlag;
#[cfg(feature = "runtime")]
pub use context::{
    ContextHandle, EndpointHandle, EndpointMethod, Kept, PausePoint, RunContext, Phase, ValueBag,
    StorageHandle,
};
pub use access::spec::{AccessSpec, AppRegistration};
pub use access::{Access, CredentialOwner};
pub use comma_list::comma_list;
pub use error::{node_error, NodeErrExt, WeftError, WeftResult};
pub use infra::{
    Container, ContainerPort, Endpoint, EndpointTarget, EnvEntry, Expose, Gpu, Image,
    InfraHandle, InfraProvisionContext, InfraSpec, Limits, MachineShape, Mount, Probe, ProbeKind, Protocol,
    ProvisionContextError, StopBehavior, Unit, UnitHealth, Volume, VolumeKind,
};
pub use frames::{Frame, LoopFrames};
pub use node::{
    Condition, InputSpec, MetadataCatalog, PortSpec, PortsFromConfig, PortTemplate,
    NodeFeatures, NodeManifest, NodeMetadata, NodeOutput, OutputSpec, RuleDiagnostic, RuleSeverity,
    Widget,
    ValidationLevel, ValidationRule,
};
// The `NodeManifest` DERIVE (same name as the trait, macro namespace):
// `#[derive(NodeManifest)]` on a node struct embeds the metadata.json
// sitting next to the node's source file.
pub use weft_node_derive::NodeManifest;
// The runtime node interface (`Node` + the runtime `NodeCatalog`) is gated:
// the parse/validate path uses only `MetadataCatalog` above.
#[cfg(feature = "runtime")]
pub use node::{Node, NodeCatalog};
#[cfg(feature = "runtime")]
pub use node_test::{
    fixture_spec, fixture_spec_like, with_cleanup, Answer, EndpointCall, FakeRig, LiveRig, NodeTest,
    NodeTestInfo, RigOutcome, Route, SentRequest, TestTier,
};
#[cfg(feature = "runtime")]
pub use primitive::RunSnapshot;
pub use primitive::{
    KickedNode, RecordedWait, SignalAuth, SignalRouting, SignalSpec,
    SignalSurface, SuspensionInfo,
};
pub use project::{
    has_infra, Edge, ProgramIndex, GroupBoundary, GroupBoundaryRole, GroupDefinition, GroupKind,
    InputDefinition, NodeDefinition, PortDefinition, Position, ProjectDefinition,
};
pub use pulse::Pulse;
pub use take_down::{Door, Held, ReleaseHeld, Running, TakeDown, TakeDownChoice};
pub use run::CancelCause;
pub use tag::StopSelf;
#[cfg(feature = "runtime")]
pub use storage::{ByteRange, ByteStream, KeepTtl, StorageScope, StoredFileMeta, StoredFile};
pub use weft_type::{WeftPrimitive, WeftType};

/// The identity of ONE run. A run IS a run: every
/// run is minted exactly one run at `RunStarted`, every
/// journal event / pulse / node firing carries it, and when the
/// run terminates the run is spent forever (a re-run is a new
/// run with a NEW run). So "per run" always means "per
/// run", never "per project" or "per anything reused across
/// runs". At most one worker drives a given run at a time (the
/// one-worker-per-run invariant keeps that run's journal a single
/// coherent stream); there is nothing to retry "across runs".
pub type RunId = uuid::Uuid;

/// A new run's id. Time-ordered (UUIDv7), so a run born now lands at the
/// right edge of every index keyed by it instead of on a random page; every
/// birth of a new run mints it here. A fire's run is the exception: its id
/// comes from the fire's (`door_fire::run_of_fire`), so an event sent twice
/// is born once.
/// Every bit after the millisecond is random (no counter shared by the
/// ids of one millisecond), which is what lets the short form
/// ([`run_id::short`]) tell apart runs born together.
pub fn new_run_id() -> RunId {
    uuid::Uuid::new_v7(uuid::Timestamp::now(uuid::NoContext))
}

#[cfg(test)]
mod helper_tests {
    use super::*;

    #[test]
    fn rust_identifier_check() {
        for ok in ["Text", "SlackSendMessage", "_hidden", "a1", "A_b_2"] {
            assert!(is_rust_identifier(ok), "{ok} should pass");
        }
        for bad in ["", "1abc", "my-node", "my.node", "with space", "émoji", "a\"b"] {
            assert!(!is_rust_identifier(bad), "{bad} should fail");
        }
    }

    #[test]
    fn rust_module_name_check() {
        for ok in ["text", "run_command", "_hidden", "looped", "types"] {
            assert!(is_rust_module_name(ok), "{ok} should pass");
        }
        for bad in ["loop", "type", "self", "Self", "match", "gen", "_", "my-node", ""] {
            assert!(!is_rust_module_name(bad), "{bad} should fail");
        }
    }

    #[test]
    fn truncate_user_string_short_passes_through() {
        assert_eq!(truncate_user_string("abc", 10), "abc");
    }

    #[test]
    fn truncate_user_string_walks_back_to_char_boundary() {
        // "é" is 2 bytes; cap at 3 lands mid-character and must walk
        // back instead of panicking.
        let s = "aéé";
        let out = truncate_user_string(s, 3);
        assert!(out.starts_with("aé"), "boundary-safe prefix: {out}");
        assert!(out.contains("[truncated, original 5 bytes]"), "suffix names size: {out}");
    }

}
