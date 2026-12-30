//! What every process weft starts stands on: the time, who it is, and
//! what it was told when it started.
//!
//! A worker links this crate, and so does every role. It holds nothing
//! only a role runs: the platform traits (how workers, images and infra
//! are run) are `weft-platform-traits`, which no worker links.

pub mod ask;
pub mod clock;
pub mod identity;
pub mod metadata;
pub mod role;
pub mod worker;

pub use clock::{Clock, FakeClock, SystemClock};
pub use identity::{CallerIdentity, FixedToken, IdentityRefused, IdentityTokens, Principal, ProcessIdentity};
pub use metadata::MetadataTokens;
pub use role::CoreRole;
pub use worker::{worker_auth_key, worker_auth_value, WORKER_ANSWER_HEADER, WORKER_AUTH_HEADER, WORKER_PORT_TAKEN_EXIT, WORKER_PORT_TAKEN_LINE};
