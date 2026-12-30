//! Every integration test of this crate, in one binary: each module was
//! once a test file of its own, and one binary links the dependency tree
//! once instead of once per file. nextest still runs each test in its own
//! process.

mod carry;
mod folder_watch;
mod provider_events;
mod sse_subscribe;
mod stream_listen;
mod stream_place;
mod wakes;
