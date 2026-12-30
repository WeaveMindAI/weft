//! What a worker and the install's database crate share, with no driver.
//!
//! A worker never opens the database: it reaches it through the broker.
//! What both ends must agree on lives here, and the tables and every
//! statement on them live in `weft-task-store`, which no worker links.
//!
//! Modules:
//!   - `kinds`: the task kinds and the typed payload of each.
//!   - `tasks`: a task as its producers and the wire see it.
//!   - `traits`: the task and infra surfaces a worker is handed.
//!   - `runs`: how a cancel reaches the worker driving a run.
//!   - `parked_fires`: an event as it waits in its trigger's queue.
//!   - `worker_door`: a worker's lease and its memory note.
//!   - `pg_signal`: what a waiter hears of rows changing.
//!   - `held_copy`: a process's copy of rows read on every request,
//!     dropped the moment a notification says they changed.
//!   - `stopping`: a copy of a role winding down once it is told to
//!     stop.
//!   - `throttle`: counting what holds a process back.

pub mod held_copy;
pub mod infra;
pub mod infra_command;
pub mod kinds;
pub mod parked_fires;
pub mod pg_signal;
pub mod runs;
pub mod stopping;
pub mod tasks;
pub mod throttle;
pub mod traits;
pub mod wake;
pub mod worker_door;

pub use kinds::{FireSignalPayload, RegisterSignalPayload, RemovalWaitPayload, ResyncPayload, RunNodeTestPayload, StopTaggedPayload, TakeDownWaitPayload, TaskKind, WithdrawSignalPayload};
pub use tasks::{DedupOutcome, NewTask, Task, TaskOutcome, TaskStatus};
pub use traits::{InfraReader, TaskStoreClient};
