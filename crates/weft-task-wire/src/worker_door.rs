//! What a worker and the store agree on about its lease: how long it
//! holds, until when a tick keeps it, and the memory note a worker leaves
//! on it. The `worker_lease` table is `weft_task_store::worker_door`.

/// How long a worker's lease (`worker_lease`) holds without a tick, at
/// this install's pace: a few missed ticks, so a busy second never reads
/// as a dead worker. A run its lapsed lease owned is lost.
pub const WORKER_LEASE_SECS: i64 = 15;

/// Until when (unix seconds) a tick at `now` keeps a worker's lease: one
/// lease length (`lease_secs`, [`WORKER_LEASE_SECS`] at this install's
/// pace), or, for the last tick of a worker whose runs only wait on
/// something outside them, until `vouch_until` (the earliest moment one of
/// those waits gives up, and a lease length). A vouch is held to the
/// longest a wait can hold (`weft_core::run_settings::MAX_HOLD_SECS`), and
/// one shorter than a lease length changes nothing.
pub fn lease_until(now: i64, lease_secs: i64, vouch_until: Option<i64>) -> i64 {
    let renewed = now.saturating_add(lease_secs);
    let longest = renewed.saturating_add(i64::from(weft_core::run_settings::MAX_HOLD_SECS));
    vouch_until.map_or(renewed, |vouch| vouch.clamp(renewed, longest))
}

/// A worker's memory note: its memory is nearly full (`weft_engine::busy`),
/// since the reading it crossed the line at. Kept on its own lease row
/// while it lasts and taken off once the memory has room again: every
/// tick that writes the row carries it (`weft_door_tick`), and a crossing
/// tells it at once to a row already there
/// (`weft_task_store::worker_door::keep_memory_state`). So a
/// note on a worker that went away says it went away full: the lost-run
/// sweep copies it onto each run it takes from that worker
/// (`run.lost_memory_full_at`), and the worker that claims the run reads
/// it with its claim (`weft_journal::record::Claimed`) and says the worker
/// ran out of memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryNote {
    /// How many bytes it used, and of how many, when it crossed.
    pub used_bytes: u64,
    pub limit_bytes: u64,
    /// When it crossed (unix seconds, on the worker's own clock).
    pub at_unix: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A tick keeps the lease one length; a vouch keeps it until then, held
    /// to the longest a wait can hold, and never shorter than a tick.
    #[test]
    fn a_vouch_keeps_the_lease_until_then_within_the_longest_hold() {
        let longest = i64::from(weft_core::run_settings::MAX_HOLD_SECS);
        assert_eq!(lease_until(1_000, 15, None), 1_015);
        assert_eq!(lease_until(1_000, 15, Some(5_000)), 5_000);
        assert_eq!(lease_until(1_000, 15, Some(1_001)), 1_015, "a vouch shorter than a lease changes nothing");
        assert_eq!(lease_until(1_000, 15, Some(i64::MAX)), 1_015 + longest, "held to the longest hold");
    }
}
