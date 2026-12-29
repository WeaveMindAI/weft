//! A run's costs as rows of their own (`run_cost`): one per `CostReported`
//! its record holds, written by whoever writes the record, in the same
//! statement or transaction (`weft_journal_store::record`), so `ctx.costs()` is one
//! query (`weft_journal_store::costs::list`) and never a read of any record. A run's costs go with
//! the run (`weft_dispatcher`'s `erase_run_ids`).

use serde::{Deserialize, Serialize};
use weft_core::CredentialOwner;

use crate::events::RunEvent;

/// One cost a write of a run's record reports, as its row keeps it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cost {
    /// The cost's identity: a write sent again lands it once.
    pub cost_id: String,
    /// Its place among the events of the write that carries it: with the
    /// `seq` the write starts at, its place in the run's record, which is
    /// the order `weft_journal_store::costs::list` answers a run's costs in.
    pub index: u32,
    pub node_id: String,
    /// The call sites the node ran under (`weft_core::frames::call_path`),
    /// which its address is spelled through on read.
    pub call_path: Vec<String>,
    pub service: String,
    pub model: Option<String>,
    /// `None` when the service's price could not be measured.
    pub amount_usd: Option<f64>,
    pub paid_by: CredentialOwner,
    pub at_unix: u64,
}

impl Cost {
    /// Every cost `events` (one write of one run) report, each with its
    /// place among them.
    pub fn all_of(events: &[RunEvent]) -> Vec<Self> {
        events.iter().enumerate().filter_map(|(index, event)| Self::of(index, event)).collect()
    }

    /// The cost `event` reports, at `index` among its write's events.
    fn of(index: usize, event: &RunEvent) -> Option<Self> {
        let RunEvent::CostReported { node_id, frames, cost_id, service, model, amount_usd, origin, at_unix, .. } = event else {
            return None;
        };
        Some(Self {
            cost_id: cost_id.clone(),
            index: u32::try_from(index).expect("a write holds fewer than 4 billion events"),
            node_id: node_id.clone(),
            call_path: weft_core::frames::call_path(frames).into_iter().map(str::to_string).collect(),
            service: service.clone(),
            model: model.clone(),
            amount_usd: *amount_usd,
            paid_by: origin.clone(),
            at_unix: *at_unix,
        })
    }
}

