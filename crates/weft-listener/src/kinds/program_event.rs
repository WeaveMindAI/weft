//! Program event handler: a trigger only its own program sends events to
//! (`weft_core::signal::ProgramEvent`). There is nothing to listen to, so
//! nothing runs between fires; a send reaches the trigger's worker through
//! the dispatcher, like an event a provider pushed.

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use weft_core::live::{LiveFeed, LiveItem};
use weft_core::primitive::{SignalAuth, SignalRouting, SignalSpec, SignalSurface};
use weft_core::signal::{ProgramEvent, Signal};

use super::{BetweenFires, KindHandler, LiveCtx};
use crate::registry::RegisteredSignal;

pub struct ProgramEventHandler;

#[async_trait]
impl KindHandler for ProgramEventHandler {
    fn tag(&self) -> &'static str {
        ProgramEvent::TAG
    }

    fn between_fires(&self, _spec: &SignalSpec, _kind_state: &Value) -> Result<BetweenFires> {
        Ok(BetweenFires::Called)
    }

    fn compute_routing(&self, _spec: &SignalSpec) -> Result<SignalRouting> {
        Ok(SignalRouting { surface: SignalSurface::Internal, auth: SignalAuth::None, auth_config: Value::Null })
    }

    /// A program sends to its triggers, never to a run that waits, so a
    /// wait on this would never end.
    fn compute_initial_state(&self, _spec: &SignalSpec, _asked_at_unix_ms: i64, is_resume: bool) -> Result<Value> {
        anyhow::ensure!(
            !is_resume,
            "a run cannot wait on an event its program sends: a send reaches a trigger, never a waiting run, so the wait \
             would never end. Register `ProgramEvent` in `setup_trigger`, or wait on something else"
        );
        Ok(serde_json::json!({}))
    }

    /// An event with nothing in it, which is what a send with no payload
    /// means here. A trigger that wants fields refuses it, naming them.
    fn wake_by_hand(&self, _aimed_at: DateTime<Utc>) -> Option<Value> {
        Some(serde_json::json!({}))
    }

    fn live(&self, _ctx: &LiveCtx<'_>) -> LiveFeed {
        LiveFeed::new(vec![LiveItem::text("Fires on", "events this program sends it")])
    }

    fn render(&self, _token: &str, _sig: &RegisteredSignal) -> Result<Option<Value>> {
        Ok(None)
    }
}

inventory::submit!(&ProgramEventHandler as &dyn KindHandler);

#[cfg(test)]
mod tests {
    use super::*;

    /// A send with no payload is an empty event, and a run is never left
    /// waiting on one.
    #[test]
    fn an_event_with_nothing_in_it_wakes_a_trigger_and_no_run_waits_on_one() {
        let spec = weft_core::signal::to_spec(ProgramEvent {});
        assert_eq!(ProgramEventHandler.wake_by_hand(Utc::now()), Some(serde_json::json!({})));
        ProgramEventHandler.compute_initial_state(&spec, 0, false).expect("a trigger registers it");
        let refused = ProgramEventHandler.compute_initial_state(&spec, 0, true).unwrap_err().to_string();
        assert!(refused.contains("never a waiting run"), "{refused}");
    }
}
