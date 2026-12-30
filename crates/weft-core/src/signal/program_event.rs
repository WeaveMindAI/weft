//! An event the program sends itself: `ctx.trigger(..).send(..)`, or the
//! `SendToTrigger` node. Nothing outside brings one and nothing watches
//! for it, so the listener keeps the signal and does nothing with it; the
//! event goes the way every trigger's event goes, from the send
//! (`crate::program::triggers::TriggerCall::Send`).
//!
//! For a trigger whose only source is its own program. Any other trigger
//! takes a program's events beside its own, whatever its kind, unless a
//! caller waits on it.

use serde::{Deserialize, Serialize};

use super::Signal;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProgramEvent {}

impl Signal for ProgramEvent {
    const TAG: &'static str = "program_event";
}

crate::register_signal_kind!(ProgramEvent);
