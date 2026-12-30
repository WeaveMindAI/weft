//! A program's calls on a project's trigger activations
//! (`ctx.trigger(..)`, `ctx.triggers()`): turning them on and off,
//! cancelling one being turned on, preparing their settings, and bringing
//! the ones on onto the registered build. And the events a program sends to
//! its own triggers: now, at a date, or a dated one taken back.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::activation::{ActivateRequest, ActivationScope, BakeRequest};
use crate::deactivation::{DeactivateRequest, ResyncRequest};
use crate::instance::InstanceId;

/// One call on triggers: on their activations, each carrying the request
/// its command sends (`weft activate`, `weft deactivate`, `weft
/// cancel-activate`, `weft bake`, `weft resync`), or an event the program
/// sends to one of its own.
// SYNC: TriggerCall <-> crates/weft-dispatcher/src/actions/triggers.rs (`program_call`'s match)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "call", rename_all = "snake_case")]
pub enum TriggerCall {
    /// Turn on the triggers the request names that are off.
    Activate { request: ActivateRequest },
    /// Take triggers down.
    Deactivate { request: DeactivateRequest },
    /// End the activations of `scope` still being turned on; with nothing
    /// named, give up the resync the project holds too.
    CancelActivate { scope: ActivationScope },
    /// Prepare triggers' settings without turning anything on.
    Bake { request: BakeRequest },
    /// Bring the triggers on and behind the registered build onto it.
    Resync { request: ResyncRequest },
    /// Take up again the resync the project holds, where it stopped.
    ResumeResync,
    /// Hand an event to one of the program's own triggers now.
    Send { to: SendTo, payload: Option<Value> },
    /// Hand one to it at a date; the same `key` for the same trigger
    /// replaces the one waiting.
    SendAt { to: SendTo, at: DateTime<Utc>, key: String, payload: Option<Value> },
    /// Take back the dated event waiting under `key`.
    CancelSend { to: SendTo, key: String },
}

/// The trigger an event is sent to: one of the asking run's own project,
/// named the way the program writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendTo {
    pub trigger: String,
    /// Whose copy, for a trigger that exists once per instance. `None`:
    /// the asking run's own instance's copy, or the shared trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,
}

/// Why an event sent to another project's trigger is refused.
pub const OTHER_PROJECTS_TRIGGER: &str = "a program sends events to its own triggers only, and `ctx.project(..)` names another project: call one \
     of that project's routes, or start a run of it with `ctx.project(..).code().run(..)`";

/// What a send answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sent {
    /// The run the event starts, once it is let in (for a dated one, once
    /// its date came).
    pub run_id: crate::RunId,
}

/// What taking a dated event back answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendCancelled {
    /// Whether one was waiting under that key.
    pub cancelled: bool,
}

/// What dropping the events an instance sent answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendsForgotten {
    pub forgotten: u64,
}

impl TriggerCall {
    pub const NAMES: &'static [&'static str] = &[
        "weft.triggers.activate",
        "weft.triggers.deactivate",
        "weft.triggers.cancel_activate",
        "weft.triggers.bake",
        "weft.triggers.resync",
        "weft.triggers.resume_resync",
        "weft.triggers.send",
        "weft.triggers.send_at",
        "weft.triggers.cancel_send",
    ];

    pub fn name(&self) -> &'static str {
        match self {
            TriggerCall::Activate { .. } => "weft.triggers.activate",
            TriggerCall::Deactivate { .. } => "weft.triggers.deactivate",
            TriggerCall::CancelActivate { .. } => "weft.triggers.cancel_activate",
            TriggerCall::Bake { .. } => "weft.triggers.bake",
            TriggerCall::Resync { .. } => "weft.triggers.resync",
            TriggerCall::ResumeResync => "weft.triggers.resume_resync",
            TriggerCall::Send { .. } => "weft.triggers.send",
            TriggerCall::SendAt { .. } => "weft.triggers.send_at",
            TriggerCall::CancelSend { .. } => "weft.triggers.cancel_send",
        }
    }

    /// Only a deactivate reaches the asking run: a resync of the asking
    /// run's own project is refused.
    pub fn takes_down(&self) -> bool {
        matches!(self, TriggerCall::Deactivate { .. })
    }
}

/// What a bake answers (`POST /projects/{id}/bake`,
/// `ctx.triggers().bake()`): one setup per owner, and the parts of the
/// baked build that do not compile (`ProjectDefinition::broken`), which no
/// setup that needs one ran, so whoever baked is told about every one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BakeAnswer {
    pub baked: Vec<crate::run_spec::BakeSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub broken: Vec<crate::project::Broken>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::program::ProgramCall;

    fn round_trip(call: TriggerCall) -> serde_json::Value {
        let wrapped = ProgramCall::Triggers(call);
        let wire = serde_json::to_value(&wrapped).unwrap();
        assert_eq!(serde_json::from_value::<ProgramCall>(wire.clone()).unwrap(), wrapped);
        wire
    }

    /// Every trigger call carries its area and call tags, and its request
    /// the way the route reads it.
    #[test]
    fn every_trigger_call_round_trips_with_its_tags() {
        let activate = round_trip(TriggerCall::Activate {
            request: ActivateRequest {
                build: crate::builds::BuildHashes { binary_hash: Some("b".into()), ..Default::default() },
                port: Some(8080),
                ..Default::default()
            },
        });
        assert_eq!((activate["area"].as_str(), activate["call"].as_str()), (Some("triggers"), Some("activate")));
        assert_eq!(activate["request"]["binaryHash"], "b");
        assert_eq!(activate["request"]["port"], 8080);
        let deactivate = round_trip(TriggerCall::Deactivate {
            request: DeactivateRequest {
                choice: crate::take_down::TakeDownChoice { door_for_minutes: Some(5), ..Default::default() },
                ..Default::default()
            },
        });
        assert_eq!(deactivate["call"], "deactivate");
        assert_eq!(deactivate["request"]["doorForMinutes"], 5);
        assert_eq!(round_trip(TriggerCall::CancelActivate { scope: ActivationScope::shared() })["call"], "cancel_activate");
        assert_eq!(round_trip(TriggerCall::Bake { request: BakeRequest::default() })["call"], "bake");
        let resync = round_trip(TriggerCall::Resync {
            request: ResyncRequest { build: crate::builds::BuildHashes { definition_hash: Some("d".into()), ..Default::default() }, ..Default::default() },
        });
        assert_eq!((resync["call"].as_str(), resync["request"]["definitionHash"].as_str()), (Some("resync"), Some("d")));
        assert_eq!(round_trip(TriggerCall::ResumeResync)["call"], "resume_resync");
        let shared = SendTo { trigger: "followUp".into(), instance: None };
        let send = round_trip(TriggerCall::Send { to: shared.clone(), payload: Some(serde_json::json!({ "chatId": "c1" })) });
        assert_eq!((send["call"].as_str(), send["payload"]["chatId"].as_str()), (Some("send"), Some("c1")));
        assert_eq!(send["to"], serde_json::json!({ "trigger": "followUp" }));
        assert!(round_trip(TriggerCall::Send { to: shared.clone(), payload: None })["payload"].is_null());
        let ada = SendTo { instance: Some(InstanceId::new("ada").unwrap()), ..shared };
        let at = "2026-09-03T09:00:00Z".parse().unwrap();
        let dated = round_trip(TriggerCall::SendAt { to: ada.clone(), at, key: "k".into(), payload: None });
        assert_eq!((dated["call"].as_str(), dated["at"].as_str()), (Some("send_at"), Some("2026-09-03T09:00:00Z")));
        assert_eq!(dated["to"]["instance"], "ada");
        assert_eq!(round_trip(TriggerCall::CancelSend { to: ada, key: "k".into() })["call"], "cancel_send");
    }
}
