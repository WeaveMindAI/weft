//! CancelSend self-tests: the event is named by its trigger, key and
//! instance, and the output says whether one was waiting.

use serde_json::json;

use weft::instance::InstanceId;
use weft::program::triggers::{SendTo, TriggerCall};
use weft::program::ProgramCall;
use weft::{FakeRig, NodeTest, WeftResult};

use super::CancelSendNode;

pub fn tests() -> Vec<NodeTest> {
    vec![NodeTest::fake("an_event_is_taken_back_by_its_key", by_key)]
}

async fn by_key(rig: FakeRig) -> WeftResult<()> {
    rig.answer_program_call("weft.triggers.cancel_send", json!({ "cancelled": true }));
    rig.answer_program_call("weft.triggers.cancel_send", json!({ "cancelled": false }));
    let inputs = json!({ "trigger": "followUp", "key": "chat-1", "instance": "ada" });
    for waiting in [true, false] {
        let outcome = rig.run(&CancelSendNode, inputs.clone()).await.ok()?;
        assert_eq!(outcome.outputs["wasWaiting"], json!(waiting));
    }
    let to = SendTo { trigger: "followUp".into(), instance: Some(InstanceId::new("ada").unwrap()) };
    match rig.program_calls().pop() {
        Some((ProgramCall::Triggers(call), _)) => assert_eq!(call, TriggerCall::CancelSend { to, key: "chat-1".into() }),
        other => panic!("unexpected call {other:?}"),
    }
    Ok(())
}
