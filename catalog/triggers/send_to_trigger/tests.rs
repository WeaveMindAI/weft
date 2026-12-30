//! SendToTrigger self-tests: the added inputs are the event, a date and a
//! key make it a dated one, and no added input sends no payload.

use serde_json::json;

use weft::program::triggers::{SendTo, TriggerCall};
use weft::program::ProgramCall;
use weft::weft_type::WeftType;
use weft::{FakeRig, NodeTest, WeftResult};

use super::SendToTriggerNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("the_added_inputs_are_the_event", the_event),
        NodeTest::fake("no_added_input_is_no_payload", run_now),
        NodeTest::fake("a_date_and_a_key_send_it_later", dated),
        NodeTest::fake("a_date_without_a_key_is_refused", keyless),
    ]
}

fn sent(rig: &FakeRig) -> TriggerCall {
    match rig.program_calls().pop() {
        Some((ProgramCall::Triggers(call), _)) => call,
        other => panic!("unexpected call {other:?}"),
    }
}

async fn the_event(rig: FakeRig) -> WeftResult<()> {
    rig.input_type("chatId", WeftType::parse("String").expect("parses"));
    rig.input_type("note", WeftType::parse("String | Null").expect("parses"));
    let run = "00000000-0000-0000-0000-000000000007";
    rig.answer_program_call("weft.triggers.send", json!({ "runId": run }));
    let outcome = rig.run(&SendToTriggerNode, json!({ "trigger": "followUp", "chatId": "c1", "note": null })).await.ok()?;
    assert_eq!(outcome.outputs["runId"], json!(run));
    assert_eq!(
        sent(&rig),
        TriggerCall::Send { to: SendTo { trigger: "followUp".into(), instance: None }, payload: Some(json!({ "chatId": "c1" })) }
    );
    Ok(())
}

async fn run_now(rig: FakeRig) -> WeftResult<()> {
    rig.run(&SendToTriggerNode, json!({ "trigger": "nightly", "instance": "ada" })).await.ok()?;
    let to = SendTo { trigger: "nightly".into(), instance: Some(weft::instance::InstanceId::new("ada").unwrap()) };
    assert_eq!(sent(&rig), TriggerCall::Send { to, payload: None });
    Ok(())
}

async fn dated(rig: FakeRig) -> WeftResult<()> {
    rig.input_type("chatId", WeftType::parse("String").expect("parses"));
    rig.run(&SendToTriggerNode, json!({ "trigger": "followUp", "at": "2999-09-03T09:00:00Z", "key": "chat-1", "chatId": "c1" }))
        .await
        .ok()?;
    match sent(&rig) {
        TriggerCall::SendAt { at, key, payload, .. } => {
            assert_eq!(at.to_rfc3339(), "2999-09-03T09:00:00+00:00");
            assert_eq!((key.as_str(), payload), ("chat-1", Some(json!({ "chatId": "c1" }))));
        }
        other => panic!("unexpected call {other:?}"),
    }
    Ok(())
}

async fn keyless(rig: FakeRig) -> WeftResult<()> {
    let err = rig
        .run(&SendToTriggerNode, json!({ "trigger": "followUp", "at": "2999-09-03T09:00:00Z" }))
        .await
        .result
        .expect_err("a date with no key")
        .to_string();
    assert!(err.contains("with no `key`"), "{err}");
    assert!(rig.program_calls().is_empty(), "nothing was sent");
    Ok(())
}
