//! ProgramEvent self-tests: the signal it registers, and an event's
//! fields on the ports the program declared.

use serde_json::json;

use weft::weft_type::WeftType;
use weft::{FakeRig, NodeTest, WeftResult};

use super::ProgramEventNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("setup_registers_the_programs_own_event", setup_registers),
        NodeTest::fake("an_events_fields_land_on_the_declared_ports", fields_land),
        NodeTest::fake("an_event_with_no_field_fires_too", empty),
    ]
}

async fn setup_registers(rig: FakeRig) -> WeftResult<()> {
    rig.run_setup_trigger(&ProgramEventNode, json!({})).await.ok()?;
    let registered = rig.registered_signals();
    assert_eq!(registered.len(), 1);
    assert_eq!(registered[0].0.kind, "program_event");
    Ok(())
}

async fn fields_land(rig: FakeRig) -> WeftResult<()> {
    rig.output_type("chatId", WeftType::parse("String").expect("parses"));
    rig.output_type("note", WeftType::parse("String | Null").expect("parses"));
    rig.wake(json!({ "chatId": "c1" }));
    let outcome = rig.run(&ProgramEventNode, json!({})).await.ok()?;
    assert_eq!(outcome.outputs["chatId"], json!("c1"));
    assert_eq!(outcome.outputs["note"], json!(null), "a field left out is nothing");
    Ok(())
}

async fn empty(rig: FakeRig) -> WeftResult<()> {
    rig.wake(json!({}));
    let outcome = rig.run(&ProgramEventNode, json!({})).await.ok()?;
    assert!(outcome.outputs.is_empty());
    Ok(())
}
