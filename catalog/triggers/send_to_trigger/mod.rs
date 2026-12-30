//! SendToTrigger: send an event to one of the program's own triggers, now
//! or at a date. The inputs the program adds are the event's fields.
//!
//! The send is named after this firing's step, so a firing carried out
//! again after its worker died sends the same event, once.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

use weft::instance::InstanceId;
use weft::node::NodeOutput;
use weft::{Node, NodeManifest, RunContext, WeftResult};

#[cfg(feature = "node-tests")]
mod tests;

#[derive(NodeManifest)]
pub struct SendToTriggerNode;

/// The event: a field per added input that holds something, or no payload
/// at all when the program added none (the trigger then runs with an
/// event of its own).
fn event(ctx: &RunContext) -> Option<Value> {
    ctx.inputs.created().next()?;
    let fields: Map<String, Value> =
        ctx.inputs.custom().filter(|(_, value)| !value.is_null()).map(|(name, value)| (name.clone(), value.clone())).collect();
    Some(Value::Object(fields))
}

#[async_trait]
impl Node for SendToTriggerNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let trigger: String = ctx.inputs.get("trigger")?;
        let mut to = ctx.trigger(trigger);
        if let Some(instance) = ctx.inputs.opt::<InstanceId>("instance")? {
            to = to.instance(instance);
        }
        let sent = match ctx.inputs.opt::<DateTime<Utc>>("at")? {
            Some(at) => to.send_at(at, ctx.inputs.get::<String>("key")?, event(&ctx)).await?,
            None => to.send(event(&ctx)).await?,
        };
        ctx.pulse_downstream(NodeOutput::new().set("runId", sent.run_id.to_string())).await
    }
}
