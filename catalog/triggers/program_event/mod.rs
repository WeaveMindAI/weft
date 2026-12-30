//! ProgramEvent: fires on the events its own program sends it.
//!
//!   - `setup_trigger`: register the signal a program's sends reach.
//!     Nothing watches for anything, so it costs nothing while it waits.
//!
//!   - `run`: the event is the wake payload, its fields fanned onto the
//!     ports the program declared.

use async_trait::async_trait;
use serde_json::Value;

use weft::signal::ProgramEvent;
use weft::{Node, NodeManifest, RunContext, WeftResult};

#[cfg(feature = "node-tests")]
mod tests;

#[derive(NodeManifest)]
pub struct ProgramEventNode;

#[async_trait]
impl Node for ProgramEventNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn setup_trigger(&self, ctx: RunContext) -> WeftResult<()> {
        ctx.register_signal(ProgramEvent {}).await
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        // The event was held to the declared ports before this body runs
        // (`firesWithAddedOutputs`), so a field that is not there is one
        // the program typed `| Null`, and nothing is what it holds.
        let mut event = ctx.wake.object()?.clone();
        for port in ctx.declared_outputs().into_keys() {
            event.entry(port).or_insert(Value::Null);
        }
        ctx.pulse_downstream(ctx.fan_declared(&Value::Object(event))).await
    }
}
