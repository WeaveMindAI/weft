//! CancelSend: take back an event the program sent one of its triggers
//! for a date, by the key it waits under.

use async_trait::async_trait;

use weft::instance::InstanceId;
use weft::node::NodeOutput;
use weft::{Node, NodeManifest, RunContext, WeftResult};

#[cfg(feature = "node-tests")]
mod tests;

#[derive(NodeManifest)]
pub struct CancelSendNode;

#[async_trait]
impl Node for CancelSendNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let mut to = ctx.trigger(ctx.inputs.get::<String>("trigger")?);
        if let Some(instance) = ctx.inputs.opt::<InstanceId>("instance")? {
            to = to.instance(instance);
        }
        let was_waiting = to.cancel(ctx.inputs.get::<String>("key")?).await?;
        ctx.pulse_downstream(NodeOutput::new().set("wasWaiting", was_waiting)).await
    }
}
