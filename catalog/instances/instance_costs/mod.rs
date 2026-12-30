//! InstanceCosts: what one instance's runs cost, narrowed by the optional
//! filters: one page of the records, and on the first page the measured
//! total of EVERY matching record and how many calls it is missing (both
//! worked out by the query, so they hold however many records there are).

use async_trait::async_trait;

use weft::instance::InstanceId;
use weft::node::NodeOutput;
use weft::program::{CostMark, PaidBy, MAX_COSTS_PAGE};
use weft::{Node, NodeManifest, RunContext, RunId, WeftError, WeftResult};


#[derive(NodeManifest)]
pub struct InstanceCostsNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for InstanceCostsNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let mut query = ctx.costs().instance(ctx.inputs.get::<InstanceId>("instance")?);
        // A blank `run` is kept (`keepsBlank`) and refused as no run id:
        // a run id that did not arrive must not widen the read to every
        // run of the instance.
        if let Some(run) = ctx.inputs.opt::<RunId>("run")? {
            query = query.run(run);
        }
        if let Some(service) = ctx.inputs.opt::<String>("service")? {
            query = query.service(service);
        }
        if let Some(node) = ctx.inputs.opt::<String>("node")? {
            query = query.node(node);
        }
        // Read typed: a word outside the enum fails naming the input, the
        // word, and the words it takes.
        if let Some(paid_by) = ctx.inputs.opt::<PaidBy>("paidBy")? {
            query = query.paid_by(paid_by);
        }
        if let Some(since) = ctx.inputs.opt::<u64>("since")? {
            query = query.since(since);
        }
        if let Some(after) = ctx.inputs.opt::<CostMark>("after")? {
            query = query.after(after);
        }
        let limit = ctx.inputs.opt::<u32>("limit")?;
        let page = query.list(limit.unwrap_or(MAX_COSTS_PAGE)).await?;
        // A program that reads `records` and never said how many it wants
        // would take the first page for all of them, so that is said
        // here. One that reads the totals alone has everything.
        if limit.is_none() && page.next.is_some() && ctx.is_output_wired("records") {
            return Err(WeftError::Input(format!(
                "InstanceCosts: {}more calls match than the {MAX_COSTS_PAGE} `records` holds at most. Set `limit` \
                 to say how many one page holds, and wire `next` back into `after` to read the page after it. \
                 The first page's `totalUsd`, `unpricedCalls` and `count` already cover every matching call, so a \
                 program that only totals can leave `records` unwired.",
                page.totals.map_or(String::new(), |totals| format!("{} calls match, ", totals.count)),
            )));
        }
        let mut output = NodeOutput::new().set_serialized("records", &page.costs)?.set_serialized("next", &page.next)?;
        // A page read with `after` adds nothing up, and its totals close.
        if let Some(totals) = page.totals {
            output = output.set("totalUsd", totals.usd).set("unpricedCalls", totals.unpriced).set("count", totals.count);
        }
        ctx.pulse_downstream(output).await
    }
}
