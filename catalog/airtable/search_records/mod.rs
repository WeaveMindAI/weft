//! AirtableSearchRecords: read records out of a table, optionally
//! narrowed by an Airtable formula and a view. A table can hold far
//! more than the 100 KB a wire carries, so one call reads one Airtable
//! page of at most `pageSize` records and hands out Airtable's own
//! token for the next (`offset` in its API), the way the Google list
//! nodes page.

use async_trait::async_trait;
use serde_json::Value;

use weft::access::client::{get_json, url};
use weft::node::NodeOutput;
use weft::{Access, RunContext, Node, NodeManifest, WeftResult};

use super::airtable::API;

#[derive(NodeManifest)]
pub struct AirtableSearchRecordsNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for AirtableSearchRecordsNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        let base: String = ctx.inputs.get("base")?;
        let table: String = ctx.inputs.get("table")?;
        let formula: Option<String> = ctx.inputs.opt("filterByFormula")?;
        let view: Option<String> = ctx.inputs.opt("view")?;
        let page_size: u64 = ctx.inputs.get("pageSize")?;
        let page_token: Option<String> = ctx.inputs.opt("pageToken")?;

        let url = url(API, &[&base, &table])?
            .query("pageSize", page_size)
            .query_opt("filterByFormula", formula)
            .query_opt("view", view)
            .query_opt("offset", page_token);

        let http = ctx.client(&account).await?;
        let what = "airtable: list the records";
        let mut answer = get_json(&http, url.as_str(), what).await?;
        let Some(Value::Array(records)) = answer.get_mut("records").map(Value::take) else {
            weft::node_bail!("{what}: the answer carries no records array");
        };
        // Not asked again smaller, as the Notion and Slack nodes do:
        // Airtable does not say what a changed page size does to a walk
        // its token is in the middle of.
        if let Some(weight) = ctx.over_wire("records", &records) {
            weft::node_bail!(
                "{what}: this page weighs {weight}; lower `pageSize` so a page holds fewer, or declare `records` \
                 `File` (`-> (records: File)`) to get the page whole as a stored file"
            );
        }
        // Airtable sends `offset` only while there is a next page.
        let next = answer["offset"].as_str().filter(|t| !t.is_empty()).map(str::to_string);
        let count = records.len() as f64;
        ctx.pulse_downstream(
            NodeOutput::new()
                .set("records", Value::Array(records))
                .set("count", count)
                .set("hasMore", next.is_some())
                .set("nextPageToken", next.unwrap_or_default()),
        )
        .await
    }
}
