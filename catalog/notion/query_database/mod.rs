//! NotionQueryDatabase: read rows out of a database's data source,
//! with Notion's own filter/sort JSON. A database can hold far more
//! than the 100 KB a wire carries, so one call reads one Notion page
//! of at most `pageSize` rows and hands out Notion's own cursor for
//! the next, the way the Google list nodes page.

use async_trait::async_trait;
use serde_json::{json, Value};

use weft::access::client::{json_call, url};
use weft::node::NodeOutput;
use weft::{Access, RunContext, Node, NodeManifest, WeftResult};

use super::notion::{data_source_id, API};

#[derive(NodeManifest)]
pub struct NotionQueryDatabaseNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for NotionQueryDatabaseNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        let database: String = ctx.inputs.get("database")?;
        let source: Option<String> = ctx.inputs.opt("source")?;
        let filter = ctx.inputs.raw("filter").cloned();
        let sorts = ctx.inputs.raw("sorts").cloned();
        let page_size: u64 = ctx.inputs.get("pageSize")?;
        let page_token: Option<String> = ctx.inputs.opt("pageToken")?;

        let http = ctx.client(&account).await?;
        let source = data_source_id(&http, &database, source.as_deref()).await?;
        let query = url(API, &["data_sources", &source, "query"])?;

        // Notion takes the cursor in the body.
        let mut body = json!({});
        if let Some(f) = filter {
            body["filter"] = f;
        }
        if let Some(s) = sorts {
            body["sorts"] = s;
        }
        if let Some(cursor) = page_token {
            body["start_cursor"] = json!(cursor);
        }
        let what = "notion: query the database";
        // A page too heavy for `items` is asked for again, smaller, from
        // the same cursor: `page_size` is only the most rows one answer
        // holds, and every answer says where the next one starts.
        let mut size = page_size;
        let (items, answer) = loop {
            body["page_size"] = json!(size);
            // A read that Notion takes as a POST.
            let read = http.post(query.as_str()).json(&body).with_extension(weft::retry::SafeToRepeat);
            let mut answer = json_call(read, what).await?;
            let Some(Value::Array(items)) = answer.get_mut("results").map(Value::take) else {
                weft::node_bail!("{what}: the answer carries no results array");
            };
            let Some(weight) = ctx.over_wire("items", &items) else { break (items, answer) };
            let half = items.len() as u64 / 2;
            if half == 0 || half >= size {
                weft::node_bail!(
                    "{what}: a page of {} rows weighs {weight}; declare `items` `File` (`-> (items: File)`) to get it \
                     whole as a stored file",
                    items.len()
                );
            }
            size = half;
        };
        // `next_cursor` is null after the last page.
        let next = answer["next_cursor"].as_str().filter(|t| !t.is_empty()).map(str::to_string);
        let count = items.len() as f64;
        ctx.pulse_downstream(
            NodeOutput::new()
                .set("items", Value::Array(items))
                .set("count", count)
                .set("hasMore", next.is_some())
                .set("nextPageToken", next.unwrap_or_default()),
        )
        .await
    }
}
