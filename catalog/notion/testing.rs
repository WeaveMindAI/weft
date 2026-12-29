//! Shared live-test plumbing for the notion package: the fixture
//! names every live test targets and the page archival that cleans
//! up what a test created. Notion's API bills nothing; the tests
//! archive their own pages so the workspace stays clean across runs.
#![cfg(feature = "node-tests")]

use serde_json::{json, Value};

use weft::access::OpenedConnection;
use weft::project::{NodeDefinition, ProjectDefinition};
use weft::{NodeMetadata, WeftResult};

use super::notion::API;

/// A page the signed-in connection can write under (test pages are
/// created as its children, then archived).
pub const PARENT_PAGE_FIXTURE: &str = "NOTION_PARENT_PAGE";
/// A database the connection can write, whose title property is
/// named `Name` (test rows filter and update on it).
pub const DATABASE_FIXTURE: &str = "NOTION_DATABASE";

pub const PARENT_PAGE_LABEL: (&str, &str) = (
    "Test parent page id",
    "A Notion page the connection can write; test pages are created under it and archived.",
);
pub const DATABASE_LABEL: (&str, &str) = (
    "Test database id",
    "A Notion database the connection can write, with its title property named 'Name'.",
);

/// What a node's rules answer to the inputs `arrived` at one firing:
/// the message of the first rule that fires, as the run fails with it
/// before the node's body runs, or `None` when the firing goes ahead.
/// Every rule is asked the way the run asks one the compile could not
/// decide (`weft::rules::recheck`), which is every rule about a value
/// when that value comes on a wire.
pub fn rule_refusal(meta: &NodeMetadata, arrived: Value) -> Option<String> {
    let recheck: Vec<Value> =
        meta.validate.iter().map(|rule| json!({ "when": rule.when, "message": rule.then.message })).collect();
    let node: NodeDefinition = serde_json::from_value(json!({
        "id": "node",
        "nodeType": meta.node_type,
        "label": null,
        "position": { "x": 0.0, "y": 0.0 },
        "recheck": recheck,
    }))
    .expect("a node holding its type's rules");
    let project: ProjectDefinition = serde_json::from_value(json!({
        "id": "00000000-0000-0000-0000-000000000000",
        "nodes": [node],
        "edges": [],
    }))
    .expect("a program of that one node");
    let arrived = arrived.as_object().cloned().expect("the inputs are an object");
    weft::rules::recheck(&project.nodes[0], &project, &arrived).err().map(|e| e.to_string())
}

/// Archive one page/row the test created (Notion's delete). A failed
/// archive is a loud test failure: leftovers would skew later runs.
pub async fn archive_page(conn: &OpenedConnection, page_id: &str) -> WeftResult<()> {
    weft::access::client::checked_send(
        conn.client()
            .patch(weft::access::client::url(API, &["pages", page_id])?.as_str())
            .json(&serde_json::json!({ "archived": true })),
        &format!("archive test page {page_id} (archive it by hand)"),
    )
    .await?;
    Ok(())
}

/// A title no earlier run could have left behind, so a filter matches
/// exactly what this run created.
pub fn unique_title(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before 1970")
        .as_nanos();
    format!("{prefix} {nanos}")
}
