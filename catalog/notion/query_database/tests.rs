//! NotionQueryDatabase self-tests: the source resolution, and one page
//! a call with Notion's cursor for the next, against canned answers.

use serde_json::{json, Value};

use weft::node_test::{Answer, Route};
use weft::{fixture_spec, FakeRig, LiveRig, NodeTest, WeftResult, WeftType};

use crate::testing::{archive_page, unique_title, DATABASE_FIXTURE, DATABASE_LABEL};

use super::NotionQueryDatabaseNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("resolves_the_source_and_reads_one_page", queries),
        NodeTest::fake("the_next_page_is_read_with_notions_cursor", next_page),
        NodeTest::fake("a_page_heavier_than_a_wire_is_read_again_smaller", heavy_page),
        NodeTest::fake("a_row_heavier_than_a_wire_names_file", heavy_row),
        NodeTest::fake("several_sources_without_a_pick_refuses", ambiguous),
        NodeTest::live("one_real_filtered_query", "notion", live_query).with_fixture(
            fixture_spec(DATABASE_FIXTURE, DATABASE_LABEL.0, DATABASE_LABEL.1),
        ),
    ]
}

/// One real filtered query: a row minted under a run-unique title is
/// the only match for its own filter, then it is archived so the
/// database stays clean. Notion bills nothing for this.
async fn live_query(rig: LiveRig) -> WeftResult<()> {
    let database = rig.fixture(DATABASE_FIXTURE)?;
    let title = unique_title("weft query row");
    let minted = rig
        .run(
            &crate::notion_create_item::NotionCreateItemNode,
            json!({
                "account": rig.access("notion"),
                "database": database,
                "properties": { "Name": { "title": [{ "text": { "content": title } }] } },
            }),
        )
        .await
        .ok()?;
    let page_id = minted.output("pageId")?.as_str().unwrap_or_default().to_string();
    let outcome = rig
        .run(
            &NotionQueryDatabaseNode,
            json!({
                "account": rig.access("notion"),
                "database": database,
                "filter": { "property": "Name", "title": { "equals": title } },
                "pageSize": 10,
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.output("count")?.as_f64(), Some(1.0), "exactly the minted row matches");
    assert_eq!(outcome.output("items")?[0]["id"].as_str(), Some(page_id.as_str()));
    let conn = rig.connect().await?;
    archive_page(&conn, &page_id).await
}

async fn queries(rig: FakeRig) -> WeftResult<()> {
    let db = "c".repeat(32);
    rig.respond(
        "GET",
        &format!("/v1/databases/{db}"),
        json!({ "data_sources": [{ "id": "src-1", "name": "Rows" }] }),
    );
    rig.respond(
        "POST",
        "/v1/data_sources/src-1/query",
        json!({
            "results": [{ "id": "p1" }, { "id": "p2" }],
            "has_more": false,
            "next_cursor": null,
        }),
    );
    let outcome = rig
        .run(
            &NotionQueryDatabaseNode,
            json!({
                "account": rig.access("notion"),
                "database": db,
                "filter": { "property": "Done", "checkbox": { "equals": false } },
                "pageSize": 50,
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["count"], json!(2.0));
    assert_eq!(outcome.outputs["hasMore"], json!(false));
    assert_eq!(outcome.outputs["nextPageToken"], json!(""));

    let query = rig.requests()[1].body.clone().expect("query body");
    assert_eq!(query["page_size"], json!(50));
    assert_eq!(query["filter"]["property"], json!("Done"));
    assert!(query.get("start_cursor").is_none(), "the first page sends no cursor: {query}");
    Ok(())
}

/// One source, so the node resolves it by itself.
fn one_source(rig: &FakeRig, db: &str) {
    rig.respond(
        "GET",
        &format!("/v1/databases/{db}"),
        json!({ "data_sources": [{ "id": "src-1", "name": "Rows" }] }),
    );
}

/// A call reads one page and hands out Notion's cursor; the call given
/// that cursor sends it as `start_cursor`. A database of any size is
/// reachable, a page at a time.
async fn next_page(rig: FakeRig) -> WeftResult<()> {
    let db = "e".repeat(32);
    one_source(&rig, &db);
    rig.respond(
        "POST",
        "/v1/data_sources/src-1/query",
        json!({ "results": [{ "id": "p1" }], "has_more": true, "next_cursor": "cur-2" }),
    );
    let page = |token: &str| {
        rig.run(
            &NotionQueryDatabaseNode,
            json!({ "account": rig.access("notion"), "database": db, "pageSize": 1, "pageToken": token }),
        )
    };
    let first = page("").await.ok()?;
    assert_eq!(first.outputs["items"], json!([{ "id": "p1" }]));
    assert_eq!(first.outputs["nextPageToken"], json!("cur-2"));
    assert_eq!(first.outputs["hasMore"], json!(true), "Notion said there is more");
    assert_eq!(rig.requests().len(), 2, "the source lookup and one page, never the next page too");

    page("cur-2").await.ok()?;
    let sent = rig.requests().last().and_then(|r| r.body.clone()).expect("query body");
    assert_eq!(sent, json!({ "page_size": 1, "start_cursor": "cur-2" }));
    Ok(())
}

/// Three rows of 40 KB weigh more than a wire: the page is asked for
/// again, half of what it held, from the same cursor, and what goes on is
/// that answer with its own next cursor. Nothing is skipped.
async fn heavy_page(rig: FakeRig) -> WeftResult<()> {
    let db = "f".repeat(32);
    one_source(&rig, &db);
    let rows: Vec<_> = (0..3).map(|i| json!({ "id": format!("p{i}"), "note": "n".repeat(40 * 1024) })).collect();
    let route = || Route::new("POST", "/v1/data_sources/src-1/query");
    rig.respond_in_order(
        route(),
        [
            Answer::json(json!({ "results": rows, "next_cursor": "cur-4" })),
            Answer::json(json!({ "results": rows[..1], "next_cursor": "cur-2" })),
        ],
    );
    let outcome = rig
        .run(
            &NotionQueryDatabaseNode,
            json!({ "account": rig.access("notion"), "database": db, "pageSize": 3, "pageToken": "cur-1" }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["items"], json!(rows[..1]));
    assert_eq!(outcome.outputs["nextPageToken"], json!("cur-2"));
    let sent = rig.requests().last().and_then(|r| r.body.clone()).expect("query body");
    assert_eq!(sent, json!({ "page_size": 1, "start_cursor": "cur-1" }));

    // Stored whole, the page is read once, as big as it is.
    let whole = rig.fresh();
    one_source(&whole, &db);
    whole.output_type("items", WeftType::file());
    whole.respond("POST", "/v1/data_sources/src-1/query", json!({ "results": rows, "next_cursor": "cur-4" }));
    let outcome = whole
        .run(&NotionQueryDatabaseNode, json!({ "account": whole.access("notion"), "database": db, "pageSize": 3 }))
        .await
        .ok()?;
    let file = weft::StoredFile::from_value(outcome.output("items")?)?;
    assert_eq!(serde_json::from_slice::<Value>(&whole.stored_bytes(&file.key)?).expect("json"), json!(rows));
    assert_eq!(outcome.outputs["nextPageToken"], json!("cur-4"));
    Ok(())
}

/// One row over a wire on its own: no smaller page helps, so the way out
/// is the file.
async fn heavy_row(rig: FakeRig) -> WeftResult<()> {
    let db = "a".repeat(32);
    one_source(&rig, &db);
    let row = json!({ "id": "p", "note": "n".repeat(120 * 1024) });
    rig.respond("POST", "/v1/data_sources/src-1/query", json!({ "results": [row] }));
    let err = rig
        .run(&NotionQueryDatabaseNode, json!({ "account": rig.access("notion"), "database": db, "pageSize": 3 }))
        .await
        .failure()?;
    assert!(err.contains("at most 100 KB") && err.contains("`-> (items: File)`"), "{err}");
    Ok(())
}

async fn ambiguous(rig: FakeRig) -> WeftResult<()> {
    let db = "d".repeat(32);
    rig.respond(
        "GET",
        &format!("/v1/databases/{db}"),
        json!({ "data_sources": [
            { "id": "s1", "name": "Rows" },
            { "id": "s2", "name": "Archive" },
        ]}),
    );
    let outcome = rig
        .run(
            &NotionQueryDatabaseNode,
            json!({ "account": rig.access("notion"), "database": db, "pageSize": 10 }),
        )
        .await;
    let err = outcome.result.expect_err("several sources must refuse").to_string();
    assert!(err.contains("Rows, Archive"), "{err}");
    Ok(())
}
