//! AirtableSearchRecords self-tests: the built query, and one page a
//! call with Airtable's token for the next.

use serde_json::json;

use weft::{fixture_spec, FakeRig, LiveRig, NodeTest, WeftResult};

use crate::testing::{
    delete_record, seed_record, unique_name, BASE_FIXTURE, BASE_LABEL, TABLE_FIXTURE, TABLE_LABEL,
};

use super::AirtableSearchRecordsNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("a_call_reads_one_page_and_hands_out_the_next_token", searches),
        NodeTest::fake("a_page_heavier_than_a_wire_names_page_size", heavy_page),
        NodeTest::live("one_real_filtered_search", "airtable", live_search)
            .with_fixture(fixture_spec(BASE_FIXTURE, BASE_LABEL.0, BASE_LABEL.1))
            .with_fixture(fixture_spec(TABLE_FIXTURE, TABLE_LABEL.0, TABLE_LABEL.1)),
    ]
}

/// One real filtered search: a record seeded under a run-unique name
/// is the only match for its own formula, then it is deleted so the
/// table stays empty. Airtable bills nothing for this.
async fn live_search(rig: LiveRig) -> WeftResult<()> {
    let base = rig.fixture(BASE_FIXTURE)?;
    let table = rig.fixture(TABLE_FIXTURE)?;
    let conn = rig.connect().await?;
    let name = unique_name("weft search test");
    let record_id = seed_record(&conn, &base, &table, &name).await?;
    let outcome = rig
        .run(
            &AirtableSearchRecordsNode,
            json!({
                "account": rig.access("airtable"),
                "base": base,
                "table": table,
                "filterByFormula": format!("{{Name}} = '{name}'"),
                "pageSize": 10,
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.output("count")?.as_f64(), Some(1.0), "exactly the seeded row matches");
    assert_eq!(outcome.output("records")?[0]["id"].as_str(), Some(record_id.as_str()));
    delete_record(&conn, &base, &table, &record_id).await
}

/// Each call reads one Airtable page, and the next one is read with
/// the token Airtable handed out for it: a table of any size is
/// reachable, a page at a time.
async fn searches(rig: FakeRig) -> WeftResult<()> {
    let q = "pageSize=2&filterByFormula=%7BStage%7D%20%3D%20%27Lead%27";
    rig.respond(
        "GET",
        &format!("/v0/appB/tblT?{q}"),
        json!({ "records": [{ "id": "rec1", "fields": {} }, { "id": "rec2", "fields": {} }], "offset": "page2" }),
    );
    rig.respond(
        "GET",
        &format!("/v0/appB/tblT?{q}&offset=page2"),
        json!({ "records": [{ "id": "rec3", "fields": {} }] }),
    );
    let page = |token: &str| {
        rig.run(
            &AirtableSearchRecordsNode,
            json!({
                "account": rig.access("airtable"),
                "base": "appB",
                "table": "tblT",
                "filterByFormula": "{Stage} = 'Lead'",
                "pageSize": 2,
                "pageToken": token,
            }),
        )
    };
    let first = page("").await.ok()?;
    assert_eq!(first.outputs["count"], json!(2.0));
    assert_eq!(first.outputs["records"][1]["id"], json!("rec2"));
    assert_eq!(first.outputs["nextPageToken"], json!("page2"));
    assert_eq!(first.outputs["hasMore"], json!(true), "Airtable said there is more");
    assert_eq!(rig.requests().len(), 1, "one call reads one page, never the next one too");
    let second = page("page2").await.ok()?;
    assert_eq!(second.outputs["records"], json!([{ "id": "rec3", "fields": {} }]));
    assert_eq!(second.outputs["nextPageToken"], json!(""));
    assert_eq!(second.outputs["hasMore"], json!(false));
    Ok(())
}

/// Three records of 40 KB weigh more than a wire: the page fails,
/// naming the setting that makes pages lighter.
async fn heavy_page(rig: FakeRig) -> WeftResult<()> {
    let records: Vec<_> =
        (0..3).map(|i| json!({ "id": format!("rec{i}"), "fields": { "Notes": "n".repeat(40 * 1024) } })).collect();
    rig.respond("GET", "/v0/appB/tblT?pageSize=3", json!({ "records": records, "offset": "page2" }));
    let err = rig
        .run(
            &AirtableSearchRecordsNode,
            json!({ "account": rig.access("airtable"), "base": "appB", "table": "tblT", "pageSize": 3 }),
        )
        .await
        .failure()?;
    assert!(err.contains("at most 100 KB") && err.contains("lower `pageSize`") && err.contains("`-> (records: File)`"), "{err}");
    Ok(())
}
