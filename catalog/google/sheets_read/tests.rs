//! GoogleSheetsRead self-tests. `basic` pins the pure cells-to-rows
//! step through the CSV parser; `fake` runs the signed-in branch
//! against canned Sheets-API answers (gid -> title, then values).

use serde_json::{json, Value};

use weft::{fixture_spec_like, FakeRig, LiveRig, NodeManifest, NodeTest, WeftResult};

use super::{parse_csv_cells, GoogleSheetsReadNode};
use weft::storage::{wire_weight, MAX_WIRE_VALUE_BYTES};

use super::super::sheets::rows_from_cells;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::basic("rows_parse_with_and_without_a_header", || {
            let csv = "name,age\nada,36\ngrace,45\n";
            let with = rows(csv, true)?;
            assert_eq!(with[0]["name"], "ada");
            assert_eq!(with[1]["age"], "45");

            let without = rows(csv, false)?;
            assert_eq!(without[0]["c0"], "name", "no header: the first row is data");
            assert_eq!(without[2]["c1"], "45");
            Ok(())
        }),
        NodeTest::basic("ragged_rows_keep_their_cells", || {
            // A ragged row (fewer/more cells than the header) still
            // parses; extra cells get positional keys, never dropped.
            let csv = "a,b\n1\n2,3,4\n";
            let r = rows(csv, true)?;
            assert_eq!(r[0]["a"], "1");
            assert!(r[0].get("b").is_none());
            assert_eq!(r[1]["c2"], "4", "an extra cell keeps a positional key");
            Ok(())
        }),
        NodeTest::basic("an_export_cut_part_way_is_refused", cut_exports),
        NodeTest::basic("a_whole_export_is_never_refused", whole_exports),
        NodeTest::fake("a_cut_answer_fails_signed_in_or_not", cut_answers),
        NodeTest::fake("signed_in_read_emits_header_keyed_rows", signed_in_read),
        NodeTest::fake("a_tab_comes_a_page_at_a_time", paged_read),
        NodeTest::fake("a_page_stops_early_at_what_a_wire_carries", heavy_rows_read),
        NodeTest::fake("no_tab_reads_the_first_tab_whatever_its_id", first_tab),
        NodeTest::live("one_real_signed_in_read", "google", live_read).with_fixture(
            // The node's own spreadsheet input, picker widget and all.
            fixture_spec_like(GoogleSheetsReadNode.manifest(), "spreadsheet", "GOOGLE_SHEET_ID"),
        ),
    ]
}

fn rows(csv: &str, has_header: bool) -> WeftResult<Value> {
    Ok(rows_from_cells(parse_csv_cells(csv.to_string())?, has_header))
}

/// Cut inside a quoted cell (its commas and line breaks included), or
/// before the last row has all its cells.
fn cut_exports() -> WeftResult<()> {
    for (cut, why) in [
        ("name,note\r\nada,\"likes, ma", "in the middle of a cell"),
        ("name,note\r\nada,\"line one\r\nline two\r\n", "in the middle of a cell"),
        ("name,age,city\r\nada,36,london\r\ngrace,4", "2 of the tab's 3 cells"),
        ("name,age\r\nada,36\r\ngr", "1 of the tab's 2 cells"),
    ] {
        let failed = rows(cut, true).expect_err(cut);
        assert!(failed.to_string().contains(why), "{cut:?}: {failed}");
        assert!(failed.temporary().is_some(), "a program's _retry may read it again: {failed:?}");
    }
    Ok(())
}

/// What Google sends for whole tabs: rows as wide as the tab with their
/// empty cells written out, the last one too, no line end after it, and
/// quotes around a cell that holds a comma, a quote or a line break.
fn whole_exports() -> WeftResult<()> {
    for (whole, count) in [
        ("", 0),
        ("name", 1),
        ("name\r\nada", 2),
        ("name,age,city\r\nada,36,\r\nThis,,\r\n,\"off, now\",", 4),
        ("name,note\r\nada,\"said \"\"hi\"\"\"", 2),
        ("name,note\r\nada,\"line one\nline two\"", 2),
        ("name,size\r\npipe,5\" wide", 2),
    ] {
        assert_eq!(parse_csv_cells(whole.to_string())?.len(), count, "{whole:?}");
    }
    Ok(())
}

/// The run fails and emits nothing on either road: the export by its
/// shape, the Sheets API's answer because cut JSON does not read.
async fn cut_answers(rig: FakeRig) -> WeftResult<()> {
    rig.respond_raw("GET", "/spreadsheets/d/sheet-1/export?format=csv", 200, "text/csv; charset=utf-8", "name,age\r\nada,36\r\ngrace");
    let failed = rig.run(&GoogleSheetsReadNode, json!({ "spreadsheet": "sheet-1" })).await.result.expect_err("a cut export");
    assert!(failed.to_string().contains("stopped sending the sheet part way"), "{failed}");

    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1?fields=sheets.properties",
        json!({ "sheets": [{ "properties": { "sheetId": 0, "title": "People" } }] }),
    );
    rig.respond_raw("GET", "/v4/spreadsheets/sheet-1/values/%27People%27", 200, "application/json", r#"{"values":[["name"],["ada"]"#);
    let signed_in = json!({ "account": rig.access("google"), "spreadsheet": "sheet-1" });
    assert!(rig.run(&GoogleSheetsReadNode, signed_in).await.result.is_err(), "a cut Sheets API answer");
    Ok(())
}

async fn signed_in_read(rig: FakeRig) -> WeftResult<()> {
    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1?fields=sheets.properties",
        json!({ "sheets": [
            { "properties": { "sheetId": 0, "title": "People" } },
        ]}),
    );
    // The whole-tab values URL quotes the title: '<title>'.
    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1/values/%27People%27",
        json!({ "values": [["name", "age"], ["ada", "36"]] }),
    );

    let outcome = rig
        .run(
            &GoogleSheetsReadNode,
            json!({
                "account": rig.access("google"),
                "spreadsheet": "sheet-1",
                "tab": "0",
                "hasHeader": true,
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["rows"], json!([{ "name": "ada", "age": "36" }]));
    assert_eq!(outcome.outputs["nextOffset"], json!(1.0));
    assert_eq!(outcome.outputs["hasMore"], json!(false), "one page holds the whole tab");
    Ok(())
}

/// A tab of three data rows, read two at a time.
fn three_rows(rig: &FakeRig, cell: &str) {
    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1?fields=sheets.properties",
        json!({ "sheets": [{ "properties": { "sheetId": 0, "title": "People" } }] }),
    );
    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1/values/%27People%27",
        json!({ "values": [["name"], [format!("a{cell}")], [format!("b{cell}")], [format!("c{cell}")]] }),
    );
}

async fn paged_read(rig: FakeRig) -> WeftResult<()> {
    three_rows(&rig, "");
    let read = |offset: u64| {
        rig.run(
            &GoogleSheetsReadNode,
            json!({ "account": rig.access("google"), "spreadsheet": "sheet-1", "offset": offset, "maxRows": 2 }),
        )
    };
    let first = read(0).await.ok()?;
    assert_eq!(first.outputs["rows"], json!([{ "name": "a" }, { "name": "b" }]));
    assert_eq!(first.outputs["nextOffset"], json!(2.0));
    assert_eq!(first.outputs["hasMore"], json!(true));

    let second = read(2).await.ok()?;
    assert_eq!(second.outputs["rows"], json!([{ "name": "c" }]));
    assert_eq!(second.outputs["nextOffset"], json!(3.0));
    assert_eq!(second.outputs["hasMore"], json!(false));
    Ok(())
}
async fn heavy_rows_read(rig: FakeRig) -> WeftResult<()> {
    three_rows(&rig, &"x".repeat(40 * 1024));
    let outcome = rig
        .run(&GoogleSheetsReadNode, json!({ "account": rig.access("google"), "spreadsheet": "sheet-1" }))
        .await
        .ok()?;
    assert_eq!(outcome.output("rows")?.as_array().expect("rows").len(), 2, "two 40 KB rows fill a wire");
    assert!(wire_weight(outcome.output("rows")?) <= MAX_WIRE_VALUE_BYTES);
    assert_eq!(outcome.outputs["nextOffset"], json!(2.0));
    assert_eq!(outcome.outputs["hasMore"], json!(true));
    Ok(())
}

/// An unset tab is the first one in the spreadsheet, even when its id
/// is not 0 (the original first tab was deleted, or tabs were reordered).
async fn first_tab(rig: FakeRig) -> WeftResult<()> {
    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1?fields=sheets.properties",
        json!({ "sheets": [
            { "properties": { "sheetId": 1234, "title": "Front" } },
            { "properties": { "sheetId": 0, "title": "Back" } },
        ]}),
    );
    rig.respond(
        "GET",
        "/v4/spreadsheets/sheet-1/values/%27Front%27",
        json!({ "values": [["name"], ["ada"]] }),
    );

    let outcome = rig
        .run(
            &GoogleSheetsReadNode,
            json!({
                "account": rig.access("google"),
                "spreadsheet": "sheet-1",
                "hasHeader": true,
            }),
        )
        .await
        .ok()?;
    assert_eq!(outcome.outputs["rows"], json!([{ "name": "ada" }]));
    Ok(())
}

async fn live_read(rig: LiveRig) -> WeftResult<()> {
    // Read-only, on the dedicated test spreadsheet (its first tab
    // holds a header row and at least one data row).
    let sheet = rig.fixture("GOOGLE_SHEET_ID")?;
    let outcome = rig
        .run(
            &GoogleSheetsReadNode,
            json!({ "account": rig.access("google"), "spreadsheet": sheet, "hasHeader": true }),
        )
        .await
        .ok()?;
    let rows = outcome.output("rows")?.as_array().expect("rows list").clone();
    assert!(!rows.is_empty(), "the test sheet holds at least one data row");
    assert!(rows[0].is_object(), "with a header, rows come back keyed");
    Ok(())
}
