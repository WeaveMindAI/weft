//! InstanceCosts self-tests: the filters and the page reach the query,
//! the totals come out as the query answered them (of every matching
//! call, not only the page's) and on the first page only, a page that is
//! not the last hands on its mark, records cut short with no `limit`
//! written are said in the run's log, and a bad `paidBy` or `run` is refused before anything is asked.

use serde_json::json;

use weft::program::{PaidBy, ProgramCall};
use weft::{FakeRig, NodeTest, RunId, WeftResult};

use super::InstanceCostsNode;

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("totals_an_instances_costs", totals_an_instances_costs),
        NodeTest::fake("a_later_page_adds_nothing_up", a_later_page),
        NodeTest::fake("a_bad_paid_by_is_refused", a_bad_paid_by),
        NodeTest::fake("an_instance_with_no_costs_totals_zero", no_costs),
        NodeTest::fake("the_run_filter_reaches_the_query", run_filter),
        NodeTest::fake("a_run_that_is_no_run_id_is_refused", a_bad_run),
        NodeTest::fake("records_cut_short_with_no_limit_are_said", cut_short),
    ]
}

async fn totals_an_instances_costs(rig: FakeRig) -> WeftResult<()> {
    let run = "00000000-0000-0000-0000-000000000001";
    rig.answer_program_call(
        "weft.costs.list",
        // A page of two out of seven matching calls: the totals are of
        // all seven.
        json!({
            "costs": [
                { "run": run, "instance": "ada", "node": "reply", "service": "openrouter", "amountUsd": 0.25, "paidBy": "platform", "atUnix": 10 },
                { "run": run, "instance": "ada", "node": "reply", "service": "openrouter", "amountUsd": null, "paidBy": "platform", "atUnix": 11 }
            ],
            "totals": { "count": 7, "usd": 1.75, "unpriced": 3 },
            "next": { "startedAt": 9, "run": run, "seq": 4, "idx": 1 }
        }),
    );
    let outcome = rig
        .run(&InstanceCostsNode, json!({ "instance": "ada", "service": "openrouter", "paidBy": "platform", "since": 5, "limit": 2 }))
        .await
        .ok()?;
    assert_eq!(outcome.outputs["totalUsd"], json!(1.75), "of every matching call, not the page's 0.25");
    assert_eq!(outcome.outputs["unpricedCalls"], json!(3), "the unmeasured ones are counted, so the total says it is short");
    assert_eq!(outcome.outputs["count"], json!(7));
    assert_eq!(outcome.outputs["records"].as_array().map(Vec::len), Some(2));
    assert_eq!(outcome.outputs["next"], json!({ "startedAt": 9, "run": run, "seq": 4, "idx": 1 }), "the page's mark is handed on");
    match &rig.program_calls()[0].0 {
        ProgramCall::Runs(weft::program::runs::RunCall::Costs { filter, limit, after }) => {
            assert_eq!((*limit, *after), (2, None), "the page reaches the query");
            assert_eq!(filter.instance.as_ref().map(|i| i.as_str()), Some("ada"));
            assert_eq!(filter.service.as_deref(), Some("openrouter"));
            assert_eq!(filter.paid_by, Some(PaidBy::Platform));
            assert_eq!(filter.since_unix, Some(5));
            assert_eq!(filter.run, None, "no `run`, every run of the instance");
        }
        other => panic!("unexpected call {other:?}"),
    }
    Ok(())
}

/// A page read with `after` starts where the mark says and adds nothing
/// up, so the totals send nothing rather than a number for one page.
async fn a_later_page(rig: FakeRig) -> WeftResult<()> {
    let run = "00000000-0000-0000-0000-000000000002";
    rig.answer_program_call(
        "weft.costs.list",
        json!({ "costs": [
            { "run": run, "instance": "ada", "node": "reply", "service": "openrouter", "amountUsd": 0.5, "paidBy": "platform", "atUnix": 12 }
        ] }),
    );
    let outcome = rig
        .run(&InstanceCostsNode, json!({ "instance": "ada", "limit": 2, "after": { "startedAt": 8, "run": run, "seq": 2, "idx": 0 } }))
        .await
        .ok()?;
    assert_eq!(outcome.outputs["records"].as_array().map(Vec::len), Some(1));
    assert_eq!(outcome.outputs["next"], json!(null));
    for port in ["totalUsd", "unpricedCalls", "count"] {
        assert!(!outcome.outputs.contains_key(port), "'{port}' sends nothing on a later page: {:?}", outcome.outputs);
    }
    match &rig.program_calls()[0].0 {
        ProgramCall::Runs(weft::program::runs::RunCall::Costs { after, .. }) => {
            assert_eq!(after.map(|mark| (mark.started_at, mark.seq, mark.idx)), Some((8, 2, 0)));
        }
        other => panic!("unexpected call {other:?}"),
    }
    Ok(())
}

async fn no_costs(rig: FakeRig) -> WeftResult<()> {
    rig.answer_program_call("weft.costs.list", json!({ "costs": [], "totals": { "count": 0, "usd": 0.0, "unpriced": 0 } }));
    let outcome = rig.run(&InstanceCostsNode, json!({ "instance": "ada", "after": null })).await.ok()?;
    assert_eq!(outcome.outputs["totalUsd"].to_string(), "0.0");
    assert_eq!(outcome.outputs["unpricedCalls"], json!(0));
    assert_eq!(outcome.outputs["next"], json!(null), "the last page names no next one");
    match &rig.program_calls()[0].0 {
        ProgramCall::Runs(weft::program::runs::RunCall::Costs { limit, after, .. }) => {
            assert_eq!((*limit, *after), (200, None), "the widest page from the start when none is given");
        }
        other => panic!("unexpected call {other:?}"),
    }
    Ok(())
}

async fn run_filter(rig: FakeRig) -> WeftResult<()> {
    let run = "00000000-0000-0000-0000-000000000003";
    rig.answer_program_call(
        "weft.costs.list",
        json!({
            "costs": [
                { "run": run, "instance": "ada", "node": "reply", "service": "openrouter", "amountUsd": 0.5, "paidBy": "platform", "atUnix": 10 }
            ],
            "totals": { "count": 1, "usd": 0.5, "unpriced": 0 }
        }),
    );
    let outcome = rig.run(&InstanceCostsNode, json!({ "instance": "ada", "run": run })).await.ok()?;
    assert_eq!(outcome.outputs["totalUsd"], json!(0.5));
    assert_eq!(outcome.outputs["unpricedCalls"], json!(0));
    match &rig.program_calls()[0].0 {
        ProgramCall::Runs(weft::program::runs::RunCall::Costs { filter, .. }) => {
            assert_eq!(filter.run, Some(run.parse::<RunId>().unwrap()));
            assert_eq!(filter.instance.as_ref().map(|i| i.as_str()), Some("ada"));
        }
        other => panic!("unexpected call {other:?}"),
    }
    Ok(())
}

async fn a_bad_run(rig: FakeRig) -> WeftResult<()> {
    for run in ["run-7", ""] {
        let err = rig.run(&InstanceCostsNode, json!({ "instance": "ada", "run": run })).await.failure()?;
        assert!(err.contains("input 'run'"), "{err}");
    }
    assert!(rig.program_calls().is_empty());
    Ok(())
}

async fn a_bad_paid_by(rig: FakeRig) -> WeftResult<()> {
    let err = rig.run(&InstanceCostsNode, json!({ "instance": "ada", "paidBy": "someone" })).await.failure()?;
    assert!(err.contains("paidBy") && err.contains("someone") && err.contains("`instance`"), "{err}");
    assert!(rig.program_calls().is_empty());
    Ok(())
}

/// More calls match than one page holds and the program wrote no
/// `limit`: a program reading `records` gets the newest, and the run's log
/// says it did not get them all; one that only totals has everything.
async fn cut_short(rig: FakeRig) -> WeftResult<()> {
    let run = "00000000-0000-0000-0000-000000000004";
    let answer = json!({
        "costs": [
            { "run": run, "instance": "ada", "node": "reply", "service": "openrouter", "amountUsd": 0.5, "paidBy": "platform", "atUnix": 10 }
        ],
        "totals": { "count": 450, "usd": 9.0, "unpriced": 0 },
        "next": { "startedAt": 9, "run": run, "seq": 4, "idx": 1 }
    });
    rig.answer_program_call("weft.costs.list", answer.clone());
    let outcome = rig.run(&InstanceCostsNode, json!({ "instance": "ada" })).await.ok()?;
    assert_eq!(outcome.outputs["totalUsd"], json!(9.0), "the totals are whole, and nobody reads `records`");

    let reading = rig.fresh();
    reading.wire_output("records");
    reading.answer_program_call("weft.costs.list", answer.clone());
    let outcome = reading.run(&InstanceCostsNode, json!({ "instance": "ada" })).await.ok()?;
    assert_eq!((&outcome.outputs["totalUsd"], &outcome.outputs["count"]), (&json!(9.0), &json!(450)));
    assert_eq!(outcome.outputs["records"].as_array().map(Vec::len), Some(1));
    let said: Vec<String> = reading.logs().into_iter().map(|(_, line)| line).collect();
    assert!(said.iter().any(|line| line.contains("450 calls match") && line.contains("`next`")), "{said:?}");

    // With `limit` written, a page is what the program asked for.
    let paging = rig.fresh();
    paging.wire_output("records");
    paging.answer_program_call("weft.costs.list", answer);
    let outcome = paging.run(&InstanceCostsNode, json!({ "instance": "ada", "limit": 200 })).await.ok()?;
    assert_eq!(outcome.outputs["count"], json!(450));
    Ok(())
}
