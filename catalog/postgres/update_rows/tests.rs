//! PostgresUpdateRows self-tests: the built SQL (layer 1).

use serde_json::{json, Value};

use weft::storage::{wire_weight, MAX_WIRE_VALUE_BYTES};
use weft::{NodeManifest, NodeTest, WeftResult};

use super::super::postgres_execute_query::PostgresExecuteQueryNode;
use super::super::postgres::Answered;
use super::{update_sql, PostgresUpdateRowsNode};

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::basic("builds_a_quoted_update_with_condition", builds),
        NodeTest::basic("only_real_placeholders_are_ports", only_real_placeholders),
        NodeTest::basic(
            "a_trailing_comment_cannot_eat_the_returning",
            a_trailing_comment_cannot_eat_the_returning,
        ),
        NodeTest::basic("changed_rows_past_a_wire_are_capped_and_say_so", capped),
        NodeTest::basic("the_placeholder_pattern_is_postgres_query_s", same_pattern),
    ]
}

/// The compiler finds the placeholders of `where` with the same pattern
/// as Postgres: Query's, which its own test holds to `placeholders()`.
fn same_pattern() -> WeftResult<()> {
    let ours = &PostgresUpdateRowsNode.manifest().placeholders_are_inputs;
    let query = &PostgresExecuteQueryNode.manifest().placeholders_are_inputs;
    assert_eq!(ours.as_ref().map(|p| p.pattern.as_str()), query.as_ref().map(|p| p.pattern.as_str()));
    assert_eq!(ours.as_ref().map(|p| p.setting.as_str()), Some("where"));
    Ok(())
}

fn builds() -> WeftResult<()> {
    let (sql, names) = update_sql("users", &["stage".into()], "email = $email")?;
    assert_eq!(sql, "UPDATE \"users\" SET \"stage\" = $2 WHERE (\nemail = $1\n) RETURNING *");
    assert_eq!(names, vec!["email".to_string()]);
    // Two SET columns after two where ports, one of them read twice:
    // each port binds once, and the SET numbering continues after them.
    let (sql, names) =
        update_sql("users", &["a".into(), "b".into()], "x = $x AND (y = $y OR x2 = $x)")?;
    assert_eq!(
        sql,
        "UPDATE \"users\" SET \"a\" = $3, \"b\" = $4 WHERE (\nx = $1 AND (y = $2 OR x2 = $1)\n) \
         RETURNING *"
    );
    assert_eq!(names, vec!["x".to_string(), "y".to_string()]);
    let (sql, names) = update_sql("users", &["a".into()], "true")?;
    assert_eq!(sql, "UPDATE \"users\" SET \"a\" = $1 WHERE (\ntrue\n) RETURNING *");
    assert!(names.is_empty());
    assert!(update_sql("users", &[], "true").is_err(), "no columns refuses");
    assert!(update_sql("users", &["a".into()], "  ").is_err(), "an empty where refuses");
    assert!(update_sql("users", &["a".into()], "id = $1").is_err(), "a positional $1 refuses");
    assert!(
        update_sql("users", &["a".into()], "true; DROP TABLE users").is_err(),
        "a second statement refuses"
    );
    Ok(())
}

/// A condition ending in a line comment must not be able to reach the
/// `RETURNING *` that follows it. Unwrapped, `-- keep` comments the
/// RETURNING out: the update still happens and the node reports zero
/// changed rows, which is the worst answer available.
fn a_trailing_comment_cannot_eat_the_returning() -> WeftResult<()> {
    let (sql, _) = update_sql("users", &["stage".into()], "email = $email -- keep")?;
    let (_, after_comment) = sql.split_once("-- keep").expect("the comment survives");
    assert!(
        after_comment.contains('\n'),
        "the comment must end at a line break, before RETURNING: {sql}"
    );
    assert!(sql.trim_end().ends_with("RETURNING *"), "{sql}");
    Ok(())
}

/// A `$` inside a string, a dollar-quoted body, a quoted identifier or
/// a comment is SQL, not a port: those stay byte for byte, and only the
/// real `$id` becomes a parameter.
fn only_real_placeholders() -> WeftResult<()> {
    for (condition, kept) in [
        ("note = 'costs $id total' AND id = $id", "note = 'costs $id total' AND id = $1"),
        ("body = $$a $id b$$ AND id = $id", "body = $$a $id b$$ AND id = $1"),
        ("body = $tag$ $id $tag$ AND id = $id", "body = $tag$ $id $tag$ AND id = $1"),
        ("body = E'it\\'s $id' AND id = $id", "body = E'it\\'s $id' AND id = $1"),
        ("\"user's $id\" = $id", "\"user's $id\" = $1"),
        ("id = $id -- don't touch $other", "id = $1 -- don't touch $other"),
    ] {
        let (sql, names) = update_sql("t", &["c".into()], condition)?;
        assert!(sql.contains(kept), "{condition:?} became {sql}");
        assert_eq!(names, vec!["id".to_string()], "{condition:?}");
    }
    Ok(())
}

/// What reading `rows` off the server one at a time leaves.
fn answered(rows: Vec<Value>) -> Answered {
    let mut answered = Answered::default();
    rows.into_iter().for_each(|row| answered.take(row));
    answered
}

/// The update has committed by the time rows come back, so a heavy
/// result is cut, never refused: every row is counted, and only the
/// leading ones that fit a wire are ever kept.
fn capped() -> WeftResult<()> {
    let light = vec![json!({ "id": 1 }), json!({ "id": 2 })];
    let whole = answered(light.clone());
    assert_eq!((whole.rows.clone(), whole.count, whole.over_wire()), (light, 2, None), "rows that fit come back whole");

    let heavy: Vec<_> = (0..3).map(|i| json!({ "id": i, "note": "x".repeat(40 * 1024) })).collect();
    let said = weft::storage::over_wire(&heavy);
    let cut = answered(heavy);
    assert_eq!(cut.rows.len(), 2, "two 40 KB rows fill a wire");
    assert_eq!(cut.count, 3, "the row left out is still counted");
    assert!(said.is_some() && cut.over_wire() == said, "weighed as the whole list would be: {said:?}");
    assert!(wire_weight(&cut.rows) <= MAX_WIRE_VALUE_BYTES);

    // A light row after the one that did not fit is left out too: the
    // kept rows are the leading ones, with no hole.
    let mut holed = answered((0..3).map(|i| json!({ "id": i, "note": "x".repeat(40 * 1024) })).collect());
    holed.take(json!({ "id": 3 }));
    assert_eq!((holed.rows.len(), holed.count), (2, 4));

    let huge = answered(vec![json!({ "note": "x".repeat(MAX_WIRE_VALUE_BYTES) })]);
    assert_eq!((huge.rows.len(), huge.count), (0, 1), "a row no wire carries is left out");
    assert!(huge.over_wire().is_some(), "and said so");
    assert!(huge.first.is_some(), "the first row is there whatever it weighs, for the output that sends it alone");
    Ok(())
}
