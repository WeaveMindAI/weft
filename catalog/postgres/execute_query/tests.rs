//! PostgresExecuteQuery self-tests: the pure parameter/identifier
//! plumbing, the placeholder reading that turns the node's ports into
//! the query's parameters (and the compiler's pattern that must find
//! the same names), what an answered result emits on `rows` and `row`
//! (through the rig's emit check, with the result handed in), and
//! everything the node must refuse BEFORE a dial (fake; the fake rig
//! has no sockets). The query path itself needs a real database and is
//! exercised end to end there.

use async_trait::async_trait;
use serde_json::{json, Value};

use weft::storage::{StorageScope, StoredFile};
use weft::{FakeRig, Node, NodeManifest, NodeMetadata, NodeTest, RunContext, WeftError, WeftResult, WeftType};

use tokio_postgres::config::Host;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{Kind, Type};

use super::super::postgres::{
    self, after_a_step, again, carry, controls_transaction, dial_config, dialed_at, ended, leaves_a_transaction_open, left_alone,
    moment_from_bytes, numeric_from_bytes,
    only_outside_a_transaction, opens_transaction, params_of, placeholders, plan, plan_files, quote_ident, readable, single, spell_parameters, store_rows_given, vector_from_bytes, Carry, Commits, NoRow, Plan, Scalar,
    Ended, Left, Statement, WrittenBy,
};
use super::{answer, emit, PostgresExecuteQueryNode};

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("rows_nothing_reads_never_fail_the_node", rows_nothing_reads),
        NodeTest::fake("a_first_row_too_heavy_is_said", heavy_first_row),
        NodeTest::fake("rows_declared_file_are_stored_as_they_arrive", rows_stored),
        NodeTest::fake("rows_that_cannot_be_stored_store_nothing", rows_not_stored),
        NodeTest::basic("params_map_every_json_shape", params_map),
        NodeTest::basic("a_json_list_binds_as_jsonb_or_as_its_text_by_the_placeholder", json_params),
        NodeTest::basic("only_the_columns_a_node_reads_are_carried", carried_types),
        NodeTest::basic("a_column_it_cannot_read_refuses_with_a_cast_hint", unreadable_column),
        NodeTest::basic("two_columns_of_one_name_refuse_naming_them", same_named_columns),
        NodeTest::basic("a_script_refusal_says_what_already_ran", script_refusals),
        NodeTest::basic("numeric_reads_every_legal_value", numeric_values),
        NodeTest::basic("infinite_dates_and_timestamps_read_as_postgres_spells_them", infinite_moments),
        NodeTest::basic("vectors_read_from_pgvector_binary_form", vector_bytes),
        NodeTest::basic("a_real_reads_back_as_the_number_written", single_floats),
        NodeTest::basic("identifiers_quote_and_refuse_empty", idents),
        NodeTest::basic("placeholders_become_positions_in_first_use_order", placeholder_order),
        NodeTest::basic("placeholders_leave_quotes_comments_and_dollar_bodies_alone", placeholder_quoting),
        NodeTest::basic("placeholders_count_statements_and_refuse_positions", placeholder_statements),
        NodeTest::basic("placeholders_keep_text_in_any_alphabet_as_written", placeholder_unicode),
        NodeTest::basic("plan_reads_the_query_as_a_query_or_a_script", plan_mismatches),
        NodeTest::basic("only_a_statement_that_opens_a_transaction_counts_as_one", opening_statements),
        NodeTest::basic("files_run_in_order_then_the_query_and_a_refusal_names_file_and_statement", file_plans),
        NodeTest::basic("a_file_is_split_where_psql_splits_it_and_what_only_psql_runs_is_refused_by_name", psql_files),
        NodeTest::basic("a_refusal_says_what_really_became_of_the_statements_before_it", what_stays),
        NodeTest::fake("a_file_that_cannot_run_refuses_before_dialing", file_refusals),
        NodeTest::fake("neither_a_query_nor_files_is_refused_by_the_node_types_rule", nothing_to_run),
        NodeTest::basic("a_refusal_names_the_port_not_the_position", spelled_parameters),
        NodeTest::basic("placeholders_and_the_metadata_pattern_agree", pattern_agrees),
        NodeTest::basic("a_result_fills_rows_row_and_count", answers),
        NodeTest::fake("no_rows_sends_an_empty_list_and_closes_row", no_rows),
        NodeTest::fake("no_rows_sends_null_on_a_row_typed_to_admit_it", no_rows_nullable),
        NodeTest::fake("a_declared_record_that_fits_passes", declared_fits),
        NodeTest::fake("a_row_that_does_not_fit_fails_naming_the_field", declared_misfits),
        NodeTest::fake("a_non_numeric_port_refuses_before_dialing", bad_port),
        NodeTest::fake("an_unknown_tls_setting_refuses_before_dialing", bad_tls),
        NodeTest::fake("an_unread_port_refuses_before_dialing", unread_port),
        NodeTest::fake("a_script_with_a_placeholder_still_needs_the_port", script_with_placeholder),
        NodeTest::fake("a_placeholder_without_a_port_refuses_before_dialing", missing_port),
        NodeTest::fake("a_declared_port_that_stayed_silent_is_not_a_refusal", silent_optional_port),
        NodeTest::fake("a_database_that_could_not_be_reached_may_be_tried_again", tried_again),
        NodeTest::basic("only_sql_that_left_nothing_may_run_again", runs_again),
        NodeTest::fake("a_refused_query_fails_the_run_when_error_is_unwired", refused_unwired),
        NodeTest::fake("a_refused_query_comes_out_on_error_when_it_is_wired", refused_wired),
        NodeTest::fake("a_visitor_s_connection_reaches_no_private_database", visitors_private_host),
        NodeTest::fake("the_driver_is_handed_the_checked_addresses_and_the_name", dialed_addresses),
        NodeTest::fake("a_bad_connection_setting_fails_the_run_even_with_error_wired", bad_setting_wired),
        NodeTest::fake("a_mistake_in_the_sql_fails_the_run_even_with_error_wired", sql_mistake_wired),
    ]
}

/// `photo?: String` on a card sent with no photo link: the author said the
/// value may be absent, so the query binds SQL NULL instead of refusing.
/// The refusal is the thing under test, so this asserts the node got
/// PAST the hole check; the dial itself has no socket in a fake rig.
async fn silent_optional_port(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.input_type("photo", weft::WeftType::parse("String").expect("String parses"));
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({
                "account": rig.access("postgres"),
                "query": "INSERT INTO cards (photo) VALUES ($photo)",
            }),
        )
        .await
        .result
        .expect_err("a fake rig has no socket to dial");
    let err = err.to_string();
    assert!(!err.contains("`$photo`"), "the hole check refused a declared port: {err}");
    Ok(())
}

fn placeholder_order() -> WeftResult<()> {
    let p = placeholders("SELECT $b, $a, $b::int FROM t WHERE x = $a")?;
    assert_eq!(p.statements.len(), 1);
    assert_eq!(p.statements[0].sql, "SELECT $1, $2, $1::int FROM t WHERE x = $2");
    assert_eq!(p.statements[0].names, vec!["b", "a"]);
    // No placeholder at all is a plain query.
    let none = placeholders("SELECT 1")?;
    assert_eq!(none.statements, vec![Statement { sql: "SELECT 1".into(), names: vec![] }]);
    // Each statement numbers its own ports from $1, and a port two
    // statements read binds once per statement.
    let two = placeholders("UPDATE t SET n = $n WHERE id = $id; SELECT * FROM t WHERE id = $id")?;
    assert_eq!(two.statements.len(), 2);
    assert_eq!(two.statements[0].sql, "UPDATE t SET n = $1 WHERE id = $2");
    assert_eq!(two.statements[0].names, vec!["n", "id"]);
    assert_eq!(two.statements[1].sql, "SELECT * FROM t WHERE id = $1");
    assert_eq!(two.statements[1].names, vec!["id"]);
    assert_eq!(two.names(), vec!["n", "id"]);
    Ok(())
}

fn placeholder_quoting() -> WeftResult<()> {
    // A `$` inside a string, a quoted identifier, either comment, a
    // dollar-quoted body, or an identifier is SQL, never a parameter;
    // only the real one moves.
    let sql = "SELECT '$not', \"$col\", x$y, E'\\'$no', $$ $body; $$, $fn$ $inner; $fn$ \
               -- $line; \n /* $block; /* nested */ */ FROM t WHERE id = $real";
    let p = placeholders(sql)?;
    assert_eq!(p.statements.len(), 1, "the `;` inside quotes and comments separate nothing");
    let s = &p.statements[0];
    assert_eq!(s.names, vec!["real"], "{}", s.sql);
    assert!(s.sql.ends_with("id = $1"), "{}", s.sql);
    assert!(s.sql.contains("'$not'") && s.sql.contains("\"$col\"") && s.sql.contains("x$y"));
    assert!(s.sql.contains("$$ $body; $$") && s.sql.contains("$fn$ $inner; $fn$"));
    assert!(s.sql.contains("-- $line;") && s.sql.contains("/* $block; /* nested */ */"));
    // Unclosed quoting is a loud error, not a silent parameter.
    assert!(placeholders("SELECT $$ open").is_err());
    assert!(placeholders("SELECT 'open").is_err());
    Ok(())
}

/// What decides whether a pooled connection's session is rolled back
/// before the next run gets it: a statement that opens a transaction,
/// however it is spelled, counts; one that only mentions the word, or
/// ends or chains a transaction a `BEGIN` already opened, does not.
fn opening_statements() -> WeftResult<()> {
    for opens in [
        "BEGIN",
        "begin",
        "BEGIN WORK",
        "BEGIN ISOLATION LEVEL SERIALIZABLE",
        "START TRANSACTION",
        "start transaction read only",
        "  \n\tBEGIN",
        "-- open it\nBEGIN",
        "/* a /* nested */ comment */ BEGIN",
        "/* one */ -- two\n /* three */ START TRANSACTION",
    ] {
        assert!(opens_transaction(opens), "{opens:?} opens a transaction");
    }
    for stays in [
        "SELECT 1",
        "COMMIT",
        "ROLLBACK",
        "END",
        "COMMIT AND CHAIN",
        "DO $$ BEGIN PERFORM 1; END $$",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END",
        "SELECT 'BEGIN'",
        "-- BEGIN\nSELECT 1",
        "/* BEGIN */ SELECT 1",
        "INSERT INTO beginnings (at) VALUES (now())",
        "begins",
        "start_time",
        "",
    ] {
        assert!(!opens_transaction(stays), "{stays:?} opens no transaction");
    }
    // A script's statements are judged one by one, as they are split.
    let Plan::Script { head, last } = plan("CREATE TABLE t (x int); BEGIN; INSERT INTO t VALUES (1)")? else {
        panic!("a script naming no port");
    };
    assert!(head.iter().map(String::as_str).chain([last.as_str()]).any(opens_transaction));
    Ok(())
}

/// `files` become one ordered run: each file's statements, then the
/// query's, each knowing where it was written. What cannot run is
/// refused from the text alone, naming the file and the statement.
fn file_plans() -> WeftResult<()> {
    let files = vec![
        "CREATE TABLE a (x int);\nCREATE TABLE b (y int);".to_string(),
        "-- indexes\nCREATE INDEX a_x ON a (x)".to_string(),
    ];
    let steps = plan_files(&files, Some("INSERT INTO a VALUES ($x); SELECT count(*) FROM a"), Commits::AllOrNothing)?;
    let placed: Vec<(Option<usize>, usize)> = steps.iter().map(|s| (s.file, s.number)).collect();
    assert_eq!(placed, vec![(Some(1), 1), (Some(1), 2), (Some(2), 1), (None, 1), (None, 2)]);
    assert_eq!(steps[1].place(), "file 1 of `files`, statement 2 (`CREATE TABLE b (y int)`)");
    assert_eq!(steps[2].place(), "file 2 of `files`, statement 1 (`CREATE INDEX a_x ON a (x)`)", "past its comment");
    assert_eq!(steps[3].statement.names, vec!["x"], "the query still binds the node's ports");
    assert!(steps[3].place().starts_with("statement 1 of `query`"), "{}", steps[3].place());
    // A long statement is named by how it starts, on one line.
    let long = format!("CREATE TABLE wide (\n  {}\n)", vec!["column_name text"; 12].join(",\n  "));
    let place = plan_files(&[long], None, Commits::AllOrNothing)?[0].place();
    assert!(place.ends_with("...`)") && !place.contains('\n'), "{place}");

    // A file reads no port: the statement is named, with where it goes.
    let err = plan_files(&["SELECT 1; DELETE FROM a WHERE x = $x".to_string()], None, Commits::AllOrNothing)
        .expect_err("a port in a file")
        .to_string();
    assert!(err.contains("file 1 of `files`, statement 2") && err.contains("`$x`") && err.contains("`query`"), "{err}");
    // A mistake in a file's text is named with its file.
    let err = plan_files(&["SELECT 1".to_string(), "SELECT 'open".to_string()], None, Commits::AllOrNothing)
        .expect_err("an unclosed quote")
        .to_string();
    assert!(err.contains("file 2 of `files`"), "{err}");

    // In one transaction a file may not begin or end one; statement by
    // statement it may.
    let own = vec!["CREATE TABLE a (x int)".to_string(), "BEGIN; INSERT INTO a VALUES (1); COMMIT".to_string()];
    let err = plan_files(&own, None, Commits::AllOrNothing).expect_err("its own BEGIN").to_string();
    assert!(err.contains("file 2 of `files`, statement 1 (`BEGIN`)") && err.contains("per_statement"), "{err}");
    assert_eq!(plan_files(&own, None, Commits::PerStatement)?.len(), 4);
    for controls in ["BEGIN", "start transaction", "COMMIT", "End", "ROLLBACK", "abort", "/* x */ commit"] {
        assert!(controls_transaction(controls), "{controls:?} begins or ends a transaction");
    }
    for stays in ["ROLLBACK TO SAVEPOINT s", "rollback to s", "SAVEPOINT s", "SELECT 'commit'", "DO $$ BEGIN NULL; END $$"] {
        assert!(!controls_transaction(stays), "{stays:?} does neither");
    }
    assert!(Commits::named("sometimes").expect_err("not a setting").to_string().contains("all_or_nothing"));
    Ok(())
}

/// A file written for `psql -f`: a `;` inside parentheses or inside a
/// routine's `BEGIN ATOMIC ... END` body belongs to its statement, and
/// what only psql can run is refused naming it and the way to a file
/// this node runs.
fn psql_files() -> WeftResult<()> {
    let statements = |sql: &str| -> WeftResult<Vec<String>> {
        Ok(placeholders(sql)?.statements.into_iter().map(|statement| statement.sql).collect())
    };
    // A rule's several actions, in parentheses.
    let rule = "CREATE RULE r AS ON INSERT TO a DO ALSO (INSERT INTO log VALUES (1); NOTIFY a)";
    assert_eq!(statements(&format!("{rule};\nSELECT 1;"))?, vec![rule, "SELECT 1"]);
    // A routine's body in SQL, a CASE inside it ending with its own END.
    let body = "CREATE OR REPLACE FUNCTION f(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC\n  \
                SELECT 1;\n  SELECT CASE WHEN x > 0 THEN 1 ELSE 2 END;\nEND";
    assert_eq!(statements(&format!("{body};\nSELECT 2"))?, vec![body, "SELECT 2"]);
    let procedure = "create procedure p() begin atomic insert into a values (1); insert into a values (2); end";
    assert_eq!(statements(&format!("{procedure}; select 3"))?, vec![procedure, "select 3"]);
    // Only a routine has such a body: a file's own BEGIN ... END is two
    // statements with what is between them.
    assert_eq!(statements("BEGIN; INSERT INTO a VALUES (1); END;")?, vec!["BEGIN", "INSERT INTO a VALUES (1)", "END"]);
    assert_eq!(statements("CREATE TABLE begin_log (x int); SELECT 1")?.len(), 2);

    // The two lines a recent pg_dump writes around a dump are skipped.
    let dumped = "\\restrict abc123\nCREATE TABLE a (x int);\nINSERT INTO a VALUES (1);\n\\unrestrict abc123\n";
    assert_eq!(statements(dumped)?, vec!["CREATE TABLE a (x int)", "INSERT INTO a VALUES (1)"]);
    // Rows fed on the lines after a COPY: named, with the dump that works.
    let copied = "CREATE TABLE a (x text);\nCOPY public.a (x) FROM stdin;\nit's\n\\.\n";
    let err = plan_files(&[copied.to_string()], None, Commits::AllOrNothing).expect_err("rows only psql sends").to_string();
    for part in ["file 1 of `files`", "`COPY ... FROM stdin`", "--inserts", "--column-inserts"] {
        assert!(err.contains(part), "the refusal names {part}: {err}");
    }
    assert_eq!(statements("COPY a TO stdout; COPY a FROM '/tmp/rows'")?.len(), 2, "any other COPY is the server's");
    // Any other psql command is named as it is written.
    let err = plan_files(&["SELECT 1;".to_string(), "  \\connect other\nSELECT 2;".to_string()], None, Commits::PerStatement)
        .expect_err("a psql command")
        .to_string();
    assert!(err.contains("file 2 of `files`") && err.contains("`\\connect other`") && err.contains("psql command"), "{err}");
    // A backslash anywhere else is SQL.
    assert_eq!(statements("SELECT E'a\\nb', '\n\\.' ; SELECT 'x' \\\\ 2")?.len(), 2);

    // An empty file is said to be one, and where.
    let err = plan_files(&["SELECT 1".to_string(), "-- nothing yet\n".to_string()], None, Commits::AllOrNothing)
        .expect_err("an empty file")
        .to_string();
    assert!(err.contains("file 2 of `files` is empty") && !err.contains("query"), "{err}");
    assert!(placeholders(" ").expect_err("an empty query").to_string().contains("the query is empty"));
    Ok(())
}

/// What a refusal says of the statements before the one refused holds
/// for a file that opened its own transaction, and a statement Postgres
/// runs only outside one is sent to the setting that runs it.
fn what_stays() -> WeftResult<()> {
    assert!(!leaves_a_transaction_open(["CREATE TABLE a (x int)", "INSERT INTO a VALUES (1)"]));
    assert!(leaves_a_transaction_open(["CREATE TABLE a (x int)", "BEGIN", "INSERT INTO a VALUES (1)"]));
    assert!(!leaves_a_transaction_open(["BEGIN", "INSERT INTO a VALUES (1)", "COMMIT", "SELECT 1"]));
    assert!(leaves_a_transaction_open(["BEGIN", "COMMIT", "start transaction", "ROLLBACK TO s"]));
    let inside = only_outside_a_transaction(Some(&tokio_postgres::error::SqlState::ACTIVE_SQL_TRANSACTION));
    assert!(inside.contains("per_statement") && inside.contains("outside a transaction"), "{inside}");
    assert_eq!(only_outside_a_transaction(Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE)), "");
    assert_eq!(only_outside_a_transaction(None), "");
    Ok(())
}

/// A run with `files` is refused from its text before anything is
/// dialed, and one that can run reaches the dial (the fake rig has no
/// sockets, so failing there proves the files were accepted).
async fn file_refusals(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({ "account": rig.access("postgres"), "files": ["CREATE TABLE a (x int)", "COMMIT; SELECT 1"] }),
        )
        .await
        .result
        .expect_err("a file that ends the transaction around it")
        .to_string();
    assert!(err.contains("file 2 of `files`, statement 1 (`COMMIT`)"), "{err}");
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({
                "account": rig.access("postgres"),
                "files": ["CREATE TABLE a (x int)", "COMMIT; SELECT 1"],
                "transaction": "per_statement",
            }),
        )
        .await
        .result
        .expect_err("the fake rig has no database to dial")
        .to_string();
    assert!(!err.contains("of `files`"), "the files themselves were accepted: {err}");
    Ok(())
}

/// With neither `query` nor `files` the node type's own rule refuses
/// the run, as the build would.
async fn nothing_to_run(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    let err = rig
        .run(&PostgresExecuteQueryNode, json!({ "account": rig.access("postgres") }))
        .await
        .result
        .expect_err("nothing to run")
        .to_string();
    assert!(err.contains("has nothing to run") && err.contains("`files`"), "{err}");
    Ok(())
}

fn placeholder_statements() -> WeftResult<()> {
    let script = placeholders("CREATE TABLE a (x int);\nCREATE TABLE b (y int);\n")?;
    assert_eq!(script.statements.len(), 2, "a trailing `;` counts no empty statement");
    assert_eq!(placeholders("DO $$ BEGIN NULL; END $$;")?.statements.len(), 1);
    let err = placeholders("SELECT * FROM t WHERE id = $1").expect_err("positions are gone").to_string();
    assert!(err.contains("$1") && err.contains("Declare the port"), "{err}");
    // A name that could never be a port is the same refusal.
    let err = placeholders("SELECT * FROM t WHERE id = $1st").expect_err("not a port name").to_string();
    assert!(err.contains("$1st"), "{err}");
    // In a SCRIPT that binds no port nothing is renumbered, so `$1` is
    // the author's own (a PREPARE) and stays.
    let script = placeholders("PREPARE find AS SELECT * FROM t WHERE id = $1; EXECUTE find(3)")?;
    assert_eq!(script.statements.len(), 2);
    assert!(
        script.statements[0].sql.contains("$1") && script.names().is_empty(),
        "{}",
        script.statements[0].sql
    );
    // A script that binds a port cannot also carry a `$1`.
    let err = placeholders("INSERT INTO t VALUES ($x); PREPARE f AS SELECT $1")
        .expect_err("mixed")
        .to_string();
    assert!(err.contains("mixes") && err.contains("$1"), "{err}");
    // Nothing to run is a refusal, not an empty answer.
    let err = placeholders("-- fill this in later").expect_err("an empty query is refused").to_string();
    assert!(err.contains("empty"), "{err}");
    Ok(())
}

/// Text in any alphabet around a placeholder, inside quotes, comments
/// and dollar bodies, and as the character after an `E'...'` escape,
/// comes through byte for byte, and a non-breaking space is whitespace.
fn placeholder_unicode() -> WeftResult<()> {
    let p = placeholders("SELECT 'café ☕', \"naïve\" FROM t WHERE nom = $nom AND ville = 'Zürich'")?;
    assert_eq!(p.statements[0].sql, "SELECT 'café ☕', \"naïve\" FROM t WHERE nom = $1 AND ville = 'Zürich'");
    assert_eq!(p.statements[0].names, vec!["nom"]);
    let p = placeholders("-- 日本語 $no;\nSELECT $$ 🎉; $$, E'\\é$no', /* ü /* ß */ */ $ja; SELECT $ja")?;
    assert_eq!(p.statements.len(), 2);
    assert_eq!(p.statements[0].sql, "-- 日本語 $no;\nSELECT $$ 🎉; $$, E'\\é$no', /* ü /* ß */ */ $1");
    assert_eq!(p.statements[0].names, vec!["ja"]);
    assert_eq!(p.statements[1].sql, "SELECT $1");
    // A statement of nothing but a no-break space and a comment is none.
    assert_eq!(placeholders("SELECT 1;\u{a0}/* été */;")?.statements.len(), 1);
    assert_eq!(placeholders("\u{3000}SELECT ‘x’\u{a0}")?.statements[0].sql, "SELECT ‘x’");
    assert!(placeholders("SELECT 'é").is_err(), "an unclosed quote after text in another alphabet");
    Ok(())
}

fn plan_mismatches() -> WeftResult<()> {
    assert_eq!(
        plan("UPDATE t SET n = $n WHERE id = $id")?,
        Plan::Query {
            sql: "UPDATE t SET n = $1 WHERE id = $2".into(),
            names: vec!["n".into(), "id".into()],
        },
        "the ports bind in placeholder order, whatever order they arrived in"
    );
    assert_eq!(
        plan("CREATE TABLE a (x int); CREATE TABLE b (y int)")?,
        Plan::Script {
            head: vec!["CREATE TABLE a (x int)".into()],
            last: "CREATE TABLE b (y int)".into(),
        },
        "no port named anywhere: the leading statements go whole, the last one alone so \
         its rows come back typed"
    );
    assert_eq!(
        plan("CREATE TABLE a (x int); INSERT INTO a VALUES ($x)")?,
        Plan::Steps(vec![
            Statement { sql: "CREATE TABLE a (x int)".into(), names: vec![] },
            Statement { sql: "INSERT INTO a VALUES ($1)".into(), names: vec!["x".into()] },
        ]),
        "a port named in a script: statement by statement, each with its own ports"
    );
    Ok(())
}

/// Encoding a parameter against a column type is what proves the
/// binding: a wrong one refuses here exactly as Postgres would. A
/// count of parameters would pass whatever the bindings were.
fn binds(value: serde_json::Value, ty: &Type) -> bool {
    let mut buf = bytes::BytesMut::new();
    params_of(&[value])[0].to_sql_checked(ty, &mut buf).is_ok()
}

fn params_map() -> WeftResult<()> {
    assert!(binds(json!(true), &Type::BOOL), "a bool binds as bool");
    assert!(binds(json!("text"), &Type::TEXT), "a string binds as text");
    assert!(binds(json!({ "a": 1 }), &Type::JSONB), "an object binds as jsonb");

    // A string binds against ANY column, in text format, so a cast
    // placeholder (`$when::timestamptz`) and a uuid column both take
    // it as Postgres takes a quoted literal: the bytes sent are the
    // text itself.
    for ty in [Type::TIMESTAMPTZ, Type::UUID, Type::NUMERIC, Type::JSONB, Type::DATE] {
        assert!(binds(json!("2024-05-01T10:00:00Z"), &ty), "a string binds to a {ty} column");
    }
    let mut buf = bytes::BytesMut::new();
    let text = params_of(&[json!("2024-05-01T10:00:00Z")]).remove(0);
    text.to_sql_checked(&Type::TIMESTAMPTZ, &mut buf).expect("binds");
    assert_eq!(&buf[..], b"2024-05-01T10:00:00Z", "sent as text, parsed by the database");
    assert!(matches!(text.encode_format(&Type::TIMESTAMPTZ), tokio_postgres::types::Format::Text));
    assert!(matches!(params_of(&[json!(1)]).remove(0).encode_format(&Type::INT4), tokio_postgres::types::Format::Binary), "numbers stay binary");

    // A number binds to the column it meets, because that is what the
    // author wrote it for. `id serial primary key` is int4, so a rule
    // that bound whole numbers as int8 alone would refuse the single
    // commonest query there is (`WHERE id = $1`).
    for ty in [Type::INT2, Type::INT4, Type::INT8, Type::FLOAT4, Type::FLOAT8] {
        assert!(binds(json!(7), &ty), "a whole number binds to a {ty} column");
    }
    assert!(binds(json!(4.5), &Type::FLOAT8), "a fractional number binds as float8");

    // A value the column cannot hold is REFUSED, never wrapped: an id
    // that arrived truncated would match or overwrite a different row.
    assert!(!binds(json!(70_000), &Type::INT2), "a value past int2 refuses");
    assert!(!binds(json!(4.5), &Type::INT4), "a fraction is not a whole number");

    // An id past what a float can hold exactly keeps its value.
    let exact = 9_007_199_254_740_993_i64; // 2^53 + 1
    let mut buf = bytes::BytesMut::new();
    params_of(&[json!(exact)])[0]
        .to_sql_checked(&Type::INT8, &mut buf)
        .expect("binds as int8");
    assert_eq!(i64::from_be_bytes(buf[..].try_into().expect("8 bytes")), exact);
    Ok(())
}

/// pgvector's types, as the driver describes a column of one: an
/// extension type, known by name, with whatever id the database gave it.
fn extension_type(name: &str) -> Type {
    Type::new(name.into(), 16_385, Kind::Simple, "public".into())
}

/// A JSON list or object binds by the placeholder it meets: jsonb against
/// json and jsonb, its JSON text against anything else (which is how a
/// list of numbers writes a pgvector column), and a refusal against a
/// Postgres array, as before.
fn json_params() -> WeftResult<()> {
    let list = params_of(&[json!([0.1, 0.2, 3])]).remove(0);
    let mut buf = bytes::BytesMut::new();
    list.to_sql_checked(&extension_type("vector"), &mut buf).expect("binds to a vector");
    assert_eq!(&buf[..], b"[0.1,0.2,3]", "sent as the text pgvector parses");
    assert!(matches!(list.encode_format(&extension_type("vector")), tokio_postgres::types::Format::Text));

    let mut buf = bytes::BytesMut::new();
    list.to_sql_checked(&Type::JSONB, &mut buf).expect("binds to jsonb");
    assert_eq!(buf[0], 1, "jsonb's binary form opens with its version byte");
    assert_eq!(&buf[1..], b"[0.1,0.2,3]");
    assert!(matches!(list.encode_format(&Type::JSONB), tokio_postgres::types::Format::Binary));
    assert!(binds(json!({ "a": 1 }), &Type::JSON), "an object binds as json");

    for ty in [Type::INT4_ARRAY, Type::TEXT_ARRAY] {
        let mut buf = bytes::BytesMut::new();
        let Err(err) = params_of(&[json!([1, 2])])[0].to_sql_checked(&ty, &mut buf) else {
            panic!("a list is not a {ty} column's text");
        };
        assert!(err.to_string().contains("{1,2,3}"), "names the form that binds: {err}");
    }
    assert!(binds(json!("{1,2}"), &Type::INT4_ARRAY), "the array's own text, as a string, binds");
    Ok(())
}

/// What a node can read is decided by the column's type alone, and
/// pgvector's types by their name.
fn carried_types() -> WeftResult<()> {
    assert_eq!(carry(&Type::TEXT), Some(Carry::One(Scalar::Text)));
    assert_eq!(carry(&Type::VARCHAR), Some(Carry::One(Scalar::Text)));
    assert_eq!(carry(&Type::JSONB), Some(Carry::One(Scalar::Json)));
    assert_eq!(carry(&Type::INT4_ARRAY), Some(Carry::List(Scalar::Int4)));
    assert_eq!(carry(&Type::TIMESTAMPTZ_ARRAY), Some(Carry::List(Scalar::Timestamptz)));
    assert_eq!(carry(&extension_type("vector")), Some(Carry::Vector));
    assert_eq!(carry(&extension_type("halfvec")), Some(Carry::HalfVector));
    assert_eq!(carry(&extension_type("sparsevec")), None, "sparsevec is not read");
    assert_eq!(carry(&Type::POINT), None);
    assert_eq!(carry(&Type::INTERVAL), None);
    let vectors = Type::new("_vector".into(), 16_390, Kind::Array(extension_type("vector")), "public".into());
    assert_eq!(carry(&vectors), None, "an array of vectors is not read");
    // An enum travels as its label's text, and the extension types the
    // driver reads as a string are known by name.
    let mood = Type::new("mood".into(), 16_500, Kind::Enum(vec!["sad".into(), "ok".into()]), "public".into());
    assert_eq!(carry(&mood), Some(Carry::One(Scalar::Text)), "an enum reads as text");
    let moods = Type::new("_mood".into(), 16_501, Kind::Array(mood), "public".into());
    assert_eq!(carry(&moods), Some(Carry::List(Scalar::Text)), "an array of an enum reads as a list of text");
    for name in ["citext", "ltree", "lquery", "ltxtquery"] {
        assert_eq!(carry(&extension_type(name)), Some(Carry::One(Scalar::Text)), "{name} reads as text");
    }
    Ok(())
}

/// A query whose answer holds a column no node can read is refused
/// before it runs, as the author's mistake, naming the cast that fixes
/// it in their own query.
fn unreadable_column() -> WeftResult<()> {
    let sparse = extension_type("sparsevec");
    let fine = readable([("id", &Type::INT4), ("embedding", &extension_type("vector"))]);
    assert!(fine.is_ok(), "every column is carried");
    let err = readable([("id", &Type::INT4), ("weights", &sparse)]).expect_err("sparsevec refuses").refusal(WrittenBy::Author);
    assert!(matches!(err, WeftError::Input(_)), "the program's mistake: {err:?}");
    let err = err.to_string();
    assert!(err.contains("'weights'") && err.contains("sparsevec"), "{err}");
    assert!(err.contains("before it ran") && err.contains("\"weights\"::text"), "{err}");
    Ok(())
}

/// `SELECT a.id, b.id` answers two columns named `id`, and a row keyed
/// by column name would keep only the second: refused before it runs,
/// naming the column and the fix, wherever the statement sits.
fn same_named_columns() -> WeftResult<()> {
    let columns = || readable([("id", &Type::INT4), ("name", &Type::TEXT), ("id", &Type::INT4)]);
    let twice = columns().expect_err("two columns named id refuse");
    for err in [twice.refusal(WrittenBy::Author), twice.in_script(), twice.in_step(2)] {
        assert!(matches!(err, WeftError::Input(_)), "the program's mistake: {err:?}");
        let err = err.to_string();
        assert!(err.contains("two columns named 'id'") && err.contains("before it ran"), "{err}");
        assert!(err.contains("AS b_id") && !err.contains("::text"), "the fix is a name, not a cast: {err}");
    }
    assert!(readable([("id", &Type::INT4), ("ID", &Type::INT4)]).is_ok(), "names differ by case, as Postgres keeps them");
    Ok(())
}

/// A script's last statement is prepared after the statements before it
/// ran, so its refusal says they ran; a statement of a script run in one
/// transaction says which one it was and that the transaction rolled
/// back.
fn script_refusals() -> WeftResult<()> {
    let column = readable([("id", &Type::INT4), ("weights", &extension_type("sparsevec"))]).expect_err("sparsevec refuses");

    let err = column.in_script();
    assert!(matches!(err, WeftError::Input(_)), "the program's mistake: {err:?}");
    let err = err.to_string();
    assert!(err.contains("already ran") && err.contains("the last one was refused before it ran"), "{err}");
    assert!(err.contains("'weights'") && err.contains("sparsevec") && err.contains("\"weights\"::text"), "{err}");
    assert!(!err.contains("the statement was refused"), "not as if nothing ran: {err}");

    let err = column.in_step(3);
    assert!(matches!(err, WeftError::Input(_)), "the program's mistake: {err:?}");
    let err = err.to_string();
    assert!(err.contains("statement 3 of the script") && err.contains("the transaction was rolled back"), "{err}");
    assert!(err.contains("'weights'") && err.contains("sparsevec") && err.contains("\"weights\"::text"), "{err}");
    Ok(())
}

/// The bytes of a hex string, for a value as a real server sent it.
fn hex(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex")).collect()
}

/// `numeric` in binary form maps for every legal value: the bytes are
/// what `numeric_send` answered on a Postgres 17 server for each value.
fn numeric_values() -> WeftResult<()> {
    for (sent, value) in [
        ("0000000000000000", json!(0.0)),
        ("00010000000000000001", json!(1.0)),
        ("000200004000000100011388", json!(-1.5)),
        ("0003000100000003000109291a7c", json!(12345.678)),
        ("0001ffff000000040001", json!(0.0001)),
        ("0001fffb000000140001", json!(1e-20)),
        // 34 significant digits, past what a fixed-point decimal holds:
        // the nearest double.
        (
            "000a000800000001000109291a85007b11d722c509291a85007b1388",
            json!(123456789012345678901234567890123.5),
        ),
        // NaN, Infinity, -Infinity: no JSON number, so null.
        ("00000000c0000000", Value::Null),
        ("00000000d0000020", Value::Null),
        ("00000000f0000020", Value::Null),
        // 1 with weight 100 is 10^400, past a double's range.
        ("00010064000000000001", Value::Null),
    ] {
        assert_eq!(numeric_from_bytes(&hex(sent)), Ok(value), "{sent}");
    }
    assert!(numeric_from_bytes(&hex("000100")).is_err(), "shorter than the header");
    assert!(numeric_from_bytes(&hex("0002000000000000")).is_err(), "fewer digits than declared");
    assert!(numeric_from_bytes(&hex("00010000000000002710")).is_err(), "a digit past 9999");
    Ok(())
}

/// Postgres stores `infinity` and `-infinity` in a date or a timestamp as
/// the ends of its integer; they read as those words, and every other
/// value as before.
fn infinite_moments() -> WeftResult<()> {
    let read = |ty: &Type, raw: &[u8]| moment_from_bytes(ty, raw).map_err(|e| e.to_string());
    for ty in [Type::TIMESTAMPTZ, Type::TIMESTAMP] {
        assert_eq!(read(&ty, &hex("7fffffffffffffff")).as_deref(), Ok("infinity"), "{ty}");
        assert_eq!(read(&ty, &hex("8000000000000000")).as_deref(), Ok("-infinity"), "{ty}");
    }
    assert_eq!(read(&Type::DATE, &hex("7fffffff")).as_deref(), Ok("infinity"));
    assert_eq!(read(&Type::DATE, &hex("80000000")).as_deref(), Ok("-infinity"));
    // Microseconds and days since 2000-01-01.
    assert_eq!(read(&Type::TIMESTAMPTZ, &0i64.to_be_bytes()).as_deref(), Ok("2000-01-01T00:00:00+00:00"));
    assert_eq!(read(&Type::TIMESTAMP, &1_500_000i64.to_be_bytes()).as_deref(), Ok("2000-01-01 00:00:01.500"));
    assert_eq!(read(&Type::DATE, &(-1i32).to_be_bytes()).as_deref(), Ok("1999-12-31"));
    Ok(())
}

/// pgvector's binary form: the dimension count, 16 unused bits, then
/// each element big-endian (a float for a vector, a half for a halfvec).
fn vector_bytes() -> WeftResult<()> {
    let mut raw = vec![0, 3, 0, 0];
    for v in [1.0f32, -2.5, 0.1] {
        raw.extend_from_slice(&v.to_be_bytes());
    }
    assert_eq!(vector_from_bytes(&raw, false), Ok(vec![1.0, -2.5, 0.1]));
    assert_eq!(vector_from_bytes(&[0, 0, 0, 0], false), Ok(vec![]), "no dimensions is an empty list");

    // 1.0, -2.5, the smallest subnormal half, 65504 (the largest half).
    let raw = [0, 4, 0, 0, 0x3c, 0x00, 0xc1, 0x00, 0x00, 0x01, 0x7b, 0xff];
    assert_eq!(vector_from_bytes(&raw, true), Ok(vec![1.0, -2.5, 2f32.powi(-24), 65504.0]));
    // 0x2e66 is the half nearest 0.1.
    assert_eq!(vector_from_bytes(&[0, 1, 0, 0, 0x2e, 0x66], true), Ok(vec![0.099975586]));

    // A length that disagrees with the declared dimensions is refused,
    // never read partly.
    assert!(vector_from_bytes(&[0, 3], false).is_err(), "shorter than the header");
    assert!(vector_from_bytes(&[0, 2, 0, 0, 0, 0, 0, 0], false).is_err(), "one float short");
    assert!(vector_from_bytes(&[0, 1, 0, 0, 0x3c, 0x00, 0x3c], true).is_err(), "a stray byte");
    assert!(vector_from_bytes(&[0xff, 0xff, 0, 0], false).is_err(), "a negative dimension count");
    Ok(())
}

/// A real comes back written the shortest way that is the same float,
/// not widened to a double's digits.
fn single_floats() -> WeftResult<()> {
    assert_eq!(single(0.1), json!(0.1));
    assert_eq!(single(-2.5), json!(-2.5));
    assert_eq!(single(1e-7), json!(1e-7));
    assert_eq!(single(f32::NAN), Value::Null, "JSON has no NaN");
    Ok(())
}

fn idents() -> WeftResult<()> {
    assert_eq!(quote_ident("users")?, "\"users\"");
    assert_eq!(quote_ident("we\"ird")?, "\"we\"\"ird\"");
    assert!(quote_ident("  ").is_err(), "an empty identifier refuses");
    Ok(())
}

/// The connection fields every dial needs, so each refusal test
/// varies exactly the one field it is about.
fn connection(rig: &FakeRig) {
    rig.connection_value("postgres", "host", "db.example.com");
    rig.connection_value("postgres", "database", "app");
    rig.connection_value("postgres", "user", "postgres");
    rig.connection_value("postgres", "password", "secret");
}

async fn run_query(rig: &FakeRig) -> weft::RigOutcome {
    rig.run(
        &PostgresExecuteQueryNode,
        json!({
            "account": rig.access("postgres"),
            "query": "SELECT 1",
        }),
    )
    .await
}

async fn bad_port(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("postgres", "port", "not-a-number");
    let err = run_query(&rig).await.result.expect_err("a bad port must refuse").to_string();
    assert!(err.contains("port is not a number"), "{err}");
    Ok(())
}

async fn unread_port(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({ "account": rig.access("postgres"), "query": "SELECT 1", "who": "u1" }),
        )
        .await
        .result
        .expect_err("a wired port the SQL never reads must refuse")
        .to_string();
    assert!(err.contains("`who`") && err.contains("never reads"), "{err}");
    Ok(())
}

/// A script that names a port binds it like a single query does, so
/// the port has to arrive; with it missing the refusal names it, and
/// nothing is dialed either way (the fake rig has no sockets, so a
/// plan that passed the port check fails at the dial, which proves
/// the script was accepted).
async fn script_with_placeholder(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({
                "account": rig.access("postgres"),
                "query": "CREATE TABLE a (x int); INSERT INTO a VALUES ($x)",
            }),
        )
        .await
        .result
        .expect_err("the named port must arrive")
        .to_string();
    assert!(err.contains("`$x`") && err.contains("declare"), "{err}");
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({
                "account": rig.access("postgres"),
                "query": "CREATE TABLE a (x int); INSERT INTO a VALUES ($x)",
                "x": 1,
            }),
        )
        .await
        .result
        .expect_err("the fake rig has no database to dial")
        .to_string();
    assert!(!err.contains("script"), "the script itself was accepted: {err}");
    Ok(())
}

/// A `$name` the ports never carried is named, with the header to
/// write. The mirror of `unread_port`.
async fn missing_port(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({
                "account": rig.access("postgres"),
                "query": "SELECT * FROM users WHERE id = $userId",
            }),
        )
        .await
        .result
        .expect_err("a placeholder with no port must refuse")
        .to_string();
    assert!(err.contains("`$userId`") && err.contains("declare"), "{err}");
    Ok(())
}

async fn bad_tls(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("postgres", "sslmode", "sometimes");
    let err = run_query(&rig).await.result.expect_err("a bad TLS setting must refuse").to_string();
    assert!(err.contains("TLS setting"), "{err}");
    Ok(())
}

/// A database refusal in the author's own words. Postgres counts
/// parameters; the author named them, and the number it prints appears
/// nowhere in their file. The one that costs the most time is a
/// parameter the server cannot place: it fails at run time, deep in
/// whatever loop was running, and the fix (a cast) is not guessable
/// from the text.
fn spelled_parameters() -> WeftResult<()> {
    let names: Vec<String> = ["id", "rude", "sure", "reason"].iter().map(|s| s.to_string()).collect();

    let cannot_place = spell_parameters(
        "db error: ERROR: could not determine data type of parameter $4",
        &names,
    );
    assert!(cannot_place.contains("$reason"), "{cannot_place}");
    assert!(!cannot_place.contains("$4"), "the number is replaced, not appended: {cannot_place}");
    assert!(cannot_place.contains("::text"), "the fix is named: {cannot_place}");

    // The other spelling, from a message about the VALUE rather than
    // the SQL. Same answer, so the author never meets a bare number.
    let serializing = spell_parameters("error serializing parameter 2", &names);
    assert_eq!(serializing, "error serializing parameter $rude");

    // A number that is not a parameter index stays exactly as written:
    // a dollar-quoted body, a position past the end, a plain count.
    let untouched = spell_parameters("syntax error near $$ and $9, 3 rows", &names);
    assert_eq!(untouched, "syntax error near $$ and $9, 3 rows");

    // Nothing named means nothing to say back, and the message has to
    // survive that unchanged rather than come out mangled.
    let no_ports = spell_parameters("ERROR: relation \"cards\" does not exist", &[]);
    assert_eq!(no_ports, "ERROR: relation \"cards\" does not exist");
    Ok(())
}

/// A database that hangs up on every connection, so the failure is the
/// connection's, an outcome of this run, which is what both `_error`
/// tests read.
async fn refused_query(rig: &FakeRig) -> weft::RigOutcome {
    connection(rig);
    rig.connection_value("postgres", "host", "127.0.0.1");
    rig.connection_value("postgres", "port", &rig.hang_up_server().to_string());
    rig.connection_value("postgres", "sslmode", "disable");
    run_query(rig).await
}

async fn refused_unwired(rig: FakeRig) -> WeftResult<()> {
    let err = refused_query(&rig).await.failure()?;
    assert!(err.contains("postgres: connect"), "{err}");
    Ok(())
}

/// Nothing was sent to a database that hung up on the sign-in, so a
/// program's `_retry` may follow.
async fn tried_again(rig: FakeRig) -> WeftResult<()> {
    rig.with_retry();
    let failed = refused_query(&rig).await.result.expect_err("nobody answers");
    assert!(failed.temporary().is_some_and(weft::retry::Temporary::is_refusal), "{failed:?}");
    assert_eq!(rig.would_repeat(), None);
    Ok(())
}

/// A failure that may pass lets the SQL run again only when nothing it did
/// can have stayed.
fn runs_again() -> WeftResult<()> {
    let turned_away = ended(Some(&SqlState::T_R_DEADLOCK_DETECTED), false);
    assert_eq!(turned_away, Some(Ended::TurnedAway));
    let lost = ended(None, true);
    assert_eq!((lost, ended(Some(&SqlState::ADMIN_SHUTDOWN), false)), (Some(Ended::Lost), Some(Ended::Lost)));
    for stays in [ended(Some(&SqlState::UNIQUE_VIOLATION), false), ended(Some(&SqlState::DISK_FULL), true), ended(None, false)] {
        assert_eq!(stays, None, "it fails the same way again");
    }

    let nothing_done = |ended, left| again(ended, left).map(|fact| fact.is_refusal());
    assert_eq!(nothing_done(turned_away, Left::Nothing), Some(true));
    assert_eq!(nothing_done(lost, Left::Nothing), Some(true), "a transaction nobody committed");
    assert_eq!(nothing_done(turned_away, Left::NothingIfTurnedAway), Some(true));
    assert_eq!(nothing_done(lost, Left::NothingIfTurnedAway), Some(false), "the commit may have gone through");
    assert_eq!(nothing_done(turned_away, Left::Unknown), None);
    assert_eq!(nothing_done(lost, Left::Unknown), Some(false));
    assert_eq!(nothing_done(None, Left::Nothing), None);

    for whole in ["SELECT 1", "-- why\nupdate t set a = 1", "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x"] {
        assert_eq!(left_alone(whole), Left::NothingIfTurnedAway, "{whole}");
    }
    for on_its_way in ["CALL settle()", "DO $$ BEGIN COMMIT; END $$", "CREATE INDEX CONCURRENTLY i ON t (a)"] {
        assert_eq!(left_alone(on_its_way), Left::Unknown, "{on_its_way}");
    }
    assert_eq!(after_a_step(["INSERT INTO t VALUES ($1)", "SELECT 1"]).0, Left::Nothing);
    assert_eq!(after_a_step(["INSERT INTO t VALUES ($1)", "COMMIT", "SELECT 1"]).0, Left::Unknown);
    Ok(())
}

async fn refused_wired(rig: FakeRig) -> WeftResult<()> {
    rig.wire_output("_error");
    let outcome = refused_query(&rig).await.ok()?;
    let error = outcome.output("_error")?.as_str().expect("error is a string").to_string();
    assert!(error.contains("postgres: connect"), "{error}");
    assert!(!outcome.outputs.contains_key("rows") && !outcome.outputs.contains_key("count"));
    Ok(())
}

/// The same database, typed by a visitor into their own connection: it
/// is refused before anything is dialed, by name, by number and as a unix
/// socket, and the program's own list opens it.
async fn visitors_private_host(rig: FakeRig) -> WeftResult<()> {
    rig.visitor_connection("postgres");
    let err = refused_query(&rig).await.failure()?;
    let port = rig.stored_connection_values("postgres")["port"].clone();
    assert!(err.contains(&format!("private_hosts = [\"127.0.0.1:{port}\"]")), "{err}");
    rig.connection_value("postgres", "host", "localhost");
    let err = run_query(&rig).await.failure()?;
    assert!(err.contains(&format!("private_hosts = [\"localhost:{port}\"]")), "{err}");
    rig.connection_value("postgres", "host", "/run/postgresql");
    let err = run_query(&rig).await.failure()?;
    assert!(err.contains("did not open '/run/postgresql'"), "{err}");
    rig.connection_value("postgres", "host", "127.0.0.1");
    rig.allow_private_host(&format!("127.0.0.1:{port}"));
    let err = run_query(&rig).await.failure()?;
    assert!(err.contains("postgres: connect") && !err.contains("private_hosts"), "listed, it is dialed: {err}");
    Ok(())
}

/// What the driver is told to dial, for the author's own connection: the
/// addresses the connection checked, each beside the name its certificate
/// is checked against, at Postgres's usual port when none was typed. A
/// unix socket the author typed stays one.
struct Dials;

impl NodeManifest for Dials {
    fn manifest(&self) -> &'static NodeMetadata {
        PostgresExecuteQueryNode.manifest()
    }
}

#[async_trait]
impl Node for Dials {
    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let conn = ctx.open(&ctx.inputs.get("account")?).await?;
        let config = dialed_at(&conn, &dial_config(&conn)?).await?;
        if let [Host::Unix(path)] = config.get_hosts() {
            assert_eq!(path.to_str(), Some("/run/postgresql"));
            assert!(config.get_hostaddrs().is_empty());
            return Ok(());
        }
        assert_eq!(config.get_ports(), [5432]);
        assert!(!config.get_hostaddrs().is_empty() && config.get_hostaddrs().iter().all(|ip| ip.is_loopback()), "{config:?}");
        assert_eq!(config.get_hosts(), vec![Host::Tcp("localhost".into()); config.get_hostaddrs().len()]);
        Ok(())
    }
}

async fn dialed_addresses(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    let inputs = |rig: &FakeRig| json!({ "account": rig.access("postgres"), "query": "SELECT 1" });
    rig.connection_value("postgres", "host", "localhost");
    rig.run(&Dials, inputs(&rig)).await.ok()?;
    rig.connection_value("postgres", "host", "/run/postgresql");
    rig.run(&Dials, inputs(&rig)).await.ok()?;
    Ok(())
}

/// A mistake in the program's own SQL (a positional `$1`) is fixed by
/// editing the program, so it fails the run even with `_error` wired.
async fn sql_mistake_wired(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.wire_output("_error");
    let err = rig
        .run(
            &PostgresExecuteQueryNode,
            json!({ "account": rig.access("postgres"), "query": "SELECT * FROM t WHERE id = $1" }),
        )
        .await
        .failure()?;
    assert!(err.starts_with("input error") && err.contains("`$1`"), "{err}");
    Ok(())
}

/// A connection set up wrong is the program's own shape, never an
/// outcome to route around: it fails the run even with `_error` wired.
async fn bad_setting_wired(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("postgres", "sslmode", "sometimes");
    rig.wire_output("_error");
    let err = run_query(&rig).await.failure()?;
    assert!(err.contains("TLS setting"), "{err}");
    Ok(())
}

/// The compiler reads a query's placeholders with the metadata's
/// `placeholdersAreInputs` pattern, the node with `placeholders()`;
/// they must find the same names, or a query the node runs fails the
/// build (or one it refuses passes it). Each query here is one the
/// node accepts, chosen for a shape where the two could part.
///
/// One shape is known to part, and it is not in this list: a block
/// comment NESTED in another (`/* a /* b */ $x */`). Comments nest to
/// any depth, which no regular pattern can follow, so the pattern ends
/// the comment at the first `*/` and `$x` reads as a placeholder the
/// node would never read.
fn pattern_agrees() -> WeftResult<()> {
    let spec = PostgresExecuteQueryNode
        .manifest()
        .placeholders_are_inputs
        .as_ref()
        .expect("the node declares placeholdersAreInputs");
    assert_eq!(spec.setting, "query");
    let regex = spec.regex().map_err(weft::WeftError::NodeFailed)?;
    let cases: &[(&str, &[&str])] = &[
        ("SELECT $b, $a, $b::int FROM t WHERE x = $a", &["b", "a"]),
        ("SELECT * FROM users WHERE id = $userId AND at > $when::timestamptz", &["userId", "when"]),
        // Strings: `''` escapes a quote, so the string goes on past it.
        ("SELECT 'it''s $no', $yes", &["yes"]),
        // `E'...'` escapes with a backslash too, upper or lower case.
        ("SELECT E'a\\'$no\\\\', e'$no2''$no3', $yes", &["yes"]),
        // A quote after a word ending in `e` is a plain string, where a
        // backslash escapes nothing.
        ("SELECT some'a\\', $e", &["e"]),
        // After a `$` too: `a$e` is one identifier and `$E` a
        // placeholder, so the quote after either opens a plain string.
        ("SELECT a$e'x\\', $E'\\', $w", &["E", "w"]),
        ("SELECT \"we$ird\", \"a\"\"$b\", $c", &["c"]),
        // A `$` inside an identifier is part of the name.
        ("SELECT x$y, col$1, a$b$c, $z FROM t", &["z"]),
        ("SELECT 1 -- $no\n, $a /* $no */ , $b", &["a", "b"]),
        ("DO $$ BEGIN PERFORM $no; END $$; SELECT $yes", &["yes"]),
        ("SELECT $$a$$||$tail", &["tail"]),
        ("CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $body$ SELECT $no; $body$; SELECT f(), $x", &["x"]),
        ("SELECT $a$ $inside $a$, $b", &["b"]),
        // A `$tag$` body runs to its OWN closing tag: another tag inside
        // it, and what sits between that pair, is text.
        ("CREATE FUNCTION f() AS $fn$ BEGIN EXECUTE $q$ SELECT $zz $q$; END $fn$; SELECT $a", &["a"]),
        ("SELECT $f$ one $g$ $zz $f$, $a", &["a"]),
        // A positional `$1` names no input (a script's own PREPARE).
        ("PREPARE p AS SELECT $1; EXECUTE p(1)", &[]),
        // A name read twice, and read by two statements, is one input.
        ("UPDATE t SET n = $n WHERE id = $id; SELECT * FROM t WHERE id = $id", &["n", "id"]),
        // The query the placeholder-quoting test reads.
        (
            "SELECT '$not', \"$col\", x$y, E'\\'$no', $$ $body; $$, $fn$ $inner; $fn$ \
             -- $line; \n /* $block; /* nested */ */ FROM t WHERE id = $real",
            &["real"],
        ),
    ];
    for (query, expected) in cases {
        let node = placeholders(query)?.names();
        let compiler = spec.names_in(&regex, query).map_err(weft::WeftError::NodeFailed)?;
        assert_eq!(node, *expected, "the node's reading of {query:?}");
        assert_eq!(compiler, *expected, "the metadata pattern's reading of {query:?}");
    }
    Ok(())
}

/// What reading `rows` off the server one at a time leaves.
fn of(rows: Vec<Value>) -> postgres::Answered {
    let mut answered = postgres::Answered::default();
    rows.into_iter().for_each(|row| answered.take(row));
    answered
}

fn answers() -> WeftResult<()> {
    let ada = json!({ "id": "1", "name": "ada" });
    let bo = json!({ "id": "2", "name": "bo" });

    let none = answer(of(Vec::new()), false).outputs;
    assert_eq!(none.get("rows"), Some(&json!([])), "no rows is an empty list, sent");
    assert_eq!(none.get("count"), Some(&json!(0.0)));
    assert!(!none.contains_key("row"), "no rows leaves `row` out, which closes it");
    assert_eq!(answer(of(Vec::new()), true).outputs.get("row"), Some(&Value::Null), "unless it takes null");

    let one = answer(of(vec![ada.clone()]), false).outputs;
    assert_eq!(one.get("row"), Some(&ada));
    assert_eq!(one.get("rows"), Some(&json!([ada.clone()])));

    let several = answer(of(vec![ada.clone(), bo.clone()]), true).outputs;
    assert_eq!(several.get("row"), Some(&ada), "the FIRST row, whatever `row` takes");
    assert_eq!(several.get("rows"), Some(&json!([ada, bo])), "and every row on `rows`");
    assert_eq!(several.get("count"), Some(&json!(2.0)));
    Ok(())
}

/// The node's own emission over a result handed in, under the node's
/// own manifest: what a query answering these rows sends, through the
/// rig's emit check, with no database behind it. It runs under the
/// node's rules too, so each run hands it a `query` ([`ASKED`]).
struct Answered(Vec<Value>);

/// The query the stand-in is said to have run: the node type refuses a
/// node with neither a `query` nor `files`.
const ASKED: &str = "SELECT id, name FROM people";

impl NodeManifest for Answered {
    fn manifest(&self) -> &'static NodeMetadata {
        PostgresExecuteQueryNode.manifest()
    }
}

#[async_trait]
impl Node for Answered {
    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        emit(&ctx, of(self.0.clone())).await
    }
}

fn ty(text: &str) -> WeftType {
    WeftType::parse(text).unwrap_or_else(|| panic!("{text} parses"))
}

async fn no_rows(rig: FakeRig) -> WeftResult<()> {
    let outcome = rig.run(&Answered(Vec::new()), json!({ "query": ASKED })).await.ok()?;
    assert_eq!(outcome.output("rows")?, &json!([]));
    assert!(!outcome.outputs.contains_key("row"), "`row` closes: {:?}", outcome.outputs);
    Ok(())
}

async fn no_rows_nullable(rig: FakeRig) -> WeftResult<()> {
    rig.output_type("row", ty("JsonDict | Null"));
    let outcome = rig.run(&Answered(Vec::new()), json!({ "query": ASKED })).await.ok()?;
    assert_eq!(outcome.output("row")?, &Value::Null);
    assert_eq!(outcome.output("rows")?, &json!([]), "`rows` is filled from the same result");
    Ok(())
}

/// `-> (row: User)` and `-> (rows: List[User])` with an open `User`:
/// the rows fit, and the columns `User` does not name are dropped.
async fn declared_fits(rig: FakeRig) -> WeftResult<()> {
    rig.output_type("row", ty("{ id: String, name: String | Null, .. }"));
    rig.output_type("rows", ty("List[{ id: String, name: String | Null, .. }]"));
    let rows = vec![
        json!({ "id": "1", "name": "ada", "joined": "2024-05-01" }),
        json!({ "id": "2", "name": null, "joined": "2024-06-01" }),
    ];
    let outcome = rig.run(&Answered(rows), json!({ "query": ASKED })).await.ok()?;
    assert_eq!(outcome.output("row")?, &json!({ "id": "1", "name": "ada" }));
    assert_eq!(
        outcome.output("rows")?,
        &json!([{ "id": "1", "name": "ada" }, { "id": "2", "name": null }])
    );
    Ok(())
}

async fn declared_misfits(rig: FakeRig) -> WeftResult<()> {
    rig.output_type("row", ty("{ id: String, email: String, .. }"));
    let err = rig
        .run(&Answered(vec![json!({ "id": "1", "name": "ada" })]), json!({ "query": ASKED }))
        .await
        .failure()?;
    assert!(err.contains("missing required field 'email'"), "{err}");
    Ok(())
}

/// Two rows of 60 KB are more than a wire carries together. Read, `rows`
/// fails the node; nothing reading it, `row` and `count` still go on.
async fn rows_nothing_reads(rig: FakeRig) -> WeftResult<()> {
    let heavy: Vec<Value> = (0..2).map(|id| json!({ "id": id, "note": "x".repeat(60 * 1024) })).collect();
    let why = rig.run(&Answered(heavy.clone()), json!({ "query": ASKED })).await.failure()?;
    assert!(why.contains("answered 2 rows") && why.contains("`-> (rows: File)`"), "{why}");

    rig.unread_output("rows");
    let outcome = rig.run(&Answered(heavy.clone()), json!({ "query": ASKED })).await.ok()?;
    assert_eq!(outcome.output("row")?, &heavy[0]);
    assert_eq!(outcome.output("count")?, &json!(2.0));
    assert!(!outcome.outputs.contains_key("rows"), "left out");
    Ok(())
}

/// A first row over a wire by itself is refused on `row`, and never left
/// out quietly as if the query answered none.
async fn heavy_first_row(rig: FakeRig) -> WeftResult<()> {
    rig.unread_output("rows");
    let heavy = vec![json!({ "note": "x".repeat(120 * 1024) })];
    let why = rig.run(&Answered(heavy.clone()), json!({ "query": ASKED })).await.failure()?;
    assert!(why.contains("port 'row'") && why.contains("carries"), "{why}");
    rig.unread_output("row");
    let outcome = rig.run(&Answered(heavy), json!({ "query": ASKED })).await.ok()?;
    assert_eq!(outcome.output("count")?, &json!(1.0));
    Ok(())
}

/// The rows a query answers, stored as they arrive and sent as the node
/// sends them, in the scope the case names.
struct Stores {
    rows: Vec<Result<Value, NoRow>>,
    scope: StorageScope,
}

impl NodeManifest for Stores {
    fn manifest(&self) -> &'static NodeMetadata {
        PostgresExecuteQueryNode.manifest()
    }
}

#[async_trait]
impl Node for Stores {
    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        emit(&ctx, store_rows_given(&ctx.storage(self.scope.clone()), self.rows.clone()).await?).await
    }
}

/// `rows` declared `File`: every row is in the file, whatever they weigh
/// together, and `row` and `count` still go on.
async fn rows_stored(rig: FakeRig) -> WeftResult<()> {
    rig.output_type("rows", WeftType::file());
    for count in [0, 1, 3, 400] {
        let rows: Vec<Value> = (0..count).map(|id| json!({ "id": id, "note": "é".repeat(500) })).collect();
        let node = Stores { rows: rows.iter().cloned().map(Ok).collect(), scope: StorageScope::Run };
        let outcome = rig.run(&node, json!({ "query": ASKED })).await.ok()?;
        let file = StoredFile::from_value(outcome.output("rows")?).expect("a stored file");
        assert_eq!((file.filename.as_str(), file.mime_type.as_str()), ("rows.json", "application/json"));
        let read: Vec<Value> = serde_json::from_slice(&rig.stored_bytes(&file.key)?).expect("a JSON list");
        assert_eq!(read, rows);
        assert_eq!(outcome.output("count")?, &json!(count as f64));
        assert_eq!(outcome.outputs.get("row"), rows.first());
    }
    Ok(())
}

/// A row that cannot be read stores no part of the answer, and storage
/// failing is the node's failure, said with what became of the write.
async fn rows_not_stored(rig: FakeRig) -> WeftResult<()> {
    rig.output_type("rows", WeftType::file());
    let row = || Ok(json!({ "note": "x".repeat(200 * 1024) }));
    let broken = Stores { rows: vec![row(), Err(NoRow::Unread("the cell broke".into()))], scope: StorageScope::Run };
    let why = rig.run(&broken, json!({ "query": ASKED })).await.failure()?;
    assert!(why.contains("the cell broke"), "the cell's own words, never the store's: {why}");
    assert!(rig.stored_files(&StorageScope::Run)?.is_empty(), "nothing is stored");

    // A run of no instance has no instance storage, so the store fails.
    let nowhere = Stores { rows: vec![row(), row()], scope: StorageScope::Instance { of: None } };
    let why = rig.run(&nowhere, json!({ "query": ASKED })).await.failure()?;
    assert!(why.contains("store the rows (the transaction was rolled back)"), "{why}");

    // Once storing failed, a value that cannot be read changes nothing,
    // and a statement that fails is the failure: the server undid it, so
    // nothing of what it changed may be said to stay.
    let mut rows = vec![row(), row(), row(), row(), Err(NoRow::Unread("the cell broke".into())), row()];
    let nowhere = Stores { rows: rows.clone(), scope: StorageScope::Instance { of: None } };
    let why = rig.run(&nowhere, json!({ "query": ASKED })).await.failure()?;
    assert!(why.contains("store the rows"), "{why}");
    rows.push(Err(NoRow::StatementFailed));
    let nowhere = Stores { rows, scope: StorageScope::Instance { of: None } };
    let why = rig.run(&nowhere, json!({ "query": ASKED })).await.failure()?;
    assert!(why.contains("the statement failed") && !why.contains("store the rows"), "{why}");
    Ok(())
}
