//! PostgresExecuteQuery: run SQL against the wired database and emit
//! the answered rows.
//!
//! The query's parameters are the node's own input ports, declared
//! inline and read by name in the SQL:
//!
//!     lookup = PostgresExecuteQuery(userId: String) -> (row: User) {
//!       account: db.access
//!       query: "SELECT * FROM users WHERE telegram_id = $userId"
//!     }
//!
//! Every `$name` binds the port of that name (typed the way the
//! module doc of `postgres.rs` says), so a value from the graph is a
//! wire into a port, never a list somebody has to assemble first.
//! Several statements in one query run as a script: one that names
//! no port goes to the server whole through the simple protocol; one
//! that does runs statement by statement through the extended
//! protocol, each with the ports it names, inside one transaction.
//! Either way the rows of the LAST statement come back.
//!
//! `files` takes whole SQL files, run in the order they are listed and
//! before the query:
//!
//!     schema = PostgresExecuteQuery {
//!       account: db.access
//!       files: [@file("assets/sql/001_tables.sql"), @file("assets/sql/002_indexes.sql")]
//!     }
//!
//! By default they and the query run in ONE transaction, so a statement
//! that fails anywhere leaves the database as it was; `transaction:
//! "per_statement"` runs each statement by itself instead. A refusal
//! names the file by its place in the list and the statement by its
//! number and how it starts (`plan_files`).
//!
//! They come back twice from the one result: every row on `rows`, the
//! first on `row`. Both are narrowable, so a program that knows the
//! shape declares it (`-> (row: User)` with `type User = { id: String,
//! name: String, .. }`) and the emit check holds every row to it. With
//! no rows `row` closes, unless the program typed it to admit null
//! (`-> (row: User | Null)`), which reads as "no such row" instead.

use async_trait::async_trait;
use serde_json::Value;

use weft::{Access, RunContext, Node, NodeManifest, NodeOutput, WeftResult};

use super::postgres::{Answered, connect, plan, plan_files, ports_read, Commits, Placed, Plan, Statement, WrittenBy, RAN_THE_SQL};

#[derive(NodeManifest)]
pub struct PostgresExecuteQueryNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for PostgresExecuteQueryNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        let files: Vec<String> = ctx.inputs.opt("files")?.unwrap_or_default();
        if !files.is_empty() {
            return run_files(&ctx, &account, &files).await;
        }
        let Some(query) = ctx.inputs.opt::<String>("query")? else {
            weft::input_bail!("there is nothing to run: write the SQL in `query`, or list SQL files in `files`");
        };
        let plan = plan(&query)?;
        // The placeholders and the inputs the program added have to
        // match both ways. The compiler checks the query written in the
        // source (`placeholdersAreInputs`); one arriving on a wire is
        // checked here, by the ctx, which names whichever side is
        // short. A script reads no port, so it declares none.
        let names = ports_read(&plan);
        let values: Vec<&Value> = ctx.inputs.for_holes(
            &names,
            "query",
            |name| format!("${name}"),
            |name| format!("PostgresExecuteQuery({name}: String) {{ ... }}"),
        )?;
        // The value each port carries, so a statement can pick its
        // own in its own order.
        let by_name: Vec<(&str, Value)> =
            names.iter().map(String::as_str).zip(values.into_iter().cloned()).collect();
        let bind = |wanted: &[String]| -> Vec<Value> {
            wanted
                .iter()
                .map(|n| {
                    by_name
                        .iter()
                        .find(|(name, _)| *name == n.as_str())
                        .map(|(_, v)| v.clone())
                        .expect("for_holes answered every hole the plan names")
                })
                .collect()
        };

        let mut client = connect(&ctx, &account).await?;
        client.answer_on_rows(&ctx);
        let answered = match plan {
            Plan::Query { sql, names } => {
                ctx.do_outside(RAN_THE_SQL, client.query_json(&sql, &names, &bind(&names), WrittenBy::Author)).await?
            }
            Plan::Script { head, last } => ctx.do_outside(RAN_THE_SQL, client.script_json(&head, &last)).await?,
            Plan::Steps(steps) => {
                let bound: Vec<(Statement, Vec<Value>)> =
                    steps.into_iter().map(|s| { let v = bind(&s.names); (s, v) }).collect();
                ctx.do_outside(RAN_THE_SQL, client.steps_json(&bound)).await?
            }
        };
        emit(&ctx, answered).await
    }
}

/// Run `files` in order, then the `query` when there is one, and answer
/// the last statement's rows. Everything that can be refused from the
/// text alone is, before the dial.
async fn run_files(ctx: &RunContext, account: &Access, files: &[String]) -> WeftResult<()> {
    let query: Option<String> = ctx.inputs.opt("query")?;
    let commits = Commits::named(&ctx.inputs.get::<String>("transaction")?)?;
    let steps = plan_files(files, query.as_deref(), commits)?;
    // Only the query reads ports (`plan_files`), held to the inputs the
    // program added the same way a query alone is.
    let mut names: Vec<String> = Vec::new();
    for name in steps.iter().flat_map(|placed| &placed.statement.names) {
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    let values: Vec<&Value> = ctx.inputs.for_holes(
        &names,
        "query",
        |name| format!("${name}"),
        |name| format!("PostgresExecuteQuery({name}: String) {{ ... }}"),
    )?;
    let bound: Vec<(Placed, Vec<Value>)> = steps
        .into_iter()
        .map(|placed| {
            let params = placed
                .statement
                .names
                .iter()
                .map(|wanted| {
                    let at = names.iter().position(|name| name == wanted).expect("every name was collected from the steps");
                    values[at].clone()
                })
                .collect();
            (placed, params)
        })
        .collect();
    let mut client = connect(ctx, account).await?;
    client.answer_on_rows(ctx);
    let answered = ctx.do_outside(RAN_THE_SQL, client.placed_json(&bound, commits)).await?;
    emit(ctx, answered).await
}

/// Emit what a run answered: `count` always, `rows` every row (`[]` for
/// none, or the stored file holding them when the program declared it
/// `File`), and `row` the first one ([`answer`]).
///
/// A wire carries at most 100 KB, and the SQL is where the bound goes, so
/// rows that weigh more fail the node here, with the fix. Only the rows
/// that fit were ever held (`Answered`). Rows nothing reads fail nothing:
/// they are left out.
pub async fn emit(ctx: &RunContext, answered: Answered) -> WeftResult<()> {
    if let Some(weight) = answered.over_wire().filter(|_| ctx.is_output_read("rows")) {
        weft::node_bail!(
            "the query answered {} rows weighing {weight}. Add a `LIMIT` and read the rest a page \
             at a time (`OFFSET`, or `WHERE id > $after` with the last id of the page before), \
             select only the columns you need, or declare `rows` `File` (`-> (rows: File)`) to get \
             them all as a stored file. Anything the statement wrote stays written",
            answered.count
        );
    }
    let row_admits_null = ctx.output_type("row")?.contains_null();
    ctx.pulse_downstream(answer(answered, row_admits_null)).await
}

/// What one answered result emits. With no rows, `row` carries `null`
/// when the program typed it to admit null, and is left out otherwise,
/// which closes it.
pub fn answer(answered: Answered, row_admits_null: bool) -> NodeOutput {
    let left_out = answered.left_out();
    let mut output = NodeOutput::new().set("count", answered.count as f64);
    match answered.first {
        Some(first) => output = output.set("row", first),
        None if row_admits_null => output = output.set("row", Value::Null),
        None => {}
    }
    match (answered.stored, left_out) {
        (Some(file), _) => output.set_stored("rows", file),
        (None, Some(weight)) => output.leave_out("rows", weight),
        (None, None) => output.set("rows", Value::Array(answered.rows)),
    }
}
