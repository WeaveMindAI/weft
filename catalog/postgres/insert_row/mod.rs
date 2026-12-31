//! PostgresInsertRow: insert one row, columns from a JSON object,
//! and emit the inserted row (RETURNING *).

use async_trait::async_trait;
use serde_json::{Map, Value};

use weft::node::NodeOutput;
use weft::{Access, RunContext, Node, NodeManifest, WeftResult};

use super::postgres::{connect, quote_ident, WrittenBy, RAN_THE_SQL};

/// The INSERT for a table and its column names: quoted identifiers,
/// one placeholder per column, RETURNING *.
pub fn insert_sql(table: &str, columns: &[String]) -> WeftResult<String> {
    if columns.is_empty() {
        weft::input_bail!("values holds no columns; nothing to insert");
    }
    let cols: Vec<String> =
        columns.iter().map(|c| quote_ident(c)).collect::<WeftResult<_>>()?;
    let placeholders: Vec<String> = (1..=columns.len()).map(|i| format!("${i}")).collect();
    Ok(format!(
        "INSERT INTO {} ({}) VALUES ({}) RETURNING *",
        quote_ident(table)?,
        cols.join(", "),
        placeholders.join(", ")
    ))
}

#[derive(NodeManifest)]
pub struct PostgresInsertRowNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for PostgresInsertRowNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        let table: String = ctx.inputs.get("table")?;
        let obj: Map<String, Value> = ctx.inputs.get("values")?;
        let columns: Vec<String> = obj.keys().cloned().collect();
        let params: Vec<Value> = obj.values().cloned().collect();
        let sql = insert_sql(&table, &columns)?;

        let mut client = connect(&ctx, &account).await?;
        // No port names: this node writes the SQL itself, so its `$1`
        // is nothing the author typed and there is no cast they could
        // add to it. A column it could not read back is refused before
        // the row is written, and a stored value it could not read back
        // undoes the insert.
        let answered = ctx.do_outside(RAN_THE_SQL, client.query_json(&sql, &[], &params, WrittenBy::Node)).await?;
        // `RETURNING *` answers exactly one row for one inserted row;
        // none means the insert was discarded (a rule or trigger on
        // the table), and inventing an empty row would send a
        // downstream node something that was never stored.
        if answered.count == 0 {
            weft::node_bail!(
                "the insert stored no row: the table has a rule or trigger that discarded it"
            );
        }
        let row = answered.first.expect("a row was counted");
        // The insert has committed, so this says so.
        if let Some(weight) = ctx.over_wire("row", &row) {
            weft::node_bail!(
                "the row was stored, and it is too heavy to come back on `row`: it weighs {weight}. \
                 Declare it `File` (`-> (row: File)`) to get it as a stored file, or do the write \
                 with Postgres: Query, returning only the columns you need (`RETURNING id`)"
            );
        }
        ctx.pulse_downstream(NodeOutput::new().set("row", row)).await
    }
}
