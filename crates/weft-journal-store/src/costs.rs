//! A run's cost rows (`run_cost`) in Postgres: their writes and reads.
//! One cost as its row keeps it is `weft_journal::costs::Cost`.

use futures::future::BoxFuture;
use weft_core::instance::InstanceId;
use weft_core::program::{CostFilter, CostPage, CostRecord, CostTotals, PaidBy};
use weft_core::project::ProjectDefinition;
use weft_core::{CredentialOwner, RunId};
use weft_journal::costs::Cost;
use weft_task_store::db::{self, Client, FromRow, Row, Transaction};
use weft_task_store::pages::{next_page, PageCaps};

/// Costs as the aligned arrays `weft_record_costs` takes, each one's run
/// named by `K` (its id, or its ordinal in a batch of records, which
/// `weft_record_batch` turns into its id once it knows the run went in). A
/// call path has no fixed length, so the paths travel flattened: each site
/// with the ordinal (from 1) of the cost it belongs to, in order.
// SYNC: CostColumns <-> weft_record_costs's parameters, weft_record_batch's `p_cost_*` (crates/weft-dispatcher/src/store/postgres.rs)
#[derive(Debug, PartialEq)]
pub struct CostColumns<'a, K> {
    pub run: Vec<K>,
    pub seq: Vec<i32>,
    pub cost_id: Vec<&'a str>,
    pub index: Vec<i32>,
    pub node_id: Vec<&'a str>,
    pub service: Vec<&'a str>,
    pub model: Vec<Option<&'a str>>,
    pub amount_usd: Vec<Option<f64>>,
    pub paid_by: Vec<&'static str>,
    pub paid_by_instance: Vec<Option<&'a str>>,
    pub at_unix: Vec<i64>,
    pub path_cost: Vec<i32>,
    pub path_site: Vec<&'a str>,
}

impl<K> Default for CostColumns<'_, K> {
    fn default() -> Self {
        Self {
            run: Vec::new(),
            seq: Vec::new(),
            cost_id: Vec::new(),
            index: Vec::new(),
            node_id: Vec::new(),
            service: Vec::new(),
            model: Vec::new(),
            amount_usd: Vec::new(),
            paid_by: Vec::new(),
            paid_by_instance: Vec::new(),
            at_unix: Vec::new(),
            path_cost: Vec::new(),
            path_site: Vec::new(),
        }
    }
}

impl<'a, K> CostColumns<'a, K> {
    /// Add `cost`, of the run `run` names, carried by a write that starts
    /// at `seq`.
    pub fn push(&mut self, run: K, seq: i32, cost: &'a Cost) {
        self.run.push(run);
        self.seq.push(seq);
        self.cost_id.push(&cost.cost_id);
        self.index.push(i32::try_from(cost.index).expect("a write holds fewer than 2 billion events"));
        self.node_id.push(&cost.node_id);
        self.service.push(&cost.service);
        self.model.push(cost.model.as_deref());
        self.amount_usd.push(cost.amount_usd);
        self.paid_by.push(PaidBy::of(&cost.paid_by).as_str());
        self.paid_by_instance.push(match &cost.paid_by {
            CredentialOwner::Instance(instance) => Some(instance.as_str()),
            CredentialOwner::Platform | CredentialOwner::Author => None,
        });
        self.at_unix.push(cost.at_unix as i64);
        let ordinal = i32::try_from(self.run.len()).expect("a write holds fewer than 2 billion costs");
        for site in &cost.call_path {
            self.path_cost.push(ordinal);
            self.path_site.push(site);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.run.is_empty()
    }
}

impl<K: db::ToSql + Sync> CostColumns<'_, K> {
    /// The arrays, in `weft_record_costs`'s order.
    pub fn params(&self) -> [db::Param<'_>; 13] {
        [
            &self.run,
            &self.seq,
            &self.cost_id,
            &self.index,
            &self.node_id,
            &self.service,
            &self.model,
            &self.amount_usd,
            &self.paid_by,
            &self.paid_by_instance,
            &self.at_unix,
            &self.path_cost,
            &self.path_site,
        ]
    }
}

/// Write `costs`, of `run_id`, carried by its write at `seq`, on the
/// caller's transaction (the one writing that row of its record). A cost
/// already there stays as it is.
pub async fn insert_in(db: &impl Client, run_id: RunId, seq: i32, costs: &[Cost]) -> anyhow::Result<()> {
    let mut columns = CostColumns::default();
    for cost in costs {
        columns.push(run_id, seq, cost);
    }
    insert_columns_in(db, &columns).await
}

async fn insert_columns_in(db: &impl Client, columns: &CostColumns<'_, RunId>) -> anyhow::Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    db.execute(
        "SELECT weft_record_costs($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
        &columns.params(),
    )
    .await?;
    Ok(())
}

/// The costs [`list`] reads from: every one the filter reaches.
const MATCHED: &str = "SELECT c.run_id, c.instance_id, c.node_id, c.call_path, c.service, c.model, c.amount_usd, c.paid_by, \
            c.paid_by_instance, c.at_unix, r.started_at, c.seq, c.idx \
     FROM run_cost c JOIN run r ON r.run_id = c.run_id \
     WHERE c.project_id = $1 \
       AND ($2::text IS NULL OR c.instance_id = $2) \
       AND ($3::uuid IS NULL OR c.run_id = $3) \
       AND ($4::bigint IS NULL OR c.at_unix >= $4) \
       AND ($5::text IS NULL OR c.service = $5) \
       AND ($6::text IS NULL OR c.paid_by = $6) \
       AND ($7::text IS NULL OR c.node_id = $7) \
       AND ($8::text[] IS NULL OR c.call_path = $8)";

/// One page of the costs of `project_id`'s runs that `filter` reaches
/// (the first `limit` of them, or the `limit` after the record `after`
/// marks), the run started last first and, within one, its last cost
/// first: each one's node spelled through `project` (the address a
/// person writes, as a filter names it), or its id when the project has
/// no program. The first page carries what every cost the filter reaches
/// adds up to, read by the same statement; a later one does not add them
/// up again.
pub async fn list(
    db: &impl Client,
    project_id: uuid::Uuid,
    project: Option<&ProjectDefinition>,
    filter: &CostFilter,
    limit: u32,
    after: Option<&weft_core::program::CostMark>,
) -> anyhow::Result<CostPage> {
    // A node is named by its address; its rows keep its id and the call
    // path it ran under, which the address resolves to. With no program
    // to resolve it against, the address is the id itself.
    let node: Option<(String, Option<Vec<String>>)> = filter.node.as_deref().map(|spelled| match project {
        Some(project) => {
            let (id, call_path) = weft_core::project::resolve_address(project, spelled);
            (id, Some(call_path))
        }
        None => (spelled.to_string(), None),
    });
    let instance = filter.instance.as_ref().map(InstanceId::as_str);
    let since = filter.since_unix.map(|since| since as i64);
    let paid_by = filter.paid_by.as_ref().map(PaidBy::as_str);
    let node_id = node.as_ref().map(|(id, _)| id.as_str());
    let call_path = node.as_ref().and_then(|(_, call_path)| call_path.as_ref());
    // One more than the page, which says whether records are left after it.
    let reads = i64::from(limit) + 1;
    let filters: [db::Param<'_>; 9] =
        [&project_id, &instance, &filter.run, &since, &filter.service, &paid_by, &node_id, &call_path, &reads];
    let (totals, mut listed): (Option<CostTotals>, Vec<Listed>) = match after {
        // The totals are one row, and the page hangs off it, so an empty
        // page still answers them (one row, with no cost).
        None => {
            let rows: Vec<Paged> = db
                .all(
                    &format!(
                        "WITH matched AS ({MATCHED}), totals AS ( \
                           SELECT count(*) AS count, coalesce(sum(amount_usd), 0)::float8 AS usd, \
                                  count(*) FILTER (WHERE amount_usd IS NULL) AS unpriced \
                           FROM matched \
                         ), page AS (SELECT * FROM matched ORDER BY started_at DESC, run_id DESC, seq DESC, idx DESC LIMIT $9) \
                         SELECT t.count, t.usd, t.unpriced, p.* FROM totals t LEFT JOIN page p ON true \
                         ORDER BY p.started_at DESC, p.run_id DESC, p.seq DESC, p.idx DESC"
                    ),
                    &filters,
                )
                .await?;
            let totals = rows.first().map(|row| row.totals).ok_or_else(|| anyhow::anyhow!("the costs query answered no totals row"))?;
            (Some(totals), rows.into_iter().filter_map(|row| row.cost).collect())
        }
        Some(mark) => {
            let started_at = mark.started_at as i64;
            let place: [db::Param<'_>; 4] = [&started_at, &mark.run, &mark.seq, &mark.idx];
            let rows = db
                .all(
                    &format!(
                        "SELECT * FROM ({MATCHED}) matched \
                         WHERE (started_at, run_id, seq, idx) < ($10::bigint, $11::uuid, $12::int, $13::int) \
                         ORDER BY started_at DESC, run_id DESC, seq DESC, idx DESC LIMIT $9"
                    ),
                    &[&filters[..], &place[..]].concat(),
                )
                .await?;
            (None, rows)
        }
    };
    let graph = project.map(weft_core::project::graph::ProjectGraph::new);
    let more = listed.len() > limit as usize;
    listed.truncate(limit as usize);
    let next = listed.last().filter(|_| more).map(|last| weft_core::program::CostMark {
        started_at: last.started_at as u64,
        run: last.run_id,
        seq: last.seq,
        idx: last.idx,
    });
    let costs = listed
        .into_iter()
        .map(|row| {
            let paid_by = row.paid_by()?;
            let node = match &graph {
                Some(graph) => weft_core::project::address_of(graph, &row.node_id, &row.call_path),
                None => row.node_id,
            };
            Ok(CostRecord {
                run: row.run_id,
                instance: row.instance_id.map(InstanceId::new).transpose().map_err(|e| anyhow::anyhow!("a cost's instance: {e}"))?,
                node,
                service: row.service,
                model: row.model,
                amount_usd: row.amount_usd,
                paid_by,
                at_unix: row.at_unix as u64,
            })
        })
        .collect::<anyhow::Result<Vec<CostRecord>>>()?;
    Ok(CostPage { costs, totals, next })
}

/// One row of [`list`]'s first page: the totals, which every row repeats, and
/// one cost of the page (none on the single row of an empty page).
struct Paged {
    totals: CostTotals,
    cost: Option<Listed>,
}

impl FromRow for Paged {
    fn from_row(row: Row) -> db::Result<Self> {
        let totals = CostTotals {
            count: row.try_get::<_, i64>("count")? as u64,
            usd: row.try_get("usd")?,
            unpriced: row.try_get::<_, i64>("unpriced")? as u64,
        };
        let listed: Option<RunId> = row.try_get("run_id")?;
        let cost = match listed {
            Some(_) => Some(Listed::from_row(row)?),
            None => None,
        };
        Ok(Self { totals, cost })
    }
}

/// One cost of [`list`]'s page.
struct Listed {
    run_id: RunId,
    instance_id: Option<String>,
    node_id: String,
    call_path: Vec<String>,
    service: String,
    model: Option<String>,
    amount_usd: Option<f64>,
    paid_by: String,
    paid_by_instance: Option<String>,
    at_unix: i64,
    /// Where it stands in the listing's order, for the page's mark.
    started_at: i64,
    seq: i32,
    idx: i32,
}

impl Listed {
    /// Whose credential the call spent, as its two columns say it.
    fn paid_by(&self) -> anyhow::Result<CredentialOwner> {
        Ok(match (PaidBy::parse(&self.paid_by), &self.paid_by_instance) {
            (Some(PaidBy::Platform), None) => CredentialOwner::Platform,
            (Some(PaidBy::Author), None) => CredentialOwner::Author,
            (Some(PaidBy::Instance), Some(instance)) => {
                CredentialOwner::Instance(InstanceId::new(instance.as_str()).map_err(|e| anyhow::anyhow!("a cost paid by an instance: {e}"))?)
            }
            (_, instance) => anyhow::bail!("a cost paid by '{}' (instance {instance:?}), which weft does not write", self.paid_by),
        })
    }
}

impl FromRow for Listed {
    fn from_row(row: Row) -> db::Result<Self> {
        Ok(Self {
            run_id: row.try_get("run_id")?,
            instance_id: row.try_get("instance_id")?,
            node_id: row.try_get("node_id")?,
            call_path: row.try_get("call_path")?,
            service: row.try_get("service")?,
            model: row.try_get("model")?,
            amount_usd: row.try_get("amount_usd")?,
            paid_by: row.try_get("paid_by")?,
            paid_by_instance: row.try_get("paid_by_instance")?,
            at_unix: row.try_get("at_unix")?,
            started_at: row.try_get("started_at")?,
            seq: row.try_get("seq")?,
            idx: row.try_get("idx")?,
        })
    }
}

/// How much of the records one page of [`carry_from_records`] reads: a
/// page is decoded whole, so this bounds what it holds at once. At most
/// 200 rows, and about 16 MB of them as stored: a row is compressed, and
/// decodes to several times its size.
pub const CARRY_PAGE: PageCaps = PageCaps { rows: 200, bytes: 16 * 1024 * 1024 };

/// The data step that fills `run_cost` from the records an older weft
/// left, which kept only each run's total (`run.cost_micro_usd`): every
/// cost every record reports, read page by page, decoded off the call
/// threads. Run by the boot while that column is there
/// (`weft_task_store::StepWork::Code`), so it lands once; a cost already
/// there stays as it is. A row that does not decode is said and left out,
/// as every reader of costs before it would have failed on it.
pub fn carry_from_records<'c>(tx: &'c Transaction<'c>) -> BoxFuture<'c, anyhow::Result<()>> {
    Box::pin(carry_from_records_in(tx, CARRY_PAGE))
}

/// [`carry_from_records`] in pages of `caps`, walked in the records' key
/// order from the last row of the page before.
pub async fn carry_from_records_in(tx: &Transaction<'_>, caps: PageCaps) -> anyhow::Result<()> {
    const AFTER: &str = "FROM run_log WHERE (run_id, seq) > ($1, $2)";
    let mut after = (RunId::nil(), -1);
    loop {
        let Some(page) = next_page(tx, AFTER, &["run_id", "seq"], "events", &[&after.0, &after.1], caps).await? else {
            return Ok(());
        };
        let last = (page.last[0].parse::<RunId>()?, page.last[1].parse::<i32>()?);
        let rows: Vec<(RunId, i32, Vec<u8>, weft_core::stored::Version)> = tx
            .all(
                &format!(
                    "SELECT run_id, seq, events, events_version {AFTER} AND (run_id, seq) <= ($3, $4) ORDER BY run_id, seq"
                ),
                &[&after.0, &after.1, &last.0, &last.1],
            )
            .await?;
        after = last;
        let costs = weft_journal::on_blocking_pool(move || costs_of_rows(rows)).await;
        let mut columns = CostColumns::default();
        for (run_id, seq, costs) in &costs {
            for cost in costs {
                columns.push(*run_id, *seq, cost);
            }
        }
        insert_columns_in(tx, &columns).await?;
        if !page.more {
            return Ok(());
        }
    }
}

/// The costs each of `rows` (rows of records, with their run, seq and
/// version) reports, for the rows that report any.
fn costs_of_rows(rows: Vec<(RunId, i32, Vec<u8>, weft_core::stored::Version)>) -> Vec<(RunId, i32, Vec<Cost>)> {
    rows.into_iter()
        .filter_map(|(run_id, seq, events, version)| match weft_journal::stored::decode(run_id, &events, version) {
            Ok(events) => Some((run_id, seq, Cost::all_of(&events))).filter(|(_, _, costs)| !costs.is_empty()),
            Err(e) => {
                tracing::error!(
                    target: "weft_journal::costs", %run_id, seq, error = %e,
                    "a row of a run's record does not read, so the costs it reports stay out of the cost table"
                );
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use weft_journal::events::RunEvent;

    use super::*;

    fn cost(cost_id: &str, amount_usd: Option<f64>, origin: CredentialOwner, frames: weft_core::LoopFrames) -> RunEvent {
        RunEvent::CostReported {
            run_id: RunId::from_u128(1),
            node_id: "One.llm".into(),
            frames,
            cost_id: cost_id.into(),
            service: "openai".into(),
            model: Some("m".into()),
            amount_usd,
            billed: false,
            origin,
            metadata: serde_json::Value::Null,
            charge: None,
            at_unix: 7,
        }
    }

    /// A write's costs are each at their place among its events, an
    /// unknown amount stays unknown, and each cost's call path lands under
    /// its own ordinal, however long.
    #[test]
    fn a_writes_costs_become_aligned_columns() {
        let ada = InstanceId::new("ada").unwrap();
        let site = |id: &str| weft_core::frames::Frame::Call { site: id.into() };
        let events = vec![
            RunEvent::RunCompleted { run_id: RunId::from_u128(1), at_unix: 1 },
            cost("a", Some(0.25), CredentialOwner::Platform, vec![site("one"), site("One.two")]),
            cost("b", None, CredentialOwner::Instance(ada.clone()), Vec::new()),
            cost("c", Some(1e-9), CredentialOwner::Author, vec![site("three")]),
        ];
        let costs = Cost::all_of(&events);
        assert_eq!(costs.iter().map(|cost| (cost.cost_id.as_str(), cost.index)).collect::<Vec<_>>(), [("a", 1), ("b", 2), ("c", 3)]);
        assert_eq!(costs[0].call_path, ["one", "One.two"]);
        let mut columns = CostColumns::default();
        for cost in &costs {
            columns.push(5, 9, cost);
        }
        assert_eq!(columns.run, [5, 5, 5]);
        assert_eq!(columns.seq, [9, 9, 9]);
        assert_eq!(columns.index, [1, 2, 3]);
        assert_eq!(columns.amount_usd, [Some(0.25), None, Some(1e-9)], "an unknown figure stays unknown, a tiny one exact");
        assert_eq!(columns.paid_by, ["platform", "instance", "author"]);
        assert_eq!(columns.paid_by_instance, [None, Some("ada"), None]);
        assert_eq!(columns.path_cost, [1, 1, 3]);
        assert_eq!(columns.path_site, ["one", "One.two", "three"]);
        assert_eq!(columns.at_unix, [7, 7, 7]);
    }

    /// A row that does not decode is left out and the others still give
    /// their costs.
    #[test]
    fn a_row_that_does_not_read_leaves_only_its_own_costs_out() {
        let run_id = RunId::from_u128(1);
        let version = weft_journal::stored::STORED_EVENTS.version();
        let paid = cost("a", Some(0.5), CredentialOwner::Platform, Vec::new());
        let rows = vec![
            (run_id, 0, b"not zstd".to_vec(), version),
            (run_id, 1, weft_journal::stored::encode(&[paid]), version),
            (run_id, 2, weft_journal::stored::encode(&[RunEvent::RunCompleted { run_id, at_unix: 3 }]), version),
        ];
        let costs = costs_of_rows(rows);
        assert_eq!(costs.iter().map(|(run, seq, costs)| (*run, *seq, costs.len())).collect::<Vec<_>>(), [(run_id, 1, 1)]);
    }
}
