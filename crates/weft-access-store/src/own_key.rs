//! The carry from the key older local installs shared to the install's
//! own.
//!
//! A local install with no `CREDENTIAL_ENCRYPTION_KEY` used to seal under
//! a key written in the public source. Every install now has its own
//! (`crate::crypt`), and what such an install already sealed is sealed
//! again under it here, once, at the boot, before any role serves.
//!
//! A sealed text does not say which key sealed it, and AES-GCM does: it
//! opens under exactly one key. So each value of each sealed column is
//! tried under the install's key (nothing to do), then under the shared
//! one (sealed again under the install's), and a value that opens under
//! neither stops the carry, naming its row. The whole carry is ONE
//! transaction with the tables locked: stopped anywhere (a kill, a
//! refusal), nothing of it happened and the next boot starts it again, so
//! no value is lost and none is sealed twice. Before it commits, every
//! value is read back and opened under the install's key, and only then
//! are the columns recorded as carried (`weft_document_version`, the
//! boot's own ledger of what it carried), after which no boot walks them
//! again and nothing opens with the shared key. From then on each boot
//! does one read instead ([`key_opens_what_is_stored`]): it refuses a key
//! that does not open what the database holds.

use std::collections::BTreeSet;

use anyhow::Context as _;
use weft_core::stored::Version;
use weft_task_store::db::{Client as _, Pool, Transaction};

use crate::crypt::{NotOpened, SealingKey};

/// One column that holds sealed text, and the column its rows are named
/// by when one cannot be opened (the table's primary key).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedColumn {
    pub table: &'static str,
    pub column: &'static str,
    pub key: &'static str,
    /// What one row of the table is, in the words a person is told when
    /// it is forgotten ([`forget_unreadable`]), with what forgetting it
    /// leaves behind.
    pub holds: &'static str,
    /// The SQL (over the row `t`) of what names the row in the clear, or
    /// `NULL` when nothing does.
    pub named: &'static str,
    /// The rows of the table that are another kind of thing, told apart
    /// and named their own way.
    pub apart: Option<Apart>,
}

/// Some rows of a sealed column's table that a person is told as their
/// own kind: `when` is the SQL (over the row `t`) that is true for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Apart {
    pub when: &'static str,
    pub holds: &'static str,
    pub named: &'static str,
}

impl SealedColumn {
    /// A column whose rows are all one kind.
    pub const fn of(table: &'static str, column: &'static str, key: &'static str, holds: &'static str, named: &'static str) -> Self {
        Self { table, column, key, holds, named, apart: None }
    }
}

/// What a saved connection is told as, and what names it.
const CONNECTION: (&str, &str) = (
    "saved connection (each field that used it asks for a connection again)",
    "t.service || coalesce(' \"' || t.label || '\"', '') || coalesce(' (' || t.identity || ')', '')",
);
/// A sign-in somebody had started.
const SIGN_IN: (&str, &str) = ("sign-in that was in progress (start it again)", "t.service");

/// The sealed columns of this store's own tables. The install's whole
/// list, with the ones other crates' tables hold, is
/// `weft_runtime::schema::sealed_columns`.
pub const SEALED_COLUMNS: &[SealedColumn] = &[
    SealedColumn::of("access_grant", "values_sealed", "id", CONNECTION.0, CONNECTION.1),
    SealedColumn::of("access_grant", "registration_sealed", "id", CONNECTION.0, CONNECTION.1),
    SealedColumn::of("access_connect", "registration_sealed", "state", SIGN_IN.0, SIGN_IN.1),
    SealedColumn::of("access_connect", "pkce_verifier", "state", SIGN_IN.0, SIGN_IN.1),
    SealedColumn::of(
        "access_transfer_key",
        "secret_sealed",
        "id",
        "key for moving connections to another install (make a new one when you move)",
        "NULL",
    ),
    SealedColumn::of(
        "signal_subscription",
        "token_sealed",
        "id",
        "subscription to a service's events (weft subscribes again by itself once the connection its trigger uses opens: \
         at once if that connection stays, else when you connect the service again)",
        "t.service || ' ' || t.topic",
    ),
];

/// What the ledger records for a sealed column once every value in it is
/// under the install's own key. No record is version 1: its values are
/// under whichever key the install had, the shared one included.
pub const UNDER_OWN_KEY: Version = 2;

/// How many rows one read of a column takes.
const PAGE_ROWS: i64 = 500;

/// How many unopenable rows the refusal lists before it says how many
/// more there are.
const LISTED: usize = 20;

/// A value that opens under neither key.
struct Unopenable {
    column: SealedColumn,
    row: String,
    why: NotOpened,
}

/// Seal again, under `own`, every value of `columns` an older install
/// sealed under the shared key, and record the columns as carried. A
/// boot that finds them all recorded does one read and nothing else.
/// Answers how many values it sealed again.
pub async fn seal_under_own_key(pool: &Pool, columns: &[SealedColumn], own: &SealingKey) -> anyhow::Result<usize> {
    for column in columns {
        for name in [column.table, column.column, column.key] {
            anyhow::ensure!(
                weft_task_store::schema_guard::is_identifier(name),
                "sealed column {}.{} names '{name}', which is not a plain SQL identifier",
                column.table,
                column.column
            );
        }
    }
    let recorded = weft_task_store::documents::recorded(pool).await.context("read which sealed columns were carried")?;
    let pending: Vec<SealedColumn> = columns
        .iter()
        .filter(|c| recorded.get(&(c.table.to_string(), c.column.to_string())) != Some(&UNDER_OWN_KEY))
        .copied()
        .collect();
    if pending.is_empty() {
        // Nothing left to carry, so nothing below reads a value: the one
        // look at whether this key is the one the database was sealed
        // under happens here.
        key_opens_what_is_stored(pool, columns, own).await?;
        return Ok(0);
    }

    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    for table in pending.iter().map(|c| c.table).collect::<BTreeSet<_>>() {
        tx.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")).await?;
    }
    let shared = SealingKey::older_installs_shared();
    let mut resealed = 0usize;
    let mut unopenable: Vec<Unopenable> = Vec::new();
    for column in &pending {
        resealed += carry(&tx, *column, own, &shared, &mut unopenable).await?;
    }
    if !unopenable.is_empty() {
        // Dropping the transaction undoes every value sealed again so far.
        anyhow::bail!(refusal(&unopenable));
    }
    for column in &pending {
        let mut left: Vec<Unopenable> = Vec::new();
        walk(&tx, *column, |row, sealed| {
            if let Err(why) = own.open_bytes(sealed) {
                left.push(Unopenable { column: *column, row: row.to_string(), why });
            }
            None
        })
        .await?;
        anyhow::ensure!(
            left.is_empty(),
            "after sealing {}.{} again, {} of its values still do not open under the install's key, so nothing was \
             changed. This is a bug in weft: please report it.",
            column.table,
            column.column,
            left.len()
        );
        weft_task_store::documents::record_carried(&tx, column.table, column.column, UNDER_OWN_KEY).await?;
    }
    tx.commit().await?;
    if resealed > 0 {
        tracing::info!(
            target: "weft_access_store::own_key",
            resealed,
            "sealed the stored secrets an older weft kept under its shared key again, under this install's own"
        );
    }
    Ok(resealed)
}

/// Refuse a key that is not the one this database's secrets were sealed
/// under. A boot under another key (a secrets file replaced, restored
/// from another install, or a database restored beside the wrong file)
/// would otherwise start, seal new values under it, and leave the
/// database holding two sets that no one key opens.
///
/// One read: the first value of each of `columns`, by its row's key. One
/// value per column is enough, because this runs at every boot before any
/// role serves, so a database never comes to hold values under two keys.
/// A value that is no sealed text says nothing about the key and is left
/// to whoever reads it; an empty database has nothing to check.
pub async fn key_opens_what_is_stored(pool: &Pool, columns: &[SealedColumn], own: &SealingKey) -> anyhow::Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    let one_of_each: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(nth, SealedColumn { table, column, key, .. })| {
            format!(
                "(SELECT {nth}::int AS nth, t.{key}::text AS row_key, t.{column} AS sealed FROM {table} t \
                 WHERE t.{column} IS NOT NULL ORDER BY t.{key} LIMIT 1)"
            )
        })
        .collect();
    let stored: Vec<(i32, String, String)> =
        pool.all(&one_of_each.join(" UNION ALL "), &[]).await.context("read one stored secret of each kind to check the install's key")?;
    let under_another: Vec<(SealedColumn, String)> = stored
        .into_iter()
        .filter(|(_, _, sealed)| own.open_bytes(sealed) == Err(NotOpened::AnotherKey))
        .map(|(nth, row, _)| (columns[nth as usize], row))
        .collect();
    anyhow::ensure!(under_another.is_empty(), "{}", another_key(&under_another));
    Ok(())
}

/// What a person reads when the install's key is not the one its database
/// was sealed under: which stored values say so, that nothing was changed,
/// and what to put back.
fn another_key(under_another: &[(SealedColumn, String)]) -> String {
    let mut said = format!(
        "this install's {key} does not open what its database holds, so nothing was changed and the install did \
         not start. The key is not the one these were sealed under:\n",
        key = crate::crypt::KEY_ENV
    );
    for (column, row) in under_another {
        said.push_str(&format!("  {}.{}, row {} = {row}\n", column.table, column.column, column.key));
    }
    said.push_str(&way_back());
    said
}

/// What every refusal over the key ends on: first where the key is and to
/// put the right one back, and only then the one way on without it
/// (`weft_core::sealing_key::FORGET_COMMAND`), for a local install and for
/// a cloud one.
fn way_back() -> String {
    format!(
        "First, put the right key back. On a local install it is the {key} line of the install's secrets file \
         (`weft daemon which` prints the path): restore that file from the backup taken with the database, then \
         start again. On a cloud install it is the secret named {key}: give it back the value it had.\n\
         Only if that key is gone for good, or you are replacing it on purpose: `{forget}` lists what this install's \
         key does not open, asks you to confirm, and forgets exactly that, so the install starts and each service \
         can be connected again. A cloud install has no command of the CLI for it: run `{runtime_forget}` once as \
         its roles run (their image, their secrets).",
        key = crate::crypt::KEY_ENV,
        forget = weft_core::sealing_key::FORGET_COMMAND,
        runtime_forget = weft_core::sealing_key::RUNTIME_FORGET_COMMAND,
    )
}

/// One stored row holding a sealed value nothing opens any more.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Unreadable {
    /// What the row is ([`SealedColumn::holds`], or its [`Apart`]'s).
    pub holds: &'static str,
    pub table: &'static str,
    pub key: &'static str,
    pub row: String,
    /// What names it in the clear, when something does.
    pub named: Option<String>,
}

/// What one look at the sealed columns found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    /// The rows holding a value the install's key does not open, each once.
    pub unreadable: Vec<Unreadable>,
    /// How many sealed values the key opens, and how many there are.
    pub opens: usize,
    pub sealed: usize,
}

impl Found {
    /// The rows of `table` among the unreadable, by their key.
    pub fn rows_of(&self, table: &str) -> Vec<String> {
        self.unreadable.iter().filter(|u| u.table == table).map(|u| u.row.clone()).collect()
    }
}

/// What [`forget_unreadable`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum Forgot {
    /// Everything stored opens: there was nothing to forget.
    Nothing,
    /// Rows do not open and nothing was removed.
    Asked(Found),
    /// The rows that were removed.
    Done(Found),
}

/// What a person types to confirm forgetting `found`: the count, so they
/// have seen how much goes. The program that showed them the list adds
/// the list's [`code`] itself.
pub fn typed(found: &Found) -> String {
    format!("forget {}", found.unreadable.len())
}

/// A short code of exactly which rows `found` lists (their table, key
/// column and key, never a value): another set of rows, of the same size
/// or not, has another code.
pub fn code(found: &Found) -> String {
    use sha2::Digest as _;
    let mut hash = sha2::Sha256::new();
    // `unreadable` is sorted and holds each row once.
    for u in &found.unreadable {
        for part in [u.table, u.key, u.row.as_str()] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
    }
    hash.finalize().iter().take(4).map(|byte| format!("{byte:02x}")).collect()
}

/// The words that confirm forgetting exactly `found`: what a person types
/// ([`typed`]) and the list's [`code`]. A script passes them whole.
pub fn confirmation(found: &Found) -> String {
    format!("{} {}", typed(found), code(found))
}

/// What a person is told before anything is forgotten: how much the key
/// opens, how many rows of each kind it does not, each by its name when
/// one is stored in the clear, and what forgetting it leaves behind.
/// Never a secret: nothing here was opened.
pub fn told(found: &Found) -> String {
    let Found { unreadable, opens, sealed } = found;
    let mut kinds: std::collections::BTreeMap<&str, Vec<&Unreadable>> = Default::default();
    for u in unreadable {
        kinds.entry(u.holds).or_default().push(u);
    }
    let mut said = format!(
        "This install's key opens {opens} of the {sealed} sealed value{} it stores. It does not open what these {} row{} hold:\n",
        if *sealed == 1 { "" } else { "s" },
        unreadable.len(),
        if unreadable.len() == 1 { "" } else { "s" }
    );
    for (holds, rows) in kinds {
        said.push_str(&format!("  {} x {holds}\n", rows.len()));
        for u in rows.iter().take(LISTED) {
            match &u.named {
                Some(named) => said.push_str(&format!("      {named}\n")),
                None => said.push_str(&format!("      {} {} = {}\n", u.table, u.key, u.row)),
            }
        }
        if rows.len() > LISTED {
            said.push_str(&format!("      and {} more\n", rows.len() - LISTED));
        }
    }
    if *opens == 0 {
        said.push_str(&format!(
            "The key opens nothing at all, which usually means it is the wrong key or a mistyped one, not that these are \
             lost: check the {} this install runs with before you forget anything.\n",
            crate::crypt::KEY_ENV
        ));
    }
    said.push_str(
        "Whatever the key opens stays as it is. A run that is waiting and later asks for something forgotten fails \
         then, and has to be started again.",
    );
    said
}

/// Every row of `columns` holding a value that `own` does not open, in
/// the transaction `tx`, which decides what is seen: a snapshot for a
/// listing, the locked tables for a removal.
///
/// A value still under the key older installs shared, in a column the
/// boot has not carried yet, is not unreadable: the next boot seals it
/// again ([`seal_under_own_key`]).
async fn find(tx: &Transaction<'_>, columns: &[SealedColumn], own: &SealingKey) -> anyhow::Result<Found> {
    let carried = weft_task_store::documents::recorded(tx).await.context("read which sealed columns were carried")?;
    let shared = SealingKey::older_installs_shared();
    let mut unreadable: BTreeSet<Unreadable> = BTreeSet::new();
    let (mut opens, mut sealed) = (0usize, 0usize);
    for column in columns {
        let not_carried = carried.get(&(column.table.to_string(), column.column.to_string())) != Some(&UNDER_OWN_KEY);
        walk_named(tx, *column, |row| {
            sealed += 1;
            if own.open_bytes(row.sealed).is_ok() || (not_carried && shared.open_bytes(row.sealed).is_ok()) {
                opens += 1;
            } else {
                unreadable.insert(Unreadable {
                    holds: match (row.apart, column.apart) {
                        (true, Some(apart)) => apart.holds,
                        _ => column.holds,
                    },
                    table: column.table,
                    key: column.key,
                    row: row.key.to_string(),
                    named: row.named.map(str::to_string),
                });
            }
            None
        })
        .await?;
    }
    Ok(Found { unreadable: unreadable.into_iter().collect(), opens, sealed })
}

/// The way out when the key the database was sealed under is gone, or is
/// being replaced on purpose: remove every row holding a value that the
/// install's key `own` does not open, and nothing else. Never part of a
/// boot: a person runs it, having been told first to put the right key
/// back.
///
/// Without `said` it only looks, from one read-only snapshot that takes
/// no table lock, so it answers beside a running install, whose reads
/// and writes it neither waits on nor holds up, and removes nothing
/// ([`Forgot::Asked`]). Only a table held whole (a boot's carry, a
/// migration) makes it wait, for [`LOCK_WAIT`](weft_task_store::schema_guard::LOCK_WAIT)
/// at most, and then it ends saying so.
///
/// With `said`, which must be the [`confirmation`] of exactly the rows
/// that are there now (another set, even of the same size, is refused),
/// it removes them in one transaction with the tables locked. A lock it
/// cannot get within [`LOCK_WAIT`](weft_task_store::schema_guard::LOCK_WAIT)
/// ends it with nothing changed. `also` runs in that transaction before
/// the rows go, for what other tables keep about them. Removing a row is
/// what forgetting it through weft does (a connection's row takes the
/// picks that named it with it, so each field asks for a connection
/// again). Before the commit every value left is read back, so the boot
/// that follows passes [`key_opens_what_is_stored`].
pub async fn forget_unreadable(
    pool: &Pool,
    columns: &[SealedColumn],
    own: &SealingKey,
    said: Option<&str>,
    also: impl AsyncFnOnce(&Transaction<'_>, &Found) -> anyhow::Result<()>,
) -> anyhow::Result<Forgot> {
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    let Some(said) = said else {
        tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY").await?;
        tx.batch_execute(&format!("SET LOCAL lock_timeout = '{}'", weft_task_store::schema_guard::LOCK_WAIT)).await?;
        let found = find(&tx, columns, own).await.with_context(|| {
            format!(
                "list what the key does not open. A table that something holds whole for more than {} ends the listing \
                 (a start of the install holds them so while it seals what is stored again): run this again once that \
                 has ended",
                weft_task_store::schema_guard::LOCK_WAIT
            )
        })?;
        return Ok(if found.unreadable.is_empty() { Forgot::Nothing } else { Forgot::Asked(found) });
    };
    tx.batch_execute(&format!("SET LOCAL lock_timeout = '{}'", weft_task_store::schema_guard::LOCK_WAIT)).await?;
    for table in columns.iter().map(|c| c.table).collect::<BTreeSet<_>>() {
        tx.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")).await.with_context(|| {
            format!(
                "{table} is in use by something that did not let go within {}, so nothing was forgotten. Stop the \
                 install's runtime, then run this again",
                weft_task_store::schema_guard::LOCK_WAIT
            )
        })?;
    }
    let found = find(&tx, columns, own).await?;
    if found.unreadable.is_empty() {
        return Ok(Forgot::Nothing);
    }
    let wanted = confirmation(&found);
    anyhow::ensure!(
        said.trim() == wanted,
        "'{}' does not confirm what is stored now, so nothing was forgotten. {}\nTo forget exactly these, confirm with: {wanted}",
        said.trim(),
        told(&found)
    );
    also(&tx, &found).await?;
    for u in &found.unreadable {
        tx.execute(&format!("DELETE FROM {} WHERE {}::text = $1", u.table, u.key), &[&u.row])
            .await
            .with_context(|| format!("forget {} {} = {}", u.table, u.key, u.row))?;
    }
    let left = find(&tx, columns, own).await?;
    anyhow::ensure!(
        left.unreadable.is_empty(),
        "after forgetting, {} rows still do not open, so nothing was changed. This is a bug in weft: please report it.",
        left.unreadable.len()
    );
    tx.commit().await?;
    Ok(Forgot::Done(found))
}

/// Nothing else to do in a forgetting's transaction: for a store whose
/// rows no other table keeps anything about.
pub async fn nothing_else(_: &Transaction<'_>, _: &Found) -> anyhow::Result<()> {
    Ok(())
}

/// Seal again every value of `column` that opens under `shared` and not
/// under `own`; a value that opens under neither joins `unopenable`.
async fn carry(
    tx: &Transaction<'_>,
    column: SealedColumn,
    own: &SealingKey,
    shared: &SealingKey,
    unopenable: &mut Vec<Unopenable>,
) -> anyhow::Result<usize> {
    walk(tx, column, |row, sealed| match own.open_bytes(sealed) {
        Ok(_) => None,
        Err(NotOpened::AnotherKey) => match shared.open_bytes(sealed) {
            Ok(plain) => Some(own.seal_bytes(&plain)),
            Err(why) => {
                unopenable.push(Unopenable { column, row: row.to_string(), why });
                None
            }
        },
        Err(why) => {
            unopenable.push(Unopenable { column, row: row.to_string(), why });
            None
        }
    })
    .await
}

/// Read every value of `column`, a page at a time, handing each to
/// `each` with the key of its row; a value `each` answers with a text is
/// replaced by it. Answers how many were replaced.
///
/// The rows are walked by where they physically sit (`ctid`), which needs
/// no knowledge of the table's key and finds each row again in one step.
/// It holds because the table is locked for the whole transaction, or,
/// for a read alone, because the transaction reads one snapshot. A
/// replaced row's new copy may sit further on and be read once more,
/// which is why `each` must leave alone a value it already handled. The
/// order is by the row's own `ctid` (`t.ctid`): the bare name would be
/// the text column the read returns, and text orders `(10,1)` before
/// `(2,1)`, which skips rows.
async fn walk(
    tx: &Transaction<'_>,
    column: SealedColumn,
    mut each: impl FnMut(&str, &str) -> Option<String>,
) -> anyhow::Result<usize> {
    walk_named(tx, column, |row| each(row.key, row.sealed)).await
}

/// One row a walk hands over: its key, its sealed value, what names it in
/// the clear ([`SealedColumn::named`], or its [`Apart`]'s), and whether
/// it is one of the rows told apart.
struct Walked<'a> {
    key: &'a str,
    sealed: &'a str,
    named: Option<&'a str>,
    apart: bool,
}

/// [`walk`], handing `each` the whole row ([`Walked`]).
async fn walk_named(
    tx: &Transaction<'_>,
    column: SealedColumn,
    mut each: impl FnMut(Walked<'_>) -> Option<String>,
) -> anyhow::Result<usize> {
    let SealedColumn { table, column: name, key, named, apart, .. } = column;
    let (apart_when, apart_named) = apart.map_or(("FALSE", "NULL"), |apart| (apart.when, apart.named));
    let read = format!(
        "SELECT t.ctid::text AS at, t.{key}::text AS row_key, t.{name} AS sealed, \
                (CASE WHEN ({apart_when}) THEN ({apart_named}) ELSE ({named}) END)::text AS named, ({apart_when}) AS apart \
         FROM {table} t WHERE t.{name} IS NOT NULL AND t.ctid > $1::text::tid ORDER BY t.ctid LIMIT $2"
    );
    let write = format!("UPDATE {table} SET {name} = $1 WHERE ctid = $2::text::tid AND {name} = $3");
    let mut after = "(0,0)".to_string();
    let mut replaced = 0usize;
    loop {
        let page: Vec<(String, String, String, Option<String>, bool)> =
            tx.all(&read, &[&after, &PAGE_ROWS]).await.with_context(|| format!("read {table}.{name}"))?;
        let Some((last, ..)) = page.last() else { return Ok(replaced) };
        let last = last.clone();
        for (at, row, sealed, named, apart) in &page {
            let Some(resealed) = each(Walked { key: row, sealed, named: named.as_deref(), apart: *apart }) else { continue };
            let written = tx.execute(&write, &[&resealed, at, sealed]).await.with_context(|| format!("write {table}.{name}"))?;
            anyhow::ensure!(written == 1, "{table}.{name}, row {key} = {row}: the row moved while its table was locked");
            replaced += 1;
        }
        after = last;
    }
}

/// What a person reads when values open under neither key: which rows,
/// that nothing was changed, and the two ways on.
fn refusal(unopenable: &[Unopenable]) -> String {
    let mut said = format!(
        "{} stored secret{} open under neither this install's key nor the key older installs shared, so nothing was \
         changed and the install did not start.\n",
        unopenable.len(),
        if unopenable.len() == 1 { "" } else { "s" },
    );
    for u in unopenable.iter().take(LISTED) {
        let why = match &u.why {
            NotOpened::AnotherKey => "sealed under another key".to_string(),
            NotOpened::Malformed(why) => format!("not sealed text: {why}"),
        };
        said.push_str(&format!("  {}.{}, row {} = {} ({why})\n", u.column.table, u.column.column, u.column.key, u.row));
    }
    if unopenable.len() > LISTED {
        said.push_str(&format!("  and {} more\n", unopenable.len() - LISTED));
    }
    said.push_str(&way_back());
    said
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The refusal names each row, says nothing changed, and ends on the
    /// way back.
    #[test]
    fn the_refusal_names_the_rows_and_both_ways_on() {
        let grant = |column| SealedColumn::of("access_grant", column, "id", "", "NULL");
        let said = refusal(&[
            Unopenable { column: grant("values_sealed"), row: "g1".into(), why: NotOpened::AnotherKey },
            Unopenable { column: grant("registration_sealed"), row: "g1".into(), why: NotOpened::AnotherKey },
            Unopenable {
                column: SealedColumn::of("access_connect", "pkce_verifier", "state", "", "NULL"),
                row: "it's".into(),
                why: NotOpened::Malformed("it is not base64".into()),
            },
        ]);
        assert!(said.starts_with("3 stored secrets open under neither"), "{said}");
        assert!(said.contains("nothing was changed"), "{said}");
        assert!(said.contains("access_grant.values_sealed, row id = g1 (sealed under another key)"), "{said}");
        assert!(said.contains("access_connect.pkce_verifier, row state = it's (not sealed text: it is not base64)"), "{said}");
        assert!(said.contains("CREDENTIAL_ENCRYPTION_KEY") && said.contains("weft daemon which"), "{said}");
        put_back_comes_before_forgetting(&said);
    }

    /// The refusal of a key that is not the database's names the rows
    /// that say so, the file, and what to put back.
    #[test]
    fn a_key_that_is_not_the_databases_is_named_with_the_way_back() {
        let said = another_key(&[(SEALED_COLUMNS[0], "g1".into())]);
        assert!(said.contains("nothing was changed") && said.contains("did not start"), "{said}");
        assert!(said.contains("access_grant.values_sealed, row id = g1"), "{said}");
        assert!(said.contains("CREDENTIAL_ENCRYPTION_KEY") && said.contains("weft daemon which"), "{said}");
        put_back_comes_before_forgetting(&said);
    }

    /// Every refusal over the key says to put the right key back before
    /// it names the command that forgets, for a local install and a cloud
    /// one.
    fn put_back_comes_before_forgetting(said: &str) {
        let put_back = said.find("First, put the right key back").expect(said);
        let forget = said.find(weft_core::sealing_key::FORGET_COMMAND).expect(said);
        assert!(put_back < forget, "{said}");
        assert!(said.contains(weft_core::sealing_key::RUNTIME_FORGET_COMMAND), "a cloud operator is told something they can do: {said}");
    }

    fn lost(column: SealedColumn, row: &str, named: Option<&str>) -> Unreadable {
        Unreadable { holds: column.holds, table: column.table, key: column.key, row: row.into(), named: named.map(str::to_string) }
    }

    /// What is about to be forgotten is told by kind and by name, with
    /// how much the key does open and what forgetting leaves behind.
    #[test]
    fn what_is_forgotten_is_told_by_name_with_what_the_key_opens() {
        let found = Found {
            unreadable: vec![
                lost(SEALED_COLUMNS[0], "g1", Some("slack \"Work\" (me@example.com)")),
                lost(SEALED_COLUMNS[0], "g2", Some("notion")),
                lost(SEALED_COLUMNS[4], "k1", None),
            ],
            opens: 5,
            sealed: 9,
        };
        let said = told(&found);
        assert!(said.starts_with("This install's key opens 5 of the 9 sealed values it stores. It does not open what these 3 rows hold:"), "{said}");
        assert!(said.contains("2 x saved connection (each field that used it asks for a connection again)"), "{said}");
        assert!(said.contains("slack \"Work\" (me@example.com)") && said.contains("access_transfer_key id = k1"), "{said}");
        assert!(said.contains("has to be started again"), "a waiting run is spoken for: {said}");
        assert!(!said.contains("wrong key"), "a key that opens something is not doubted: {said}");

        let none = told(&Found { opens: 0, sealed: 4, ..found.clone() });
        assert!(none.contains("opens 0 of the 4") && none.contains("wrong key or a mistyped one"), "{none}");
    }

    /// The confirmation names the exact rows listed: a person types the
    /// count, and the code beside it changes with any row of the set.
    #[test]
    fn the_confirmation_is_bound_to_the_rows_listed() {
        let of = |rows: &[&str]| Found {
            unreadable: rows.iter().map(|row| lost(SEALED_COLUMNS[0], row, Some("secret-free"))).collect(),
            opens: 0,
            sealed: rows.len(),
        };
        let (one, other) = (of(&["g1", "g2"]), of(&["g1", "g3"]));
        assert_eq!(typed(&one), "forget 2");
        assert_eq!(typed(&other), "forget 2");
        assert_eq!(confirmation(&one), format!("forget 2 {}", code(&one)));
        assert_eq!(code(&one).len(), 8);
        assert_ne!(code(&one), code(&other), "the same count over other rows is another list");
        assert_eq!(code(&one), code(&Found { opens: 7, sealed: 9, ..one.clone() }), "only the rows that go count");
        // A table and a key that run together are not another table's rows.
        let mut moved = of(&["g1", "g2"]);
        moved.unreadable[0].table = "access_grantid";
        moved.unreadable[0].key = "";
        assert_ne!(code(&one), code(&moved));
    }

    #[test]
    fn every_sealed_column_of_the_store_is_listed_once() {
        let mut seen = BTreeSet::new();
        for c in SEALED_COLUMNS {
            assert!(seen.insert((c.table, c.column)), "{}.{} is listed twice", c.table, c.column);
            assert!(crate::GROUP.tables.contains(&c.table), "{} is not one of the store's tables", c.table);
        }
    }
}
