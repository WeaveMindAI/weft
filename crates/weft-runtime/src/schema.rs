//! The install's database schema: every group of tables it holds, in one
//! list. The boot applies it in one guarded pass, the migration generator
//! (`examples/schema_migration.rs`) writes migrations from it, and the
//! agreement test (`tests/db/schema_agreement.rs`) builds from it, so none
//! of the three can leave a group out. Beside it, every column of JSON
//! documents whose rows outlive an update ([`documents`]), carried to
//! today's shape by the same boot.

use anyhow::Context as _;
use weft_platform_traits::config::{InstallConfig, PlatformConfig};
use weft_task_store::documents::Encoding;
use weft_task_store::schema_guard::{self, BuiltBeforeTheHistory, Epoch};
use weft_access_store::own_key::SealedColumn;
use weft_task_store::{Document, SchemaGroup};

/// The parts of the list, in dependency order: each role's groups, as
/// that role's crate orders them, then the runtime's own. The runtime-file
/// plane names no table outside its own group (its two `REFERENCES
/// runtime_file(key)` stay inside it), and [`ROLE_REVISION`] none at all,
/// so they go last.
static PARTS: &[&[&SchemaGroup]] = &[
    weft_dispatcher::app::DISPATCHER_GROUPS,
    &[&weft_broker::runtime_store::GROUP],
    &[&ROLE_REVISION],
];

/// The `role_revision` table's group, which no longer has a table: the
/// copies of a role once said there which revision of it was serving, and
/// a copy of an older one stopped on its own. The install workflow now
/// stops them (`.github/workflows/install-gcp.yml`). Its history drops the
/// table from a database that has it, so the group stays, with nothing in
/// it, as long as that history does.
static ROLE_REVISION: SchemaGroup = SchemaGroup { name: "role_revision", tables: &[], ddl: &[], seed: &[], data_steps: &[] };

/// Every schema group the install's database holds, in dependency order.
pub fn groups() -> Vec<&'static SchemaGroup> {
    PARTS.iter().flat_map(|part| part.iter().copied()).collect()
}

/// Every column of JSON documents whose rows outlive a weft update, with
/// the steps that carry an older weft's rows to today's shape
/// (`weft_task_store::documents`). Each one's samples, one file per
/// version, are under `documents/<table>.<column>/` in this crate, and the
/// `documents` test below checks them against today's types.
///
/// Columns not listed, and why:
/// - Rows that do not outlive an update: task payloads and results, an
///   OAuth connect or picker in flight (`access_connect`,
///   `access_picker`, `access_connect_result`, minutes), worker leases,
///   the announcement outbox.
/// - Columns that are no one type: `signal.kind_state` (each listener
///   kind keeps its own keys there), `alarm.body` (the body of whichever
///   route the wake calls), `infra_event.payload` (a type chosen by the
///   row's `kind`), `signal.auth_config`, `parked_fire.payload` and
///   `dated_send.payload` (a trigger's event as it came). Registering one means one document per
///   kind, the day one of those shapes changes.
/// - Plain maps and lists of strings (`access_grant.value_names`,
///   `granted_scopes`, `project_definition.infra_places`), and values a
///   node or a person wrote, which weft never reshapes.
/// - Sealed columns ([`sealed_columns`]): only the access store's codec
///   opens them (`crypt.rs`, with the credential key), so carrying one
///   forward needs a step that runs where that key is. None of their types
///   has changed shape; the one carry they have had is to the install's
///   own key ([`seal_under_own_key`]).
pub fn documents() -> Vec<&'static Document> {
    DOCUMENTS.iter().collect()
}

static DOCUMENTS: &[Document] = &[
    // A connection's snapshot of its service's recipe, kept as long as the
    // connection. Its events recipes are hashed into `events_recipe_hash`,
    // and a pasted connection made before ways records its one way in `way`.
    Document::of(
        &weft_core::AccessSpec::STORED,
        "access_grant",
        "spec",
        Encoding::Json,
        weft_access_store::SPEC_FILLS,
        Some(weft_access_store::rederive_grant_columns),
    ),
    // The events recipes a service declared, kept under their hash.
    Document::of(
        &weft_core::access::events::STORED_EVENTS,
        "service_events_recipe",
        "events_json",
        Encoding::Json,
        &[],
        Some(weft_access_store::rekey_events_recipes),
    ),
    // A run's record, kept as long as the run.
    Document::of(
        &weft_journal::stored::STORED_EVENTS,
        "run_log",
        "events",
        Encoding::Zstd { level: weft_journal::stored::LEVEL },
        &[],
        None,
    ),
    // How a run was asked for: the same type, and the same steps, as a
    // saved spec file.
    Document::of(&weft_core::run_spec::RunSpec::STORED, "run", "spec", Encoding::Json, &[], None),
    // A signal's spec and the program it was registered by.
    Document::of(
        &weft_core::primitive::SignalSpec::STORED,
        "signal",
        "spec_json",
        Encoding::Json,
        weft_dispatcher::store::SIGNAL_SPEC_FILLS,
        None,
    ),
    Document::of(&weft_core::project::hash::ProgramIdentity::STORED, "signal", "program_json", Encoding::Json, &[], None),
    // A trigger's last bake.
    Document::of(&weft_dispatcher::store::TriggerBake::STORED, "trigger_bake", "bake_json", Encoding::Json, &[], None),
    // Every program a project ran, kept under its hash (which an upgrade
    // keeps: `weft_core::project::hash::compute_definition_hash`), and the
    // project's current one.
    Document::of(
        &weft_core::project::ProjectDefinition::STORED,
        "project_definition",
        "project_json",
        Encoding::Json,
        &[],
        None,
    ),
    Document::of(&weft_core::project::ProjectDefinition::STORED, "project", "project_json", Encoding::Json, &[], None),
    // A project's resync, kept after it ends when a person gave it up (what
    // it left down). Version 2 moved its drive out to `resync_driver`, and
    // the table's check keeps it out.
    Document::of(
        &weft_dispatcher::task_kinds::resync::ResyncPlan::STORED,
        "project",
        "resync",
        Encoding::Json,
        weft_dispatcher::project_store::RESYNC_FILLS,
        None,
    ),
    // What the project's running build was compiled with: with its name
    // and files, the request the maintenance lift builds again.
    Document::of(&weft_core::builds::BuildInputs::STORED, "project", "running_build_inputs", Encoding::Json, &[], None),
    // What a version build waiting on its images was compiled with: it
    // waits across an update, and registers with them once they are built.
    Document::of(&weft_core::builds::BuildInputs::STORED, "version_build", "inputs", Encoding::Json, &[], None),
    // The program a trigger was activated on.
    Document::of(
        &weft_core::project::hash::ProgramIdentity::STORED,
        "trigger_activation",
        "activation_program",
        Encoding::Json,
        &[],
        None,
    ),
    // The health rules an infra node wrote.
    Document::of(&weft_core::infra::health::STORED_RULES, "infra_node", "health_rules_json", Encoding::Json, &[], None),
];

/// The boot's schema work over every group, with every column of
/// documents carried between its two parts
/// (`weft_task_store::schema_guard::apply_schema`): every pending
/// migration across every group runs in one global id order (the order
/// the agreement test replays), and a mismatch anywhere surfaces in ONE
/// error naming every stale group together. Serialization across racing
/// boots is the guard's own job. Runs BEFORE any role's state is built; no
/// role applies schema of its own.
pub async fn apply(pool: &weft_task_store::db::Pool) -> anyhow::Result<()> {
    weft_task_store::apply_schema(pool, &groups(), &documents()).await.context("apply the schema")
}

/// Every column of the install's database that holds text sealed under
/// the credential key: the access store's own, and the value of each
/// secret a run made, which the broker seals with the same key
/// (`weft_broker::records`). A new sealed column goes here, or the carry
/// below never reaches it.
pub fn sealed_columns() -> Vec<SealedColumn> {
    let mut columns: Vec<SealedColumn> = weft_access_store::own_key::SEALED_COLUMNS
        .iter()
        .map(|column| SealedColumn { apart: (column.table == "access_grant").then_some(PUBLISHED), ..*column })
        .collect();
    columns.push(SealedColumn::of(
        "run_secret",
        "sealed",
        "secret_id",
        "secret a run sealed to reveal later (a run that asks for it fails then, and has to be started again)",
        "'run ' || t.run_id::text",
    ));
    columns
}

/// The connections an infra node published, among the saved ones: no
/// field picks one of those, so none asks for it again. They are told as
/// their own kind, by node and project (the `project` table is this
/// schema's, which is why it is said here and not in the access store).
const PUBLISHED: weft_access_store::own_key::Apart = weft_access_store::own_key::Apart {
    when: "t.published_by_node IS NOT NULL",
    holds: "connection an infra node published (no field asks for it again: run `weft infra rebake <node>` in its \
            project, and the node publishes a new one, or says what its infrastructure needs first)",
    named: "'node ' || t.published_by_node || coalesce(' (instance ' || t.instance_id || ')', '') || ' in project ' \
            || coalesce((SELECT p.name FROM project p WHERE p.id = t.project_id), t.project_id::text)",
};

/// A local install's boot, after [`apply`]: every stored secret an older
/// weft sealed under the key all local installs shared is sealed again
/// under `own`, this install's key, once
/// (`weft_access_store::own_key`). A value that opens under neither key
/// stops the boot with nothing changed, naming its row. Once that is
/// done, each boot checks instead that `own` opens what the database
/// holds ([`sealing_key_opens_what_is_stored`]). A cloud install always
/// had a key of its own, so its boot makes the check alone.
pub async fn seal_under_own_key(pool: &weft_task_store::db::Pool, own: &weft_access_store::SealingKey) -> anyhow::Result<()> {
    weft_access_store::own_key::seal_under_own_key(pool, &sealed_columns(), own)
        .await
        .context("seal the stored secrets under this install's own key")?;
    Ok(())
}

/// Refuse to boot under a key that does not open what the database
/// holds (`weft_access_store::own_key::key_opens_what_is_stored`): one
/// read, before any role serves.
pub async fn sealing_key_opens_what_is_stored(pool: &weft_task_store::db::Pool, own: &weft_access_store::SealingKey) -> anyhow::Result<()> {
    weft_access_store::own_key::key_opens_what_is_stored(pool, &sealed_columns(), own).await
}

/// `weft-runtime forget-unreadable`: on the database at `url` (the one
/// the roles boot on), list or forget what the install's key `own` does
/// not open ([`forget_unreadable_on`]). Never part of a boot.
pub async fn forget_unreadable(url: &str, own: &weft_access_store::SealingKey, said: Option<&str>) -> anyhow::Result<weft_access_store::own_key::Forgot> {
    let pool = weft_task_store::db::connect(url, HISTORY_POOL, HISTORY_POOL_WAIT, weft_task_store::db::Waits::Expected)
        .await
        .context("connect to the database")?;
    forget_unreadable_on(&pool, own, said).await
}

/// `weft_access_store::own_key::forget_unreadable` over every sealed
/// column of the schema, with what the schema's other tables keep about a
/// row that goes ([`let_go_of`]) put right in the same transaction.
pub async fn forget_unreadable_on(
    pool: &weft_task_store::db::Pool,
    own: &weft_access_store::SealingKey,
    said: Option<&str>,
) -> anyhow::Result<weft_access_store::own_key::Forgot> {
    weft_access_store::own_key::forget_unreadable(pool, &sealed_columns(), own, said, let_go_of).await
}

/// What other tables keep about the rows a forgetting is about to remove,
/// each left in a state weft already repairs or shows:
///
/// - A signal whose subscription goes is marked as its connection's
///   change marks it (`signal.access_stale`), so the dispatcher registers
///   it again and its first wake subscribes afresh, and it does not sit
///   silent until its old renewal time while its node says "subscribed".
///   One whose connection goes too is marked by that row's own trigger,
///   and comes up once the service is connected again.
/// - A baked output that names a connection that goes is no longer saved
///   (`infra_node.baked_json`), so a run that reads it runs the node,
///   which publishes a new connection or says in its own words what it
///   needs, where the saved value would fail every run with "access not
///   found".
async fn let_go_of(tx: &weft_task_store::db::Transaction<'_>, found: &weft_access_store::own_key::Found) -> anyhow::Result<()> {
    use weft_task_store::db::Client as _;
    let subscriptions = found.rows_of("signal_subscription");
    if !subscriptions.is_empty() {
        // The rows locked in token order first, the order everything that
        // locks several signals takes them in.
        let marked = tx
            .execute(
                "WITH locked AS MATERIALIZED ( \
                     SELECT token FROM signal \
                      WHERE token IN (SELECT signal_token FROM signal_subscription WHERE id = ANY($1)) AND NOT holds AND NOT access_stale \
                      ORDER BY token FOR UPDATE) \
                 UPDATE signal s SET access_stale = TRUE FROM locked l WHERE s.token = l.token",
                &[&subscriptions],
            )
            .await
            .context("mark the signals whose subscription is forgotten")?;
        if marked > 0 {
            // SYNC: 'weft_access_remade' <-> crates/weft-dispatcher/src/holders.rs (ACCESS_REMADE_CHANNEL)
            tx.execute("SELECT pg_notify('weft_access_remade', '')", &[]).await?;
        }
    }
    for connection in found.rows_of("access_grant") {
        type Copy = (uuid::Uuid, String, Option<String>, String);
        let copies: Vec<Copy> = tx
            .all("SELECT project_id, node_id, instance_id, baked_json FROM infra_node WHERE strpos(baked_json, $1) > 0 FOR UPDATE", &[&connection])
            .await
            .context("read the baked outputs that name a forgotten connection")?;
        for (project, node, instance, baked) in copies {
            let mut baked: std::collections::BTreeMap<String, serde_json::Value> =
                serde_json::from_str(&baked).with_context(|| format!("read what {node} baked"))?;
            baked.retain(|_, value| !names(value, &connection));
            tx.execute(
                "UPDATE infra_node SET baked_json = $4 WHERE project_id = $1 AND node_id = $2 AND instance_id IS NOT DISTINCT FROM $3",
                &[&project, &node, &instance, &serde_json::to_string(&baked)?],
            )
            .await
            .with_context(|| format!("drop what {node} baked for a forgotten connection"))?;
        }
    }
    Ok(())
}

/// Whether `value` holds the text `id` anywhere in it.
fn names(value: &serde_json::Value, id: &str) -> bool {
    match value {
        serde_json::Value::String(text) => text == id,
        serde_json::Value::Array(items) => items.iter().any(|item| names(item, id)),
        serde_json::Value::Object(fields) => fields.values().any(|field| names(field, id)),
        _ => false,
    }
}

/// A boot's error, with the way out of a database from before the
/// history ([`BuiltBeforeTheHistory`]) worded for where the install runs.
/// The guard's own text names the local way out; a cloud install has no
/// `./setup.sh` to run, and its way out is the install workflow, which
/// runs [`wipe_older`] (`database-history --wipe-older`) before it deploys
/// anything. Any other error is returned as it is.
pub fn explain(e: anyhow::Error, platform: &PlatformConfig) -> anyhow::Error {
    match platform {
        PlatformConfig::Local(_) => e,
        PlatformConfig::Gcp(_) => on_cloud(e),
    }
}

/// [`explain`] on a cloud install.
fn on_cloud(e: anyhow::Error) -> anyhow::Error {
    if !e.chain().any(|cause| cause.is::<BuiltBeforeTheHistory>()) {
        return e;
    }
    // SYNC: reset_database, reset_leftovers, reset_code <-> .github/workflows/install-gcp.yml (on.workflow_dispatch.inputs),
    //       crates/weft-runtime/src/reset.rs (next)
    anyhow::anyhow!(
        "{} The way out is a reset, which wipes this database and builds this weft's in its place: it deletes \
         every project's run history, versions and stored connections; your project folders are untouched. Run \
         the install workflow again with its reset_database input on. That run wipes nothing: it lists what weft \
         started for your projects (their workers and infra), and its log ends with what to set (reset_leftovers \
         and reset_code) on the run that does the reset.",
        BuiltBeforeTheHistory::WHAT
    )
}

/// How many connections [`database_history`] and [`wipe_older`] open: one
/// for the work, one spare for the documents' pass of a wipe's rebuild.
const HISTORY_POOL: u32 = 2;
/// How long it waits for one of them.
const HISTORY_POOL_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The database at `url`, and where it stands against this weft's history.
async fn history_of(url: &str) -> anyhow::Result<(weft_task_store::db::Pool, Epoch)> {
    let pool = weft_task_store::db::connect(url, HISTORY_POOL, HISTORY_POOL_WAIT, weft_task_store::db::Waits::Expected)
        .await
        .context("connect to the database")?;
    let found = schema_guard::epoch(&pool).await.context("read the database's history")?;
    Ok((pool, found))
}

/// `weft-runtime database-history --wipe-older`: the way out of a database
/// built before this weft's history. It wipes the database at `url` and
/// builds this weft's schema in its place
/// (`weft_task_store::schema_guard::rebuild_from_before_the_history`, the
/// boot's own schema work), and refuses any other: a current database is
/// never wiped.
///
/// The wipe forgets every project, so before it, what weft started for
/// them on `config`'s platform is listed and settled as `leftovers` says
/// (with `seen`, the code of the list that decision was taken on), or as
/// the person at `console` answers ([`crate::reset`]). Nothing of
/// that is looked at for a database that is not wiped.
pub async fn wipe_older(
    url: &str,
    config: &InstallConfig,
    leftovers: Option<crate::reset::Leftovers>,
    seen: Option<&str>,
    console: &dyn crate::reset::Console,
) -> anyhow::Result<Epoch> {
    // Refuses a local install before the database is opened.
    let (runner, host) = crate::platform::for_reset(config)?;
    let (pool, found) = history_of(url).await?;
    if let Some(why) = schema_guard::nothing_to_wipe(&found) {
        anyhow::bail!(why);
    }
    crate::reset::reset(runner.as_ref(), host.as_ref(), leftovers, seen, console, || async {
        schema_guard::rebuild_from_before_the_history(&pool, &groups(), &documents()).await
    })
    .await?;
    Ok(found)
}

/// `weft-runtime database-history`: where the database at `url` (the one
/// the roles boot on) stands against this weft's history. It says the
/// [`Epoch`] and fails on the two a boot refuses, so a caller (the install
/// workflow) learns from the exit status alone whether the roles can
/// boot. The way out of an older one is [`wipe_older`].
pub async fn database_history(url: &str) -> anyhow::Result<Epoch> {
    let (_pool, found) = history_of(url).await?;
    anyhow::ensure!(
        found != Epoch::Older,
        "{} Run this again with --wipe-older to wipe it and build this weft's schema in its place, \
         which deletes every project's run history, versions and stored connections (on a cloud \
         install, the install workflow's reset_database input does this).",
        BuiltBeforeTheHistory::WHAT
    );
    match found.refusal() {
        Some(refused) => Err(refused),
        None => Ok(found),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// On a cloud install, the boot's refusal of a database from before
    /// the history names the install workflow's way out, however deep in
    /// the boot's error it sits, and any other error stays as it was.
    #[test]
    fn a_cloud_boot_names_the_workflow_way_out() {
        let refused = anyhow::Error::new(BuiltBeforeTheHistory).context("apply the schema");
        assert!(refused.to_string().contains("apply the schema"));
        let said = format!("{:#}", on_cloud(refused));
        assert!(said.starts_with(BuiltBeforeTheHistory::WHAT), "{said}");
        assert!(said.contains("reset_database"), "{said}");
        assert!(!said.contains("./setup.sh"), "{said}");

        let other = format!("{:#}", on_cloud(anyhow::anyhow!("the database is not reachable").context("apply the schema")));
        assert_eq!(other, "apply the schema: the database is not reachable");
    }

    /// Two groups of one name would share one stamp and one migration
    /// folder, and a table in two groups would be built twice.
    #[test]
    fn every_group_and_every_table_is_listed_once() {
        let groups = groups();
        let mut names: Vec<&str> = groups.iter().map(|g| g.name).collect();
        names.sort_unstable();
        let before = names.len();
        names.dedup();
        assert_eq!(names.len(), before, "a group is listed twice");
        let mut tables: Vec<&str> = groups.iter().flat_map(|g| g.tables.iter().copied()).collect();
        tables.sort_unstable();
        let before = tables.len();
        tables.dedup();
        assert_eq!(tables.len(), before, "a table belongs to two groups");
        assert!(names.contains(&"runtime_file"), "the broker's runtime-file plane is in the list");
        for document in documents() {
            assert!(tables.contains(&document.table), "document '{}': no schema group owns its table", document.name());
        }
    }

    /// Every column the schema names as sealed (`..._sealed`, or `sealed`)
    /// is in the list the carry to the install's own key walks, each in a
    /// table of the schema with the key column it names, so a new sealed
    /// column cannot be left out of it. (`access_connect.pkce_verifier` is
    /// sealed without saying so in its name, and is listed by hand.)
    #[test]
    fn every_sealed_column_of_the_schema_is_carried() {
        let groups = groups();
        let listed = sealed_columns();
        let mut named_sealed = Vec::new();
        for ddl in groups.iter().flat_map(|g| g.ddl.iter()) {
            let mut table: Option<&str> = None;
            for line in ddl.lines().map(str::trim) {
                if let Some(rest) = line.strip_prefix("CREATE TABLE IF NOT EXISTS ") {
                    table = rest.split_whitespace().next();
                    continue;
                }
                let Some(column) = line.split_whitespace().next() else { continue };
                if line.starts_with("--") || !(column == "sealed" || column.ends_with("_sealed")) {
                    continue;
                }
                named_sealed.push((table.expect("a column sits in a table"), column));
            }
        }
        assert!(named_sealed.len() >= 6, "the scan found the sealed columns: {named_sealed:?}");
        for (table, column) in &named_sealed {
            assert!(listed.iter().any(|c| c.table == *table && c.column == *column), "{table}.{column} is sealed and not carried");
        }
        let tables: Vec<&str> = groups.iter().flat_map(|g| g.tables.iter().copied()).collect();
        for c in &listed {
            assert!(tables.contains(&c.table), "{}.{}: no schema group owns its table", c.table, c.column);
        }
        assert!(listed.iter().any(|c| c.table == "access_connect" && c.column == "pkce_verifier"));
    }

    /// The boot carries a document column to a newer shape by walking its
    /// table's primary key, so every table holding one declares a key; a
    /// table without one would stop the boot the first time its document's
    /// version moved.
    #[test]
    fn every_table_holding_documents_has_a_primary_key() {
        let groups = groups();
        for document in documents() {
            let opening = format!("CREATE TABLE IF NOT EXISTS {} (", document.table);
            let created = groups
                .iter()
                .flat_map(|g| g.ddl.iter())
                .find_map(|ddl| ddl.find(&opening).map(|at| &ddl[at + opening.len()..]))
                .unwrap_or_else(|| panic!("document '{}': no CREATE TABLE for '{}'", document.name(), document.table));
            let statement = created.split("CREATE ").next().unwrap_or(created);
            assert!(
                statement.contains("PRIMARY KEY"),
                "table '{}' holds document '{}' and declares no primary key",
                document.table,
                document.name()
            );
        }
    }

    /// Every registered column's committed samples, one file per version
    /// (`documents/<table>.<column>/v<N>.json`, each a list of documents,
    /// the same documents in every version): today's holds exactly what
    /// today's types read and write back, and every older one, carried
    /// through the steps, lands on today's.
    #[test]
    fn every_document_sample_reads_as_todays_type() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("documents");
        let mut failures = Vec::new();
        for document in documents() {
            let dir = root.join(document.name());
            let current = document.version();
            let sample = |version: weft_core::stored::Version| -> Result<Vec<serde_json::Value>, String> {
                let path = dir.join(format!("v{version}.json"));
                let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
                serde_json::from_str(&text).map_err(|e| format!("{} is not a JSON list: {e}", path.display()))
            };
            let today = match sample(current) {
                Ok(today) => today,
                Err(e) => {
                    failures.push(format!("{}: {e}", document.name()));
                    continue;
                }
            };
            let round_trip = document.read();
            for (at, (doc, read)) in today.iter().map(|doc| (doc, round_trip(doc.clone()))).enumerate() {
                match read {
                    Ok(written) if written == *doc => {}
                    Ok(written) => failures.push(format!(
                        "{} v{current}.json, document {at}: today's type writes it back differently, so its \
                         shape changed. Bump the document's version: add a step for the change next to the \
                         type, and a v{}.json holding these documents in the new shape.\n  stored:  {doc}\n  \
                         written: {written}",
                        document.name(),
                        current + 1
                    )),
                    Err(e) => failures.push(format!(
                        "{} v{current}.json, document {at}: does not read as today's type ({e}), so its shape \
                         changed. Bump the document's version: add a step for the change next to the type, and \
                         a v{}.json holding these documents in the new shape.",
                        document.name(),
                        current + 1
                    )),
                }
            }
            for version in 1..current {
                let older = match sample(version) {
                    Ok(older) => older,
                    Err(e) => {
                        failures.push(format!("{}: {e}", document.name()));
                        continue;
                    }
                };
                if older.len() != today.len() {
                    failures.push(format!("{} v{version}.json holds {} documents and v{current}.json {}: \
                         every version holds the same documents", document.name(), older.len(), today.len()));
                    continue;
                }
                for (at, (mut doc, want)) in older.into_iter().zip(&today).enumerate() {
                    match weft_core::stored::upgrade(document.steps(), version, &mut doc) {
                        Ok(()) if doc == *want => {}
                        Ok(()) => failures.push(format!(
                            "{} v{version}.json, document {at}: carried to v{current} it is not v{current}.json's \
                             document {at}.\n  carried: {doc}\n  today:   {want}",
                            document.name()
                        )),
                        Err(e) => failures.push(format!("{} v{version}.json, document {at}: {e}", document.name())),
                    }
                }
            }
            let stray: Vec<String> = std::fs::read_dir(&dir)
                .map(|entries| {
                    entries
                        .filter_map(|e| e.ok()?.file_name().into_string().ok())
                        .filter(|name| !(1..=current).any(|v| *name == format!("v{v}.json")))
                        .collect()
                })
                .unwrap_or_default();
            if !stray.is_empty() {
                failures.push(format!("{}: files no version is at: {}", document.name(), stray.join(", ")));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n\n"));
    }
}
