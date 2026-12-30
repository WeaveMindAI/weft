//! What the writes and reads of a run's record carry: its rows, its
//! stored program, what a write says, a run's fate, a claim's answer, and
//! how a record is walked page by page. The SQL is
//! `weft_journal_store::record`.

use serde::{Deserialize, Serialize};
use weft_core::run::CancelCause;
use weft_core::project::ProjectDefinition;
use weft_core::run_settings::KeepFor;
use weft_core::RunId;

use crate::costs::Cost;
use crate::events::RunEvent;
use crate::traits::JournalRow;

/// Who the record says wrote a row the dispatcher wrote (`run_log.writer`).
pub const DISPATCHER: &str = "dispatcher";

/// Who the record says wrote the ending of a run its worker gave up
/// (`weft_journal_store::record::give_up_in`): the broker, in the worker's stead, under a name of
/// its own, so a late batch of the worker's for that same place in the
/// record is refused rather than taken for one already applied.
pub const GAVE_UP: &str = "gave-up";

/// One row of a run's record as stored: its place in the run's order and
/// its events, compressed (`crate::stored`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLogRow {
    pub seq: i32,
    #[serde(with = "base64_bytes")]
    pub events: Vec<u8>,
    /// The version its events were written at (`run_log.events_version`,
    /// `crate::stored::STORED_EVENTS`).
    pub events_version: weft_core::stored::Version,
}

impl RunLogRow {
    /// `events`, all of one run, as this weft writes them at `seq`.
    pub fn of(seq: i32, events: &[RunEvent]) -> Self {
        RunLogRow { seq, events: crate::stored::encode(events), events_version: crate::stored::STORED_EVENTS.version() }
    }
}

/// A program a run runs, as the record keeps it (`project_definition`,
/// under its hash). A run started with bounds runs a cut of its project
/// (`weft_core::project::cut`): the cut is a program of its own, kept the
/// first time a run names it, so the run reads it back by its hash like
/// any other (on every resume, for every reader of its record).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredProgram {
    pub project_id: uuid::Uuid,
    pub definition_hash: String,
    pub project_json: String,
    /// The version its JSON was written at
    /// (`ProjectDefinition::STORED`).
    pub project_json_version: weft_core::stored::Version,
}

/// Its program goes into JSONB (`weft_record_batch`'s `p_programs`) as one
/// JSON string, so a NUL in a node's value is the escaped text `\\u0000`
/// there, never a NUL; the rest is hashes and ids.
impl StoredProgram {
    /// `program`, of `project_id`, under the hash it is read back by.
    pub fn of(project_id: uuid::Uuid, program: &ProjectDefinition) -> anyhow::Result<Self> {
        Ok(Self {
            project_id,
            definition_hash: weft_core::project::hash::compute_definition_hash(program)?,
            // A string, not the program's JSON itself: a NUL in a node's
            // value must stay escaped text inside the JSONB it goes into.
            project_json: serde_json::to_string(program)?,
            project_json_version: ProjectDefinition::STORED.version(),
        })
    }

    /// Refuse a program that is not what it says: written at another
    /// version than today's (only a worker an older weft built sends one,
    /// and it is never accommodated: `weft resync` rebuilds it), no
    /// program of its project, or not hashing to the hash it is kept under
    /// (a run reading it back by that hash would run something else).
    pub fn check(&self) -> anyhow::Result<()> {
        let today = ProjectDefinition::STORED.version();
        anyhow::ensure!(
            self.project_json_version == today,
            "program {} is written at version {}, and this weft reads version {today}: the worker that sent it was built by another weft; `weft resync` rebuilds it",
            self.definition_hash,
            self.project_json_version
        );
        let program: ProjectDefinition = serde_json::from_str(&self.project_json)
            .map_err(|e| anyhow::anyhow!("program {}: {e}", self.definition_hash))?;
        anyhow::ensure!(program.id == self.project_id, "program {} is of project {}, not {}", self.definition_hash, program.id, self.project_id);
        let hash = weft_core::project::hash::compute_definition_hash(&program)?;
        anyhow::ensure!(hash == self.definition_hash, "program {} hashes to {hash}", self.definition_hash);
        Ok(())
    }
}

/// The program a run runs, as its birth names it and its start keeps it:
/// the program (a cut of the registered one, or the registered one
/// itself when the cut keeps everything) and, for a cut, the registered
/// program it was cut from. Built once ([`Self::of`]); the birth
/// (`crate::birth::Birth`) names the run's program from it, and the start
/// that keeps the cut (`weft_journal_store::record::Queued`, a worker's batch) keeps it from it, so
/// the two cannot name different programs.
#[derive(Debug, Clone)]
pub struct RunsProgram {
    stored: std::sync::Arc<StoredProgram>,
    cut_from: Option<String>,
}

impl RunsProgram {
    /// `cut`, of `project_id`, cut from the registered program whose hash
    /// is `registered_hash`. A cut that hashes to the registered program
    /// is that program: it names no `cut_from` and keeps nothing.
    pub fn of(registered_hash: &str, project_id: uuid::Uuid, cut: &ProjectDefinition) -> anyhow::Result<Self> {
        let stored = StoredProgram::of(project_id, cut)?;
        let cut_from = (stored.definition_hash != registered_hash).then(|| registered_hash.to_string());
        Ok(Self { stored: std::sync::Arc::new(stored), cut_from })
    }

    /// The hash the run's birth names its program by.
    pub fn definition_hash(&self) -> &str {
        &self.stored.definition_hash
    }

    /// The registered program a cut was cut from
    /// (`RunEvent::RunStarted::cut_from`); `None` for the registered
    /// program itself.
    pub fn cut_from(&self) -> Option<&str> {
        self.cut_from.as_deref()
    }

    /// What the run's start keeps with it: the cut, when it is one. The
    /// registered program is kept already, by the build that registered it.
    pub fn kept(&self) -> Option<&std::sync::Arc<StoredProgram>> {
        self.cut_from.is_some().then_some(&self.stored)
    }

    /// How many bytes the program's JSON, held written out here, weighs.
    pub fn json_bytes(&self) -> usize {
        self.stored.project_json.len()
    }
}

/// A run's record as read, raw: its rows from some `seq` on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawRecord {
    pub rows: Vec<RunLogRow>,
}

impl RawRecord {
    /// The record's events, each with its place. One row that does not
    /// decode fails the whole read: a fold over part of a run rebuilds a
    /// run that never was.
    pub fn decode(&self, run_id: RunId) -> Result<Vec<JournalRow>, String> {
        let (decoded, bad) = self.decode_lossy(run_id);
        match bad.into_iter().next() {
            Some((_, reason)) => Err(reason),
            None => Ok(decoded),
        }
    }

    /// The record's events for DISPLAY: every row that decodes, and the
    /// place (`seq`) and reason of each row that does not, so a reader
    /// shows what exists and says what it cannot, where it sits.
    pub fn decode_lossy(&self, run_id: RunId) -> (Vec<JournalRow>, Vec<(i32, String)>) {
        let mut decoded = Vec::new();
        let mut bad = Vec::new();
        for row in &self.rows {
            match crate::stored::decode(run_id, &row.events, row.events_version) {
                Ok(events) => decoded
                    .extend(events.into_iter().enumerate().map(|(index, event)| JournalRow { seq: row.seq, index: index as u32, event })),
                Err(reason) => bad.push((row.seq, reason)),
            }
        }
        (decoded, bad)
    }

    /// The record's events, in order (see [`Self::decode`]).
    pub fn events(&self, run_id: RunId) -> Result<Vec<RunEvent>, String> {
        Ok(self.decode(run_id)?.into_iter().map(|row| row.event).collect())
    }
}

/// How a run ended, as its row says (`run.outcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Completed,
    Failed,
    Cancelled,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// A run's ending, as its row keeps it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ending {
    pub at: i64,
    pub outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_cause: Option<CancelCause>,
}

impl Ending {
    /// The ending `event` records, if it is one.
    pub fn of(event: &RunEvent) -> Option<Self> {
        let at = event.at_unix() as i64;
        match event {
            RunEvent::RunCompleted { .. } => Some(Self { at, outcome: Outcome::Completed, error: None, cancel_cause: None }),
            RunEvent::RunFailed { error, .. } => Some(Self { at, outcome: Outcome::Failed, error: Some(error.clone()), cancel_cause: None }),
            RunEvent::RunCancelled { cause, .. } => {
                Some(Self { at, outcome: Outcome::Cancelled, error: None, cancel_cause: cause.clone() })
            }
            _ => None,
        }
    }
}

/// What a write of a run's events says about the run besides its rows:
/// the costs its metered calls reported (each a row of `run_cost`,
/// `crate::costs`), how many firings it skipped, its ending, and the
/// answers it took (so the waiting answers go, `parked_fire`). Read off
/// the events by whoever writes them, so a run's row and its log never
/// disagree.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Written {
    pub costs: Vec<Cost>,
    pub skipped: i32,
    pub ended: Option<Ending>,
    pub resolved: Vec<String>,
    /// The outputs that came close to what a wire carries or were cut, one
    /// entry per output. Empty for nearly every write, and then not sent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub weighed: Vec<Weighed>,
}

/// One output that came close to what a wire carries, or was cut to fit
/// it, as `output_weight` keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Weighed {
    pub node_id: String,
    pub port: String,
    /// What the node sent, in bytes of JSON.
    pub bytes: i64,
    pub cut: bool,
    pub at_unix: i64,
}

impl Weighed {
    /// What `event` says of an output, when it is about one's weight.
    /// Nothing for one that was left out: no program reads it, so there is
    /// nothing to change about it.
    pub fn of(event: &RunEvent) -> Option<Self> {
        let RunEvent::OutputWeighed { node_id, port, weight, at_unix, .. } = event else { return None };
        (!weight.left_out).then(|| Self {
            node_id: node_id.clone(),
            port: port.clone(),
            bytes: weight.bytes as i64,
            cut: weight.cut.is_some(),
            at_unix: *at_unix as i64,
        })
    }

    /// `all` with one entry per output, in the outputs' order: the last cut
    /// one, or the last one when none was cut.
    pub fn one_per_output(all: impl Iterator<Item = Self>) -> Vec<Self> {
        let mut kept: std::collections::BTreeMap<(String, String), Self> = Default::default();
        for weighed in all {
            let at = (weighed.node_id.clone(), weighed.port.clone());
            match kept.get(&at) {
                Some(had) if (had.cut, had.at_unix) > (weighed.cut, weighed.at_unix) => {}
                _ => {
                    kept.insert(at, weighed);
                }
            }
        }
        kept.into_values().collect()
    }
}

impl Written {
    /// What `events`, one write of one run, say. A run has one ending: a
    /// second one in its record would be a writer's bug, and the first
    /// stands.
    pub fn of(events: &[RunEvent]) -> Self {
        let mut written = Self { costs: Cost::all_of(events), ..Self::default() };
        for event in events {
            match event {
                RunEvent::NodeSkipped { .. } => written.skipped += 1,
                RunEvent::SuspensionResolved { token, .. } | RunEvent::SuspensionSkipped { token, .. } => {
                    written.resolved.push(token.clone())
                }
                _ => {}
            }
            if written.ended.is_none() {
                written.ended = Ending::of(event);
            }
        }
        written.weighed = Weighed::one_per_output(events.iter().filter_map(Weighed::of));
        written
    }
}

/// The columns a run's row is born with, read off its birth (its
/// `RunStarted`), with how long it is kept once it ended, resolved
/// against its project's default.
// SYNC: Born's fields <-> weft_record_batch's `p_born` (crates/weft-dispatcher/src/store/postgres.rs)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Born {
    pub project_id: uuid::Uuid,
    pub phase: String,
    pub kind: String,
    pub keeping: String,
    pub recorded: bool,
    pub entry_node: Option<String>,
    pub instance_id: Option<String>,
    pub fired_by: Option<String>,
    pub source_version: Option<String>,
    pub definition_hash: Option<String>,
    /// The registered program a run of a cut was cut from
    /// (`RunEvent::RunStarted::cut_from`).
    pub cut_from: Option<String>,
    pub binary_hash: Option<String>,
    pub seed_of: Option<RunId>,
    pub started_at: i64,
    pub keep_for: Option<i64>,
    /// The version a spec on this row is written at (`run.spec_version`,
    /// `RunSpec::STORED`): a run born in a batch holds no spec, and the
    /// column, NOT NULL with no default, is still bound by every writer.
    pub spec_version: weft_core::stored::Version,
}

/// Ids, names weft checked and hashes, nothing a node or a person handed
/// over as a value: it goes into JSONB (`p_born`).
impl Born {
    /// The row `birth` makes, kept for `keep_for` once it ended; `None`
    /// when `birth` is not a birth.
    pub fn of(birth: &RunEvent, keep_for: KeepFor) -> Option<Self> {
        let RunEvent::RunStarted {
            project_id, entry_node, phase, definition_hash, cut_from, binary_hash, source_version, run_kind, seed, instance,
            fired_trigger, settings, at_unix, ..
        } = birth
        else {
            return None;
        };
        Some(Self {
            project_id: *project_id,
            phase: phase.as_str().to_string(),
            kind: run_kind.as_str().to_string(),
            keeping: settings.keeping().as_str().to_string(),
            recorded: settings.recorded(),
            entry_node: (!entry_node.is_empty()).then(|| entry_node.clone()),
            instance_id: instance.as_ref().map(|instance| instance.as_str().to_string()),
            fired_by: fired_trigger.clone(),
            source_version: source_version.clone(),
            definition_hash: definition_hash.clone(),
            cut_from: cut_from.clone(),
            binary_hash: binary_hash.clone(),
            seed_of: seed.as_ref().map(|seed| seed.parent),
            started_at: *at_unix as i64,
            keep_for: keep_for.seconds(),
            spec_version: weft_core::run_spec::RunSpec::STORED.version(),
        })
    }
}

/// What became of one run of a batch (`weft_journal_store::record::record_batch`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fate {
    /// Its rows went in.
    Accepted,
    /// The same rows were already there, written by this writer: a batch
    /// sent again after its answer was lost. Nothing changed.
    AlreadyApplied,
    /// A run that started in this batch, which another worker bore first
    /// (two workers took one fire): it is theirs, and nothing of this one
    /// went in.
    BornElsewhere,
    /// A run that started in this batch for a project `weft rm` is
    /// removing ([`PROJECT_BEING_REMOVED`]): nothing of it went in.
    ProjectRemoving,
    /// Its rows do not follow on from its record under this writer (it
    /// lost the run to another worker, or the run ended or was let go), or
    /// it started for a project that has no row: nothing went in.
    Refused,
}

impl Fate {
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        Ok(match text {
            "accepted" => Self::Accepted,
            "already_applied" => Self::AlreadyApplied,
            "born_elsewhere" => Self::BornElsewhere,
            "project_removing" => Self::ProjectRemoving,
            "refused" => Self::Refused,
            other => anyhow::bail!("the record answered a run with '{other}', which weft does not read"),
        })
    }
}

/// A queued run as the worker that claimed it starts from: how it is
/// fenced (its epoch, which its batches carry), how many times it was
/// handed to a worker, its program, a cancel already waiting for it, and
/// the memory note of the worker it was lost by, when that worker went
/// away with its memory nearly full (`run.lost_memory_full_at`,
/// `weft_task_wire::worker_door::MemoryNote`). Its record the worker
/// reads after, page by page (`weft_journal_store::record::read_page`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claimed {
    pub epoch: i32,
    pub attempts: i32,
    pub definition_hash: String,
    pub cancel_requested: Option<CancelCause>,
    pub lost_full: Option<weft_task_wire::worker_door::MemoryNote>,
}

/// Until when a run claimed or born by a worker at `now` counts as
/// delivered to that worker though its lease is not written yet
/// (`run.delivered_until`): one lease length at this install's pace. The
/// worker's first tick lands well within it, and the lost-run sweep leaves
/// the run alone until then (`weft_task_store::run_held_until_sql!`).
pub fn delivered_until(now: i64) -> i64 {
    now + weft_core::time_scale::scaled_secs(weft_task_wire::worker_door::WORKER_LEASE_SECS)
}

/// The most rows one page of a record holds (`weft_journal_store::record::read_page`): enough that
/// a long run of small rows reads in few trips, few enough that a page
/// of them decoded stays small next to what a reader keeps.
pub const PAGE_ROWS: i64 = 512;

/// The most bytes one page of a record carries (`weft_journal_store::record::read_page`). One
/// row is one write, which can weigh as much as a whole batch of a
/// worker's writes (`weft_broker_client::protocol::JOURNAL_RECORD_BODY_LIMIT`),
/// so a page is cut by weight as well as by count; a single row heavier
/// than this is a page of its own.
pub const PAGE_BYTES: i64 = 8 * 1024 * 1024;

/// One page of a run's record, raw ([`RawRecord`]) or decoded (its
/// rows): what [`fold_pages`] walks a record by.
pub trait RecordPage: Send + 'static {
    /// The page's last row; `None` for the empty page past the record's end.
    fn last_seq(&self) -> Option<i32>;
}

impl RecordPage for RawRecord {
    fn last_seq(&self) -> Option<i32> {
        self.rows.last().map(|row| row.seq)
    }
}

impl RecordPage for Vec<JournalRow> {
    fn last_seq(&self) -> Option<i32> {
        self.last().map(|row| row.seq)
    }
}

/// Read a run's record after `after` page by page (`read` answers the
/// page after a row, as `weft_journal_store::record::read_page` does, raw or decoded), handing each
/// page to `step` with `state` on the blocking pool, and answer the state
/// once the record is read: whatever the record's length, a reader holds
/// one page of it plus what it keeps. A page `step` refuses ends the read
/// with its error. Every reader of a record page by page walks it here,
/// so how pages follow one another (the next one after the last row of
/// this one, an empty one past the end) lives once.
pub async fn fold_pages<S, Page, Read, Fut, Step>(mut read: Read, after: Option<i32>, mut state: S, step: Step) -> anyhow::Result<S>
where
    S: Send + 'static,
    Page: RecordPage,
    Read: FnMut(Option<i32>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Page>>,
    Step: Fn(&mut S, Page) -> anyhow::Result<()> + Clone + Send + 'static,
{
    let mut after = after;
    loop {
        let page = read(after).await?;
        let Some(last) = page.last_seq() else { return Ok(state) };
        let step = step.clone();
        state = crate::on_blocking_pool(move || step(&mut state, page).map(|()| state)).await?;
        after = Some(last);
    }
}

/// A row's events on the wire, which is JSON: base64.
mod base64_bytes {
    use base64::Engine as _;

    pub fn serialize<S: serde::Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        base64::engine::general_purpose::STANDARD.decode(text).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> RunId {
        RunId::from_u128(3)
    }

    /// A program a worker sends is kept only at today's version, of its
    /// own project, under its own hash.
    #[test]
    fn a_program_is_kept_only_at_todays_version_under_its_own_hash() {
        let project = uuid::Uuid::from_u128(9);
        let empty = serde_json::json!({ "id": project, "nodes": [], "edges": [] }).to_string();
        let fresh = StoredProgram::of(project, &serde_json::from_str(&empty).unwrap()).unwrap();
        fresh.check().expect("today's program under its own hash");
        let older = StoredProgram { project_json_version: ProjectDefinition::STORED.version() - 1, ..fresh.clone() };
        assert!(older.check().unwrap_err().to_string().contains("weft resync"));
        let mislabelled = StoredProgram { definition_hash: "the-hash-it-was-made-under".into(), ..fresh.clone() };
        assert!(mislabelled.check().unwrap_err().to_string().contains("hashes to"));
        let elsewhere = StoredProgram { project_id: uuid::Uuid::from_u128(10), ..fresh };
        assert!(elsewhere.check().unwrap_err().to_string().contains("is of project"));
    }

    /// A write says each heavy output once, a cut one over one that only
    /// came close, and a write with none carries no key for them.
    #[test]
    fn a_write_says_each_heavy_output_once() {
        use weft_core::storage::fit::{Cut, OutputWeight};
        let weighed = |port: &str, bytes: u64, cut: bool, at_unix: u64| RunEvent::OutputWeighed {
            run_id: run(),
            node_id: "fetch".into(),
            frames: Vec::new(),
            port: port.into(),
            weight: OutputWeight { bytes, cut: cut.then_some(Cut { kept_bytes: 100, kept_end: false, items: None, declare: None }), left_out: port == "unread" },
            at_unix,
        };
        let written = Written::of(&[weighed("a", 90, false, 1), weighed("a", 300, true, 2), weighed("b", 85, false, 2), weighed("a", 95, false, 3), weighed("b", 86, false, 4), weighed("unread", 300, false, 5)]);
        let said: Vec<(&str, i64, bool, i64)> = written.weighed.iter().map(|w| (w.port.as_str(), w.bytes, w.cut, w.at_unix)).collect();
        assert_eq!(said, [("a", 300, true, 2), ("b", 86, false, 4)]);
        let quiet = serde_json::to_value(Written::of(&[RunEvent::RunCompleted { run_id: run(), at_unix: 5 }])).unwrap();
        assert!(quiet.get("weighed").is_none(), "{quiet}");
    }

    /// An ending with no error and no cause carries neither key: the batch
    /// reads each key as the row's value, and a JSON `null` would land as
    /// a value no reader decodes.
    #[test]
    fn an_ending_without_a_cause_carries_no_cause() {
        let completed = Ending::of(&RunEvent::RunCompleted { run_id: run(), at_unix: 5 }).unwrap();
        let wire = serde_json::to_value(&completed).unwrap();
        assert_eq!(wire, serde_json::json!({ "at": 5, "outcome": "completed" }));
        assert_eq!(serde_json::from_value::<Ending>(wire).unwrap(), completed);
        let cancelled = Ending::of(&RunEvent::RunCancelled { run_id: run(), reason: "stopped".into(), cause: Some(CancelCause::User), at_unix: 6 }).unwrap();
        assert!(serde_json::to_value(&cancelled).unwrap().get("cancel_cause").is_some());
    }

    /// A row that does not decode fails the strict read whole, and the
    /// display read keeps every other row and names the bad one.
    #[test]
    fn a_bad_row_fails_the_strict_read_and_is_named_by_the_display_read() {
        let run_id = run();
        let completed = RunEvent::RunCompleted { run_id, at_unix: 2 };
        let record = RawRecord {
            rows: vec![
                RunLogRow { seq: 1, events: b"not zstd".to_vec(), events_version: crate::stored::STORED_EVENTS.version() },
                RunLogRow::of(2, std::slice::from_ref(&completed)),
            ],
        };
        assert!(record.decode(run_id).unwrap_err().contains(&run_id.to_string()));
        let (rows, bad) = record.decode_lossy(run_id);
        assert_eq!(rows.iter().map(|row| (row.seq, row.index)).collect::<Vec<_>>(), [(2, 0)]);
        assert!(matches!(rows[0].event, RunEvent::RunCompleted { at_unix: 2, .. }));
        assert_eq!(bad.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(), [1], "the bad row is named by its place");
    }

    /// A write's costs, skips, answers and ending are read off its events;
    /// a cost nobody could put a figure on is kept as unknown, and the
    /// first ending stands.
    #[test]
    fn a_write_says_what_its_events_say() {
        let run_id = run();
        let cost = |amount_usd| RunEvent::CostReported {
            run_id,
            node_id: "llm".into(),
            frames: Vec::new(),
            cost_id: "c".into(),
            service: "s".into(),
            model: None,
            amount_usd,
            billed: false,
            origin: weft_core::CredentialOwner::Platform,
            metadata: serde_json::Value::Null,
            charge: None,
            at_unix: 1,
        };
        let events = vec![
            cost(Some(0.25)),
            cost(None),
            RunEvent::NodeSkipped {
                run_id,
                node_id: "x".into(),
                frames: Vec::new(),
                reason: weft_core::run::skip::SkipReason::DidNotFlow,
                at_unix: 1,
            },
            RunEvent::SuspensionResolved { run_id, token: "t".into(), value: serde_json::Value::Null, at_unix: 2 },
            RunEvent::RunFailed { run_id, error: "boom".into(), at_unix: 3 },
            RunEvent::RunCompleted { run_id, at_unix: 4 },
        ];
        let written = Written::of(&events);
        assert_eq!(written.costs.iter().map(|cost| (cost.index, cost.amount_usd)).collect::<Vec<_>>(), [(0, Some(0.25)), (1, None)]);
        assert_eq!(written.skipped, 1);
        assert_eq!(written.resolved, vec!["t".to_string()]);
        assert_eq!(written.ended, Some(Ending { at: 3, outcome: Outcome::Failed, error: Some("boom".into()), cancel_cause: None }));
    }

    /// A record read raw decodes to its events with their places, and
    /// crosses the wire whole.
    #[test]
    fn a_raw_record_decodes_with_its_places() {
        let run_id = run();
        let birth = RunEvent::RunStarted {
            run_id,
            project_id: uuid::Uuid::nil(),
            entry_node: "door".into(),
            phase: weft_core::context::Phase::Fire,
            definition_hash: Some("d".into()),
            binary_hash: None, cut_from: None, given: Default::default(),
            source_version: None,
            run_kind: weft_core::run::RunKind::Project,
            seed: None,
            instance: None,
            instance_values: Default::default(),
            picks: Default::default(),
            stand_in: None, fired_trigger: None,
            settings: Default::default(),
            at_unix: 0,
        };
        let done = RunEvent::RunCompleted { run_id, at_unix: 1 };
        let record = RawRecord {
            rows: vec![
                RunLogRow::of(0, std::slice::from_ref(&birth)),
                RunLogRow::of(1, std::slice::from_ref(&done)),
            ],
        };
        let rows = record.decode(run_id).unwrap();
        assert_eq!(rows.iter().map(|row| (row.seq, row.index)).collect::<Vec<_>>(), vec![(0, 0), (1, 0)]);
        assert!(matches!(&rows[0].event, RunEvent::RunStarted { entry_node, .. } if entry_node == "door"));
        let wire = serde_json::to_string(&record).unwrap();
        assert_eq!(serde_json::from_str::<RawRecord>(&wire).unwrap(), record, "a record crosses the wire whole");
    }
}
