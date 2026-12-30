//! `resync` task: one resync's take-down and bring-back, carried out
//! apart from the request that asked for it.
//!
//! `weft resync` takes a project's triggers that are on and behind the
//! registered build down with the person's answers, lets the runs going
//! on the old version finish (or cancels them, `--running cancel`), and
//! only then brings them back on the new one, so nothing on the old
//! version is cut off when the new one takes over (locally, takes the
//! project's port from the old worker). Between
//! the two halves those triggers are off, so the work must not stop
//! halfway whatever happens to the request (its caller goes away, a
//! process restarts) or to one step (a database blip, a worker that could
//! not be reached). The request checks everything it can refuse for
//! first, then writes the resync down on the project row
//! (`project.resync`, a [`ResyncPlan`]: for each owner, the triggers that
//! were on), enters the project's `resyncing` transition and enqueues this
//! task in one transaction, and follows the task to its end
//! (`crate::api::project::resync`).
//!
//! The task first tries every owner's trigger setup on the new build with
//! every trigger still on (`crate::api::project::resync_try_setup`), unless
//! the person asked for it after (`weft resync --setup after`): one that
//! fails ends the resync there, at rest, with nothing taken down
//! ([`ResyncPlan::aborted`]). What that setup captured arms nothing: the
//! triggers are set up again as they come back, since the old version may
//! run for long in between, and what a setup reads (a pick, an instance's
//! value, what the old version wrote) may have changed.
//!
//! Then it takes down for good the triggers the build no longer has
//! (`crate::api::project::resync_take_down_removed`), takes every owner's
//! triggers down
//! (`crate::api::project::resync_take_down_owner`), waits for the old
//! version ([`let_the_old_version_finish`]), then brings them back owner
//! by owner (`crate::api::project::resync_bring_back_owner`). It writes
//! down which triggers it takes down, and the builds they fired, before it
//! takes them down, brings back exactly those, writes down that the old
//! version is done (`switching`), and writes each owner it brought back
//! into the plan, so a task run again
//! (its process died, the claim lapsed and another claimed it) carries on
//! where the last stopped, and a trigger that was off, or that went down
//! some other way meanwhile, is never turned on by it; an owner's
//! reactivation it had claimed and not landed is carried on from its rows
//! (`crate::api::project::activate_with`). While a reactivation's setup
//! run waits (on a person, for days), the task's claim rests on that run
//! (`crate::api::project::run_trigger_setup`) and is handed back once it
//! ends (`crate::lapses`).
//!
//! Every drive of a plan has its own id ([`ResyncPlan::driver`]), carried
//! by its task, and every write of the plan is fenced on it: a task of an
//! earlier drive, still finishing a step after the plan was given up or
//! taken up again, writes nothing and turns nothing on.
//!
//! While the project holds the transition, no build registers
//! (`crate::build::waiting`) and no other activation of its triggers
//! starts (`crate::activation_store`).
//!
//! A step that fails is tried again a couple of times, a little later each
//! time; then the resync stops, with why written into its plan for `weft
//! status`, and the plan keeps holding the transition. A step that failed
//! because the install's database was busy or out of reach spends none of
//! those tries: it waits for the database a while longer
//! ([`DATABASE_WAITS`]), then stops waiting on it ([`ResyncWait::Database`]),
//! and the stop is taken up again once the database answers. A step refused
//! because the build cannot run the triggers it brings back (a part they
//! need does not compile) stops it at once: every try, and every resume,
//! runs that same build ([`Stopped::build_cannot_run`]). A stop that waits
//! on something that comes back by itself (the infra its triggers read, an
//! activation still landing) is taken up again when it does
//! ([`retry_stopped`]); any stop is taken up again by `weft resync
//! --resume`; `weft cancel-activate` gives it up, leaving the triggers it
//! had not brought back down, and says which.

use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use weft_core::activation::{ActivationKey, ActivationScope, OwnerTriggers};
use weft_core::deactivation::ResyncProgress;
use weft_core::instance::Owner;
use weft_task_store::executor::TaskExecutor;
use weft_task_wire::tasks::Task;

use crate::api::project::Unrunnable;
use crate::state::DispatcherState;

/// How long a resync waits before it tries a step that failed again, after
/// each failure but the last, which stops it.
const RETRY_WAITS: [u64; 2] = [5, 20];

/// How long a resync waits before it tries again a step that failed
/// because the install's database was busy or out of reach, after each
/// such failure but the last, which stops it waiting on the database
/// ([`ResyncWait::Database`]). Kept apart from [`RETRY_WAITS`]: the step
/// did not fail, the database did not take it, and a busy database is
/// waited out, which takes longer than a blip.
const DATABASE_WAITS: [u64; 4] = [5, 15, 30, 60];

/// How long a caller that waits on the database with no stop to fall back
/// on (a request setting triggers up again after a pick changed,
/// `crate::install_picks`) waits before trying again for the `waited`th
/// time: the resync's own waits ([`DATABASE_WAITS`]), the last repeated for
/// as long as the database does not take it.
pub(crate) fn database_wait(waited: usize) -> std::time::Duration {
    let secs = DATABASE_WAITS.get(waited).or(DATABASE_WAITS.last()).copied().expect("the database waits are not empty");
    weft_core::time_scale::scaled(std::time::Duration::from_secs(secs))
}

/// How long after a resync stopped waiting on the database it is taken up
/// again ([`retry_stopped`]): long enough for the load that refused it to
/// pass, so taking it up again does not land on the same crowd.
const DATABASE_LOOK_AGAIN: std::time::Duration = std::time::Duration::from_secs(30);

/// The steps a stored [`ResyncPlan`] takes from the shape an older weft
/// wrote; `weft_core::stored` says how they run.
pub const RESYNC_UPGRADES: &[&[weft_core::stored::Op]] = &[
    // Version 2: the drive moved to its own column (`project.resync_driver`,
    // filled by `crate::project_store::RESYNC_FILLS`).
    &[weft_core::stored::Op::DropKey { at: "", key: "driver" }],
];

impl ResyncPlan {
    /// A resync as the project row keeps it (`project.resync`).
    pub const STORED: weft_core::stored::Kind<ResyncPlan> = weft_core::stored::Kind::new("resync plan", RESYNC_UPGRADES);

    /// The plan project `project's row holds: `resync`, written at
    /// `version`, and its drive from `resync_driver`.
    pub fn stored(
        project: uuid::Uuid,
        json: impl weft_core::stored::Raw,
        version: weft_core::stored::Version,
        driver: Option<uuid::Uuid>,
    ) -> anyhow::Result<ResyncPlan> {
        let mut plan = Self::STORED.decode(json, version).map_err(|e| e.at(format_args!("project {project}'s resync")))?;
        plan.driver = driver
            .ok_or_else(|| anyhow::anyhow!("project {project} holds a resync with no drive (project.resync_driver is NULL)"))?;
        Ok(plan)
    }

    /// The columns of a project row that hold a plan, as a write sets
    /// them: `$2` its JSON, `$3` the version it is written at, `$4` its
    /// drive. Every write of a plan sets the three together, through
    /// [`Self::row_write`].
    pub const ROW: &'static str = "resync = $2, resync_version = $3, resync_driver = $4";

    /// Write this plan to project `project`'s row, for how many rows it
    /// touched: `sql`, which sets [`Self::ROW`] and names the project as
    /// `$1`, with the plan's JSON, its version and its drive given, and
    /// `more` as `$5` onward.
    pub async fn row_write(
        &self,
        db: &impl weft_task_store::db::Client,
        project: uuid::Uuid,
        sql: &str,
        more: &[weft_task_store::db::Param<'_>],
    ) -> weft_task_store::db::Result<u64> {
        let json = weft_task_store::db::JsonText(self);
        let version = Self::STORED.version();
        let row: [weft_task_store::db::Param<'_>; 4] = [&project, &json, &version, &self.driver];
        let params: Vec<_> = row.into_iter().chain(more.iter().copied()).collect();
        db.execute(sql, &params).await
    }
}

/// A resync under way, as the project row keeps it (`project.resync`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResyncPlan {
    /// The drive under way: minted when the resync begins and each time a
    /// stopped one is taken up again, carried by the task driving it, and
    /// every write of the plan names it. The row keeps it in a column of
    /// its own (`project.resync_driver`), which the store reads it from.
    #[serde(skip)]
    pub driver: uuid::Uuid,
    /// Whose triggers, one owner each, in the order they are resynced.
    /// Empty when the build only lost triggers.
    pub owners: Vec<ResyncOwner>,
    /// The triggers the build no longer has: taken down for good, never
    /// brought back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<OwnerTriggers>,
    /// The setups are still to be tried on the build, before anything goes
    /// down.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub setup_first: bool,
    /// It has taken nothing down yet: a failure ends it instead of stopping
    /// it ([`Self::aborted`]), with the doors it shut (`shut`) put back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nothing_down: bool,
    /// How the triggers of `removed` stood before it shut their doors to
    /// look at what they hold, until it is settled that they go down. The
    /// row's copy is the one that counts: a trigger someone takes down or
    /// turns on meanwhile leaves it (`crate::activation_store`'s writes).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shut: Vec<crate::activation_store::ShutDoor>,
    /// The runs of `removed` that were going when their doors were shut:
    /// waited for, or cancelled, before anything went down.
    #[serde(default, skip_serializing_if = "no_runs")]
    pub removed_runs: u64,
    /// How they go down for the swap.
    pub take_down: weft_core::take_down::TakeDown,
    /// The build it brings live, as the person named it.
    pub build: weft_core::builds::BuildHashes,
    /// The owners brought back so far, the first of `owners` in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resynced: Vec<Owner>,
    /// The addresses their reactivations answer on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub urls: Vec<weft_core::activation::ActivationUrl>,
    /// What its take-downs found held on the triggers, kept or dropped.
    #[serde(default)]
    pub held: weft_core::projects::HeldWork,
    /// The builds the triggers it takes down fired, other than the new
    /// one: the old version, whose runs going it waits for (or cancels)
    /// before the new one takes over. Written with the triggers, before
    /// they come down.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub old_builds: Vec<String>,
    /// The entry tokens of the triggers it takes down, read before they
    /// come down: what the wait for the runs they fired counts at the
    /// workers' door (`crate::drain::Reaching::Fired`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub old_tokens: Vec<String>,
    /// Every owner is down and the old version has nothing left running:
    /// what is left is bringing them back.
    #[serde(default)]
    pub switching: bool,
    /// Runs going on the old version when every owner was down (fired by
    /// the triggers it took down, or on `old_builds`): waited for, or
    /// cancelled.
    #[serde(default)]
    pub runs: u64,
    /// The paused runs it moved onto the new build.
    #[serde(default)]
    pub moved_runs: u64,
    /// The triggers it was asked about that were off, which it never
    /// turns on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub off: Vec<OwnerTriggers>,
    /// Why it stopped, once its tries ran out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<Stopped>,
    /// A person gave it up (`crate::project_store::ProjectStoreOps::give_up_resync`),
    /// or weft did, its plan no longer reading
    /// (`crate::project_store::ProjectStoreOps::give_up_unreadable_resync`):
    /// no drive of it goes on, and this says when and what it left down.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub given_up: Option<GivenUp>,
    /// It ended before it took anything down, and why: a setup it tried
    /// failed, or a trigger the build lost held work it was not told to
    /// drop (`crate::project_store::ProjectStoreOps::abort_resync`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aborted: Option<String>,
}

fn no_runs(runs: &u64) -> bool {
    *runs == 0
}

/// A resync a person gave up: when, and the triggers it had taken down
/// and not brought back at that moment ([`left_down`]). A trigger leaves
/// `left_down` once someone activates or takes it down
/// (`crate::activation_store`'s writes, in their transaction), and `weft
/// status` shows the rest that the program still has until the next
/// resync begins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GivenUp {
    pub at_unix: i64,
    pub left_down: Vec<OwnerTriggers>,
    /// Set when weft gave it up because its plan no longer read: what
    /// it left down is then not known, and `left_down` is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unreadable: Option<UnreadablePlan>,
}

/// A resync's plan as the project row held it when it no longer read,
/// kept on the record that gave it up: why it did not read, and the
/// document itself, which is the only account left of the triggers it
/// had taken down.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnreadablePlan {
    pub error: String,
    pub document: Value,
    pub version: weft_core::stored::Version,
}

impl ResyncPlan {
    /// The record that takes the place of a plan that no longer reads
    /// (`unreadable`): given up at `at_unix`, under a drive of its own,
    /// with nothing of the plan's (none of it read).
    pub fn given_up_unreadable(unreadable: UnreadablePlan, at_unix: i64) -> Self {
        ResyncPlan {
            driver: uuid::Uuid::now_v7(),
            owners: Vec::new(),
            removed: Vec::new(),
            setup_first: false,
            take_down: weft_core::take_down::TakeDown::DEFAULT,
            build: Default::default(),
            resynced: Vec::new(),
            urls: Vec::new(),
            held: Default::default(),
            old_builds: Vec::new(),
            old_tokens: Vec::new(),
            switching: false,
            runs: 0,
            moved_runs: 0,
            nothing_down: false,
            shut: Vec::new(),
            removed_runs: 0,
            off: Vec::new(),
            stopped: None,
            given_up: Some(GivenUp { at_unix, left_down: Vec::new(), unreadable: Some(unreadable) }),
            aborted: None,
        }
    }
}

impl GivenUp {
    /// Drop `keys` from what it left down, owners with none left out:
    /// someone decided about them since. Answers whether any was there.
    pub fn forget(&mut self, keys: &[ActivationKey]) -> bool {
        let before: usize = self.left_down.iter().map(|owner| owner.triggers.len()).sum();
        for owner in &mut self.left_down {
            owner.triggers.retain(|trigger| !keys.iter().any(|key| key.trigger == *trigger && key.owner == owner.owner));
        }
        self.left_down.retain(|owner| !owner.triggers.is_empty());
        self.left_down.iter().map(|owner| owner.triggers.len()).sum::<usize>() < before
    }

    /// Of the triggers it left down, the ones `project` still has for
    /// their owner: the ones `weft activate` can turn on.
    pub fn still_down(&self, project: &weft_core::project::ProjectDefinition) -> Vec<OwnerTriggers> {
        self.left_down
            .iter()
            .filter_map(|owner| {
                let kept: Vec<String> = owner
                    .triggers
                    .iter()
                    .filter(|trigger| ActivationScope::of_owner(vec![(*trigger).clone()], &owner.owner).resolve(project, &[]).is_ok())
                    .cloned()
                    .collect();
                (!kept.is_empty()).then(|| OwnerTriggers { owner: owner.owner.clone(), triggers: kept })
            })
            .collect()
    }
}

/// One owner's triggers a resync takes down and brings back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResyncOwner {
    pub owner: Owner,
    /// Its triggers that were on and behind when the resync began: the
    /// only ones it takes down.
    pub on: Vec<String>,
    /// The ones of `on` it took down, written down before it takes them
    /// down: the ones it brings back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub down: Vec<String>,
    /// The setup run that tries them on the build before anything goes
    /// down ([`ResyncPlan::setup_first`]), written down before it starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tried: Option<weft_core::RunId>,
}

impl ResyncOwner {
    /// The activations of `triggers` for this owner.
    pub fn keys(&self, triggers: &[String]) -> Vec<ActivationKey> {
        triggers.iter().map(|trigger| ActivationKey::new(trigger.clone(), self.owner.clone())).collect()
    }

    /// The scope naming `triggers` of this owner.
    pub fn scope(&self, triggers: &[String]) -> ActivationScope {
        ActivationScope::of_owner(triggers.to_vec(), &self.owner)
    }
}

impl ResyncPlan {
    /// The owners not brought back yet.
    pub fn remaining(&self) -> &[ResyncOwner] {
        self.owners.get(self.resynced.len()..).unwrap_or_default()
    }

    /// The activations of the triggers the build no longer has.
    pub fn removed_keys(&self) -> Vec<ActivationKey> {
        let of = |owned: &OwnerTriggers| -> Vec<ActivationKey> {
            owned.triggers.iter().map(|trigger| ActivationKey::new(trigger.clone(), owned.owner.clone())).collect()
        };
        self.removed.iter().flat_map(of).collect()
    }

    /// Whether `key` is down for this resync alone and may be on again: it
    /// took it down and has yet to bring it back, or it shut its door to
    /// look at what it holds, which opens again if the resync ends there.
    pub fn brings_back(&self, key: &ActivationKey) -> bool {
        self.opens_again(key)
            || (self.given_up.is_none() && self.remaining().iter().any(|owner| owner.owner == key.owner && owner.down.contains(&key.trigger)))
    }

    /// Whether this resync shut the door of `key`, a trigger its build no
    /// longer has, which took or held what arrives and does again if the
    /// resync ends there.
    pub fn opens_again(&self, key: &ActivationKey) -> bool {
        self.given_up.is_none() && self.shut.iter().any(|door| door.key() == *key && door.took(crate::lease::now_unix()))
    }

    /// What its task answers once every owner is back.
    fn answer(self) -> weft_core::deactivation::ResyncResponse {
        let keys: Vec<ActivationKey> = self.owners.iter().flat_map(|owner| owner.keys(&owner.down)).collect();
        let report = crate::take_down::Taken { keys, held: self.held, runs: self.runs + self.removed_runs, ..Default::default() }.report(self.take_down);
        weft_core::deactivation::ResyncResponse {
            report,
            urls: self.urls,
            resynced: self.resynced,
            moved_runs: self.moved_runs,
            removed: self.removed,
            off: self.off,
            gone_holding: Vec::new(),
            brought_back: None,
        }
    }
}

/// Why a resync stopped with triggers still down.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stopped {
    /// The HTTP status its last failure answered with.
    pub status: u16,
    pub error: String,
    /// When it stopped (unix seconds).
    pub at_unix: i64,
    /// What it waits on that comes back by itself, when its failure was
    /// one: it is taken up again then ([`retry_stopped`]). `None`: only a
    /// person takes it up again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits_for: Option<ResyncWait>,
    /// It stopped because its build cannot run the triggers it brings
    /// back (a part they need does not compile). Taking it up again keeps
    /// that build, so `weft resync --resume` is refused, and the person is
    /// told what does bring them back ([`what_next`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub build_cannot_run: bool,
}

/// What a person is told comes next for a resync that stopped (`stopped`,
/// or none recorded: its task ended without writing why): what takes it
/// up again by itself, and what they can do. One sentence, lower case,
/// for `weft status` and for the refusal the person following it reads.
pub fn what_next(stopped: Option<&Stopped>) -> String {
    let Some(stopped) = stopped else { return TAKE_UP_OR_GIVE_UP.to_string() };
    if stopped.build_cannot_run {
        return BUILD_CANNOT_RUN_NEXT.to_string();
    }
    let by_itself = match stopped.waits_for {
        Some(ResyncWait::Infra) => "it goes on by itself once the infra those triggers read runs; ",
        Some(ResyncWait::Activation) => "it goes on by itself once that activation has landed; ",
        Some(ResyncWait::Database) => "it goes on by itself shortly, once the install's database answers again; ",
        None => "",
    };
    format!("{by_itself}{TAKE_UP_OR_GIVE_UP}")
}

const TAKE_UP_OR_GIVE_UP: &str =
    "`weft resync --resume` tries it again where it stopped; `weft cancel-activate` gives it up and leaves those triggers down";

/// What comes next for a resync whose build cannot run its triggers: a
/// resume keeps that build, and no build registers while the resync holds
/// the project, so it is given up and the fixed source turned on.
pub const BUILD_CANNOT_RUN_NEXT: &str =
    "`weft resync --resume` would take it up again on the same build and fail the same way. Fix the source as the error says, \
     then run `weft cancel-activate`, which gives the resync up and names the triggers it leaves down, and `weft activate`, \
     which builds the fixed source and turns them back on";

/// What a stopped resync waits on that comes back by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResyncWait {
    /// The infra the triggers it brings back read is not running.
    Infra,
    /// An activation of its triggers is still landing.
    Activation,
    /// The install's database was too busy to take a step, or out of
    /// reach (`weft_task_store::db::busy`, `weft_task_store::db::unreachable`).
    Database,
}

/// The last resync a project held.
#[derive(Debug)]
pub struct LastResync {
    pub driver: Option<uuid::Uuid>,
    pub under_way: bool,
    /// `Err` when it no longer reads.
    pub plan: Result<ResyncPlan>,
}

/// The resync a project holds, and whether a task drives it now.
#[derive(Debug, Clone, PartialEq)]
pub struct ResyncState {
    pub plan: ResyncPlan,
    pub driven: bool,
    /// Where the task driving it last said it is (nothing while none
    /// drives it, or before it says).
    pub progress: ResyncProgress,
}

impl ResyncState {
    /// Why it stands still with nothing driving it: its stop, or, when it
    /// recorded none (its task ended without writing it), that.
    pub fn standing_still(&self) -> Option<String> {
        if self.driven {
            return None;
        }
        Some(match &self.plan.stopped {
            Some(stopped) => stopped.error.clone(),
            None => "its task ended without recording why; the dispatcher's log has it".to_string(),
        })
    }

    /// How `weft status` shows it: why it stands still and what comes
    /// next, or where its task last said it is.
    pub fn standing(&self) -> weft_core::projects::ResyncStanding {
        weft_core::projects::ResyncStanding {
            stopped: self
                .standing_still()
                .map(|error| weft_core::projects::ResyncStop { error, then: what_next(self.plan.stopped.as_ref()) }),
            progress: self.progress.clone(),
        }
    }
}

/// The task that drives `project_id`'s resync under `driver`: one at a
/// time per drive.
pub fn task(tenant: &str, project_id: uuid::Uuid, driver: uuid::Uuid) -> weft_task_wire::tasks::NewTask {
    weft_task_wire::tasks::NewTask {
        kind: weft_task_wire::TaskKind::Resync,
        project_id: Some(project_id),
        dedup_key: Some(driver.to_string()),
        run_id: None,
        tenant_id: tenant.to_string(),
        payload: serde_json::to_value(weft_task_wire::ResyncPayload { driver }).expect("a resync payload serializes"),
    }
}


pub struct ResyncExecutor;

#[async_trait]
impl TaskExecutor<DispatcherState> for ResyncExecutor {
    async fn execute(&self, state: &DispatcherState, task: &Task) -> Result<Value> {
        let id = task.project_id.ok_or_else(|| anyhow::anyhow!("a resync task names no project"))?;
        let weft_task_wire::ResyncPayload { driver } = serde_json::from_value(task.payload.clone())?;
        let mut tries = Tries::default();
        let progress = TaskProgress::new(state.pg_pool.clone(), task.id);
        loop {
            match advance(state, id, driver, &progress).await {
                Ok(done) => return Ok(serde_json::to_value(done)?),
                Err(Halt::Given) => {
                    if let Err(e) = settle_given_up(state, id, driver).await {
                        tracing::error!(
                            target: "weft_dispatcher::resync",
                            project_id = %id, error = %format!("{e:#}"),
                            "could not settle a resync given up: a setup it was trying may still go (`weft stop <run>` ends it), and the next \
                             `weft activate` of the project has the listener hear of the doors it put back"
                        );
                    }
                    anyhow::bail!(
                        "the resync was stopped with `weft cancel-activate`; the triggers it had taken down and not brought back stay down"
                    )
                }
                Err(Halt::Removing) => {
                    anyhow::bail!("the resync stood down: {}", weft_core::projects::PROJECT_BEING_REMOVED)
                }
                Err(Halt::Aborted(error)) => anyhow::bail!("{error}"),
                Err(Halt::Failed(failure)) => {
                    if let Some(wait) = tries.wait_before_trying_again(&failure) {
                        tracing::warn!(target: "weft_dispatcher::resync", project_id = %id, error = %failure.error, "a resync step failed; trying it again");
                        tokio::time::sleep(weft_core::time_scale::scaled(std::time::Duration::from_secs(wait))).await;
                        continue;
                    }
                    // Once it stops, this drive is over: the row says
                    // `stopped` from the first try at the stop on, so a
                    // resume may start another drive at any moment, and
                    // this one must never drive again beside it.
                    let error = stop_until_taken(id, || stop(state, id, driver, &failure)).await?;
                    anyhow::bail!("{error}")
                }
            }
        }
    }
}

/// Run `stop` until it lands. Busy means wait: a stop nobody could read
/// would leave the resync standing with no why, and one whose look was
/// not booked would never be taken up, so a stop the database did not take
/// waits on the database and is tried again (writing the plan again is
/// harmless). Only the stop is tried again, never the drive. Any other
/// failure of the stop is the answer. Settling a resync given up
/// ([`settle_given_up`]) waits the same way.
async fn stop_until_taken<F, Fut, T>(id: uuid::Uuid, mut stop: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    loop {
        match stop().await {
            Err(e) if crate::api::database_did_not_take(&e) => {
                tracing::warn!(
                    target: "weft_dispatcher::resync",
                    project_id = %id, error = %format!("{e:#}"),
                    "the database did not take the resync's stop; waiting on it and trying again"
                );
                tokio::time::sleep(weft_core::time_scale::scaled(DATABASE_LOOK_AGAIN)).await;
            }
            stopped => return stopped,
        }
    }
}

/// The waits a drive of a resync has left before it stops: one count for
/// steps that failed, one for steps the database did not take.
#[derive(Debug, Default)]
struct Tries {
    failed: usize,
    database: usize,
}

impl Tries {
    /// How many seconds to wait before trying `failure`'s step again;
    /// `None` when it is not tried again: the waits of its kind ran out
    /// ([`RETRY_WAITS`], or [`DATABASE_WAITS`] for a step the database did
    /// not take, which spends none of the others), its build cannot run
    /// the triggers, which fails the same way on every try, or it is a
    /// setup tried with nothing down yet: nothing waits on it, and a setup
    /// run again may cost again.
    fn wait_before_trying_again(&mut self, failure: &Failure) -> Option<u64> {
        if failure.build_cannot_run || (failure.trying && failure.waits_for != Some(ResyncWait::Database)) {
            return None;
        }
        let (waits, spent): (&[u64], &mut usize) = match failure.waits_for {
            Some(ResyncWait::Database) => (&DATABASE_WAITS, &mut self.database),
            _ => (&RETRY_WAITS, &mut self.failed),
        };
        let wait = waits.get(*spent).copied()?;
        *spent += 1;
        Some(wait)
    }
}

/// Why a resync did not finish ([`advance`], one owner's
/// `crate::api::project::resync_take_down_owner`, `resync_bring_back_owner`).
pub(crate) enum Halt {
    /// A person gave it up, or took it up again under another drive: this
    /// drive's plan is gone.
    Given,
    /// `weft rm` marked the project: what the resync had not brought back
    /// is the removal's to take down.
    Removing,
    /// It ended before it took anything down, saying why
    /// ([`ResyncPlan::aborted`]).
    Aborted(String),
    /// A step failed.
    Failed(Failure),
}

/// A resync step that failed: the status it answered, why, and what it
/// waits on when that comes back by itself.
pub(crate) struct Failure {
    pub status: StatusCode,
    pub error: String,
    pub waits_for: Option<ResyncWait>,
    /// See [`Stopped::build_cannot_run`]: never tried again.
    pub build_cannot_run: bool,
    /// The step tried a setup, with nothing taken down yet.
    pub trying: bool,
}

impl Halt {
    /// This failure as one of a setup tried with nothing taken down yet.
    fn while_trying(self) -> Self {
        match self {
            Halt::Failed(failure) => Halt::Failed(Failure { trying: true, ..failure }),
            other => other,
        }
    }

    /// A step that failed waiting on `wait`.
    pub(crate) fn waiting(wait: ResyncWait, (status, error): (StatusCode, String)) -> Self {
        Halt::Failed(Failure { status, error, waits_for: Some(wait), build_cannot_run: false, trying: false })
    }

    /// A step that failed doing `what` with `e`: one that waits on the
    /// database when the database was busy or out of reach
    /// (`crate::api::database_did_not_take`), an ordinary failure otherwise.
    pub(crate) fn failed(what: &str, e: anyhow::Error) -> Self {
        if crate::api::database_did_not_take(&e) {
            let error = format!("{what}: the install's database was busy or out of reach ({e:#})");
            return Halt::on_the_database(error);
        }
        Halt::from((StatusCode::INTERNAL_SERVER_ERROR, format!("{what}: {e:#}")))
    }

    /// A step the database did not take, saying `error`: it waits on the
    /// database. Its status is a 500, never a 503: what a resync stopped
    /// with is the answer to whoever follows it, the same on every look,
    /// and a 503 says the same request goes through later
    /// (`weft_core::install::asks_again`), which would keep a follower
    /// asking a stop that never changes.
    pub(crate) fn on_the_database(error: String) -> Self {
        Halt::waiting(ResyncWait::Database, (StatusCode::INTERNAL_SERVER_ERROR, error))
    }
}

/// A step refused because the resync's build cannot run the triggers it
/// brings back stops it for good: no try of the same build goes through.
/// A check that could not be made (a failed read) fails as any step does,
/// and is tried again.
impl From<Unrunnable> for Halt {
    fn from(unrunnable: Unrunnable) -> Self {
        let build_cannot_run = matches!(unrunnable, Unrunnable::Cannot(_));
        match <(StatusCode, String)>::from(unrunnable).into() {
            Halt::Failed(failure) => Halt::Failed(Failure { build_cannot_run, ..failure }),
            other => other,
        }
    }
}

/// A step that answered a 503 was one the database did not take, nothing
/// of it ran (`weft_core::install::asks_again`): it waits on the database
/// ([`Halt::on_the_database`]). Any other answer is an ordinary failure.
impl From<(StatusCode, String)> for Halt {
    fn from((status, error): (StatusCode, String)) -> Self {
        if status == StatusCode::SERVICE_UNAVAILABLE {
            return Halt::on_the_database(error);
        }
        Halt::Failed(Failure { status, error, waits_for: None, build_cannot_run: false, trying: false })
    }
}

/// [`Halt::failed`] doing `what`, for a `map_err`.
pub(crate) fn failing(what: &'static str) -> impl Fn(anyhow::Error) -> Halt {
    move |e| Halt::failed(what, e)
}

/// Try the setups when they are still to be tried, settle that the
/// triggers the build lost hold nothing ([`settle_removed`]) and take them
/// down, then resync every owner not brought back yet under `driver`,
/// writing each into the plan as it comes back, then end the resync, which
/// lands the transition at rest. A drive that ended already (its task is
/// run again after its end) answers as it ended.
async fn advance(
    state: &DispatcherState,
    id: uuid::Uuid,
    driver: uuid::Uuid,
    progress: &TaskProgress,
) -> Result<weft_core::deactivation::ResyncResponse, Halt> {
    let (mut plan, under_way) = state.projects.drive(id, driver).await.map_err(failing("read the resync"))?.ok_or(Halt::Given)?;
    if !under_way {
        return match plan.aborted {
            // The drive before may have died, or failed, right after writing
            // the end down.
            Some(ref error) => {
                let error = error.clone();
                settle_over(state, id, &plan).await.map_err(failing("settle the end of the resync"))?;
                Err(Halt::Aborted(error))
            }
            None => answer(state, id, plan).await,
        };
    }
    let several = plan.owners.len() > 1;
    let in_context = |plan: &ResyncPlan, at: usize, halt: Halt| match halt {
        Halt::Failed(failure) if several => {
            let done = if plan.resynced.is_empty() {
                "none resynced before it".to_string()
            } else {
                let whose: Vec<String> = plan.resynced.iter().map(weft_core::deactivation::whose_triggers).collect();
                format!("already resynced: {}", whose.join(", "))
            };
            let error = format!("resyncing {}: {} ({done})", weft_core::deactivation::whose_triggers(&plan.owners[at].owner), failure.error);
            Halt::Failed(Failure { error, ..failure })
        }
        halt => halt,
    };
    if plan.nothing_down {
        if plan.setup_first {
            for at in 0..plan.owners.len() {
                if let Err(halt) = crate::api::project::resync_try_setup(state, id, &mut plan, at, progress).await {
                    return Err(in_context(&plan, at, halt).while_trying());
                }
            }
            plan.setup_first = false;
        }
        if !plan.removed.is_empty() {
            settle_removed(state, id, &mut plan, progress).await?;
        }
        // Settled: from here a failure stops it, holding what it took down.
        plan.nothing_down = false;
        plan.shut.clear();
        if !state.projects.write_resync(id, &plan).await.map_err(failing("write down that it takes the triggers down"))? {
            return Err(Halt::Given);
        }
    }
    if !plan.switching {
        crate::api::project::resync_take_down_removed(state, id, &mut plan).await?;
        for at in plan.resynced.len()..plan.owners.len() {
            if let Err(halt) = crate::api::project::resync_take_down_owner(state, id, &mut plan, at).await {
                return Err(in_context(&plan, at, halt));
            }
        }
        let_the_old_version_finish(state, id, &mut plan, progress).await?;
        plan.switching = true;
        if !state.projects.write_resync(id, &plan).await.map_err(failing("write down that the old version is done"))? {
            return Err(Halt::Given);
        }
    }
    let owned = plan.owners.len();
    while plan.resynced.len() < owned {
        let at = plan.resynced.len();
        let back = match crate::api::project::resync_bring_back_owner(state, id, &plan, at).await {
            Ok(back) => back,
            Err(halt) => return Err(in_context(&plan, at, halt)),
        };
        plan.urls.extend(back);
        plan.resynced.push(plan.owners[at].owner.clone());
        if !state.projects.write_resync(id, &plan).await.map_err(failing("write down the owners resynced"))? {
            return Err(Halt::Given);
        }
    }
    if !state.projects.end_resync(id, driver).await.map_err(failing("end the resync"))? {
        return Err(Halt::Given);
    }
    crate::transition::publish_transition_changed(state, id).await;
    bring_back_what_infra_took(state, id).await;
    // Triggers the health check took down may have been held back from
    // coming on by the routes' one binary (`TriggerCopy::held_back`), which
    // this resync just made one again: the supervisor looks once more, so
    // their health rules bring them back now rather than after their
    // backoff, or after a person asks.
    if let Err(e) = look_again_for_health_downs(state, id).await {
        tracing::error!(
            target: "weft_dispatcher::resync",
            project_id = %id,
            error = %format!("{e:#}"),
            "the resync ended, but asking the supervisor to look again at the triggers the health check took down failed; \
             `weft infra look` asks again"
        );
    }
    answer(state, id, plan).await
}

/// What the task of a resync that ended answers: what it did, and the
/// triggers the program no longer has, outside what it was asked about,
/// that still hold work.
async fn answer(state: &DispatcherState, id: uuid::Uuid, plan: ResyncPlan) -> Result<weft_core::deactivation::ResyncResponse, Halt> {
    let loaded = state
        .registered(id)
        .await
        .map_err(failing("project"))?
        .ok_or_else(|| Halt::from((StatusCode::NOT_FOUND, "project not found".to_string())))?;
    let rows = state.activations.list(id).await.map_err(failing("activations"))?;
    let gone_holding = crate::api::project::gone_holding(state, id, &loaded.program, &rows).await.map_err(failing("held work"))?;
    Ok(weft_core::deactivation::ResyncResponse { gone_holding, ..plan.answer() })
}

/// Make sure the triggers the build lost hold nothing the resync was not
/// told to drop, before anything goes down: shut their doors, look at what
/// they hold, wait for the runs they fired (or cancel them), and look
/// again, since one of those may have paused meanwhile. Nothing reaches
/// them once it says they hold nothing, so what the check at the start of
/// the resync could not see yet is never lost. When they hold something and
/// it is to be kept, the resync ends here with the refusal that check
/// gives, their doors as they were.
async fn settle_removed(state: &DispatcherState, id: uuid::Uuid, plan: &mut ResyncPlan, progress: &TaskProgress) -> Result<(), Halt> {
    crate::api::project::resync_shut_removed(state, id, plan).await?;
    refuse_removed_holding(state, id, plan).await?;
    let removed = plan.removed_keys();
    finish_runs(state, id, plan, progress, &removed, OldRuns::OfRemoved).await?;
    refuse_removed_holding(state, id, plan).await
}

/// End the resync, with nothing taken down, when triggers the build lost
/// hold work it was told to keep.
async fn refuse_removed_holding(state: &DispatcherState, id: uuid::Uuid, plan: &ResyncPlan) -> Result<(), Halt> {
    if plan.take_down.held == weft_core::take_down::Held::Drop {
        return Ok(());
    }
    let holding = crate::api::project::holding(state, id, &plan.removed_keys()).await.map_err(failing("held work"))?;
    if holding.is_empty() {
        return Ok(());
    }
    let refusal = crate::actions::triggers::removed_holds_work(&holding);
    match end_with_nothing_down(state, id, plan, refusal.clone()).await.map_err(failing("end the resync"))? {
        true => Err(Halt::Aborted(refusal)),
        false => Err(Halt::Given),
    }
}

/// End a resync that took nothing down, saying `why`: the doors it had
/// shut open again in the same write, and the signals behind them come up
/// with the places they had. Answers whether it was still its drive's to
/// end.
async fn end_with_nothing_down(state: &DispatcherState, id: uuid::Uuid, plan: &ResyncPlan, why: String) -> Result<bool> {
    if !state.projects.abort_resync(id, &ResyncPlan { aborted: Some(why), ..plan.clone() }).await? {
        return Ok(false);
    }
    crate::transition::publish_transition_changed(state, id).await;
    settle_over(state, id, plan).await?;
    Ok(true)
}

/// What is left to do once the end of a resync that ended with nothing
/// down, or was given up, is written (`plan`): cancel the setup runs it
/// tried that still go, and have the listener hear of the doors it put
/// back. Doing it again changes nothing.
pub(crate) async fn settle_ended(state: &DispatcherState, id: uuid::Uuid, plan: &ResyncPlan) -> Result<()> {
    let cause = match plan.given_up {
        Some(_) => weft_core::run::CancelCause::User,
        None => weft_core::run::CancelCause::Runtime { detail: "the resync that tried this setup ended".into() },
    };
    // Each is tried whatever became of the others, and the first failure is
    // answered as it is, so a caller can tell one the database did not take.
    let mut settled = Ok(());
    for run in plan.owners.iter().filter_map(|owner| owner.tried) {
        settled = settled.and(crate::api::run::cancel_run_id(state, run, &cause).await.context("cancel a setup it tried"));
    }
    settled.and(listen_behind_reopened(state, id, &plan.shut).await)
}

/// [`settle_ended`] for the last resync project `id` held, when it ended
/// with nothing down or was given up, before another begins over its plan:
/// its own task may have died before it did, and nothing reads the plan
/// after.
pub(crate) async fn settle_last(state: &DispatcherState, id: uuid::Uuid) -> Result<Settled> {
    let Some(last) = state.projects.last_resync(id).await? else { return Ok(Settled::Over(None)) };
    if last.under_way {
        return Ok(Settled::UnderWay);
    }
    match last.plan {
        Ok(plan) if plan.aborted.is_some() || plan.given_up.is_some() => {
            settle_ended(state, id, &plan).await.context("settle the resync before this one")?;
        }
        // One that went through left nothing to settle.
        Ok(_) => {}
        Err(e) => tracing::error!(
            target: "weft_dispatcher::resync",
            project_id = %id, error = %format!("{e:#}"),
            "the plan of the project's last resync does not read, so a setup it was trying may still go (`weft stop <run>` ends it)"
        ),
    }
    Ok(Settled::Over(last.driver))
}

/// What [`settle_last`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settled {
    /// The last resync is over and settled: its drive (`None`: there never
    /// was one), the one the next begins over
    /// (`crate::project_store::ProjectStoreOps::try_begin_resyncing`).
    Over(Option<uuid::Uuid>),
    /// It still holds the project, so none begins.
    UnderWay,
}

/// [`settle_ended`] for the resync's own task, which then brings back what
/// went down with its infra meanwhile.
async fn settle_over(state: &DispatcherState, id: uuid::Uuid, plan: &ResyncPlan) -> Result<()> {
    settle_ended(state, id, plan).await?;
    bring_back_what_infra_took(state, id).await;
    Ok(())
}

/// Bring back what went down with its infra while a resync held project
/// `id`, which refused every other activation, now that it is over: that
/// infra may be up already. A failure is logged.
async fn bring_back_what_infra_took(state: &DispatcherState, id: uuid::Uuid) {
    if let Err(e) = crate::api::infra::bring_back_what_went_down_with_infra(state, id).await {
        tracing::error!(
            target: "weft_dispatcher::resync",
            project_id = %id,
            error = %format!("{e:#}"),
            "the resync ended, but bringing back the triggers that went down with their infra meanwhile failed; \
             the next change of a copy tries again, or `weft activate` switches them on"
        );
    }
}

/// [`settle_ended`] for `driver`'s drive once a person gave it up. The
/// cancel does it too: this one is for a cancel whose process died right
/// after its write, tried again while the database does not take it.
async fn settle_given_up(state: &DispatcherState, id: uuid::Uuid, driver: uuid::Uuid) -> Result<()> {
    stop_until_taken(id, || async {
        match state.projects.given_up_drive(id, driver).await? {
            Some(plan) => settle_over(state, id, &plan).await,
            None => Ok(()),
        }
    })
    .await
}

/// Bring up the signals behind the `doors` a resync had shut, once they are
/// open again (it ended, or was given up, with nothing down). When the
/// listener cannot, their signals are marked for the door-windows loop,
/// which tells it again (`crate::reaper::close_door_windows_over`) and is
/// booked to look, and `weft status` names them meanwhile. Fails only when
/// that could not be written.
pub(crate) async fn listen_behind_reopened(state: &DispatcherState, id: uuid::Uuid, doors: &[crate::activation_store::ShutDoor]) -> Result<()> {
    if doors.is_empty() {
        return Ok(());
    }
    let Err(e) = state.listener.rehydrate(id, &[]).await else { return Ok(()) };
    let why = format!("{e:#}");
    tracing::warn!(
        target: "weft_dispatcher::resync",
        project_id = %id, error = %why,
        "the resync took nothing down, but a signal of a trigger whose door it had shut did not come up again; the listener is told again shortly"
    );
    let keys: Vec<ActivationKey> = doors.iter().map(crate::activation_store::ShutDoor::key).collect();
    let signals = crate::store::postgres::activation_signals(&state.pg_pool, id, &keys).await?;
    let down: Vec<(String, String)> = signals.iter().map(|signal| (signal.token.clone(), why.clone())).collect();
    crate::listener::note_let_go(&state.pg_pool, &signals, &down).await?;
    // A machine's loop looks on its own safety tick.
    if let Some(booking) = &state.booking {
        let look = weft_core::time_scale::scaled(DATABASE_LOOK_AGAIN);
        booking.book_sooner_after(crate::reaper::DOOR_WINDOWS, look).await.context("book the look that tells the listener again")?;
    }
    Ok(())
}

/// Ask the supervisor to look at project `id` again when a trigger the
/// health check took down is still down.
async fn look_again_for_health_downs(state: &DispatcherState, id: uuid::Uuid) -> anyhow::Result<()> {
    let health_down = state.activations.list(id).await?.iter().any(|a| {
        a.lifecycle.status == crate::activation_store::ProjectStatus::Inactive
            && a.lifecycle.went_down == Some(weft_broker_client::activation::WentDown::Health)
    });
    if health_down {
        crate::infra_lifecycle_command::person_asks_for_look(&state.pg_pool, id).await?;
    }
    Ok(())
}

/// The runs going on the old version, once every owner is down so nothing
/// new is born on it: the ones the triggers it took down fired (their cut
/// moved, maybe their code too), and every one on the builds those
/// triggers fired (`plan.old_builds`: the workers the new version takes
/// over from, locally the one holding the project's port), finished
/// ([`finish_runs`]).
async fn let_the_old_version_finish(state: &DispatcherState, id: uuid::Uuid, plan: &mut ResyncPlan, progress: &TaskProgress) -> Result<(), Halt> {
    let keys: Vec<ActivationKey> = plan.owners.iter().flat_map(|owner| owner.keys(&owner.down)).chain(plan.removed_keys()).collect();
    finish_runs(state, id, plan, progress, &keys, OldRuns::OfTheOldVersion).await
}

/// Which runs [`finish_runs`] finishes, beside the ones its triggers fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OldRuns {
    /// None: the triggers the build lost, with every other still on.
    OfRemoved,
    /// Every one on the builds the resync takes over from.
    OfTheOldVersion,
}

/// Finish the runs the triggers `keys` fired, and those `which` adds: how
/// many were going is written into the plan, then they are cancelled
/// under `running: cancel`, then waited for, however long that takes, so
/// the new version takes over only once the old one has nothing left
/// running (`crate::drain`). A run paused on a wait is not going; one that
/// resumes meanwhile is waited for too. While it waits it says on its
/// task which runs it waits for and since when ([`TaskProgress`]), and
/// that it waits for none once they ended. `weft stop <run>` ends one now;
/// `weft cancel-activate` gives the resync up, which ends this wait at
/// once ([`given_up`]).
async fn finish_runs(
    state: &DispatcherState,
    id: uuid::Uuid,
    plan: &mut ResyncPlan,
    progress: &TaskProgress,
    keys: &[ActivationKey],
    which: OldRuns,
) -> Result<(), Halt> {
    let old_builds: &[String] = match which {
        OldRuns::OfRemoved => &[],
        OldRuns::OfTheOldVersion => &plan.old_builds.clone(),
    };
    let target = crate::take_down::TakeDownTarget::Activations(keys.to_vec());
    let live = crate::take_down::live_runs(state, id).await.map_err(failing("the runs going"))?;
    let mut going: Vec<weft_core::RunId> =
        crate::take_down::affected_runs(&target, &live, None).into_iter().filter(|run| !run.suspended).map(|run| run.run_id).collect();
    if !old_builds.is_empty() {
        going.extend(crate::drain::going_on_builds(state, id, old_builds).await.map_err(failing("the runs on the old version"))?);
    }
    going.sort();
    going.dedup();
    let counted = match which {
        OldRuns::OfRemoved => &mut plan.removed_runs,
        OldRuns::OfTheOldVersion => &mut plan.runs,
    };
    *counted = (*counted).max(going.len() as u64);
    if !state.projects.write_resync(id, plan).await.map_err(failing("write down the runs on the old version"))? {
        return Err(Halt::Given);
    }
    if plan.take_down.running == weft_core::take_down::Running::Cancel {
        let user = weft_core::run::CancelCause::User;
        let cancelled: Vec<(weft_core::RunId, &weft_core::run::CancelCause)> = going.iter().map(|run| (*run, &user)).collect();
        crate::api::run::cancel_run_ids(state, &cancelled).await.map_err(failing("cancel the runs on the old version"))?;
    }
    let fired = crate::drain::DrainScope { project_id: id, reaching: crate::drain::Reaching::Fired { keys, tokens: &plan.old_tokens } };
    let builds = crate::drain::DrainScope { project_id: id, reaching: crate::drain::Reaching::Builds(old_builds) };
    let finished = async {
        crate::drain::drain(state, &fired, None, Some(progress)).await?;
        if !old_builds.is_empty() {
            crate::drain::drain(state, &builds, None, Some(progress)).await?;
        }
        progress.waits_for(Vec::new()).await
    };
    tokio::select! {
        finished = finished => finished.map_err(failing("wait for the runs on the old version")),
        given = given_up(state, id, plan.driver) => match given {
            Ok(()) => Err(Halt::Given),
            Err(e) => Err(failing("follow the resync while it waits")(e)),
        },
    }
}

/// Where a resync says on its task what it waits for
/// ([`weft_core::deactivation::ResyncProgress`]), which `weft resync`
/// shows while it follows and `weft status` shows beside the resync. It
/// writes only when what it waits for changed since it last said it.
pub(crate) struct TaskProgress {
    pool: weft_task_store::db::Pool,
    task: uuid::Uuid,
    said: tokio::sync::Mutex<Said>,
}

impl TaskProgress {
    fn new(pool: weft_task_store::db::Pool, task: uuid::Uuid) -> Self {
        Self { pool, task, said: tokio::sync::Mutex::new(Said::default()) }
    }

    /// It waits for `runs` now (none: it waits for no run any more).
    async fn waits_for(&self, runs: Vec<weft_core::deactivation::RunGoing>) -> Result<()> {
        self.say(ResyncProgress { waits_for: runs, trying: None }).await
    }

    /// It tries a setup on the new build now, in the run `run`.
    pub(crate) async fn trying(&self, run: weft_core::RunId) -> Result<()> {
        self.say(ResyncProgress { trying: Some(run), waits_for: Vec::new() }).await
    }

    async fn say(&self, progress: ResyncProgress) -> Result<()> {
        let mut said = self.said.lock().await;
        if !said.is_news(&progress) {
            return Ok(());
        }
        weft_task_store::tasks::set_progress(&self.pool, self.task, &serde_json::to_value(&progress)?).await?;
        said.last = Some(progress);
        Ok(())
    }
}

#[async_trait]
impl crate::drain::SayWaiting for TaskProgress {
    async fn going(&self, runs: Vec<weft_core::deactivation::RunGoing>) -> Result<()> {
        self.waits_for(runs).await
    }
}

/// What a resync last said on its task it waits for.
#[derive(Debug, Default)]
struct Said {
    /// `None` until it said anything.
    last: Option<ResyncProgress>,
}

impl Said {
    /// Whether `now` is worth saying: not when it is what it said last. The
    /// first time it always is: a task run again (its process died) finds
    /// on its row what the run before said.
    fn is_news(&self, now: &ResyncProgress) -> bool {
        self.last.as_ref() != Some(now)
    }
}

/// Where a resync given up is announced (`weft cancel-activate`,
/// `crate::project_store::ProjectStoreOps::give_up_resync`), the project's
/// id as payload: what ends the wait of the drive it gave up, on whichever
/// dispatcher it runs.
pub const RESYNC_GIVEN_UP_CHANNEL: &str = "weft_resync_given_up";

/// Return once `driver`'s drive of `id`'s resync is over (given up, or
/// taken up again under another drive): looked at now, and again each
/// time a resync of the project is given up.
pub(crate) async fn given_up(state: &DispatcherState, id: uuid::Uuid, driver: uuid::Uuid) -> Result<()> {
    let mut heard = state.signals.subscribe();
    let project = id.to_string();
    loop {
        if !matches!(state.projects.drive(id, driver).await?, Some((_, true))) {
            return Ok(());
        }
        heard.woken(|channel, payload| channel == RESYNC_GIVEN_UP_CHANNEL && payload == project).await?;
    }
}

/// What a resync that failed before it took anything down answers:
/// `trying` when it was trying the setups.
fn aborted_words(error: &str, trying: bool) -> String {
    if !trying {
        return format!("{error}\nNothing was taken down, and every trigger that was on still is. Run `weft resync` again.");
    }
    format!(
        "{error}\nThe resync sets the triggers up on the new build before it takes anything down, and that did not go through, so nothing \
         was taken down and every trigger that was on still is. Fix that, then run `weft resync` again. If this setup can only work \
         once the old version is down, run `weft resync --setup after`, which takes the triggers down first."
    )
}

/// Write down why the resync stopped, for `weft status` and the request
/// following it, and answer what its task fails with. One that took
/// nothing down yet holds the project no more: it ends there
/// ([`ResyncPlan::aborted`]). A drive given up or taken
/// up again meanwhile has nothing to write to.
async fn stop(state: &DispatcherState, id: uuid::Uuid, driver: uuid::Uuid, failure: &Failure) -> Result<String> {
    let plan = match state.projects.drive(id, driver).await? {
        Some((plan, true)) => plan,
        // An earlier try at this stop ended it, and may not have settled it.
        Some((plan @ ResyncPlan { aborted: Some(_), .. }, false)) => {
            settle_over(state, id, &plan).await?;
            return Ok(plan.aborted.unwrap_or_default());
        }
        _ => return Ok(failure.error.clone()),
    };
    if plan.nothing_down {
        tracing::warn!(target: "weft_dispatcher::resync", project_id = %id, error = %failure.error, "a resync ended before it took anything down");
        let error = aborted_words(&failure.error, plan.setup_first);
        // A setup whose end the database could not tell may still be going:
        // the settling cancels it.
        end_with_nothing_down(state, id, &plan, error.clone()).await?;
        return Ok(error);
    }
    tracing::error!(target: "weft_dispatcher::resync", project_id = %id, error = %failure.error, "a resync stopped with triggers down");
    let stopped = Stopped {
        status: failure.status.as_u16(),
        error: failure.error.clone(),
        at_unix: crate::lease::now_unix(),
        waits_for: failure.waits_for,
        build_cannot_run: failure.build_cannot_run,
    };
    state.projects.write_resync(id, &ResyncPlan { stopped: Some(stopped), ..plan }).await?;
    crate::transition::publish_transition_changed(state, id).await;
    // Nothing announces a database that answers again: the loop that takes
    // stops up again ([`retry_stopped`]) is booked to look then. A machine's
    // loop looks on its own safety tick. The stop is not done until the look
    // is booked: a booking the database did not take fails the stop, and the
    // caller waits on the database and stops again (writing the plan again
    // is harmless), since a stop with no look booked would sit on a cloud
    // install until a person resumed it.
    if failure.waits_for == Some(ResyncWait::Database) {
        if let Some(booking) = &state.booking {
            let look = weft_core::time_scale::scaled(DATABASE_LOOK_AGAIN);
            booking
                .book_sooner_after(crate::reaper::RESYNC_RETURNS, look)
                .await
                .context("book the look that takes up a resync stopped waiting on the database")?;
        }
    }
    Ok(failure.error.clone())
}

/// Take up again every stopped resync whose stop waits on something that
/// is back now: the infra its triggers read runs, or no activation of
/// them is still landing. Called where those changes are heard (a copy's
/// status changing, an activation changing status:
/// `crate::api::infra::bring_back_triggers_whose_infra_returned`), so a
/// resync waiting on them goes on without a person. A stop that waits on
/// the database is taken up again once [`DATABASE_LOOK_AGAIN`] has passed
/// since it stopped, the read of it having gone through: answers when the
/// next of those is due, for the caller's loop to look again then, and
/// `None` while none waits (nothing is booked). A stop that waits on
/// nothing that comes back by itself is left for `weft resync --resume`.
///
/// A resync whose plan no longer reads can never be driven, resumed or
/// given up by a person (each of those reads it), so it is given up here,
/// for that project alone, and `weft status` says so
/// (`crate::project_store::ProjectStoreOps::give_up_unreadable_resync`).
/// A project whose retry fails (the store, on the way) is named in the
/// error once every other project was looked at.
pub(crate) async fn retry_stopped(state: &DispatcherState) -> Result<Option<std::time::Duration>> {
    let mut failed = Vec::new();
    let mut next: Option<std::time::Duration> = None;
    let now = crate::lease::now_unix();
    for (id, plan) in state.projects.stopped_resyncs().await? {
        let retried = match plan {
            Ok(plan) => match database_look_in(plan.stopped.as_ref(), now) {
                Some(later) => {
                    next = next.into_iter().chain([later]).min();
                    Ok(())
                }
                None => retry_if_back(state, id, &plan).await,
            },
            Err(unreadable) => give_up_unreadable(state, id, &unreadable).await,
        };
        if let Err(e) = retried {
            failed.push(format!("project {id}: {e:#}"));
        }
    }
    anyhow::ensure!(failed.is_empty(), "taking stopped resyncs up again failed: {}", failed.join("; "));
    Ok(next)
}

/// How long until a resync `stopped` waiting on the database is taken up
/// again, at `now_unix`: `None` when it is due now, or when its stop waits
/// on something else.
fn database_look_in(stopped: Option<&Stopped>, now_unix: i64) -> Option<std::time::Duration> {
    let stopped = stopped.filter(|stopped| stopped.waits_for == Some(ResyncWait::Database))?;
    let due = stopped.at_unix.saturating_add(weft_core::time_scale::scaled(DATABASE_LOOK_AGAIN).as_secs() as i64);
    (due > now_unix).then(|| std::time::Duration::from_secs((due - now_unix) as u64))
}

/// Give up project `id`'s resync, whose plan did not read (`unreadable`).
async fn give_up_unreadable(state: &DispatcherState, id: uuid::Uuid, unreadable: &anyhow::Error) -> Result<()> {
    if state.projects.give_up_unreadable_resync(id).await? {
        tracing::error!(
            target: "weft_dispatcher::resync",
            project_id = %id, error = %format!("{unreadable:#}"),
            "a resync's plan no longer reads, so it was given up; the triggers it had taken down may still be down"
        );
        crate::transition::publish_transition_changed(state, id).await;
    } else {
        tracing::warn!(
            target: "weft_dispatcher::resync",
            project_id = %id, error = %format!("{unreadable:#}"),
            "a resync's plan did not read, and read again under its row's lock there was nothing to give up: it ended, or it reads now"
        );
    }
    Ok(())
}

async fn retry_if_back(state: &DispatcherState, id: uuid::Uuid, plan: &ResyncPlan) -> Result<()> {
    let back = match plan.stopped.as_ref().and_then(|stopped| stopped.waits_for) {
        None => false,
        // The read of its plan went through: the database answers.
        Some(ResyncWait::Database) => true,
        Some(ResyncWait::Activation) => {
            let keys: Vec<ActivationKey> = plan.remaining().iter().flat_map(|owner| owner.keys(&owner.on)).collect();
            !state
                .activations
                .list(id)
                .await?
                .iter()
                .any(|a| keys.contains(&a.key) && a.lifecycle.status == crate::activation_store::ProjectStatus::Activating)
        }
        Some(ResyncWait::Infra) => {
            let Some(registered) = state.registered(id).await? else { return Ok(()) };
            let mut up = true;
            for owner in plan.remaining() {
                up &= crate::api::project::require_trigger_infra(state, id, &registered.program, &owner.keys(&owner.on)).await.is_ok();
            }
            up
        }
    };
    if !back {
        return Ok(());
    }
    let tenant = state.projects.tenant_for(id).await?.ok_or_else(|| anyhow::anyhow!("no project {id}"))?;
    if state.projects.resume_resync(id, &tenant).await?.is_some() {
        tracing::info!(target: "weft_dispatcher::resync", project_id = %id, "what a stopped resync waited on is back; taking it up again");
        crate::transition::publish_transition_changed(state, id).await;
    }
    Ok(())
}

/// The triggers `plan` took down that are still not on, by owner, as
/// `rows` stand: what a person who gives it up is told stays down. Read
/// in the give-up's own transaction, the rows are the truth: its take-down
/// and its turn-on both go through only while its drive holds the
/// project, so a trigger of `down` it never took down is still on, and one
/// it took down is on only once brought back.
pub fn left_down(plan: &ResyncPlan, rows: &[crate::activation_store::Activation]) -> Vec<OwnerTriggers> {
    plan.owners
        .iter()
        .filter_map(|owner| {
            let down: Vec<String> = owner
                .down
                .iter()
                .filter(|trigger| {
                    let key = ActivationKey::new((*trigger).clone(), owner.owner.clone());
                    !rows.iter().any(|a| a.key == key && a.lifecycle.status == crate::activation_store::ProjectStatus::Active)
                })
                .cloned()
                .collect();
            (!down.is_empty()).then(|| OwnerTriggers { owner: owner.owner.clone(), triggers: down })
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use weft_task_store::db;

    /// A call that got no connection, for `why`.
    fn no_connection(why: db::NoConnection) -> anyhow::Error {
        db::Error::NoConnection { why, refused: None }.into()
    }

    pub(crate) fn plan() -> ResyncPlan {
        let ada = Owner::Instance(weft_core::instance::InstanceId::new("ada").unwrap());
        ResyncPlan {
            driver: uuid::Uuid::nil(),
            owners: vec![
                ResyncOwner { owner: Owner::Shared, on: vec!["feed".into(), "door".into()], down: vec!["feed".into(), "door".into()], tried: None },
                ResyncOwner { owner: ada, on: vec!["feed".into()], down: Vec::new(), tried: None },
            ],
            removed: Vec::new(),
            setup_first: false,
            take_down: weft_core::take_down::TakeDown::DEFAULT,
            build: Default::default(),
            resynced: Vec::new(),
            urls: Vec::new(),
            held: Default::default(),
            old_builds: Vec::new(),
            old_tokens: Vec::new(),
            switching: false,
            runs: 0,
            moved_runs: 0,
            nothing_down: false,
            shut: Vec::new(),
            removed_runs: 0,
            off: Vec::new(),
            stopped: None,
            given_up: None,
            aborted: None,
        }
    }

    /// A plan an older weft stored, which says nothing of a setup to try,
    /// goes on as it began: its triggers are down, and trying one would
    /// end it there.
    #[test]
    fn a_plan_of_before_the_setup_was_tried_first_tries_none() {
        let mut stored = serde_json::to_value(plan()).unwrap();
        let keys = ["setup_first", "nothing_down", "shut", "removed", "removed_runs", "aborted"];
        assert!(keys.iter().all(|key| stored.get(key).is_none()), "written only when they say something: {stored}");
        stored.as_object_mut().unwrap().remove("off");
        let read: ResyncPlan = serde_json::from_value(stored).unwrap();
        assert!(!read.setup_first && !read.nothing_down && read.shut.is_empty() && read.removed.is_empty() && read.aborted.is_none());
    }

    /// The triggers the build lost are the answer's own list, never among
    /// the ones it took down to bring back, nor among what giving it up
    /// leaves down.
    #[test]
    fn a_removed_trigger_is_answered_apart_and_never_left_down() {
        let gone = [OwnerTriggers { owner: Owner::Shared, triggers: vec!["old".into()] }];
        let plan = ResyncPlan { removed: gone.to_vec(), ..plan() };
        assert_eq!(plan.removed_keys(), [ActivationKey::new("old", Owner::Shared)]);
        assert!(left_down(&plan, &[]).iter().all(|owned| !owned.triggers.contains(&"old".to_string())));
        let answer = plan.answer();
        assert_eq!(answer.removed, gone);
        assert!(answer.report.triggers.iter().all(|owned| !owned.triggers.contains(&"old".to_string())));
    }

    /// A setup that failed with nothing down yet is not run again, since
    /// it may cost again and nobody is without a trigger meanwhile; one the
    /// database did not take waits on the database like any step.
    #[test]
    fn a_tried_setup_that_failed_is_not_tried_again() {
        let failed = |halt: Halt| match halt.while_trying() {
            Halt::Failed(failure) => failure,
            _ => panic!("a failed step"),
        };
        let mut tries = Tries::default();
        let refused = failed((StatusCode::INTERNAL_SERVER_ERROR, "the setup failed".to_string()).into());
        assert_eq!(tries.wait_before_trying_again(&refused), None);
        let busy = failed(Halt::on_the_database("busy".into()));
        assert_eq!(tries.wait_before_trying_again(&busy), Some(DATABASE_WAITS[0]));
        assert!(!aborted_words("busy", false).contains("--setup after"), "no setup was the matter");
        let said = aborted_words("node 'auth' failed: no such column", true);
        assert!(said.starts_with("node 'auth' failed: no such column\n"), "{said}");
        assert!(said.contains("nothing was taken down") && said.contains("`weft resync --setup after`"), "{said}");
    }

    /// The owners left are the ones after those brought back.
    #[test]
    fn the_owners_left_follow_those_brought_back() {
        let mut plan = plan();
        assert_eq!(plan.remaining().len(), 2);
        plan.resynced.push(Owner::Shared);
        assert_eq!(plan.remaining().iter().map(|o| o.on.clone()).collect::<Vec<_>>(), [vec!["feed".to_string()]]);
        plan.resynced.push(plan.owners[1].owner.clone());
        assert!(plan.remaining().is_empty());
    }

    /// A stop that waits on nothing reads as it did; one that waits on
    /// infra says so on the wire.
    #[test]
    fn a_stop_says_what_it_waits_on() {
        let stopped = Stopped { status: 428, error: "infra down".into(), at_unix: 1, waits_for: Some(ResyncWait::Infra), build_cannot_run: false };
        let wire = serde_json::to_value(&stopped).unwrap();
        assert_eq!(wire["waits_for"], "infra");
        let none = serde_json::json!({ "status": 409, "error": "no", "at_unix": 1 });
        assert_eq!(serde_json::from_value::<Stopped>(none).unwrap().waits_for, None);
    }

    /// What a given-up resync leaves down is what it took down and is not
    /// on now: never a trigger it did not take down, never one back on.
    #[test]
    fn what_stays_down_is_what_it_took_down_and_is_not_back() {
        use crate::activation_store::{Activation, ActivationLifecycle};
        let plan = plan();
        let row = |trigger: &str, lifecycle: ActivationLifecycle| Activation {
            key: ActivationKey::new(trigger, Owner::Shared),
            lifecycle,
            program: None,
            source_version: None,
            driver_task: None,
            activating: None,
            cut: None,
        };
        let rows = [row("feed", ActivationLifecycle::active()), row("door", ActivationLifecycle::holding())];
        assert_eq!(left_down(&plan, &rows), [OwnerTriggers { owner: Owner::Shared, triggers: vec!["door".into()] }]);
        let rows = [row("feed", ActivationLifecycle::active()), row("door", ActivationLifecycle::active())];
        assert!(left_down(&plan, &rows).is_empty(), "ada's feed was never taken down");
    }

    /// What `weft status` shows of a given-up resync is what it left down
    /// that nobody decided about since and that the program still has for
    /// its owner: a trigger someone activated or took down drops out, and
    /// so does one the program lost.
    #[test]
    fn a_given_up_resync_shows_only_what_is_still_left_down() {
        let ada = Owner::Instance(weft_core::instance::InstanceId::new("ada").unwrap());
        let mut given_up = GivenUp {
            unreadable: None,
            at_unix: 1,
            left_down: vec![
                OwnerTriggers { owner: Owner::Shared, triggers: vec!["feed".into(), "door".into(), "gone".into()] },
                OwnerTriggers { owner: ada.clone(), triggers: vec!["feed".into()] },
            ],
        };
        let nodes = ["feed", "door"].map(|id| {
            serde_json::json!({
                "id": id, "nodeType": "T", "label": null, "config": {}, "position": { "x": 0, "y": 0 },
                "features": { "isTrigger": true },
            })
        });
        let project: weft_core::project::ProjectDefinition =
            serde_json::from_value(serde_json::json!({ "id": uuid::Uuid::nil(), "nodes": nodes, "edges": [] })).unwrap();
        let shared = |triggers: &[&str]| OwnerTriggers { owner: Owner::Shared, triggers: triggers.iter().map(|t| t.to_string()).collect() };
        assert_eq!(given_up.still_down(&project), [shared(&["feed", "door"])], "a trigger the program lost, or no longer has per instance, is not shown");

        assert!(!given_up.forget(&[ActivationKey::new("feed", Owner::Instance(weft_core::instance::InstanceId::new("bob").unwrap()))]));
        assert!(given_up.forget(&[ActivationKey::new("door", Owner::Shared)]), "someone decided about the door");
        assert_eq!(given_up.still_down(&project), [shared(&["feed"])]);
        assert!(given_up.forget(&[ActivationKey::new("feed", Owner::Shared), ActivationKey::new("feed", ada)]));
        assert_eq!(given_up.left_down, [shared(&["gone"])], "an owner with nothing left down goes");
        assert!(given_up.still_down(&project).is_empty());
    }

    /// A step that failed is tried again until its waits run out; one its
    /// build cannot run is never tried again, and what the person is told
    /// next offers no `--resume` (which keeps that build) but the commands
    /// that do bring the triggers back. A stored stop of an older weft,
    /// which says nothing about it, reads as one a resume may retry.
    #[test]
    fn a_build_that_cannot_run_is_not_tried_again_and_offers_what_works() {
        let failure = |build_cannot_run| Failure { status: StatusCode::UNPROCESSABLE_ENTITY, error: "no".into(), waits_for: None, build_cannot_run, trying: false };
        let mut tries = Tries::default();
        assert_eq!(tries.wait_before_trying_again(&failure(false)), Some(RETRY_WAITS[0]));
        assert_eq!(tries.wait_before_trying_again(&failure(true)), None, "never tried again");
        assert_eq!(tries.wait_before_trying_again(&failure(false)), Some(RETRY_WAITS[1]), "it spent no try");
        assert_eq!(tries.wait_before_trying_again(&failure(false)), None, "the tries ran out");

        let stopped = |build_cannot_run, waits_for| Stopped { status: 422, error: "no".into(), at_unix: 1, waits_for, build_cannot_run };
        let next = what_next(Some(&stopped(true, None)));
        assert!(!next.contains("tries it again") && next.contains("weft cancel-activate") && next.contains("weft activate"), "{next}");
        let next = what_next(Some(&stopped(false, Some(ResyncWait::Infra))));
        assert!(next.starts_with("it goes on by itself") && next.contains("`weft resync --resume` tries it again"), "{next}");
        assert!(what_next(None).contains("`weft resync --resume` tries it again"));

        let older = serde_json::json!({ "status": 422, "error": "no", "at_unix": 1 });
        assert!(!serde_json::from_value::<Stopped>(older).unwrap().build_cannot_run);
        assert!(serde_json::to_value(stopped(false, None)).unwrap().get("build_cannot_run").is_none(), "written only when set");
    }

    /// A store failure while checking that the build can run the triggers
    /// (a read of what the infra saved, answered 500) says nothing about
    /// the build: the step is tried again like any failed one, and the
    /// stop it may end in offers `--resume`. Only a build that cannot run
    /// them stops the resync for good.
    #[test]
    fn a_check_that_could_not_be_made_is_tried_again() {
        let failed = |halt: Halt| match halt {
            Halt::Failed(failure) => failure,
            _ => panic!("a check that refused is a failed step"),
        };
        let unchecked = failed(Unrunnable::Unchecked((StatusCode::INTERNAL_SERVER_ERROR, "infra_node: connection reset".into())).into());
        assert!(!unchecked.build_cannot_run, "a store failure is not the build's");
        assert_eq!((unchecked.status, unchecked.error.as_str()), (StatusCode::INTERNAL_SERVER_ERROR, "infra_node: connection reset"));
        assert_eq!(Tries::default().wait_before_trying_again(&unchecked), Some(RETRY_WAITS[0]), "tried again");
        // A read the database did not take answered 503: it waits on the
        // database, and what it would stop with is no 503.
        let busy = failed(Unrunnable::Unchecked((StatusCode::SERVICE_UNAVAILABLE, "the install could not read the running build right now".into())).into());
        assert_eq!((busy.waits_for, busy.status, busy.build_cannot_run), (Some(ResyncWait::Database), StatusCode::INTERNAL_SERVER_ERROR, false));

        let cannot = failed(Unrunnable::Cannot("node `auth` did not compile".into()).into());
        assert!(cannot.build_cannot_run);
        assert_eq!(cannot.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(Tries::default().wait_before_trying_again(&cannot), None, "never tried again");
    }

    /// A step the database did not take (its pool had no connection for
    /// it, the database was full or out of reach) waits on the database:
    /// it spends none of the tries a step that failed has, and has waits of
    /// its own, after which it stops waiting on the database. Any other
    /// failure of a read is an ordinary failed step.
    #[test]
    fn a_step_the_database_did_not_take_waits_on_the_database() {
        let failed = |halt: Halt| match halt {
            Halt::Failed(failure) => failure,
            _ => panic!("a failed read is a failed step"),
        };
        let busy = failed(Halt::failed("read the resync", no_connection(db::NoConnection::Busy).context("project 1")));
        assert_eq!(busy.waits_for, Some(ResyncWait::Database));
        assert_eq!(busy.status, StatusCode::INTERNAL_SERVER_ERROR, "a stop is never a 503: following it asks the same again");
        assert!(busy.error.starts_with("read the resync: the install's database was busy or out of reach"), "{}", busy.error);
        let gone = failed(failing("end the resync")(no_connection(db::NoConnection::Closed)));
        assert_eq!(gone.waits_for, Some(ResyncWait::Database), "a database out of reach is waited on too");
        let broken = failed(Halt::failed("read the resync", anyhow::Error::from(db::Error::NoRow)));
        assert_eq!((broken.waits_for, broken.status), (None, StatusCode::INTERNAL_SERVER_ERROR));

        let mut tries = Tries::default();
        for wait in DATABASE_WAITS {
            assert_eq!(tries.wait_before_trying_again(&busy), Some(wait));
        }
        assert_eq!(tries.wait_before_trying_again(&broken), Some(RETRY_WAITS[0]), "the database's waits spent no try of a failed step");
        assert_eq!(tries.wait_before_trying_again(&busy), None, "its waits ran out: it stops waiting on the database");

        let stopped = Stopped { status: 500, error: "busy".into(), at_unix: 1, waits_for: Some(ResyncWait::Database), build_cannot_run: false };
        assert_eq!(serde_json::to_value(&stopped).unwrap()["waits_for"], "database");
        let next = what_next(Some(&stopped));
        assert!(next.starts_with("it goes on by itself shortly, once the install's database answers again; "), "{next}");
        assert!(next.contains("`weft resync --resume` tries it again"), "{next}");
    }

    /// A caller that waits on the database with no stop to fall back on
    /// waits as a resync does, and keeps waiting the longest of those waits
    /// for as long as the database does not take it.
    #[test]
    fn a_wait_on_the_database_with_no_stop_keeps_its_longest_wait() {
        let secs = |s: u64| weft_core::time_scale::scaled(std::time::Duration::from_secs(s));
        for (waited, wait) in DATABASE_WAITS.iter().enumerate() {
            assert_eq!(database_wait(waited), secs(*wait));
        }
        let longest = secs(*DATABASE_WAITS.last().unwrap());
        assert_eq!(database_wait(DATABASE_WAITS.len()), longest);
        assert_eq!(database_wait(usize::MAX), longest);
    }

    /// A stop that waits on the database is taken up again once its look
    /// is due, and until then says how long is left; any other stop is not
    /// the database's to time.
    #[test]
    fn a_stop_on_the_database_is_looked_at_again_when_due() {
        let look = weft_core::time_scale::scaled(DATABASE_LOOK_AGAIN).as_secs() as i64;
        let stopped = |waits_for| Stopped { status: 500, error: "busy".into(), at_unix: 1000, waits_for, build_cannot_run: false };
        let database = stopped(Some(ResyncWait::Database));
        if look > 0 {
            assert_eq!(database_look_in(Some(&database), 1000), Some(std::time::Duration::from_secs(look as u64)));
            assert_eq!(database_look_in(Some(&database), 999 + look), Some(std::time::Duration::from_secs(1)));
        }
        assert_eq!(database_look_in(Some(&database), 1000 + look), None, "due: taken up again now");
        assert_eq!(database_look_in(Some(&stopped(Some(ResyncWait::Infra))), 1000), None);
        assert_eq!(database_look_in(Some(&stopped(None)), 1000), None);
        assert_eq!(database_look_in(None, 1000), None);
    }

    /// A resync says what it waits for the first time, and then only when
    /// that changed: a count that finds the same runs writes nothing.
    #[test]
    fn a_resync_says_what_it_waits_for_only_when_it_changed() {
        let run = |n: u128| weft_core::deactivation::RunGoing { run_id: uuid::Uuid::from_u128(n), since_unix: n as i64 };
        let waiting = |waits_for| ResyncProgress { waits_for, trying: None };
        let mut said = Said::default();
        assert!(said.is_news(&waiting(vec![run(1), run(2)])), "the first time is said");
        said.last = Some(waiting(vec![run(1), run(2)]));
        assert!(!said.is_news(&waiting(vec![run(1), run(2)])), "the same runs: nothing to write");
        assert!(said.is_news(&waiting(vec![run(2)])), "one ended");
        assert!(said.is_news(&waiting(Vec::new())), "none left is said");
        assert!(Said::default().is_news(&waiting(Vec::new())), "said once even when none ran");
        said.last = Some(ResyncProgress { trying: Some(uuid::Uuid::from_u128(9)), waits_for: Vec::new() });
        assert!(said.is_news(&waiting(Vec::new())), "the setup it tried is over");
    }

    /// A stop the database did not take (its booking refused for a full
    /// pool) is tried again on its own until it lands, and any other
    /// failure of it is the answer at once: only the stop is tried again,
    /// never the drive.
    #[tokio::test(start_paused = true)]
    async fn a_stop_the_database_did_not_take_is_tried_again_alone() {
        let tries = std::cell::Cell::new(0);
        let landed = stop_until_taken(uuid::Uuid::nil(), || {
            tries.set(tries.get() + 1);
            let attempt = tries.get();
            async move {
                if attempt < 3 {
                    return Err(no_connection(db::NoConnection::Busy).context("book the look"));
                }
                Ok(())
            }
        })
        .await;
        assert!(landed.is_ok(), "{landed:?}");
        assert_eq!(tries.get(), 3, "tried until it landed, and not once more");

        let tries = std::cell::Cell::new(0);
        let broken = stop_until_taken(uuid::Uuid::nil(), || {
            tries.set(tries.get() + 1);
            async { Err::<(), _>(anyhow::Error::from(db::Error::NoRow)) }
        })
        .await;
        assert!(broken.is_err());
        assert_eq!(tries.get(), 1, "a stop that failed otherwise is not tried again");
    }

    /// The task names the drive it carries, and two drives are two tasks.
    #[test]
    fn a_task_carries_its_drive() {
        let (a, b) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
        let task_a = task("t", uuid::Uuid::nil(), a);
        assert_ne!(task_a.dedup_key, task("t", uuid::Uuid::nil(), b).dedup_key);
        assert_eq!(task_a.payload["driver"], a.to_string());
    }
}

// Needs a real Postgres: a module of this name runs under the `db` profile
// (`.config/nextest.toml`).
#[cfg(test)]
mod db_tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::activation_store::ProjectStatus;
    use crate::task_kinds::register_signal::db_tests::{arrives, birth, dispatcher_beside, queue_setup, registered, switched_on, FakeListener, TENANT};
    use weft_core::primitive::SignalSurface;
    use weft_platform_traits::FakeAlarm;
    use weft_task_store::db::{Client as _, Pool};

    const TOKEN: &str = "old-tok";

    /// Begin the resync `plan`, whatever became of the one before it.
    async fn begin_resync(state: &DispatcherState, id: uuid::Uuid, plan: &ResyncPlan, task: weft_task_wire::tasks::NewTask) -> Result<Option<uuid::Uuid>> {
        let over = state.projects.last_resync(id).await?.and_then(|last| last.driver);
        state.projects.try_begin_resyncing(id, over, plan, task).await
    }

    /// [`resyncing_beside`] a listener that takes everything.
    async fn resyncing_without_old(pool: &Pool, held: weft_core::take_down::Held) -> (DispatcherState, uuid::Uuid, ResyncPlan, TaskProgress) {
        resyncing_beside(pool, held, FakeListener::on(SignalSurface::Internal)).await
    }

    /// A project whose program has no trigger, with `old`, which an earlier
    /// one had, still on, and a resync of it under way that has taken
    /// nothing down.
    async fn resyncing_beside(
        pool: &Pool,
        held: weft_core::take_down::Held,
        listener: std::sync::Arc<FakeListener>,
    ) -> (DispatcherState, uuid::Uuid, ResyncPlan, TaskProgress) {
        let state = dispatcher_beside(pool, listener).await;
        let id = uuid::Uuid::new_v4();
        registered(&state, id, Vec::new()).await;
        switched_on(&state, id, "old", TOKEN, None).await;
        let plan = ResyncPlan {
            driver: uuid::Uuid::new_v4(),
            owners: Vec::new(),
            removed: vec![OwnerTriggers { owner: Owner::Shared, triggers: vec!["old".into()] }],
            take_down: weft_core::take_down::TakeDown { held, ..weft_core::take_down::TakeDown::DEFAULT },
            build: weft_core::builds::BuildHashes { binary_hash: Some("bin-A".into()), ..Default::default() },
            nothing_down: true,
            ..super::tests::plan()
        };
        let driving = begin_resync(&state, id, &plan, task(TENANT, id, plan.driver)).await.unwrap().expect("entered");
        let progress = TaskProgress::new(pool.clone(), driving);
        (state, id, plan, progress)
    }

    /// How `old` stands: its status, whether its door takes, and how many
    /// arrivals it holds.
    async fn old_stands(state: &DispatcherState, id: uuid::Uuid) -> (ProjectStatus, bool, i64) {
        let old = state.activations.list(id).await.unwrap().remove(0);
        let held = state.pg_pool.scalar("SELECT COUNT(*) FROM parked_fire WHERE token = $1", &[&TOKEN]).await.unwrap();
        (old.lifecycle.status, old.lifecycle.accepting_fires, held)
    }

    /// A dated event waiting for a removed trigger is work it holds: the
    /// resync refuses to take it down, and one whose date came while the
    /// door was shut is delivered once the door is open again.
    #[weft_db_macros::test]
    async fn a_dated_event_of_a_removed_trigger_is_work_it_holds(pool: Pool) {
        use weft_core::take_down::Held;
        let (state, id, mut plan, progress) = resyncing_without_old(&pool, Held::Keep).await;
        pool.execute(
            "INSERT INTO dated_send (project_id, trigger, instance_id, sender_instance_id, key, at_ms, sent_ms, look_unix, payload, fire_id) \
             VALUES ($1, 'old', '', '', 'k', 0, 0, 0, '{}', $2)",
            &[&id, &uuid::Uuid::new_v4()],
        )
        .await
        .unwrap();
        let old = ActivationKey::new("old", Owner::Shared);
        assert!(crate::api::project::resync_shut_removed(&state, id, &mut plan).await.is_ok());
        crate::sent_events::queue_due(&state).await.unwrap();
        let waiting = || async { crate::sent_events::waiting_by_activation(&pool, id).await.unwrap().remove(&old) };
        assert_eq!(waiting().await.expect("not dropped").due, 1, "it waits for the door");

        let Err(Halt::Aborted(why)) = settle_removed(&state, id, &mut plan, &progress).await else { panic!("it holds an event, so the resync ends") };
        assert!(why.contains("'old' (1 dated event)"), "{why}");
        assert_eq!(old_stands(&state, id).await.0, ProjectStatus::Active);
        assert_eq!(waiting().await.expect("still there").count, 1, "looked at again now that the door is open");
    }

    /// Work that reached a removed trigger after the resync's first check
    /// is found once its door is shut: the resync ends there, the door
    /// open again and the work still held. Told to drop it, or with
    /// nothing held, it goes on with the door shut.
    #[weft_db_macros::test]
    async fn work_that_reached_a_removed_trigger_late_ends_the_resync(pool: Pool) {
        use weft_core::take_down::Held;
        let (state, id, mut plan, progress) = resyncing_without_old(&pool, Held::Keep).await;
        arrives(&pool, TOKEN).await;
        let Err(Halt::Aborted(why)) = settle_removed(&state, id, &mut plan, &progress).await else { panic!("it holds work, so the resync ends") };
        assert!(why.contains("'old' (1 arrival)"), "{why}");
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Active, true, 1), "as it was, its work still there");
        assert_eq!(state.projects.transition(id).await.unwrap().unwrap().as_str(), "none", "the project is let go");

        // The next one is told to drop it.
        let again = ResyncPlan {
            driver: uuid::Uuid::new_v4(),
            take_down: weft_core::take_down::TakeDown { held: Held::Drop, ..plan.take_down },
            shut: Vec::new(),
            ..plan
        };
        begin_resync(&state, id, &again, task(TENANT, id, again.driver)).await.unwrap().expect("entered");
        let mut again = again;
        assert!(settle_removed(&state, id, &mut again, &progress).await.is_ok());
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Inactive, false, 1), "shut, with its work left for the take-down to drop");
    }

    /// A run a removed trigger fired that pauses while the resync waits for
    /// it is held work too: the resync looks again after the wait.
    #[weft_db_macros::test]
    async fn a_run_that_pauses_while_the_resync_waits_for_it_ends_the_resync(pool: Pool) {
        let (state, id, mut plan, progress) = resyncing_without_old(&pool, weft_core::take_down::Held::Keep).await;
        let run_id = weft_core::new_run_id();
        let queued = weft_journal_store::record::Queued {
            events: &[birth(id, run_id, weft_core::context::Phase::Fire, "old")],
            tenant: TENANT,
            keep_for: weft_core::run_settings::KeepFor::WEFT_DEFAULT,
            watch_end: false,
            stale: &[],
            spec: None,
            example: None,
            program: None,
        };
        assert!(state.runs.queue_run(queued, false).await.unwrap());
        pool.execute("UPDATE run SET fired_by = 'old' WHERE run_id = $1", &[&run_id]).await.unwrap();

        let pauses = async {
            // The wait marks the runs it waits for before it counts them.
            while !pool.scalar::<bool>("SELECT watch_end FROM run WHERE run_id = $1", &[&run_id]).await.unwrap() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            pool.execute("UPDATE run SET state = 'parked' WHERE run_id = $1", &[&run_id]).await.unwrap();
            pool.execute("SELECT pg_notify($1, $2)", &[&weft_journal::RUN_ENDED_CHANNEL, &run_id.to_string()]).await.unwrap();
        };
        let (settled, ()) = tokio::join!(settle_removed(&state, id, &mut plan, &progress), pauses);
        let Err(Halt::Aborted(why)) = settled else { panic!("the paused run is held work, so the resync ends") };
        assert!(why.contains("'old' (1 paused run)"), "{why}");
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Active, true, 0), "its door takes again, so the run can be answered");
    }

    /// The drive looks at what a removed trigger holds before it takes
    /// anything down: work ends it there, as it was. With none, the trigger
    /// goes down for good and its signal with it.
    #[weft_db_macros::test]
    async fn a_drive_settles_the_removed_triggers_before_any_take_down(pool: Pool) {
        let (state, id, plan, progress) = resyncing_without_old(&pool, weft_core::take_down::Held::Keep).await;
        arrives(&pool, TOKEN).await;
        let Err(Halt::Aborted(why)) = advance(&state, id, plan.driver, &progress).await else { panic!("it holds work, so the resync ends") };
        assert!(why.contains("'old' (1 arrival)"), "{why}");
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Active, true, 1), "nothing went down");

        pool.execute("DELETE FROM parked_fire WHERE token = $1", &[&TOKEN]).await.unwrap();
        let again = ResyncPlan { driver: uuid::Uuid::new_v4(), ..plan };
        begin_resync(&state, id, &again, task(TENANT, id, again.driver)).await.unwrap().expect("entered");
        let done = match advance(&state, id, again.driver, &progress).await {
            Ok(done) => done,
            Err(Halt::Failed(failure)) => panic!("it holds nothing, so the resync goes through: {}", failure.error),
            Err(_) => panic!("it holds nothing, so the resync goes through"),
        };
        assert_eq!(done.removed, again.removed);
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Inactive, false, 0), "down for good");
        assert!(state.registrations.signal_get(TOKEN).await.unwrap().is_none(), "nothing of it stands on its address");
    }

    /// A drive that died between putting the doors back and telling the
    /// listener: its task, run again, tells it. A listener that cannot is
    /// told again by the door-windows loop, each look booking the next, until
    /// it does or the retries are spent.
    #[weft_db_macros::test]
    async fn the_listener_hears_of_the_doors_put_back_after_a_death(pool: Pool) {
        let (listener, alarm) = (FakeListener::on(SignalSurface::Internal), std::sync::Arc::new(FakeAlarm::new()));
        let (mut state, id, mut plan, progress) = resyncing_beside(&pool, weft_core::take_down::Held::Keep, listener.clone()).await;
        state.booking = Some(weft_task_store::drain::Booking::new(pool.clone(), weft_process::CoreRole::Dispatcher, alarm.clone()));
        let shut = crate::api::project::resync_shut_removed(&state, id, &mut plan).await;
        assert!(shut.is_ok());
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Inactive, false, 0));
        let ended = ResyncPlan { aborted: Some("the setup failed".into()), ..plan.clone() };
        assert!(state.projects.abort_resync(id, &ended).await.unwrap());
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Active, true, 0));
        let before = listener.looks();

        let mark = || async { pool.scalar::<Option<String>>("SELECT let_go_failed FROM signal WHERE token = $1", &[&TOKEN]).await.unwrap() };
        let again = || async { matches!(advance(&state, id, plan.driver, &progress).await, Err(Halt::Aborted(why)) if why == "the setup failed") };
        assert!(again().await);
        assert_eq!(listener.looks(), before + 1, "told by the task run again");
        assert_eq!(mark().await, None);

        listener.down.store(true, Ordering::SeqCst);
        assert!(again().await, "it ends as it did, whatever the listener answers");
        assert!(mark().await.is_some_and(|why| why.contains("it is down")), "written down");
        let look = || goes_off(&state, &alarm);
        look().await;
        assert!(mark().await.is_some() && next_look(&pool).await, "still down, so still to be told, at a look of its own");
        listener.down.store(false, Ordering::SeqCst);
        let before = listener.looks();
        look().await;
        assert_eq!((listener.looks(), mark().await), (before + 1, None), "told, and done with");
        assert!(!next_look(&pool).await, "nothing is left to look at");

        // One that never answers: its retries are spent, and the install
        // sleeps with the mark written.
        listener.down.store(true, Ordering::SeqCst);
        assert!(again().await);
        look().await;
        assert!(next_look(&pool).await);
        pool.execute("UPDATE unanswered_call SET since_ms = since_ms - 3600000 WHERE callee LIKE 'let-go:%'", &[]).await.unwrap();
        look().await;
        assert!(mark().await.is_some() && !next_look(&pool).await, "no look books another for good");
    }

    /// Whether the door-windows loop has a look booked.
    async fn next_look(pool: &Pool) -> bool {
        let due: Option<Option<i64>> =
            pool.scalar_opt("SELECT due_ms FROM role_loop_due WHERE loop_name = $1", &[&crate::reaper::DOOR_WINDOWS]).await.unwrap();
        due.flatten().is_some()
    }

    /// The wake booked last for the door-windows loop goes off, on an
    /// install only its wakes start.
    async fn goes_off(state: &DispatcherState, alarm: &FakeAlarm) {
        use weft_task_store::drain::{drain_due, Pass, TickBody};
        let call = alarm
            .pending()
            .into_iter()
            .filter_map(|wake| serde_json::from_value::<TickBody>(wake.body).ok())
            .rfind(|call| call.booked.as_ref().is_some_and(|look| look.loop_name == crate::reaper::DOOR_WINDOWS))
            .expect("a look is booked");
        let loops = crate::reaper::drain_loops(state);
        let booking = state.booking.as_ref().expect("this install books its looks");
        assert!(drain_due(booking, &loops, &call, Pass::Tick, std::time::Duration::from_secs(60), None).await.is_ok());
    }

    /// A trigger whose door a resync shut counts as on for whatever takes
    /// triggers down (the maintenance, an infra stop, the health check): it
    /// goes down marked as that one's, and the resync, given up, does not
    /// turn it on again.
    #[weft_db_macros::test]
    async fn a_door_a_resync_shut_goes_down_with_whatever_takes_triggers_down(pool: Pool) {
        use crate::activation_store::{ActivationLifecycle, DownCause, Forget, LifecycleWrite, SignalsGoing};
        use crate::infra_lifecycle_command::{TakeDownCommands, TakeDownWork, Teardown};
        use weft_broker_client::activation::WentDown;
        let (state, id, mut plan, _progress) = resyncing_without_old(&pool, weft_core::take_down::Held::Keep).await;
        let old = ActivationKey::new("old", Owner::Shared);
        let went_down = || async { state.activations.list(id).await.unwrap().remove(0).lifecycle.went_down };
        assert!(crate::api::project::resync_shut_removed(&state, id, &mut plan).await.is_ok());
        assert_eq!(old_stands(&state, id).await, (ProjectStatus::Inactive, false, 0), "its door is shut");

        let went = crate::maintenance::take_project_down(&state, id, "shop".into(), &weft_core::take_down::TakeDown::DEFAULT).await;
        assert_eq!(went.refused, Vec::<String>::new());
        assert_eq!(went.triggers, plan.removed, "named as taken down");
        assert_eq!(went_down().await, Some(WentDown::Maintenance));
        state.projects.give_up_resync(id).await.unwrap().expect("under way");
        assert_eq!(old_stands(&state, id).await.0, ProjectStatus::Inactive, "the resync leaves it to the maintenance");
        assert_eq!(went_down().await, Some(WentDown::Maintenance));

        let broken = [weft_broker_client::protocol::InfraCopy { node_id: "db".into(), instance: None }];
        let stop = TakeDownCommands {
            tenant_id: TENANT.into(),
            issued_by_replica: "test".into(),
            work: TakeDownWork::Teardown {
                nodes: vec!["db".into()],
                copies: weft_core::instance::Copies::Shared,
                teardown: Teardown::Stop { force: true },
                waits: false,
            },
        };
        for cause in [DownCause::Health(&broken), DownCause::Infra(&stop)] {
            let health = matches!(cause, DownCause::Health(_));
            pool.execute("DELETE FROM signal WHERE token = $1", &[&TOKEN]).await.unwrap();
            switched_on(&state, id, "old", TOKEN, None).await;
            let mut again = ResyncPlan { driver: uuid::Uuid::new_v4(), shut: Vec::new(), ..plan.clone() };
            begin_resync(&state, id, &again, task(TENANT, id, again.driver)).await.unwrap().expect("entered");
            assert!(crate::api::project::resync_shut_removed(&state, id, &mut again).await.is_ok());
            assert_eq!(state.activations.list_on(id).await.unwrap().len(), 1, "it counts as on");
            let landing = ActivationLifecycle::down(&weft_core::take_down::TakeDown::DEFAULT, 0);
            let written = state
                .activations
                .set_lifecycle_guarded(id, std::slice::from_ref(&old), &landing, SignalsGoing::Kept, Forget::Nothing, cause, None)
                .await
                .unwrap();
            assert!(matches!(written, LifecycleWrite::Applied { ref keys, .. } if keys == std::slice::from_ref(&old)), "{written:?}");
            state.projects.give_up_resync(id).await.unwrap().expect("under way");
            assert_eq!(old_stands(&state, id).await.0, ProjectStatus::Inactive);
            let mark = went_down().await;
            assert!(matches!((health, mark), (true, Some(WentDown::Health)) | (false, Some(WentDown::Infra { .. }))), "{mark:?}");
        }
    }

    /// A resync that ended with nothing down and died before it settled is
    /// settled by the next one: the setup it was trying is cancelled and the
    /// listener told of the doors it put back, before its plan is replaced.
    /// One that began over another drive than the last begins nothing.
    #[weft_db_macros::test]
    async fn the_next_resync_settles_the_one_before_it(pool: Pool) {
        let listener = FakeListener::on(SignalSurface::Internal);
        let (state, id, mut plan, _progress) = resyncing_beside(&pool, weft_core::take_down::Held::Keep, listener.clone()).await;
        let setup = weft_core::new_run_id();
        queue_setup(&state, id, "old", setup).await;
        plan.owners = vec![ResyncOwner { owner: Owner::Shared, on: vec!["old".into()], down: Vec::new(), tried: Some(setup) }];
        assert!(crate::api::project::resync_shut_removed(&state, id, &mut plan).await.is_ok());
        let ended = ResyncPlan { aborted: Some("the setup failed".into()), ..plan.clone() };
        assert!(state.projects.abort_resync(id, &ended).await.unwrap());
        let run_state = || async { pool.scalar::<String>("SELECT state FROM run WHERE run_id = $1", &[&setup]).await.unwrap() };
        assert_ne!(run_state().await, "ended", "it died there");

        let next = ResyncPlan { driver: uuid::Uuid::new_v4(), shut: Vec::new(), owners: Vec::new(), ..plan.clone() };
        let over_another = state.projects.try_begin_resyncing(id, None, &next, task(TENANT, id, next.driver)).await.unwrap();
        assert!(over_another.is_none(), "the last one was not settled by who begins");

        let before = listener.looks();
        let actor = crate::actions::Actor::operator(crate::tenant::TenantId(TENANT.into()));
        let answer = crate::actions::triggers::resync(&state, &actor, id, &Default::default()).await;
        assert!(matches!(answer, Ok(weft_core::deactivation::ResyncAnswer::UnderWay { .. })), "{:?}", answer.err());
        assert_eq!((run_state().await.as_str(), listener.looks()), ("ended", before + 1));
        assert_ne!(state.projects.last_resync(id).await.unwrap().expect("under way").driver, Some(plan.driver));
    }

    /// A resync given up puts its doors back, and its task tells the
    /// listener and cancels the setup it was trying too, for a cancel that
    /// died before it did.
    #[weft_db_macros::test]
    async fn a_given_up_drive_settles_what_a_dead_cancel_left(pool: Pool) {
        let listener = FakeListener::on(SignalSurface::Internal);
        let (state, id, mut plan, _progress) = resyncing_beside(&pool, weft_core::take_down::Held::Keep, listener.clone()).await;
        let setup = weft_core::new_run_id();
        queue_setup(&state, id, "old", setup).await;
        plan.owners = vec![ResyncOwner { owner: Owner::Shared, on: vec!["old".into()], down: Vec::new(), tried: Some(setup) }];
        assert!(crate::api::project::resync_shut_removed(&state, id, &mut plan).await.is_ok());
        let run_state = || async { pool.scalar::<String>("SELECT state FROM run WHERE run_id = $1", &[&setup]).await.unwrap() };

        settle_given_up(&state, id, plan.driver).await.unwrap();
        assert_ne!(run_state().await, "ended", "not given up yet");

        state.projects.give_up_resync(id).await.unwrap().expect("under way");
        let before = listener.looks();
        settle_given_up(&state, id, uuid::Uuid::new_v4()).await.unwrap();
        assert_eq!(listener.looks(), before, "another drive settles nothing of it");
        settle_given_up(&state, id, plan.driver).await.unwrap();
        assert_eq!((listener.looks(), run_state().await.as_str()), (before + 1, "ended"));
    }
}
