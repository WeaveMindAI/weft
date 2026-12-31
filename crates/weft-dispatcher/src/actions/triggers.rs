//! A project's trigger activations: turning them on and off, cancelling
//! one being turned on, preparing their settings (bake), and bringing the
//! ones on onto the registered build (resync), from the CLI, the editor
//! and a program alike (`weft_core::program::triggers::TriggerCall`). And
//! the events a program sends its own triggers (`crate::sent_events`),
//! which only a program's run can: an event is one of its steps.
//!
//! A program may resync any project of its owner but its own: a resync
//! waits for (or cancels) the runs on the old version, and the run asking
//! is one of them, so it would wait on itself ([`refuse_own_resync`]).

use axum::http::StatusCode;
use weft_core::activation::{ActivateRequest, ActivateResponse, ActivateStarted, ActivationScope, BakeRequest, CancelActivateResponse, GoneHolding};
use weft_core::deactivation::{DeactivateRequest, DeactivateResponse, ResyncAnswer, ResyncChecked, ResyncRequest, ResyncResponse, SetupOrder};
use weft_core::program::triggers::{BakeAnswer, TriggerCall};
use weft_core::program::ProgramCallOutcome;
use weft_core::StopSelf;
use weft_task_store::db::Client as _;

use super::{answered, failed, stop_asker, Actor, Refused};
use crate::api::project::{
    activate_with, as_registered, coherent_definition, deactivate_scope, end_unfinished_activation, instances_with_triggers_on, keys_by_owner,
    keys_to_take_down, on_another_binary, on_another_binary_refusal, prepare_trigger_setup, refuse_unrunnable, removed_from_program,
    require_action, require_registered_build, require_trigger_infra, resolve_scope, run_trigger_setup, what_they_run, StillThere,
    ActivateAsker, ActivateError, Desired, InfraRead, SetupFor, StatusError, Unrunnable,
};
use crate::events::DispatcherEvent;
use crate::state::DispatcherState;

/// This area's actions ([`super::names`]).
pub const NAMES: &[(&str, super::Reach)] = &[
    ("weft.triggers.activate", super::Reach::Everyone),
    ("weft.triggers.deactivate", super::Reach::Everyone),
    ("weft.triggers.cancel_activate", super::Reach::Everyone),
    ("weft.triggers.bake", super::Reach::Everyone),
    ("weft.triggers.resync", super::Reach::Everyone),
    ("weft.triggers.resume_resync", super::Reach::Everyone),
    ("weft.triggers.send", super::Reach::Everyone),
    ("weft.triggers.send_at", super::Reach::Everyone),
    ("weft.triggers.cancel_send", super::Reach::Everyone),
];

/// Carry out one trigger call of `actor` on project `project`.
pub(crate) async fn program_call(
    state: &DispatcherState,
    actor: &Actor,
    project: uuid::Uuid,
    call: &TriggerCall,
    stop_self: StopSelf,
) -> Result<ProgramCallOutcome, Refused> {
    match call {
        TriggerCall::Activate { request } => answered(&activate(state, actor, project, request.clone()).await?),
        TriggerCall::Deactivate { request } => {
            let Deactivated { answer, stops_asker } =
                deactivate(state, actor, project, request, stop_self).await.map_err(StatusError::into_parts)?;
            Ok(ProgramCallOutcome { value: serde_json::to_value(answer).map_err(failed("answer"))?, stops_asker })
        }
        TriggerCall::CancelActivate { scope } => answered(&cancel_activate(state, actor, project, scope).await?),
        TriggerCall::Bake { request } => answered(&bake(state, actor, project, request).await?),
        TriggerCall::Resync { request } => answered(&resync(state, actor, project, request).await?),
        TriggerCall::ResumeResync => answered(&resume_resync(state, actor, project).await?),
        TriggerCall::Send { to, payload } => {
            let (by, call) = sending_run(actor, project)?;
            answered(&crate::sent_events::send(state, project, by, call, to, payload.as_ref()).await?)
        }
        TriggerCall::SendAt { to, at, key, payload } => {
            let (by, call) = sending_run(actor, project)?;
            answered(&crate::sent_events::send_at(state, project, by, call, to, *at, key, payload.as_ref()).await?)
        }
        TriggerCall::CancelSend { to, key } => {
            let (by, call) = sending_run(actor, project)?;
            answered(&crate::sent_events::cancel(state, project, by, call, to, key).await?)
        }
    }
}

/// The run that sends an event to a trigger of `project`, its own, and the
/// call it sends it with.
fn sending_run(actor: &Actor, project: uuid::Uuid) -> Result<(weft_core::RunId, uuid::Uuid), Refused> {
    match actor {
        Actor::Program { project: own, run, call, .. } if *own == project => Ok((*run, *call)),
        Actor::Program { .. } => Err((StatusCode::FORBIDDEN, weft_core::program::triggers::OTHER_PROJECTS_TRIGGER.into())),
        Actor::Operator { .. } => Err((StatusCode::FORBIDDEN, "only a program's own run sends an event to its triggers; `weft run --fire` starts one by hand".into())),
    }
}

/// A program resyncing its own project: refused, since the resync waits
/// for the runs on the old version to end (or cancels them), and the run
/// asking is one of them.
fn refuse_own_resync(actor: &Actor, project: uuid::Uuid) -> Result<(), Refused> {
    match actor.is_own_project(project) {
        true => Err((
            StatusCode::FORBIDDEN,
            "a program cannot resync its own project: the resync waits for the runs on the old version to end (or cancels \
             them), and this run is one of them, so it would wait on itself. Resync it from another project, or with `weft \
             resync`"
                .into(),
        )),
        false => Ok(()),
    }
}

/// `ctx.triggers().activate(..)`: turn on the triggers the request names
/// that are off ([`activate_checked`]), under the claim of the program's
/// call's own task (`crate::task_kinds::program_call`).
pub(crate) async fn activate(
    state: &DispatcherState,
    actor: &Actor,
    id: uuid::Uuid,
    request: ActivateRequest,
) -> Result<ActivateResponse, Refused> {
    actor.may_act_on(state, id).await?;
    Ok(activate_checked(state, id, request).await?)
}

/// `POST /projects/{id}/activations` (`weft activate`): hand the activation to
/// a task of its own (`crate::task_kinds::activate`) and answer that task
/// at once, for the person to follow in short looks
/// (`GET /projects/{id}/follow/{task}`): it waits on its setup run, which
/// may wait on a person, and goes on whatever becomes of this request or
/// of the dispatcher copy that took it.
pub(crate) async fn begin_activate(
    state: &DispatcherState,
    actor: &Actor,
    id: uuid::Uuid,
    request: ActivateRequest,
) -> Result<ActivateStarted, Refused> {
    actor.may_act_on(state, id).await?;
    let tenant = state
        .projects
        .tenant_for(id)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read who owns the project", e))?
        .ok_or((StatusCode::NOT_FOUND, "project not found".to_string()))?;
    let payload = crate::task_kinds::activate::ActivatePayload { request, asker: crate::task_kinds::activate::TaskAsker::Outside };
    let task = weft_task_store::tasks::enqueue(&state.pg_pool, crate::task_kinds::activate::task(&tenant, id, &payload))
        .await
        .map_err(|e| crate::api::unwritten_or_internal("start the activation", e))?;
    Ok(ActivateStarted { task })
}

/// [`activate_checked`] as a person asks: the dated events of these
/// triggers that were dropped before are no longer told, the ones of a
/// trigger already on too.
pub(crate) async fn activate_for_a_person(state: &DispatcherState, id: uuid::Uuid, request: ActivateRequest) -> Result<ActivateResponse, ActivateError> {
    let (scope, asked) = (request.scope.clone(), crate::lease::now_unix());
    let answer = activate_checked(state, id, request).await?;
    crate::sent_events::seen(&state.pg_pool, id, &scope, asked).await;
    Ok(answer)
}

/// Turn on the triggers `request` names that are off, as a person or a
/// program asks ([`activate_with`]). A port the request names is checked
/// before anything is activated, so a taken one refuses the activation and
/// changes nothing.
pub(crate) async fn activate_checked(state: &DispatcherState, id: uuid::Uuid, request: ActivateRequest) -> Result<ActivateResponse, ActivateError> {
    if let Some(port) = request.port {
        let Some(ports) = &state.project_ports else {
            return Err(ActivateError::Failed(
                StatusCode::BAD_REQUEST,
                "this install gives projects no port: a project's own address is the platform's".into(),
            ));
        };
        let taken = ports.check_asked(&state.pg_pool, id, port).await.map_err(|e| ActivateError::failed(&format!("check port {port}"), e))?;
        if let Some(why) = taken {
            return Err(ActivateError::Failed(
                StatusCode::CONFLICT,
                format!("{why}, so nothing was activated: free it, or leave out `--port` and the project keeps a port of its own"),
            ));
        }
    }
    Ok(activate_with(state, id, request, ActivateAsker::Outside).await?.0)
}

/// `POST /projects/{id}/deactivate`: take down the triggers the scope
/// names (every shared one by default) as the body's answers say, each left
/// out the default: the door holds what arrives, what is held is kept, and
/// the runs going finish on their own version: the answer names the wait
/// for them (`waiting`), a task the person follows in short looks
/// ([`super::project::follow`]), so no request stays open for as long as they run. A
/// trigger already down gets the new door; a named trigger
/// never activated is refused.
pub(crate) async fn deactivate(
    state: &DispatcherState,
    actor: &Actor,
    id: uuid::Uuid,
    request: &DeactivateRequest,
    stop_self: StopSelf,
) -> Result<Deactivated, StatusError> {
    // Marked gate: deactivate is part of teardown flows (`weft rm
    // --journal` quiesces through it), so its "no such project" must
    // be tellable apart from a routing 404, same as `remove`/`status`.
    super::project::may_act_marked(state, actor, id).await?;
    let take_down = request
        .choice
        .resolve()
        .map_err(|why| (StatusCode::BAD_REQUEST, why))?;
    let asked = crate::lease::now_unix();
    // Vanished between the gate and the deactivate (a concurrent rm):
    // same "no project I may see" answer, marker included.
    let Some(taken) = deactivate_scope(state, id, &request.scope, &take_down, actor.take_down_asker(id)).await? else {
        return Err(StatusError::NotMyProject);
    };
    if matches!(actor, Actor::Operator { .. }) {
        crate::sent_events::seen(&state.pg_pool, id, &request.scope, asked).await;
    }
    // The asking run is left alone; it ends with the rest only when it
    // said `StopSelf::Include` and one of them fired it.
    let target = crate::take_down::TakeDownTarget::Activations(taken.keys.clone());
    let runs = crate::take_down::live_runs(state, id).await.map_err(failed("live runs"))?;
    let asker_fired = crate::take_down::affected_runs(&target, &runs, None).iter().any(|r| Some(r.run_id) == actor.run());
    let stops_asker = stop_self == StopSelf::Include && asker_fired;
    stop_asker(state, actor, stops_asker).await?;
    // The wait is for a person to follow. A program's call answers once the
    // triggers are down and never follows it: a run waiting inside its own
    // call on the runs of its trigger would wait on its siblings doing the
    // same, for good (or on itself, left going).
    let followed = matches!(actor, Actor::Operator { .. });
    let waiting = match followed && take_down.running == weft_core::take_down::Running::Wait && !taken.keys.is_empty() {
        true => {
            let not_started = |e: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, format!("the triggers are down; the wait for their runs could not start: {e:#}"));
            let tenant = state.projects.tenant_for(id).await.map_err(not_started)?.ok_or(StatusError::NotMyProject)?;
            let payload = weft_task_wire::TakeDownWaitPayload { triggers: weft_core::activation::by_owner(&taken.keys), tokens: taken.tokens.clone() };
            Some(weft_task_store::tasks::enqueue(&state.pg_pool, crate::task_kinds::take_down_wait::task(&tenant, id, &payload)).await.map_err(not_started)?)
        }
        false => None,
    };
    let instances_still_on = instances_with_triggers_on(state, id).await.map_err(crate::api::after_writes)?;
    Ok(Deactivated { answer: DeactivateResponse { report: taken.report(take_down), instances_still_on, waiting }, stops_asker })
}

/// What a deactivate did, and whether the run that asked goes with it.
pub(crate) struct Deactivated {
    pub answer: DeactivateResponse,
    pub stops_asker: bool,
}

/// Cancel in-flight activations of the named triggers (every shared
/// one by default): each activation among them ends, its setup run
/// cancelled, the way every unfinished activation ends
/// ([`end_unfinished_activation`]): triggers that held work (arrivals,
/// paused runs) land down with their door taking and every signal kept,
/// others land refusing. With no trigger and no instance named, a resync the project
/// holds is given up too, under way or stopped, with its own activation
/// still going: the triggers it had not brought back stay down, the
/// answer names them, `weft status` shows them until they are on again or
/// the next resync begins, and builds go through again.
///
/// 409 for a cancel naming triggers or an instance while a resync holds
/// the project: the resync covers every owner's triggers, so only the
/// unnamed cancel gives it up. 404 for a named trigger with no activation.
/// An activate whose task no dispatcher claimed yet, reaching a trigger
/// the cancel names, is failed before it starts
/// ([`fail_activates_not_started`]); one under way ends as every other
/// activation here, and its task answers whoever follows it with why.
///
/// 412 if none of them is activating, no activate reaching them waits to
/// start, and the project holds no resync: the user (or a stale UI)
/// clicked cancel against triggers that are already up or already down.
pub(crate) async fn cancel_activate(
    state: &DispatcherState,
    actor: &Actor,
    id: uuid::Uuid,
    scope: &ActivationScope,
) -> Result<CancelActivateResponse, Refused> {
    actor.may_act_on(state, id).await?;
    let internal = |what: &str, e: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, format!("{what}: {e:#}"));
    // Every shared trigger, nothing named: the only scope a resync can be
    // given up in.
    let whole = *scope == ActivationScope::shared();
    let given_up = if whole {
        // Given up first, in one transaction with the transition landing
        // and what it leaves down written into its plan: from here its
        // task writes, takes down and turns on nothing (its lifecycle
        // writes and its claim are refused), so the activations read below
        // are every one it started.
        let plan = state.projects.give_up_resync(id).await.map_err(|e| internal("give the resync up", e))?;
        if let Some(plan) = &plan {
            crate::transition::publish_transition_changed(state, id).await;
            // Its task, which hears it was given up, does the same, so a
            // failure here, or this process dying, leaves it to that.
            if let Err(e) = crate::task_kinds::resync::settle_ended(state, id, plan).await {
                tracing::warn!(
                    target: "weft_dispatcher::triggers",
                    project_id = %id, error = %format!("{e:#}"),
                    "could not cancel the setups a resync given up was trying, or tell the listener of the doors it put back; the resync's task does it"
                );
            }
        }
        plan
    } else {
        None
    };
    let rows = state.activations.list(id).await.map_err(|e| internal("activations", e))?;
    let mut keys = keys_to_take_down(&rows, scope, &[])?;
    // A resync takes down and brings back the triggers of every owner it
    // names as one, so one trigger or one instance cannot leave it. Read
    // after the rows: a
    // resync only begins while nothing activates, so one found absent here
    // started none of the activations those rows hold.
    if !whole
        && state.projects.resync(id).await.map_err(|e| internal("read the resync", e))?.is_some()
    {
        return Err((
            StatusCode::CONFLICT,
            "cancel-activate: a resync holds this project, and it covers the triggers of every owner it names as one, so it \
             cannot be cancelled for some of them. `weft cancel-activate` with no --trigger or --instance gives the whole resync up \
             (and names the triggers that stay down); `weft resync --resume` takes it up again if it stopped"
                .into(),
        ));
    }
    if let Some(plan) = &given_up {
        keys.extend(plan.owners.iter().flat_map(|owner| owner.keys(&owner.down)));
    }
    let activations: std::collections::BTreeSet<uuid::Uuid> = rows
        .into_iter()
        .filter(|a| keys.contains(&a.key))
        .filter_map(|a| a.lifecycle.activating_run_id)
        .collect();
    // An activate whose task no dispatcher claimed yet holds no trigger,
    // so the rows do not show it: its task fails before it starts.
    let not_started = fail_activates_not_started(state, id, scope).await.map_err(|e| internal("cancel the activates not started", e))?;
    if activations.is_empty() && given_up.is_none() && not_started == 0 {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            "cancel-activate: none of these triggers is activating".into(),
        ));
    }
    // The cause is the person's: they pressed Cancel.
    for activation in activations {
        end_unfinished_activation(state, id, activation, &weft_core::run::CancelCause::User).await?;
    }
    state
        .events
        .publish(DispatcherEvent::ProjectDeactivated { project_id: id })
        .await;
    let resync_given_up = given_up.and_then(|plan| plan.given_up).map(|given_up| given_up.left_down);
    Ok(CancelActivateResponse { resync_given_up })
}

/// Fail every `activate` task of project `id` no dispatcher claimed yet
/// whose request reaches a trigger `scope` names ([`reaches`]), so it
/// never starts: what `weft cancel-activate` does to an activate it beat
/// to its first step. Answers how many.
async fn fail_activates_not_started(state: &DispatcherState, id: uuid::Uuid, scope: &ActivationScope) -> anyhow::Result<usize> {
    let waiting: Vec<(uuid::Uuid, weft_task_store::db::JsonText<serde_json::Value>)> = state
        .pg_pool
        .all(
            "SELECT id, payload FROM task WHERE project_id = $1 AND kind = $2 AND status = 'pending'",
            &[&id, &weft_task_wire::TaskKind::Activate.as_str()],
        )
        .await?;
    let mut failed = 0;
    for (task, payload) in waiting {
        let payload: crate::task_kinds::activate::ActivatePayload = serde_json::from_value(payload.0)?;
        if reaches(scope, &payload.request.scope)
            && weft_task_store::tasks::fail_pending(&state.pg_pool, task, "cancelled with `weft cancel-activate` before it started").await?
        {
            failed += 1;
        }
    }
    Ok(failed)
}

/// Whether a cancel of `cancel` reaches an activate of `asked`: some owner
/// both name, and some trigger of it both name (no trigger named is every
/// one). Pure.
fn reaches(cancel: &ActivationScope, asked: &ActivationScope) -> bool {
    use weft_core::instance::InstanceTarget::{EveryInstance, Everything, Named, Shared};
    let owners = match (&cancel.instances, &asked.instances) {
        (Everything, _) | (_, Everything) => true,
        (Shared, Shared) => true,
        (Shared, _) | (_, Shared) => false,
        (EveryInstance, _) | (_, EveryInstance) => true,
        (Named(cancel), Named(asked)) => cancel.iter().any(|instance| asked.contains(instance)),
    };
    let triggers = cancel.triggers.is_empty() || asked.triggers.is_empty() || cancel.triggers.iter().any(|trigger| asked.triggers.contains(trigger));
    owners && triggers
}

/// Prepare trigger settings without changing what is listening: which
/// triggers (every shared one by default). It runs their setup on the
/// registered build's workers, and touches no run going. The answer
/// names each owner's setup, and the parts of the baked build that do not
/// compile, which no setup that needs one ran.
pub(crate) async fn bake(state: &DispatcherState, actor: &Actor, id: uuid::Uuid, request: &BakeRequest) -> Result<BakeAnswer, Refused> {
    actor.may_act_on(state, id).await?;
    let (program, project) = coherent_definition(state, id).await?;
    let keys = resolve_scope(state, id, &project, &request.scope).await?;
    let mut baked = Vec::new();
    for (_, keys) in keys_by_owner(&keys) {
        // Once an owner's setup ran, a later one the database did not take
        // is no longer a request nothing of which ran.
        let answer = |e: Refused| if baked.is_empty() { e } else { crate::api::after_writes(e) };
        prepare_trigger_setup(state, id, &project, &keys).await.map_err(answer)?;
        let setup = run_trigger_setup(state, id, &project, &keys, &program, SetupFor::Bake, None).await.map_err(answer)?;
        baked.push(setup.summary());
    }
    Ok(BakeAnswer { baked, broken: project.broken.clone() })
}

/// `POST /projects/{id}/resync`: bring the triggers the scope names that
/// are on and behind the registered build up to it: each owner's taken
/// down as the body's answers say (each left out the default: the door
/// holds what arrives, what is held is kept and moves onto the new build,
/// the runs going on the old version finish there), then, once every owner
/// is down and the old version has nothing left running, turned back on
/// on the new build. A trigger that is off is never turned on: the
/// answer names the triggers of the build that are off. With nothing
/// behind and nothing gone from the build, nothing is touched, and the
/// answer says so.
///
/// Each owner's setup is tried on the new build first, with every trigger
/// still on, and one that fails ends the resync with nothing taken down;
/// `setup: after` leaves the setup to the bring-back alone.
///
/// The triggers the scope names that the build no longer has go down for
/// good with the rest. One that holds work (arrivals, paused runs) refuses
/// the resync unless the body drops it: that work has no trigger to go
/// through any more, and only the person can say it goes. While a part of
/// the program does not compile, none is taken as gone
/// ([`removed_from_program`]).
///
/// The scope is the shared triggers by default, the named instances'
/// (`--instance`) or every instance's (`--all-instances`) otherwise.
///
/// Every refusal the request can meet up front (a build or infra change in
/// flight, another build registered since the caller's, infra a trigger's
/// setup reads that is not running, a connection not picked) comes BEFORE
/// the first take-down, so triggers it cannot bring back are left exactly
/// as they were; and the project holds its `resyncing` transition from
/// then to the end, so no build starts in between.
///
/// The take-down and the bring-back are done by a task of their own
/// (`crate::task_kinds::resync`), which carries on whatever becomes of
/// this request; the request follows it and answers as it ended. A
/// project holding a resync already (under way, or stopped with triggers
/// down) refuses this: [`resume_resync`] takes that one up again. A
/// program's resync of its own project is refused ([`refuse_own_resync`]).
///
/// What the install's maintenance took down in the project and could not
/// bring back then comes back too, on the registered build
/// (`crate::maintenance::bring_back_project`), once every refusal above
/// has passed: a project whose code did not build on the new weft is fixed
/// in its folder, and this resync is what turns it back on.
pub(crate) async fn resync(state: &DispatcherState, actor: &Actor, id: uuid::Uuid, request: &ResyncRequest) -> Result<ResyncAnswer, Refused> {
    use crate::activation_store::ProjectStatus;
    actor.may_act_on(state, id).await?;
    refuse_own_resync(actor, id)?;
    // Before anything comes down: its bring-back would be refused.
    crate::maintenance::refuse_while_on(&state.pg_pool).await?;
    let take_down = request
        .choice
        .resolve()
        .map_err(|why| (StatusCode::BAD_REQUEST, why))?;
    let tenant = state
        .projects
        .tenant_for(id)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read who owns the project", e))?
        .ok_or((StatusCode::NOT_FOUND, "project not found".to_string()))?;
    require_registered_build(state, id, &request.build).await?;
    let bring_back = || async {
        crate::maintenance::bring_back_project(state, id)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("bring back what the maintenance left down: {e:#}")))
    };

    // 1. Which triggers: the scope's, as the registered build has them, of
    //    which the ones on and behind it are refreshed and the ones off
    //    are named in the answer. One read of it serves every check
    //    below.
    let (program, runnable) = coherent_definition(state, id).await?;
    let loaded = as_registered(&program, &runnable);
    let registered = &*loaded.program;
    let activations = state
        .activations
        .list(id)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read the project's triggers", e))?;
    // Every instance with a trigger on is what `--all-instances` (and
    // `--all`, beside the shared ones) reaches here: an instance with none
    // on has nothing to refresh.
    let on = match request.scope.instances.every_instance() {
        true => instances_with_triggers_on(state, id).await?,
        false => Vec::new(),
    };
    // The ones the build no longer has go down for good: named with
    // `--trigger`, they are no mistake.
    let gone = removed_from_program(registered, &activations, &request.scope);
    let keys = still_there(registered, &on, &request.scope, &gone)
        .map_or(Ok(Vec::new()), |scope| scope.resolve(registered, &on))
        .map_err(|why| (StatusCode::BAD_REQUEST, why))?;
    let removed = removed_to_take_down(state, id, &gone, &take_down).await?;
    let internal = |e: anyhow::Error| crate::api::unavailable_or_internal("read the running build", e);
    let binary_hash = state.projects.running_binary_hash(id).await.map_err(internal)?;
    let desired = Desired::registered(state, id, &loaded, binary_hash.as_deref()).await?;
    let row = |key: &weft_core::activation::ActivationKey| activations.iter().find(|a| &a.key == key);
    // Off: never turned on, or down. One being switched on is not.
    let off: Vec<weft_core::activation::ActivationKey> = keys
        .iter()
        .filter(|key| !row(key).is_some_and(|a| matches!(a.lifecycle.status, ProjectStatus::Active | ProjectStatus::Activating)))
        .cloned()
        .collect();
    let behind: Vec<weft_core::activation::ActivationKey> =
        keys.iter().filter(|key| row(key).is_some_and(|a| desired.behind(a))).cloned().collect();
    let another_binary = || match binary_hash.as_deref() {
        Some(binary) => {
            let moving: Vec<weft_core::activation::ActivationKey> = behind.iter().chain(&removed).cloned().collect();
            let elsewhere = on_another_binary(&activations, &moving, binary);
            match elsewhere.is_empty() {
                true => Ok(()),
                false => Err((StatusCode::CONFLICT, on_another_binary_refusal(registered, &elsewhere))),
            }
        }
        None => Ok(()),
    };
    // Asked only to check: every refusal above, and the ones below that hold
    // whatever the infra has saved, since a deploy is about to upgrade it.
    // Left to the resync: whether the infra runs, and whether a build or
    // another change is in flight.
    if request.check {
        if !behind.is_empty() || !removed.is_empty() {
            another_binary()?;
        }
        refuse_what_cannot_run(state, id, registered, &runnable, &behind, InfraRead::AllSaved).await?;
        return Ok(ResyncAnswer::Checked(ResyncChecked {
            behind: weft_core::activation::by_owner(&behind),
            removed: weft_core::activation::by_owner(&removed),
        }));
    }
    if behind.is_empty() && removed.is_empty() {
        let brought_back = bring_back().await?;
        // What came back is on now, so no longer among the triggers off.
        let back: Vec<&weft_core::activation::OwnerTriggers> = brought_back.iter().flat_map(|b| &b.turned_on).collect();
        let off: Vec<weft_core::activation::ActivationKey> = off
            .into_iter()
            .filter(|key| !back.iter().any(|on| on.owner == key.owner && on.triggers.contains(&key.trigger)))
            .collect();
        let gone_holding = crate::api::project::gone_holding(state, id, registered, &activations)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("held work: {e:#}")))?;
        return Ok(ResyncAnswer::Done(ResyncResponse { brought_back, gone_holding, ..nothing_to_resync(take_down, weft_core::activation::by_owner(&off)) }));
    }
    // One binary answers the project's routes: a trigger left on outside
    // this resync, on another build, would split them. Refused before
    // anything comes down.
    another_binary()?;
    let owners: Vec<crate::task_kinds::resync::ResyncOwner> = keys_by_owner(&behind)
        .into_iter()
        .map(|(owner, keys)| crate::task_kinds::resync::ResyncOwner {
            owner,
            on: keys.into_iter().map(|key| key.trigger).collect(),
            down: Vec::new(),
            tried: None,
        })
        .collect();

    // 2. Refuse BEFORE tearing anything down. Resync takes the triggers
    //    off and puts them back; a refusal after the first half leaves
    //    them down over a condition it could have checked while they
    //    were still up: a build or an infra change in flight, triggers
    //    mid-flip, infra a trigger's setup reads not running, a
    //    connection the triggers it brings back need and nobody picked, a
    //    setup or a fire that could never run
    //    (its cut needs a part that does not compile, a node whose
    //    metadata did not load among them, judged on the program as its
    //    worker runs it, what it left out included). Every owner is
    //    checked before the first comes down. Each activate below re-reads
    //    and re-checks; this is what keeps the project whole.
    require_action(state, id, &loaded, &["resync"]).await?;
    for owner in &owners {
        require_trigger_infra(state, id, registered, &owner.keys(&owner.on)).await?;
    }
    refuse_what_cannot_run(state, id, registered, &runnable, &behind, InfraRead::Saved).await?;
    let brought_back = bring_back().await?;

    // 3. Write the resync down and enter the project's `resyncing`
    //    transition, which it holds until every owner's triggers are back:
    //    no build lands a version, and no other activation starts, between
    //    an owner's take-down and its turn back on. Its task does the work,
    //    owner by owner, the program's first, whatever becomes of this
    //    request.
    //    It holds the build every check above read, whoever named one: a
    //    build landing since refuses it, since what that one lost or moved
    //    was not looked at.
    let build = build_read(&program, &request.build);
    let plan = crate::task_kinds::resync::ResyncPlan {
        driver: uuid::Uuid::now_v7(),
        // Nothing to bring back sets nothing up.
        setup_first: request.setup == SetupOrder::First && !owners.is_empty(),
        nothing_down: true,
        shut: Vec::new(),
        removed_runs: 0,
        owners,
        removed: weft_core::activation::by_owner(&removed),
        take_down,
        build,
        resynced: Vec::new(),
        urls: Vec::new(),
        held: Default::default(),
        old_builds: Vec::new(),
        old_tokens: Vec::new(),
        switching: false,
        runs: 0,
        moved_runs: 0,
        off: weft_core::activation::by_owner(&off),
        stopped: None,
        given_up: None,
        aborted: None,
    };
    let task = crate::task_kinds::resync::task(&tenant, id, plan.driver);
    let internal = |e: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, format!("resync transition: {e:#}"));
    // One that ended since it was settled is settled in turn: each round
    // lost is another resync of the project that ran to its end meanwhile.
    let mut settled = crate::task_kinds::resync::settle_last(state, id).await.map_err(internal)?;
    let begun = loop {
        let crate::task_kinds::resync::Settled::Over(over) = settled else { break None };
        if let Some(task) = state.projects.try_begin_resyncing(id, over, &plan, task.clone()).await.map_err(internal)? {
            break Some(task);
        }
        let last = crate::task_kinds::resync::settle_last(state, id).await.map_err(internal)?;
        if last == settled {
            break None;
        }
        settled = last;
    };
    let Some(task) = begun else {
        // What the maintenance had left down came back already; the
        // refusal says so, since nothing else would.
        let back = match &brought_back {
            Some(back) if !back.turned_on.is_empty() || !back.started.is_empty() => {
                " (what the install's maintenance had left down came back on this build before the resync was refused)"
            }
            _ => "",
        };
        let held = state.projects.transition(id).await.map_err(internal)?.unwrap_or(crate::project_store::ProjectTransition::None);
        if let Some(why) = held.refusal() {
            return Err((StatusCode::CONFLICT, format!("cannot resync now: {why}{back}")));
        }
        require_registered_build(state, id, &plan.build).await.map_err(|refused| {
            let (status, why) = crate::api::after_writes(refused);
            (status, format!("{why}{back}"))
        })?;
        return Err((
            StatusCode::CONFLICT,
            format!("cannot resync now: a trigger of the project is being switched on; try again once it has landed{back}"),
        ));
    };
    crate::transition::publish_transition_changed(state, id).await;
    Ok(ResyncAnswer::UnderWay { task, brought_back })
}

/// The build a resync's plan holds: the program it read (`read`), with the
/// infra the request named, if it named any.
fn build_read(read: &weft_core::project::hash::ProgramIdentity, named: &weft_core::builds::BuildHashes) -> weft_core::builds::BuildHashes {
    weft_core::builds::BuildHashes {
        binary_hash: Some(read.binary_hash.clone()),
        definition_hash: Some(read.definition_hash.clone()),
        infra_hash: named.infra_hash.clone(),
    }
}

/// What `scope` names in `project` once the triggers `gone` from it are
/// left out: `None` when every trigger it names is only one of them (an
/// empty list would name every trigger). A trigger with an activation gone
/// stays named when the program has one by that name for the same scope: a
/// `door` that was per instance and is shared now is still the program's
/// to resync.
fn still_there(
    project: &weft_core::ProjectDefinition,
    on: &[weft_core::instance::InstanceId],
    scope: &ActivationScope,
    gone: &[&crate::activation_store::Activation],
) -> Option<ActivationScope> {
    let only_gone = |trigger: &String| {
        let alone = ActivationScope { triggers: vec![trigger.clone()], instances: scope.instances.clone() };
        gone.iter().any(|a| a.key.trigger == *trigger) && alone.resolve(project, on).is_err()
    };
    let triggers: Vec<String> = scope.triggers.iter().filter(|trigger| !only_gone(trigger)).cloned().collect();
    (scope.triggers.is_empty() || !triggers.is_empty()).then(|| ActivationScope { triggers, instances: scope.instances.clone() })
}

/// The triggers `gone` from the build a resync has to take down, refusing
/// the ones that hold work when `take_down` keeps it.
async fn removed_to_take_down(
    state: &DispatcherState,
    id: uuid::Uuid,
    gone: &[&crate::activation_store::Activation],
    take_down: &weft_core::take_down::TakeDown,
) -> Result<Vec<weft_core::activation::ActivationKey>, Refused> {
    if gone.is_empty() {
        return Ok(Vec::new());
    }
    let unread = |e: anyhow::Error| crate::api::unavailable_or_internal("read the work the triggers hold", e);
    let still = StillThere::read(state, id).await.map_err(unread)?;
    if take_down.held == weft_core::take_down::Held::Keep {
        let gone: Vec<weft_core::activation::ActivationKey> = gone.iter().map(|a| a.key.clone()).collect();
        let holding = crate::api::project::holding(state, id, &gone).await.map_err(unread)?;
        if !holding.is_empty() {
            return Err((StatusCode::CONFLICT, removed_holds_work(&holding)));
        }
    }
    Ok(gone.iter().filter(|a| still.to_take_down(a)).map(|a| a.key.clone()).collect())
}

/// What a resync answers when triggers its build no longer has hold work
/// it was not told to drop.
pub(crate) fn removed_holds_work(holding: &[GoneHolding]) -> String {
    let alone: Vec<String> = GoneHolding::drop_commands(holding).iter().map(|command| format!("`weft {command}`")).collect();
    format!(
        "the program no longer has these triggers, and they still hold work: {}. That work can only go through the trigger it came in on.\n\
         The resync took nothing down. If you want that work gone, `weft resync --held drop` drops it, with what every other trigger it takes \
         down holds; to drop only this, run {} first, then `weft resync`. If you want it to run, put the trigger back in the program.",
        GoneHolding::list_words(holding),
        alone.join(" and "),
    )
}

/// Refuse, before a resync takes anything down, when the triggers it brings
/// back (`behind`) could not run on the build: a part they need does not
/// compile, or the machine lacks what a node needs (`refuse_unrunnable`), a
/// connection they use is not picked, or a signal of theirs could not come
/// up on this install ([`refuse_what_cannot_come_up`]). `registered` is the
/// build as its source reads, `runnable` as its worker runs it.
async fn refuse_what_cannot_run(
    state: &DispatcherState,
    id: uuid::Uuid,
    registered: &weft_core::ProjectDefinition,
    runnable: &weft_core::ProjectDefinition,
    behind: &[weft_core::activation::ActivationKey],
    infra: InfraRead,
) -> Result<(), Refused> {
    if behind.is_empty() {
        return Ok(());
    }
    refuse_unrunnable(state, id, runnable, behind, infra).await.map_err(|unrunnable| match unrunnable {
        Unrunnable::Cannot(why) => (StatusCode::UNPROCESSABLE_ENTITY, format!("{why}\n{RESYNC_TOOK_NOTHING_DOWN}")),
        Unrunnable::Lacks(why) => (StatusCode::PRECONDITION_FAILED, format!("{why}\n{RESYNC_TOOK_NOTHING_DOWN}")),
        Unrunnable::Unchecked(failed) => failed,
    })?;
    let runs = what_they_run(state, id, runnable, behind, infra).await?;
    crate::install_picks::require_activation_picks(state, id, registered, &runs).await?;
    refuse_what_cannot_come_up(state, id, behind).await
}

/// Refuse, before a resync takes anything down, when a signal of the
/// triggers it brings back (`keys`, as each is registered now) could not
/// come up again on this install: the listener's kinds say which and why
/// (a provider subscription that needs the provider to call in, on an
/// install the internet cannot reach), and the refusal names each. It
/// checks the signal registered now: the bring-back's setup captures its
/// signal again on the new build, which may change what decides this (a
/// topic, a connection), and that is only known once the triggers are
/// down; the bring-back's own registration refuses it then.
async fn refuse_what_cannot_come_up(state: &DispatcherState, id: uuid::Uuid, keys: &[weft_core::activation::ActivationKey]) -> Result<(), Refused> {
    let internal = |what: &str, e: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, format!("{what}: {e:#}"));
    let signals = state.registrations.signal_list_for_project(id).await.map_err(|e| internal("the triggers' signals", e))?;
    let mut asked = Vec::new();
    // Whose each asked signal is, to name it in a refusal: one trigger of
    // several instances is asked once per instance.
    let mut owners: std::collections::BTreeMap<String, weft_core::instance::InstanceId> = std::collections::BTreeMap::new();
    for signal in signals.into_iter().filter(|s| !s.is_resume) {
        let Some(trigger) = signal.activation_trigger.clone() else { continue };
        let key = weft_core::activation::ActivationKey::new(trigger, weft_core::instance::Owner::from_instance(signal.instance.clone()));
        if !keys.contains(&key) {
            continue;
        }
        let spec = signal.spec().map_err(|e| internal(&format!("the signal of '{}'", signal.node_id), e))?;
        if let Some(instance) = &signal.instance {
            owners.insert(signal.token.clone(), instance.clone());
        }
        asked.push(weft_core::signal::listener_protocol::CheckSignal {
            for_instance: signal.instance.clone().map(|instance| weft_core::instance::InstanceScope { project_id: id, instance }),
            token: signal.token,
            tenant_id: signal.tenant_id,
            node_id: signal.node_id,
            spec,
        });
    }
    if asked.is_empty() {
        return Ok(());
    }
    let refused = state.listener.check(asked).await.map_err(|e| internal("ask the listener whether the triggers can come back", e))?;
    if refused.is_empty() {
        return Ok(());
    }
    Err((StatusCode::PRECONDITION_FAILED, cannot_come_up_refusal(&refused, &owners)))
}

/// What a resync answers when signals of the triggers it would bring back
/// could not come up on this install: each, with whose it is (`owners`,
/// by token, for an instance's), with why, and that nothing was taken
/// down.
fn cannot_come_up_refusal(
    refused: &[weft_core::signal::listener_protocol::CheckRefused],
    owners: &std::collections::BTreeMap<String, weft_core::instance::InstanceId>,
) -> String {
    let each: Vec<String> = refused
        .iter()
        .map(|r| {
            let whose = owners.get(&r.token).map(|instance| format!(" of instance {instance}")).unwrap_or_default();
            format!("'{}'{whose} could not come back on this install: {}", r.node_id, r.why)
        })
        .collect();
    format!("{}\nThe resync took nothing down. Do what the message above says, then run `weft resync` again.", each.join("\n"))
}

/// What a resync refused for a build that cannot run its triggers adds,
/// below the parts that do not compile.
const RESYNC_TOOK_NOTHING_DOWN: &str =
    "The resync took nothing down. Fix that in the source (the message above says how), then run `weft resync` again.";

/// What a resync with nothing behind answers: nothing taken down, and the
/// triggers of the build that are off.
fn nothing_to_resync(take_down: weft_core::take_down::TakeDown, off: Vec<weft_core::activation::OwnerTriggers>) -> ResyncResponse {
    ResyncResponse {
        report: crate::take_down::Taken::default().report(take_down),
        urls: Vec::new(),
        resynced: Vec::new(),
        moved_runs: 0,
        removed: Vec::new(),
        off,
        gone_holding: Vec::new(),
        brought_back: None,
    }
}

/// `POST /projects/{id}/resync/resume`: take the project's resync up
/// again, where it stopped, with the answers and the build it began with,
/// and follow it as [`resync`] does. One still going is followed as it
/// is. Refused when the project holds no resync (it never starts one), and
/// when it stopped because its build cannot run its triggers
/// (`crate::task_kinds::resync::Stopped::build_cannot_run`), naming what
/// does bring them back.
pub(crate) async fn resume_resync(state: &DispatcherState, actor: &Actor, id: uuid::Uuid) -> Result<ResyncAnswer, Refused> {
    actor.may_act_on(state, id).await?;
    refuse_own_resync(actor, id)?;
    crate::maintenance::refuse_while_on(&state.pg_pool).await?;
    let tenant = state
        .projects
        .tenant_for(id)
        .await
        .map_err(|e| crate::api::unavailable_or_internal("read who owns the project", e))?
        .ok_or((StatusCode::NOT_FOUND, "project not found".to_string()))?;
    // One its build cannot run would fail the same way: a resume keeps
    // that build.
    let held = state.projects.resync(id).await.map_err(|e| crate::api::unavailable_or_internal("read the project's resync", e))?;
    if let Some(stopped) = held.as_ref().and_then(|held| held.plan.stopped.as_ref()).filter(|stopped| stopped.build_cannot_run) {
        return Err((
            StatusCode::CONFLICT,
            format!("this resync stopped because its build cannot run the triggers it brings back:\n{}\n{}", stopped.error, crate::task_kinds::resync::BUILD_CANNOT_RUN_NEXT),
        ));
    }
    let Some(task) = state.projects.resume_resync(id, &tenant).await.map_err(|e| crate::api::unwritten_or_internal("take the resync up again", e))? else {
        return Err((
            StatusCode::CONFLICT,
            "this project holds no resync to take up again: it finished, or was given up with `weft cancel-activate`; \
             `weft resync` starts a new one"
                .into(),
        ));
    };
    crate::transition::publish_transition_changed(state, id).await;
    Ok(ResyncAnswer::UnderWay { task, brought_back: None })
}

#[cfg(test)]
mod cannot_come_up_tests {
    /// Each signal that could not come back is named with why, and the
    /// answer says nothing was taken down.
    #[test]
    fn a_resync_that_cannot_bring_a_trigger_back_names_it_and_took_nothing_down() {
        let refused = |token: &str| weft_core::signal::listener_protocol::CheckRefused {
            token: token.into(),
            node_id: "inbox".into(),
            why: "this trigger needs 'slack' to deliver events TO your weft".into(),
        };
        let owners = std::collections::BTreeMap::from([("t2".to_string(), weft_core::instance::InstanceId::new("ada").unwrap())]);
        let said = super::cannot_come_up_refusal(&[refused("t1"), refused("t2")], &owners);
        assert_eq!(
            said,
            "'inbox' could not come back on this install: this trigger needs 'slack' to deliver events TO your weft\n\
             'inbox' of instance ada could not come back on this install: this trigger needs 'slack' to deliver events TO your weft\n\
             The resync took nothing down. Do what the message above says, then run `weft resync` again."
        );
    }
}

#[cfg(test)]
mod removed_tests {
    use super::*;
    use crate::activation_store::{Activation, ActivationLifecycle};
    use weft_core::activation::ActivationKey;
    use weft_core::instance::{InstanceId, InstanceTarget, Owner};
    use weft_core::projects::HeldWork;

    fn row(trigger: &str, owner: Owner, lifecycle: ActivationLifecycle) -> Activation {
        Activation { key: ActivationKey::new(trigger, owner), lifecycle, program: None, source_version: None, driver_task: None, activating: None, cut: None }
    }

    /// A program with the shared triggers `door` and `feed`, with a part
    /// that does not compile when `broken`.
    fn program(broken: bool) -> weft_core::ProjectDefinition {
        let nodes = ["door", "feed"].map(|id| {
            serde_json::json!({
                "id": id, "nodeType": "T", "label": null, "config": {}, "position": { "x": 0, "y": 0 }, "features": { "isTrigger": true },
            })
        });
        let mut project: weft_core::ProjectDefinition =
            serde_json::from_value(serde_json::json!({ "id": uuid::Uuid::nil(), "nodes": nodes, "edges": [] })).unwrap();
        if broken {
            project.broken.push(weft_core::project::Broken { parts: vec!["auth".into()], places: Vec::new(), why: "auth.weft does not compile".into(), hides: true });
        }
        project
    }

    /// The triggers gone from the program are the rows it has no trigger
    /// for, for their owner and within what is asked; none is gone while a
    /// part of it does not compile.
    #[test]
    fn a_trigger_is_gone_when_a_whole_program_has_it_no_more() {
        let ada = Owner::Instance(InstanceId::new("ada").unwrap());
        let rows = [
            row("door", Owner::Shared, ActivationLifecycle::active()),
            row("old", Owner::Shared, ActivationLifecycle::active()),
            row("door", ada.clone(), ActivationLifecycle::active()),
        ];
        let keys = |project: &weft_core::ProjectDefinition, scope: &ActivationScope| -> Vec<ActivationKey> {
            removed_from_program(project, &rows, scope).into_iter().map(|a| a.key.clone()).collect()
        };
        let old = ActivationKey::new("old", Owner::Shared);
        assert_eq!(keys(&program(false), &ActivationScope::shared()), std::slice::from_ref(&old));
        let everything = ActivationScope { instances: InstanceTarget::Everything, ..Default::default() };
        assert_eq!(keys(&program(false), &everything), [old, ActivationKey::new("door", ada)], "'door' is shared now, so ada's copy is gone");
        assert!(keys(&program(false), &ActivationScope { triggers: vec!["feed".into()], ..Default::default() }).is_empty());
        assert!(keys(&program(true), &everything).is_empty(), "it may be inside the part that does not compile");
    }

    /// A gone trigger is taken down while it is on, its door holds what
    /// arrives, it holds work, or its signal still stands; one down with
    /// nothing left is done with.
    #[test]
    fn a_gone_trigger_is_taken_down_until_nothing_of_it_is_left() {
        let old = ActivationKey::new("old", Owner::Shared);
        let none = StillThere { now_unix: 10, ..Default::default() };
        let some = StillThere { held: [(old.clone(), HeldWork { arrivals: 1, paused: 0 })].into(), now_unix: 10, ..Default::default() };
        let entry = StillThere { entries: [old].into(), now_unix: 10, ..Default::default() };
        let refusing = ActivationLifecycle::down(&weft_core::TakeDown { door: weft_core::Door::Refuse, ..weft_core::TakeDown::DEFAULT }, 10);
        assert!(none.to_take_down(&row("old", Owner::Shared, ActivationLifecycle::active())));
        assert!(none.to_take_down(&row("old", Owner::Shared, ActivationLifecycle::holding())));
        assert!(some.to_take_down(&row("old", Owner::Shared, refusing.clone())));
        assert!(entry.to_take_down(&row("old", Owner::Shared, refusing.clone())), "its address is not free yet");
        assert!(!none.to_take_down(&row("old", Owner::Shared, refusing)));
    }

    /// Naming only triggers that are gone names no other, never all of
    /// them; naming one beside others leaves the others.
    #[test]
    fn a_scope_that_names_a_gone_trigger_never_widens() {
        let old = row("old", Owner::Shared, ActivationLifecycle::active());
        let scope = |triggers: &[&str]| ActivationScope { triggers: triggers.iter().map(|t| t.to_string()).collect(), ..Default::default() };
        let program = program(false);
        let left = |scope: &ActivationScope, gone: &[&Activation]| still_there(&program, &[], scope, gone);
        assert_eq!(left(&scope(&["old"]), &[&old]), None);
        assert_eq!(left(&scope(&["old", "door"]), &[&old]), Some(scope(&["door"])));
        assert_eq!(left(&scope(&[]), &[&old]), Some(scope(&[])), "every trigger stays every trigger");
    }

    /// `door` was per instance and is shared now: ada's old one is gone,
    /// and a scope that reaches the shared one still names it, while one
    /// that reaches only ada's names nothing else.
    #[test]
    fn a_trigger_shared_now_is_still_named_beside_its_old_copies() {
        let ada = InstanceId::new("ada").unwrap();
        let old = row("door", Owner::Instance(ada.clone()), ActivationLifecycle::active());
        let program = program(false);
        let door = |instances| ActivationScope { triggers: vec!["door".into()], instances };
        let everything = still_there(&program, std::slice::from_ref(&ada), &door(InstanceTarget::Everything), &[&old]).expect("the shared door is named");
        assert_eq!(everything.resolve(&program, std::slice::from_ref(&ada)).unwrap(), [ActivationKey::new("door", Owner::Shared)]);
        assert_eq!(still_there(&program, &[], &door(InstanceTarget::Named(vec![ada])), &[&old]), None);
    }

    /// The plan holds the program its checks read, even when the request
    /// named no build, so a build landing since refuses the resync.
    #[test]
    fn a_resync_holds_the_build_it_read() {
        let read: weft_core::project::hash::ProgramIdentity =
            serde_json::from_value(serde_json::json!({ "binary_hash": "b", "definition_hash": "d", "implementations": {} })).unwrap();
        let build = build_read(&read, &Default::default());
        assert_eq!((build.binary_hash.as_deref(), build.definition_hash.as_deref(), build.infra_hash), (Some("b"), Some("d"), None));
    }

    /// The refusal names what each gone trigger holds, both ways to drop
    /// it, and that nothing went down.
    #[test]
    fn a_gone_trigger_that_holds_work_names_the_way_through() {
        let ada = Owner::Instance(InstanceId::new("ada").unwrap());
        let said = removed_holds_work(&[
            GoneHolding { trigger: "old".into(), owner: Owner::Shared, held: HeldWork { arrivals: 2, paused: 1 }, dated: 0 },
            GoneHolding { trigger: "inbox".into(), owner: ada, held: HeldWork { arrivals: 0, paused: 1 }, dated: 2 },
        ]);
        assert!(said.contains("'old' (2 arrivals and 1 paused run); 'inbox' of instance 'ada' (1 paused run and 2 dated events)"), "{said}");
        assert!(said.contains("The resync took nothing down.") && said.contains("`weft resync --held drop`"), "{said}");
        assert!(said.contains("`weft deactivate --trigger old --held drop` and `weft deactivate --trigger inbox --instance ada --held drop`"), "{said}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenant::TenantId;

    /// A cancel reaches an activate not started when they share an owner
    /// and a trigger, no trigger named being every one.
    #[test]
    fn a_cancel_reaches_an_activate_sharing_an_owner_and_a_trigger() {
        use weft_core::instance::{InstanceId, InstanceTarget};
        let scope = |triggers: &[&str], instances: InstanceTarget| ActivationScope { triggers: triggers.iter().map(|t| t.to_string()).collect(), instances };
        let ada = || InstanceTarget::Named(vec![InstanceId::new("ada").unwrap()]);
        let bob = || InstanceTarget::Named(vec![InstanceId::new("bob").unwrap()]);
        assert!(reaches(&ActivationScope::shared(), &ActivationScope::shared()));
        assert!(reaches(&ActivationScope::shared(), &scope(&["door"], InstanceTarget::Shared)));
        assert!(reaches(&scope(&["door"], InstanceTarget::Shared), &ActivationScope::shared()));
        assert!(!reaches(&scope(&["door"], InstanceTarget::Shared), &scope(&["feed"], InstanceTarget::Shared)));
        assert!(!reaches(&ActivationScope::shared(), &scope(&[], ada())), "the shared ones are not ada's");
        assert!(reaches(&scope(&[], InstanceTarget::Everything), &scope(&[], ada())));
        assert!(reaches(&scope(&[], InstanceTarget::EveryInstance), &scope(&[], ada())));
        assert!(!reaches(&scope(&[], InstanceTarget::EveryInstance), &ActivationScope::shared()));
        assert!(!reaches(&scope(&[], bob()), &scope(&[], ada())));
        assert!(reaches(&scope(&["inbox"], ada()), &scope(&[], InstanceTarget::Named(vec![InstanceId::new("bob").unwrap(), InstanceId::new("ada").unwrap()]))));
    }

    /// A program may resync another project of its owner, never its own
    /// (it would wait on itself); a person may resync any.
    #[test]
    fn a_program_cannot_resync_its_own_project() {
        let (own, other) = (uuid::Uuid::now_v7(), uuid::Uuid::now_v7());
        let program = Actor::Program { tenant: TenantId::local(), project: own, run: uuid::Uuid::now_v7(), call: uuid::Uuid::now_v7() };
        let (status, why) = refuse_own_resync(&program, own).unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(why.contains("would wait on itself"), "{why}");
        assert!(refuse_own_resync(&program, other).is_ok());
        assert!(refuse_own_resync(&Actor::operator(TenantId::local()), own).is_ok());
    }

    /// A program sends events to its own triggers, never another
    /// project's of the same owner.
    #[test]
    fn a_program_sends_events_to_its_own_triggers_only() {
        let (own, other) = (uuid::Uuid::now_v7(), uuid::Uuid::now_v7());
        let (run, call) = (uuid::Uuid::now_v7(), uuid::Uuid::now_v7());
        let program = Actor::Program { tenant: TenantId::local(), project: own, run, call };
        assert_eq!(sending_run(&program, own).unwrap(), (run, call));
        assert!(sending_run(&program, other).unwrap_err().1.contains("its own triggers only"));
        assert!(sending_run(&Actor::operator(TenantId::local()), own).is_err());
    }
}

// Needs a real Postgres: a module of this name runs under the `db` profile
// (`.config/nextest.toml`).
#[cfg(test)]
mod db_tests {
    use super::*;
    use crate::task_kinds::register_signal::db_tests::{arrives, dispatcher_beside, registered, switched_on, trigger, FakeListener, TENANT};
    use weft_core::primitive::SignalSurface;
    use weft_task_store::db::Pool;

    /// `weft resync --check` refuses what the resync would refuse whatever
    /// the infra (work held by a removed trigger, a connection not picked, a
    /// part that does not compile, something the machine lacks, a signal
    /// that could not come up), and otherwise says what it would do. It
    /// takes nothing down either way.
    #[weft_db_macros::test]
    async fn a_check_refuses_what_the_resync_would_and_touches_nothing(pool: Pool) {
        let listener = FakeListener::on(SignalSurface::Internal);
        let machine = std::sync::Arc::new(weft_platform_traits::FakeMachineNeeds::new());
        let state = DispatcherState { needs: machine.clone(), ..dispatcher_beside(&pool, listener.clone()).await };
        let id = uuid::Uuid::new_v4();
        let actor = Actor::operator(crate::tenant::TenantId(TENANT.into()));
        let check = || async {
            let answer = resync(&state, &actor, id, &ResyncRequest { check: true, ..Default::default() }).await;
            assert_eq!(state.projects.transition(id).await.unwrap().unwrap().as_str(), "none");
            assert!(state.activations.list(id).await.unwrap().iter().all(|a| a.lifecycle.status == crate::activation_store::ProjectStatus::Active));
            answer
        };
        registered(&state, id, vec![trigger("door", &["account"])]).await;
        switched_on(&state, id, "door", "door-tok", None).await;
        switched_on(&state, id, "old", "old-tok", None).await;

        arrives(&pool, "old-tok").await;
        let (status, why) = check().await.unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(why.contains("'old' (1 arrival)"), "{why}");
        pool.execute("DELETE FROM parked_fire WHERE token = 'old-tok'", &[]).await.unwrap();

        let (status, why) = check().await.unwrap_err();
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(why.contains("door") && why.contains("weft connect"), "the connection nobody picked: {why}");

        let broken = serde_json::from_value(serde_json::json!({
            "id": id, "nodes": [trigger("door", &[])], "edges": [], "groups": [],
            "broken": [{ "parts": ["door"], "why": "src/main.weft:1:1 the door is broken", "hides": false }],
        }))
        .unwrap();
        state
            .projects
            .register_with_hashes(broken, "db-rig", "", TENANT, Some("bin-A"), Some("def-2"), None, None, Some(&Default::default()), None, None, None)
            .await
            .unwrap();
        let (status, why) = check().await.unwrap_err();
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(why.contains("the door is broken"), "{why}");

        machine.lacks("ffmpeg");
        let ffmpeg = weft_core::needs::Need {
            name: "ffmpeg".into(),
            stage: weft_core::needs::NeedStage::Run,
            check: vec!["ffmpeg".into()],
            install: Default::default(),
            how: None,
            recipe: None,
        };
        let needing = crate::project_store::ProgramCode { node_needs: [("T".to_string(), vec![ffmpeg])].into(), ..Default::default() };
        let whole = serde_json::from_value(serde_json::json!({ "id": id, "nodes": [trigger("door", &[])], "edges": [], "groups": [] })).unwrap();
        state
            .projects
            .register_with_hashes(whole, "db-rig", "", TENANT, Some("bin-A"), Some("def-3"), None, None, Some(&needing), None, None, None)
            .await
            .unwrap();
        let (status, why) = check().await.unwrap_err();
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert!(why.contains("(node 'door') needs ffmpeg"), "{why}");
        machine.has("ffmpeg");

        *listener.cannot_come_up.lock().unwrap() = Some("nothing outside can reach this weft".into());
        let (status, why) = check().await.unwrap_err();
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert!(why.contains("'door' could not come back on this install: nothing outside can reach this weft"), "{why}");
        *listener.cannot_come_up.lock().unwrap() = None;

        let ResyncAnswer::Checked(checked) = check().await.unwrap() else { panic!("only asked to check") };
        let shared = |trigger: &str| vec![weft_core::activation::OwnerTriggers { owner: weft_core::instance::Owner::Shared, triggers: vec![trigger.into()] }];
        assert_eq!(checked, ResyncChecked { behind: shared("door"), removed: shared("old") });
    }
}
