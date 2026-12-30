//! `weft resync`. Builds, then brings every trigger that is on and behind
//! the build onto it: each taken down as `--door`, `--held` and
//! `--running` say (`weft_core::take_down`), its paused runs moved onto the
//! new build when what is held is kept, and back on once the old version
//! is done. Plain, it is the program's own triggers; `--instance <id>`
//! (repeatable) names instances', `--all-instances` every instance's,
//! `--all` the program's own and every instance's, and `--trigger`
//! narrows any of them. The triggers are set up on the new build once
//! before anything goes down, so a setup that fails takes nothing down;
//! `--setup after` leaves that to when they come back on. A trigger the
//! build no longer has goes down for good, and refuses the resync while it
//! holds work `--held drop` was not given for. The resync runs apart from the request that asked
//! for it, followed in short looks until it ends
//! (`super::follow::follow_task`). A trigger that is off is never turned on: the answer names it
//! with the `weft activate` that would. The one exception is what the
//! install's maintenance took down and could not bring back (the project
//! did not build on the new weft): that comes back on this build, and the
//! answer says what came back.
//!
//! `weft resync --check` builds the same way, then only asks whether the
//! resync would be refused ([`check`]): nothing is taken down or set up. It
//! leaves out what depends on the infra, so a deploy can run it before
//! `weft infra upgrade`.
//!
//! `weft resync --resume` takes up again a resync that stopped with
//! triggers down, where it stopped, with the answers and the build it
//! began with ([`resume`]): it builds nothing and never starts a new one.

use super::Ctx;
use crate::progress::{ActionVerb, SaidLast};
use weft_core::deactivation::{ResyncAnswer, ResyncChecked, ResyncGoing, ResyncResponse, SetupOrder};
use weft_core::TakeDownChoice;

pub async fn run(ctx: Ctx, scope: weft_core::activation::ActivationScope, choice: TakeDownChoice, setup: SetupOrder) -> anyhow::Result<()> {
    let ctx_inner = ctx.clone();
    ctx.with_progress(ActionVerb::Resync, |progress| async move {
        run_inner(&ctx_inner, &progress, scope, choice, setup).await
    })
    .await
}

/// `weft resync --resume`: `POST /projects/{id}/resync/resume`, followed
/// to its end like a resync.
pub async fn resume(ctx: Ctx) -> anyhow::Result<()> {
    let ctx_inner = ctx.clone();
    ctx.with_progress(ActionVerb::Resync, |progress| async move {
        let id = super::resolve_project_id(&ctx_inner, None)?;
        let client = ctx_inner.client()?;
        let path = format!("/projects/{id}/resync/resume");
        progress.trigger_register_start();
        progress.dispatcher_call_start(&path);
        let answer = answer_of(&client, &progress, &id, client.post_json(&path, &serde_json::json!({})).await?).await?;
        progress.dispatcher_call_done(serde_json::to_value(&answer)?);
        progress.trigger_register_done();
        report(&ctx_inner, &progress, &answer, &format!("took the resync of {id} up again"));
        Ok(())
    })
    .await
}

/// What a resync request came to, followed to its end when it is under
/// way.
async fn answer_of(
    client: &crate::client::DispatcherClient,
    progress: &crate::progress::Progress,
    project_id: &str,
    answer: serde_json::Value,
) -> anyhow::Result<ResyncResponse> {
    match crate::client::read_answer(answer, "the resync's answer")? {
        ResyncAnswer::Done(done) => Ok(done),
        ResyncAnswer::Checked(_) => anyhow::bail!("the install only checked this resync, which it was not asked to: nothing was resynced"),
        ResyncAnswer::UnderWay { task, brought_back } => {
            // Where it is, with how long it has been followed, said each
            // time it changes and again every so often while it does not
            // (the triggers coming back can take minutes): on the progress
            // channel, so a CI log shows it line by line and `--json` gets
            // it as events. It starts as naming none, said at the start, so
            // a first look that names none waits a beat: the drain-wait line
            // already said what the resync waits for, and an empty list
            // never means nothing is left (a run not on record yet is
            // waited for unnamed).
            let following = std::time::Instant::now();
            // A change is what it waits for: the setup it tries, the runs, or the activation
            // it drives and its step (never the clock that answer was read
            // at, which moves on every look).
            let changed = |going: &ResyncGoing| {
                (going.progress.clone(), going.turning_on.as_ref().map(|on| (on.since_unix, on.waiting.clone())))
            };
            let mut said = SaidLast::announced(changed(&ResyncGoing::default()), std::time::Duration::ZERO);
            let going = async |where_it_is: Option<serde_json::Value>| {
                let now: ResyncGoing = match where_it_is {
                    Some(where_it_is) => crate::client::read_answer(where_it_is, "where the resync is")?,
                    // A task that has said nothing yet names no run.
                    None => ResyncGoing::default(),
                };
                let elapsed = following.elapsed();
                if said.hear(changed(&now), elapsed).is_some() {
                    progress.resync_waits_for(&now, elapsed);
                }
                Ok(())
            };
            let followed: ResyncResponse =
                crate::client::read_answer(super::follow::follow_task(client, progress, project_id, task, going).await?, "the resync's answer")?;
            Ok(ResyncResponse { brought_back, ..followed })
        }
    }
}

async fn run_inner(
    ctx: &Ctx,
    progress: &crate::progress::Progress,
    scope: weft_core::activation::ActivationScope,
    choice: TakeDownChoice,
    setup: SetupOrder,
) -> anyhow::Result<()> {
    // Read before anything is built: a contradiction is refused now, not
    // after a build that took a minute.
    let take_down = choice.resolve().map_err(|why| anyhow::anyhow!("{why}"))?;
    let handle = super::ensure::ensure_registered(ctx, progress, weft_core::builds::NodeSet::Full).await?;
    let path = format!("/projects/{}/resync", handle.id);
    let body = weft_core::deactivation::ResyncRequest { build: handle.built.named(), choice, scope, setup, check: false };
    progress.drain_wait(take_down.running, crate::progress::DrainOn::Resync(setup));
    progress.trigger_register_start();
    progress.dispatcher_call_start(&path);
    // It answers at once, but first brings back what a maintenance left
    // down of the project, when it left something, however long that is.
    let asked = handle.client.waiting_on_its_work().post_json(&path, &serde_json::to_value(&body)?).await?;
    let answer = answer_of(&handle.client, progress, &handle.id, asked).await?;
    progress.dispatcher_call_done(serde_json::to_value(&answer)?);
    progress.trigger_register_done();
    handle.warn_broken(progress);
    report(ctx, progress, &answer, &format!("{} ({})", handle.name, handle.id));
    Ok(())
}

/// `weft resync --check`: build and register like a resync, then ask
/// whether it would be refused, with the same scope and answers.
pub async fn check(ctx: Ctx, scope: weft_core::activation::ActivationScope, choice: TakeDownChoice) -> anyhow::Result<()> {
    let ctx_inner = ctx.clone();
    ctx.with_progress(ActionVerb::Resync, |progress| async move {
        choice.resolve().map_err(|why| anyhow::anyhow!("{why}"))?;
        let handle = super::ensure::ensure_registered(&ctx_inner, &progress, weft_core::builds::NodeSet::Full).await?;
        let path = format!("/projects/{}/resync", handle.id);
        let body = weft_core::deactivation::ResyncRequest { build: handle.built.named(), choice, scope, setup: SetupOrder::default(), check: true };
        progress.dispatcher_call_start(&path);
        let answer = handle.client.post_json(&path, &serde_json::to_value(&body)?).await?;
        let ResyncAnswer::Checked(checked) = crate::client::read_answer(answer, "the check's answer")? else {
            anyhow::bail!("the install answered the check with something else than a check");
        };
        progress.dispatcher_call_done(serde_json::to_value(&checked)?);
        handle.warn_broken(&progress);
        progress.complete(&format!("{} ({}): {}", handle.name, handle.id, checked_words(&checked)));
        Ok(())
    })
    .await
}

/// What a check found, as a person reads it, with the one thing it did:
/// the build it made is the registered one.
fn checked_words(checked: &ResyncChecked) -> String {
    use weft_core::activation::OwnerTriggers;
    let would: Vec<String> = [("bring onto it", &checked.behind), ("take down for good, the program having them no more,", &checked.removed)]
        .into_iter()
        .filter(|(_, triggers)| !triggers.is_empty())
        .map(|(what, triggers)| format!("{what} {}", OwnerTriggers::list_words(triggers)))
        .collect();
    let found = match would.is_empty() {
        true => "no trigger that is on is behind it".into(),
        false => format!("a resync would {}", would.join(", and ")),
    };
    format!("checked: this build is the registered one now, and no trigger and no infra was touched; {found}")
}

/// What a resync did, as a person reads it ([`summary`], `subject` naming
/// the project), and the triggers it left off with the command that turns
/// each on.
fn report(ctx: &Ctx, progress: &crate::progress::Progress, answer: &ResyncResponse, subject: &str) {
    if let Some(back) = &answer.brought_back {
        let (did, failed) = super::maintenance::lifted_lines(back);
        if !did.is_empty() {
            progress.warn(&format!("brought back what the install's update took down: {}", did.join("; ")));
        }
        for why in &failed {
            progress.warn(&format!("still down after the install's update: {why}"));
        }
    }
    for line in off_lines(&answer.off, ctx.on()) {
        progress.warn(&line);
    }
    if let Some(note) = super::activate::gone_holding_note(&answer.gone_holding, ctx.on()) {
        progress.warn(&note);
    }
    progress.complete(&format!("{subject}: {}", summary(answer)));
}

/// How many triggers it brought onto the build and whose, how they went
/// down for it, the paused runs it moved, and the triggers it took down
/// for good because the build no longer has them.
fn summary(answer: &ResyncResponse) -> String {
    use weft_core::activation::OwnerTriggers;
    let count = |owned: &[OwnerTriggers]| match owned.iter().map(|owned| owned.triggers.len()).sum::<usize>() {
        1 => "1 trigger".to_string(),
        n => format!("{n} triggers"),
    };
    let removed = (!answer.removed.is_empty())
        .then(|| format!("took down for good {} the program no longer has: {}", count(&answer.removed), OwnerTriggers::list_words(&answer.removed)));
    if answer.report.triggers.is_empty() {
        return match removed {
            // What the ones gone held and ran is the whole report's.
            Some(removed) => format!("no trigger that is on is behind this build; {removed}; {}", answer.report.work_words()),
            None => "no trigger that is on is behind this build; nothing to resync".into(),
        };
    }
    let whom: Vec<String> = answer.resynced.iter().map(weft_core::deactivation::whose_triggers).collect();
    format!(
        "resynced {} ({}); {}{}{}",
        count(&answer.report.triggers),
        whom.join(", "),
        answer.report.describe(),
        moved_words(answer.moved_runs),
        removed.map(|removed| format!("; {removed}")).unwrap_or_default()
    )
}

/// "; 2 paused runs moved onto the new build", or nothing.
fn moved_words(moved: u64) -> String {
    match moved {
        0 => String::new(),
        1 => "; 1 paused run moved onto the new build".into(),
        n => format!("; {n} paused runs moved onto the new build"),
    }
}

/// One line per owner whose named triggers are off: a resync turns none
/// on, and this says which command does.
fn off_lines(off: &[weft_core::activation::OwnerTriggers], on: Option<&str>) -> Vec<String> {
    off.iter()
        .map(|owned| {
            format!(
                "{} {} off, and a resync turns nothing on: `{}` does",
                owned.words(),
                if owned.triggers.len() == 1 { "is" } else { "are" },
                super::weft_on(on, &format!("activate{}", owned.flags()))
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use weft_core::activation::OwnerTriggers;
    use weft_core::instance::{InstanceId, Owner};

    /// The summary counts the triggers it brought onto the build and names
    /// the ones it took down because the program no longer has them; one
    /// that found nothing to do says so.
    #[test]
    fn a_resync_says_how_many_triggers_it_brought_over_and_which_are_gone() {
        let shared = |triggers: &[&str]| vec![OwnerTriggers { owner: Owner::Shared, triggers: triggers.iter().map(|t| t.to_string()).collect() }];
        let answer = |on: &[&str], gone: &[&str]| weft_core::deactivation::ResyncResponse {
            report: weft_core::deactivation::TakeDownReport {
                take_down: weft_core::TakeDown::DEFAULT,
                triggers: if on.is_empty() { Vec::new() } else { shared(on) },
                held: Default::default(),
                runs: 0,
                gone: Vec::new(),
            },
            urls: Vec::new(),
            resynced: if on.is_empty() { Vec::new() } else { vec![Owner::Shared] },
            moved_runs: 0,
            removed: if gone.is_empty() { Vec::new() } else { shared(gone) },
            off: Vec::new(),
            gone_holding: Vec::new(),
            brought_back: None,
        };
        let both = super::summary(&answer(&["door", "feed"], &["old"]));
        assert!(both.starts_with("resynced 2 triggers (the program's triggers); took down 'door', 'feed': "), "{both}");
        assert!(both.ends_with("; took down for good 1 trigger the program no longer has: 'old'"), "{both}");
        assert_eq!(
            super::summary(&answer(&[], &["old"])),
            "no trigger that is on is behind this build; took down for good 1 trigger the program no longer has: 'old'; nothing held; no run going"
        );
        assert_eq!(super::summary(&answer(&[], &[])), "no trigger that is on is behind this build; nothing to resync");
    }

    /// A check says what the resync would do, that it touched no trigger and
    /// no infra, and that its build is registered.
    #[test]
    fn a_check_says_what_the_resync_would_do() {
        let shared = |trigger: &str| vec![OwnerTriggers { owner: Owner::Shared, triggers: vec![trigger.into()] }];
        let checked = weft_core::deactivation::ResyncChecked { behind: shared("door"), removed: shared("old") };
        assert_eq!(
            super::checked_words(&checked),
            "checked: this build is the registered one now, and no trigger and no infra was touched; a resync would bring onto it 'door', \
             and take down for good, the program having them no more, 'old'"
        );
        assert!(super::checked_words(&Default::default()).ends_with("; no trigger that is on is behind it"));
    }

    /// A trigger left off is named with the activate that turns it on, for
    /// its own owner.
    #[test]
    fn a_trigger_left_off_names_the_activate_that_turns_it_on() {
        let off = [
            OwnerTriggers { owner: Owner::Shared, triggers: vec!["door".into()] },
            OwnerTriggers { owner: Owner::Instance(InstanceId::new("ada").unwrap()), triggers: vec!["inbox".into(), "feed".into()] },
        ];
        let lines = super::off_lines(&off, None);
        assert_eq!(lines[0], "'door' is off, and a resync turns nothing on: `weft activate --trigger door` does");
        assert!(lines[1].contains("`weft activate --trigger inbox --trigger feed --instance ada`") && lines[1].contains(" are off"), "{}", lines[1]);
        assert_eq!(super::moved_words(0), "");
        assert_eq!(super::moved_words(2), "; 2 paused runs moved onto the new build");
    }
}
