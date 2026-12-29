//! What a database reset does about the things weft started for projects.
//!
//! Wiping an install's database (`weft-runtime database-history
//! --wipe-older`) forgets every project, and with them the only record of
//! what weft started for them on the platform: their workers, and their
//! infra nodes' machines and disks. Those keep running, and keep being
//! billed, known to nobody. So before anything is wiped, the reset lists
//! them from the platform itself (what carries this install's label, the
//! same listings a project's removal and the supervisor's sweep use),
//! says which hold data, and takes a decision: remove them, or keep them.
//! Kept, an infra node's machines and disks are marked on the platform
//! itself ([`InfraHost::keep`]), the one record that outlives the wipe:
//! nothing of weft deletes them afterwards, and a later reset lists them
//! as kept, each with the command that deletes it, and leaves them alone.
//! With nobody to ask and no decision given, it only lists: it prints
//! what is there (or that nothing is) with a short code of exactly that
//! list, and stops, wiping nothing. A decision given beforehand carries
//! the code of the list its giver read, and counts only while what is
//! there is still that list, so nothing a person never saw is removed. A
//! listing or a removal that fails stops it the same way, and so does
//! anything of this install's the platform cannot place. The install's
//! roles are still up while a reset runs, so it looks once more right
//! before the wipe and stops if what is there is not what was decided on.

use std::collections::BTreeMap;
use std::future::Future;

use anyhow::Context as _;
use uuid::Uuid;
use weft_core::infra::NodeRef;
use weft_platform_traits::{HeldWorkers, Holding, InfraHost, Runner};

/// What to do with what weft started for the projects a reset forgets.
// SYNC: list / remove / keep and the code <-> crates/weft-runtime/src/main.rs (Command::DatabaseHistory: --leftovers, --seen),
//       crates/weft-runtime/src/schema.rs (on_cloud),
//       .github/workflows/install-gcp.yml (inputs.reset_leftovers and its options, inputs.reset_code),
//       scripts/database-history-job.sh (its leftovers and code arguments, its messages),
//       scripts/database-history-job.test.sh, docs/src/running/cloud.md
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Leftovers {
    /// Remove every one, the disks and the data on them included.
    Remove,
    /// Leave every one running, the infra nodes' machines and disks
    /// marked as kept.
    Keep,
}

/// What weft started for one project that the platform still holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Started {
    pub project: Uuid,
    /// What runs its workers.
    pub workers: Vec<HeldWorkers>,
    /// Each copy of its infra nodes the host holds anything for, with
    /// what it holds.
    pub copies: Vec<(NodeRef, Vec<Holding>)>,
    /// The same, for the copies a person kept at an earlier reset: a
    /// reset shows them and leaves them alone.
    pub kept: Vec<(NodeRef, Vec<Holding>)>,
}

impl Started {
    /// Whether anything here still waits for a decision.
    fn undecided(&self) -> bool {
        !self.workers.is_empty() || !self.copies.is_empty()
    }
}

fn undecided(found: &[Started]) -> bool {
    found.iter().any(Started::undecided)
}

/// Everything weft started for projects that this install's platform
/// still holds, project by project, from the platform's own listings.
/// Something of this install's that the platform cannot read as part of
/// a copy fails it by name: what it is cannot be said, so neither can
/// whether a wipe would leave it running.
pub async fn started(runner: &dyn Runner, host: &dyn InfraHost) -> anyhow::Result<Vec<Started>> {
    let mut by_project: BTreeMap<Uuid, Started> = BTreeMap::new();
    for held in runner.held_workers().await.context("list what runs the projects' workers")? {
        of(&mut by_project, held.project).workers.push(held);
    }
    let held = host.copies().await.context("list the copies of the projects' infra nodes")?;
    if !held.unread.is_empty() {
        let unread: Vec<String> = held.unread.iter().map(|u| format!("{} {}: {}", u.kind, u.name, u.why)).collect();
        anyhow::bail!(
            "the platform holds things marked as this install's that cannot be read as part of any infra node, so \
             whether a wipe would leave them running is not known. Look at each one: if it is a disk whose data you \
             may need, take a snapshot of it first, then delete it or put back what names its copy, and run this \
             again:\n{}",
            unread.join("\n")
        );
    }
    for (copy, kept) in held.copies.into_iter().map(|c| (c, false)).chain(held.kept.into_iter().map(|c| (c, true))) {
        let mut held = host.holdings(&copy).await.with_context(|| format!("list what the copy {} of infra node '{}' holds", copy.copy_id, copy.node))?;
        held.sort_by(|a, b| (a.kind, &a.name).cmp(&(b.kind, &b.name)));
        let s = of(&mut by_project, copy.project);
        let among = if kept { &mut s.kept } else { &mut s.copies };
        among.push((copy, held));
    }
    let mut found: Vec<Started> = by_project.into_values().collect();
    for s in &mut found {
        s.workers.sort_by(|a, b| a.name.cmp(&b.name));
        s.copies.sort_by(|a, b| a.0.copy_id.cmp(&b.0.copy_id));
        s.kept.sort_by(|a, b| a.0.copy_id.cmp(&b.0.copy_id));
    }
    Ok(found)
}

fn of(by_project: &mut BTreeMap<Uuid, Started>, project: Uuid) -> &mut Started {
    by_project.entry(project).or_insert_with(|| Started { project, workers: Vec::new(), copies: Vec::new(), kept: Vec::new() })
}

/// One line per thing `copy` holds, each naming its project and node.
/// `by_hand` ends each with the command that deletes it, after `mark`.
fn lines_of(lines: &mut Vec<String>, project: Uuid, copy: &NodeRef, held: &[Holding], by_hand: Option<&str>) {
    let of = format!("project {project}: infra node '{}' (copy {})", copy.node, copy.copy_id);
    if held.is_empty() {
        lines.push(format!("{of}: nothing the platform names"));
    }
    for h in held {
        let data = if h.holds_data { "   HOLDS DATA" } else { "" };
        let by_hand = by_hand.map(|mark| format!("   {mark}delete with: {}", h.delete_by_hand)).unwrap_or_default();
        lines.push(format!("{of}: {} {}{data}{by_hand}", h.kind, h.name));
    }
}

/// `started` as a person reads it: one line per thing, each naming its
/// project (and its infra node), the ones that hold data marked, and the
/// ones kept at an earlier reset marked with the command that deletes
/// each. Every line stands on its own, so a log that shows them in
/// another order still says whose each thing is.
pub fn describe(started: &[Started]) -> String {
    let mut lines = Vec::new();
    for s in started {
        for w in &s.workers {
            lines.push(format!("project {}: workers {}", s.project, w.name));
        }
        for (copy, held) in &s.copies {
            lines_of(&mut lines, s.project, copy, held, None);
        }
        for (copy, held) in &s.kept {
            lines_of(&mut lines, s.project, copy, held, Some("KEPT at an earlier reset, "));
        }
    }
    lines.join("\n")
}

/// Everything in `left`, one line per thing, each ending with the command
/// a person deletes it with: what a reset that kept things says last.
fn by_hand(left: &[Started]) -> String {
    let mut lines = Vec::new();
    for s in left {
        for w in &s.workers {
            lines.push(format!("project {}: workers {}   delete with: {}", s.project, w.name, w.delete_by_hand));
        }
        for (copy, held) in s.copies.iter().chain(&s.kept) {
            lines_of(&mut lines, s.project, copy, held, Some(""));
        }
    }
    lines.join("\n")
}

/// What the platform must hold for the projects once `chosen` is carried
/// out on `found`: what was kept before stays whatever is chosen, and a
/// keep moves every copy among the kept.
fn left(found: &[Started], chosen: Leftovers) -> Vec<Started> {
    found
        .iter()
        .map(|s| {
            let mut s = s.clone();
            match chosen {
                Leftovers::Remove => s.workers.clear(),
                Leftovers::Keep => s.kept.extend(s.copies.iter().cloned()),
            }
            s.copies.clear();
            s.kept.sort_by(|a, b| a.0.copy_id.cmp(&b.0.copy_id));
            s
        })
        .filter(|s| s.undecided() || !s.kept.is_empty())
        .collect()
}

/// The short code of exactly `started`: what a person who read that list
/// gives back with their decision, so the decision counts for that list
/// and no other. The empty list has one too.
pub fn code_of(started: &[Started]) -> String {
    use sha2::{Digest as _, Sha256};
    hex::encode(&Sha256::digest(describe(started).as_bytes())[..4])
}

/// Whoever runs the reset: told what is found, and asked what to do.
pub trait Console {
    fn say(&self, text: &str);
    /// What a person answers to `question`; `None` when there is nobody
    /// to ask (no terminal).
    fn ask(&self, question: &str) -> anyhow::Result<Option<String>>;
}

/// The terminal the command runs on, when it runs on one.
pub struct Terminal;

impl Console for Terminal {
    fn say(&self, text: &str) {
        println!("{text}");
    }

    fn ask(&self, question: &str) -> anyhow::Result<Option<String>> {
        use std::io::{IsTerminal as _, Write as _};
        if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
            return Ok(None);
        }
        print!("{question} ");
        std::io::stdout().flush()?;
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).context("read the answer")?;
        Ok(Some(line.trim().to_string()))
    }
}

/// How a reset left what weft had started for the projects. Each carries
/// what the platform holds for them once it is carried out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    /// Nothing waited for a decision: the platform held nothing, or only
    /// what an earlier reset kept.
    Nothing(Vec<Started>),
    Removed(Vec<Started>),
    Kept(Vec<Started>),
}

impl Settled {
    fn left(&self) -> &[Started] {
        match self {
            Settled::Nothing(left) | Settled::Removed(left) | Settled::Kept(left) => left,
        }
    }
}

const QUESTION: &str = "Type `remove` to remove all of them, `keep` to leave them running, or anything else to stop:";
const QUESTION_NOTHING: &str = "Type `wipe` to wipe the database, or anything else to stop:";

/// Exactly what to enter next to go on from the list `found`, whose code
/// is `code`.
fn next(found: &[Started], code: &str) -> String {
    let stands = "The code stands for exactly the list above: if what is there changes before you run it, the reset \
                  stops again and shows the new list.";
    if !undecided(found) {
        return format!(
            "To wipe the database, run this again with `--leftovers remove --seen {code}`. On a cloud install: run \
             the install workflow again with reset_database on, reset_leftovers set to remove and reset_code set to \
             {code}. {stands}"
        );
    }
    let but_kept = if found.iter().any(|s| !s.kept.is_empty()) { " but what is marked KEPT" } else { "" };
    format!(
        "To go on, run this again with `--leftovers remove --seen {code}` to remove everything listed above{but_kept}, \
         or `--leftovers keep --seen {code}` to leave it running (the machines and disks of infra nodes are marked as \
         kept, and weft never deletes them afterwards). On a cloud install: run the install workflow again with \
         reset_database on, reset_leftovers set to remove or keep, and reset_code set to {code}. {stands}"
    )
}

/// Take the decision about what weft started for the projects, and carry
/// it out, before anything is wiped. An error means nothing may be wiped.
/// `chosen` is a decision given beforehand, with `seen`, the code of the
/// list its giver read.
async fn settle(
    runner: &dyn Runner,
    host: &dyn InfraHost,
    chosen: Option<Leftovers>,
    seen: Option<&str>,
    console: &dyn Console,
) -> anyhow::Result<Settled> {
    let found = started(runner, host).await.context("could not list what weft started for your projects, so whether anything would be left running is not known")?;
    let code = code_of(&found);
    let undecided = undecided(&found);
    let kept_before = found.iter().any(|s| !s.kept.is_empty());
    let about_kept = "What is marked KEPT was kept at an earlier reset. A reset leaves it alone, with what the platform \
                      keeps for its project, and weft never deletes it: each of those lines ends with the command that does.";
    if !undecided && !kept_before {
        console.say("weft started nothing for your projects that the platform still holds.");
    } else if !undecided {
        console.say("weft started nothing for your projects that the platform still holds, but for these:");
        console.say(&describe(&found));
        console.say(about_kept);
    } else {
        console.say(
            "weft started these for your projects, and they are still there. Wiping the database forgets the projects, \
             so nothing of weft would know them afterwards:",
        );
        console.say(&describe(&found));
        console.say(
            "Removing them deletes the data on everything marked HOLDS DATA, and what the platform keeps for each of \
             these projects (on Google Cloud, the account its workers ran as).",
        );
        if kept_before {
            console.say(about_kept);
        }
    }
    let chosen = match (chosen, seen) {
        // Decided beforehand, on a list read earlier: it counts only for
        // that list.
        (Some(chosen), Some(seen)) if seen == code => Some(chosen),
        (Some(_), Some(seen)) => anyhow::bail!(
            "the code {seen} is not the code of what is there now, so nothing was removed: something was started or \
             removed since the list you read. Read the list above. {}",
            next(&found, &code)
        ),
        (Some(_), None) => anyhow::bail!("a decision needs the code of the list it was taken on, and none was given. {}", next(&found, &code)),
        // A person here reads the list above and answers on it.
        (None, _) => {
            let question = if undecided { QUESTION } else { QUESTION_NOTHING };
            match console.ask(question)?.as_deref() {
                // Listing only: nothing is ever wiped without a decision.
                None => anyhow::bail!("this only lists, and nobody is here to decide. {}", next(&found, &code)),
                Some("wipe") if !undecided => None,
                Some("remove") if undecided => Some(Leftovers::Remove),
                Some("keep") if undecided => Some(Leftovers::Keep),
                Some(_) => anyhow::bail!("stopped, as you asked"),
            }
        }
    };
    if !undecided {
        return Ok(Settled::Nothing(found));
    }
    match chosen.expect("a list that holds something is settled by a decision") {
        Leftovers::Keep => {
            keep(host, &found).await?;
            Ok(Settled::Kept(left(&found, Leftovers::Keep)))
        }
        Leftovers::Remove => {
            console.say("Removing everything listed above.");
            remove(runner, host, &found).await?;
            // Said before the wipe, so a wipe that fails still leaves it
            // on record.
            console.say("Everything listed above was removed.");
            Ok(Settled::Removed(left(&found, Leftovers::Remove)))
        }
    }
}

/// Mark every copy in `found` as kept, on the platform itself: the wipe
/// forgets their projects, and the supervisor deletes what the host holds
/// for a project nobody knows unless it carries that mark. Every copy is
/// tried, so the error names all that is not marked.
async fn keep(host: &dyn InfraHost, found: &[Started]) -> anyhow::Result<()> {
    let mut unmarked = Vec::new();
    for s in found {
        for (copy, _) in &s.copies {
            if let Err(e) = host.keep(copy).await {
                unmarked.push(format!("project {}: the copy {} of infra node '{}': {e:#}", s.project, copy.copy_id, copy.node));
            }
        }
    }
    anyhow::ensure!(
        unmarked.is_empty(),
        "some infra nodes could not be marked as kept, and unmarked they would be deleted once the database no longer \
         knows their projects (what is not named here is marked, and shows as KEPT from now on). Run this again once \
         what stopped it is fixed; it lists what is there, with its new code:\n{}",
        unmarked.join("\n")
    );
    Ok(())
}

/// Remove everything in `found` but what an earlier reset kept, and
/// nothing else: a copy that holds something `found` does not name is
/// left whole. Every project is tried, so the error names all that is
/// left.
async fn remove(runner: &dyn Runner, host: &dyn InfraHost, found: &[Started]) -> anyhow::Result<()> {
    let mut left = Vec::new();
    for s in found.iter().filter(|s| s.undecided()) {
        // What the platform keeps for a project stays while a kept copy
        // of it is there: on Google Cloud its machines run as that account.
        let retire = s.kept.is_empty();
        // What the platform keeps for the project goes first: no listing
        // shows it, so were it left for last and failed, the next reset
        // would find nothing of the project and never try again. Failed
        // here, everything of the project is still there to be listed.
        if retire {
            if let Err(e) = runner.retire(s.project).await {
                left.push(format!("project {}: what the platform keeps for it, so nothing of it was removed: {e:#}", s.project));
                continue;
            }
        }
        let mut gone = true;
        for (copy, listed) in &s.copies {
            if let Err(e) = host.terminate_listed(copy, listed).await {
                gone = false;
                left.push(format!("project {}: the copy {} of infra node '{}': {e:#}", s.project, copy.copy_id, copy.node));
            }
        }
        if let Err(e) = runner.kill_workers(s.project).await {
            gone = false;
            left.push(format!("project {}: its workers: {e:#}", s.project));
        }
        // Once more: a dispatcher still up may have made what the
        // platform keeps for the project again while its workers were
        // still there, and nothing would list it afterwards.
        if gone && retire {
            if let Err(e) = runner.retire(s.project).await {
                left.push(format!(
                    "project {}: everything it ran is gone, but what the platform keeps for it could not be removed, and no \
                     later reset will list it, so remove it by hand: {e:#}",
                    s.project
                ));
            }
        }
    }
    anyhow::ensure!(
        left.is_empty(),
        "some of what weft started for your projects could not be removed (what is not named here is gone). Run this \
         again once what stopped it is fixed; it lists what is left, with its new code:\n{}",
        left.join("\n")
    );
    Ok(())
}

/// The last look, right before the wipe: the install's roles are still
/// up, so a trigger may have started a worker (or an apply a machine)
/// since the list the decision was carried out on. Anything but what that
/// decision leaves stops the reset.
async fn nothing_changed(runner: &dyn Runner, host: &dyn InfraHost, settled: &Settled) -> anyhow::Result<()> {
    let now = started(runner, host).await.context("could not list what weft started for your projects once more, right before the wipe")?;
    if now == settled.left() {
        return Ok(());
    }
    let there = if now.is_empty() { "nothing".to_string() } else { describe(&now) };
    let again = next(&now, &code_of(&now));
    match settled {
        Settled::Nothing(_) => anyhow::bail!(
            "what weft started for your projects changed while the reset ran (the install's roles are still up). It \
             is now:\n{there}\n{again}"
        ),
        Settled::Removed(_) => anyhow::bail!(
            "everything listed above was removed, and this is there now: a project started something while the reset \
             ran (the install's roles are still up), or the platform has not finished removing them:\n{there}\n{again}"
        ),
        Settled::Kept(_) => anyhow::bail!(
            "the infra nodes listed above are marked as kept, and what weft started for your projects changed since \
             that list (the install's roles are still up). It is now:\n{there}\n{again}"
        ),
    }
}

/// A reset: settle what weft started for the projects, look again, then
/// `wipe`. `wipe` runs only once the decision is taken and carried out
/// and the last look agrees with it, so a listing or a removal that
/// fails, a decision nobody gave or given on another list, a copy that
/// could not be marked as kept and something started meanwhile all leave
/// the database as it was.
pub async fn reset<W, F>(
    runner: &dyn Runner,
    host: &dyn InfraHost,
    chosen: Option<Leftovers>,
    seen: Option<&str>,
    console: &dyn Console,
    wipe: W,
) -> anyhow::Result<Settled>
where
    W: FnOnce() -> F,
    F: Future<Output = anyhow::Result<()>>,
{
    let settled = settle(runner, host, chosen, seen, console).await.map_err(|e| anyhow::anyhow!("nothing was wiped: {e:#}"))?;
    nothing_changed(runner, host, &settled).await.map_err(|e| anyhow::anyhow!("nothing was wiped: {e:#}"))?;
    wipe().await?;
    if let Settled::Kept(kept) = &settled {
        console.say(
            "These were kept, and no project of the new database knows them. They keep running, and your cloud keeps \
             billing what they use until you delete them yourself: weft never does. Each line ends with the command \
             that deletes it. Delete an infra node's machine before its address and its disks, and remember that \
             deleting a disk marked HOLDS DATA deletes that data:",
        );
        console.say(&by_hand(kept));
    }
    Ok(settled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use weft_platform_traits::{FakeInfraHost, FakeRunner, HostCall, RunnerCall};

    /// Records what it was told and answers what the test set (`None`:
    /// nobody is there).
    struct FakeConsole {
        said: Mutex<Vec<String>>,
        asked: Mutex<u32>,
        answer: Option<&'static str>,
    }

    impl FakeConsole {
        fn answering(answer: Option<&'static str>) -> Self {
            Self { said: Mutex::new(Vec::new()), asked: Mutex::new(0), answer }
        }
        fn nobody() -> Self {
            Self::answering(None)
        }
        fn said(&self) -> String {
            self.said.lock().join("\n")
        }
    }

    impl Console for FakeConsole {
        fn say(&self, text: &str) {
            self.said.lock().push(text.to_string());
        }
        fn ask(&self, _question: &str) -> anyhow::Result<Option<String>> {
            *self.asked.lock() += 1;
            Ok(self.answer.map(str::to_string))
        }
    }

    type Platform = (FakeRunner, FakeInfraHost);

    fn project(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn copy(n: u128) -> NodeRef {
        NodeRef { tenant: "t".into(), project: project(n), node: "db".into(), copy_id: format!("wn-{n}") }
    }

    fn empty() -> Platform {
        (FakeRunner::new("http://w"), FakeInfraHost::new())
    }

    /// A platform holding project 1's workers, and project 2's workers
    /// and a copy of its `db` node with one disk.
    fn platform() -> Platform {
        let (runner, host) = empty();
        runner.hold(project(1), "wk-1");
        runner.hold(project(2), "wk-2");
        host.hold_disks(&copy(2), &["data"]);
        (runner, host)
    }

    /// A platform holding project 1's workers and no infra.
    fn workers_only() -> Platform {
        let (runner, host) = empty();
        runner.hold(project(1), "wk-1");
        (runner, host)
    }

    /// The code of what `like` holds: what a person who read its list
    /// gives back. Asked of a twin of the platform under test, so the
    /// fakes' own counts of listings stay the reset's.
    async fn code(like: Platform) -> String {
        code_of(&started(&like.0, &like.1).await.unwrap())
    }

    /// Run a reset on `platform`, answering whether the wipe ran.
    async fn run(platform: &Platform, chosen: Option<Leftovers>, seen: Option<&str>, console: &FakeConsole) -> (anyhow::Result<Settled>, bool) {
        let wiped = AtomicBool::new(false);
        let settled = reset(&platform.0, &platform.1, chosen, seen, console, || async {
            wiped.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
        (settled, wiped.load(Ordering::SeqCst))
    }

    fn removals(platform: &Platform) -> (Vec<RunnerCall>, Vec<HostCall>) {
        (platform.0.calls(), platform.1.calls())
    }

    fn holding(kind: &'static str, name: &str, holds_data: bool) -> Holding {
        Holding { kind, name: name.into(), holds_data, delete_by_hand: format!("delete-{kind} {name}") }
    }

    #[test]
    fn every_line_names_its_project_and_marks_what_holds_data_and_what_was_kept() {
        let found = [Started {
            project: project(2),
            workers: vec![HeldWorkers { project: project(2), name: "wk-2".into(), delete_by_hand: "delete-service wk-2".into() }],
            copies: vec![(copy(2), vec![holding("machine", "wn-2-main", false), holding("disk", "wn-2-d-data", true)])],
            kept: vec![(copy(3), vec![holding("disk", "wn-3-d-data", true)])],
        }];
        let p = project(2);
        assert_eq!(
            describe(&found),
            format!(
                "project {p}: workers wk-2\n\
                 project {p}: infra node 'db' (copy wn-2): machine wn-2-main\n\
                 project {p}: infra node 'db' (copy wn-2): disk wn-2-d-data   HOLDS DATA\n\
                 project {p}: infra node 'db' (copy wn-3): disk wn-3-d-data   HOLDS DATA   KEPT at an earlier reset, delete with: delete-disk wn-3-d-data"
            )
        );
        assert_eq!(
            by_hand(&found),
            format!(
                "project {p}: workers wk-2   delete with: delete-service wk-2\n\
                 project {p}: infra node 'db' (copy wn-2): machine wn-2-main   delete with: delete-machine wn-2-main\n\
                 project {p}: infra node 'db' (copy wn-2): disk wn-2-d-data   HOLDS DATA   delete with: delete-disk wn-2-d-data\n\
                 project {p}: infra node 'db' (copy wn-3): disk wn-3-d-data   HOLDS DATA   delete with: delete-disk wn-3-d-data"
            )
        );
    }

    /// Listing never wipes, even when there is nothing to list: it says
    /// so, gives the code of the empty list, and says what to enter.
    #[tokio::test]
    async fn listing_never_wipes_even_with_nothing_to_list() {
        let platform = empty();
        let console = FakeConsole::nobody();
        let (settled, wiped) = run(&platform, None, None, &console).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(!wiped, "{why}");
        assert!(console.said().contains("weft started nothing for your projects"), "{}", console.said());
        let code = code_of(&[]);
        assert!(why.starts_with("nothing was wiped: ") && why.contains(&format!("--leftovers remove --seen {code}")) && why.contains(&format!("reset_code set to {code}")), "{why}");
    }

    /// With nothing on the platform, the wipe goes ahead on the code of
    /// the empty list, or on a person's `wipe`.
    #[tokio::test]
    async fn a_platform_holding_nothing_is_wiped_on_the_empty_list_s_code_or_a_person_s_word() {
        let code = code_of(&[]);
        for (chosen, seen, console) in [
            (Some(Leftovers::Remove), Some(code.as_str()), FakeConsole::nobody()),
            (Some(Leftovers::Keep), Some(code.as_str()), FakeConsole::nobody()),
            (None, None, FakeConsole::answering(Some("wipe"))),
        ] {
            let platform = empty();
            let (settled, wiped) = run(&platform, chosen, seen, &console).await;
            assert_eq!(settled.unwrap(), Settled::Nothing(vec![]));
            assert!(wiped);
        }
        let (settled, wiped) = run(&empty(), None, None, &FakeConsole::answering(Some("no"))).await;
        assert!(format!("{:#}", settled.unwrap_err()).contains("stopped, as you asked"));
        assert!(!wiped);
    }

    /// No decision and nobody to ask: the list is printed with its code
    /// and exactly what to enter, nothing is removed and nothing is
    /// wiped.
    #[tokio::test]
    async fn with_nobody_to_ask_and_no_decision_it_lists_and_stops() {
        let platform = platform();
        let console = FakeConsole::nobody();
        let (settled, wiped) = run(&platform, None, None, &console).await;
        let why = format!("{:#}", settled.unwrap_err());
        let seen = code(self::platform()).await;
        assert!(why.starts_with("nothing was wiped: "), "{why}");
        assert!(why.contains(&format!("--leftovers remove --seen {seen}")) && why.contains(&format!("reset_code set to {seen}")), "{why}");
        assert!(why.contains(&format!("--leftovers keep --seen {seen}")) && why.contains("reset_leftovers set to remove or keep"), "{why}");
        assert!(!wiped);
        let said = console.said();
        for named in ["wk-1", "wk-2", "wn-2-d-data   HOLDS DATA"] {
            assert!(said.contains(named), "{named} is listed: {said}");
        }
        assert_eq!(removals(&platform), (vec![], vec![]), "nothing is removed without a decision");
    }

    /// A person who answers neither stops the reset whole.
    #[tokio::test]
    async fn a_person_who_chooses_neither_stops_it() {
        let platform = platform();
        let (settled, wiped) = run(&platform, None, None, &FakeConsole::answering(Some("hm"))).await;
        assert!(format!("{:#}", settled.unwrap_err()).contains("stopped, as you asked"));
        assert!(!wiped);
        assert_eq!(removals(&platform), (vec![], vec![]));
    }

    /// Yes, from the person here or as the decision given with the code
    /// of this list: for every project, what the platform keeps for it,
    /// every copy keeping no disk, its workers, and what the platform
    /// keeps once more; that it was done is said before the wipe.
    #[tokio::test]
    async fn remove_takes_everything_listed_says_so_then_wipes() {
        let seen = code(platform()).await;
        for (chosen, seen, console) in
            [(Some(Leftovers::Remove), Some(seen.as_str()), FakeConsole::nobody()), (None, None, FakeConsole::answering(Some("remove")))]
        {
            let platform = platform();
            let said_at_the_wipe = Mutex::new(String::new());
            let settled = reset(&platform.0, &platform.1, chosen, seen, &console, || async {
                *said_at_the_wipe.lock() = console.said();
                Ok(())
            })
            .await;
            assert!(matches!(settled.unwrap(), Settled::Removed(left) if left.is_empty()));
            assert_eq!(
                removals(&platform),
                (
                    vec![
                        RunnerCall::Retire { project: project(1) },
                        RunnerCall::KillWorkers { project: project(1) },
                        RunnerCall::Retire { project: project(1) },
                        RunnerCall::Retire { project: project(2) },
                        RunnerCall::KillWorkers { project: project(2) },
                        RunnerCall::Retire { project: project(2) },
                    ],
                    vec![HostCall::Terminate { copy_id: "wn-2".into(), keep: vec![] }],
                )
            );
            let said = said_at_the_wipe.lock().clone();
            assert!(said.ends_with("Everything listed above was removed."), "the removal is on record before the wipe: {said}");
        }
    }

    /// A decision counts only for the list its giver read: given with
    /// the code of another list, or with none, nothing is removed or
    /// wiped, and the list of what is there now is shown with its code.
    #[tokio::test]
    async fn a_decision_on_another_list_removes_nothing_and_shows_the_new_one() {
        let read = code(platform()).await;
        // A disk made since the list was read.
        let grown = platform();
        grown.1.hold_disks(&copy(2), &["data", "made-since"]);
        let now = {
            let twin = platform();
            twin.1.hold_disks(&copy(2), &["data", "made-since"]);
            code(twin).await
        };
        assert_ne!(read, now);
        for seen in [Some(read.as_str()), None] {
            let console = FakeConsole::nobody();
            let (settled, wiped) = run(&grown, Some(Leftovers::Remove), seen, &console).await;
            let why = format!("{:#}", settled.unwrap_err());
            assert!(why.starts_with("nothing was wiped: ") && why.contains(&format!("--leftovers remove --seen {now}")), "{why}");
            assert!(!wiped);
            assert_eq!(removals(&grown), (vec![], vec![]), "a disk nobody was shown is not deleted");
            assert!(console.said().contains("wn-2-d-made-since   HOLDS DATA"), "the new list is shown: {}", console.said());
            assert_eq!(*console.asked.lock(), 0);
        }
    }

    /// A disk made between the list and the copy's removal: the copy is
    /// left whole, the disk is named, and nothing is wiped.
    #[tokio::test]
    async fn a_copy_that_gained_a_disk_since_the_list_is_left_whole() {
        let seen = code(platform()).await;
        let platform = platform();
        // The reset's list asks once; the removal's own look is the second.
        platform.1.hold_disk_after(1, &copy(2), "made-since");
        let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(why.contains("disk wn-2-d-made-since (HOLDS DATA)") && why.contains("nothing of it was removed"), "{why}");
        assert!(!wiped);
        assert_eq!(removals(&platform).1, vec![], "the copy was not terminated");
    }

    /// Keeping what only runs workers wipes, removes nothing, and says
    /// what stays and that it goes on costing.
    #[tokio::test]
    async fn keep_leaves_the_workers_and_says_they_keep_costing() {
        let platform = workers_only();
        let console = FakeConsole::answering(Some("keep"));
        let (settled, wiped) = run(&platform, None, None, &console).await;
        assert!(matches!(settled.unwrap(), Settled::Kept(_)));
        assert!(wiped);
        assert_eq!(removals(&platform), (vec![], vec![]));
        let said = console.said();
        let after = said.split("These were kept").nth(1).expect("what stays is said after the wipe");
        assert!(after.contains("keeps billing") && after.contains("workers wk-1   delete with: delete-service wk-1"), "{said}");
    }

    /// Keeping an infra node marks its copy on the platform before the
    /// wipe and deletes nothing; what stays is said last, each thing with
    /// the command that deletes it.
    #[tokio::test]
    async fn keep_marks_every_infra_copy_wipes_and_says_how_to_delete_each() {
        let seen = code(platform()).await;
        let platform = platform();
        let console = FakeConsole::nobody();
        let (settled, wiped) = run(&platform, Some(Leftovers::Keep), Some(&seen), &console).await;
        assert!(matches!(settled.unwrap(), Settled::Kept(left) if left.iter().all(|s| s.copies.is_empty()) && left[1].kept.len() == 1));
        assert!(wiped);
        assert_eq!(removals(&platform), (vec![], vec![HostCall::Keep { copy_id: "wn-2".into() }]), "no disk goes without a yes");
        let said = console.said();
        let after = said.split("These were kept").nth(1).expect("what stays is said after the wipe");
        assert!(after.contains("keeps billing") && after.contains("weft never does"), "{said}");
        for line in ["workers wk-2   delete with: delete-service wk-2", "disk wn-2-d-data   HOLDS DATA   delete with: delete-disk wn-2-d-data"] {
            assert!(after.contains(line), "{line}: {said}");
        }
    }

    /// What an earlier reset kept is shown as such at the next one, with
    /// the command that deletes it, and a `remove` leaves it alone, with
    /// what the platform keeps for its project.
    #[tokio::test]
    async fn what_an_earlier_reset_kept_is_listed_as_kept_and_never_removed() {
        let seen = code(platform()).await;
        let platform = platform();
        run(&platform, Some(Leftovers::Keep), Some(&seen), &FakeConsole::nobody()).await.0.unwrap();
        let before = removals(&platform);

        let console = FakeConsole::nobody();
        let (settled, wiped) = run(&platform, None, None, &console).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(!wiped && why.contains("but what is marked KEPT"), "{why}");
        let said = console.said();
        assert!(said.contains("disk wn-2-d-data   HOLDS DATA   KEPT at an earlier reset, delete with: delete-disk wn-2-d-data"), "{said}");
        let seen = why.split("--leftovers remove --seen ").nth(1).unwrap()[..8].to_string();

        let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
        assert!(matches!(settled.unwrap(), Settled::Removed(left) if left.len() == 1 && left[0].kept.len() == 1));
        assert!(wiped);
        let (runner, host) = removals(&platform);
        assert_eq!(
            runner[before.0.len()..],
            [
                RunnerCall::Retire { project: project(1) },
                RunnerCall::KillWorkers { project: project(1) },
                RunnerCall::Retire { project: project(1) },
                RunnerCall::KillWorkers { project: project(2) },
            ],
            "the kept copy's project keeps what the platform keeps for it"
        );
        assert_eq!(host, before.1, "the kept copy is not touched");

        // With only kept things left, there is nothing to decide: the
        // list shows them and the wipe goes on its code.
        let console = FakeConsole::answering(Some("wipe"));
        let (settled, wiped) = run(&platform, None, None, &console).await;
        assert!(matches!(settled.unwrap(), Settled::Nothing(left) if left.len() == 1));
        assert!(wiped && console.said().contains("KEPT at an earlier reset"), "{}", console.said());
    }

    /// A copy that cannot be marked would be deleted once its project is
    /// forgotten, so the reset stops before the wipe and names it.
    #[tokio::test]
    async fn a_copy_that_cannot_be_marked_as_kept_stops_the_reset() {
        let seen = code(platform()).await;
        let platform = platform();
        platform.1.fail_keeps_of("wn-2");
        let (settled, wiped) = run(&platform, Some(Leftovers::Keep), Some(&seen), &FakeConsole::nobody()).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(why.starts_with("nothing was wiped: ") && why.contains("could not be marked as kept") && why.contains("the copy wn-2 of infra node 'db'"), "{why}");
        assert!(!wiped);
    }

    /// A listing that fails, of either kind, stops the reset before
    /// anything is removed or wiped, even with the decision given.
    #[tokio::test]
    async fn a_listing_that_fails_stops_the_reset() {
        let seen = code(platform()).await;
        let workers = platform();
        workers.0.fail_held_workers_with("Cloud Run answered 403");
        let copies = platform();
        copies.1.fail_copies_with("Compute Engine answered 403");
        for (platform, cause) in [(workers, "Cloud Run answered 403"), (copies, "Compute Engine answered 403")] {
            let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
            let why = format!("{:#}", settled.unwrap_err());
            assert!(why.starts_with("nothing was wiped: could not list") && why.contains(cause), "{why}");
            assert!(!wiped);
            assert_eq!(removals(&platform), (vec![], vec![]));
        }
    }

    /// Something of this install's that the platform cannot read as part
    /// of a copy is on no list, so the reset stops and names it, whether
    /// or not anything else is held and whatever was decided, and says to
    /// save what a disk holds before touching it.
    #[tokio::test]
    async fn what_the_platform_cannot_place_stops_the_reset_by_name() {
        for (platform, seen) in [(empty(), code(empty()).await), (platform(), code(platform()).await)] {
            platform.1.hold_unread("disk", "stray", "it carries no description naming its copy");
            let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
            let why = format!("{:#}", settled.unwrap_err());
            assert!(why.starts_with("nothing was wiped: ") && why.contains("disk stray: it carries no description naming its copy"), "{why}");
            assert!(why.contains("take a snapshot of it first"), "{why}");
            assert!(!wiped);
            assert_eq!(removals(&platform), (vec![], vec![]));
        }
    }

    /// A removal that fails stops the reset before the wipe, names what
    /// is left and still tries the rest.
    #[tokio::test]
    async fn a_removal_that_fails_stops_the_reset_and_names_what_is_left() {
        let seen = code(platform()).await;
        let platform = platform();
        platform.1.fail_terminates_of("wn-2");
        let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(why.starts_with("nothing was wiped: ") && why.contains("the copy wn-2 of infra node 'db'"), "{why}");
        assert!(!why.contains(&format!("project {}", project(1))), "project 1 is gone, so it is not named: {why}");
        assert!(!wiped);
        let runner = removals(&platform).0;
        assert!(runner.contains(&RunnerCall::KillWorkers { project: project(2) }), "the rest of the project is still tried");
        assert_eq!(runner.iter().filter(|c| **c == RunnerCall::Retire { project: project(2) }).count(), 1, "no last retire while something of it is left");
    }

    /// What the platform keeps for a project shows on no listing, so it
    /// goes first: when that fails, everything of the project stays in
    /// place, and the next reset lists the project and tries again.
    #[tokio::test]
    async fn a_project_whose_retire_fails_keeps_everything_so_the_next_reset_lists_it() {
        let seen = code(platform()).await;
        let platform = platform();
        platform.0.fail_retires_of(project(2), 0);
        let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(why.contains(&format!("project {}: what the platform keeps for it", project(2))), "{why}");
        assert!(!wiped);
        let (runner, host) = removals(&platform);
        assert!(!runner.contains(&RunnerCall::KillWorkers { project: project(2) }) && host.is_empty(), "nothing of project 2 was removed");
        let again = started(&platform.0, &platform.1).await.unwrap();
        assert_eq!(again.iter().map(|s| s.project).collect::<Vec<_>>(), [project(2)], "project 2 is still listed, project 1 is gone");
    }

    /// A dispatcher still up can make what the platform keeps for a
    /// project again after the first retire, so it is retired once more
    /// when everything it ran is gone; a failure there stops the reset
    /// and says it must be removed by hand.
    #[tokio::test]
    async fn what_the_platform_keeps_is_retired_once_more_after_the_workers() {
        let seen = code(platform()).await;
        let platform = platform();
        platform.0.fail_retires_of(project(1), 1);
        let (settled, wiped) = run(&platform, Some(Leftovers::Remove), Some(&seen), &FakeConsole::nobody()).await;
        let why = format!("{:#}", settled.unwrap_err());
        assert!(why.contains(&format!("project {}: everything it ran is gone", project(1))) && why.contains("remove it by hand"), "{why}");
        assert!(!wiped);
    }

    /// The install's roles are still up during a reset: a worker one of
    /// them starts after the list was read is seen by the last look, and
    /// the reset stops before the wipe naming it and what to enter next,
    /// whether the first look found nothing, removed everything, or kept
    /// what it found.
    #[tokio::test]
    async fn a_worker_started_while_the_reset_runs_stops_it_before_the_wipe() {
        for (platform, twin, chosen, said) in [
            (empty(), empty(), Leftovers::Remove, "changed while the reset ran"),
            (platform(), platform(), Leftovers::Remove, "everything listed above was removed, and this is there now"),
            (platform(), platform(), Leftovers::Keep, "are marked as kept, and what weft started for your projects changed since"),
        ] {
            let seen = code(twin).await;
            platform.0.hold_after(1, project(3), "wk-3");
            let (settled, wiped) = run(&platform, Some(chosen), Some(&seen), &FakeConsole::nobody()).await;
            let why = format!("{:#}", settled.unwrap_err());
            assert!(why.starts_with("nothing was wiped: ") && why.contains(said), "{why}");
            assert!(why.contains(&format!("project {}: workers wk-3", project(3))) && why.contains("--seen "), "{why}");
            assert!(!wiped);
        }
    }
}
