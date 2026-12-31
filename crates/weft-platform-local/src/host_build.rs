//! A program compiled on the machine that runs it (`BuildRecipe::Host`):
//! a project's worker, a package's node-test server, the standard worker.
//! The steps a worker image's builder stage takes
//! (`weft_compiler::worker_image`, `CARGO_BUILD_RUN_FRAGMENT`), run with
//! the person's own Rust toolchain in one of the machine's compile lanes
//! (`lanes`), whose cache every install on the machine shares. The program
//! lands in its folder in the machine's workers folder
//! (`images::Program::dir`), beside the record of the node packages its
//! build left out, where the runner starts it from. [`compile`] is the one
//! way any of them is compiled.
//!
//! The commands run behind [`Toolchain`], so the steps are tested against
//! a fake that records them; only [`MachineToolchain`] runs anything.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use async_trait::async_trait;
use weft_core::builds::HostRecipe;

use crate::layout::MachineLayout;

/// One command of a host build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostCommand {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    /// Set on top of the runtime's own environment (whose `PATH` and
    /// `HOME` find the person's toolchain).
    pub env: Vec<(String, String)>,
    /// Where its stdout goes instead of the build log, when somewhere
    /// else.
    pub stdout: Option<PathBuf>,
}

#[async_trait]
pub trait Toolchain: Send + Sync {
    /// Run `cmd`, everything it prints appended to `log` as it prints it
    /// (its stdout to `cmd.stdout` when that is set), so the log can be
    /// followed while it runs. Answers its exit code. The command stops
    /// when the caller stops waiting (a released build).
    async fn run(&self, cmd: &HostCommand, log: &Path) -> anyhow::Result<i32>;

    /// What `cargo --version` answers from `dir`, a build's own folder
    /// (`crate::toolchain_check`).
    async fn cargo(&self, dir: &Path) -> crate::toolchain_check::CargoAnswer;
}

/// Says how much of the machine a build may take from everything else:
/// `low` (the default) or `normal`. Read by every weft process that
/// compiles from its own environment, the way [`crate::lanes::COMPILE_LANES_ENV`] is.
pub const BUILD_PRIORITY_ENV: &str = "WEFT_BUILD_PRIORITY";

/// How a build's commands share the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BuildPriority {
    /// Every core, behind everything else: a build yields the processor
    /// and the disk to whatever else wants them (the runtime, its
    /// database, running workers), and takes the whole machine when
    /// nothing does.
    #[default]
    Low,
    /// As any other program.
    Normal,
}

impl BuildPriority {
    /// From [`BUILD_PRIORITY_ENV`] in this process's environment.
    pub fn from_env() -> anyhow::Result<Self> {
        Self::parse(std::env::var(BUILD_PRIORITY_ENV).ok().as_deref())
    }

    /// [`Self::from_env`] from the variable's value.
    pub fn parse(raw: Option<&str>) -> anyhow::Result<Self> {
        match raw.map(str::trim) {
            None | Some("low") => Ok(Self::Low),
            Some("normal") => Ok(Self::Normal),
            Some(other) => anyhow::bail!("{BUILD_PRIORITY_ENV}={other:?}: expected `low` (builds yield to everything else, the default) or `normal`"),
        }
    }
}

/// The niceness a [`BuildPriority::Low`] command runs at.
#[cfg(unix)]
const LOW_NICENESS: libc::c_int = 10;

/// Make the process this runs in (a build command, between fork and exec)
/// yield the processor and the disk to everything else. It never raises a
/// priority: a runtime already running lower keeps its own.
#[cfg(unix)]
fn lower_priority() -> std::io::Result<()> {
    // SAFETY: plain system calls on the calling process, with no memory
    // shared with the parent touched.
    unsafe {
        if libc::getpriority(libc::PRIO_PROCESS, 0) < LOW_NICENESS && libc::setpriority(libc::PRIO_PROCESS, 0, LOW_NICENESS) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        #[cfg(target_os = "linux")]
        {
            // The disk's lowest ordinary priority (best effort, level 7),
            // never the idle class: a build must still finish beside a
            // busy database.
            const IOPRIO_WHO_PROCESS: libc::c_int = 1;
            const IOPRIO_CLASS_BEST_EFFORT: libc::c_int = 2;
            const IOPRIO_CLASS_SHIFT: libc::c_int = 13;
            // Its answer is not read: where the call is not allowed (some
            // containers), the build runs at the disk priority it had,
            // which is no reason to refuse it.
            let _ = libc::syscall(libc::SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, (IOPRIO_CLASS_BEST_EFFORT << IOPRIO_CLASS_SHIFT) | 7);
        }
        #[cfg(target_os = "macos")]
        {
            // `<sys/resource.h>`: the disk policy of this process, set to
            // "utility" (behind interactive work, not throttled).
            extern "C" {
                fn setiopolicy_np(iotype: libc::c_int, scope: libc::c_int, policy: libc::c_int) -> libc::c_int;
            }
            const IOPOL_TYPE_DISK: libc::c_int = 0;
            const IOPOL_SCOPE_PROCESS: libc::c_int = 0;
            const IOPOL_UTILITY: libc::c_int = 4;
            // Its answer is not read, as on Linux.
            let _ = setiopolicy_np(IOPOL_TYPE_DISK, IOPOL_SCOPE_PROCESS, IOPOL_UTILITY);
        }
    }
    Ok(())
}

/// The person's own toolchain, through the `PATH` the runtime has, each
/// command at the priority it was made with.
pub struct MachineToolchain {
    priority: BuildPriority,
}

impl MachineToolchain {
    pub fn new(priority: BuildPriority) -> Self {
        Self { priority }
    }

    /// At the priority this process's environment asks for ([`BUILD_PRIORITY_ENV`]).
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self::new(BuildPriority::from_env()?))
    }
}

#[async_trait]
impl Toolchain for MachineToolchain {
    async fn run(&self, cmd: &HostCommand, log: &Path) -> anyhow::Result<i32> {
        let open = |path: &Path| {
            std::fs::OpenOptions::new().create(true).append(true).open(path).map_err(|e| anyhow::anyhow!("open {}: {e}", path.display()))
        };
        let stderr = open(log)?;
        let stdout = match &cmd.stdout {
            Some(path) => std::fs::File::create(path).map_err(|e| anyhow::anyhow!("create {}: {e}", path.display()))?,
            None => stderr.try_clone().map_err(|e| anyhow::anyhow!("open {} twice: {e}", log.display()))?,
        };
        let mut command = tokio::process::Command::new(&cmd.program);
        command
            .args(&cmd.args)
            .envs(cmd.env.iter().map(|(k, v)| (k, v)))
            .current_dir(&cmd.cwd)
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .kill_on_drop(true);
        #[cfg(unix)]
        if self.priority == BuildPriority::Low {
            // SAFETY: `lower_priority` makes system calls only, which is
            // all a child may do between fork and exec.
            unsafe {
                command.pre_exec(lower_priority);
            }
        }
        let status = command.status().await.map_err(|e| anyhow::anyhow!("run {} in {}: {e}", cmd.program.display(), cmd.cwd.display()))?;
        Ok(status.code().unwrap_or(-1))
    }

    async fn cargo(&self, dir: &Path) -> crate::toolchain_check::CargoAnswer {
        crate::toolchain_check::ask(dir).await
    }
}

/// The seed (`MachineLayout::seed_cache`) is whole: the standard worker
/// compiled in it, leaving nothing out, or the cache of the first lane to
/// finish a build on a machine whose standard worker came prebuilt.
/// [`compile`] marks it so (`MachineLayout::seed_mark`), still holding the
/// seed's lock.
pub(crate) fn mark_seed(machine: &MachineLayout) -> anyhow::Result<()> {
    let mark = machine.seed_mark();
    std::fs::write(&mark, b"").map_err(|e| anyhow::anyhow!("mark the compile cache's seed whole ({}): {e}", mark.display()))
}

/// Lane `number`'s cache for the tag `cache_tag` is warm
/// (`MachineLayout::lane_mark`): the seed was copied whole into it, or a
/// build finished in it. Written only once that is done, so a copy cut
/// short leaves the lane unmarked and the next build copies the seed again
/// over it.
pub(crate) fn mark_lane(machine: &MachineLayout, number: u32, cache_tag: Option<&str>) -> anyhow::Result<()> {
    let mark = machine.lane_mark(number, cache_tag);
    std::fs::write(&mark, b"").map_err(|e| anyhow::anyhow!("mark compile lane {number} warm ({}): {e}", mark.display()))
}

/// Which of the machine's compile caches a build compiles in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompileIn {
    /// The seed every lane starts from: the standard worker's, compiled
    /// holding the seed's lock, and marked whole once a build in it left
    /// nothing out.
    Seed,
    /// A free lane of `lanes`, held for the build (waiting politely for one
    /// when every one is held): any other program. The build compiles in
    /// the lane's cache for its recipe's `cache_tag`, so a build whose
    /// nodes set `[build.env]` shares a cache only with builds where the
    /// same node types set the same values. A
    /// cache that is still cold copies the seed into it first, holding the
    /// seed's lock, so a project's first build compiles only its own
    /// packages, the way a worker image's cache starts from the builder
    /// base's compiled tree.
    Lane { lanes: u32 },
}

/// Where a build puts its program.
#[derive(Debug, Clone)]
pub struct Output {
    /// The program's folder (`images::Program::dir`).
    pub dir: PathBuf,
    /// Compile it even when the folder already holds it, over it (`weft
    /// daemon reconcile --rebuild`, the release's packed worker). Every
    /// other build takes the one that is there.
    pub replace: bool,
    /// It may leave no package out: a build that does fails, and nothing of
    /// it is put in the folder. For the standard worker, which every
    /// install runs without reading what it lacks.
    pub whole: bool,
}

/// What a build is waiting for before it compiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Waiting {
    /// Another build compiling the same program.
    Program,
    /// The seed, held by another build.
    Seed,
    /// A free lane, every one being held.
    Lane,
}

impl std::fmt::Display for Waiting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Waiting::Program => "another build on this machine is compiling the same program; waiting to use it",
            Waiting::Seed => "another build on this machine is using the standard worker's compile cache; waiting for it",
            Waiting::Lane => "every compile lane of this machine is busy with other builds; waiting for one (WEFT_COMPILE_LANES sets how many)",
        })
    }
}

/// Add `line` to the build log `log`.
fn add_to_log(log: &Path, line: &str) -> anyhow::Result<()> {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(log).map_err(|e| anyhow::anyhow!("open {}: {e}", log.display()))?;
    writeln!(file, "{line}").map_err(|e| anyhow::anyhow!("write {}: {e}", log.display()))
}

/// Say that a build waits for `waiting`: in its log, where whoever follows
/// the build reads, and to its caller. A line the log cannot take stops no
/// build.
fn say_wait(log: &Path, waiting: Waiting, on_wait: fn(Waiting)) {
    if let Err(e) = add_to_log(log, &waiting.to_string()) {
        tracing::warn!(target: "weft_platform_local::host_build", error = %format!("{e:#}"), "could not say in a build's log that it waits");
    }
    on_wait(waiting);
}

/// Whether the record `record` says its build left nothing out.
fn left_nothing_out(record: &[u8]) -> anyhow::Result<bool> {
    Ok(weft_core::builds::LeftOut::parse(record).map_err(anyhow::Error::msg)?.is_empty())
}

/// Whether the program in `dir` is there with every package in it
/// ([`Output::whole`]).
pub async fn is_there_whole(dir: &Path) -> anyhow::Result<bool> {
    already_built(dir).await?.map_or(Ok(false), |record| left_nothing_out(&record))
}

/// The record of what its build left out of the program in `dir`, `None`
/// when no program is there. A program without its record is an error: what
/// it lacks would never be said.
pub(crate) async fn already_built(dir: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    if !dir.join(PROGRAM_FILE).is_file() {
        return Ok(None);
    }
    match tokio::fs::read(dir.join(LEFT_OUT_FILE)).await {
        Ok(record) => Ok(Some(record)),
        Err(e) => anyhow::bail!("the program in {} has no record of what its build left out ({e}); remove the folder to build it again", dir.display()),
    }
}

/// Compile the host build staged in `context_dir` (its recipe is
/// `HOST_RECIPE_FILE` there) into `out`, in `cache`, with its output in
/// `log` (written fresh once the build has its turn: until then the log may
/// be the one the build it waits for writes, when both are one install's).
/// One build at a time compiles a program: whoever
/// asks for it meanwhile (another install starting on the same weft, a
/// project whose nodes are all the standard library's beside the standard
/// worker's own compile) waits, then takes it, compiling nothing. A build
/// that failed leaves nothing to take, and the next in line compiles. The
/// lane or the seed's lock is held from before the seed copy until after
/// the cache sweep, so no other build and no cleanup touches that cache
/// meanwhile. Each thing the build has to wait for is said in its log and
/// to `on_wait`.
pub async fn compile(
    toolchain: &dyn Toolchain,
    machine: &MachineLayout,
    cache: CompileIn,
    context_dir: &Path,
    out: Output,
    log: &Path,
    on_wait: fn(Waiting),
) -> anyhow::Result<HostBuilt> {
    let recipe_path = context_dir.join(weft_core::builds::HOST_RECIPE_FILE);
    let recipe: HostRecipe = serde_json::from_slice(
        &tokio::fs::read(&recipe_path).await.map_err(|e| anyhow::anyhow!("read the host recipe {}: {e}", recipe_path.display()))?,
    )
    .map_err(|e| anyhow::anyhow!("{} is not a host recipe: {e}", recipe_path.display()))?;
    // The seed is what every lane's cache starts from, the tree a build
    // whose nodes set nothing reuses; compiled with a node's values, it
    // would hand every lane a tree compiled with other flags.
    if cache == CompileIn::Seed && recipe.cache_tag.is_some() {
        let set = recipe.build_env_set_by.iter().map(|(var, nodes)| format!("{var}, set by {}", nodes.iter().map(String::as_str).collect::<Vec<_>>().join(" and ")));
        anyhow::bail!(
            "the standard worker's nodes set [build.env] ({}), and they cannot: the standard worker is compiled in the compile cache \
             every lane on this machine starts from, which must hold what a build whose nodes set nothing compiles; \
             remove the [build.env] section from those nodes' deps.toml",
            set.collect::<Vec<_>>().join("; ")
        );
    }
    if let Some(dir) = log.parent() {
        tokio::fs::create_dir_all(dir).await.map_err(|e| anyhow::anyhow!("create {}: {e}", dir.display()))?;
    }
    // Its turn first, then a cache: a build waiting for the same program
    // keeps no lane from the others.
    let _turn = crate::lanes::ProgramTurn::take(machine, &out.dir, || say_wait(log, Waiting::Program, on_wait)).await?;
    if !out.replace {
        if let Some(record) = already_built(&out.dir).await? {
            if !out.whole || left_nothing_out(&record)? {
                // Added, never written fresh: this may be the log of the
                // build that compiled it, which its record sends people to.
                add_to_log(log, &format!("another build on this machine compiled this program into {}; nothing to compile", out.dir.display()))?;
                return Ok(HostBuilt::Built(record));
            }
        }
    }
    tokio::fs::write(log, b"").await.map_err(|e| anyhow::anyhow!("write {}: {e}", log.display()))?;
    let held = match cache {
        CompileIn::Seed => Held::Seed { _lock: crate::lanes::hold(&machine.seed_lock(), || say_wait(log, Waiting::Seed, on_wait)).await? },
        CompileIn::Lane { lanes } => Held::Lane(crate::lanes::Lane::take(machine, lanes, || say_wait(log, Waiting::Lane, on_wait)).await?),
    };
    let built = build(toolchain, machine, &held, HostBuild { recipe: &recipe, context_dir, out, log, on_wait }).await?;
    match (&held, &built) {
        (Held::Seed { .. }, HostBuilt::Built(record)) => {
            if left_nothing_out(record)? {
                mark_seed(machine)?;
            }
        }
        // The lane is warm now, whatever the seed is, so it never copies
        // the seed over itself. A machine whose standard worker came
        // prebuilt has no seed: the first lane to finish a build becomes
        // it, so every other lane starts warm too. A mark that cannot be
        // written or a cache that cannot be copied costs only speed, so it
        // is said and the build stands. Only the cache of a build whose
        // nodes set no `[build.env]` becomes the seed: the seed is the
        // standard worker's, whose nodes set none, and a tree compiled with
        // other values is one its builds would not reuse.
        (Held::Lane(lane), HostBuilt::Built(_)) => {
            let tag = recipe.cache_tag.as_deref();
            if let Err(e) = mark_lane(machine, lane.number(), tag) {
                tracing::warn!(target: "weft_platform_local::host_build", error = %format!("{e:#}"), "could not mark this build's compile lane warm; its next build copies the seed into it again");
            }
            let warmed = match tag {
                None => warm_seed_from(toolchain, machine, &machine.lane_cache(lane.number(), None), log).await,
                Some(_) => Ok(()),
            };
            if let Err(e) = warmed {
                tracing::warn!(target: "weft_platform_local::host_build", error = %format!("{e:#}"), "could not make this build's compile cache the machine's seed; the next cold lane compiles from nothing");
            }
        }
        _ => {}
    }
    Ok(match built {
        // Read before the turn is let go of: the next build of this program
        // may write the same log fresh.
        HostBuilt::Failed(why) => HostBuilt::Failed(match tokio::fs::read_to_string(log).await {
            Ok(text) => format!("{}\n{why}", crate::images::failure_tail(&text)),
            Err(e) => format!("{why}, and its log {} could not be read: {e}", log.display()),
        }),
        built => built,
    })
}

/// Make the lane cache `lane` (held by the caller, just built in) the
/// machine's seed when there is none yet and nobody is making one: copied
/// whole, then marked, so a copy cut short leaves a seed nothing copies.
async fn warm_seed_from(toolchain: &dyn Toolchain, machine: &MachineLayout, lane: &Path, log: &Path) -> anyhow::Result<()> {
    let seed = machine.seed_cache();
    if machine.seed_mark().exists() {
        return Ok(());
    }
    let lock_path = machine.seed_lock();
    let Some(_seed_lock) = weft_core::file_lock::try_hold(&lock_path).map_err(|e| anyhow::anyhow!("lock {}: {e}", lock_path.display()))? else {
        return Ok(());
    };
    if machine.seed_mark().exists() {
        return Ok(());
    }
    match tokio::fs::remove_dir_all(&seed).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => anyhow::bail!("remove the unfinished seed {}: {e}", seed.display()),
    }
    tokio::fs::create_dir_all(&seed).await.map_err(|e| anyhow::anyhow!("create {}: {e}", seed.display()))?;
    let copy = HostCommand {
        program: "cp".into(),
        args: vec!["-a".into(), format!("{}/.", lane.display()), seed.display().to_string()],
        cwd: seed.clone(),
        env: Vec::new(),
        stdout: None,
    };
    let code = toolchain.run(&copy, log).await?;
    anyhow::ensure!(code == 0, "copy the compile cache {} into the seed {} failed with exit code {code}", lane.display(), seed.display());
    mark_seed(machine)
}

/// The cache a build holds for its whole length.
enum Held {
    Seed { _lock: std::fs::File },
    Lane(crate::lanes::Lane),
}

impl Held {
    /// Where a build with the `[build.env]` tag `cache_tag` compiles. The
    /// seed is the standard worker's alone, whose nodes set no
    /// `[build.env]` ([`compile`] refuses one that does), so it carries no
    /// tag.
    fn target_dir(&self, machine: &MachineLayout, cache_tag: Option<&str>) -> PathBuf {
        match self {
            Held::Seed { .. } => machine.seed_cache(),
            Held::Lane(lane) => machine.lane_cache(lane.number(), cache_tag),
        }
    }
}

/// The program's file name in its folder.
pub const PROGRAM_FILE: &str = "worker";

/// The record of what the build left out, beside the program.
pub const LEFT_OUT_FILE: &str = "left-out.json";

/// What the program's build used ([`Used`]), beside the program.
pub const USED_FILE: &str = "used.json";

/// What a program's build used: everything here stays on the machine as
/// long as the program does, so building it again compiles nothing new.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Used {
    /// The compiled units, by the hash cargo names their files with: kept
    /// in every compile cache ([`sweep`]).
    pub units: BTreeSet<String>,
    /// The folders of the shared crates it was compiled from
    /// (`MachineLayout::shared_crates`): kept there ([`reclaim_shared_crates`]).
    pub crates: BTreeSet<String>,
}

impl Used {
    /// Everything the programs on `machine` were built from. A program from
    /// before builds kept this record keeps nothing, and neither does a
    /// worker the machine spared (`images::spared_workers`): no install
    /// uses it, and a later build of it takes it whole and compiles
    /// nothing, so what it was built from would only grow the caches.
    pub fn of_programs(machine: &MachineLayout) -> anyhow::Result<Self> {
        let mut used = Self::default();
        let spared = crate::images::spared_workers(&machine.workers())?;
        for programs in [machine.workers(), machine.node_test_servers()] {
            let Ok(entries) = std::fs::read_dir(&programs) else { continue };
            for entry in entries {
                let dir = entry.map_err(|e| anyhow::anyhow!("read {}: {e}", programs.display()))?.path();
                if !dir.is_dir() || (programs == machine.workers() && dir.file_name().is_some_and(|name| spared.contains(&*name.to_string_lossy()))) {
                    continue;
                }
                let file = dir.join(USED_FILE);
                let bytes = match std::fs::read(&file) {
                    Ok(bytes) => bytes,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => anyhow::bail!("read {}: {e}", file.display()),
                };
                let one: Self = serde_json::from_slice(&bytes).map_err(|e| anyhow::anyhow!("{} is not a record of what a build used: {e}", file.display()))?;
                used.units.extend(one.units);
                used.crates.extend(one.crates);
            }
        }
        Ok(used)
    }
}

/// Remove from the machine's shared crates every folder no program on the
/// machine was built from, and anything a stopped build left
/// half-written; answers the names it removed. While any build holds the
/// folder (`weft_core::builds::shared_crates_lock`) it removes nothing and
/// answers `None`: that build's crates are in no program's record yet, and
/// a later reclaim takes what is left.
pub fn reclaim_shared_crates(machine: &MachineLayout) -> anyhow::Result<Option<Vec<String>>> {
    let shared = machine.shared_crates();
    let lock = weft_core::builds::shared_crates_lock(&shared);
    let Some(_alone) = weft_core::file_lock::try_hold(&lock).map_err(|e| anyhow::anyhow!("lock {}: {e}", lock.display()))? else {
        return Ok(None);
    };
    let kept = Used::of_programs(machine)?.crates;
    let entries = match std::fs::read_dir(&shared) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Some(Vec::new())),
        Err(e) => anyhow::bail!("read {}: {e}", shared.display()),
    };
    let mut removed = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| anyhow::anyhow!("read {}: {e}", shared.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if kept.contains(&name) {
            continue;
        }
        let path = entry.path();
        let gone = if path.is_dir() { std::fs::remove_dir_all(&path) } else { std::fs::remove_file(&path) };
        gone.map_err(|e| anyhow::anyhow!("remove {}: {e}", path.display()))?;
        removed.push(name);
    }
    removed.sort();
    Ok(Some(removed))
}

/// What [`reclaim_tagged_caches`] did: the tagged lane caches it removed,
/// and the ones it left because a build held their lane.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TaggedCaches {
    pub removed: Vec<PathBuf>,
    pub held: Vec<PathBuf>,
}

/// Remove every lane cache kept for a `[build.env]` tag
/// (`MachineLayout::lane_cache`), with its mark, from each lane no build
/// holds right now, holding the lane meanwhile so no build starts in it
/// mid-removal. A build's own sweep trims only the cache it compiled in,
/// so a tag no build uses any more (an edited value, a node that stopped
/// declaring it, a removed project) would otherwise stay for good. A tag
/// still in use costs its next build one cold start, from the seed. The
/// mark goes first, so a removal cut short leaves a cache the next build
/// seeds again.
pub fn reclaim_tagged_caches(machine: &MachineLayout) -> anyhow::Result<TaggedCaches> {
    let caches = machine.compile_caches();
    let entries = match std::fs::read_dir(&caches) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(TaggedCaches::default()),
        Err(e) => anyhow::bail!("read {}: {e}", caches.display()),
    };
    let mut tagged: std::collections::BTreeMap<u32, BTreeSet<String>> = std::collections::BTreeMap::new();
    for entry in entries {
        let name = entry.map_err(|e| anyhow::anyhow!("read {}: {e}", caches.display()))?.file_name();
        if let Some((number, Some(tag))) = name.to_str().and_then(MachineLayout::lane_cache_of) {
            tagged.entry(number).or_default().insert(tag.to_string());
        }
    }
    let mut done = TaggedCaches::default();
    for (number, tags) in tagged {
        let Some(_lane) = crate::lanes::Lane::try_take(machine, number)? else {
            done.held.extend(tags.iter().map(|tag| machine.lane_cache(number, Some(tag))));
            continue;
        };
        for tag in tags {
            let (cache, mark) = (machine.lane_cache(number, Some(&tag)), machine.lane_mark(number, Some(&tag)));
            match std::fs::remove_file(&mark) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => anyhow::bail!("remove {}: {e}", mark.display()),
            }
            match std::fs::remove_dir_all(&cache) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => anyhow::bail!("remove {}: {e}", cache.display()),
            }
            done.removed.push(cache);
        }
    }
    Ok(done)
}

/// What a host build needs to know besides its recipe and its cache.
struct HostBuild<'a> {
    recipe: &'a HostRecipe,
    /// The build's context folder: where cargo's messages are written.
    context_dir: &'a Path,
    out: Output,
    log: &'a Path,
    on_wait: fn(Waiting),
}

/// What a host build ended with.
#[derive(Debug, PartialEq, Eq)]
pub enum HostBuilt {
    /// The record of what it left out, its bytes.
    Built(Vec<u8>),
    /// A step failed: the end of the log, then which step.
    Failed(String),
}

/// Run the build in the cache `held`: the seed into a cold lane, the
/// helper, then the worker through it, then the program and its record
/// into its folder, then the cache sweep. The program is put in place last
/// and by a rename, so a folder holding it always holds its record too.
async fn build(toolchain: &dyn Toolchain, machine: &MachineLayout, held: &Held, b: HostBuild<'_>) -> anyhow::Result<HostBuilt> {
    let r = b.recipe;
    // A build with no cargo, or with one of another version than weft's
    // pin, is refused by name before anything is compiled or copied.
    let channel = crate::toolchain_check::channel_for(&r.crate_dir);
    let cargo = crate::toolchain_check::judge(&channel, &toolchain.cargo(&r.crate_dir).await);
    if let Some(problem) = cargo.problem(&channel) {
        anyhow::bail!("{problem}");
    }
    if cargo == crate::toolchain_check::Cargo::Downloads {
        // Said in the build's log, where whoever waits on the build reads:
        // the first step below is rustup fetching the toolchain.
        add_to_log(b.log, &format!("Rust {channel} is not on this machine yet: rustup downloads it first, which takes a few minutes once"))?;
    }
    let target_dir = held.target_dir(machine, r.cache_tag.as_deref());
    for crate_dir in [&r.crate_dir, &r.isolate_dir] {
        let lock = crate_dir.join("Cargo.lock");
        tokio::fs::copy(&r.seed_lock, &lock)
            .await
            .map_err(|e| anyhow::anyhow!("copy the seed lock {} to {}: {e}", r.seed_lock.display(), lock.display()))?;
    }
    if let Held::Lane(lane) = held {
        seed(toolchain, machine, lane.number(), r.cache_tag.as_deref(), &b).await?;
    }
    let messages = b.context_dir.join("cargo-messages.json");
    let target = target_dir.display().to_string();
    // The nodes' build variables, then weft's own cache, which no node
    // moves.
    let env: Vec<(String, String)> =
        r.build_env.clone().into_iter().chain([("CARGO_TARGET_DIR".to_string(), target.clone())]).collect();
    let release = target_dir.join("release");
    let step = |program: PathBuf, args: Vec<String>, stdout: Option<PathBuf>| HostCommand {
        program,
        args,
        cwd: r.crate_dir.clone(),
        env: env.clone(),
        stdout,
    };
    let helper = step(
        "cargo".into(),
        vec![
            "build".into(),
            "--release".into(),
            "--manifest-path".into(),
            r.isolate_dir.join("Cargo.toml").display().to_string(),
            "--message-format=json-render-diagnostics".into(),
        ],
        Some(messages.clone()),
    );
    let worker = step(
        release.join("weft-isolate"),
        vec![r.isolate_candidates.display().to_string(), r.left_out_record.display().to_string(), messages.display().to_string()],
        None,
    );
    for cmd in [helper, worker] {
        let code = toolchain.run(&cmd, b.log).await?;
        if code != 0 {
            return Ok(HostBuilt::Failed(format!("`{}` failed with exit code {code}", cmd.program.display())));
        }
    }
    let record = tokio::fs::read(&r.left_out_record)
        .await
        .map_err(|e| anyhow::anyhow!("the build ended without its record of what it left out at {}: {e}", r.left_out_record.display()))?;
    // Judged before anything is put in place, and while the program's turn
    // is held: no other build ever finds a program this one refuses.
    if b.out.whole && !left_nothing_out(&record)? {
        let left = weft_core::builds::LeftOut::parse(&record).map_err(anyhow::Error::msg)?;
        let log = b.log.display().to_string();
        return Ok(HostBuilt::Failed(format!(
            "these packages do not compile, and it must hold every one, so it was not put in place:\n  {}",
            left.packages.iter().map(|p| p.reason(Some(&log))).collect::<Vec<_>>().join("\n  ")
        )));
    }
    let used = used(&messages, &release, &machine.shared_crates()).await?;
    let used = serde_json::to_vec(&used).map_err(|e| anyhow::anyhow!("the record of what the build used: {e}"))?;
    place_bytes(&b.out.dir, USED_FILE, &used).await?;
    place(&b.out.dir, LEFT_OUT_FILE, &r.left_out_record).await?;
    place(&b.out.dir, PROGRAM_FILE, &release.join(&r.binary_name)).await?;
    // The sweep only bounds the cache: the build is done whatever it did.
    // It walks and deletes folders of a compile cache, so it runs off the
    // async threads, which the install's every other call is answered on.
    let swept = {
        let machine = machine.clone();
        off_async(move || sweep(&machine, &release)).await
    };
    if let Err(e) = swept {
        tracing::warn!(target: "weft_platform_local::host_build", error = %format!("{e:#}"), "the compile cache sweep failed; the build is unaffected");
    }
    Ok(HostBuilt::Built(record))
}

/// Run `f`, which reads or walks files, off the async threads.
async fn off_async<T: Send + 'static>(f: impl FnOnce() -> anyhow::Result<T> + Send + 'static) -> anyhow::Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(|e| anyhow::anyhow!("a file step of a build stopped: {e}"))?
}

/// What a build used, off the cargo messages it wrote: its units in
/// `release`, and the folders of `shared` its units were compiled from.
async fn used(messages: &Path, release: &Path, shared: &Path) -> anyhow::Result<Used> {
    let (messages, release, shared) = (messages.to_path_buf(), release.to_path_buf(), shared.to_path_buf());
    off_async(move || {
        let bytes = std::fs::read(&messages).map_err(|e| anyhow::anyhow!("read the build's cargo messages {}: {e}", messages.display()))?;
        Ok(Used { units: crate::cargo_cache::used_units(&bytes, &release)?, crates: crate::cargo_cache::source_folders(&bytes, &shared) })
    })
    .await
}

/// Keep in the cache `release` just built in, and in the seed when no
/// build holds it, only the units some program on the machine was built
/// from ([`Used`]): what any of them would reuse when built again. A
/// program removed from the machine takes its units with it at the next
/// build.
fn sweep(machine: &MachineLayout, release: &Path) -> anyhow::Result<()> {
    let kept = Used::of_programs(machine)?.units;
    crate::cargo_cache::keep_used(release, &kept)?;
    let lock_path = machine.seed_lock();
    if let Some(_seed_lock) = weft_core::file_lock::try_hold(&lock_path).map_err(|e| anyhow::anyhow!("lock {}: {e}", lock_path.display()))? {
        let seed = machine.seed_cache().join("release");
        if seed.is_dir() {
            crate::cargo_cache::keep_used(&seed, &kept)?;
        }
    }
    Ok(())
}

/// Give lane `number`'s cache for the tag `cache_tag` the seed's compiled
/// tree, once: when that cache is not warm yet ([`mark_lane`]) and the seed
/// is whole ([`mark_seed`]). The copy holds the seed's lock, so it never
/// copies a seed while it is compiled. A lane with no whole seed beside it
/// builds from what it holds. A tagged cache is seeded too, as a worker
/// image's keyed cache is from the builder base: what the values leave
/// alone (everything but the crates whose build scripts watch them, and
/// what sits above those) is reused; under `RUSTFLAGS` or `CARGO_PROFILE_*`
/// nothing is, and the sweep after the first build drops the copy.
async fn seed(toolchain: &dyn Toolchain, machine: &MachineLayout, number: u32, cache_tag: Option<&str>, b: &HostBuild<'_>) -> anyhow::Result<()> {
    if machine.lane_mark(number, cache_tag).exists() {
        return Ok(());
    }
    let _seed_lock = crate::lanes::hold(&machine.seed_lock(), || say_wait(b.log, Waiting::Seed, b.on_wait)).await?;
    if !machine.seed_mark().exists() {
        return Ok(());
    }
    let (seed, target) = (machine.seed_cache(), machine.lane_cache(number, cache_tag));
    tokio::fs::create_dir_all(&target).await.map_err(|e| anyhow::anyhow!("create {}: {e}", target.display()))?;
    let copy = HostCommand {
        program: "cp".into(),
        args: vec!["-a".into(), format!("{}/.", seed.display()), target.display().to_string()],
        cwd: target.clone(),
        env: Vec::new(),
        stdout: None,
    };
    let code = toolchain.run(&copy, b.log).await?;
    anyhow::ensure!(code == 0, "copy the compile cache's seed {} into {} failed with exit code {code}", seed.display(), target.display());
    mark_lane(machine, number, cache_tag)
}

/// Write `bytes` to `name` in `dir` the way [`place`] copies a file.
async fn place_bytes(dir: &Path, name: &str, bytes: &[u8]) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(dir).await.map_err(|e| anyhow::anyhow!("create {}: {e}", dir.display()))?;
    let partial = dir.join(format!("{name}.{}.tmp", uuid::Uuid::new_v4().simple()));
    let to = dir.join(name);
    let written = async {
        tokio::fs::write(&partial, bytes).await?;
        tokio::fs::rename(&partial, &to).await
    }
    .await;
    if let Err(e) = written {
        let _ = tokio::fs::remove_file(&partial).await;
        anyhow::bail!("write {}: {e}", to.display());
    }
    Ok(())
}

/// Copy `from` to `name` in `dir`: to a file beside it first, then renamed
/// over it, so a reader never sees half of it.
async fn place(dir: &Path, name: &str, from: &Path) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(dir).await.map_err(|e| anyhow::anyhow!("create {}: {e}", dir.display()))?;
    let partial = dir.join(format!("{name}.{}.tmp", uuid::Uuid::new_v4().simple()));
    let to = dir.join(name);
    let copied = async {
        tokio::fs::copy(from, &partial).await?;
        tokio::fs::rename(&partial, &to).await
    }
    .await;
    if let Err(e) = copied {
        let _ = tokio::fs::remove_file(&partial).await;
        anyhow::bail!("copy {} to {}: {e}", from.display(), to.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every tagged lane cache and its mark go, from each lane no build
    /// holds; a held lane keeps its tagged caches, and the untagged caches
    /// and the seed always stay.
    #[test]
    fn reclaiming_tagged_caches_skips_held_lanes_and_untagged_caches() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        let (a, b) = (Some("0123456789abcdef"), Some("fedcba9876543210"));
        for (number, tag) in [(0, None), (0, a), (0, b), (1, a)] {
            std::fs::create_dir_all(machine.lane_cache(number, tag).join("release")).unwrap();
            mark_lane(&machine, number, tag).unwrap();
        }
        std::fs::create_dir_all(machine.seed_cache()).unwrap();
        mark_seed(&machine).unwrap();
        let held = crate::lanes::Lane::try_take(&machine, 1).unwrap().unwrap();

        let done = reclaim_tagged_caches(&machine).unwrap();
        assert_eq!(done.removed, vec![machine.lane_cache(0, a), machine.lane_cache(0, b)]);
        assert_eq!(done.held, vec![machine.lane_cache(1, a)]);
        for gone in [machine.lane_cache(0, a), machine.lane_mark(0, a), machine.lane_cache(0, b), machine.lane_mark(0, b)] {
            assert!(!gone.exists(), "{}", gone.display());
        }
        for kept in [machine.lane_cache(0, None), machine.lane_mark(0, None), machine.lane_cache(1, a), machine.lane_mark(1, a), machine.seed_cache(), machine.seed_mark()] {
            assert!(kept.exists(), "{}", kept.display());
        }
        assert!(crate::lanes::Lane::try_take(&machine, 0).unwrap().is_some(), "the reclaim lets go of the lane it held");

        drop(held);
        assert_eq!(reclaim_tagged_caches(&machine).unwrap().removed, vec![machine.lane_cache(1, a)]);
    }

    /// The seed is never compiled with a node's `[build.env]`: such a
    /// build is refused, naming the variables and the node types that set
    /// them, before it runs anything.
    #[tokio::test]
    async fn a_seed_build_whose_nodes_set_build_env_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path().join("data"));
        let ctx = dir.path().join("ctx");
        std::fs::create_dir_all(&ctx).unwrap();
        let recipe = HostRecipe {
            crate_dir: ctx.join("crate"),
            isolate_dir: ctx.join("isolate"),
            isolate_candidates: ctx.join("crate/isolate.json"),
            left_out_record: ctx.join("crate/left-out.json"),
            seed_lock: ctx.join("seed.lock"),
            binary_name: "weft-worker".into(),
            build_env: [("RUSTFLAGS".to_string(), "-C target-cpu=native".to_string())].into(),
            build_env_set_by: [("RUSTFLAGS".to_string(), ["Native".to_string(), "Simd".to_string()].into())].into(),
            cache_tag: Some("0123456789abcdef".into()),
        };
        std::fs::write(ctx.join(weft_core::builds::HOST_RECIPE_FILE), serde_json::to_vec(&recipe).unwrap()).unwrap();
        let toolchain = fake::FakeToolchain::default();
        let out = Output { dir: dir.path().join("out"), replace: false, whole: false };
        let refused = compile(&toolchain, &machine, CompileIn::Seed, &ctx, out, &dir.path().join("build.log"), |_| {})
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("[build.env] (RUSTFLAGS, set by Native and Simd)") && refused.contains("standard worker"), "{refused}");
        assert!(toolchain.calls.lock().is_empty(), "nothing ran");
        assert!(!machine.seed_cache().exists() && !machine.seed_mark().exists());
    }
}

#[cfg(test)]
mod toolchain_tests {
    use super::*;

    fn recipe(ctx: &Path) -> HostRecipe {
        HostRecipe {
            crate_dir: ctx.join("crate"),
            isolate_dir: ctx.join("isolate"),
            isolate_candidates: ctx.join("crate/isolate.json"),
            left_out_record: ctx.join("crate/left-out.json"),
            seed_lock: ctx.join("seed.lock"),
            binary_name: "weft-worker".into(),
            build_env: Default::default(),
            build_env_set_by: Default::default(),
            cache_tag: None,
        }
    }

    /// A build whose cargo is not the pinned one (another version, or
    /// none at all) is refused by name before it runs anything.
    #[tokio::test]
    async fn a_build_with_another_cargo_is_refused_by_name() {
        use crate::toolchain_check::CargoAnswer;
        for (answer, names) in [(CargoAnswer::Said("cargo 1.0.0 (Homebrew)".into()), "cargo 1.0.0 (Homebrew)"), (CargoAnswer::Missing, "not on the PATH")] {
            let dir = tempfile::tempdir().unwrap();
            let machine = MachineLayout::new(dir.path().join("data"));
            let ctx = dir.path().join("ctx");
            std::fs::create_dir_all(&ctx).unwrap();
            std::fs::write(ctx.join(weft_core::builds::HOST_RECIPE_FILE), serde_json::to_vec(&recipe(&ctx)).unwrap()).unwrap();
            let toolchain = fake::FakeToolchain::default();
            *toolchain.cargo.lock() = Some(answer);
            let out = Output { dir: dir.path().join("out"), replace: false, whole: false };
            let refused = compile(&toolchain, &machine, CompileIn::Seed, &ctx, out, &dir.path().join("build.log"), |_| {})
                .await
                .unwrap_err()
                .to_string();
            assert!(refused.contains(names) && refused.contains("rustup") && refused.contains("./setup.sh"), "{refused}");
            assert!(toolchain.calls.lock().is_empty(), "nothing ran");
        }
    }

    #[test]
    fn the_build_priority_lever_reads_low_and_normal() {
        assert_eq!(BuildPriority::parse(None).unwrap(), BuildPriority::Low);
        assert_eq!(BuildPriority::parse(Some("low")).unwrap(), BuildPriority::Low);
        assert_eq!(BuildPriority::parse(Some(" normal ")).unwrap(), BuildPriority::Normal);
        let e = BuildPriority::parse(Some("high")).unwrap_err().to_string();
        assert!(e.contains(BUILD_PRIORITY_ENV) && e.contains("`low`") && e.contains("`normal`"), "{e}");
    }

    /// A build command runs behind everything else by default, never
    /// above where this process already is, and as this process does
    /// under `normal`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_build_command_runs_at_low_priority_unless_told_normal() {
        let dir = tempfile::tempdir().unwrap();
        // SAFETY: a read of this process's own niceness.
        let here = unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) };
        for (priority, expected) in [(BuildPriority::Low, here.max(LOW_NICENESS)), (BuildPriority::Normal, here)] {
            let out = dir.path().join("niceness");
            let cmd = HostCommand { program: "nice".into(), args: Vec::new(), cwd: dir.path().to_path_buf(), env: Vec::new(), stdout: Some(out.clone()) };
            assert_eq!(MachineToolchain::new(priority).run(&cmd, &dir.path().join("log")).await.unwrap(), 0);
            assert_eq!(std::fs::read_to_string(&out).unwrap().trim(), expected.to_string(), "{priority:?}");
        }
    }
}

#[cfg(test)]
pub mod fake {
    use super::*;
    use parking_lot::Mutex;

    /// Records every command; answers 0 unless told a program fails, and
    /// writes what a step makes when told to (`makes`).
    #[derive(Default)]
    pub struct FakeToolchain {
        pub calls: Mutex<Vec<HostCommand>>,
        /// What `cargo --version` answers; the pinned cargo when unset.
        pub cargo: Mutex<Option<crate::toolchain_check::CargoAnswer>>,
        fails: Mutex<Vec<PathBuf>>,
        makes: Mutex<Vec<(PathBuf, PathBuf, Vec<u8>)>>,
    }

    impl FakeToolchain {
        /// `program` exits 1.
        pub fn fails(&self, program: impl Into<PathBuf>) {
            self.fails.lock().push(program.into());
        }

        /// When `program` runs, it writes `bytes` to `file`.
        pub fn makes(&self, program: impl Into<PathBuf>, file: impl Into<PathBuf>, bytes: &[u8]) {
            self.makes.lock().push((program.into(), file.into(), bytes.to_vec()));
        }
    }

    #[async_trait]
    impl Toolchain for FakeToolchain {
        async fn run(&self, cmd: &HostCommand, log: &Path) -> anyhow::Result<i32> {
            self.calls.lock().push(cmd.clone());
            std::fs::write(log, format!("ran {}\n", cmd.program.display()))?;
            if let Some(stdout) = &cmd.stdout {
                std::fs::write(stdout, b"")?;
            }
            for (program, file, bytes) in self.makes.lock().iter() {
                if *program == cmd.program {
                    std::fs::create_dir_all(file.parent().unwrap())?;
                    std::fs::write(file, bytes)?;
                }
            }
            Ok(if self.fails.lock().contains(&cmd.program) { 1 } else { 0 })
        }

        async fn cargo(&self, _dir: &Path) -> crate::toolchain_check::CargoAnswer {
            let pinned = || crate::toolchain_check::CargoAnswer::Said(format!("cargo {} (fake)", crate::toolchain_check::pinned_channel()));
            self.cargo.lock().clone().unwrap_or_else(pinned)
        }
    }
}
