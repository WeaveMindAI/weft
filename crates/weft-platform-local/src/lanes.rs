//! The machine's compile lanes: how many host builds compile side by side.
//!
//! Cargo locks a target folder for a whole build, so one compile cache
//! for the machine would make every build wait for the one before it. Each
//! lane keeps a compile cache of its own (`MachineLayout::lane_cache`, one
//! per set of `[build.env]` values and the node types that set them), held
//! by one build at a time through a lock file (`MachineLayout::lane_lock`):
//! every weft process on the machine (each install's runtime, every CLI)
//! picks from the same lock files, so no two builds ever compile in one
//! lane, and a sweep can tell a lane in use from one free to clean.
//! The seed every lane starts from has a lock of its own
//! (`MachineLayout::seed_lock`), held while it is compiled and while a
//! lane copies it. And each program being compiled has one
//! ([`ProgramTurn`]), so two builds of the same program are one compile.
//! A build takes them in this order: its program, its lane, the seed.

use std::path::{Path, PathBuf};

use crate::layout::MachineLayout;

/// How many lanes a machine has when nobody says otherwise. Each keeps a
/// compile cache of its own (about 2GB), so this is also how many of
/// those are kept.
pub const DEFAULT_COMPILE_LANES: u32 = 4;

/// Overrides [`DEFAULT_COMPILE_LANES`]: more for a machine that builds
/// many projects at once (and has the disk), 1 to keep a single cache.
/// Read by every weft process from its own environment; `weft daemon
/// start` hands it on to the install's runtime.
pub const COMPILE_LANES_ENV: &str = "WEFT_COMPILE_LANES";

/// How long a wait for a lock waits between looks. Looking, never blocking
/// on the lock: a blocked thread outlives the wait that wanted it, and the
/// runtime could not stop until the other build ended.
const LANE_WAIT: std::time::Duration = std::time::Duration::from_millis(250);

/// How many lanes this machine has: [`COMPILE_LANES_ENV`] from this
/// process's environment, or [`DEFAULT_COMPILE_LANES`].
pub fn lane_count() -> anyhow::Result<u32> {
    parse_lane_count(std::env::var(COMPILE_LANES_ENV).ok().as_deref())
}

/// [`lane_count`] from the variable's value.
pub fn parse_lane_count(raw: Option<&str>) -> anyhow::Result<u32> {
    match raw {
        None => Ok(DEFAULT_COMPILE_LANES),
        Some(raw) => match raw.trim().parse::<u32>() {
            Ok(n) if n >= 1 => Ok(n),
            _ => anyhow::bail!("{COMPILE_LANES_ENV}={raw:?}: expected a whole number of at least 1"),
        },
    }
}

/// One of the machine's compile lanes, held (an exclusive lock on its
/// file) until dropped.
#[derive(Debug)]
pub struct Lane {
    number: u32,
    _lock: std::fs::File,
}

impl Lane {
    pub fn number(&self) -> u32 {
        self.number
    }

    /// Lane `number` if no build holds it right now, `None` when one does.
    pub fn try_take(machine: &MachineLayout, number: u32) -> anyhow::Result<Option<Self>> {
        let path = machine.lane_lock(number);
        let lock = weft_core::file_lock::try_hold(&path).map_err(|e| anyhow::anyhow!("lock compile lane {number} ({}): {e}", path.display()))?;
        Ok(lock.map(|_lock| Self { number, _lock }))
    }

    /// The first of `lanes` lanes no build holds, `None` when every one is
    /// held.
    pub fn first_free(machine: &MachineLayout, lanes: u32) -> anyhow::Result<Option<Self>> {
        for number in 0..lanes {
            if let Some(lane) = Self::try_take(machine, number)? {
                return Ok(Some(lane));
            }
        }
        Ok(None)
    }

    /// The first free lane of `lanes`, waiting for one to free up when
    /// every one is held, after saying `on_wait` once.
    pub async fn take(machine: &MachineLayout, lanes: u32, on_wait: impl FnOnce()) -> anyhow::Result<Self> {
        let mut say = once(on_wait);
        loop {
            if let Some(lane) = Self::first_free(machine, lanes)? {
                return Ok(lane);
            }
            say();
            tokio::time::sleep(LANE_WAIT).await;
        }
    }
}

/// One program's turn to be compiled, held by the one build compiling it:
/// whoever else wants the same program waits here, then finds it there.
/// Its lock file goes with the turn, so the machine keeps none for the
/// programs it once compiled.
#[derive(Debug)]
pub struct ProgramTurn {
    path: PathBuf,
    _lock: std::fs::File,
}

impl ProgramTurn {
    /// The turn of the program compiled into `dir`, waiting while another
    /// build has it, after saying `on_wait` once.
    pub async fn take(machine: &MachineLayout, dir: &Path, on_wait: impl FnOnce()) -> anyhow::Result<Self> {
        let path = machine.program_lock(dir);
        let mut say = once(on_wait);
        loop {
            let lock = hold(&path, &mut say).await?;
            // The build that had the turn may have removed the file between
            // this one's opening and locking it, and nobody else can find
            // that one: only the file at the path is the turn.
            if is_the_file_at(&lock, &path)? {
                return Ok(Self { path, _lock: lock });
            }
        }
    }
}

impl Drop for ProgramTurn {
    /// Removed while still held, so nobody can hold the file this removes.
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_file(&self.path) {
            tracing::warn!(target: "weft_platform_local::lanes", error = %e, "could not remove the empty lock file {}; it blocks nothing", self.path.display());
        }
    }
}

/// Whether the open file `file` is the one at `path` right now.
fn is_the_file_at(file: &std::fs::File, path: &Path) -> anyhow::Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    let failed = |e: std::io::Error| anyhow::anyhow!("read {}: {e}", path.display());
    let held = file.metadata().map_err(failed)?;
    match std::fs::metadata(path) {
        Ok(there) => Ok((there.dev(), there.ino()) == (held.dev(), held.ino())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(failed(e)),
    }
}

/// Every compile cache on the machine, held: each lane (the ones this
/// machine counts and any other a cache is there for), then the seed,
/// waiting for the builds in them to end, after saying `on_wait` once.
/// What every build compiles from can be dropped while these are held.
///
/// The lanes come before the seed because a build takes them in that
/// order (its lane, then the seed to copy it), so the two never wait on
/// each other: taking the seed first would hold it while a build holding
/// its lane waits for the seed.
pub async fn hold_every_cache(machine: &MachineLayout, on_wait: impl FnOnce()) -> anyhow::Result<Vec<std::fs::File>> {
    let mut lanes: std::collections::BTreeSet<u32> = (0..lane_count()?).collect();
    match std::fs::read_dir(machine.compile_caches()) {
        Ok(entries) => lanes.extend(entries.filter_map(Result::ok).filter_map(|e| Some(MachineLayout::lane_cache_of(e.file_name().to_str()?)?.0))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => anyhow::bail!("read {}: {e}", machine.compile_caches().display()),
    }
    let mut say = once(on_wait);
    let mut held = Vec::new();
    for number in lanes {
        held.push(hold(&machine.lane_lock(number), &mut say).await?);
    }
    held.push(hold(&machine.seed_lock(), &mut say).await?);
    Ok(held)
}

/// `say`, said by whichever wait comes first and never again.
fn once(say: impl FnOnce()) -> impl FnMut() {
    let mut say = Some(say);
    move || {
        if let Some(say) = say.take() {
            say();
        }
    }
}

/// Hold the lock at `path`, waiting while another weft process holds it,
/// after saying `on_wait` once. A wait dropped halfway leaves nothing
/// behind ([`LANE_WAIT`]).
pub async fn hold(path: &Path, on_wait: impl FnOnce()) -> anyhow::Result<std::fs::File> {
    let mut say = once(on_wait);
    loop {
        // Opened again at each look, so a lock file its holder removed is
        // never the one waited for.
        if let Some(lock) = weft_core::file_lock::try_hold(path).map_err(|e| anyhow::anyhow!("lock {}: {e}", path.display()))? {
            return Ok(lock);
        }
        say();
        tokio::time::sleep(LANE_WAIT).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lane_count_is_the_variable_or_four() {
        assert_eq!(parse_lane_count(None).unwrap(), DEFAULT_COMPILE_LANES);
        assert_eq!(parse_lane_count(Some(" 8 ")).unwrap(), 8);
        for bad in ["0", "-1", "many", ""] {
            let e = parse_lane_count(Some(bad)).unwrap_err().to_string();
            assert!(e.contains(COMPILE_LANES_ENV), "{bad}: {e}");
        }
    }

    /// One build at a time has a program's turn, another program's is free
    /// meanwhile, and the lock file goes with the turn, the waiter then
    /// holding one that is really there.
    #[tokio::test]
    async fn a_programs_turn_is_one_builds_and_leaves_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        let (abc, def) = (machine.workers().join("abc"), machine.workers().join("def"));
        let first = ProgramTurn::take(&machine, &abc, || {}).await.unwrap();
        ProgramTurn::take(&machine, &def, || panic!("another program waits for nothing")).await.unwrap();

        let (said, waiting) = tokio::sync::oneshot::channel();
        let second = tokio::spawn({
            let (machine, abc) = (machine.clone(), abc.clone());
            async move { ProgramTurn::take(&machine, &abc, move || said.send(()).unwrap()).await }
        });
        waiting.await.unwrap();
        drop(first);
        let second = second.await.unwrap().unwrap();
        assert!(weft_core::file_lock::try_hold(&machine.program_lock(&abc)).unwrap().is_none(), "the waiter holds the file at the path");
        drop(second);
        assert!(!machine.program_lock(&abc).exists() && !machine.program_lock(&def).exists());
    }

    /// A build stopped while it waits (its install stopping) holds nothing
    /// back: the runtime ends at once, though the lock is still held.
    #[test]
    fn a_wait_that_is_stopped_never_keeps_its_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        let program = machine.workers().join("abc");
        let _held = [machine.program_lock(&program), machine.seed_lock()].map(|path| weft_core::file_lock::try_hold(&path).unwrap().unwrap());
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (said, waiting) = std::sync::mpsc::channel();
        let turn = runtime.spawn({
            let (machine, said) = (machine.clone(), said.clone());
            async move { ProgramTurn::take(&machine, &program, move || said.send(()).unwrap()).await.map(drop) }
        });
        let seed = runtime.spawn(async move { hold(&machine.seed_lock(), move || said.send(()).unwrap()).await.map(drop) });
        for _ in 0..2 {
            waiting.recv().unwrap();
        }
        turn.abort();
        seed.abort();
        let (ended, stopped) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(runtime);
            let _ = ended.send(());
        });
        stopped.recv_timeout(std::time::Duration::from_secs(10)).expect("the runtime stops while the locks are held");
    }

    /// Holding every cache holds the seed, each counted lane and any
    /// other lane a cache is there for, tagged or not.
    #[tokio::test]
    async fn holding_every_cache_holds_each_lane_and_the_seed() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        std::fs::create_dir_all(machine.lane_cache(9, None)).unwrap();
        std::fs::create_dir_all(machine.lane_cache(7, Some("0123456789abcdef"))).unwrap();
        let held = hold_every_cache(&machine, || {}).await.unwrap();
        for number in [0, 7, 9] {
            assert!(Lane::try_take(&machine, number).unwrap().is_none(), "lane {number} is held");
        }
        assert!(weft_core::file_lock::try_hold(&machine.seed_lock()).unwrap().is_none(), "the seed is held");
        drop(held);
        assert!(Lane::try_take(&machine, 9).unwrap().is_some());
    }

    /// A cleanup waiting for a build's lane leaves the seed free, so the
    /// build (holding its lane, then wanting the seed to copy it) goes on
    /// and the cleanup gets everything once it ends.
    #[tokio::test]
    async fn holding_every_cache_never_takes_the_seed_a_lane_build_waits_for() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        let lane = Lane::try_take(&machine, 0).unwrap().unwrap();
        let waits = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cleanup = tokio::spawn({
            let (machine, waits) = (machine.clone(), waits.clone());
            async move { hold_every_cache(&machine, move || waits.store(true, std::sync::atomic::Ordering::SeqCst)).await.map(|held| held.len()) }
        });
        while !waits.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let seed = weft_core::file_lock::try_hold(&machine.seed_lock()).unwrap();
        assert!(seed.is_some(), "the build holding its lane takes the seed");
        drop(seed);
        drop(lane);
        assert!(cleanup.await.unwrap().unwrap() > 1, "the cleanup holds every lane and the seed once the build let go");
    }

    /// A build takes the first lane nobody holds; a lane comes back free
    /// once its holder lets go; with every lane held there is none.
    #[test]
    fn a_build_takes_the_first_free_lane() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        let first = Lane::first_free(&machine, 2).unwrap().unwrap();
        assert_eq!(first.number(), 0);
        let second = Lane::first_free(&machine, 2).unwrap().unwrap();
        assert_eq!(second.number(), 1);
        assert!(Lane::first_free(&machine, 2).unwrap().is_none(), "both held");
        assert!(Lane::try_take(&machine, 1).unwrap().is_none());
        drop(first);
        assert_eq!(Lane::first_free(&machine, 2).unwrap().unwrap().number(), 0, "free again once let go");
    }

    /// A build waits politely for a lane, saying so once, and takes the
    /// one let go of.
    #[tokio::test]
    async fn a_build_waits_for_a_lane_and_says_so_once() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path());
        let held = Lane::first_free(&machine, 1).unwrap().unwrap();
        let said = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waiting = tokio::spawn({
            let (machine, said) = (machine.clone(), said.clone());
            async move { Lane::take(&machine, 1, move || { said.fetch_add(1, std::sync::atomic::Ordering::SeqCst); }).await.unwrap().number() }
        });
        while said.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        drop(held);
        assert_eq!(waiting.await.unwrap(), 0);
        assert_eq!(said.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
