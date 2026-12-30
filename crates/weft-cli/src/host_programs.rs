//! The programs this CLI compiles on the machine: the standard worker (for
//! every install on the machine, and the release's prebuilt asset) and a
//! package's node-test server. Both compile through
//! `weft_platform_local::host_build::compile`, the one compile an install's
//! own worker builds go through too, in the machine's compile lanes.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use weft_platform_local::host_build::{self, CompileIn, HostBuilt, Toolchain};
use weft_platform_local::images::Program;
use weft_platform_local::{InstallLayout, MachineLayout, MachineToolchain};

/// Compile the host build `staged` on this machine into `out_dir`, in
/// `cache`, with its output in `log` (written fresh): the standard worker,
/// or a node package's test server. Says so on stderr while every lane, or
/// the seed, is held by another build.
pub(crate) async fn compile(
    staged: &weft_compiler::build::StagedImageBuild,
    out_dir: PathBuf,
    log: &Path,
    cache: CompileIn,
) -> Result<HostBuilt> {
    compile_on(&MachineToolchain::from_env()?, &MachineLayout::here(), staged, out_dir, log, cache).await
}

/// [`compile`] with the toolchain and the machine's folders given.
async fn compile_on(
    toolchain: &dyn Toolchain,
    machine: &MachineLayout,
    staged: &weft_compiler::build::StagedImageBuild,
    out_dir: PathBuf,
    log: &Path,
    cache: CompileIn,
) -> Result<HostBuilt> {
    let waiting = match cache {
        CompileIn::Seed => "waiting for another weft compiling the standard worker on this machine",
        CompileIn::Lane { .. } => "every compile lane of this machine is busy with other builds; waiting for one (WEFT_COMPILE_LANES sets how many)",
    };
    host_build::compile(
        toolchain,
        machine,
        cache,
        &staged.build_context,
        out_dir,
        log,
        move || eprintln!("{waiting}"),
    )
    .await
}

/// A free compile lane of this machine's (`weft_platform_local::lanes`).
pub(crate) fn any_lane() -> Result<CompileIn> {
    Ok(CompileIn::Lane { lanes: weft_platform_local::lanes::lane_count()? })
}

/// The standard worker as a program on this machine (a local install's
/// workers run as processes): its folder in the machine's workers folder,
/// named by `hash` (the stock worker's binary hash,
/// `weft_compiler::build::stock_binary_hash` of a host build). When it is
/// missing (or with `rebuild`) it is made from the release's prebuilt
/// program when setup unpacked it there, else compiled on the machine in
/// the seed every compile lane starts from, so a project with nodes of its
/// own compiles only those. Answers its ref (`weft-worker:<hash>`), the one
/// every install's builds name it by: a project whose nodes are all the
/// standard library's finds it there and compiles nothing.
pub async fn ensure_standard_program(install: &weft_core::infra::Install, hash: &str, rebuild: bool) -> Result<String> {
    let image = weft_compiler::build::worker_image_tag(hash);
    let machine = MachineLayout::here();
    let workers = machine.workers();
    let program = Program::Worker(hash);
    if !rebuild && program.file(&workers).is_file() {
        return Ok(image);
    }
    let (_stock, staged) = stage_standard_program()?;
    anyhow::ensure!(
        staged.content_hash == hash,
        "the standard worker staged as {}, where its hash says {hash}; the stock hash and the stock build disagree",
        staged.content_hash
    );
    let log = InstallLayout::new(install.dir()).build_log(&image);
    eprintln!("compiling the standard worker on this machine, once per weft version (its log: {})", log.display());
    compile_standard_program(&MachineToolchain::from_env()?, &machine, &staged, &log).await?;
    Ok(image)
}

/// `weft build-standard-worker --out <file>`: the standard worker
/// compiled on this machine, packed as one gzipped tar (`worker`,
/// `left-out.json`, and `hash`, its binary hash), the asset the release
/// publishes per machine type and setup.sh unpacks into the machine's
/// workers folder.
// SYNC: the asset's layout <-> setup.sh (install_prebuilt_standard_worker), .github/actions/build-standard-worker
pub async fn pack_standard_program(out: &Path) -> Result<()> {
    let (_stock, staged) = stage_standard_program()?;
    pack(&MachineToolchain::from_env()?, &MachineLayout::here(), &staged, out).await?;
    println!("{}", staged.content_hash);
    Ok(())
}

/// Compile `staged` and pack it into `out`. It is compiled into its folder
/// in the machine's workers folder, as any standard worker is: the sweep
/// that ends a compile keeps in the seed only what the programs there were
/// built from, so a program compiled anywhere else leaves the seed empty,
/// and the release, which carries the seed from one run to the next,
/// would compile every dependency again each time.
async fn pack(toolchain: &dyn Toolchain, machine: &MachineLayout, staged: &weft_compiler::build::StagedImageBuild, out: &Path) -> Result<()> {
    let packing = tempfile::tempdir()?;
    let log = packing.path().join("build.log");
    let folder = compile_standard_program(toolchain, machine, staged, &log).await.inspect_err(|_| {
        if let Ok(text) = std::fs::read_to_string(&log) {
            eprintln!("{text}");
        }
    })?;
    std::fs::write(packing.path().join("hash"), &staged.content_hash)?;
    let status = tokio::process::Command::new("tar")
        .arg("-czf")
        .arg(out)
        .arg("-C")
        .arg(&folder)
        .args([host_build::PROGRAM_FILE, host_build::LEFT_OUT_FILE])
        .arg("-C")
        .arg(packing.path())
        .arg("hash")
        .status()
        .await
        .context("run tar")?;
    anyhow::ensure!(status.success(), "tar of the standard worker failed ({status})");
    Ok(())
}

/// The stock project staged as a host build. The project's own folder (a
/// temporary one) holds the staged build, so the two go together: the
/// build is read while the project is kept.
fn stage_standard_program() -> Result<(weft_compiler::build::StockProject, weft_compiler::build::StagedImageBuild)> {
    let stock = weft_compiler::build::StockProject::materialize()?;
    let packaging = MachineLayout::here().host_packaging();
    let staged = tokio::task::block_in_place(|| {
        weft_compiler::build::build_project(
            &stock.project,
            &stock.compiled,
            &stock.catalog,
            weft_compiler::CompileFs::disk(&stock.project.root),
            &packaging,
            weft_core::builds::NodeSet::Full,
            &weft_compiler::hash::DISK,
        )
    })?;
    Ok((stock, staged))
}

/// Compile `staged` in the machine's seed cache into its folder in the
/// machine's workers folder, with its output in `log`; answers the folder.
/// It must leave nothing out: every install uses it as
/// built, reading no record of it, so a stock node that does not compile
/// fails it here, naming the package, and the program the compile already
/// placed there is removed, so no later start finds it there and
/// runs it short of a package. The folder stays, with the holds other
/// installs have on it: theirs build it again too. Whole, the seed is marked so
/// every lane's cache may start from it (`host_build::compile`).
async fn compile_standard_program(
    toolchain: &dyn Toolchain,
    machine: &MachineLayout,
    staged: &weft_compiler::build::StagedImageBuild,
    log: &Path,
) -> Result<PathBuf> {
    let out_dir = Program::Worker(&staged.content_hash).dir(&machine.workers());
    match compile_on(toolchain, machine, staged, out_dir.clone(), log, CompileIn::Seed).await? {
        HostBuilt::Built(record) => {
            let record = weft_core::builds::LeftOut::parse(&record).map_err(anyhow::Error::msg)?;
            if !record.is_empty() {
                let program = out_dir.join(host_build::PROGRAM_FILE);
                let kept = match std::fs::remove_file(&program) {
                    Ok(()) => "so it was not kept".to_string(),
                    Err(e) => format!("and it could not be removed ({e}); delete {} by hand", program.display()),
                };
                anyhow::bail!(
                    "the standard worker left packages out because they did not compile, {kept}:\n  {}",
                    record.packages.iter().map(|p| p.reason(Some(&log.display().to_string()))).collect::<Vec<_>>().join("\n  ")
                );
            }
            Ok(out_dir)
        }
        HostBuilt::Failed(reason) => anyhow::bail!("the standard worker did not compile: {reason}\nits log: {}", log.display()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::builds::{BuildRecipe, HostRecipe};
    use weft_platform_local::host_build::HostCommand;
    use weft_platform_local::toolchain_check::{pinned_channel, CargoAnswer};

    const USED: &str = "00000000000000a1";
    const SUPERSEDED: &str = "00000000000000b2";

    /// A unit's folder in the seed, as cargo writes it.
    fn unit(machine: &MachineLayout, hash: &str) -> PathBuf {
        machine.seed_cache().join("release/build/some-dep").join(hash)
    }

    /// Compiles nothing: `cargo` says the build used the unit [`USED`],
    /// and the isolate helper leaves a program and an empty record.
    struct FakeToolchain {
        machine: MachineLayout,
        recipe: HostRecipe,
    }

    #[async_trait::async_trait]
    impl Toolchain for FakeToolchain {
        async fn run(&self, cmd: &HostCommand, _log: &Path) -> Result<i32> {
            if cmd.program == Path::new("cargo") {
                let lib = unit(&self.machine, USED).join("out/libsome_dep.rlib");
                let messages = cmd.stdout.as_ref().expect("cargo's messages go to a file");
                std::fs::write(messages, serde_json::json!({ "filenames": [lib] }).to_string())?;
            } else {
                std::fs::write(&self.recipe.left_out_record, r#"{"packages":[]}"#)?;
                std::fs::write(self.machine.seed_cache().join("release").join(&self.recipe.binary_name), "the program")?;
            }
            Ok(0)
        }

        async fn cargo(&self, _dir: &Path) -> CargoAnswer {
            CargoAnswer::Said(format!("cargo {} (fake)", pinned_channel()))
        }
    }

    /// Packing the standard worker leaves in the seed what it was compiled
    /// from (what the release keeps for its next run) and nothing older,
    /// and the pack holds exactly the files setup.sh reads.
    #[tokio::test]
    async fn packing_the_standard_worker_keeps_its_compiled_units_in_the_seed() {
        let dir = tempfile::tempdir().unwrap();
        let machine = MachineLayout::new(dir.path().join("data"));
        let ctx = dir.path().join("ctx");
        let recipe = HostRecipe {
            crate_dir: ctx.join("crate"),
            isolate_dir: ctx.join("isolate"),
            isolate_candidates: ctx.join("isolate.json"),
            left_out_record: ctx.join("left-out-record.json"),
            seed_lock: ctx.join("seed.lock"),
            binary_name: "weft-worker".into(),
            build_env: Default::default(),
            build_env_set_by: Default::default(),
            cache_tag: None,
        };
        for made in [&recipe.crate_dir, &recipe.isolate_dir, &unit(&machine, USED), &unit(&machine, SUPERSEDED)] {
            std::fs::create_dir_all(made).unwrap();
        }
        std::fs::write(&recipe.seed_lock, "").unwrap();
        std::fs::write(ctx.join(weft_core::builds::HOST_RECIPE_FILE), serde_json::to_vec(&recipe).unwrap()).unwrap();
        let staged = weft_compiler::build::StagedImageBuild {
            hold: None,
            build_context: ctx,
            content_hash: "abc123".into(),
            recipe: BuildRecipe::Host,
            node_needs: Default::default(),
        };
        let out = dir.path().join("weft-worker-test");

        pack(&FakeToolchain { machine: machine.clone(), recipe }, &machine, &staged, &out).await.unwrap();

        assert!(unit(&machine, USED).is_dir(), "what the worker was compiled from stays in the seed");
        assert!(!unit(&machine, SUPERSEDED).exists(), "what it was not goes");
        let tar = |args: &[&str]| {
            let done = std::process::Command::new("tar").args(args).arg(&out).output().unwrap();
            assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
            String::from_utf8(done.stdout).unwrap()
        };
        assert_eq!(tar(&["-tzf"]), "worker\nleft-out.json\nhash\n");
        assert_eq!(tar(&["-xzO", "-f"]), "the program{\"packages\":[]}abc123");
    }
}
