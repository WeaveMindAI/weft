//! `weft catalog update`: bring the project's base node catalog
//! (`nodes/base_catalog/`) up to date with the installed weft's bundled
//! catalog. And the install's preload of that same catalog into its
//! tenant's assets.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use super::Ctx;

pub async fn update(ctx: Ctx) -> Result<()> {
    let project = ctx.project()?;
    let copy = weft_compiler::project::base_catalog_copy().map_err(|e| anyhow::anyhow!("update base catalog: {e}"))?;
    let leftovers = super::project_copies::refresh(&project.root, &[copy]).context("update base catalog")?;
    let dest = weft_compiler::project::base_catalog_dir(&project.root);
    println!("re-synced base catalog at {} from the installed weft", dest.display());
    // The files are up to date by now, so a catalog that cannot be read is
    // said, and is no failure of the update.
    match broken_by(&project.root, &leftovers) {
        Ok(lines) => lines.iter().for_each(|line| println!("{line}")),
        Err(e) => println!("could not check whether those files keep nodes from loading: {e:#}"),
    }
    Ok(())
}

/// One line per leftover that reaches nodes weft ships: one that keeps
/// them from loading (a node whose type two folders now declare, so
/// neither one loads until it is gone), and a `.rs` at the root of a
/// package, which is compiled with every node in it.
fn broken_by(root: &Path, leftovers: &[PathBuf]) -> Result<Vec<String>> {
    if leftovers.is_empty() {
        return Ok(Vec::new());
    }
    let catalog = weft_compiler::build::build_project_catalog(root).map_err(|e| anyhow::anyhow!("{e}"))?;
    let mut lines = Vec::new();
    for leftover in leftovers {
        let full = root.join(leftover);
        for problem in catalog.problems() {
            if problem.error.paths().iter().any(|path| path.starts_with(&full)) {
                lines.push(format!(
                    "{} keeps nodes from loading, so a program using them does not build: {}. Delete it, or, \
                     if you added it, move it out of {} and give it a name of its own",
                    leftover.display(),
                    problem.error,
                    weft_compiler::project::base_catalog_dir(Path::new("")).display(),
                ));
            }
        }
        if let Some(package) = catalog.packages().find(|package| package.shared_rs.contains(&full)) {
            lines.push(format!(
                "{} is compiled into every node of the package {}, so if it does not compile, none of them builds. \
                 Delete it unless you added it",
                leftover.display(),
                package.name,
            ));
        }
    }
    Ok(lines)
}

/// `weft catalog preload`: [`preload_standard_library`] on the install
/// this command names, with its stored key or one piped in.
pub async fn preload(ctx: Ctx, key_stdin: bool) -> Result<()> {
    let client = ctx.client_keyed(key_stdin).context("nothing was preloaded")?;
    let (url, _) = ctx.install_access()?;
    preload_standard_library(&client).await.with_context(|| format!("store the standard library in {url}"))?;
    println!("{url} holds this weft's standard library");
    Ok(())
}

/// Store the installed standard library in the tenant's assets, so the
/// first version of the first project finds every `nodes/base_catalog/`
/// file already stored and uploads none of it. The files are exactly the
/// ones `weft new` seeds, published the way a folder's files are
/// (hashed, verified, and only what the tenant lacks is sent), so a re-run
/// stores nothing new. Until a project references them they sit on the
/// store's ordinary countdown, like any upload nothing references yet.
pub async fn preload_standard_library(client: &crate::client::DispatcherClient) -> Result<()> {
    let seeded = tempfile::tempdir().context("make a folder to lay the standard library out in")?;
    weft_compiler::project::seed_base_catalog(seeded.path())
        .map_err(|e| anyhow::anyhow!("lay out the installed standard library: {e}"))?;
    let paths = weft_assets::tree::covered_paths(seeded.path())?;
    let source = super::assets::DiskSource::new(seeded.path().to_path_buf());
    let store = super::assets::DispatcherStore::new(client);
    weft_assets::publish_files(&paths, &source, &store).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shared_file_left_in_a_package_is_named_with_what_it_reaches() {
        let project = tempfile::tempdir().unwrap();
        let file = PathBuf::from("nodes/base_catalog/bailey/extra.rs");
        std::fs::create_dir_all(project.path().join("nodes/base_catalog/bailey")).unwrap();
        std::fs::write(project.path().join(&file), "pub fn extra() {}\n").unwrap();
        let copy = weft_compiler::project::base_catalog_copy().unwrap();
        let leftovers = super::super::project_copies::refresh(project.path(), &[copy]).unwrap();
        assert_eq!(leftovers, vec![file]);
        let lines = broken_by(project.path(), &leftovers).unwrap();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("nodes/base_catalog/bailey/extra.rs is compiled into every node of the package bailey"), "{lines:?}");
    }

    /// A second copy of a shipped node, in a folder weft never shipped it
    /// in: the update leaves it, and says that folder is why the node does
    /// not load.
    #[test]
    fn a_second_copy_of_a_shipped_node_is_named_as_what_to_delete() {
        let project = tempfile::tempdir().unwrap();
        let old = project.path().join("nodes/base_catalog/words/text");
        std::fs::create_dir_all(&old).unwrap();
        let shipped = weft_catalog::stdlib_root().unwrap().join("basic/text");
        for file in ["metadata.json", "mod.rs"] {
            std::fs::copy(shipped.join(file), old.join(file)).unwrap();
        }
        let copy = weft_compiler::project::base_catalog_copy().unwrap();
        let leftovers = super::super::project_copies::refresh(project.path(), &[copy]).unwrap();
        assert_eq!(leftovers, vec![PathBuf::from("nodes/base_catalog/words")]);
        let lines = broken_by(project.path(), &leftovers).unwrap();
        assert!(!lines.is_empty());
        assert!(lines.iter().all(|line| line.starts_with("nodes/base_catalog/words keeps nodes from loading")), "{lines:?}");
        std::fs::remove_dir_all(project.path().join("nodes/base_catalog/words")).unwrap();
        let catalog = weft_compiler::build::build_project_catalog(project.path()).unwrap();
        assert!(catalog.problems().is_empty(), "{:?}", catalog.problems());
    }
}
