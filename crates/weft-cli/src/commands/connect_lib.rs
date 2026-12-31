//! `weft connect-lib`: copy weft's connect library into the project's
//! frontend, so a site's pages can show the same connection pickers the
//! weft editor shows (and an instance's own settings page).
//!
//! The library is plain TypeScript plus Svelte components with relative
//! imports and no dependency of its own beyond Svelte, so it is copied as
//! source, like `weft tangle update` copies Tangle. Not every project has
//! a frontend, which is why `weft new` does not do this.
//!
//! The folder may hold a site's own files beside the library's
//! (`--into front/src/lib`): only the files the library ships are touched
//! (`weft_compiler::project_copies`).

use std::path::{Path, PathBuf};

use anyhow::Result;
use weft_compiler::project_copies::{retired_under, ProjectCopy};

use super::Ctx;

/// Where the library lands unless `--into` says otherwise: the default
/// SvelteKit frontend's `$lib`.
const DEFAULT_INTO: &str = "front/src/lib/weft-connect";

pub async fn install(ctx: Ctx, into: Option<PathBuf>) -> Result<()> {
    let project = ctx.project()?;
    let into = into.unwrap_or_else(|| PathBuf::from(DEFAULT_INTO));
    // Files are written there, so it has to be a folder inside the
    // project: a path climbing out of it could name anything.
    anyhow::ensure!(
        into.components().all(|c| matches!(c, std::path::Component::Normal(_))) && into.components().count() > 0,
        "--into takes a folder inside the project, written relative to its root (`front/src/lib/weft-connect`); got `{}`",
        into.display()
    );
    // One spelling per folder, whatever slashes it was typed with: the
    // record keeps each folder's copy under it.
    let into: PathBuf = into.components().collect();
    let repo = weft_catalog::weft_repo_root()
        .map_err(|e| anyhow::anyhow!("locating the weft checkout for the connect library: {e}"))?;
    let copy = library_copy(&repo.join("packages").join("weft-connect"), &into)?;
    super::project_copies::refresh(&project.root, std::slice::from_ref(&copy))?;
    println!(
        "copied the connect library ({} files) into {}\n  import {{ InstanceDoor }} from '$lib/weft-connect';\n  import {{ DoorSettings }} from '$lib/weft-connect/svelte';\n  import {{ weftPassThrough }} from '$lib/weft-connect/server';\nmount the pass-through at src/routes/weft/[...path]/+server.ts (its README shows the route) and set WEFT_DISPATCHER_URL in the server env: pages call their own site at /weft/..., never the dispatcher\nfor an admin page that sets the program's own connections: `ProgramDoor` and `weftProgramPassThrough`, mounted at /weft-admin and handed your own admin check on every call, with WEFT_CONNECTIONS_KEY from `weft token mint --connections` (its README shows it)\nrun `weft connect-lib` again after updating weft: it brings the library's own files up to date, saves one you edited before replacing it, and leaves every other file in that folder alone",
        copy.file_count(),
        project.root.join(&into).display()
    );
    Ok(())
}

/// The library as it lands in the folder `into` of a project: its README
/// and every source file under `src/` but the tests. `src/index.ts` lands
/// as `index.ts`, so the folder imports as `$lib/weft-connect` the way the
/// package imports as `@weft/connect`.
fn library_copy(package: &Path, into: &Path) -> Result<ProjectCopy> {
    let src = package.join("src");
    anyhow::ensure!(
        src.is_dir(),
        "the connect library is missing in this weft checkout (expected {}); git pull the checkout",
        src.display()
    );
    // A folder called what the library is called is the library's own, so a
    // file in it that the library does not ship is worth naming. Any other
    // folder is the site's, where every such file is somebody's.
    let weft_own: fn(&Path) -> bool = match into.file_name().is_some_and(|name| name == "weft-connect") {
        true => |_| true,
        false => |_| false,
    };
    let copy = ProjectCopy::new(format!("connect-lib:{}", into.display()), |name| name == "node_modules" || name.ends_with(".test.ts"), weft_own)
        .with(into, &src)?
        .with(into.join("README.md"), &package.join("README.md"))?;
    // A file every version of the library had, under a name a site does not
    // pick by itself (it has an `index.ts` of its own).
    let witness = into.join("svelte/ConnectPicker.svelte");
    Ok(copy.once_shipped(witness, retired_under("packages/weft-connect/src/").map(|path| into.join(path))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn package() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packages/weft-connect")
    }

    fn put(root: &Path, path: &str, text: &str) {
        let full = root.join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, text).unwrap();
    }

    #[test]
    fn the_library_ships_its_sources_and_readme_but_not_its_tests() {
        let site = tempfile::tempdir().unwrap();
        let copy = library_copy(&package(), Path::new(DEFAULT_INTO)).unwrap();
        super::super::project_copies::refresh(site.path(), &[copy]).unwrap();
        let lib = site.path().join(DEFAULT_INTO);
        for file in ["README.md", "index.ts", "svelte/DoorSettings.svelte"] {
            assert!(lib.join(file).is_file(), "{file}");
        }
        assert!(package().join("src/core/socket.test.ts").is_file(), "the package has a test to leave out");
        assert!(lib.join("core/socket.ts").is_file());
        assert!(!lib.join("core/socket.test.ts").exists());
    }

    /// `--into front/src/lib` names a folder the site keeps its own code
    /// in: that code stays, unnamed, and only the library's files move.
    #[test]
    fn a_folder_that_holds_the_sites_own_code_keeps_it() {
        let site = tempfile::tempdir().unwrap();
        put(site.path(), "front/src/lib/api.ts", "the site's");
        put(site.path(), "front/src/lib/svelte/Mine.svelte", "the site's");
        put(site.path(), "front/src/lib/index.ts", "the site's");
        // A path the library once shipped.
        put(site.path(), "front/src/lib/svelte/MemberSettings.svelte", "the site's");
        let copy = || library_copy(&package(), Path::new("front/src/lib")).unwrap();
        let leftovers = super::super::project_copies::refresh(site.path(), &[copy()]).unwrap();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        let read = |path: &str| std::fs::read_to_string(site.path().join(path)).unwrap();
        assert_eq!(read("front/src/lib/api.ts"), "the site's");
        assert_eq!(read("front/src/lib/svelte/Mine.svelte"), "the site's");
        assert_eq!(read("front/src/lib/svelte/MemberSettings.svelte"), "the site's");
        assert_ne!(read("front/src/lib/index.ts"), "the site's");
        let saved: Vec<_> = std::fs::read_dir(site.path().join(".weft/replaced")).unwrap().map(|e| e.unwrap().path()).collect();
        assert_eq!(saved.len(), 1);
        assert_eq!(std::fs::read_to_string(saved[0].join("front/src/lib/index.ts")).unwrap(), "the site's");
    }

    /// A copy made before weft noted what it wrote: the page the library
    /// dropped since is taken out, and today's files say it was there.
    #[test]
    fn a_page_the_library_dropped_goes_from_an_older_copy() {
        let site = tempfile::tempdir().unwrap();
        let refresh = || super::super::project_copies::refresh(site.path(), &[library_copy(&package(), Path::new(DEFAULT_INTO)).unwrap()]).unwrap();
        refresh();
        std::fs::remove_file(site.path().join(weft_compiler::project_copies::RECORD_FILE)).unwrap();
        let dropped = format!("{DEFAULT_INTO}/svelte/MemberSettings.svelte");
        put(site.path(), &dropped, "an older weft's");
        assert!(refresh().is_empty());
        assert!(!site.path().join(&dropped).exists());
    }

    /// Two sites in one project each keep their own copy: refreshing one
    /// never takes the other's files for dropped ones.
    #[test]
    fn two_folders_each_keep_their_copy() {
        let site = tempfile::tempdir().unwrap();
        for into in ["a/weft-connect", "b/weft-connect", "a/weft-connect"] {
            super::super::project_copies::refresh(site.path(), &[library_copy(&package(), Path::new(into)).unwrap()]).unwrap();
        }
        assert!(site.path().join("a/weft-connect/index.ts").is_file());
        assert!(site.path().join("b/weft-connect/index.ts").is_file());
    }
}
