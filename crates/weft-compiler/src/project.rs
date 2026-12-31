//! Project loader. Reads `weft.toml`, resolves paths, walks the
//! project directory.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{BuildError, BuildResult};
#[cfg(feature = "build")]
use crate::project_copies::{retired_under, ProjectCopy, Refresh};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectManifest {
    pub package: PackageSection,
    /// The weft installs this project deploys to, by name
    /// (`[targets.prod] url = "https://..."`). Shared by the team, so
    /// committed; the credential for each lives in the person's own
    /// `~/.config/weft/credentials.toml`, never here. `local` is always
    /// a target (the machine's own install) and may be overridden here.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub targets: BTreeMap<String, TargetSection>,
    #[serde(default)]
    pub build: BuildSection,
    /// `[runs]`: what holds for every run of the project that does not say
    /// otherwise.
    #[serde(default, skip_serializing_if = "RunsSection::is_empty")]
    pub runs: RunsSection,
    /// `[triggers]`: the limits every trigger of the project has unless its
    /// own inputs set them.
    #[serde(default, skip_serializing_if = "TriggersSection::is_empty")]
    pub triggers: TriggersSection,
    /// `[network]`: the private addresses the program's nodes may call.
    #[serde(default, skip_serializing_if = "NetworkSection::is_empty")]
    pub network: NetworkSection,
    /// The one-target spelling `[targets]` replaced. Read only to refuse
    /// it by name at load: ignored, a `url` in it would silently send
    /// every command to the local install instead.
    #[serde(default, skip_serializing)]
    dispatcher: Option<toml::Table>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackageSection {
    pub name: String,
    /// Stable project identifier. Minted on first `weft run` /
    /// `weft build`; must survive across invocations so the
    /// dispatcher sees the same project when the user re-runs.
    pub id: Uuid,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
}

/// `[runs]` in weft.toml.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunsSection {
    /// How long an ended run is kept: a whole number and a unit (`30m`,
    /// `12h`, `7d`), or `forever`. Unset, a week. A trigger's own
    /// `keepRunsFor` and `weft run --keep-for` say otherwise for their runs.
    #[serde(default)]
    pub keep_for: Option<weft_core::run_settings::KeepFor>,
}

/// `[triggers]` in weft.toml: how many events in a row the program may
/// send to its own triggers, how many may wait for a date, and the project's default for each of a
/// trigger's limits (`0` is no limit). Unset, weft's own: 60 calls a
/// minute per caller, no limit per minute, 100 runs at once.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersSection {
    #[serde(default)]
    pub calls_per_minute_per_caller: Option<u32>,
    #[serde(default)]
    pub calls_per_minute: Option<u32>,
    #[serde(default)]
    pub calls_at_once: Option<u32>,
    /// How many events in a row the program may send to its own triggers,
    /// each from the run the one before started. Unset, 100; `0` is no
    /// limit.
    #[serde(default)]
    pub sends_in_a_row: Option<u32>,
    /// How many events sent for a date may wait for one trigger. Unset,
    /// 100000; `0` is no limit.
    #[serde(default)]
    pub dated_events_waiting: Option<u32>,
}

/// `[network]` in weft.toml.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSection {
    /// The private hosts a node of the program may call over HTTP: this
    /// machine, the network around it. Each is a host, or a host and a
    /// port to open that port only: `["localhost:11434", "nas.local"]`.
    /// An address handed to the program that names any other is refused
    /// (`weft_core::outside`). A private address the program writes itself
    /// (`ProjectDefinition::open_written_hosts`), its own infra and the
    /// address a connection was given need no entry.
    #[serde(default)]
    pub private_hosts: Vec<String>,
}

impl NetworkSection {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl RunsSection {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl TriggersSection {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl ProjectManifest {
    /// What the project says once for all its runs and triggers, as its
    /// program carries it (`ProjectDefinition::defaults`).
    pub fn defaults(&self) -> weft_core::project::ProjectDefaults {
        weft_core::project::ProjectDefaults {
            keep_for: self.runs.keep_for,
            triggers: weft_core::signal::EntryLimits {
                per_caller_per_minute: self.triggers.calls_per_minute_per_caller,
                per_minute: self.triggers.calls_per_minute,
                at_once: self.triggers.calls_at_once,
            },
            private_hosts: self.network.private_hosts.clone(),
            sends_in_a_row: self.triggers.sends_in_a_row,
            dated_events_waiting: self.triggers.dated_events_waiting,
        }
    }
}

/// One `[targets.<name>]` entry: where that install's dispatcher answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetSection {
    pub url: String,
}

/// The target every command acts on when `--on` is not given: the
/// machine's own install. There is deliberately no setting that makes a
/// remote target the default, so a command that forgets to name one
/// lands on the laptop, never on a shared install.
// SYNC: LOCAL_TARGET <-> packages/weft-graph/src/protocol.ts LOCAL_INSTALL
pub const LOCAL_TARGET: &str = "local";

/// The one spelling of an install's base address: an http or https URL,
/// its scheme and host lowercased (the parser does that), an `http`
/// `localhost` written `127.0.0.1` (where a local install listens; an
/// `https` one keeps its name, which its certificate is checked against),
/// with no query, no fragment and no trailing slash, so
/// `HTTPS://Weft.Example.com/` and `https://weft.example.com`, or
/// `http://localhost:14111` and `http://127.0.0.1:14111`, are the same
/// install everywhere one is compared or stored (a target's url, a stored
/// key's entry, the install answering at an address). Anything else is refused with the reason.
pub fn normalize_install_url(raw: &str) -> Result<String, String> {
    let mut parsed = url::Url::parse(raw).map_err(|e| format!("'{raw}' is not a URL ({e})"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("'{raw}' must be an http or https address"));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(format!("'{raw}' must be the install's base address, with no query or fragment"));
    }
    if parsed.scheme() == "http" && parsed.host_str() == Some("localhost") {
        parsed.set_host(Some("127.0.0.1")).expect("an http address takes an IPv4 host");
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

/// Optional `[build]` block in weft.toml. Controls how the
/// project's worker container image gets generated. Left
/// empty, codegen uses the built-in Debian-slim template and
/// the package manager inferred from it (apt).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildSection {
    #[serde(default)]
    pub worker: WorkerBuildSection,
}

/// `[build.worker]` customization, read only when the worker is built as
/// a cloud image (a local install's host build never looks at it). Every
/// key is optional, and a key it does not know is refused:
///
/// - `base_image`: Docker base image. Codegen picks a package
///   manager from this string (`debian`/`ubuntu` → apt,
///   `alpine` → apk, `rhel`/`centos`/`fedora`/`rocky`/`amazonlinux`
///   → dnf, `homebrew/brew` → brew), and installs each need's packages
///   for that manager (`[needs.install.<manager>]`). A base image of no
///   family weft knows is refused unless `package_manager` names it.
/// - `package_manager`: how needs are installed on the base image
///   (`apt`, `dnf`, `apk`, `brew`), deciding over the family read off its
///   name.
/// - `distro`: which release the base image is, as the key a node's
///   `deps.toml` names its packages by (`debian_13`, `ubuntu_24_04`), for
///   an image whose tag does not say (`latest`, a digest, an image of the
///   project's own). Needed when a node's packages differ by release.
///   Checked when the project loads: its spelling
///   (`weft_core::needs::check_distro_key`), and that it does not
///   contradict a tag that does say (`worker_image::check_distro_agrees`).
/// - `dockerfile_template`: path (relative to the project root)
///   to a user-provided Dockerfile template. When set, overrides the
///   built-in template entirely. Must use the same substitution
///   tokens the built-in one does; see `worker_image::default_template`
///   for the canonical token set (kept there so this doc can't drift
///   out of sync with what `emit` actually substitutes).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerBuildSection {
    #[serde(default)]
    pub base_image: Option<String>,
    #[serde(default)]
    pub dockerfile_template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package_manager: Option<weft_core::needs::PackageManager>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distro: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Project {
    pub root: PathBuf,
    pub manifest: ProjectManifest,
}

impl Project {
    /// Load a project from `<root>/weft.toml`. Errors if the manifest
    /// is missing or malformed; use `init` to create a new project.
    pub fn load(root: &Path) -> BuildResult<Self> {
        let manifest_path = root.join("weft.toml");
        let raw = std::fs::read_to_string(&manifest_path)
            .map_err(|e| BuildError::Project(format!("{}: {}", manifest_path.display(), e)))?;
        Self::from_manifest(root, &raw, &|path| path.exists())
    }

    /// [`Self::load`] from `tree` (the snapshot a command took of the
    /// project, so the manifest it compiles with is the one in the
    /// snapshot).
    #[cfg(feature = "build")]
    pub fn load_in(root: &Path, tree: &dyn weft_catalog::SourceTree) -> BuildResult<Self> {
        let manifest_path = root.join("weft.toml");
        let raw = tree
            .read_to_string(&manifest_path)
            .map_err(|e| BuildError::Project(format!("{}: {}", manifest_path.display(), e)))?;
        Self::from_manifest(root, &raw, &|path| tree.entry_kind(path).is_ok())
    }

    /// The project at `root` whose `weft.toml` reads `raw`; `exists` says
    /// whether a file is there, from wherever the manifest was read.
    fn from_manifest(root: &Path, raw: &str, exists: &dyn Fn(&Path) -> bool) -> BuildResult<Self> {
        let manifest_path = root.join("weft.toml");
        let manifest: ProjectManifest = toml::from_str(raw)
            .map_err(|e| BuildError::Project(format!("weft.toml parse: {e}")))?;
        if manifest.dispatcher.is_some() {
            return Err(BuildError::Project(format!(
                "{} has a [dispatcher] section, which weft no longer reads: the installs a \
                 project talks to are named targets now. Delete the section; if it set a \
                 url, write it as `[targets.local]\nurl = \"...\"` for this machine's \
                 install, or under a name of its own (`[targets.prod]`) and pass \
                 `--on prod` to act there.",
                manifest_path.display()
            )));
        }
        // Every target's address is checked here, so a bad one is refused
        // naming its target the moment the project loads, not on the first
        // command that happens to act there.
        for (name, target) in &manifest.targets {
            normalize_install_url(&target.url).map_err(|e| {
                BuildError::Project(format!("{}: target '{name}': {e}", manifest_path.display()))
            })?;
        }
        // A host weft cannot read is refused here, naming it, and not on
        // the worker that would have opened it.
        #[cfg(feature = "build")]
        for host in &manifest.network.private_hosts {
            weft_core::outside::HostEntry::parse(host)
                .map_err(|e| BuildError::Project(format!("{}: [network] private_hosts: {e}", manifest_path.display())))?;
        }
        if let Some(distro) = &manifest.build.worker.distro {
            weft_core::needs::check_distro_key(distro)
                .map_err(|e| BuildError::Project(format!("{}: [build.worker] distro: {e}", manifest_path.display())))?;
        }
        #[cfg(feature = "build")]
        crate::worker_image::check_distro_agrees(&manifest.build.worker)
            .map_err(|e| BuildError::Project(format!("{}: {e}", manifest_path.display())))?;
        let project = Self { root: root.to_path_buf(), manifest };
        // The program lives in `src/` (see `main_weft`). A project written
        // before that held it at the root; it is refused here, at load,
        // with the move spelled out, rather than failing later as a
        // missing file. Two valid places for the entry would be the
        // free-for-all the `src/` layout exists to end.
        if !exists(&project.main_weft()) && exists(&root.join(ENTRY_FILE)) {
            return Err(BuildError::Project(format!(
                "{} holds its program at the root; weft reads it from {}. \
                 Move it: `mkdir -p src && mv main.weft src/`, move any \
                 file it includes with it (an `@include` path is relative \
                 to the file; an `@file` / `@asset` path is relative to \
                 the project root and needs no change), and move \
                 `layouts/main.layout` to `layouts/src/main.layout`.",
                root.display(),
                Path::new(SRC_DIR).join(ENTRY_FILE).display(),
            )));
        }
        Ok(project)
    }

    /// Create a new project with a fresh id and the minimal files.
    /// Used by `weft new`. Returns an error if `weft.toml` already
    /// exists in the target directory. Build/CLI path (it seeds the stdlib
    /// catalog), so gated behind `build`; the WASM parse build never scaffolds.
    #[cfg(feature = "build")]
    pub fn init(root: &Path, name: &str) -> BuildResult<Self> {
        if root.join("weft.toml").exists() {
            return Err(BuildError::Project(format!(
                "{} already contains weft.toml",
                root.display()
            )));
        }
        std::fs::create_dir_all(root).map_err(BuildError::Io)?;

        // The canonical starter files (weft.toml + src/main.weft). Defined ONCE in
        // `scaffold_files` so every caller of `weft new` produces byte-identical
        // projects.
        for (rel, bytes) in scaffold_files(name, Uuid::new_v4())? {
            let path = root.join(&rel);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(BuildError::Io)?;
            }
            std::fs::write(path, bytes).map_err(BuildError::Io)?;
        }

        std::fs::create_dir_all(root.join(NODES_DIR)).map_err(BuildError::Io)?;
        std::fs::create_dir_all(root.join(".weft")).map_err(BuildError::Io)?;

        // Seed the standard library into `nodes/base_catalog/`. From
        // here the project owns all its nodes and the build never
        // reaches back into the weft installation. The user's own
        // nodes live elsewhere under `nodes/`; `base_catalog/` is the
        // folder `weft catalog update` brings up to date.
        seed_base_catalog(root)?;

        Self::load(root)
    }

    pub fn id(&self) -> Uuid {
        self.manifest.package.id
    }

    /// The dispatcher URL of the target called `name`: its
    /// `[targets.<name>]` entry, or for `local` the machine's own install
    /// (the port it saved, see `weft_core::ports::local_public_url`) when
    /// the project does not override it. An unknown name is an
    /// error naming every target the project has.
    pub fn target_url(&self, name: &str) -> BuildResult<String> {
        if let Some(target) = self.manifest.targets.get(name) {
            return normalize_install_url(&target.url).map_err(|e| {
                BuildError::Project(format!("target '{name}' in {}: {e}", self.root.join("weft.toml").display()))
            });
        }
        if name == LOCAL_TARGET {
            return weft_core::ports::local_public_url().map_err(BuildError::Project);
        }
        let mut known: Vec<&str> = self.manifest.targets.keys().map(String::as_str).collect();
        if !known.contains(&LOCAL_TARGET) {
            known.push(LOCAL_TARGET);
        }
        known.sort_unstable();
        Err(BuildError::Project(format!(
            "no target '{name}' in {}; its targets are: {}. Add one with \
             `weft target add {name} <url>`",
            self.root.join("weft.toml").display(),
            known.join(", ")
        )))
    }

    /// The program's entry file, `src/main.weft`. Source lives under
    /// `src/` like any other language's: `main.weft` is the entry, a
    /// sibling `.weft` is a module (one group per file, pulled in by
    /// `@include`), and a folder under `src/` is a package of them,
    /// grouped by what the code is about. Everything else at the root
    /// is not source: `nodes/` (dependencies), `assets/` (content
    /// pulled in by `@file` / `@asset`), `examples/` (frozen runs),
    /// `layouts/` (generated), `front/` (a frontend weft ignores).
    pub fn main_weft(&self) -> PathBuf {
        self.src_dir().join(ENTRY_FILE)
    }

    /// The source folder, `src/`: what a marker's path in the program is
    /// relative to.
    pub fn src_dir(&self) -> PathBuf {
        self.root.join(SRC_DIR)
    }

    pub fn nodes_dir(&self) -> PathBuf {
        self.root.join(NODES_DIR)
    }

    /// The project's copy of the standard library ([`base_catalog_dir`]).
    #[cfg(feature = "build")]
    pub fn base_catalog_dir(&self) -> PathBuf {
        base_catalog_dir(&self.root)
    }

    pub fn state_dir(&self) -> PathBuf {
        self.root.join(".weft")
    }

    /// Read and return the weft source.
    pub fn read_main_weft(&self) -> BuildResult<String> {
        std::fs::read_to_string(self.main_weft()).map_err(BuildError::Io)
    }

    /// Search upward from `start` for a directory containing `weft.toml` and
    /// load it. `Ok(Some)` = found and loaded; `Ok(None)` = no project (no
    /// `weft.toml` in the tree, OR `start` doesn't resolve to a real directory,
    /// e.g. an unsaved editor buffer); `Err` = a `weft.toml` was found but FAILED
    /// to load (a malformed manifest). Only the LAST case is loud, so a caller
    /// that tolerates "no project" (the editor's lenient parse) surfaces a BROKEN
    /// manifest while still degrading gracefully on an unresolvable path.
    pub fn find(start: &Path) -> BuildResult<Option<Self>> {
        // An unresolvable start path (a phantom/unsaved buffer location) is "no
        // project", not an error: there's simply nowhere to search from.
        let Ok(start) = start.canonicalize() else { return Ok(None) };
        let mut cursor: &Path = &start;
        loop {
            if cursor.join("weft.toml").exists() {
                return Self::load(cursor).map(Some);
            }
            match cursor.parent() {
                Some(p) => cursor = p,
                None => return Ok(None),
            }
        }
    }

    /// The one wording for "no project here", so [`Self::find`]'s
    /// callers that treat "not found" as an error cannot fork the
    /// message.
    pub fn no_project_here(start: &Path) -> BuildError {
        BuildError::Project(format!(
            "no weft.toml found at {} or any parent",
            start.display()
        ))
    }
}

/// `nodes/base_catalog/` under a project root: the standard library, a
/// folder of nodes like any other. Loading, validating, building and
/// hashing treat it as any node folder, and a project may leave it out.
/// The only thing particular to it is `weft catalog update`, which brings
/// the files weft put there up to date with the installation.
#[cfg(feature = "build")]
pub fn base_catalog_dir(project_root: &Path) -> PathBuf {
    project_root.join(NODES_DIR).join(BASE_CATALOG_DIR)
}

/// The installation's bundled catalog as the copy a project keeps at
/// `nodes/base_catalog/`. (A future registry replaces `stdlib_root()` as
/// the source; the destination shape stays the same.)
#[cfg(feature = "build")]
pub fn base_catalog_copy() -> BuildResult<ProjectCopy> {
    let stdlib = weft_catalog::stdlib_root().map_err(BuildError::Build)?;
    // The exclude every node-tree walk uses, so a checkout holding a build
    // or cache folder (a `target/`, a `node_modules/`) does not hand it to
    // the project.
    let top = Path::new(NODES_DIR).join(BASE_CATALOG_DIR);
    let copy = ProjectCopy::new("catalog", weft_catalog::is_node_tree_excluded, |_| true)
        .with(&top, &stdlib)
        .map_err(|e| BuildError::Build(format!("{e:#}")))?;
    // The folder itself is what only weft makes: its files moved around too
    // much over the versions for one of them to tell.
    Ok(copy.once_shipped(&top, retired_under("catalog/").map(|path| top.join(path))))
}

/// Bring `nodes/base_catalog/` up to date with the installation's bundled
/// catalog, making it when it is not there, by the rules of
/// [`crate::project_copies`]: a file somebody added stays, one somebody
/// changed is saved first. `weft catalog update` does the same and also
/// says what was saved and what was left.
#[cfg(feature = "build")]
pub fn seed_base_catalog(project_root: &Path) -> BuildResult<()> {
    let copy = base_catalog_copy()?;
    Refresh::prepare(project_root, &[copy])
        .and_then(Refresh::apply)
        .map_err(|e| BuildError::Build(format!("{e:#}")))?;
    Ok(())
}

/// The source folder and the entry file inside it (`src/main.weft`).
/// The editor host restates the pair to tell the entry file apart
/// from a file opened on its own.
// SYNC: SRC_DIR / ENTRY_FILE <-> extension-vscode/src/graphView.ts viewPlace
pub const SRC_DIR: &str = "src";
pub const ENTRY_FILE: &str = "main.weft";
/// The shared node tree and the standard library's folder inside it.
/// Defined beside the rule for what a version covers, which names them.
pub use weft_core::project::coverage::{BASE_CATALOG_DIR, NODES_DIR};
/// The first segment of a marker path read from [`NODES_DIR`] wherever
/// it is written: `@include("__catalog/base_catalog/computer/agent.weft")`
/// names the same file from `src/main.weft`, from a file deep in `src/`,
/// and from a file under `nodes/` itself. The rule that applies it is
/// `crate::file_reader::catalog_path`.
// SYNC: CATALOG_PREFIX <-> extension-vscode/src/includePath.ts CATALOG_PREFIX
pub const CATALOG_PREFIX: &str = "__catalog";

/// Where a project's nodes are looked for: `nodes/`, and beside the
/// code under `src/`. A node used by one module sits next to that
/// module's file (`src/billing/charge.weft` and `src/billing/stripe/`),
/// and the catalog finds it by the same two marks it uses everywhere,
/// a `metadata.json` (a node) or a `package.toml` (a package). Both
/// trees form ONE catalog, so a type name is unique across them.
// SYNC: node_roots <-> extension-vscode/src/diagnostics.ts (NODE_GLOBS)
pub fn node_roots(project_root: &Path) -> [PathBuf; 2] {
    [project_root.join(NODES_DIR), project_root.join(SRC_DIR)]
}

/// The canonical starter files of a brand-new project (`weft.toml` + `src/main.weft`),
/// as `(relative-path, bytes)`. This is the ONE definition of "what a new project
/// contains" (minus the seeded catalog, which `seed_base_catalog` adds), so
/// every caller of `weft new` produces byte-identical projects. `id` is the
/// project id stamped into the manifest (each caller mints its own).
pub fn scaffold_files(name: &str, id: Uuid) -> BuildResult<Vec<(String, Vec<u8>)>> {
    let manifest = ProjectManifest {
        package: PackageSection {
            name: name.to_string(),
            id,
            version: Some("0.1.0".into()),
            description: None,
        },
        targets: BTreeMap::new(),
        build: BuildSection::default(),
        runs: RunsSection::default(),
        triggers: TriggersSection::default(),
        network: NetworkSection::default(),
        dispatcher: None,
    };
    let toml = toml::to_string_pretty(&manifest)
        .map_err(|e| BuildError::Project(format!("serialize manifest: {e}")))?;
    // Minimal main.weft: a single pure graph the user can edit immediately. No
    // `# Project:` header: the project name is authoritative in `weft.toml` (and
    // the folder), so a name comment in the source would just be a stale
    // duplicate. The source carries only the graph.
    //
    // The connection is written inline, in the body of the node that consumes
    // it, because that is the spelling the book teaches and every example uses.
    // The first file a new user opens shows them the form they should write.
    let main_weft = "greeting = Text { value: \"Hello, World!\" }\n\
         out = Debug { data: greeting.value }\n";
    Ok(vec![
        ("weft.toml".to_string(), toml.into_bytes()),
        (format!("{SRC_DIR}/{ENTRY_FILE}"), main_weft.as_bytes().to_vec()),
    ])
}

#[cfg(test)]
mod find_tests {
    use super::*;

    fn project_with(extra: &str) -> (tempfile::TempDir, BuildResult<Project>) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("src/main.weft"), "").unwrap();
        std::fs::write(
            dir.path().join("weft.toml"),
            format!("[package]\nname = \"p\"\nid = \"00000000-0000-0000-0000-000000000000\"\n{extra}"),
        )
        .unwrap();
        let loaded = Project::load(dir.path());
        (dir, loaded)
    }

    #[test]
    fn local_is_always_a_target_and_a_project_may_override_it() {
        let (_d, bare) = project_with("");
        assert_eq!(bare.unwrap().target_url(LOCAL_TARGET).unwrap(), weft_core::ports::local_public_url().unwrap());
        let (_d, overridden) = project_with("[targets.local]\nurl = \"http://127.0.0.1:19999/\"\n");
        assert_eq!(
            overridden.unwrap().target_url(LOCAL_TARGET).unwrap(),
            "http://127.0.0.1:19999",
            "a trailing slash is dropped so paths join cleanly"
        );
    }

    /// `[runs]` and `[triggers]` become the program's defaults; a duration
    /// that reads as none is refused at load.
    #[test]
    fn the_projects_run_and_trigger_defaults_are_read() {
        let (_d, p) = project_with("[runs]\nkeep_for = \"30d\"\n[triggers]\ncalls_per_minute_per_caller = 0\ncalls_at_once = 500\nsends_in_a_row = 7\ndated_events_waiting = 9\n");
        let defaults = p.unwrap().manifest.defaults();
        assert_eq!(defaults.keep_for(), weft_core::run_settings::KeepFor::Seconds(30 * 24 * 3600));
        assert_eq!(defaults.triggers.per_caller_per_minute, Some(0));
        assert_eq!(defaults.triggers.per_minute, None);
        assert_eq!(defaults.triggers.at_once, Some(500));
        assert_eq!(defaults.sends_in_a_row(), Some(7));
        assert_eq!(defaults.dated_events_waiting(), Some(9));
        let (_d, endless) = project_with("[triggers]\nsends_in_a_row = 0\ndated_events_waiting = 0\n");
        let endless = endless.unwrap().manifest.defaults();
        assert_eq!((endless.sends_in_a_row(), endless.dated_events_waiting()), (None, None), "0 is no limit");
        let (_d, bare) = project_with("");
        let bare = bare.unwrap().manifest.defaults();
        assert!(bare.is_default(), "nothing said, nothing carried");
        assert_eq!(bare.sends_in_a_row(), Some(weft_core::project::SENDS_IN_A_ROW));
        assert_eq!(bare.dated_events_waiting(), Some(weft_core::project::DATED_EVENTS_WAITING));
        let (_d, bad) = project_with("[runs]\nkeep_for = \"a week\"\n");
        assert!(bad.unwrap_err().to_string().contains("keep a run"));
    }

    #[test]
    fn a_target_url_has_one_spelling() {
        assert_eq!(normalize_install_url("HTTPS://Weft.Example.COM/").unwrap(), "https://weft.example.com");
        assert_eq!(normalize_install_url("http://h:8080/base/").unwrap(), "http://h:8080/base");
        assert_eq!(normalize_install_url("http://LocalHost:14111/").unwrap(), "http://127.0.0.1:14111");
        assert_eq!(normalize_install_url("https://LocalHost:14111/").unwrap(), "https://localhost:14111", "a certificate names localhost");
        assert!(normalize_install_url("ftp://x").is_err());
        assert!(normalize_install_url("https://x/?a=1").is_err());
        assert!(normalize_install_url("https://x/#f").is_err());
        assert!(normalize_install_url("weft.example.com").is_err());
    }

    #[test]
    fn a_bad_target_url_is_refused_at_load_naming_the_target() {
        let (_d, p) = project_with("[targets.prod]\nurl = \"weft.example.com\"\n");
        let error = p.unwrap_err().to_string();
        assert!(error.contains("target 'prod'"), "{error}");
    }

    #[test]
    fn the_private_hosts_a_project_lists_are_carried_and_a_bad_one_is_refused_at_load() {
        let (_d, p) = project_with("[network]\nprivate_hosts = [\"localhost:11434\", \"nas.local\"]\n");
        assert_eq!(p.unwrap().manifest.defaults().private_hosts, vec!["localhost:11434", "nas.local"]);
        let (_d, p) = project_with("[network]\nprivate_hosts = [\"http://localhost:11434/v1\"]\n");
        let error = p.unwrap_err().to_string();
        assert!(error.contains("[network] private_hosts") && error.contains("http://localhost:11434/v1"), "{error}");
    }

    #[test]
    fn an_unknown_target_names_every_known_one() {
        let (_d, p) = project_with("[targets.prod]\nurl = \"https://weft.example.com\"\n");
        let p = p.unwrap();
        assert_eq!(p.target_url("prod").unwrap(), "https://weft.example.com");
        let error = p.target_url("staging").unwrap_err().to_string();
        assert!(error.contains("no target 'staging'"), "{error}");
        assert!(error.contains("local, prod"), "{error}");
    }

    #[test]
    fn the_old_dispatcher_section_is_refused_with_the_move_spelled_out() {
        // Ignored, its url would quietly send every command to the local
        // install; an empty one is refused too, so there is one spelling.
        for section in ["[dispatcher]\n", "[dispatcher]\nurl = \"https://x\"\n"] {
            let (_d, p) = project_with(section);
            let error = p.unwrap_err().to_string();
            assert!(error.contains("[targets.local]"), "{error}");
        }
    }

    #[test]
    fn a_target_with_a_misspelled_key_is_refused() {
        let (_d, p) = project_with("[targets.prod]\nulr = \"https://x\"\n");
        assert!(p.is_err(), "a typo must not leave the target without a url");
    }

    #[test]
    fn a_misspelled_build_key_is_refused() {
        for section in ["[build.worker]\nbaseImage = \"alpine:3.20\"\n", "[build.wroker]\n"] {
            let (_d, p) = project_with(section);
            assert!(p.is_err(), "{section}: a typo must not leave the cloud image on its default");
        }
        let (_d, p) = project_with("[build.worker]\nbase_image = \"alpine:3.20\"\n");
        assert_eq!(p.unwrap().manifest.build.worker.base_image.as_deref(), Some("alpine:3.20"));
    }

    /// `[build.worker] distro` is the key a node's packages are named by,
    /// so a value that can be no such key is refused when the project
    /// loads, naming the shape.
    #[test]
    fn a_distro_that_is_no_distro_key_is_refused_at_load() {
        let (_d, p) = project_with("[build.worker]\ndistro = \"debian_13\"\n");
        assert_eq!(p.unwrap().manifest.build.worker.distro.as_deref(), Some("debian_13"));
        for bad in ["Debian 13", "debian", "default", "debian:13", "13"] {
            let (_d, p) = project_with(&format!("[build.worker]\ndistro = \"{bad}\"\n"));
            let err = p.expect_err(bad).to_string();
            assert!(err.contains("[build.worker] distro") && err.contains("debian_13"), "{bad}: {err}");
        }
    }

    /// A `distro` that contradicts the base image's own tag is refused when
    /// the project loads, not when a cloud build of it first runs.
    #[cfg(feature = "build")]
    #[test]
    fn a_distro_that_contradicts_the_base_image_is_refused_at_load() {
        let (_d, p) = project_with("[build.worker]\nbase_image = \"debian:bookworm-slim\"\ndistro = \"debian_13\"\n");
        let err = p.expect_err("two releases for one image").to_string();
        assert!(err.contains("weft.toml") && err.contains("debian_13") && err.contains("debian_12"), "{err}");
    }

    /// `Project::find` is three-way: a valid manifest loads, a missing manifest is
    /// `Ok(None)` (lenient), and a MALFORMED manifest is a loud `Err` (never
    /// silently degraded to no-project, which would render every node unknown).
    #[test]
    fn find_distinguishes_missing_from_malformed() {
        // No weft.toml anywhere -> Ok(None).
        let empty = tempfile::tempdir().unwrap();
        assert!(matches!(Project::find(empty.path()), Ok(None)), "missing manifest is no-project");

        // A valid weft.toml -> Ok(Some).
        let good = tempfile::tempdir().unwrap();
        std::fs::write(
            good.path().join("weft.toml"),
            "[package]\nname = \"p\"\nid = \"00000000-0000-0000-0000-000000000000\"\n",
        ).unwrap();
        assert!(matches!(Project::find(good.path()), Ok(Some(_))), "valid manifest loads");

        // A malformed weft.toml -> Err (loud), NOT Ok(None).
        let bad = tempfile::tempdir().unwrap();
        std::fs::write(bad.path().join("weft.toml"), "this is = = not valid toml [[[\n").unwrap();
        assert!(Project::find(bad.path()).is_err(), "malformed manifest fails loud, not silent no-project");

        // An unresolvable start path -> Ok(None) (an unsaved buffer is no-project,
        // not an error).
        let phantom = empty.path().join("does/not/exist");
        assert!(matches!(Project::find(&phantom), Ok(None)), "unresolvable path is no-project");
    }

    /// The scaffold `main.weft` carries NO `# Project:` header: the name lives in
    /// `weft.toml`, so a name comment in the source would be a stale duplicate.
    /// The scaffold source is therefore name-independent; per-project identity
    /// (and per-project storage uniqueness) rests on `weft.toml`, which bakes the
    /// minted project id. Regression guard against re-introducing the old header.
    /// A project from before `src/` held its program at the root. It is
    /// refused at load with the move spelled out, so the first command run
    /// against it says what to do instead of failing on a missing file.
    #[test]
    fn a_program_at_the_root_is_refused_with_the_move_spelled_out() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("weft.toml"), "[package]\nname='old'\nid='00000000-0000-0000-0000-000000000001'\nversion='0.1.0'\n").unwrap();
        std::fs::write(dir.path().join("main.weft"), "out = Debug\n").unwrap();
        let err = Project::load(dir.path()).unwrap_err().to_string();
        assert!(err.contains("mv main.weft src/"), "{err}");
        assert!(err.contains("layouts/src/main.layout"), "{err}");
        // Once moved, the same folder loads.
        std::fs::create_dir(dir.path().join("src")).unwrap();
        std::fs::rename(dir.path().join("main.weft"), dir.path().join("src/main.weft")).unwrap();
        assert!(Project::load(dir.path()).is_ok());
    }

    #[test]
    fn scaffold_main_weft_has_no_project_header() {
        let main_of = |name: &str, id: Uuid| {
            let files = scaffold_files(name, id).unwrap();
            String::from_utf8(files.iter().find(|(p, _)| p == "src/main.weft").unwrap().1.clone()).unwrap()
        };
        let a = main_of("alpha", Uuid::new_v4());
        assert!(!a.contains("# Project:"), "scaffold main.weft must not carry a project header: {a:?}");
        // Name-independent source: two differently-named projects have identical
        // scaffold main.weft (their uniqueness comes from weft.toml, not the graph).
        let same_id = Uuid::new_v4();
        assert_eq!(
            main_of("alpha", same_id),
            main_of("beta", same_id),
            "scaffold main.weft does not depend on the project name",
        );
    }

    /// `weft catalog update` on a linked `nodes/base_catalog` (what the
    /// checkout's `examples/` ship) puts real files in place of the link and
    /// leaves what it pointed at alone, live or dangling.
    #[cfg(feature = "build")]
    #[test]
    fn seeding_over_a_linked_base_catalog_replaces_the_link_only() {
        let elsewhere = tempfile::tempdir().unwrap();
        std::fs::write(elsewhere.path().join("kept.txt"), "x").unwrap();
        for target in [elsewhere.path().to_path_buf(), elsewhere.path().join("gone")] {
            let project = tempfile::tempdir().unwrap();
            let dest = base_catalog_dir(project.path());
            std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(&target, &dest).unwrap();
            seed_base_catalog(project.path()).unwrap();
            assert!(std::fs::symlink_metadata(&dest).unwrap().is_dir());
            assert!(dest.join("basic/text/metadata.json").is_file());
            assert_eq!(std::fs::read_dir(elsewhere.path()).unwrap().count(), 1, "nothing is written through the link");
        }
    }

    /// A project from before the record, still holding the shared file the
    /// `bailey` package dropped: left there, it would compile into the
    /// package and break it.
    #[cfg(feature = "build")]
    #[test]
    fn a_shared_file_an_older_weft_shipped_is_saved_and_taken_out() {
        let project = tempfile::tempdir().unwrap();
        let dest = base_catalog_dir(project.path());
        seed_base_catalog(project.path()).unwrap();
        std::fs::remove_file(project.path().join(crate::project_copies::RECORD_FILE)).unwrap();
        for (file, text) in [("bridge_api.rs", "an older weft's"), ("mine.rs", "mine")] {
            std::fs::write(dest.join("bailey").join(file), text).unwrap();
        }
        let refresh = Refresh::prepare(project.path(), &[base_catalog_copy().unwrap()]).unwrap();
        let saved = refresh.saved().unwrap().clone();
        let leftovers = refresh.apply().unwrap();
        let old = Path::new("nodes/base_catalog/bailey/bridge_api.rs");
        assert_eq!(saved.files, [old]);
        assert_eq!(std::fs::read_to_string(project.path().join(&saved.folder).join(old)).unwrap(), "an older weft's");
        assert_eq!(leftovers, [Path::new("nodes/base_catalog/bailey/mine.rs")]);
        let catalog = crate::build::build_project_catalog(project.path()).unwrap();
        let bailey = catalog.package_named("bailey").expect("the package loads");
        let mut shared: Vec<_> = bailey.shared_rs.iter().filter_map(|path| path.file_name()).collect();
        shared.sort();
        assert_eq!(shared, ["media.rs", "mine.rs"]);
    }

    /// A node somebody put inside the standard library's own folder is
    /// still there after an update, and still loads.
    #[cfg(feature = "build")]
    #[test]
    fn a_node_added_inside_the_base_catalog_survives_a_seed() {
        let project = tempfile::tempdir().unwrap();
        seed_base_catalog(project.path()).unwrap();
        let shipped = base_catalog_dir(project.path()).join("basic/text");
        let mine = base_catalog_dir(project.path()).join("basic/my_text");
        std::fs::create_dir_all(&mine).unwrap();
        std::fs::copy(shipped.join("mod.rs"), mine.join("mod.rs")).unwrap();
        let metadata = std::fs::read_to_string(shipped.join("metadata.json")).unwrap();
        std::fs::write(mine.join("metadata.json"), metadata.replacen("\"Text\"", "\"MyText\"", 1)).unwrap();
        seed_base_catalog(project.path()).unwrap();
        let catalog = crate::build::build_project_catalog(project.path()).unwrap();
        assert!(catalog.entry("MyText").is_some(), "{:?}", catalog.problems());
        assert!(catalog.entry("Text").is_some());
    }
}
