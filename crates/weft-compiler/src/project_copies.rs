//! The files weft copies into a project and refreshes later: the standard
//! library under `nodes/base_catalog/`, an assistant's Tangle, the connect
//! library in a frontend. They sit in folders a person and their tools
//! write into too, so a refresh goes file by file, against a record of
//! what weft wrote ([`RECORD_FILE`]):
//!
//! - a file weft wrote and nobody changed is replaced, or removed once
//!   weft no longer ships it;
//! - any other file standing where weft puts one is saved under
//!   `.weft/replaced/<time>/` first, then replaced (or removed, when weft
//!   wrote it, somebody changed it and weft no longer ships it);
//! - everything else stays exactly where it is.
//!
//! A copy made before there was a record has none to go by. There, every
//! file that differs from what weft ships is saved before it is replaced,
//! and the paths weft once shipped and had dropped by then
//! ([`retired_under`]) are saved and taken out.
//!
//! [`Refresh::prepare`] decides all of it and saves what has to be saved
//! while the project is still untouched; [`Refresh::apply`] then changes
//! the project. Stopped part way, nothing is lost, and the same refresh run
//! again finishes: a file already replaced is what weft ships, so it is
//! left as it is.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, Permissions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use weft_catalog::{guard_node_tree_cycle, node_tree_entry_kind, NodeTreeEntryKind};
use weft_core::file_lock;
use weft_core::project::hash::sha256_hex;

/// Where a project keeps what weft wrote into it: each copied thing, its
/// files, and the hash each was written with. At the root and hidden, which
/// is what puts it in git with the project (`.weft/` is ignored there) and
/// keeps it out of a version (`weft_core::project::coverage::covers`), of
/// every node folder (so of every build hash and the catalog), and of the
/// folders an assistant reads.
pub const RECORD_FILE: &str = ".weft-copies.json";

/// The paths weft had once copied into projects and no longer shipped when
/// the record came to be, one a line, by their path in the checkout. Closed:
/// from then on the record says what weft wrote.
const RETIRED: &str = include_str!("project_copies_retired.txt");

/// The retired paths under `folder` of the checkout (written with its
/// trailing slash), relative to it.
pub fn retired_under(folder: &str) -> impl Iterator<Item = &'static str> + '_ {
    RETIRED.lines().filter(|line| !line.starts_with('#')).filter_map(move |line| line.strip_prefix(folder))
}

/// One thing weft copies into a project: where each of its files goes and
/// comes from.
pub struct ProjectCopy {
    /// What the record keeps its files under. Two copies of one thing in
    /// two places have two names.
    name: String,
    /// Where it lands, each a folder or a file relative to the project. A
    /// link above one is the project's own layout and is followed; a link
    /// at or below one is replaced as a link, never written through.
    tops: Vec<PathBuf>,
    /// Path in the project -> the file weft ships for it.
    files: BTreeMap<PathBuf, PathBuf>,
    /// The entry names that are never part of the copy, at any depth: left
    /// out of what is copied, and never looked into in the project.
    left_out: fn(&str) -> bool,
    /// What tells that weft put this copy in a project before there was a
    /// record: a path only weft makes, and the paths weft may have written
    /// along with it and does not write now. Read only where the project
    /// has no record of the copy.
    once_shipped: Vec<(PathBuf, BTreeSet<PathBuf>)>,
    /// The recorded copies this one takes the place of: what weft wrote for
    /// them goes, as if this copy had dropped it.
    in_place_of: Vec<String>,
    /// Whether a file or folder in the project that weft does not ship sits
    /// where only weft should write, so it is worth naming.
    weft_own: fn(&Path) -> bool,
}

impl ProjectCopy {
    pub fn new(name: impl Into<String>, left_out: fn(&str) -> bool, weft_own: fn(&Path) -> bool) -> Self {
        Self {
            name: name.into(),
            tops: Vec::new(),
            files: BTreeMap::new(),
            left_out,
            once_shipped: Vec::new(),
            in_place_of: Vec::new(),
            weft_own,
        }
    }

    /// Add what is at `source` (a file, or a folder with everything in it,
    /// links followed), landing at `top` in the project.
    pub fn with(mut self, top: impl Into<PathBuf>, source: &Path) -> Result<Self> {
        let top = top.into();
        collect(source, &top, self.left_out, &mut Vec::new(), &mut self.files)?;
        self.tops.push(top);
        Ok(self)
    }

    /// Say how to recognize this copy in a project from before the record:
    /// `witness` stands there, a path nobody but weft makes (one of the
    /// copy's files a site could have too, such as `index.ts`, tells
    /// nothing). There, `paths` are weft's as well ([`retired_under`]); one
    /// it ships today is passed over.
    pub fn once_shipped(mut self, witness: impl Into<PathBuf>, paths: impl IntoIterator<Item = PathBuf>) -> Self {
        self.once_shipped.push((witness.into(), paths.into_iter().collect()));
        self
    }

    /// Take the place of the copy recorded as `name`.
    pub fn in_place_of(mut self, name: impl Into<String>) -> Self {
        self.in_place_of.push(name.into());
        self
    }

    /// How many files it ships.
    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Every path in the project it ships a file to.
    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        self.files.keys().map(PathBuf::as_path)
    }

    /// The [`ProjectCopy::once_shipped`] paths that are weft's in the project
    /// at `root`, `None` when weft did not put this copy there before the
    /// record.
    fn before_record(&self, root: &Path, record: &Record) -> Option<BTreeSet<&Path>> {
        if self.is_recorded(record) {
            return None;
        }
        let mut found = None;
        for (witness, paths) in &self.once_shipped {
            if !record.names(witness) && std::fs::symlink_metadata(root.join(witness)).is_ok() {
                found.get_or_insert_with(BTreeSet::new).extend(paths.iter().map(PathBuf::as_path));
            }
        }
        found
    }

    /// Whether `record` has this copy, or one it takes the place of.
    fn is_recorded(&self, record: &Record) -> bool {
        std::iter::once(&self.name).chain(&self.in_place_of).any(|name| record.0.contains_key(name))
    }
}

/// How weft stood towards a copy in a project when a refresh found a file
/// in its way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Standing {
    /// The record says which of its files weft wrote.
    Recorded,
    /// Weft put it there before there was a record, so files weft wrote
    /// itself cannot be told from edited ones.
    BeforeRecord,
    /// Weft had not put it there: the files in its way are somebody's.
    New,
}

fn collect(
    source: &Path,
    at: &Path,
    left_out: fn(&str) -> bool,
    chain: &mut Vec<PathBuf>,
    files: &mut BTreeMap<PathBuf, PathBuf>,
) -> Result<()> {
    let read = || format!("read {}", source.display());
    if node_tree_entry_kind(source).with_context(read)? == NodeTreeEntryKind::File {
        files.insert(at.to_path_buf(), source.to_path_buf());
        return Ok(());
    }
    chain.push(guard_node_tree_cycle(source, chain).with_context(read)?);
    for entry in std::fs::read_dir(source).with_context(read)? {
        let name = entry.with_context(read)?.file_name();
        if !left_out(&name.to_string_lossy()) {
            collect(&source.join(&name), &at.join(&name), left_out, chain, files)?;
        }
    }
    chain.pop();
    Ok(())
}

/// The files recorded for each copy in the project at `root`, by the copy's
/// name. Empty for a project with no record.
pub fn recorded(root: &Path) -> Result<BTreeMap<String, BTreeSet<PathBuf>>> {
    Ok(Record::read(root)?.0.into_iter().map(|(name, files)| (name, files.into_keys().collect())).collect())
}

/// The hash a file is recorded and compared by. A text file reads the same
/// with either line ending: git's `core.autocrlf` rewrites every one of
/// them on a checkout, which is nobody's edit.
fn fingerprint(bytes: &[u8]) -> String {
    if bytes.contains(&0) || !bytes.windows(2).any(|pair| pair == b"\r\n") {
        return sha256_hex(bytes);
    }
    let mut text = Vec::with_capacity(bytes.len());
    for (i, byte) in bytes.iter().enumerate() {
        if *byte != b'\r' || bytes.get(i + 1) != Some(&b'\n') {
            text.push(*byte);
        }
    }
    sha256_hex(&text)
}

/// What weft wrote into a project: copy name -> path -> [`fingerprint`]. A
/// path is under one name only, the copy that wrote it last (two assistants
/// can ship the same `AGENTS.md`), and a copy with no path left under it
/// keeps its name here.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
struct Record(BTreeMap<String, BTreeMap<PathBuf, String>>);

impl Record {
    fn read(root: &Path) -> Result<Self> {
        let path = root.join(RECORD_FILE);
        let text = match std::fs::read(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        };
        let recovery = || {
            format!(
                "{} (what weft wrote into this project) cannot be used. Restore it from git, or delete it: \
                 weft then saves every file that differs from its own before replacing it",
                path.display()
            )
        };
        let record: Self = serde_json::from_slice(&text).with_context(recovery)?;
        // The file travels with the project, so it is somebody else's input
        // here: a path in it is removed when weft stops shipping it.
        for file in record.0.values().flat_map(BTreeMap::keys) {
            let inside = file.components().count() > 0 && file.components().all(|c| matches!(c, Component::Normal(_)));
            if !inside {
                return Err(anyhow::anyhow!("'{}' is not a path inside the project", file.display())).with_context(recovery);
            }
        }
        Ok(record)
    }

    /// Whether what stands at `path` is what weft wrote there.
    fn wrote(&self, path: &Path, seen: &OnDisk) -> bool {
        let OnDisk::File(hash) = seen else { return false };
        self.0.values().any(|files| files.get(path) == Some(hash))
    }

    /// Whether some copy is recorded to have written `path`.
    fn names(&self, path: &Path) -> bool {
        self.0.values().any(|files| files.contains_key(path))
    }
}

/// What stands at a path, links not followed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OnDisk {
    Nothing,
    /// By its [`fingerprint`].
    File(String),
    /// By where it points.
    Link(PathBuf),
    Folder,
}

impl OnDisk {
    fn at(path: &Path) -> Result<Self> {
        let look = || format!("inspect {}", path.display());
        let kind = match std::fs::symlink_metadata(path) {
            Ok(meta) => meta.file_type(),
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => return Ok(Self::Nothing),
            Err(e) => return Err(e).with_context(look),
        };
        if kind.is_symlink() {
            Ok(Self::Link(std::fs::read_link(path).with_context(look)?))
        } else if kind.is_dir() {
            Ok(Self::Folder)
        } else if kind.is_file() {
            Ok(Self::File(fingerprint(&std::fs::read(path).with_context(look)?)))
        } else {
            bail!("{} is neither a file, a folder nor a link; move it out of the way", path.display())
        }
    }
}

/// What a refresh saved before replacing it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Saved {
    /// The folder it is in, relative to the project; each file has the path
    /// there that it had in the project.
    pub folder: PathBuf,
    pub files: Vec<PathBuf>,
    /// The ones among them weft no longer ships, so nothing takes their
    /// place.
    pub taken_out: BTreeSet<PathBuf>,
    /// How weft stood towards the copies they were in the way of.
    pub standings: BTreeSet<Standing>,
}

struct NewFile {
    path: PathBuf,
    bytes: Vec<u8>,
    permissions: Permissions,
    /// What it replaces.
    seen: OnDisk,
}

/// A refresh decided and saved for, not yet applied.
pub struct Refresh {
    root: PathBuf,
    /// One refresh of a project at a time: two would each write the record
    /// without the other's part.
    _turn: File,
    removes: BTreeMap<PathBuf, OnDisk>,
    /// Folders standing where a file goes; every file in them is in
    /// `removes`.
    folders: Vec<PathBuf>,
    writes: Vec<NewFile>,
    /// Files whose content is right and whose executable bit is not.
    modes: Vec<(PathBuf, Permissions)>,
    /// The record to write, `None` when it is already the one on disk.
    record: Option<Record>,
    saved: Option<Saved>,
    leftovers: Vec<PathBuf>,
    unread: Vec<String>,
}

impl Refresh {
    /// Decide what bringing `copies` up to date in the project at `root`
    /// changes, and save every file that is not weft's to throw away. When
    /// two copies ship one path, the later one's file is the one written.
    pub fn prepare(root: &Path, copies: &[ProjectCopy]) -> Result<Self> {
        let state = root.join(".weft");
        let turn = file_lock::hold(&state.join("copies.lock"), || {
            eprintln!("waiting for another weft command that is refreshing files in {}", root.display())
        })
        .with_context(|| format!("take the turn to refresh files in {}", root.display()))?;
        let old = Record::read(root)?;

        let mut shipped: BTreeMap<&Path, (&ProjectCopy, &Path)> = BTreeMap::new();
        for copy in copies {
            shipped.extend(copy.files.iter().map(|(path, source)| (path.as_path(), (copy, source.as_path()))));
        }
        let mut record = old.clone();
        for copy in copies {
            for name in &copy.in_place_of {
                record.0.remove(name);
            }
        }
        for copy in copies {
            record.0.insert(copy.name.clone(), BTreeMap::new());
        }
        for files in record.0.values_mut() {
            files.retain(|path, _| !shipped.contains_key(path.as_path()));
        }

        // What weft wrote for these copies and does not ship any more.
        let mut dropped: BTreeMap<&Path, &ProjectCopy> = BTreeMap::new();
        let mut standings: BTreeMap<&str, Standing> = BTreeMap::new();
        for copy in copies {
            let before = copy.before_record(root, &old);
            let standing = match &before {
                _ if copy.is_recorded(&old) => Standing::Recorded,
                Some(_) => Standing::BeforeRecord,
                None => Standing::New,
            };
            standings.insert(&copy.name, standing);
            let recorded = std::iter::once(&copy.name).chain(&copy.in_place_of).filter_map(|name| old.0.get(name));
            dropped.extend(recorded.flat_map(BTreeMap::keys).map(|path| (path.as_path(), copy)));
            let once = before.into_iter().flatten().filter(|path| !old.names(path));
            dropped.extend(once.map(|path| (path, copy)));
        }
        dropped.retain(|path, _| !shipped.contains_key(path));

        let mut look = Look::new(root, copies, &old, &dropped, standings);
        let mut writes = Vec::new();
        let mut modes = Vec::new();
        for (path, (copy, source)) in &shipped {
            let bytes = std::fs::read(source).with_context(|| format!("read {}", source.display()))?;
            let permissions = std::fs::metadata(source).with_context(|| format!("inspect {}", source.display()))?.permissions();
            let hash = fingerprint(&bytes);
            record.0.entry(copy.name.clone()).or_default().insert(path.to_path_buf(), hash.clone());
            let seen = match look.way_to(path)? {
                Way::Open => OnDisk::at(&root.join(path))?,
                Way::Blocked { by, seen } => {
                    look.remove(by, seen, copy);
                    OnDisk::Nothing
                }
            };
            // The same file under the name it had before weft renamed it by
            // case alone: that name goes and this one is written, whatever
            // is in it. Seen as two files, removing the old name would take
            // the new one with it.
            if let Some(former) = look.former_name(path)? {
                look.remove_dropped(&former, seen.clone(), copy);
                writes.push(NewFile { path: path.to_path_buf(), bytes, permissions, seen });
                continue;
            }
            match &seen {
                OnDisk::File(on_disk) if *on_disk == hash => {
                    let now = std::fs::metadata(root.join(path)).with_context(|| format!("inspect {}", path.display()))?.permissions();
                    if runs(&now) != runs(&permissions) {
                        modes.push((path.to_path_buf(), permissions));
                    }
                    continue;
                }
                OnDisk::Nothing => {}
                OnDisk::Folder => {
                    look.remove_all_in(path, copy)?;
                    look.folders.push(path.to_path_buf());
                }
                OnDisk::File(_) | OnDisk::Link(_) => look.save_unless_weft_wrote(path, &seen, copy),
            }
            // Once its files are taken out, a folder is nothing.
            let seen = if seen == OnDisk::Folder { OnDisk::Nothing } else { seen };
            writes.push(NewFile { path: path.to_path_buf(), bytes, permissions, seen });
        }

        // A folder at a dropped path, or anything on the way to it that is
        // no folder, is somebody else's.
        for (path, copy) in &dropped {
            if matches!(look.way_to(path)?, Way::Blocked { .. }) {
                continue;
            }
            match OnDisk::at(&root.join(path))? {
                OnDisk::Nothing | OnDisk::Folder => {}
                seen => look.remove_dropped(path, seen, copy),
            }
        }

        let (leftovers, unread) = look.leftovers(&shipped)?;
        let Look { removes, save, saved_for, folders, .. } = look;
        let saved = match save.is_empty() {
            true => None,
            false => Some(Saved {
                folder: save_all(root, &save)?,
                taken_out: save.keys().filter(|path| dropped.contains_key(path.as_path())).cloned().collect(),
                files: save.into_keys().collect(),
                standings: saved_for,
            }),
        };
        let recorded = root.join(RECORD_FILE).is_file() && record == old;
        Ok(Self {
            root: root.to_path_buf(),
            _turn: turn,
            removes,
            folders,
            writes,
            modes,
            record: (!recorded).then_some(record),
            saved,
            leftovers,
            unread,
        })
    }

    /// What was saved, for the command to say BEFORE it applies the
    /// refresh, so the person knows where their files are even if it is
    /// stopped part way.
    pub fn saved(&self) -> Option<&Saved> {
        self.saved.as_ref()
    }

    /// The folders it could not look into for files weft does not ship, each
    /// with why. Nothing in them is touched.
    pub fn unread(&self) -> &[String] {
        &self.unread
    }

    /// Change the project, and give back what weft does not ship and found
    /// where only weft should write (a folder when nothing in it is
    /// shipped), left where it is. A file that changed since
    /// [`Refresh::prepare`] looked stops it: that content was not saved.
    pub fn apply(self) -> Result<Vec<PathBuf>> {
        // Out before in: a file goes where a folder was and the reverse,
        // and on a disk that ignores case a renamed file is one path.
        for (path, seen) in &self.removes {
            self.still(path, seen)?;
            let full = self.root.join(path);
            match std::fs::remove_file(&full) {
                Ok(()) => {}
                Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
                Err(e) => return Err(e).with_context(|| format!("remove {}", full.display())),
            }
            // The folders that leaves empty; the first one that is not ends
            // it, which is the ordinary case.
            for dir in path.ancestors().skip(1).take_while(|dir| !dir.as_os_str().is_empty()) {
                if std::fs::remove_dir(self.root.join(dir)).is_err() {
                    break;
                }
            }
        }
        for folder in &self.folders {
            remove_empty(&self.root.join(folder))?;
        }
        for file in &self.writes {
            self.still(&file.path, &file.seen)?;
            self.write(&file.path, &file.bytes, file.permissions.clone())?;
        }
        for (path, permissions) in &self.modes {
            let full = self.root.join(path);
            std::fs::set_permissions(&full, permissions.clone()).with_context(|| format!("set the mode of {}", full.display()))?;
        }
        // Last: a record naming a file not yet written would call the
        // person's own file weft's.
        if let Some(record) = &self.record {
            let mut text = serde_json::to_vec_pretty(record).context("write what weft copied")?;
            text.push(b'\n');
            self.write(Path::new(RECORD_FILE), &text, Permissions::from_mode(0o644))?;
        }
        Ok(self.leftovers)
    }

    /// Refuse to go on when `path` is no longer what was looked at. Nothing
    /// there any more is fine: there is nothing to lose.
    fn still(&self, path: &Path, seen: &OnDisk) -> Result<()> {
        let now = OnDisk::at(&self.root.join(path))?;
        if now != *seen && now != OnDisk::Nothing {
            bail!("{} changed while weft was refreshing it, so it was left as it is", path.display());
        }
        Ok(())
    }

    /// Put `bytes` at `path` in one rename, so a reader sees the old file or
    /// the new one. Written first under `.weft/`, where neither a version
    /// nor a build looks, or beside its place when that is on another disk
    /// (a frontend can be a link to one), which a rename cannot cross. Both
    /// names are fixed, so what a run stopped here leaves behind is taken
    /// by the next one.
    fn write(&self, path: &Path, bytes: &[u8], permissions: Permissions) -> Result<()> {
        let full = self.root.join(path);
        let parent = full.parent().expect("a copied file sits under the project");
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        let name = full.file_name().expect("a copied file has a name").to_string_lossy();
        let beside = parent.join(format!(".{name}.weft-incoming"));
        match move_in(&self.root.join(".weft").join("incoming"), &full, bytes, &permissions) {
            Err(e) if e.kind() == ErrorKind::CrossesDevices => move_in(&beside, &full, bytes, &permissions),
            moved => moved,
        }
        .with_context(|| format!("write {}", full.display()))
    }
}

/// Write `bytes` at `staged`, taking the place of a file left there, and
/// rename it to `full`. `staged` is gone afterwards either way.
fn move_in(staged: &Path, full: &Path, bytes: &[u8], permissions: &Permissions) -> std::io::Result<()> {
    match std::fs::remove_file(staged) {
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let write = || {
        let mut file = File::create_new(staged)?;
        file.write_all(bytes)?;
        file.set_permissions(permissions.clone())?;
        std::fs::rename(staged, full)
    };
    let moved = write();
    if moved.is_err() {
        // The error to report is the write's own.
        let _ = std::fs::remove_file(staged);
    }
    moved
}

/// Whether the two paths are one file on disk, as two spellings of a name
/// are where case is ignored.
fn same_file(one: &Path, other: &Path) -> bool {
    match (std::fs::symlink_metadata(one), std::fs::symlink_metadata(other)) {
        (Ok(one), Ok(other)) => (one.dev(), one.ino()) == (other.dev(), other.ino()),
        _ => false,
    }
}

fn lowercase(path: &Path) -> String {
    path.to_string_lossy().to_lowercase()
}

/// Whether going down to a path inside a copy meets only folders.
enum Way {
    Open,
    /// A file or a link stands where one of its folders would be.
    Blocked { by: PathBuf, seen: OnDisk },
}

/// The project as [`Refresh::prepare`] looks at it, and what it has decided
/// so far.
struct Look<'a> {
    root: &'a Path,
    copies: &'a [ProjectCopy],
    old: &'a Record,
    /// The dropped paths by their lowercase spelling.
    dropped: BTreeMap<String, Vec<&'a Path>>,
    removes: BTreeMap<PathBuf, OnDisk>,
    save: BTreeMap<PathBuf, OnDisk>,
    /// Every copy's standing, by its name.
    standings: BTreeMap<&'a str, Standing>,
    /// The standings of the copies the files in `save` were in the way of.
    saved_for: BTreeSet<Standing>,
    folders: Vec<PathBuf>,
}

impl<'a> Look<'a> {
    fn new(
        root: &'a Path,
        copies: &'a [ProjectCopy],
        old: &'a Record,
        dropped: &BTreeMap<&'a Path, &'a ProjectCopy>,
        standings: BTreeMap<&'a str, Standing>,
    ) -> Self {
        let mut by_lowercase: BTreeMap<String, Vec<&'a Path>> = BTreeMap::new();
        for path in dropped.keys() {
            by_lowercase.entry(lowercase(path)).or_default().push(*path);
        }
        Self {
            root,
            copies,
            old,
            dropped: by_lowercase,
            removes: BTreeMap::new(),
            save: BTreeMap::new(),
            standings,
            saved_for: BTreeSet::new(),
            folders: Vec::new(),
        }
    }

    /// The dropped path that names the very file standing at `path`, on a
    /// disk that ignores case.
    fn former_name(&self, path: &Path) -> Result<Option<PathBuf>> {
        let Some(spelled) = self.dropped.get(&lowercase(path)) else { return Ok(None) };
        let full = self.root.join(path);
        if !matches!(OnDisk::at(&full)?, OnDisk::File(_)) || matches!(self.way_to(path)?, Way::Blocked { .. }) {
            return Ok(None);
        }
        Ok(spelled.iter().find(|former| same_file(&self.root.join(former), &full)).map(|former| former.to_path_buf()))
    }

    /// Every folder from the top of the copy `path` belongs to down to it,
    /// checked in that order. A recorded path under no top of today's
    /// copies is checked from the project's root.
    fn way_to(&self, path: &Path) -> Result<Way> {
        let top = self
            .copies
            .iter()
            .flat_map(|copy| &copy.tops)
            .filter(|top| path.starts_with(top))
            .min_by_key(|top| top.components().count())
            .map_or(1, |top| top.components().count());
        for by in folders_above(path, top) {
            match OnDisk::at(&self.root.join(&by))? {
                OnDisk::Folder => {}
                OnDisk::Nothing => break,
                seen => return Ok(Way::Blocked { by, seen }),
            }
        }
        Ok(Way::Open)
    }

    /// Save what stands at `path`, in the way of `copy`.
    fn save(&mut self, path: &Path, seen: &OnDisk, copy: &ProjectCopy) {
        self.saved_for.insert(self.standings[copy.name.as_str()]);
        self.save.insert(path.to_path_buf(), seen.clone());
    }

    fn save_unless_weft_wrote(&mut self, path: &Path, seen: &OnDisk, copy: &ProjectCopy) {
        if !self.old.wrote(path, seen) {
            self.save(path, seen, copy);
        }
    }

    fn remove(&mut self, path: PathBuf, seen: OnDisk, copy: &ProjectCopy) {
        self.save_unless_weft_wrote(&path, &seen, copy);
        self.removes.insert(path, seen);
    }

    /// [`Look::remove`] for a path `copy` dropped. The record is a file
    /// anybody can edit, so its word is not taken for a path outside the
    /// copy's own folders: what is there is saved whoever wrote it.
    fn remove_dropped(&mut self, path: &Path, seen: OnDisk, copy: &ProjectCopy) {
        if !copy.tops.iter().any(|top| path.starts_with(top)) {
            self.save(path, &seen, copy);
        }
        self.remove(path.to_path_buf(), seen, copy);
    }

    /// [`Look::remove`] every file and link under the folder at `folder`.
    fn remove_all_in(&mut self, folder: &Path, copy: &ProjectCopy) -> Result<()> {
        for path in files_in(self.root, folder, &|_| false, None)? {
            let seen = OnDisk::at(&self.root.join(&path))?;
            self.remove(path, seen, copy);
        }
        Ok(())
    }

    /// What is in the copies' folders, stays there, is not shipped, and
    /// sits where only weft should write; and the folders that could not be
    /// read for it, each with why.
    fn leftovers(&self, shipped: &BTreeMap<&Path, (&ProjectCopy, &Path)>) -> Result<(Vec<PathBuf>, Vec<String>)> {
        let by_lowercase: BTreeMap<String, &Path> = shipped.keys().map(|path| (lowercase(path), *path)).collect();
        let is_shipped = |path: &Path| {
            shipped.contains_key(path)
                || by_lowercase
                    .get(&lowercase(path))
                    .is_some_and(|shipped| same_file(&self.root.join(path), &self.root.join(shipped)))
        };
        let mut unread = Vec::new();
        let shipped_folders: BTreeSet<&Path> = shipped.keys().flat_map(|path| path.ancestors().skip(1)).collect();
        let mut found = BTreeSet::new();
        for copy in self.copies {
            for top in &copy.tops {
                if OnDisk::at(&self.root.join(top))? != OnDisk::Folder {
                    continue;
                }
                for path in files_in(self.root, top, &copy.left_out, Some(&mut unread))? {
                    if is_shipped(&path) || self.removes.contains_key(&path) {
                        continue;
                    }
                    let named = folders_above(&path, top.components().count())
                        .into_iter()
                        .find(|folder| !shipped_folders.contains(folder.as_path()))
                        .unwrap_or(path);
                    if (copy.weft_own)(&named) {
                        found.insert(named);
                    }
                }
            }
        }
        Ok((found.into_iter().collect(), unread))
    }
}

/// The folders holding `path`, outermost first, starting with the one
/// `from` components deep.
fn folders_above(path: &Path, from: usize) -> Vec<PathBuf> {
    let parts: Vec<Component> = path.components().collect();
    (from..parts.len()).map(|depth| parts[..depth].iter().collect()).collect()
}

/// Every file and link under the folder at `folder`, relative to `root`,
/// links not followed and the entries `left_out` names passed over. A
/// folder that cannot be read is an error, or a line in `unread` when the
/// caller can go on without it.
fn files_in(
    root: &Path,
    folder: &Path,
    left_out: &dyn Fn(&str) -> bool,
    mut unread: Option<&mut Vec<String>>,
) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let mut pending = vec![folder.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let read = || format!("read {}", root.join(&dir).display());
        let entries = match (std::fs::read_dir(root.join(&dir)), unread.as_deref_mut()) {
            (Ok(entries), _) => entries,
            (Err(e), Some(unread)) => {
                unread.push(format!("{}: {e}", dir.display()));
                continue;
            }
            (Err(e), None) => return Err(e).with_context(read),
        };
        for entry in entries {
            let entry = entry.with_context(read)?;
            let name = entry.file_name();
            if left_out(&name.to_string_lossy()) {
                continue;
            }
            match entry.file_type().with_context(read)?.is_dir() {
                true => pending.push(dir.join(name)),
                false => out.push(dir.join(name)),
            }
        }
    }
    Ok(out)
}

/// Remove the folder at `dir` and the folders in it, which hold nothing
/// else any more.
fn remove_empty(dir: &Path) -> Result<()> {
    let remove = || format!("remove the folder {}, where weft puts a file", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(remove),
    };
    for entry in entries {
        let entry = entry.with_context(remove)?;
        if entry.file_type().with_context(remove)?.is_dir() {
            remove_empty(&entry.path())?;
        }
    }
    std::fs::remove_dir(dir).with_context(remove)
}

fn runs(permissions: &Permissions) -> bool {
    permissions.mode() & 0o111 != 0
}

/// Copy everything in `save` into a new folder under `.weft/replaced/`, and
/// give that folder back, relative to the project. All of it or none: a
/// copy that fails takes the folder away again, the project being
/// untouched.
fn save_all(root: &Path, save: &BTreeMap<PathBuf, OnDisk>) -> Result<PathBuf> {
    let time = chrono::Local::now().format("%Y-%m-%dT%H-%M-%S").to_string();
    let replaced = Path::new(".weft").join("replaced");
    std::fs::create_dir_all(root.join(&replaced)).with_context(|| format!("create {}", root.join(&replaced).display()))?;
    let mut folder = replaced.join(&time);
    let mut nth = 1;
    loop {
        match std::fs::create_dir(root.join(&folder)) {
            Ok(()) => break,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                nth += 1;
                folder = replaced.join(format!("{time}-{nth}"));
            }
            Err(e) => return Err(e).with_context(|| format!("create {}", root.join(&folder).display())),
        }
    }
    let into = root.join(&folder);
    for (path, seen) in save {
        if let Err(error) = save_one(&root.join(path), &into.join(path), seen) {
            let _ = std::fs::remove_dir_all(&into);
            return Err(error.context(format!("save {} before replacing it; nothing was changed", path.display())));
        }
    }
    Ok(folder)
}

fn save_one(from: &Path, to: &Path, seen: &OnDisk) -> Result<()> {
    std::fs::create_dir_all(to.parent().expect("a saved file sits under its folder"))?;
    match seen {
        OnDisk::Link(target) => std::os::unix::fs::symlink(target, to)?,
        _ => {
            std::fs::copy(from, to)?;
            if OnDisk::at(to)? != *seen {
                bail!("it changed while it was being saved; run the command again");
            }
            // On the disk before the file it came from is replaced.
            File::open(to)?.sync_all()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A weft checkout shipping one folder, and a project it is copied
    /// into at `kit/`.
    struct Rig {
        dir: tempfile::TempDir,
    }

    impl Rig {
        fn shipping(files: &[(&str, &str)]) -> Self {
            let rig = Self { dir: tempfile::tempdir().unwrap() };
            std::fs::create_dir_all(rig.root()).unwrap();
            rig.ship(files);
            rig
        }

        fn root(&self) -> PathBuf {
            self.dir.path().join("project")
        }

        /// What weft ships from now on, whole.
        fn ship(&self, files: &[(&str, &str)]) {
            let source = self.dir.path().join("shipped");
            if source.exists() {
                std::fs::remove_dir_all(&source).unwrap();
            }
            std::fs::create_dir_all(&source).unwrap();
            for (path, text) in files {
                put(&source, path, text);
            }
        }

        fn copy(&self) -> ProjectCopy {
            ProjectCopy::new("kit", |name| name == "node_modules", |_| true).with("kit", &self.dir.path().join("shipped")).unwrap()
        }

        fn refresh(&self) -> (Option<Saved>, Vec<PathBuf>) {
            let refresh = Refresh::prepare(&self.root(), &[self.copy()]).unwrap();
            let saved = refresh.saved().cloned();
            (saved, refresh.apply().unwrap())
        }

        fn put(&self, path: &str, text: &str) {
            put(&self.root(), path, text);
        }

        fn read(&self, path: &str) -> String {
            std::fs::read_to_string(self.root().join(path)).unwrap_or_else(|e| panic!("{path}: {e}"))
        }

        fn saved(&self, saved: &Option<Saved>, path: &str) -> String {
            self.read(saved.as_ref().expect("something was saved").folder.join(path).to_str().unwrap())
        }

        fn there(&self, path: &str) -> bool {
            std::fs::symlink_metadata(self.root().join(path)).is_ok()
        }
    }

    fn put(root: &Path, path: &str, text: &str) {
        let full = root.join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, text).unwrap();
    }

    fn paths(names: &[&str]) -> Vec<PathBuf> {
        names.iter().map(PathBuf::from).collect()
    }

    #[test]
    fn a_file_weft_wrote_is_replaced_silently_and_one_it_dropped_goes_with_its_folder() {
        let rig = Rig::shipping(&[("skills/a/SKILL.md", "one"), ("skills/old/SKILL.md", "old")]);
        assert_eq!(rig.refresh(), (None, vec![]));
        rig.ship(&[("skills/a/SKILL.md", "two")]);
        assert_eq!(rig.refresh(), (None, vec![]));
        assert_eq!(rig.read("kit/skills/a/SKILL.md"), "two");
        assert!(!rig.there("kit/skills/old"), "the folder it leaves empty goes too");
        assert!(!rig.there(".weft/replaced"));
    }

    #[test]
    fn a_file_somebody_added_inside_a_shipped_folder_stays() {
        let rig = Rig::shipping(&[("skills/a/SKILL.md", "one"), ("agents/a.md", "one")]);
        rig.refresh();
        rig.put("kit/skills/mine/SKILL.md", "mine");
        rig.put("kit/skills/a/notes.md", "mine");
        rig.put("kit/agents/mine.md", "mine");
        rig.put("kit/node_modules/x/index.js", "an install");
        rig.ship(&[("skills/a/SKILL.md", "two")]);
        let (saved, leftovers) = rig.refresh();
        assert_eq!(saved, None);
        assert_eq!(leftovers, paths(&["kit/agents", "kit/skills/a/notes.md", "kit/skills/mine"]));
        for path in ["kit/skills/mine/SKILL.md", "kit/skills/a/notes.md", "kit/agents/mine.md"] {
            assert_eq!(rig.read(path), "mine");
        }
        assert!(rig.there("kit/node_modules/x/index.js"));
        assert!(!rig.there("kit/agents/a.md"));
    }

    #[test]
    fn a_file_somebody_changed_is_saved_then_replaced_or_removed() {
        let rig = Rig::shipping(&[("a.md", "one"), ("dropped.md", "one")]);
        rig.refresh();
        rig.put("kit/a.md", "my a");
        rig.put("kit/dropped.md", "my dropped");
        rig.ship(&[("a.md", "two")]);
        let (saved, _) = rig.refresh();
        assert_eq!(rig.read("kit/a.md"), "two");
        assert!(!rig.there("kit/dropped.md"));
        assert_eq!(rig.saved(&saved, "kit/a.md"), "my a");
        assert_eq!(rig.saved(&saved, "kit/dropped.md"), "my dropped");
        let saved = saved.unwrap();
        assert_eq!(saved.files, paths(&["kit/a.md", "kit/dropped.md"]));
        assert_eq!(saved.standings, [Standing::Recorded].into());
    }

    #[test]
    fn a_project_without_a_record_loses_nothing() {
        let rig = Rig::shipping(&[("a/mod.rs", "two"), ("b/mod.rs", "same")]);
        rig.put("kit/a/mod.rs", "who wrote this?");
        rig.put("kit/b/mod.rs", "same");
        rig.put("kit/old/mod.rs", "dropped long ago");
        let (saved, leftovers) = rig.refresh();
        assert_eq!(rig.read("kit/a/mod.rs"), "two");
        assert_eq!(rig.saved(&saved, "kit/a/mod.rs"), "who wrote this?");
        let saved = saved.unwrap();
        assert_eq!(saved.files, paths(&["kit/a/mod.rs"]), "a file already right is not saved");
        assert_eq!(saved.standings, [Standing::New].into());
        assert_eq!(leftovers, paths(&["kit/old"]));
        assert_eq!(rig.read("kit/old/mod.rs"), "dropped long ago");
    }

    #[test]
    fn a_second_run_changes_nothing() {
        let rig = Rig::shipping(&[("a.md", "one"), ("b/c.md", "one")]);
        rig.put("kit/a.md", "mine");
        rig.refresh();
        let state = || {
            files_in(&rig.root(), Path::new(""), &|_| false, None)
                .unwrap()
                .into_iter()
                .map(|path| {
                    let meta = std::fs::metadata(rig.root().join(&path)).unwrap();
                    (path, meta.modified().unwrap(), meta.len())
                })
                .collect::<BTreeSet<_>>()
        };
        let before = state();
        assert_eq!(rig.refresh(), (None, vec![]));
        assert_eq!(state(), before);
    }

    /// The links at every depth: the copy's own folder, a folder in it, a
    /// file in it. Each is replaced as a link, kept as one, and what it
    /// points at is never written.
    #[test]
    fn a_link_is_replaced_as_a_link_and_never_written_through() {
        for at in ["kit", "kit/skills", "kit/skills/a.md"] {
            let rig = Rig::shipping(&[("skills/a.md", "shipped")]);
            let elsewhere = rig.dir.path().join("elsewhere");
            put(&elsewhere, "skills/a.md", "theirs");
            put(&elsewhere, "a.md", "theirs");
            let target = if at.ends_with(".md") { elsewhere.join("a.md") } else { elsewhere.clone() };
            std::fs::create_dir_all(rig.root().join(at).parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(&target, rig.root().join(at)).unwrap();

            let (saved, _) = rig.refresh();
            assert_eq!(rig.read("kit/skills/a.md"), "shipped");
            assert_eq!(OnDisk::at(&rig.root().join("kit/skills")).unwrap(), OnDisk::Folder, "{at}");
            assert!(matches!(OnDisk::at(&rig.root().join("kit/skills/a.md")).unwrap(), OnDisk::File(_)), "{at}");
            let saved = saved.unwrap();
            assert_eq!(saved.files, paths(&[at]));
            assert_eq!(OnDisk::at(&rig.root().join(&saved.folder).join(at)).unwrap(), OnDisk::Link(target));
            assert_eq!(std::fs::read_to_string(elsewhere.join("skills/a.md")).unwrap(), "theirs");
            assert_eq!(std::fs::read_to_string(elsewhere.join("a.md")).unwrap(), "theirs");
        }
    }

    /// A dropped file is not looked for through a link somebody put on the
    /// way to it since.
    #[test]
    fn a_dropped_file_is_never_removed_through_a_link() {
        let rig = Rig::shipping(&[("a.md", "one"), ("old/b.md", "one")]);
        rig.refresh();
        let elsewhere = rig.dir.path().join("elsewhere");
        put(&elsewhere, "b.md", "one");
        std::fs::remove_dir_all(rig.root().join("kit/old")).unwrap();
        std::os::unix::fs::symlink(&elsewhere, rig.root().join("kit/old")).unwrap();
        rig.ship(&[("a.md", "one")]);
        rig.refresh();
        assert!(elsewhere.join("b.md").exists());
        assert!(rig.there("kit/old"));
    }

    #[test]
    fn a_link_above_the_copy_is_the_projects_own_layout() {
        let rig = Rig::shipping(&[("a.md", "one")]);
        let site = rig.dir.path().join("site");
        std::fs::create_dir_all(&site).unwrap();
        std::os::unix::fs::symlink(&site, rig.root().join("front")).unwrap();
        let copy = ProjectCopy::new("lib", |_| false, |_| true).with("front/lib", &rig.dir.path().join("shipped")).unwrap();
        Refresh::prepare(&rig.root(), &[copy]).unwrap().apply().unwrap();
        assert_eq!(std::fs::read_to_string(site.join("lib/a.md")).unwrap(), "one");
        assert!(matches!(OnDisk::at(&rig.root().join("front")).unwrap(), OnDisk::Link(_)));
    }

    #[test]
    fn a_file_where_a_folder_goes_and_the_reverse_are_saved() {
        let rig = Rig::shipping(&[("a", "was a file"), ("b/x.md", "was in a folder")]);
        rig.refresh();
        rig.put("kit/b/deep/mine.md", "mine");
        rig.put("kit/c", "my file");
        rig.ship(&[("a/x.md", "now a folder"), ("b", "now a file"), ("c/x.md", "now a folder")]);
        let (saved, _) = rig.refresh();
        assert_eq!(rig.read("kit/a/x.md"), "now a folder");
        assert_eq!(rig.read("kit/b"), "now a file");
        assert_eq!(rig.read("kit/c/x.md"), "now a folder");
        assert_eq!(rig.saved(&saved, "kit/b/deep/mine.md"), "mine");
        assert_eq!(rig.saved(&saved, "kit/c"), "my file");
        assert_eq!(saved.unwrap().files, paths(&["kit/b/deep/mine.md", "kit/c"]), "what weft wrote itself is not saved");
    }

    #[test]
    fn a_run_stopped_part_way_loses_nothing_and_the_next_one_finishes() {
        let rig = Rig::shipping(&[("a.md", "one"), ("b.md", "one"), ("old.md", "one"), ("z.md", "one")]);
        rig.refresh();
        rig.put("kit/a.md", "my a");
        rig.ship(&[("a.md", "two"), ("b.md", "two"), ("z.md", "two")]);
        let refresh = Refresh::prepare(&rig.root(), &[rig.copy()]).unwrap();
        let first = refresh.saved().cloned();
        // Written while the refresh runs: it stops there, with `a.md` and
        // `b.md` replaced and no new record.
        rig.put("kit/z.md", "typed just now");
        let error = refresh.apply().unwrap_err().to_string();
        assert!(error.contains("kit/z.md changed"), "{error}");
        assert_eq!(rig.saved(&first, "kit/a.md"), "my a");
        assert_eq!(rig.read("kit/a.md"), "two");
        assert_eq!(rig.read("kit/z.md"), "typed just now");

        let (saved, _) = rig.refresh();
        assert_eq!(saved.as_ref().unwrap().files, paths(&["kit/z.md"]), "what the first run replaced is weft's");
        assert_eq!(rig.saved(&saved, "kit/z.md"), "typed just now");
        assert_eq!(rig.read("kit/z.md"), "two");
        assert!(!rig.there("kit/old.md"));
        assert_eq!(rig.refresh(), (None, vec![]));
    }

    #[test]
    fn two_copies_shipping_one_path_agree_on_who_wrote_it() {
        let rig = Rig::shipping(&[("one/AGENTS.md", "of one"), ("two/AGENTS.md", "of two")]);
        let shipped = rig.dir.path().join("shipped");
        let copy = |name: &str| ProjectCopy::new(name, |_| false, |_| true).with("AGENTS.md", &shipped.join(name).join("AGENTS.md")).unwrap();
        let run = |copies: &[ProjectCopy]| {
            let refresh = Refresh::prepare(&rig.root(), copies).unwrap();
            let saved = refresh.saved().cloned();
            refresh.apply().unwrap();
            saved
        };
        for copies in [vec![copy("one"), copy("two")], vec![copy("one"), copy("two")], vec![copy("one")], vec![copy("two")]] {
            assert_eq!(run(&copies), None, "neither one's file is a person's edit");
        }
        assert_eq!(rig.read("AGENTS.md"), "of two");
    }

    #[test]
    fn a_shipped_program_keeps_its_executable_bit() {
        let rig = Rig::shipping(&[("run.py", "x")]);
        let source = rig.dir.path().join("shipped/run.py");
        std::fs::set_permissions(&source, Permissions::from_mode(0o755)).unwrap();
        rig.refresh();
        let full = rig.root().join("kit/run.py");
        assert!(runs(&std::fs::metadata(&full).unwrap().permissions()));
        std::fs::set_permissions(&full, Permissions::from_mode(0o644)).unwrap();
        rig.refresh();
        assert!(runs(&std::fs::metadata(&full).unwrap().permissions()));
    }

    #[test]
    fn a_record_that_cannot_be_used_is_refused_with_nothing_changed() {
        for text in ["<<<<<<< HEAD", r#"{"kit": {"../outside.md": "x"}}"#, r#"{"kit": {"/etc/passwd": "x"}}"#] {
            let rig = Rig::shipping(&[("a.md", "two")]);
            rig.put("kit/a.md", "mine");
            rig.put(RECORD_FILE, text);
            let error = format!("{:#}", Refresh::prepare(&rig.root(), &[rig.copy()]).err().expect("refused"));
            assert!(error.contains(RECORD_FILE) && error.contains("delete it"), "{error}");
            assert_eq!(rig.read("kit/a.md"), "mine");
        }
    }

    impl Rig {
        fn refresh_with(&self, copy: ProjectCopy) -> (Option<Saved>, Vec<PathBuf>) {
            let refresh = Refresh::prepare(&self.root(), &[copy]).unwrap();
            let saved = refresh.saved().cloned();
            (saved, refresh.apply().unwrap())
        }
    }

    /// The paths weft once shipped are weft's in a project from before the
    /// record, and a person's in every other.
    #[test]
    fn a_once_shipped_path_goes_only_from_a_copy_made_before_the_record() {
        let once = || paths(&["kit/old/only.md", "kit/a/old.md", "kit/a.md"]);
        let rig = Rig::shipping(&[("a.md", "one"), ("a/new.md", "one")]);
        rig.put("kit/witness", "weft's");
        rig.put("kit/a.md", "one");
        rig.put("kit/old/only.md", "an older weft's");
        rig.put("kit/a/old.md", "an older weft's");
        rig.put("kit/a/mine.md", "mine");
        let (saved, leftovers) = rig.refresh_with(rig.copy().once_shipped("kit/witness", once()));
        let gone = paths(&["kit/a/old.md", "kit/old/only.md"]);
        for path in &gone {
            assert_eq!(rig.saved(&saved, path.to_str().unwrap()), "an older weft's");
            assert!(!rig.there(path.to_str().unwrap()));
        }
        assert!(!rig.there("kit/old"), "the folder it leaves empty goes too");
        let saved = saved.unwrap();
        assert_eq!(saved.files, gone);
        assert_eq!(saved.taken_out, gone.into_iter().collect());
        assert_eq!(saved.standings, [Standing::BeforeRecord].into());
        assert_eq!(leftovers, paths(&["kit/a/mine.md", "kit/witness"]));
        assert_eq!(rig.read("kit/a.md"), "one", "a path weft ships again is not taken out");

        rig.put("kit/old/only.md", "mine now");
        assert_eq!(rig.refresh_with(rig.copy().once_shipped("kit/witness", once())).0, None);
        assert_eq!(rig.read("kit/old/only.md"), "mine now");
    }

    /// A copy added to a project that never had it, whose person has a file
    /// at a path it ships and one at a path it once shipped: neither says
    /// weft was there.
    #[test]
    fn a_copy_that_was_not_there_yet_takes_nothing_out() {
        let rig = Rig::shipping(&[("a.md", "one")]);
        rig.put("kit/a.md", "mine");
        rig.put("kit/old.md", "mine");
        let (saved, leftovers) = rig.refresh_with(rig.copy().once_shipped("kit/witness", paths(&["kit/old.md"])));
        assert_eq!(rig.saved(&saved, "kit/a.md"), "mine");
        let saved = saved.unwrap();
        assert_eq!(saved.files, paths(&["kit/a.md"]));
        assert_eq!(saved.standings, [Standing::New].into());
        assert_eq!(leftovers, paths(&["kit/old.md"]));
        assert_eq!(rig.read("kit/old.md"), "mine");
    }

    #[test]
    fn a_copy_in_place_of_another_takes_out_what_weft_wrote_for_it() {
        let rig = Rig::shipping(&[("a.md", "one"), ("b.md", "one")]);
        rig.refresh();
        rig.put("kit/mine.md", "mine");
        rig.put("kit/b.md", "my b");
        rig.ship(&[("a.md", "two")]);
        let mut copy = rig.copy().in_place_of("kit");
        copy.name = "other".into();
        let (saved, leftovers) = rig.refresh_with(copy);
        let saved = saved.unwrap();
        assert_eq!(saved.files, paths(&["kit/b.md"]));
        assert_eq!(saved.standings, [Standing::Recorded].into());
        assert_eq!(leftovers, paths(&["kit/mine.md"]));
        assert_eq!(rig.read("kit/a.md"), "two");
        assert!(!rig.there("kit/b.md"));
        assert_eq!(recorded(&rig.root()).unwrap().into_keys().collect::<Vec<_>>(), ["other"]);
    }

    /// Whatever the disk does with case, the new spelling is there after.
    #[test]
    fn a_file_renamed_by_case_alone_is_there_after() {
        let rig = Rig::shipping(&[("Guide.md", "one"), ("Old/a.md", "one")]);
        rig.refresh();
        rig.ship(&[("guide.md", "one"), ("old/a.md", "one")]);
        assert_eq!(rig.refresh(), (None, vec![]));
        assert_eq!((rig.read("kit/guide.md"), rig.read("kit/old/a.md")), ("one".into(), "one".into()));
        assert_eq!(rig.refresh(), (None, vec![]));
    }

    /// Two names of one file, which is what a disk that ignores case shows
    /// for a rename by case: here a hard link, so any disk can.
    #[test]
    fn the_new_name_of_the_same_file_is_written_even_when_it_already_reads_right() {
        let rig = Rig::shipping(&[("Guide.md", "one")]);
        rig.refresh();
        let _ = std::fs::remove_file(rig.root().join("kit/guide.md"));
        if !rig.there("kit/Guide.md") {
            return; // The disk ignores case: the test above covers it.
        }
        std::fs::hard_link(rig.root().join("kit/Guide.md"), rig.root().join("kit/guide.md")).unwrap();
        rig.ship(&[("guide.md", "one")]);
        let refresh = Refresh::prepare(&rig.root(), &[rig.copy()]).unwrap();
        assert_eq!(refresh.saved(), None);
        assert_eq!(refresh.removes.keys().cloned().collect::<Vec<_>>(), paths(&["kit/Guide.md"]));
        assert_eq!(refresh.writes.iter().map(|file| file.path.clone()).collect::<Vec<_>>(), paths(&["kit/guide.md"]));
        refresh.apply().unwrap();
        assert_eq!(rig.read("kit/guide.md"), "one");
    }

    #[test]
    fn a_recorded_path_outside_the_copys_folders_is_saved_whatever_the_record_says() {
        let rig = Rig::shipping(&[("a.md", "one")]);
        rig.put("src/main.weft", "mine");
        rig.put(RECORD_FILE, &format!(r#"{{"kit": {{"src/main.weft": "{}"}}}}"#, sha256_hex(b"mine")));
        let (saved, _) = rig.refresh();
        assert_eq!(rig.saved(&saved, "src/main.weft"), "mine");
    }

    #[test]
    fn a_change_of_line_endings_alone_is_nobodys_edit() {
        let rig = Rig::shipping(&[("a.md", "one\ntwo\n"), ("b.md", "one\ntwo\n")]);
        rig.refresh();
        rig.put("kit/a.md", "one\r\ntwo\r\n");
        rig.put("kit/b.md", "one\r\ntwo\r\n");
        rig.ship(&[("a.md", "three\n"), ("b.md", "one\ntwo\n")]);
        assert_eq!(rig.refresh(), (None, vec![]));
        assert_eq!(rig.read("kit/a.md"), "three\n");
        assert_ne!(fingerprint(b"\0\r\n"), fingerprint(b"\0\n"), "a binary file is its bytes");
    }

    #[test]
    fn what_a_stopped_write_left_is_taken_by_the_next_run() {
        let rig = Rig::shipping(&[("a.md", "one")]);
        rig.put(".weft/incoming", "half a fi");
        rig.refresh();
        assert_eq!(rig.read("kit/a.md"), "one");
        assert!(!rig.there(".weft/incoming"));
    }

    #[test]
    fn a_folder_that_cannot_be_read_is_said_and_does_not_stop_the_refresh() {
        let rig = Rig::shipping(&[("a.md", "one")]);
        rig.put("kit/closed/mine.md", "mine");
        let closed = rig.root().join("kit/closed");
        std::fs::set_permissions(&closed, Permissions::from_mode(0o000)).unwrap();
        let readable = std::fs::read_dir(&closed).is_ok();
        let refresh = Refresh::prepare(&rig.root(), &[rig.copy()]).unwrap();
        let unread = refresh.unread().to_vec();
        refresh.apply().unwrap();
        std::fs::set_permissions(&closed, Permissions::from_mode(0o755)).unwrap();
        assert_eq!(rig.read("kit/a.md"), "one");
        // Root reads every folder.
        assert_eq!(unread.len(), usize::from(!readable));
        assert!(unread.iter().all(|line| line.starts_with("kit/closed: ")), "{unread:?}");
    }

    /// A line for a path weft ships would call weft's own file retired.
    #[test]
    fn no_retired_path_is_in_todays_checkout() {
        let repo = weft_catalog::weft_repo_root().unwrap();
        let mut count = 0;
        for path in retired_under("") {
            assert!(!repo.join(path).exists(), "weft ships {path} again: take its line out of project_copies_retired.txt");
            count += 1;
        }
        assert!(count <= 423, "the list is closed: the record says what weft wrote since");
    }
}
