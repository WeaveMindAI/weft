//! Weft Compiler: compiles Weft source code into a flat ProjectDefinition.
//!
//! The compiler:
//! 1. Parses Weft syntax (nodes, groups, connections with assignment syntax)
//! 2. Flattens groups: their members join the program with the group in
//!    their scope, and the lines through a group's ports are joined into
//!    wires end to end (`crate::wires`); a loop gets its two boundaries
//! 3. Produces a flat ProjectDefinition ready for run
//!
//! One entry, [`compile_lenient`]: source in, the flat project and every
//! [`SourceError`] out. It reads nothing but what the [`CompileFs`] it is
//! handed serves (`@include`d files, `@file` / `@asset` targets).

use uuid::Uuid;

// The marker's byte length is the LEXER's rule: the raw-JSON walk in
// `quote_markers` must bound markers exactly the way the tokenizer
// would, or the two would disagree about where a marker ends inside a
// compound value.
use crate::cst::lexer::marker_len;
use crate::file_reader::CompileFs;
/// The bare-identifier grammar for every name the language admits
/// (ports, entry keys, connection segments): exactly
/// `weft_core::is_rust_identifier`, because these names become
/// generated Rust items, and the tokenizer already refuses anything
/// looser.
pub(crate) use weft_core::is_rust_identifier as is_bare_ident;

use weft_core::node::NodeFeatures;
use weft_core::project::{
    ConfigFieldSpan, GroupBoundary, GroupBoundaryRole, GroupKind, InputDefinition, NodeDefinition,
    PortDefinition, Position, ProjectDefinition, Span,
};
use weft_core::weft_type::WeftType;

// ─── Source Error ────────────────────────────────────────────────────────────

/// One thing wrong at a place in the source: a line that does not parse,
/// a name the language refuses, a wire that cannot be joined. Lowering
/// collects every one it finds and keeps going ([`compile_lenient`]); a
/// caller that reports findings turns each into a diagnostic
/// ([`Self::diagnostic`]). A build step that fails as a whole (a manifest
/// that does not load, an image context that cannot be staged) is a
/// [`crate::error::BuildError`] instead.
#[derive(Debug, Clone)]
pub struct SourceError {
    /// Source range of the exact culprit (token/node), bounded as tightly as the
    /// error allows. 1-based lines, 0-based character columns, end-exclusive.
    pub span: Span,
    pub message: String,
    /// The file the span lives in, when it is NOT the compiled source:
    /// a parse error inside an `@include`d file keeps its own
    /// coordinates and names its file here. None = the compiled source.
    pub file: Option<String>,
    /// The nodes and groups the error breaks, by id
    /// (`weft_core::node::Diagnostic::subjects`): set on what an included
    /// file that does not compile leaves behind, so the program around it
    /// still compiles. Empty for an error in the entry file, which is
    /// about the program as a whole.
    pub subjects: Vec<String>,
}

impl SourceError {
    /// An error anchored to a span (the normal case: the offending token/node).
    pub fn at(span: Span, message: impl Into<String>) -> Self {
        Self { span, message: message.into(), file: None, subjects: Vec::new() }
    }

    /// The parts this error breaks ([`Self::subjects`]). Fills only when
    /// unset, like [`Self::in_file`]: an error a deeper include already
    /// pinned to its own placeholder keeps it.
    pub fn about(mut self, subject: &str) -> Self {
        if self.subjects.is_empty() {
            self.subjects.push(subject.to_string());
        }
        self
    }

    /// The finding this error is, for a caller that reports diagnostics.
    pub fn diagnostic(&self, code: &str) -> weft_core::node::Diagnostic {
        weft_core::node::Diagnostic::at(self.span, weft_core::node::Severity::Error, code, self.message.clone())
            .in_file(self.file.as_deref())
            .about(self.subjects.iter().cloned())
    }

    /// Stamp the file the span lives in. Fills only when unset, so an
    /// error already stamped by a deeper include keeps its own file.
    pub fn in_file(mut self, file: Option<&str>) -> Self {
        if self.file.is_none() {
            self.file = file.map(str::to_string);
        }
        self
    }

    /// 1-based start line (convenience for consumers that only show a line).
    pub fn line(&self) -> usize {
        self.span.start_line
    }
}

impl std::fmt::Display for SourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `[file:]line:col: message` (rustc/TSC convention; columns shown
        // 1-based). The file appears only for an error inside an
        // `@include`d file.
        if let Some(file) = &self.file {
            write!(f, "{file}:")?;
        }
        write!(f, "{}:{}: {}", self.span.start_line, self.span.start_column + 1, self.message)
    }
}

// ─── Intermediate Representations ────────────────────────────────────────────

#[derive(Debug, Clone)]
pub(crate) struct ParsedPort {
    pub(crate) name: String,
    port_type: WeftType,
    required: bool,
    /// True iff this port was auto-synthesized by the loop-lowering pass
    /// (the input side of a carry port). The editor renders these as ghost
    /// mirrors of the carry output; users edit the output, not this side.
    /// Never set on a user-declared port; never set on a non-loop group.
    synthesized_from_carry: bool,
    /// A non-fatal type error: the port was declared with an invalid / unknown
    /// type. The port is KEPT (typed with its own variable, `T__in__x`) so it
    /// doesn't vanish; this carries the diagnostic the caller records as a
    /// squiggle. `None` for a well-typed port.
    type_error: Option<String>,
    /// The VERBATIM type annotation the source header spells (no `?`), which
    /// becomes the port's `declared_type`. Never a re-print of the parsed
    /// type: re-printing expands a registry alias (`Thing` becomes
    /// `Thing={...}`) and turns an unparseable annotation into the port's
    /// own variable, and the editor writes the header back from this, so a
    /// re-print would overwrite what the author typed. A declared port with
    /// NO annotation (`(x)`) is stamped with the empty spelling, which a
    /// header rewrite writes back as the bare name, rather than dropping it
    /// as undeclared. `None` only for a port no header line declares (a
    /// carry-synthesized ghost).
    type_text: Option<String>,
    /// Declared `*name: Type`: a metadata port, whose value the body
    /// writes ([`weft_core::project::MetadataPort`]). Only a group's or a
    /// loop's output list may hold one; the lowering refuses it anywhere
    /// else.
    pub(crate) metadata: bool,
}

#[derive(Debug, Clone)]
struct ParsedNode {
    id: String,
    node_type: String,
    label: Option<String>,
    config: serde_json::Map<String, serde_json::Value>,
    parent_id: Option<String>,
    in_ports: Vec<ParsedPort>,
    out_ports: Vec<ParsedPort>,
    /// `[T: Media]` written after the node's type name: bounds on the
    /// type variables its header ports use.
    type_params: Vec<weft_core::weft_type::TypeParam>,
    one_of_required: Vec<Vec<String>>,
    /// The body says `@per_instance`: this node exists once per instance.
    per_instance: bool,
    /// Full source range of the declaration (header + config block).
    /// None for synthetic nodes (inline-expression children created
    /// during parsing have a span covering the inline fragment).
    span: Option<Span>,
    /// Source range of the header line (`id = NodeType`), used when
    /// adding a config field to a bare node.
    header_span: Option<Span>,
    /// Span + origin (inline vs connection-line) per config field name.
    config_spans: std::collections::BTreeMap<String, ConfigFieldSpan>,
    /// Config keys written with the `?` marker (`answer?: src.port`),
    /// which makes the port that key creates optional.
    optional_ports: std::collections::BTreeSet<String>,
    /// Set on an opaque `@include` interface node (Interface mode): the path
    /// of the included `.weft` file. The editor renders this node as an
    /// expandable group that navigates into the file.
    include_path: Option<String>,
    /// Interface mode only, on an `@include` node: what the file behind it
    /// holds, transitively through its own includes. The body is not in the
    /// graph, so without this the editor cannot tell that a project's only
    /// trigger or infra node lives inside an include.
    include_contents: Option<weft_core::project::IncludedContents>,
    /// The file this node's spans live in, when a full-mode `@include`
    /// spliced it out of another file. None = the compiled source.
    source_file: Option<String>,
    /// Interface mode only, on an `@include` node: the file's group's
    /// metadata ports, so a wire leaving one resolves in the editor as it
    /// does in the build. A node the source declares has none: its type's
    /// come from the catalog at enrich.
    metadata_ports: Vec<weft_core::project::MetadataPort>,
}

/// What lowering a node body produced: the config map plus the per-key
/// facts later passes read off it. One struct rather than a fistful of
/// `&mut` out-params, so adding a fact does not widen every signature
/// between here and the caller.
#[derive(Debug, Default)]
struct LoweredBody {
    config: serde_json::Map<String, serde_json::Value>,
    label: Option<String>,
    config_spans: std::collections::BTreeMap<String, ConfigFieldSpan>,
    /// Keys written `key?:`, which make the port that key creates optional.
    optional_ports: std::collections::BTreeSet<String>,
    /// `@require_one_of(...)` groups written inside the body.
    one_of_required: Vec<Vec<String>>,
    /// `@per_instance` written inside the body.
    per_instance: bool,
}

#[derive(Debug, Clone)]
struct ParsedConnection {
    source_id: String,
    source_port: String,
    /// Keys read off the source value on the way (`x.profile.wpm`
    /// carries `["wpm"]`); empty for a plain wire. See `Edge::path`.
    source_path: Vec<String>,
    target_id: String,
    target_port: String,
    /// Source range of the connection line (`target.port = source.port`).
    /// None for synthetic edges produced by inline expressions.
    span: Option<Span>,
    /// The file the span lives in, when a full-mode `@include` spliced
    /// this connection out of another file. None = the compiled source.
    source_file: Option<String>,
    /// The end is the group's own port seen from inside (`self.x`): the
    /// id is then the group's. Set by `rescope_endpoint`.
    source_inner: bool,
    target_inner: bool,
}

#[derive(Debug, Clone)]
struct ParsedGroup {
    id: String,
    /// What kind of container this is, the definition's own
    /// (`weft_core::project::GroupKind`). A loop's knobs (`parallel`,
    /// `over`, `carry`, `maxIters`, `trimOnMismatch`) are its `Loop`
    /// variant's config, filled while the braces lower
    /// ([`Self::loop_config_mut`]); `flatten_group` gives a loop its two
    /// boundary nodes (`LoopIn` / `LoopOut`) and copies them onto its
    /// `LoopIn`. Any other kind is no node: it runs as a scope
    /// (`weft_core::run::scope`).
    kind: GroupKind,
    in_ports: Vec<ParsedPort>,
    out_ports: Vec<ParsedPort>,
    /// The header's `*name: Type` ports, each with the value the body
    /// writes (`self.name = <literal>`); an include's call site carries
    /// its body's.
    metadata_ports: Vec<weft_core::project::MetadataPort>,
    /// `[T: Media]` written after `Group` / `Loop`: bounds on the type
    /// variables its ports use. A loop's two boundary nodes carry them and
    /// share their variables; any other kind keeps them on its definition.
    type_params: Vec<weft_core::weft_type::TypeParam>,
    nodes: Vec<ParsedNode>,
    connections: Vec<ParsedConnection>,
    child_groups: Vec<ParsedGroup>,
    anonymous: bool,
    includes: Vec<ParsedInclude>,
    /// Source spans of the loop's config fields (`parallel`, `over`, ...).
    /// The validate pass uses these so a diagnostic like `parallel-with-carry`
    /// highlights the `carry:` line, not the loop header.
    loop_config_spans: std::collections::BTreeMap<String, ConfigFieldSpan>,
    span: Option<Span>,
    header_span: Option<Span>,
    /// The file this group's spans (loop config spans included) live in,
    /// when a full-mode `@include` spliced it out of another file.
    /// None = the compiled source.
    source_file: Option<String>,
    /// The group's description: the plain `# ...` comment that is the first
    /// body line, text without the `# `. None when absent or empty.
    description: Option<String>,
    /// LITERALS written on this container's interface ports: `g.x = "hi"`
    /// from outside, or `_should_flow: false` in the braces. They land on
    /// the group's definition (a loop's on its `LoopIn`), and the runtime
    /// sends them when the group opens. A wired value is an ordinary edge
    /// and rides in `connections` instead.
    port_literals: serde_json::Map<String, serde_json::Value>,
    /// Where each `port_literals` entry was written, and in WHICH FORM
    /// (a braces field or a `g.x = ...` statement). An edit rewrites the
    /// value where it already lives, so the author's spelling survives.
    port_literal_spans: std::collections::BTreeMap<String, ConfigFieldSpan>,
}

impl ParsedGroup {
    /// True if `scoped_id` is already a member of this group by ANY declaration
    /// kind: a child node, a child group, or an `@include` alias. Same shared
    /// id namespace as the top level (`ParseState::has_top_level_id`), so the
    /// nested duplicate check must span all three. Ids are already scoped
    /// (`group_id.local`) when this is called.
    fn has_member_id(&self, scoped_id: &str) -> bool {
        self.nodes.iter().any(|n| n.id == scoped_id)
            || self.child_groups.iter().any(|g| g.id == scoped_id)
            || self.includes.iter().any(|x| x.alias == scoped_id)
    }

    /// A loop's config: its knobs as the braces wrote them. `None` for
    /// every other kind, which has none.
    fn loop_config(&self) -> Option<&serde_json::Map<String, serde_json::Value>> {
        match &self.kind {
            GroupKind::Loop { loop_config } => loop_config.as_object(),
            _ => None,
        }
    }

    /// Whether input `port` holds nothing and hands what reaches it to the
    /// nodes inside ([`InputDefinition::passes_through`]): every port of a
    /// group or an included file, and a loop's except the ones it iterates
    /// (`over`) or carries (`carry`), which launch its iterations.
    // SYNC: ParsedGroup::passes_through <-> packages/weft-graph/src/webview/lib/projection/apply.ts syncPassThrough
    fn passes_through(&self, port: &str) -> bool {
        let holds = |key: &str| read_loop_port_list_vetted(self.loop_config(), key).iter().any(|p| p == port);
        !(holds("over") || holds("carry"))
    }

    /// [`Self::loop_config`], to fill while the braces lower.
    fn loop_config_mut(&mut self) -> Option<&mut serde_json::Map<String, serde_json::Value>> {
        match &mut self.kind {
            GroupKind::Loop { loop_config } => loop_config.as_object_mut(),
            _ => None,
        }
    }
}

struct ParseState {
    nodes: Vec<ParsedNode>,
    connections: Vec<ParsedConnection>,
    groups: Vec<ParsedGroup>,
    /// `@include("path")` declarations, resolved after parse by
    /// `crate::include::resolve_includes` into either a full rescoped group
    /// (build) or an opaque interface node (interactive parse).
    includes: Vec<ParsedInclude>,
    errors: Vec<SourceError>,
}

impl ParseState {
    /// True if `id` is already declared at the top level by ANY declaration
    /// kind: a node, a group, or an `@include` alias. Nodes, groups, and
    /// include aliases share one id namespace (an include resolves into a
    /// group or node under its alias), so the duplicate check must span all
    /// three regardless of declaration order.
    fn has_top_level_id(&self, id: &str) -> bool {
        self.nodes.iter().any(|n| n.id == id)
            || self.groups.iter().any(|g| g.id == id)
            || self.includes.iter().any(|x| x.alias == id)
    }
}

/// A `c = @include("path")` declaration captured at parse time. `alias` is
/// the call-site name (the group id after resolution), `path` is the file to
/// splice, `span` is the decl's source range (diagnostics + the opaque node).
#[derive(Debug, Clone)]
pub(crate) struct ParsedInclude {
    pub alias: String,
    pub path: String,
    /// Source range of the `alias = @include(...)` decl (the include IS its
    /// header), used both for diagnostics and as the opaque node's span.
    pub span: Span,
    /// Values written on the alias's ports (`c.raw = "hi"`). An alias has
    /// no ports of its own until the include resolves, so they wait here
    /// and land on whatever it resolves to.
    pending_literals: Vec<LiteralFill>,
    /// The types visible where the `@include` line is written: the
    /// including file's own, and every enclosing scope's up to the
    /// catalog's. The included file compiles under them, so a type
    /// declared above an include reaches down into the file (and into
    /// whatever it includes in turn), the way it reaches into a group.
    types: std::sync::Arc<weft_core::weft_type::TypeRegistry>,
}

// ─── Public API ──────────────────────────────────────────────────────────────

/// How `@include` is resolved. `Full` compiles each included file once, as
/// a shared [`GroupKind::Body`] group, and makes every use of it a
/// [`GroupKind::Call`] group naming that body (build: one binary, one copy
/// of the body however many sites call it). `Interface` emits a single
/// opaque node carrying only the group's ports (interactive parse: the
/// editor renders an opaque block and navigates into the file to edit the
/// body).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeMode {
    Full,
    Interface,
}

/// Compile Weft source into a flat ProjectDefinition, the one lowering
/// every caller goes through. It ALWAYS returns a project, parsing as much
/// as possible and collecting every error instead of aborting: a single bad
/// line (e.g. a stray `debug` mid-edit) becomes one error, and every valid
/// node/edge around it still lands. What an empty error list means is the
/// caller's to decide: the editor renders around the errors, the build
/// turns the ones about some parts into broken parts
/// (`crate::compile_program`), and `crate::compile_strict` reports them.
///
/// Groups are flattened: a group's members join the program with the group
/// in their scope, and the lines through its ports are joined into wires
/// end to end (`crate::wires`). A loop also gets its two boundary nodes,
/// `{loopId}__in` and `{loopId}__out`.
///
/// `project_id` must be the real DB project_id: the source has no id field,
/// and downstream consumers (ownership checks, billing) trust this id.
/// `source_name` is the file's identity (e.g. `MyCleaner` from `my-cleaner.weft`,
/// or `Untitled` for an unsaved buffer). It's the id given to an anonymous
/// top-level group (`Group(){...}` with no `name =`), so a file's anon root has
/// the SAME id at parse, edit, and render: there's no sentinel to rename later.
pub fn compile_lenient(
    source: &str,
    project_id: Uuid,
    fs: CompileFs,
    include_mode: IncludeMode,
    source_name: Option<&str>,
) -> (ProjectDefinition, Vec<SourceError>) {
    compile_lenient_reading(source, project_id, fs, include_mode, source_name, None)
}

/// [`compile_lenient`], handing every `@file` it reads into a field to
/// `reads`: the build's compile, which names each by its content once
/// the program is checked (`crate::file_ref::name_contents`).
pub(crate) fn compile_lenient_reading(
    source: &str,
    project_id: Uuid,
    fs: CompileFs,
    include_mode: IncludeMode,
    source_name: Option<&str>,
    reads: Option<&mut Vec<crate::file_ref::ContentRead>>,
) -> (ProjectDefinition, Vec<SourceError>) {
    let mut errors = Vec::new();

    // Parse (the parser already builds a partial ParseState alongside errors).
    // The file's identity: derived from the filename for an anonymous top-level
    // group (`Group(){...}`), so the file's anon root has the same id at parse,
    // edit, and render. `None` is the project's ENTRY file, which may hold no
    // anonymous group at all: the lowering refuses one there.
    //
    // A file some other file includes is compiled under the types visible
    // where it is included, so opened on its own it reads exactly as the
    // build reads it.
    let mut state = match source_name.and_then(|id| types_where_included(&fs, id)) {
        Some(types) => types.scoped(|| parse_weft(source, source_name)),
        None => parse_weft(source, source_name),
    };
    errors.append(&mut state.errors);
    // Resolve `@include` declarations (Full inlines, Interface emits opaque
    // nodes), collecting errors.
    let mut bodies = Bodies::default();
    resolve_includes(&mut state, &fs, include_mode, &mut Vec::new(), &mut bodies, &mut errors);

    // Flatten the partial state into a project. flatten builds from whatever
    // the parser produced and never fails.
    let mut project = flatten(state, bodies, project_id, &mut errors);
    // After flattening, a literal sits on the node it fills, or on the
    // group whose port it is written on (`GroupDefinition.port_literals`:
    // a group's inputs and an include site's arguments). Resolve them once
    // here, using each field's recorded source file rather than whichever
    // include was visited last.
    crate::file_ref::resolve_project_file_refs(&mut project, &fs, &mut errors, reads);
    (project, errors)
}

/// The types visible where the file whose body id is `id` is included:
/// found by walking the program's includes from its entry file, each file
/// parsed under the types of the place that includes it, as the build
/// walks them. The first site in that walk answers; a type the file uses
/// that some later site does not see is the build's error to report, at
/// that site. `None` when the file is included nowhere (or there is no
/// project around it), and it then reads under the catalog's types alone.
fn types_where_included(fs: &CompileFs, id: &str) -> Option<std::sync::Arc<weft_core::weft_type::TypeRegistry>> {
    let root = fs.root?;
    let src = root.join(crate::project::SRC_DIR);
    let entry = fs.reader.resolve_and_read(root, &src, std::path::Path::new(crate::project::ENTRY_FILE)).ok()?;
    let state = parse_weft(entry.content.as_str(), None);
    let mut seen = vec![entry.file.identity.clone()];
    let entry_fs = fs.anchored_at(entry.file.identity.parent());
    find_site_types(&state.includes, &state.groups, &entry_fs, root, id, &mut seen)
}

fn find_site_types(
    includes: &[ParsedInclude],
    groups: &[ParsedGroup],
    fs: &CompileFs,
    root: &std::path::Path,
    id: &str,
    seen: &mut Vec<std::path::PathBuf>,
) -> Option<std::sync::Arc<weft_core::weft_type::TypeRegistry>> {
    let base = fs.base?;
    for inc in includes {
        let Ok(resolved) = fs.reader.resolve_and_read(root, base, std::path::Path::new(&inc.path)) else { continue };
        let body_id = crate::source_name::body_id(&resolved.file.from_root);
        if body_id == id {
            return Some(inc.types.clone());
        }
        if seen.contains(&resolved.file.identity) {
            continue;
        }
        seen.push(resolved.file.identity.clone());
        let sub = inc.types.clone().scoped(|| parse_weft(resolved.content.as_str(), Some(&body_id)));
        let sub_fs = fs.anchored_at(resolved.file.identity.parent());
        if let Some(found) = find_site_types(&sub.includes, &sub.groups, &sub_fs, root, id, seen) {
            return Some(found);
        }
    }
    for group in groups {
        if let Some(found) = find_site_types(&group.includes, &group.child_groups, fs, root, id, seen) {
            return Some(found);
        }
    }
    None
}

/// Strict parse of one included file. File references resolve on the final
/// node graph, where every input and its source location have one owner.
fn parse_checked(
    source: &str,
    source_id: &str,
) -> Result<ParseState, Vec<SourceError>> {
    let state = parse_weft(source, Some(source_id));
    if !state.errors.is_empty() {
        return Err(state.errors);
    }
    Ok(state)
}

// ─── Include resolution ───────────────────────────────────────────────────────

/// The display label for one of a loop's two boundaries. Single definition
/// of the shape, used at flatten. The loop reads as a person reads it
/// (`crate::source_name::display_name`), never as its id: an included
/// file's body id is its path, which no surface shows.
fn loop_boundary_label(group_id: &str, role: weft_core::project::GroupBoundaryRole) -> String {
    let suffix = match role {
        weft_core::project::GroupBoundaryRole::In => "in",
        weft_core::project::GroupBoundaryRole::Out => "out",
    };
    format!("{} ({suffix})", crate::source_name::display_name(group_id))
}

/// Every included file the compile has read, compiled ONCE each. A
/// file's body is one group, id'd by the file's name (`auth.weft` is
/// `Auth`), whatever site calls it and however many do; each site is a
/// [`GroupKind::Call`] group of its own that names the body. Two files
/// whose paths give the same id are refused: the path is the identity
/// the editor and the journal address the body by.
#[derive(Default)]
struct Bodies {
    groups: Vec<ParsedGroup>,
    /// Body id -> the canonical path it was read from.
    paths: std::collections::BTreeMap<String, std::path::PathBuf>,
}

/// Resolve every `@include("path")` in `state`, at the top level and inside
/// every group. `Full` registers each file's body once in `bodies` and puts
/// one [`GroupKind::Call`] group per include where the include was written;
/// `Interface` puts one opaque node per include carrying the file's ports.
/// `in_progress` is the cycle-detection stack of canonical file paths
/// currently being resolved.
fn resolve_includes(
    state: &mut ParseState,
    fs: &CompileFs,
    mode: IncludeMode,
    in_progress: &mut Vec<std::path::PathBuf>,
    bodies: &mut Bodies,
    errors: &mut Vec<SourceError>,
) {
    for inc in std::mem::take(&mut state.includes) {
        match place_include(&inc, None, fs, mode, in_progress, bodies, errors) {
            Some(IncludeResult::Site(site)) => state.groups.push(*site),
            Some(IncludeResult::Node(node)) => state.nodes.push(*node),
            None => {}
        }
    }
    // Resolve includes nested inside group bodies, anywhere in the tree.
    for group in &mut state.groups {
        resolve_group_includes(group, fs, mode, in_progress, bodies, errors);
    }
}

/// Resolve `@include`s declared inside a group body, recursing through child
/// groups. Full-mode includes become child groups; Interface-mode includes
/// become opaque member nodes.
fn resolve_group_includes(
    group: &mut ParsedGroup,
    fs: &CompileFs,
    mode: IncludeMode,
    in_progress: &mut Vec<std::path::PathBuf>,
    bodies: &mut Bodies,
    errors: &mut Vec<SourceError>,
) {
    for inc in std::mem::take(&mut group.includes) {
        let within = Within { group: &group.id, file: group.source_file.as_deref() };
        match place_include(&inc, Some(within), fs, mode, in_progress, bodies, errors) {
            Some(IncludeResult::Site(site)) => group.child_groups.push(*site),
            Some(IncludeResult::Node(node)) => group.nodes.push(*node),
            None => {}
        }
    }
    for child in &mut group.child_groups {
        resolve_group_includes(child, fs, mode, in_progress, bodies, errors);
    }
}

/// The group an `@include` is written in, and that group's file (`None`
/// for the compiled source itself).
#[derive(Clone, Copy)]
struct Within<'a> {
    group: &'a str,
    file: Option<&'a str>,
}

/// Resolve one `@include` written at the top level (`within` is `None`) or
/// inside a group, and hand back what goes where it was written: the call
/// site, the opaque node, or, for a full-mode include whose file does not
/// compile, the placeholder [`broken_include`] leaves. Every error the
/// include itself raises lands in `errors`, naming the file it is written
/// in; a value written on a port the site does not have breaks only the
/// site. `None` when nothing goes there (an interface-mode include that
/// did not resolve, an include outside any project).
fn place_include(
    inc: &ParsedInclude,
    within: Option<Within<'_>>,
    fs: &CompileFs,
    mode: IncludeMode,
    in_progress: &mut Vec<std::path::PathBuf>,
    bodies: &mut Bodies,
    errors: &mut Vec<SourceError>,
) -> Option<IncludeResult> {
    if fs.base.is_none() {
        errors.push(SourceError::at(inc.span, format!("@include(\"{}\") cannot be resolved outside a project", inc.path)));
        return None;
    }
    let file = within.and_then(|w| w.file);
    match resolve_one_include(inc, fs, mode, in_progress, bodies, errors) {
        Ok(IncludeResult::Site(mut site)) => {
            let mut fills = Vec::new();
            apply_pending_literals(inc, &mut site, &mut fills);
            errors.extend(fills.into_iter().map(|e| e.in_file(file).about(&site.id)));
            // The site is written in the including file (the body it calls
            // carries its own): a diagnostic on the `@include` line names
            // the file the line is in. The fills just landed with that
            // file's spans; the included group's own spans were already
            // stamped with its file, so only the fresh (file-less) entries
            // take this one. At the top level nothing is stamped: an
            // unstamped span already means "the compiled source".
            if let Some(file) = file {
                site.source_file.get_or_insert_with(|| file.to_string());
                for span in site.port_literal_spans.values_mut() {
                    span.source_file.get_or_insert_with(|| file.to_string());
                }
            }
            Some(IncludeResult::Site(site))
        }
        Ok(IncludeResult::Node(mut node)) => {
            apply_pending_literals_to_node(inc, &mut node, errors);
            Some(IncludeResult::Node(Box::new(member_of(*node, within))))
        }
        Err(errs) => match mode {
            IncludeMode::Full => {
                let (node, errs) = broken_include(inc, errs);
                errors.extend(errs.into_iter().map(|e| e.in_file(file)));
                Some(IncludeResult::Node(Box::new(member_of(node, within))))
            }
            IncludeMode::Interface => {
                errors.extend(errs);
                None
            }
        },
    }
}

/// An include's node (the opaque interface node, or the placeholder of one
/// that does not compile) as a member of the group it is written in: its
/// id is already scoped `group.child`, and `parent_id` gives it the group's
/// scope at flatten, like any other child node (without it, edges from
/// siblings trip the scope-reachability check). Its span is the `@include`
/// line, which is written in that group's file.
fn member_of(mut node: ParsedNode, within: Option<Within<'_>>) -> ParsedNode {
    if let Some(within) = within {
        node.parent_id = Some(within.group.to_string());
        if node.source_file.is_none() {
            node.source_file = within.file.map(str::to_string);
        }
    }
    node
}

/// Land an alias's pending port values on the group the include resolved
/// to: they are values on that group's interface ports, exactly as if the
/// group had been written in this file.
fn apply_pending_literals(
    inc: &ParsedInclude,
    group: &mut ParsedGroup,
    errors: &mut Vec<SourceError>,
) {
    for fill in &inc.pending_literals {
        apply_container_literal_fill(fill, group, errors);
    }
}

/// The same values, landing on the opaque node an interface-mode include
/// resolves to: that node carries the group's ports, so they are its
/// config fields. Its keys are the file's signature ports, never a node's
/// config vocabulary, so a port called `label` is filled like any other,
/// and a name outside the signature is refused here exactly as the build's
/// full mode refuses it on the call site.
fn apply_pending_literals_to_node(
    inc: &ParsedInclude,
    node: &mut ParsedNode,
    errors: &mut Vec<SourceError>,
) {
    for fill in &inc.pending_literals {
        if !container_port_declared(&fill.target_id, &fill.port, &node.in_ports, &node.metadata_ports, fill.span, errors) {
            continue;
        }
        let Some(value) = &fill.value else { continue };
        if let Some(k) = store_literal(&fill.port, value.clone(), &mut node.config, fill.span, errors) {
            node.config_spans.insert(k, ConfigFieldSpan::connection(fill.span));
        }
    }
}

/// What a full-mode `@include` whose file does not compile leaves in the
/// program: a placeholder node at the site's id, of the opaque include type
/// the editor's interface parse uses, with the file's path and no port, and
/// the file's errors pinned to it. The program around it compiles; a cut
/// that keeps the placeholder is refused with those errors
/// (`weft_core::project::Broken`), and one that does not never notices. A
/// line written against one of the site's ports finds no such port on the
/// placeholder, which breaks the line's two ends the same way.
fn broken_include(inc: &ParsedInclude, errs: Vec<SourceError>) -> (ParsedNode, Vec<SourceError>) {
    let node = ParsedNode {
        id: inc.alias.clone(),
        node_type: weft_core::project::INCLUDED_GROUP_TYPE.to_string(),
        label: None,
        config: serde_json::Map::new(),
        parent_id: None,
        in_ports: Vec::new(),
        out_ports: Vec::new(),
        type_params: Vec::new(),
        one_of_required: Vec::new(),
        per_instance: false,
        span: Some(inc.span),
        header_span: Some(inc.span),
        config_spans: Default::default(),
        optional_ports: Default::default(),
        include_path: Some(inc.path.clone()),
        include_contents: None,
        source_file: None,
        metadata_ports: Vec::new(),
    };
    let errs = errs.into_iter().map(|e| e.about(&inc.alias)).collect();
    (node, errs)
}

enum IncludeResult {
    /// Full mode: the call site, a [`GroupKind::Call`] group naming the
    /// body the file compiled to (registered in [`Bodies`]).
    Site(Box<ParsedGroup>),
    /// Interface mode: the opaque node carrying the file's ports.
    Node(Box<ParsedNode>),
}

/// Stamp `file` as the source of every node, connection, and nested group
/// in `group` that does not already carry one. Run on a full-mode include's
/// sub-parse BEFORE its own nested includes resolve, so each file's content
/// is stamped exactly once, with its own identity.
fn stamp_source_file(group: &mut ParsedGroup, file: &str) {
    let stamp_spans = |spans: &mut std::collections::BTreeMap<String, ConfigFieldSpan>| {
        for s in spans.values_mut() {
            if s.source_file.is_none() {
                s.source_file = Some(file.to_string());
            }
        }
    };
    if group.source_file.is_none() {
        group.source_file = Some(file.to_string());
    }
    // The per-field spans are stamped INDIVIDUALLY: a value filled onto
    // this group's interface later (`alias.port = v` in the INCLUDING
    // file) lands after this pass with its own file, and a diagnostic on
    // it must name that file, not this one.
    stamp_spans(&mut group.loop_config_spans);
    stamp_spans(&mut group.port_literal_spans);
    for n in &mut group.nodes {
        if n.source_file.is_none() {
            n.source_file = Some(file.to_string());
        }
        stamp_spans(&mut n.config_spans);
    }
    for c in &mut group.connections {
        if c.source_file.is_none() {
            c.source_file = Some(file.to_string());
        }
    }
    for g in &mut group.child_groups {
        stamp_source_file(g, file);
    }
}

/// Whether a parsed file has the shape an `@include` requires: exactly one
/// anonymous top-level Group and nothing else. The Group header is the
/// file's interface and the file name is its identity, so a named group,
/// several groups, a loose node, or a loose top-level connection are all
/// refused. Only the group is ever consumed, so anything else would be
/// silently dropped, which is why this has to be checked rather than
/// assumed.
fn is_one_anonymous_group(sub: &ParseState) -> bool {
    sub.nodes.is_empty()
        && sub.includes.is_empty()
        && sub.connections.is_empty()
        && sub.groups.len() == 1
        && sub.groups[0].anonymous
}

/// `errors` takes what the file's OWN includes leave behind when they do
/// not compile (each pinned to the placeholder it leaves in the body, see
/// [`broken_include`]); the `Err` is this include's own failure.
fn resolve_one_include(
    inc: &ParsedInclude,
    fs: &CompileFs,
    mode: IncludeMode,
    in_progress: &mut Vec<std::path::PathBuf>,
    bodies: &mut Bodies,
    errors: &mut Vec<SourceError>,
) -> Result<IncludeResult, Vec<SourceError>> {
    // A problem with the INCLUDE ITSELF (unresolvable path, cycle, wrong
    // file shape) anchors on the `@include` line here; an error INSIDE
    // the included file keeps its own span and names its file, so the
    // editor jumps to the real line.
    let at_include = |message: String| vec![SourceError::at(inc.span, message)];
    // The caller has already gated `fs.base.is_none()` (an `@include` outside a
    // project), so an anchor is present here, and a root with it.
    let base = fs
        .base
        .expect("resolve_one_include called with no fs anchor");
    let root = fs
        .root
        .expect("resolve_one_include called with no project root");
    // Resolve + read through the active backing (disk, in-memory map, DB rows):
    // it owns join, the trusted-tree containment check, and the read, and returns
    // the backing-agnostic identity used below for cycle detection and for
    // deriving the included file's own directory.
    let resolved = fs
        .reader
        .resolve_and_read(root, base, std::path::Path::new(&inc.path))
        .map_err(|e| at_include(format!("@include {e}")))?;
    let canonical = resolved.file.identity;
    let from_root = resolved.file.from_root;
    if in_progress.contains(&canonical) {
        return Err(at_include(format!("@include cycle: {:?} includes itself", inc.path)));
    }

    let source = resolved.content;
    let included_dir = canonical.parent().map(|p| p.to_path_buf());
    let included_fs = fs.anchored_at(included_dir.as_deref());

    // The file's identity is its PATH from the project root, as an id no
    // program can spell (`lib/auth.weft` is `@lib:auth`): the same id
    // the editor gives the file when it shows it on its own, and the id
    // the journal's rows carry for its nodes beside the call frames. The
    // file is parsed with that id as its anon-root id, so its group
    // lowers to it and its internals to `@lib:auth.*` with no rescope
    // pass, whichever site (and however many) calls it. Nobody reads the
    // id: a person names the file's nodes through a site (`auth.check`).
    let body_id = crate::source_name::body_id(&from_root);
    if let Some(other) = bodies.paths.get(&body_id).filter(|p| **p != canonical) {
        return Err(at_include(format!(
            "@include(\"{}\"): the file takes the id `{body_id}` from its path, and {} already took it; \
             the two paths differ only in characters a body id cannot hold, so rename one of them",
            inc.path,
            other.display()
        )));
    }
    // Every site parses the file under the types visible AT that site:
    // a type the file uses has to reach it from every place that
    // includes it, and a site where one does not is refused here, with
    // the file's own error. The body itself is still compiled once
    // (below); a named type has one shape project-wide, so every site
    // that compiles resolves it to the same one.
    let mut sub = inc.types.clone().scoped(|| parse_checked(source.as_str(), &body_id))
        .map_err(|errs| {
            // The errors keep their own spans and name the included
            // file (a deeper include's stamp wins), so a click lands
            // on the real line rather than on this `@include`.
            errs.into_iter()
                .map(|e| e.in_file(Some(&canonical.to_string_lossy())))
                .collect::<Vec<_>>()
        })?;

    if !is_one_anonymous_group(&sub) {
        return Err(at_include(format!(
            "@include(\"{}\"): an included file must be exactly one anonymous top-level Group, e.g. `Group(in: T) -> (out: U) {{ ... }}`",
            inc.path
        )));
    }
    let mut group = sub.groups.pop().unwrap();

    match mode {
        IncludeMode::Interface => {
            // Opaque block: a node carrying only the group's ports. The body
            // is not loaded; the editor navigates into the file to edit it.
            let node = ParsedNode {
                id: inc.alias.clone(),
                node_type: weft_core::project::INCLUDED_GROUP_TYPE.to_string(),
                label: None,
                config: serde_json::Map::new(),
                parent_id: None,
                // The declared spellings belong to the INCLUDED file's group
                // header, not to this file's `@include` line (which declares
                // no ports at all), so they are stripped: a stamped port
                // would make the editor write a signature onto a decl that
                // has no signature slot.
                in_ports: group.in_ports.iter().cloned()
                    .map(|mut p| { p.type_text = None; p }).collect(),
                out_ports: group.out_ports.iter().cloned()
                    .map(|mut p| { p.type_text = None; p }).collect(),
                type_params: group.type_params.clone(),
                one_of_required: Vec::new(),
                per_instance: false,
                span: Some(inc.span),
                header_span: Some(inc.span),
                config_spans: Default::default(),
                optional_ports: Default::default(),
                include_path: Some(inc.path.clone()),
                include_contents: Some(include_node_types_and_files(
                    &group,
                    &included_fs,
                    in_progress,
                    &canonical,
                    &from_root,
                )),
                source_file: None,
                // The file's metadata ports, the header spelling and the
                // line stripped as for the ports above. A value the file
                // gathers from its own members is not known here, where
                // the file is not opened: `crate::included_metadata_values`
                // works it out.
                metadata_ports: group.metadata_ports.iter().cloned()
                    .map(|mut m| { m.declared_type = None; m.span = None; m.written = None; m }).collect(),
            };
            Ok(IncludeResult::Node(Box::new(node)))
        }
        IncludeMode::Full => {
            // The body is compiled ONCE: the first site to reach the file
            // registers it, every later site finds it registered and only
            // adds its own call site.
            if !bodies.paths.contains_key(&body_id) {
                // The id is taken before the file's own includes resolve,
                // so a file reached from inside them that lands on the same
                // id is refused above instead of registering underneath.
                bodies.paths.insert(body_id.clone(), canonical.clone());
                // Everything read out of this file keeps ITS coordinates, so
                // stamp its file identity onto every node/edge/group that
                // does not already carry one (a nested include stamped its
                // own file first). Diagnostics then name the right file.
                stamp_source_file(&mut group, &canonical.to_string_lossy());
                // Resolve the body's OWN nested @includes first, against the
                // included file's directory (not the parent's). The cycle
                // stack guards self-inclusion, through however many files.
                in_progress.push(canonical.clone());
                let mut errs = Vec::new();
                resolve_group_includes(&mut group, &included_fs, mode, in_progress, bodies, &mut errs);
                in_progress.pop();
                // What a nested include left behind is pinned to the
                // placeholder it left in this body (and a value on one of
                // its sites' ports to that site): the body compiles around
                // it, and only the places that need it are broken. An error
                // already stamped with its own file keeps it; an unstamped
                // one is about this body's file.
                errors.extend(errs.into_iter().map(|e| e.in_file(Some(&canonical.to_string_lossy()))));
                // A body is a shared definition, not the root of a
                // standalone component: clear the flag so it cannot trip
                // the component-validation rule (which treats a top-level
                // anonymous group as "this file IS a component").
                group.anonymous = false;
                group.kind = GroupKind::Body;
                bodies.groups.push(group);
            }
            let body = bodies.groups.iter().find(|b| b.id == body_id).expect("registered just above");
            // The site: the alias's group in THIS file, with the body's
            // interface and nothing inside. Its values (a literal written on
            // an alias port) land on it like on any container; the caller
            // applies them next.
            let site = ParsedGroup {
                id: inc.alias.clone(),
                kind: GroupKind::Call { body: body_id, runs: None },
                in_ports: body.in_ports.clone(),
                out_ports: body.out_ports.clone(),
                // The body's, value and all: a wire from `site.tool` takes
                // what the file writes. The header spelling and the line
                // are the file's, not this one's.
                metadata_ports: body.metadata_ports.iter().cloned()
                    .map(|mut m| { m.declared_type = None; m.span = None; m }).collect(),
                type_params: body.type_params.clone(),
                nodes: Vec::new(),
                connections: Vec::new(),
                child_groups: Vec::new(),
                anonymous: false,
                includes: Vec::new(),
                loop_config_spans: Default::default(),
                port_literals: Default::default(),
                port_literal_spans: Default::default(),
                span: Some(inc.span),
                header_span: Some(inc.span),
                // Written in the including file, whose spans carry no stamp.
                source_file: None,
                description: body.description.clone(),
            };
            Ok(IncludeResult::Site(Box::new(site)))
        }
    }
}

/// The node types and file paths behind an interface-mode `@include`,
/// reached through its own includes as well. Interface mode keeps only the
/// group's ports, so the body's nodes never enter the graph and the editor
/// would otherwise read an include as an empty box: a project whose only
/// trigger or only infra node lives in one had no Activate button and no
/// infra controls.
///
/// Types, not roles: `requiresInfra` and `has_trigger` come back FALSE
/// from here whatever the file holds, because deciding what a type means
/// takes the catalog and the parser has none. `enrich` settles them from
/// the types (`enrich::enrich_collecting`), so between parse and enrich
/// those two booleans are not yet answers.
///
/// A nested file that cannot be read, cannot be parsed, or has a shape an
/// `@include` refuses contributes nothing, and nothing is reported: this
/// runs inside the editor's lenient parse, whose job is to keep drawing
/// the graph through a broken dependency. The cost is real and worth
/// naming: a DIRECTLY included broken file is reported (the `@include`
/// line gets the error), while one reached only through another include
/// is silent, because interface mode never loads nested bodies and so has
/// no diagnostic channel here. Such a project fails at build with the
/// file named.
fn include_node_types_and_files(
    group: &ParsedGroup,
    fs: &CompileFs,
    in_progress: &[std::path::PathBuf],
    canonical: &std::path::Path,
    from_root: &std::path::Path,
) -> weft_core::project::IncludedContents {
    let mut contents = weft_core::project::IncludedContents::default();
    contents.files.push(crate::file_reader::slashed(from_root));
    // The cycle stack for this walk starts with the file we are already
    // inside, so a file that includes itself (directly or through a chain)
    // is visited once.
    let mut seen: Vec<std::path::PathBuf> = in_progress.to_vec();
    seen.push(canonical.to_path_buf());
    collect_included_contents(group, fs, &mut seen, &mut contents);
    contents.node_types.sort();
    contents.node_types.dedup();
    contents.files.sort();
    contents.files.dedup();
    contents
}


/// Walk one parsed group: its own nodes' types, then down its child groups,
/// then into each file it includes.
fn collect_included_contents(
    group: &ParsedGroup,
    fs: &CompileFs,
    seen: &mut Vec<std::path::PathBuf>,
    contents: &mut weft_core::project::IncludedContents,
) {
    // A `@per_instance` node is not counted: its copies are each instance's
    // to run, so it gives the project nothing to activate or start.
    // SYNC: shared roles <-> crates/weft-dispatcher/src/api/project.rs gather_action_snapshot (source_infra, shared_triggers)
    for node in group.nodes.iter().filter(|node| !node.per_instance) {
        contents.node_types.push(node.node_type.clone());
    }
    for child in &group.child_groups {
        collect_included_contents(child, fs, seen, contents);
    }
    let (Some(base), Some(fs_root)) = (fs.base, fs.root) else {
        return;
    };
    for inc in &group.includes {
        let Ok(resolved) = fs.reader.resolve_and_read(fs_root, base, std::path::Path::new(&inc.path)) else {
            continue;
        };
        if seen.contains(&resolved.file.identity) {
            continue;
        }
        // The real resolution also refuses two paths whose body ids
        // collide. That rule is not repeated here: this walk only unions
        // node types and file paths, and two colliding files union to the
        // same answer whether or not the clash is caught, so a third copy
        // of the rule in a pass that cannot report it would change no
        // outcome. The build refuses the project and names both files.
        // Parsed under the id the file takes from its path, the same one
        // the real resolution gives it, so the ids here are the ids the
        // build will use. Passing the call-site alias instead would be a
        // second spelling of the file's identity.
        let body_id = crate::source_name::body_id(&resolved.file.from_root);
        // Under the types visible at the include, as the build parses it.
        let Ok(mut sub) = inc.types.clone().scoped(|| parse_checked(resolved.content.as_str(), &body_id)) else {
            continue;
        };
        // A file the build would refuse: counting its contents would
        // describe a project that cannot exist. It is passed over here
        // rather than reported, because this walk runs during the
        // editor's parse and its whole job is to keep drawing.
        if !is_one_anonymous_group(&sub) {
            continue;
        }
        let nested = sub.groups.pop().expect("length checked");
        contents.files.push(crate::file_reader::slashed(&resolved.file.from_root));
        seen.push(resolved.file.identity.clone());
        // Anchored at the nested file's OWN directory: an `@include` path is
        // relative to the file that writes it.
        let nested_fs = fs.anchored_at(resolved.file.identity.parent());
        collect_included_contents(&nested, &nested_fs, seen, contents);
    }
}

// ─── Parser ──────────────────────────────────────────────────────────────────

/// Accumulator for inline-expression children and their connection edges.
/// When a `key: Type { ... }.port` inline is detected inside a config block
/// (or on the RHS of a connection), the parser appends the resulting child
/// node and the synthetic edge to this scope. The caller merges them into
/// its own scope (root project or group body).
#[derive(Default)]
struct InlineScope {
    nodes: Vec<ParsedNode>,
    connections: Vec<ParsedConnection>,
}

// ─── CST lowering: the single parser ─────────────────────────────────────────
//
// `parse_weft` is the one parser for `.weft`. It parses source into the lossless
// CST (`crate::cst`), then LOWERS that tree into the `ParseState` AST that the
// rest of the pipeline (`@file`/`@include` resolution, `flatten`, codegen)
// consumes. So there is ONE place that reads raw text (the CST lexer/parser);
// everything downstream is a projection of it.
//
// The CST handles the delimiting (where a node/group/value begins and ends)
// structurally, so the lowering hands each construct's clean text slice to the
// pure value-parsers (`WeftType::parse`, `parse_kv`, `store_config_value`,
// inline-expression synthesis, ...). Spans are derived from CST byte ranges via
// `LineIndex` (1-based lines, the form `flatten`/`NodeDefinition` and the editor
// diagnostics expect).

/// Byte offset → 1-based (line, char-column), for turning a CST `text_range()`
/// into the `Span`s the AST and diagnostics carry. Columns are CHARACTER counts
/// from the line start (0-based), not byte offsets, so a span over `héllo` is
/// correct in an editor (what rustc/TSC/LSP report).
struct LineIndex<'s> {
    source: &'s str,
    /// Byte offset of the start of each line (line i starts at `starts[i]`).
    starts: Vec<usize>,
}

impl<'s> LineIndex<'s> {
    fn new(source: &'s str) -> Self {
        let mut starts = vec![0usize];
        for (i, b) in source.bytes().enumerate() {
            if b == b'\n' {
                starts.push(i + 1);
            }
        }
        LineIndex { source, starts }
    }

    /// 1-based line number containing byte offset `off`.
    fn line(&self, off: usize) -> usize {
        match self.starts.binary_search(&off) {
            Ok(i) => i + 1,
            Err(i) => i, // i = count of starts <= off = the 1-based line
        }
    }

    /// 0-based CHARACTER column of byte offset `off` within its line.
    fn col(&self, off: usize) -> usize {
        let line_start = self.starts[self.line(off).saturating_sub(1)];
        let off = off.min(self.source.len());
        self.source[line_start..off].chars().count()
    }

    /// The (line, char-col) of a byte offset.
    fn pos(&self, off: usize) -> (usize, usize) {
        (self.line(off), self.col(off))
    }

    /// A `Span` covering a byte range, columns as character counts. `end` is
    /// exclusive (the CST convention), so the span ends at the column just past
    /// the last contained char.
    fn span_for(&self, start: usize, end: usize) -> Span {
        let (start_line, start_column) = self.pos(start);
        let (end_line, end_column) = self.pos(end.max(start));
        Span { start_line, start_column, end_line, end_column }
    }

    /// `Span` of a CST node's CONTENT (leading trivia skipped). The single home
    /// for "where does this node really start", used by diagnostics + config
    /// spans so they point at what the user wrote, not the blank line above it.
    fn span_of(&self, node: &crate::cst::SyntaxNode) -> Span {
        let start: usize = content_start(node).into();
        let end: usize = node.text_range().end().into();
        self.span_for(start, end)
    }

    /// `Span` of a single token (tight: just the token's own range).
    fn span_of_token(&self, tok: &crate::cst::SyntaxToken) -> Span {
        let r = tok.text_range();
        self.span_for(r.start().into(), r.end().into())
    }
}

/// The byte offset where a node's CONTENT begins, skipping leading trivia (a
/// decl/connection owns its leading comment/blank-line trivia per the CST
/// attachment rule). The single trivia-skip, shared by span computation and
/// structural-error reporting.
fn content_start(node: &crate::cst::SyntaxNode) -> rowan::TextSize {
    node.descendants_with_tokens()
        .find(|e| e.as_token().map(|t| !t.kind().is_trivia()).unwrap_or(false))
        .map(|e| e.text_range().start())
        .unwrap_or_else(|| node.text_range().start())
}

/// Parse source into the `ParseState` AST via the CST. The single parser: it
/// reads raw text once (the CST), and lowers that tree into `ParseState`.
/// `source_id` is the id an anonymous top-level group takes (an included
/// file's body id); `None` is the entry file, where one is refused.
fn parse_weft(source: &str, source_id: Option<&str>) -> ParseState {
    use crate::cst::nodes::{Decl as CstDecl, WeftFile};
    let root = crate::cst::parse(source);
    let li = LineIndex::new(source);
    let mut state = ParseState {
        nodes: Vec::new(),
        connections: Vec::new(),
        groups: Vec::new(),
        includes: Vec::new(),
        errors: Vec::new(),
    };
    let Some(file) = WeftFile::cast(root) else {
        return state;
    };
    // The file is a scope: its `type` declarations are visible to every
    // header and signature lowered below, in any order.
    let types = scope_type_registry(file.syntax(), &li, &mut state.errors);
    types.scoped(|| {
        // Top-level items: an InlineScope accumulates inline-expr children + edges.
        let mut inline = InlineScope::default();
        // Defer top-level connections: a `node.field = <literal>` connection is
        // really a config-origin field on `node`, which we can only attribute once
        // the target node is lowered. Collect the CST connection nodes first.
        let mut conn_nodes: Vec<crate::cst::SyntaxNode> = Vec::new();
        for child in file.syntax().children() {
            match child.kind() {
                crate::cst::SyntaxKind::CONNECTION => conn_nodes.push(child.clone()),
                crate::cst::SyntaxKind::NODE_DECL
                | crate::cst::SyntaxKind::GROUP_DECL
                | crate::cst::SyntaxKind::LOOP_DECL
                | crate::cst::SyntaxKind::INCLUDE_DECL => {
                    if let Some(decl) = CstDecl::cast(child.clone()) {
                        lower_decl(&decl, None, source_id, &li, &mut state, &mut inline);
                    }
                }
                _ => {}
            }
        }
        for cn in conn_nodes {
            lower_top_level_connection(&cn, &li, &mut state, &mut inline);
        }
        // Merge top-level inline-expr children + edges.
        merge_inline_nodes(&mut state.nodes, inline.nodes, &mut state.errors);
        state.connections.extend(inline.connections);
    });

    // Structural error detection over the CST: an ERROR node is unparseable
    // content (e.g. `this is not valid syntax` at root), and a BODY missing its
    // closing `}` is an unclosed block. Both are loud per-line diagnostics.
    detect_structural_errors(file.syntax(), &li, &mut state.errors);
    state
}

/// The type registry a scope lowers under: whatever is visible around it
/// (the catalog's table at file level, the enclosing scope's registry
/// inside a group body) plus the `type Name = ...` declarations that are
/// direct children of `scope`. Declaration order does not matter; a
/// reference cycle, an unknown name, an invalid body, or a name already
/// visible (nothing shadows) is a compile error at the declaration, and
/// the scope then lowers under the surrounding registry so every other
/// diagnostic still comes out.
fn scope_type_registry(
    scope: &crate::cst::SyntaxNode,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> std::sync::Arc<weft_core::weft_type::TypeRegistry> {
    use crate::cst::nodes::TypeDecl;
    use weft_core::weft_type::{Redeclaration, TypeRegistry};
    let outer = TypeRegistry::current();
    let decls: Vec<TypeDecl> = scope
        .children()
        .filter_map(TypeDecl::cast)
        .collect();
    if decls.is_empty() {
        return outer;
    }
    let mut declarations = Vec::new();
    let mut spans: std::collections::HashMap<String, Span> = std::collections::HashMap::new();
    for decl in &decls {
        let span = li.span_of(decl.syntax());
        let Some(name) = decl.name() else {
            errors.push(SourceError::at(span, "a type declaration is `type Name = <type>`"));
            continue;
        };
        let body = decl.body_text();
        if body.is_empty() {
            errors.push(SourceError::at(span, format!("type `{name}` has no body: `type {name} = <type>`")));
            continue;
        }
        if spans.contains_key(&name) {
            errors.push(SourceError::at(span, format!("type `{name}` is declared twice in this scope")));
            continue;
        }
        spans.insert(name.clone(), span);
        declarations.push((name, body, format!("line {}", span.start_line)));
    }
    match outer.extended(&declarations, Redeclaration::Refuse) {
        Ok(registry) => std::sync::Arc::new(registry),
        Err(message) => {
            // The message names its origin (`line N: type `X`: ...`); anchor
            // the squiggle on that declaration when one is named, else on
            // the first declaration of the scope.
            let culprit = spans
                .iter()
                .find(|(name, _)| message.contains(&format!("`{name}`")))
                .map(|(_, s)| *s)
                .or_else(|| decls.first().map(|d| li.span_of(d.syntax())))
                .unwrap_or_default();
            errors.push(SourceError::at(culprit, message));
            outer
        }
    }
}

/// Walk the CST emitting a SourceError for each ERROR node (unparseable text)
/// and each unclosed BODY (no R_BRACE token).
fn detect_structural_errors(node: &crate::cst::SyntaxNode, li: &LineIndex, errors: &mut Vec<SourceError>) {
    use crate::cst::SyntaxKind as K;
    // A malformed `@require_one_of` is NOT checked here: the lowering validates
    // every `@require_one_of` (port-list + body directive) through the one
    // `marker::require_one_of_ports` gate and fails loud there. This sweep stays
    // purely structural (ERROR nodes + unclosed bodies).
    for n in node.descendants() {
        match n.kind() {
            K::ERROR => {
                let text = n.to_string();
                let snippet = text.trim();
                if !snippet.is_empty() {
                    // Span the ERROR's content (trivia skipped via li.span_of).
                    errors.push(SourceError::at(li.span_of(&n), format!("Unexpected content: '{snippet}'")));
                }
            }
            K::BODY => {
                let has_close = n.children_with_tokens().any(|e| e.kind() == K::R_BRACE);
                if !has_close {
                    // A group body and a node config block get distinct messages.
                    let is_group = n.parent().map(|p| p.kind() == K::GROUP_DECL).unwrap_or(false);
                    let message = if is_group { "Unclosed group" } else { "Unclosed config block" };
                    errors.push(SourceError::at(li.span_of(&n), message));
                }
            }
            _ => {}
        }
    }
}

/// A connection whose RHS is a literal: `target.port = <STRING|NUMBER|HEREDOC|
/// JSON_VALUE|MARKER>`. This is a config-origin field, not an edge. Recognizing
/// and extracting it is the one subtle, shared piece (telling a literal RHS from
/// a `src.port` edge); WHERE the value goes (and whether a missing target is an
/// error or an edge) is scope policy the caller owns.
#[derive(Debug, Clone)]
struct LiteralFill {
    target_id: String,
    port: String,
    /// The RHS read as a value where the line is recognised, not where
    /// the target is known: a `@file("x", Alias)` marker names a type
    /// in the file's lexical scope, and that scope is gone by the time
    /// an include alias's pending values land. `None` when the text was
    /// no value (its error is already pushed).
    value: Option<serde_json::Value>,
    /// Span of the whole connection (the config field's source range).
    span: Span,
}

/// Recognize a literal-RHS config fill on `conn` (`node.field = <literal>`) and
/// extract its data. The recognition RULE (one endpoint, no inline-expr, non-self
/// target, non-empty port) lives in `cst::nodes::connection_is_config_origin`,
/// shared with the edit ops so the editor and compiler can't disagree on what a
/// config field is. Here we just extract the value + spans once the connection is
/// classified as a fill.
fn literal_config_fill(conn: &crate::cst::SyntaxNode, li: &LineIndex, errors: &mut Vec<SourceError>) -> Option<LiteralFill> {
    use crate::cst::SyntaxKind as K;
    if !crate::cst::nodes::connection_is_config_origin(conn, None, None) {
        return None;
    }
    let target = conn.children().find(|n| n.kind() == K::ENDPOINT)?;
    let (target_id, port) = endpoint_id_port(&target);
    let span = li.span_of(conn);
    let value = parse_config_literal(&port, &crate::cst::nodes::value_text(conn), span, errors);
    Some(LiteralFill {
        target_id,
        port,
        value,
        span,
    })
}

/// The port of a `self.port = ...` line, `None` for any other line (a
/// target with a key, `self.port.key`, is one `lower_connection` refuses).
fn self_target(conn: &crate::cst::SyntaxNode) -> Option<String> {
    let target = conn.children().find(|c| c.kind() == crate::cst::SyntaxKind::ENDPOINT)?;
    if endpoint_overlong(&target) {
        return None;
    }
    match crate::cst::nodes::Endpoint::cast(target)?.parts() {
        (Some(id), Some(port)) if id == "self" => Some(port),
        _ => None,
    }
}

/// Lower the right side of `self.port = ...` for metadata port `meta`: a
/// value written out in full lands on `value`, read as any written value
/// is (a heredoc, a `@file`); one that names other metadata ports
/// (`inner.tool`, `[...screen.tools, pause.tool]`) lands on `written`, its
/// names scoped once the body's members are known, and enrich works it
/// out. An inline node there computes its value during the run, which a
/// metadata port never takes.
fn lower_metadata_value(
    conn: &crate::cst::SyntaxNode,
    meta: &mut weft_core::project::MetadataPort,
    span: Span,
    errors: &mut Vec<SourceError>,
) {
    use crate::cst::SyntaxKind as K;
    let port = meta.name.clone();
    meta.span = Some(span);
    if conn.children().any(|c| c.kind() == K::INLINE_EXPR) {
        errors.push(SourceError::at(
            span,
            format!(
                "metadata port '{port}' takes a value fixed when the program is written, and an inline node \
                 computes its value during the run: write the value itself, or name another metadata port"
            ),
        ));
        return;
    }
    if let Some(source) = conn.children().filter(|c| c.kind() == K::ENDPOINT).nth(1) {
        let (source, name, path) = crate::cst::nodes::Endpoint::cast(source)
            .map(|e| e.wire_parts())
            .unwrap_or((None, None, Vec::new()));
        meta.written = Some(weft_core::project::MetadataExpr::Port {
            source: source.unwrap_or_default(),
            port: name.unwrap_or_default(),
            path,
        });
        return;
    }
    let text = crate::cst::nodes::value_text(conn);
    match crate::metadata::parse_written(&text) {
        Ok(weft_core::project::MetadataExpr::Literal { .. }) => meta.value = parse_config_literal(&port, &text, span, errors),
        Ok(written) => meta.written = Some(written),
        Err(why) => {
            let mut as_literal = Vec::new();
            meta.value = parse_config_literal(&port, &text, span, &mut as_literal);
            if !as_literal.is_empty() {
                errors.push(SourceError::at(span, format!("the value of metadata port '{port}' does not read: {why}")));
            }
        }
    }
}

/// Apply a recognized literal fill to a node's config maps (value + a
/// connection-origin span). The two-line store, shared so the span origin and
/// value parsing can't diverge between scopes. The key rules are a node's
/// (`node_config_key_ok`), so they are asked here, once the target is known
/// to be one, and not where the line was recognised.
fn apply_literal_fill(
    fill: &LiteralFill,
    config: &mut serde_json::Map<String, serde_json::Value>,
    config_spans: &mut std::collections::BTreeMap<String, ConfigFieldSpan>,
    errors: &mut Vec<SourceError>,
) {
    if !node_config_key_ok(&fill.port, fill.span, errors) {
        return;
    }
    let Some(value) = &fill.value else { return };
    if let Some(k) = store_literal(&fill.port, value.clone(), config, fill.span, errors) {
        config_spans.insert(k, ConfigFieldSpan::connection(fill.span));
    }
}

/// Whether a value may be written for `port` on a container or an include
/// alias whose signature declares `in_ports`: one of those ports, or the
/// gate. The one rule for every place a container's ports are filled (a
/// group or loop in this file, an include in either mode), so the build
/// and the editor's parse refuse the same lines. Pushes its own error.
fn container_port_declared(
    target_id: &str,
    port: &str,
    in_ports: &[ParsedPort],
    metadata_ports: &[weft_core::project::MetadataPort],
    span: Span,
    errors: &mut Vec<SourceError>,
) -> bool {
    if in_ports.iter().any(|p| p.name == port) || weft_core::run::skip::is_gate_port(port) {
        return true;
    }
    if port == weft_core::retry::CONFIG_KEY {
        errors.push(SourceError::at(span, retry_on_container_message(target_id)));
        return false;
    }
    if metadata_ports.iter().any(|m| m.name == port) {
        errors.push(SourceError::at(span, metadata_target_message(target_id, port)));
        return false;
    }
    errors.push(SourceError::at(
        span,
        format!(
            "'{target_id}' has no input port '{port}'. Its ports are the ones in its signature, \
             plus the gate (`_should_flow` or `_should_not_flow`)"
        ),
    ));
    false
}

/// What `_retry` written on a group, a loop or an included file is told:
/// those run nothing themselves, so there is no failed try of theirs to
/// run again.
fn retry_on_container_message(target_id: &str) -> String {
    format!(
        "'{target_id}' is a group, a loop or an included file, and `{key}` goes on a node: trying a whole \
         group again would run again every node in it that already worked. Write `{key}` on the node inside \
         it whose service can be busy (`{key}: 3` in that node's braces)",
        key = weft_core::retry::CONFIG_KEY,
    )
}

/// What a line writing INTO a metadata port from outside is told: the one
/// sentence the lowering and enrich share.
pub(crate) fn metadata_target_message(owner: &str, port: &str) -> String {
    format!(
        "'{owner}.{port}' is a metadata port: its value is written where it is declared \
         (`self.{port} = ...` in the group's body, or the node type's metadata.json), and a wire \
         only ever leaves it. To use the value, wire from it (`other.input = {owner}.{port}`)"
    )
}

/// Apply a recognized literal fill to a CONTAINER's interface port
/// (`g.x = "hi"`, `g._should_flow = false`). The value lands on the group,
/// whose ports these are. A key naming no such port
/// pushes its own error here; either way the fill is consumed.
fn apply_container_literal_fill(
    fill: &LiteralFill,
    group: &mut ParsedGroup,
    errors: &mut Vec<SourceError>,
) {
    if !container_port_declared(&fill.target_id, &fill.port, &group.in_ports, &group.metadata_ports, fill.span, errors) {
        return;
    }
    let Some(value) = &fill.value else { return };
    if let Some(k) = store_literal(&fill.port, value.clone(), &mut group.port_literals, fill.span, errors) {
        group.port_literal_spans.insert(k, ConfigFieldSpan::connection(fill.span));
    }
}

/// Lower a top-level CONNECTION. A literal RHS (`node.port = "v"`) fills that
/// NODE's config, the same written on a group or loop's interface port
/// fills the container, and on an include alias it waits for the include
/// to resolve. A literal to an undeclared target has nothing to fill: it
/// falls through to `lower_connection`, which rejects the bare literal
/// loudly. Otherwise (an endpoint or inline-expr RHS) it is an edge / node
/// synthesis.
fn lower_top_level_connection(conn: &crate::cst::SyntaxNode, li: &LineIndex, state: &mut ParseState, inline: &mut InlineScope) {
    if let Some(fill) = literal_config_fill(conn, li, &mut state.errors) {
        if let Some(node) = state.nodes.iter_mut().find(|n| n.id == fill.target_id) {
            apply_literal_fill(&fill, &mut node.config, &mut node.config_spans, &mut state.errors);
            return;
        }
        if let Some(group) = state.groups.iter_mut().find(|g| g.id == fill.target_id) {
            apply_container_literal_fill(&fill, group, &mut state.errors);
            return;
        }
        if let Some(inc) = state.includes.iter_mut().find(|i| i.alias == fill.target_id) {
            inc.pending_literals.push(fill);
            return;
        }
        // None of them: an undeclared target. Fall through;
        // `lower_connection` emits the single "cannot assign a literal"
        // error (no phantom empty-source edge).
    }
    // No enclosing group, so an inline-expr RHS synthesizes its anon node at the
    // file root (scope None).
    if let Some(c) = lower_connection(conn, None, li, inline, &mut state.errors) {
        state.connections.push(c);
    }
}

/// Lower one CST declaration into the ParseState (node / group / include),
/// scoped under `parent` (None = top level). `source_id` is the file's identity
/// (an included file's body id, or the filename-derived id of a standalone
/// file), used as the id of an anonymous top-level `Group(){...}`; `None` is
/// the entry file, which may hold no anonymous group.
fn lower_decl(
    decl: &crate::cst::nodes::Decl,
    parent: Option<&str>,
    source_id: Option<&str>,
    li: &LineIndex,
    state: &mut ParseState,
    inline: &mut InlineScope,
) {
    use crate::cst::nodes::Decl as CstDecl;
    match decl {
        CstDecl::Node(n) => {
            if let Some(node) = lower_node(n, parent, li, inline, &mut state.errors) {
                if state.has_top_level_id(&node.id) {
                    state.errors.push(SourceError::at(dup_span(node.header_span, node.span), format!("Duplicate id '{}'", node.id)));
                }
                state.nodes.push(node);
            }
        }
        CstDecl::Loop(l) => {
            if let Some(group) = lower_loop(l, parent, source_id, li, &mut state.errors) {
                if state.has_top_level_id(&group.id) {
                    state.errors.push(SourceError::at(dup_span(group.header_span, group.span), format!("Duplicate id '{}'", group.id)));
                }
                state.groups.push(group);
            }
        }
        CstDecl::Group(g) => {
            if let Some(group) = lower_group(g, parent, source_id, li, &mut state.errors) {
                // An anonymous group's id IS `source_id` (the file's filename id),
                // a second anonymous top-level Group is the shape error "a file
                // must contain exactly one anonymous top-level Group", not a
                // generic duplicate id. A named group with a duplicate id is the
                // normal `Duplicate id` error.
                if group.anonymous && state.groups.iter().any(|x| x.anonymous) {
                    state.errors.push(SourceError::at(
                        dup_span(group.header_span, group.span),
                        "a file must contain exactly one anonymous top-level Group",
                    ));
                    return;
                }
                if state.has_top_level_id(&group.id) {
                    state.errors.push(SourceError::at(dup_span(group.header_span, group.span), format!("Duplicate id '{}'", group.id)));
                }
                state.groups.push(group);
            }
        }
        CstDecl::Include(i) => {
            if let Some(inc) = lower_include(i, parent, li, &mut state.errors) {
                if state.has_top_level_id(&inc.alias) {
                    state.errors.push(SourceError::at(inc.span, format!("Duplicate id '{}'", inc.alias)));
                }
                state.includes.push(inc);
            }
        }
        // An INLINE_EXPR is never a direct child of a file/group body (it
        // only occurs as a config-field or connection value); the
        // lowering reaches it through `lower_config_field` /
        // `lower_connection`, never through this decl dispatch. Enforce
        // the invariant loudly: silently dropping a declaration is the
        // one thing this dispatch must never do.
        CstDecl::InlineNode(inline) => {
            state.errors.push(SourceError::at(
                li.span_of(inline.syntax()),
                "an inline node expression cannot stand alone; give it a name (`x = ...`) \
                 or use it as a value"
                    .to_string(),
            ));
        }
    }
}

/// Pick the tightest available span for a duplicate-id diagnostic: the decl's
/// header (`id = Type`) if known, else its full span. A parsed decl ALWAYS
/// carries one of these (the lowering sets `span`/`header_span` on every node it
/// builds), so the default is unreachable; the `debug_assert` makes a future
/// regression loud in tests rather than silently mislocating to line 0.
fn dup_span(header_span: Option<Span>, full_span: Option<Span>) -> Span {
    debug_assert!(header_span.is_some() || full_span.is_some(), "a parsed decl must carry a span");
    header_span.or(full_span).unwrap_or_default()
}

/// Reject a user-written local id (a node/group name or include alias) that
/// the LANGUAGE owns, pushing a loud error and returning false. The single home
/// for reserved-name rejection, shared by `lower_node`/`lower_group`/
/// `lower_include` so they can't drift. Reserved:
///   - `self` (the group's own ports), the type keywords;
///   - any id containing `__`: the compiler synthesizes ids with `__` as the
///     separator (`{loop}__in`/`__out` loop boundaries, `{host}__{field}`
///     inline-expr anon nodes). Letting a user take a `__` name makes those
///     collide at flatten (`foo__in` vs loop `foo`'s `__in`) into a silent
///     duplicate id. Reserving the separator makes the collision impossible.
fn reject_reserved_local(local_id: &str, span: Span, errors: &mut Vec<SourceError>) -> bool {
    if !is_reserved_local(local_id) {
        return true;
    }
    // Reserved: pick the message that explains WHICH rule it tripped. The
    // membership decision itself lives only in `is_reserved_local` (above), so
    // this match is presentation, not a second copy of the rule.
    let msg = if local_id == "self" {
        "'self' is a reserved word and cannot be used as an identifier".to_string()
    } else if weft_core::project::own_types::is_own(local_id) {
        format!("'{local_id}' is a reserved type keyword and cannot be used as a node or group name")
    } else {
        format!("'{local_id}' uses '__', which is reserved for compiler-generated ids (loop boundaries, inline expressions); pick a name without a double underscore")
    };
    errors.push(SourceError::at(span, msg));
    false
}

/// Reject a node a program writes with one of the types weft gives its own
/// nodes (`weft_core::project::own_types`), pushing a loud error and
/// returning false. Those types only ever come from the compiler (a loop's
/// two boundaries, the block an `@include` leaves), and a written one would
/// pass every check that skips them as the compiler's, so the refusal says
/// what to write instead. Shared by `lower_node` and `lower_inline_expr`, the
/// two places a written node gets its type.
fn reject_own_type(node_type: &str, span: Span, errors: &mut Vec<SourceError>) -> bool {
    use weft_core::project::{boundary_types, own_types, INCLUDED_GROUP_TYPE};
    if !own_types::is_own(node_type) {
        return true;
    }
    let msg = match node_type {
        boundary_types::LOOP_IN | boundary_types::LOOP_OUT => {
            format!("'{node_type}' is the node weft puts at a loop's edge and cannot be written; declare a Loop and it makes its own")
        }
        INCLUDED_GROUP_TYPE => {
            format!("'{node_type}' is the block weft shows for an include and cannot be written; include the file with `name = @include(\"file.weft\")`")
        }
        _ => format!("a {node_type} cannot be written inline; declare it on its own line"),
    };
    errors.push(SourceError::at(span, msg));
    false
}

/// Every `_`-prefixed key a node body may carry, and they are the whole
/// reserved namespace: the label, the tags, the retry, and the port
/// that decides whether the node runs. Anything else starting
/// with `_` is refused, so the namespace stays available.
///
/// `_label` is lowered before this list is consulted (it becomes
/// `node.label`, never a config value), so it appears here as the
/// vocabulary, not as a config key the parser stores.
// SYNC: RESERVED_CONFIG_KEYS <-> docs/src/language/syntax.md (Reserved keys),
// packages/weft-syntax/weft.tmLanguage.json, packages/weft-syntax/highlight-weft.js,
// crates/weft-compiler/tests/integration/highlighting_vocabulary.rs (the word-list alarm)
pub const RESERVED_CONFIG_KEYS: &[&str] = &[
    "_label",
    weft_core::tag::TAGS_CONFIG_KEY,
    weft_core::retry::CONFIG_KEY,
    weft_core::run::skip::SHOULD_FLOW_PORT,
    weft_core::run::skip::SHOULD_NOT_FLOW_PORT,
];

/// True iff `id` is a name the language reserves as an identifier: the
/// `self` boundary keyword, any type name weft gives its own nodes and
/// scopes (`weft_core::project::own_types`), or any `__`
/// -containing id (the compiler-id separator). The SINGLE source of the
/// reserved-name membership rule: `reject_reserved_local` delegates here
/// for the decision (and only adds per-case messages), and
/// `source_name::derive_id` consults it so a filename-derived
/// anonymous-root id can never be reserved either.
pub fn is_reserved_local(id: &str) -> bool {
    id == "self" || weft_core::project::own_types::is_own(id) || id.contains("__")
}

/// The bare words the language colours besides types and config keys:
/// the `self` boundary keyword and the boolean literals. The
/// highlighting-vocabulary test sources them here so the grammar files
/// and the compiler cannot drift on the list.
// SYNC: RESERVED_WORDS <-> packages/weft-syntax/weft.tmLanguage.json,
// packages/weft-syntax/highlight-weft.js,
// crates/weft-compiler/tests/integration/highlighting_vocabulary.rs (the word-list alarm)
pub const RESERVED_WORDS: &[&str] = &["self", "true", "false", "type"];

/// The header IDENT (the decl's local id) and the type name, from a HEADER node.
fn header_id_and_type(header: &crate::cst::SyntaxNode) -> (String, String) {
    use crate::cst::SyntaxKind as K;
    let mut id = String::new();
    let mut ty = String::new();
    // A header with NO `=` is an anonymous group (`Group(...)`): the leading
    // `Group` is the TYPE, the id is empty (sentinel-assigned later). A header
    // WITH `=` is `id = Type`; here a leading `Group` before `=` is the reserved
    // keyword used as a NAME (`Group = Text`), captured as the id so the lowering
    // rejects it.
    let has_eq = header.children_with_tokens().any(|e| e.as_token().map(|t| t.kind() == K::EQ).unwrap_or(false));
    let mut seen_eq = false;
    for el in header.children_with_tokens() {
        if let Some(t) = el.as_token() {
            match t.kind() {
                K::EQ => seen_eq = true,
                K::IDENT if !seen_eq && id.is_empty() => id = t.text().to_string(),
                K::IDENT if seen_eq && ty.is_empty() => ty = t.text().to_string(),
                K::KW_GROUP if !seen_eq && has_eq && id.is_empty() => id = "Group".to_string(),
                K::KW_GROUP if seen_eq && ty.is_empty() => ty = "Group".to_string(),
                // anonymous group: `Group` with no `=`, it is the type.
                K::KW_GROUP if !has_eq && ty.is_empty() => ty = "Group".to_string(),
                _ => {}
            }
        }
    }
    (id, ty)
}

/// Parse a `(...)` port-signature CST node into ParsedPorts (reusing the pure
/// `try_parse_port_decl`), the `*name: Type` metadata ports of an output
/// list apart. Also collects `@require_one_of(...)` markers.
fn lower_port_sig(
    sig: &crate::cst::SyntaxNode,
    direction: &str,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> (Vec<ParsedPort>, Vec<weft_core::project::MetadataPort>, Vec<Vec<String>>) {
    use crate::cst::SyntaxKind as K;
    let mut ports = Vec::new();
    let mut metadata: Vec<weft_core::project::MetadataPort> = Vec::new();
    let mut oor = Vec::new();
    for el in sig.children_with_tokens() {
        match el {
            rowan::NodeOrToken::Node(n) if n.kind() == K::PORT_DECL => {
                let text = n.to_string();
                let text = text.trim().trim_end_matches(',').trim();
                if text.is_empty() {
                    continue;
                }
                // The culprit is this port decl, not the whole header.
                let span = li.span_of(&n);
                let side = if direction == "out" {
                    weft_core::weft_type::PortSide::Output
                } else {
                    weft_core::weft_type::PortSide::Input
                };
                match try_parse_port_decl(text, side) {
                    Ok(mut p) => {
                        // A bad / unknown port TYPE is kept (typed with its own variable, in
                        // the editor) but still surfaced as a squiggle, so the port
                        // never silently vanishes from the canvas.
                        if let Some(type_err) = &p.type_error {
                            errors.push(SourceError::at(span, type_err.clone()));
                        }
                        // An output carries no optionality: a firing that
                        // emits nothing on it closes it, and no marker
                        // changes that. The port is kept (as the plain
                        // output it is), the `?` refused.
                        if direction == "out" && !p.required {
                            p.required = true;
                            errors.push(SourceError::at(
                                span,
                                format!(
                                    "output port \"{}\" carries `?`, but an output has no \
                                     optionality: absence is already how it works. A firing \
                                     that emits nothing on \"{}\" CLOSES it, and everything \
                                     wired behind it skips. Remove the `?` here; if a node \
                                     behind it should run anyway, mark ITS input optional \
                                     (`{}?: Type`) and it runs with nothing on that port",
                                    p.name, p.name, p.name
                                ),
                            ));
                        }
                        if ports.iter().any(|e: &ParsedPort| e.name == p.name) || metadata.iter().any(|m| m.name == p.name) {
                            errors.push(SourceError::at(span, format!("Duplicate {direction} port \"{}\"", p.name)));
                        } else if p.metadata {
                            if let Some(port) = metadata_port_of(p, direction, span, errors) {
                                metadata.push(port);
                            }
                        } else {
                            ports.push(p);
                        }
                    }
                    Err(msg) => errors.push(SourceError::at(span, msg)),
                }
            }
            // @require_one_of(a, b) in an input list.
            rowan::NodeOrToken::Token(t) if t.kind() == K::MARKER && crate::cst::marker::directive(t.text()) == "require_one_of" => {
                if direction != "in" {
                    errors.push(SourceError::at(li.span_of_token(&t), "@require_one_of is only valid in input port lists"));
                } else {
                    // Same validity gate as the body directive: a non-empty
                    // port list, or a loud error (never a silent drop).
                    match crate::cst::marker::require_one_of_ports(t.text()) {
                        Ok(ports) => oor.push(ports),
                        Err(msg) => errors.push(SourceError::at(li.span_of_token(&t), msg.to_string())),
                    }
                }
            }
            // Anything else between the parens that is no punctuation of the
            // list: a `*` with no name after it, or a character the language
            // has no use for. Dropping it would leave the header meaning
            // something other than what was written.
            rowan::NodeOrToken::Token(t)
                if !t.kind().is_trivia()
                    && !matches!(t.kind(), K::L_PAREN | K::R_PAREN | K::COMMA | K::MARKER | K::ARROW) =>
            {
                let message = if t.kind() == K::STAR {
                    "a `*` marks a metadata port and goes right before its name: `*tool: LlmTool`".to_string()
                } else {
                    format!("Unexpected '{}' in a port list", t.text())
                };
                errors.push(SourceError::at(li.span_of_token(&t), message));
            }
            _ => {}
        }
    }
    (ports, metadata, oor)
}

/// The metadata port a `*name: Type` declaration makes, or `None` with the
/// error said: it sits only in an output list, and its type is written and
/// concrete, since its value is written right here and nothing wired can
/// pin a variable.
fn metadata_port_of(
    port: ParsedPort,
    direction: &str,
    span: Span,
    errors: &mut Vec<SourceError>,
) -> Option<weft_core::project::MetadataPort> {
    let name = &port.name;
    if direction != "out" {
        errors.push(SourceError::at(
            span,
            format!(
                "`*{name}` declares a metadata port, which sits on the output side: its value is \
                 written in the body and read from outside. Move it to the outputs (`-> (*{name}: Type)`)"
            ),
        ));
        return None;
    }
    let mut vars = std::collections::BTreeSet::new();
    port.port_type.collect_type_vars(&mut vars);
    if port.type_error.is_none() && (port.type_text.as_deref() == Some("") || !vars.is_empty()) {
        errors.push(SourceError::at(
            span,
            format!(
                "metadata port '{name}' needs a concrete type (`*{name}: LlmTool`): its value is \
                 written in the body, and nothing wired can tell what it holds"
            ),
        ));
        return None;
    }
    Some(weft_core::project::MetadataPort {
        name: port.name,
        port_type: port.port_type,
        description: None,
        value: None,
        written: None,
        span: None,
        declared_type: port.type_text,
    })
}

/// Read a loop config port list (`over` or `carry`) at LOWERING time.
/// Non-string entries are NOT silently dropped: each one pushes a
/// `loop-config-malformed` SourceError so the parse pipeline halts
/// before the lowered project drifts into a half-baked loop. Empty
/// when the key is missing or not an array. Once lowering vets the
/// list this way, subsequent readers (flatten_group, codegen) can
/// trust the entries and use `read_loop_port_list_vetted`.
fn read_loop_port_list(
    loop_id: &str,
    cfg: Option<&serde_json::Map<String, serde_json::Value>>,
    key: &str,
    span: Span,
    errors: &mut Vec<SourceError>,
) -> Vec<String> {
    let Some(value) = cfg.and_then(|c| c.get(key)) else {
        return Vec::new();
    };
    // A scalar (`carry: "acc"`) is a shape mistake, never a silent
    // empty list: dropping it would run the loop with no carry and
    // surface as an unrelated downstream error.
    let Some(arr) = value.as_array() else {
        errors.push(SourceError::at(
            span,
            format!(
                "loop '{loop_id}': [loop-config-malformed] '{key}' must be a LIST of \
                 port names, e.g. `{key}: [{value}]`; got {value}"
            ),
        ));
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for (i, v) in arr.iter().enumerate() {
        match v.as_str() {
            Some(s) => out.push(s.to_string()),
            None => errors.push(SourceError::at(
                span,
                format!(
                    "loop '{loop_id}': [loop-config-malformed] '{key}[{i}]' must be a port name (string); got {v}"
                ),
            )),
        }
    }
    out
}

/// Like `read_loop_port_list` but discards the values. Use when the
/// caller only needs the side-effect of validating the list (downstream
/// reads will go through `read_loop_port_list_vetted`).
fn validate_loop_port_list(
    loop_id: &str,
    cfg: Option<&serde_json::Map<String, serde_json::Value>>,
    key: &str,
    span: Span,
    errors: &mut Vec<SourceError>,
) {
    let _ = read_loop_port_list(loop_id, cfg, key, span, errors);
}

/// Read a loop config port list AFTER `read_loop_port_list` already
/// vetted it during lowering. Trusted: non-string entries are not
/// expected and would indicate a caller skipped lowering.
pub(crate) fn read_loop_port_list_vetted(
    cfg: Option<&serde_json::Map<String, serde_json::Value>>,
    key: &str,
) -> Vec<String> {
    cfg.and_then(|c| c.get(key))
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default()
}

/// The `[T: Media]` type parameters written on a HEADER (or an inline
/// expression, which carries its signatures directly). Empty when none
/// are written; a malformed list is reported on its brackets and lowers
/// to none. `ports` is the whole port list when the header holds it (a
/// group's, a loop's), and every parameter must bound a variable one of
/// them uses; a node's own type adds ports of its own, so enrich asks
/// that question for a node once it knows them (`None` here).
fn lower_type_params(
    owner: &crate::cst::SyntaxNode,
    ports: Option<(&[ParsedPort], &[ParsedPort])>,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> Vec<weft_core::weft_type::TypeParam> {
    use weft_core::weft_type::TypeParam;
    let Some(params) = owner.children().find(|n| n.kind() == crate::cst::SyntaxKind::TYPE_PARAMS) else {
        return Vec::new();
    };
    let span = li.span_of(&params);
    let checked = TypeParam::parse_list(&params.to_string()).and_then(|parsed| {
        TypeParam::check_declarations(&parsed)?;
        if let Some((in_ports, out_ports)) = ports {
            let mut used = std::collections::BTreeSet::new();
            for port in in_ports.iter().chain(out_ports) {
                port.port_type.collect_type_vars(&mut used);
            }
            TypeParam::check_used(&parsed, &used)?;
        }
        Ok(parsed)
    });
    checked.unwrap_or_else(|why| {
        errors.push(SourceError::at(span, why));
        Vec::new()
    })
}

/// The ports a HEADER declares.
struct HeaderPorts {
    inputs: Vec<ParsedPort>,
    outputs: Vec<ParsedPort>,
    /// The `*name: Type` entries of the output list.
    metadata: Vec<weft_core::project::MetadataPort>,
    one_of_required: Vec<Vec<String>>,
}

/// Read the input/output port signatures off a HEADER.
fn lower_header_ports(
    header: &crate::cst::SyntaxNode,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> HeaderPorts {
    use crate::cst::SyntaxKind as K;
    let mut ports = HeaderPorts { inputs: Vec::new(), outputs: Vec::new(), metadata: Vec::new(), one_of_required: Vec::new() };
    for sig in header.children() {
        match sig.kind() {
            K::PORT_SIG_IN => {
                // An input list's `*` is refused by the lowering, so it
                // hands back no metadata port.
                let (p, _, o) = lower_port_sig(&sig, "in", li, errors);
                ports.inputs = p;
                ports.one_of_required.extend(o);
            }
            K::PORT_SIG_OUT => {
                let (p, m, o) = lower_port_sig(&sig, "out", li, errors);
                ports.outputs = p;
                ports.metadata = m;
                ports.one_of_required.extend(o);
            }
            _ => {}
        }
    }
    // One namespace per node or group: `self.x` and `g.x` must never be
    // ambiguous. An input and an output may share a name (a passthrough's
    // `value` in and out); a metadata port shares it with neither.
    let mut kept = Vec::with_capacity(ports.metadata.len());
    for port in std::mem::take(&mut ports.metadata) {
        if ports.inputs.iter().any(|p| p.name == port.name) {
            errors.push(SourceError::at(
                li.span_of(header),
                format!("metadata port '{}' has the name of an input: `self.{}` would mean either. Rename one", port.name, port.name),
            ));
        } else {
            kept.push(port);
        }
    }
    ports.metadata = kept;
    ports
}

/// A node written in the source declares no metadata port: its type
/// declares them, in its `metadata.json`.
fn refuse_node_metadata(ports: &HeaderPorts, span: Span, errors: &mut Vec<SourceError>) {
    for port in &ports.metadata {
        errors.push(SourceError::at(
            span,
            format!(
                "`*{}` declares a metadata port, which only a group or a loop writes in its header. \
                 A node type declares its own in its metadata.json (`metadataPorts`)",
                port.name
            ),
        ));
    }
}

/// Lower a NODE_DECL into a ParsedNode (config + ports + spans), synthesizing
/// inline-expression children/edges into `inline`.
fn lower_node(
    n: &crate::cst::nodes::NodeDecl,
    parent: Option<&str>,
    li: &LineIndex,
    inline: &mut InlineScope,
    errors: &mut Vec<SourceError>,
) -> Option<ParsedNode> {
    let header = n.header()?;
    let (local_id, node_type) = header_id_and_type(header.syntax());
    if local_id.is_empty() || node_type.is_empty() {
        return None;
    }
    // Diagnostics point at the HEADER (not the decl-node start, which includes
    // leading comment/blank-line trivia).
    let header_span = li.span_of(header.syntax());
    // Identifier + type-name validations: reserved names (`self`, type keywords,
    // the `__` compiler-id separator) and the types weft gives its own nodes
    // are rejected loudly, each in one shared place.
    if !reject_reserved_local(&local_id, header_span, errors) || !reject_own_type(&node_type, header_span, errors) {
        return None;
    }
    let id = scoped(parent, &local_id);
    let header_ports = lower_header_ports(header.syntax(), li, errors);
    refuse_node_metadata(&header_ports, li.span_of(header.syntax()), errors);
    let HeaderPorts { inputs: in_ports, outputs: out_ports, one_of_required, .. } = header_ports;
    let type_params = lower_type_params(header.syntax(), None, li, errors);

    let mut body_out = LoweredBody::default();
    let mut one_of_required = one_of_required;
    if let Some(body) = n.body() {
        // The inline host is this node's RAW local; its group scope is `parent`.
        // An inline-expr config value synthesizes its anon node `{local}__field`
        // raw, scoped to `g.node__field` by lower_group (one scope pass).
        lower_config_body(&body, &local_id, parent, li, &mut body_out, inline, errors);
    }
    one_of_required.extend(body_out.one_of_required);

    Some(ParsedNode {
        id,
        node_type,
        label: body_out.label,
        config: body_out.config,
        parent_id: parent.map(|p| p.to_string()),
        in_ports,
        out_ports,
        type_params,
        one_of_required,
        per_instance: body_out.per_instance,
        span: Some(li.span_of(n.syntax())),
        header_span: Some(li.span_of(header.syntax())),
        config_spans: body_out.config_spans,
        optional_ports: body_out.optional_ports,
        include_path: None,
        include_contents: None,
        source_file: None,
        metadata_ports: Vec::new(),
    })
}

/// Lower the config fields / connections / inline-exprs inside a node body.
/// `host_local` is the host node's RAW local id (matches a `local.key = lit`
/// config-origin connection, and builds inline anon ids `host_local__field`).
/// `group_scope` is the enclosing GROUP's scoped id (None at the file root):
/// the synthesized inline node's scope.
fn lower_config_body(
    body: &crate::cst::nodes::Body,
    host_local: &str,
    group_scope: Option<&str>,
    li: &LineIndex,
    out: &mut LoweredBody,
    inline: &mut InlineScope,
    errors: &mut Vec<SourceError>,
) {
    use crate::cst::SyntaxKind as K;
    for child in body.syntax().children() {
        match child.kind() {
            K::CONFIG_FIELD | K::LABEL_FIELD => {
                lower_config_field(&child, host_local, group_scope, li, out, inline, errors);
            }
            K::CONNECTION => {
                // Inside a node body, `host.key = <literal>` is a config-origin
                // field on THIS node (the body's own config maps); anything else
                // (incl. a literal to a non-host target) is a port-wiring edge.
                let fill = literal_config_fill(&child, li, errors)
                    .filter(|f| f.target_id == host_local);
                match fill {
                    Some(f) => apply_literal_fill(&f, &mut out.config, &mut out.config_spans, errors),
                    None => {
                        if let Some(conn) = lower_connection(&child, group_scope, li, inline, errors) {
                            inline.connections.push(conn);
                        }
                    }
                }
            }
            K::DIRECTIVE => match lower_directive(&child, li, errors) {
                // @require_one_of inside a config block: collected for the
                // caller to merge onto the node.
                Some(BodyDirective::RequireOneOf(g)) => out.one_of_required.push(g),
                Some(BodyDirective::PerInstance) if out.per_instance => errors.push(SourceError::at(
                    li.span_of(&child),
                    format!("'{host_local}' says `@per_instance` twice; once is enough"),
                )),
                Some(BodyDirective::PerInstance) => out.per_instance = true,
                None => {}
            },
            K::TYPE_DECL => {
                // A node's braces hold its values; a type lives at the top
                // of a scope, where every header in it can see the name.
                errors.push(SourceError::at(
                    li.span_of(&child),
                    format!(
                        "'{host_local}': a `type` declaration goes at the top of a scope (the \
                         file, or a group or loop body), not inside a node's braces"
                    ),
                ));
            }
            _ => {}
        }
    }
}

/// Lower a single CONFIG_FIELD / LABEL_FIELD. `host_local` is the host node's
/// RAW local id (builds the inline anon id `host_local__field`); `group_scope`
/// is the enclosing group's scoped id (None at the file root), the inline node's
/// scope.
fn lower_config_field(
    field: &crate::cst::SyntaxNode,
    host_local: &str,
    group_scope: Option<&str>,
    li: &LineIndex,
    out: &mut LoweredBody,
    inline: &mut InlineScope,
    errors: &mut Vec<SourceError>,
) {
    use crate::cst::SyntaxKind as K;
    // key = first IDENT
    let key = field
        .children_with_tokens()
        .filter_map(|e| e.into_token())
        .find(|t| t.kind() == K::IDENT)
        .map(|t| t.text().to_string());
    let Some(key) = key else { return };
    let span = li.span_of(field);
    // `key?:` marks the port this field creates as optional. Recorded for
    // every key; enrich rejects it on a key that creates no port, where it
    // would silently mean nothing.
    // Only the tokens BEFORE the colon: a stray `?` on the value side
    // must not mark the port optional (the parser only ever bumps `?`
    // between key and colon, and this check mirrors that grammar).
    if field
        .children_with_tokens()
        .filter_map(|e| e.into_token())
        .take_while(|t| t.kind() != K::COLON)
        .any(|t| t.kind() == K::QUESTION)
    {
        out.optional_ports.insert(key.clone());
    }

    // The value: the element(s) after the COLON. Find the value node/token.
    let value_node = field.children().find(|n| matches!(n.kind(), K::INLINE_EXPR | K::JSON_VALUE | K::ENDPOINT));
    if let Some(vn) = &value_node {
        match vn.kind() {
            K::INLINE_EXPR => {
                // Synthesize the inline-expr anon node + edge structurally from
                // the CST (same machinery node decls use), targeting host.key.
                lower_inline_expr(vn, host_local, &key, group_scope, li, inline, errors);
                return;
            }
            K::ENDPOINT => {
                // Port wiring: key: src.port. Target is the host's RAW local;
                // `lower_group` rescopes it once like every other endpoint.
                let txt = vn.to_string();
                if let Some((src_id, src_port, src_path)) = parse_dotted(txt.trim()) {
                    inline.connections.push(ParsedConnection {
                        source_id: src_id,
                        source_port: src_port,
                        source_path: src_path,
                        target_id: host_local.to_string(),
                        target_port: key.clone(),
                        span: Some(span),
                        source_file: None,
                        source_inner: false,
                        target_inner: false,
                    });
                    return;
                }
            }
            _ => {}
        }
    }

    // Otherwise a literal value: reconstruct the value text after the colon.
    let value_text = field_value_text(field);
    if field.kind() == K::LABEL_FIELD {
        // The label has ONE home (`node.label`); set twice is a loud error, the
        // same rule `store_value_text` enforces for config keys.
        if out.label.is_some() {
            errors.push(SourceError::at(span, "duplicate '_label' field: a node's label may be set only once".to_string()));
            return;
        }
        // A label must be a quoted string / heredoc; a bare `_label: raw` fails loud.
        if let Some(text) = parse_label_value(&value_text, span, errors) {
            out.label = Some(text);
            out.config_spans.insert("_label".to_string(), ConfigFieldSpan::inline(span));
        }
        return;
    }
    // Heredoc / JSON / scalar: hand the value text to the value-store helper.
    let stored = store_value_text(&key, &value_text, &mut out.config, span, errors);
    if let Some(k) = stored {
        out.config_spans.insert(k, ConfigFieldSpan::inline(span));
    }
}

/// Lower an INLINE_EXPR value (`Type(sig) { body }.port`) into an anonymous
/// child node + an edge from that node's `.port` to `host.field`. Built
/// structurally from the CST node's children using the SAME machinery node
/// declarations use (`lower_header_ports`, `lower_config_body`) and real spans,
/// so inline-expr config, ports, nesting, and diagnostics behave identically to
/// a named node.
///
/// `host_local` is the host the inline fills, AS WRITTEN (the connection target
/// `b`, or a node decl's local id): raw, not group-scoped. The synthesized anon
/// id is `{host_local}__{field}` and the edge targets `host_local` (also raw).
/// Both stay raw on purpose: `lower_group` scopes the anon NODE ids and rescopes
/// ALL edge endpoints together in one pass (a raw `b__field` endpoint and its
/// node both become `g.b__field`). Pre-scoping here would double-scope a child
/// that shadows its group's name (`g` in group `g` -> `g.g.g`).
///
/// `parent_id` is the enclosing GROUP's scoped id (None at the file root): the
/// node's scope, so once `lower_group` scopes the id, `id` and `scope` agree.
fn lower_inline_expr(
    inline_node: &crate::cst::SyntaxNode,
    host_local: &str,
    field_key: &str,
    parent_id: Option<&str>,
    li: &LineIndex,
    inline: &mut InlineScope,
    errors: &mut Vec<SourceError>,
) {
    use crate::cst::SyntaxKind as K;
    let span = li.span_of(inline_node);
    // Type = the leading IDENT/KW_GROUP token of the inline expr.
    let type_tok = inline_node
        .children_with_tokens()
        .filter_map(|e| e.into_token())
        .find(|t| matches!(t.kind(), K::IDENT | K::KW_GROUP));
    let node_type = match type_tok {
        Some(t) => t.text().to_string(),
        None => return,
    };
    if !reject_own_type(&node_type, span, errors) {
        return;
    }

    // RAW id (`host_local__field`); `lower_group` scopes it to `g.host__field`
    // in the same pass that rescopes the edge endpoints, so node id and edge
    // source stay in lockstep and a name-shadowing child can't double-scope.
    // SYNC: lower_inline_expr (anon_id) <-> crates/weft-compiler/src/cst/nodes.rs InlineExpr::anon_local
    let anon_id = format!("{host_local}__{field_key}");
    // Ports: the inline expr's PORT_SIG_IN / PORT_SIG_OUT live directly under
    // the INLINE_EXPR (no HEADER sub-node), so read them off the node itself.
    let header_ports = lower_header_ports(inline_node, li, errors);
    refuse_node_metadata(&header_ports, span, errors);
    let HeaderPorts { inputs: in_ports, outputs: out_ports, one_of_required, .. } = header_ports;
    let type_params = lower_type_params(inline_node, None, li, errors);

    // Body config (recurses for nested inline exprs via lower_config_body). The
    // nested host is THIS anon node (raw `anon_id`), and it shares this node's
    // group scope (all inline children are flattened siblings in one group), so
    // thread `parent_id` unchanged.
    let mut body_out = LoweredBody::default();
    let mut one_of_required = one_of_required;
    if let Some(body) = inline_node.children().find(|n| n.kind() == K::BODY).and_then(crate::cst::nodes::Body::cast) {
        lower_config_body(&body, &anon_id, parent_id, li, &mut body_out, inline, errors);
    }
    one_of_required.extend(body_out.one_of_required);

    // The required trailing `.port` (the inline expr's output read into the field).
    let output_port = inline_expr_dot_port(inline_node);
    let Some(output_port) = output_port else {
        errors.push(SourceError::at(span, format!("inline expression for '{field_key}' is missing its required '.port'")));
        return;
    };

    inline.nodes.push(ParsedNode {
        id: anon_id.clone(),
        node_type,
        label: body_out.label,
        config: body_out.config,
        // The inline node lives in the host's group scope; setting parent_id makes
        // its `scope` array match its (post-rescope) group-scoped `id`. Without it
        // the id became `g.b__field` but scope was [].
        parent_id: parent_id.map(|s| s.to_string()),
        in_ports,
        out_ports,
        type_params,
        one_of_required,
        per_instance: body_out.per_instance,
        span: Some(li.span_of(inline_node)),
        header_span: None,
        config_spans: body_out.config_spans,
        optional_ports: body_out.optional_ports,
        include_path: None,
        include_contents: None,
        metadata_ports: Vec::new(),
        source_file: None,
    });
    inline.connections.push(ParsedConnection {
        source_id: anon_id,
        source_port: output_port,
        source_path: Vec::new(),
        // Raw `host_local`; rescoped to the host's scoped id by `lower_group`.
        target_id: host_local.to_string(),
        target_port: field_key.to_string(),
        span: Some(li.span_of(inline_node)),
        source_file: None,
        source_inner: false,
        target_inner: false,
    });
}

/// Merge synthesized inline-expr nodes into `dest`. An id collision (two inline
/// exprs on the same `parent.field` -> the same `{parent}__{field}` id) is a LOUD
/// error, not a silent drop: dropping the second one silently discards the user's
/// statement or mis-wires the edge. A collision with a USER node is impossible by
/// construction: `__` is reserved (see `reject_reserved_local`), so no user id
/// can equal a `{parent}__{field}` synthesized id. The single home for the merge
/// so all three lowering scopes agree.
fn merge_inline_nodes(dest: &mut Vec<ParsedNode>, incoming: Vec<ParsedNode>, errors: &mut Vec<SourceError>) {
    for n in incoming {
        if dest.iter().any(|e| e.id == n.id) {
            errors.push(SourceError::at(
                n.span.unwrap_or_default(),
                format!("duplicate id '{}' (an inline expression synthesized a node that collides with an existing one)", n.id),
            ));
        } else {
            dest.push(n);
        }
    }
}

/// What one body directive line says. The two a body takes; anything
/// else is refused where it is written.
enum BodyDirective {
    /// `@require_one_of(a, b)`: at least one of these ports must get a value.
    RequireOneOf(Vec<String>),
    /// `@per_instance`: this node exists once per instance of the program.
    PerInstance,
}

/// Lower a DIRECTIVE body item. The single home for directive handling,
/// shared by the node-body and group-body lowering so they can't drift;
/// each caller decides whether the directive is legal where it stands.
/// Returns None after pushing an error, never silently: a directive the
/// language does not know would otherwise do nothing, and the author
/// would never find out.
///
/// A `require_one_of` with NO args fails LOUD rather than silently dropping the
/// constraint: this catches the `@require_one_of (a, b)` space typo (the lexer
/// only folds `(...)` into the marker when it abuts `@name`, so the space splits
/// the args off and the marker arrives bare), and a genuinely empty `()`.
fn lower_directive(
    child: &crate::cst::SyntaxNode,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> Option<BodyDirective> {
    use crate::cst::SyntaxKind as K;
    let tok = child.children_with_tokens().filter_map(|e| e.into_token()).find(|t| t.kind() == K::MARKER)?;
    let directive = crate::cst::marker::directive(tok.text());
    if directive == "require_one_of" {
        return match crate::cst::marker::require_one_of_ports(tok.text()) {
            Ok(ports) => Some(BodyDirective::RequireOneOf(ports)),
            Err(msg) => {
                errors.push(SourceError::at(li.span_of(child), msg.to_string()));
                None
            }
        };
    }
    if directive == weft_core::instance::PER_INSTANCE_DIRECTIVE {
        // The whole line is the marker: `@per_instance (x)` would lex as the
        // bare marker plus stray tokens, which is as wrong as `@per_instance(x)`.
        let line_is_marker = child
            .children_with_tokens()
            .filter_map(|e| e.into_token())
            .filter(|t| !t.kind().is_trivia())
            .count()
            == 1;
        if !line_is_marker || crate::cst::marker::has_abutting_args(tok.text()) {
            errors.push(SourceError::at(
                li.span_of(child),
                "`@per_instance` takes no arguments; write it alone on its line".to_string(),
            ));
            return None;
        }
        return Some(BodyDirective::PerInstance);
    }
    errors.push(SourceError::at(
        li.span_of(child),
        format!(
            "unknown directive '@{directive}'; inside braces a line may be \
             `@require_one_of(a, b)` or `@per_instance`"
        ),
    ));
    None
}

/// The trailing `.port` of an inline expr: the IDENT after the LAST top-level
/// DOT (the `.port` that follows the body/type, not a dot inside the body).
fn inline_expr_dot_port(inline_node: &crate::cst::SyntaxNode) -> Option<String> {
    use crate::cst::SyntaxKind as K;
    // The `.port` tokens are DIRECT children of INLINE_EXPR (the body's dots are
    // nested inside the BODY node), so scan only direct tokens.
    let toks: Vec<crate::cst::SyntaxToken> =
        inline_node.children_with_tokens().filter_map(|e| e.into_token()).collect();
    let dot = toks.iter().rposition(|t| t.kind() == K::DOT)?;
    toks.get(dot + 1).filter(|t| t.kind() == K::IDENT).map(|t| t.text().to_string())
}

/// The raw value text of a config field: everything after the first COLON token,
/// trimmed, reconstructed from the field's tokens/nodes.
fn field_value_text(field: &crate::cst::SyntaxNode) -> String {
    use crate::cst::SyntaxKind as K;
    let mut out = String::new();
    let mut after_colon = false;
    for el in field.children_with_tokens() {
        match &el {
            rowan::NodeOrToken::Token(t) => {
                if t.kind() == K::COLON && !after_colon {
                    after_colon = true;
                    continue;
                }
                if after_colon && t.kind() == K::COMMENT {
                    continue; // drop trailing comment
                }
                if after_colon {
                    out.push_str(t.text());
                }
            }
            rowan::NodeOrToken::Node(n) => {
                if after_colon {
                    out.push_str(&n.to_string());
                }
            }
        }
    }
    out.trim().to_string()
}

/// Store a value text into config: heredoc (```), JSON ([/{), or scalar via the
/// existing `parse_kv`-style logic. Returns the key on success.
///
/// The SINGLE store both config paths funnel through (a body field `key: v` and a
/// connection-origin field `node.key = v`), so a DUPLICATE config key for one
/// node is caught here ONCE rather than silently last-write-wins. A blind
/// overwrite let the editor's per-key SetConfig/RemoveConfig touch only one of
/// two values and strand the other; rejecting the duplicate at the source makes
/// that ambiguous state impossible.
fn store_value_text(
    key: &str,
    value: &str,
    config: &mut serde_json::Map<String, serde_json::Value>,
    span: Span,
    errors: &mut Vec<SourceError>,
) -> Option<String> {
    if !node_config_key_ok(key, span, errors) {
        return None;
    }
    let value = parse_config_literal(key, value, span, errors)?;
    store_literal(key, value, config, span, errors)
}

fn store_literal(
    key: &str,
    value: serde_json::Value,
    config: &mut serde_json::Map<String, serde_json::Value>,
    span: Span,
    errors: &mut Vec<SourceError>,
) -> Option<String> {
    if config.contains_key(key) {
        errors.push(SourceError::at(span, format!("duplicate config field '{key}': it may be set only once (as a body field `{key}: ...` OR a connection `<name>.{key} = ...`, not both)")));
        return None;
    }
    config.insert(key.to_string(), value);
    Some(key.to_string())
}

/// Parse a ` ```...``` ` heredoc (multiline string) value into its text, or None
/// if `value` isn't a heredoc. The single home for heredoc unescaping, shared by
/// `store_value_text` and the label path.
///
/// The content between the fences is VERBATIM: only the one newline
/// after the opening fence and the one before the closing fence are the
/// syntax's own, everything else (indentation, trailing spaces, blank
/// lines) is the value, byte for byte. The single escape is `\```` ``` ``
/// for an inner fence.
/// SYNC: heredoc encode/decode <-> crates/weft-compiler/src/cst/lexer.rs heredoc_span, crates/weft-compiler/src/edit/ops.rs format_string, packages/weft-graph/src/webview/lib/value-format.ts formatConfigValue/parseConfigToken
fn unescape_heredoc(value: &str) -> Option<String> {
    if !(value.starts_with("```") && value.ends_with("```") && value.len() >= 6) {
        return None;
    }
    let inner = &value[3..value.len() - 3];
    let inner = inner.strip_prefix('\n').unwrap_or(inner);
    let inner = inner.strip_suffix('\n').unwrap_or(inner);
    Some(inner.replace("\\```", "```"))
}

/// Parse a `_label` value: it must be a STRING (a quoted `"..."` or a ` ``` `
/// heredoc), same as any string value. A bare/unquoted label (`_label: raw`) or a
/// non-string (`_label: 42`) fails loud rather than silently coercing.
fn parse_label_value(value: &str, span: Span, errors: &mut Vec<SourceError>) -> Option<String> {
    let t = value.trim();
    if let Some(text) = unescape_heredoc(t) {
        Some(text)
    } else if t.starts_with('"') && t.ends_with('"') && t.len() >= 2 {
        Some(unescape(&t[1..t.len() - 1]))
    } else {
        errors.push(SourceError::at(span, format!(
            "'_label' has an invalid value `{t}`: a label must be a quoted string (`_label: \"{t}\"`)."
        )));
        None
    }
}

/// Lower a CONNECTION CST node into a ParsedConnection. Endpoints are kept as
/// written; group-internal rescoping (`self` -> the group, local child -> scoped)
/// is applied by `lower_group` after the group's children are known.
/// `group_scope` is the enclosing GROUP's scoped id (None at the file root),
/// passed to `lower_inline_expr` as the synthesized anon node's scope (its
/// `parent_id`) when the RHS is an inline expr.
fn lower_connection(
    conn: &crate::cst::SyntaxNode,
    group_scope: Option<&str>,
    li: &LineIndex,
    inline: &mut InlineScope,
    errors: &mut Vec<SourceError>,
) -> Option<ParsedConnection> {
    use crate::cst::SyntaxKind as K;
    let eps: Vec<crate::cst::SyntaxNode> = conn.children().filter(|n| n.kind() == K::ENDPOINT).collect();
    // A TARGET is `id` or `id.port`: a value lands on a port, never on a
    // key inside one. A longer dotted path is only meaningful on the
    // source side, where it reads a key off the value (`Edge::path`).
    let target = eps.first()?;
    if endpoint_overlong(target) {
        errors.push(SourceError::at(
            li.span_of(target),
            "a wire lands on a port (`node.port`), never on a key inside one; \
             read a key on the source side instead (`node.port = src.out.key`)",
        ));
        return None;
    }
    let (t_id, t_port) = endpoint_id_port(target);
    // RHS = an INLINE_EXPR (`target.port = Type{...}.out`): synthesize the anon
    // node + edge into `target.port`, the SAME path a config-field inline expr
    // takes. Returns no plain edge (the synthesized edge carries the wiring).
    if let Some(rhs_inline) = conn.children().find(|n| n.kind() == K::INLINE_EXPR) {
        // The host is the as-written target `t_id` (raw); the anon node + edge
        // are built raw and scoped by `lower_group` in one pass. `group_scope`
        // is the node's scope (parent_id).
        lower_inline_expr(&rhs_inline, &t_id, &t_port, group_scope, li, inline, errors);
        return None;
    }
    // RHS = a second endpoint (`src.port`): a plain edge. If there is NO second
    // endpoint, the RHS is a LITERAL. A literal fills a port of something
    // declared in scope: a node's config, a group's, loop's or include
    // alias's interface port. Every one of those is peeled off upstream
    // (`literal_config_fill` + the target lookup) before reaching here, so a
    // literal arriving in `lower_connection` targets something that takes
    // none: a group's own boundary from inside (`self.port`, driven from
    // outside) or a name declared nowhere. Reject loudly instead of emitting
    // a phantom edge with an empty source.
    let Some(src_ep) = eps.get(1) else {
        let target_desc = if t_port.is_empty() { t_id.clone() } else { format!("{t_id}.{t_port}") };
        // Span the TARGET endpoint (the culprit), not the whole line.
        errors.push(SourceError::at(
            li.span_of(target),
            format!("cannot assign a literal to '{target_desc}': it is not a port of anything declared here (a group's own input is given its value from outside, on the group's name). Drive it by wiring (`{target_desc} = source.out`) or an inline node (`{target_desc} = Text {{ value: \"...\" }}.value`)."),
        ));
        return None;
    };
    let (s_id, s_port, s_path) = crate::cst::nodes::Endpoint::cast(src_ep.clone())
        .map(|e| e.wire_parts())
        .unwrap_or((None, None, Vec::new()));
    Some(ParsedConnection {
        source_id: s_id.unwrap_or_default(),
        source_port: s_port.unwrap_or_default(),
        source_path: s_path,
        target_id: t_id,
        target_port: t_port,
        span: Some(li.span_of(conn)),
        source_file: None,
        source_inner: false,
        target_inner: false,
    })
}

/// True if an ENDPOINT has more than the allowed `id.port` (2) segments.
fn endpoint_overlong(ep: &crate::cst::SyntaxNode) -> bool {
    crate::cst::nodes::Endpoint::cast(ep.clone()).map(|e| e.segments().len() > 2).unwrap_or(false)
}

/// (id, port) of an ENDPOINT node, with absent parts as empty strings. Delegates
/// to the typed view's `Endpoint::parts` (the single endpoint extractor).
fn endpoint_id_port(ep: &crate::cst::SyntaxNode) -> (String, String) {
    let (id, port) = crate::cst::nodes::Endpoint::cast(ep.clone())
        .map(|e| e.parts())
        .unwrap_or((None, None));
    (id.unwrap_or_default(), port.unwrap_or_default())
}

/// Lower a GROUP_DECL recursively into a ParsedGroup. `source_id` is the file's
/// identity, used as the local id of a top-level anonymous `Group(){...}`;
/// `None` is the entry file, where an anonymous group is refused.
fn lower_group(
    g: &crate::cst::nodes::GroupDecl,
    parent: Option<&str>,
    source_id: Option<&str>,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> Option<ParsedGroup> {
    let header = g.header()?;
    let (local_id, _ty) = header_id_and_type(header.syntax());
    // Diagnostics point at the HEADER (where the user wrote the decl), not the
    // decl-node start which includes leading comment/blank-line trivia.
    let header_span = li.span_of(header.syntax());
    // Reserved names (`self`, `Group`/`Loop`, the `__` compiler-id
    // separator) rejected loudly, mirroring the node path via the shared gate.
    // The anonymous case (empty local) skips the gate: it takes `source_id`
    // below, which `derive_id` already guarantees is a clean bare identifier
    // (no `__`, never a reserved word).
    if !local_id.is_empty() && !reject_reserved_local(&local_id, header_span, errors) {
        return None;
    }
    // An anonymous group (`Group(...)` with no `name =`) IS the file: its id
    // comes from the filename (`my-cleaner.weft` -> `MyCleaner`, an unsaved
    // buffer -> `Untitled`). Same id at parse, edit, and render: no sentinel.
    // Only the FILE's top-level group may be anonymous (it's the file's single
    // interface); a NESTED `Group(){}` with no name has no source to take an id
    // from, so reject it loudly rather than silently inventing `{source_id}.{source_id}`.
    let anonymous = local_id.is_empty();
    if anonymous && parent.is_some() {
        errors.push(SourceError::at(header_span, "a nested group must be named (`name = Group(...)`); only a file's top-level group may be anonymous"));
        return None;
    }
    let local_id = match (anonymous, source_id) {
        (false, _) => local_id,
        (true, Some(source_id)) => source_id.to_string(),
        // The entry file is the program, and an anonymous group is a
        // FILE's interface (the thing an `@include` of it brings in), so
        // one here would be a program with no name for its own root and
        // a spelling nobody can write. Refused, never named after the
        // file.
        (true, None) => {
            errors.push(SourceError::at(
                header_span,
                "the entry file's top-level group must be named (`name = Group(...) { ... }`); an \
                 anonymous `Group(...) { ... }` is an included file's interface, so move it to a \
                 file and `@include` it",
            ));
            return None;
        }
    };
    let id = scoped(parent, &local_id);
    let HeaderPorts { inputs: in_ports, outputs: out_ports, metadata: metadata_ports, one_of_required } =
        lower_header_ports(header.syntax(), li, errors);
    refuse_scope_one_of("group", &id, &one_of_required, header_span, errors);
    let type_params = lower_type_params(header.syntax(), Some((&in_ports, &out_ports)), li, errors);

    let mut group = ParsedGroup {
        id: id.clone(),
        kind: GroupKind::Group,
        source_file: None,
        in_ports: Vec::new(),
        out_ports,
        metadata_ports,
        type_params,
        nodes: Vec::new(),
        connections: Vec::new(),
        child_groups: Vec::new(),
        anonymous,
        includes: Vec::new(),
        loop_config_spans: Default::default(),
        port_literals: Default::default(),
        port_literal_spans: Default::default(),
        span: Some(li.span_of(g.syntax())),
        header_span: Some(header_span),
        description: g.description().map(|d| d.text()).filter(|s| !s.is_empty()),
    };
    lower_grouplike_body(&mut group, g.body(), parent, source_id, in_ports, header_span, li, errors);
    Some(group)
}

/// Lower a LOOP_DECL recursively into a ParsedGroup with kind=Loop and a
/// `loop_config` block. The body is MIXED: it can carry config fields
/// (`parallel: true`, `over: ["x"]`, etc.) AND nested decls/connections.
fn lower_loop(
    l: &crate::cst::nodes::LoopDecl,
    parent: Option<&str>,
    source_id: Option<&str>,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> Option<ParsedGroup> {
    let header = l.header()?;
    let (local_id, _ty) = header_id_and_type(header.syntax());
    let header_span = li.span_of(header.syntax());
    if local_id.is_empty() {
        errors.push(SourceError::at(header_span, "a Loop must be named (`name = Loop(...)`)"));
        return None;
    }
    if !reject_reserved_local(&local_id, header_span, errors) {
        return None;
    }
    let id = scoped(parent, &local_id);
    let HeaderPorts { inputs: in_ports, outputs: out_ports, metadata: metadata_ports, one_of_required } =
        lower_header_ports(header.syntax(), li, errors);
    refuse_scope_one_of("loop", &id, &one_of_required, header_span, errors);
    let type_params = lower_type_params(header.syntax(), Some((&in_ports, &out_ports)), li, errors);

    let mut group = ParsedGroup {
        id: id.clone(),
        kind: GroupKind::Loop { loop_config: serde_json::Value::Object(serde_json::Map::new()) },
        source_file: None,
        in_ports: Vec::new(),
        out_ports,
        metadata_ports,
        type_params,
        nodes: Vec::new(),
        connections: Vec::new(),
        child_groups: Vec::new(),
        anonymous: false,
        includes: Vec::new(),
        loop_config_spans: Default::default(),
        port_literals: Default::default(),
        port_literal_spans: Default::default(),
        span: Some(li.span_of(l.syntax())),
        header_span: Some(header_span),
        description: l.description().map(|d| d.text()).filter(|s| !s.is_empty()),
    };
    lower_grouplike_body(&mut group, l.body(), parent, source_id, in_ports, header_span, li, errors);
    Some(group)
}

/// A group or loop takes no `@require_one_of`: its inputs are all
/// optional at its boundary (a closed one reaches the inside as a
/// closure, and the node that needs it skips), so the directive
/// belongs on that node.
fn refuse_scope_one_of(
    noun: &str,
    id: &str,
    one_of_required: &[Vec<String>],
    span: Span,
    errors: &mut Vec<SourceError>,
) {
    if one_of_required.is_empty() {
        return;
    }
    errors.push(SourceError::at(
        span,
        format!(
            "{noun} '{id}': `@require_one_of` goes on a node, not a {noun}. A {noun}'s inputs \
             are all optional at its boundary; put the directive on the node inside that \
             needs one of them"
        ),
    ));
}

/// Shared body lowering for the two group-like decls (`Group` and `Loop`).
/// Walks the body children (decls, connections, includes, directives),
/// merges inline-expression scratch nodes, applies deferred literal-config
/// fills, and rescopes connection endpoints into the group's scope. The
/// only kind-specific parts are the CONFIG_FIELD / LABEL_FIELD arms (a
/// Loop captures its config block; a plain Group takes neither and errors
/// loudly) and the post-walk carry-port input synthesis (Loop only).
fn lower_grouplike_body(
    group: &mut ParsedGroup,
    body: Option<crate::cst::nodes::Body>,
    parent: Option<&str>,
    source_id: Option<&str>,
    in_ports: Vec<ParsedPort>,
    header_span: Span,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) {
    let Some(body) = body else {
        group.in_ports = in_ports;
        return;
    };
    // A group or loop body is a scope: its own `type` declarations layer
    // over the enclosing scope's for everything lowered inside the braces.
    // The container's OWN header was lowered by the caller, outside, so a
    // type declared in here is invisible on its interface.
    let types = scope_type_registry(body.syntax(), li, errors);
    types.scoped(|| {
        lower_grouplike_body_in_scope(
            group, &body, parent, source_id, in_ports, header_span, li, errors,
        )
    })
}

fn lower_grouplike_body_in_scope(
    group: &mut ParsedGroup,
    body: &crate::cst::nodes::Body,
    parent: Option<&str>,
    source_id: Option<&str>,
    mut in_ports: Vec<ParsedPort>,
    header_span: Span,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) {
    use crate::cst::nodes::Decl as CstDecl;
    use crate::cst::SyntaxKind as K;
    let id = group.id.clone();

    let mut inline = InlineScope::default();
    // Defer connections so child nodes exist first: a `child.field = <lit>`
    // connection is a config-origin field on that child, not an edge.
    let mut conn_nodes: Vec<crate::cst::SyntaxNode> = Vec::new();
    // Every key written in these braces, so a second `parallel:` or a
    // second gate is refused the way a node's duplicate field is: each
    // field is lowered into its own scratch body below, so the store's
    // own duplicate guard never sees the earlier one.
    let mut braces_keys: std::collections::BTreeSet<String> = Default::default();
    for child in body.syntax().children() {
        match child.kind() {
            K::CONFIG_FIELD => {
                // ONE path for both kinds. Parse the field with the shared
                // helper, then place it: `_should_flow` belongs to the
                // group's gate (it decides whether the subgraph runs at
                // all), a loop's own knobs belong to its config, and a
                // plain group has nowhere else to put a field.
                let noun = group.kind.noun();
                let mut tmp_body = LoweredBody::default();
                let mut tmp_inline = InlineScope::default();
                lower_config_field(&child, &id, parent, li, &mut tmp_body, &mut tmp_inline, errors);
                let field_span = li.span_of(&child);
                // A WIRED value (`_should_flow: check.allowed`) lowered to
                // an edge targeting this group, plus any inline node it
                // synthesized. That edge is exactly what the outside form
                // would have produced, so it joins the group's own
                // connections and gets rescoped to the group's gate with
                // every other endpoint.
                let wired_flow = tmp_inline
                    .connections
                    .iter()
                    .any(|c| weft_core::run::skip::is_gate_port(&c.target_port));
                if wired_flow {
                    group.nodes.extend(std::mem::take(&mut tmp_inline.nodes));
                    group.connections.extend(std::mem::take(&mut tmp_inline.connections));
                }
                if !tmp_inline.nodes.is_empty() || !tmp_inline.connections.is_empty() {
                    // Everything else: a wire or an inline expression in
                    // the braces. A loop's settings are read by the
                    // compiler to build the loop, before anything runs,
                    // so nothing can drive one; a plain group has no
                    // settings at all. Either way the helper nodes it
                    // would synthesize would hang wired to nothing.
                    let message = match &group.kind {
                        GroupKind::Loop { .. } => format!(
                            "{noun} '{id}': a setting in the braces takes a written value only \
                             (`parallel: true`, `over: [\"items\"]`), never a wire or an expression. \
                             To feed one of its ports, write it outside on its name (`{id}.<port> = ...`)"
                        ),
                        // An included file's own top-level group: its ports
                        // are fed from the file that includes it, on the
                        // alias, because its id is nothing a person writes.
                        GroupKind::Body => format!(
                            "{noun} '{id}': the file's top-level group takes no settings in its braces, \
                             only `_should_flow`. To feed one of its ports, write it in the file that \
                             includes this one, on the include alias (`alias.<port> = ...`)"
                        ),
                        GroupKind::Group | GroupKind::Call { .. } => format!(
                            "{noun} '{id}': {noun}s take no settings in the braces, only `_should_flow`. \
                             To feed one of its ports, write it outside on its name (`{id}.<port> = ...`)"
                        ),
                    };
                    errors.push(SourceError::at(field_span, message));
                }
                for (key, value) in tmp_body.config {
                    if !braces_keys.insert(key.clone()) {
                        errors.push(SourceError::at(
                            field_span,
                            format!("duplicate config field '{key}': it may be set only once"),
                        ));
                        continue;
                    }
                    if weft_core::run::skip::is_gate_port(key.as_str()) {
                        group.port_literal_spans
                            .insert(key.clone(), ConfigFieldSpan::inline(field_span));
                        group.port_literals.insert(key, value);
                        continue;
                    }
                    if key == weft_core::retry::CONFIG_KEY {
                        errors.push(SourceError::at(field_span, retry_on_container_message(&id)));
                        continue;
                    }
                    if key.starts_with('_') {
                        errors.push(SourceError::at(
                            field_span,
                            format!(
                                "{noun} '{id}': '{key}' is not a field a {noun} takes. The only \
                                 reserved field here is `_should_flow`, which decides whether the \
                                 whole {noun} runs"
                            ),
                        ));
                        continue;
                    }
                    match group.loop_config_mut() {
                        // `parentId` is the boundary pointer flatten merges
                        // into the LoopIn config; a user key with that name
                        // would clobber the loop's wiring before validate
                        // could object.
                        Some(_) if key == "parentId" => errors.push(SourceError::at(
                            field_span,
                            format!("loop '{id}': 'parentId' is a reserved loop config key"),
                        )),
                        // A loop's own knobs (`over`, `parallel`, ...).
                        // Key/value SEMANTICS are validate's job; lowering
                        // rejects only what validate can never see because
                        // it would vanish before validate runs.
                        Some(cfg) => {
                            cfg.insert(key, value);
                        }
                        // A plain group has no config block: falling
                        // through would silently eat the field.
                        None => errors.push(SourceError::at(
                            field_span,
                            format!(
                                "group '{id}': groups take no config fields beyond \
                                 `_should_flow`. To give one of its ports a value, write it \
                                 outside on the group's name (`{id}.{key} = ...`); did you \
                                 mean a Loop?"
                            ),
                        )),
                    }
                }
                for (key, span) in tmp_body.config_spans {
                    // `_should_flow` is a PORT literal, homed in
                    // `port_literal_spans` above; a loop-config span for
                    // it would show the editor a knob with no value.
                    if matches!(group.kind, GroupKind::Loop { .. })
                        && !weft_core::run::skip::is_gate_port(key.as_str())
                    {
                        group.loop_config_spans.insert(key, span);
                    }
                }
            }
            K::LABEL_FIELD => {
                // Falling into the catch-all would silently drop the
                // label; neither group-like decl carries one.
                let noun = group.kind.noun();
                errors.push(SourceError::at(
                    li.span_of(&child),
                    format!("{noun} '{id}': {noun}s do not take a '_label' field"),
                ));
            }
            K::CONNECTION => conn_nodes.push(child.clone()),
            K::NODE_DECL => {
                if let Some(CstDecl::Node(nd)) = CstDecl::cast(child.clone()) {
                    if let Some(node) = lower_node(&nd, Some(&id), li, &mut inline, errors) {
                        if group.has_member_id(&node.id) {
                            errors.push(SourceError::at(dup_span(node.header_span, node.span), format!("Duplicate id '{}'", node.id)));
                        }
                        group.nodes.push(node);
                    }
                }
            }
            K::GROUP_DECL => {
                if let Some(CstDecl::Group(cg)) = CstDecl::cast(child.clone()) {
                    if let Some(child_group) = lower_group(&cg, Some(&id), source_id, li, errors) {
                        if group.has_member_id(&child_group.id) {
                            errors.push(SourceError::at(dup_span(child_group.header_span, child_group.span), format!("Duplicate id '{}'", child_group.id)));
                        }
                        group.child_groups.push(child_group);
                    }
                }
            }
            K::LOOP_DECL => {
                if let Some(CstDecl::Loop(cl)) = CstDecl::cast(child.clone()) {
                    if let Some(child_loop) = lower_loop(&cl, Some(&id), source_id, li, errors) {
                        if group.has_member_id(&child_loop.id) {
                            errors.push(SourceError::at(dup_span(child_loop.header_span, child_loop.span), format!("Duplicate id '{}'", child_loop.id)));
                        }
                        group.child_groups.push(child_loop);
                    }
                }
            }
            K::INCLUDE_DECL => {
                if let Some(CstDecl::Include(ci)) = CstDecl::cast(child.clone()) {
                    if let Some(inc) = lower_include(&ci, Some(&id), li, errors) {
                        // Nodes, child groups, and include aliases share one
                        // id namespace within the group: an alias colliding
                        // with a sibling is a duplicate (parity with the
                        // node/group arms above).
                        if group.has_member_id(&inc.alias) {
                            errors.push(SourceError::at(inc.span, format!("Duplicate id '{}'", inc.alias)));
                        }
                        group.includes.push(inc);
                    }
                }
            }
            K::DIRECTIVE => match lower_directive(&child, li, errors) {
                Some(BodyDirective::RequireOneOf(grp)) => {
                    refuse_scope_one_of(group.kind.noun(), &id, &[grp], li.span_of(&child), errors);
                }
                Some(BodyDirective::PerInstance) => errors.push(SourceError::at(
                    li.span_of(&child),
                    format!(
                        "{} '{id}': `@per_instance` goes inside the braces of the node that exists \
                         once per instance (an infra node), not on a {}. For a connection each instance \
                         picks, write `@instance_filled` on the input of the node that uses it",
                        group.kind.noun(),
                        group.kind.noun(),
                    ),
                )),
                None => {}
            },
            _ => {}
        }
    }

    if matches!(group.kind, GroupKind::Loop { .. }) {
        // Vet `over` so flatten_group's later read can trust the
        // loop's config; values themselves aren't needed here.
        // Both calls push SourceErrors on any non-string entry,
        // halting the build before lowering produces a half-baked loop.
        validate_loop_port_list(&id, group.loop_config(), "over", header_span, errors);
        // Auto-create carry input ports from the carry config list.
        let carry: Vec<String> = read_loop_port_list(&id, group.loop_config(), "carry", header_span, errors);
        // Carry ports: the output side is the source of truth. When
        // the user did not declare the matching input, synthesize it
        // (REQUIRED: it seeds iteration 0, and a fabricated default
        // seed would silently run the whole loop on wrong data).
        // SYNC: carry input synthesis <-> packages/weft-graph/src/webview/lib/
        // projection/apply.ts syncLoopCarryInputs (the editor's optimistic
        // projection derives the same ghost inputs between round-trips).
        // Everything diagnostic about carry (unknown output, type
        // mismatch, optional user-declared input) is reported ONCE,
        // by validate's `check_loop_config`, so a mistake never
        // produces two errors from two layers.
        for carry_name in &carry {
            let out_port = group.out_ports.iter().find(|p| &p.name == carry_name).cloned();
            let already_declared = in_ports.iter().any(|p| &p.name == carry_name);
            if let (Some(out), false) = (out_port, already_declared) {
                in_ports.push(ParsedPort {
                    name: out.name,
                    // The carry input mirrors the carry OUTPUT's
                    // optionality, and an output is never optional, so a
                    // carry no input line declares demands a seed. The
                    // engine's zero seed is for one declared `acc?: T`
                    // that nothing inside requires.
                    required: out.required,
                    port_type: out.port_type,
                    synthesized_from_carry: true,
                    type_error: None,
                    // No header line declares this input; the carry OUTPUT
                    // is the source of truth.
                    type_text: None,
                    metadata: false,
                });
            }
        }
    }
    group.in_ports = in_ports;

    // Scope the inline-expr anon node ids into THIS group (`b__field` ->
    // `g.b__field`), then merge. Inline nodes are synthesized with RAW ids so
    // their ids and their edge endpoints are scoped together below (one pass),
    // which is what keeps a child that shadows the group's name from being
    // double-scoped. `prefix_node_ids` is the ONE place anon ids get scoped.
    prefix_node_ids(&mut inline.nodes, &id);
    merge_inline_nodes(&mut group.nodes, inline.nodes, errors);
    group.connections.extend(inline.connections);

    // Process deferred connections: `child.field = <literal>` is a config-
    // origin field on that local child node; everything else is an edge. A
    // literal to a non-child target is an edge (it may reference an outer or
    // boundary scope, validated downstream), so a missing local target is
    // not an error here.
    // A connection-RHS inline expr (`child.in = T{...}.out`) synthesizes its
    // own anon node + edge into this scratch scope, merged below.
    let mut conn_inline = InlineScope::default();
    for cn in conn_nodes {
        // `self.tool = ...`: the value of one of this container's metadata
        // ports, never a wire. Any other `self.x = ...` is the ordinary
        // line it reads as.
        if let Some(port) = self_target(&cn) {
            if let Some(meta) = group.metadata_ports.iter_mut().find(|m| m.name == port) {
                let span = li.span_of(&cn);
                if meta.value.is_some() || meta.written.is_some() {
                    errors.push(SourceError::at(
                        span,
                        format!("metadata port '{port}' is written twice in '{id}': keep one `self.{port} = ...` line"),
                    ));
                } else {
                    lower_metadata_value(&cn, meta, span, errors);
                }
                continue;
            }
        }
        let fill = literal_config_fill(&cn, li, errors);
        // A literal targets a local CHILD, which is either a node (fills
        // its config) or a nested container (fills its interface port).
        let filled = match &fill {
            Some(f) => {
                if let Some(node) = group.nodes.iter_mut().find(|n| local_of(&n.id) == f.target_id) {
                    apply_literal_fill(f, &mut node.config, &mut node.config_spans, errors);
                    true
                } else if let Some(child) =
                    group.child_groups.iter_mut().find(|g| local_of(&g.id) == f.target_id)
                {
                    apply_container_literal_fill(f, child, errors);
                    true
                } else if let Some(inc) =
                    group.includes.iter_mut().find(|i| local_of(&i.alias) == f.target_id)
                {
                    inc.pending_literals.push(f.clone());
                    true
                } else {
                    false
                }
            }
            None => false,
        };
        if !filled {
            if let Some(c) = lower_connection(&cn, Some(&id), li, &mut conn_inline, errors) {
                group.connections.push(c);
            }
        }
    }
    prefix_node_ids(&mut conn_inline.nodes, &id);
    merge_inline_nodes(&mut group.nodes, conn_inline.nodes, errors);
    group.connections.extend(conn_inline.connections);

    // Rescope group-internal connection ENDPOINTS (the node ids were just
    // scoped by `prefix_node_ids`): `self` -> the group's own port seen from
    // inside; a LOCAL-child ref -> `{group}.child` (this also re-prefixes a
    // raw anon endpoint like `b__x` to `g.b__x`, matching its node);
    // anything else is an outer/root ref, left as-is. flatten then joins
    // the lines through the group's ports into wires (`crate::wires`).
    let local_children: std::collections::HashSet<String> = group
        .nodes
        .iter()
        .map(|n| local_of(&n.id))
        .chain(group.child_groups.iter().map(|g| local_of(&g.id)))
        .chain(group.includes.iter().map(|x| local_of(&x.alias)))
        .collect();
    for conn in &mut group.connections {
        (conn.source_id, conn.source_inner) = rescope_endpoint(&conn.source_id, &id, &local_children);
        (conn.target_id, conn.target_inner) = rescope_endpoint(&conn.target_id, &id, &local_children);
    }
    // The ports a metadata value names are scoped the way a wire's ends
    // are. Its own ports are no value of its own: `self` there is refused.
    for meta in &mut group.metadata_ports {
        let Some(written) = &mut meta.written else { continue };
        let mut inside = false;
        written.rescope(&mut |source| {
            let (scoped, inner) = rescope_endpoint(source, &id, &local_children);
            inside |= inner;
            scoped
        });
        if inside {
            errors.push(SourceError::at(
                meta.span.unwrap_or(header_span),
                format!(
                    "metadata port '{}' names a port of '{id}' itself (`self.x`): name the member whose \
                     metadata port it takes, or write the value out",
                    meta.name
                ),
            ));
            meta.written = None;
        }
    }
}

/// The local (last `.`-segment) id of a possibly-scoped id.
fn local_of(id: &str) -> String {
    id.rsplit('.').next().unwrap_or(id).to_string()
}

/// Prefix each synthesized inline-expr node's RAW id with the enclosing group id
/// (`b__field` -> `g.b__field`). The ONE place anon node ids get scoped, so they
/// match the edge endpoints `rescope_endpoint` produces from the same raw form,
/// and a child that shadows the group's name can't double-scope.
fn prefix_node_ids(nodes: &mut [ParsedNode], group_id: &str) {
    for n in nodes {
        n.id = scoped(Some(group_id), &n.id);
    }
}

/// Rescope a group-internal connection endpoint id, answering whether it is
/// the group's own port seen from inside. `self` becomes the group's id,
/// seen from inside; a local child ref (by its head segment) is prefixed
/// with the group id; an outer ref is left unchanged. The two-probe rule
/// (immediate-child-else-bare) the editor must mirror when validating an
/// edge endpoint.
/// SYNC: rescope_endpoint <-> crates/weft-compiler/src/edit/ops.rs require_endpoint, crates/weft-compiler/src/cst/nodes.rs endpoint_resolves_to, packages/weft-graph/src/webview/lib/projection/apply.ts resolveEndpoint
fn rescope_endpoint(
    endpoint: &str,
    group_id: &str,
    local_children: &std::collections::HashSet<String>,
) -> (String, bool) {
    if endpoint == "self" {
        return (group_id.to_string(), true);
    }
    let head = endpoint.split('.').next().unwrap_or(endpoint);
    if local_children.contains(head) {
        (format!("{group_id}.{endpoint}"), false)
    } else {
        (endpoint.to_string(), false)
    }
}

/// Lower an INCLUDE_DECL into a ParsedInclude marker.
fn lower_include(
    i: &crate::cst::nodes::IncludeDecl,
    parent: Option<&str>,
    li: &LineIndex,
    errors: &mut Vec<SourceError>,
) -> Option<ParsedInclude> {
    use crate::cst::SyntaxKind as K;
    // alias = leading IDENT; path from the MARKER's @include("...") arg.
    let alias_local = i
        .syntax()
        .children_with_tokens()
        .filter_map(|e| e.into_token())
        .find(|t| t.kind() == K::IDENT)
        .map(|t| t.text().to_string())?;
    // The alias is a user-written name in the same id namespace as nodes/groups;
    // reject a reserved one (`__`, `self`, type keyword) loudly via the shared gate.
    if !reject_reserved_local(&alias_local, li.span_of(i.syntax()), errors) {
        return None;
    }
    let marker = i
        .syntax()
        .children_with_tokens()
        .filter_map(|e| e.into_token())
        .find(|t| t.kind() == K::MARKER)?;
    if crate::cst::marker::directive(marker.text()) != "include" {
        return None;
    }
    // `parse_include_arg` parses the `("path")` arg form; pass the marker's
    // parenthesized body (the single home for marker-arg extraction).
    // A malformed marker is LOUD, never a silently dropped include: an
    // unclosed paren or a spaced one would otherwise compile to a
    // project missing the included nodes with no diagnostic at all.
    let body = match crate::cst::marker::args(marker.text()) {
        crate::cst::marker::MarkerArgs::Args(body) => body,
        shape => {
            let msg = match shape {
                crate::cst::marker::MarkerArgs::Unclosed => {
                    "@include is missing its closing parenthesis"
                }
                crate::cst::marker::MarkerArgs::TrailingText => {
                    "@include(\"path\") must stand alone: remove the text after the \
                     closing parenthesis"
                }
                _ => "@include needs (\"path\") directly after the name (no space before `(`)",
            };
            errors.push(SourceError::at(li.span_of(i.syntax()), msg.to_string()));
            return None;
        }
    };
    let after = format!("({body})");
    let path = match parse_include_arg(&after) {
        Ok(path) => path,
        Err(e) => {
            errors.push(SourceError::at(li.span_of(i.syntax()), e));
            return None;
        }
    };
    Some(ParsedInclude {
        alias: scoped(parent, &alias_local),
        path,
        span: li.span_of(i.syntax()),
        pending_literals: Vec::new(),
        types: weft_core::weft_type::TypeRegistry::current(),
    })
}

/// Scoped id: `parent.local` inside a group, bare local at top level.
fn scoped(parent: Option<&str>, local: &str) -> String {
    match parent {
        Some(p) => format!("{p}.{local}"),
        None => local.to_string(),
    }
}

// ─── Lowering value/id helpers ──────────────────────────────────────────────
// Pure text helpers used by the CST lowering: port-decl text -> ParsedPort,
// include-arg parsing, scoped-id rescoping for includes, scalar value parsing,
// string unquote/unescape, heredoc unescape. (Not parsers; the CST parser owns
// all tokenization. These operate on already-tokenized fragments' text.)

/// Parse a single port declaration.
/// Port declaration syntax: `name: Type` (required by default) or
/// `name?: Type` (optional). The `?` sits on the NAME, the one place it
/// means "may be absent" everywhere in the language (a record field
/// spells it the same way); `name: Type?` is refused naming the spelling.
pub(crate) fn try_parse_port_decl(trimmed: &str, side: weft_core::weft_type::PortSide) -> Result<ParsedPort, String> {
    let s = trimmed.trim();
    let (metadata, rest) = match s.strip_prefix('*') {
        Some(rest) => (true, rest.trim_start()),
        None => (false, s),
    };
    let (name, port_type, optional, type_text) = if let Some(colon_pos) = rest.find(':') {
        let name = rest[..colon_pos].trim();
        let type_str = rest[colon_pos + 1..].trim();

        let optional = name.ends_with('?');
        let name = if optional { name[..name.len() - 1].trim() } else { name };
        if let Some(bare) = type_str.strip_suffix('?') {
            let bare = bare.trim_end();
            return Err(format!(
                "`{name}: {type_str}` puts `?` on the type; the optional marker sits on the \
                 name: `{name}?: {bare}`"
            ));
        }

        match WeftType::try_parse(type_str) {
            Ok(pt) => (name, pt, optional, Some(type_str.to_string())),
            // An invalid / unknown type is RECOVERABLE: keep the port (typed
            // with its own variable, as an untyped port is) and surface the
            // bad type as a diagnostic, rather than dropping the port so it
            // silently vanishes from the canvas. The error text rides on the
            // returned port via `type_error` so the caller records the
            // squiggle.
            Err(why) => return Ok(ParsedPort {
                name: name.to_string(),
                port_type: WeftType::port_var(side, name),
                required: !optional,
                synthesized_from_carry: false,
                type_error: Some(format!("Invalid port type '{type_str}' on port '{name}': {why}")),
                // The unparseable annotation stays the declared spelling:
                // the editor rewrites headers from it, and stamping the
                // port's variable here would overwrite the author's typo
                // (and the squiggle pointing at it) on the next ports gesture.
                type_text: Some(type_str.to_string()),
                metadata,
            }),
        }
    } else {
        // No type annotation: the port takes its type from what is wired
        // to it, through its own variable. The name is validated once, by
        // the shared check below, the same as the typed branch's. The
        // header still DECLARES the port, so it gets a declared spelling
        // (the empty one, written back as the bare name), or the editor's
        // next ports gesture would treat it as catalog-provided and drop it.
        let name = rest.trim();
        let optional = name.ends_with('?');
        let name = if optional { name[..name.len() - 1].trim() } else { name };
        (name, WeftType::port_var(side, name), optional, Some(String::new()))
    };

    // Validate port name
    if name.is_empty() {
        return Err("Empty port name".to_string());
    }
    if !is_bare_ident(name) {
        return Err(format!(
            "Port name must be a letter or underscore followed by letters, digits or \
             underscores: '{}'",
            name
        ));
    }

    Ok(ParsedPort {
        name: name.to_string(),
        port_type,
        required: !optional, // v2: required by default, ? makes optional
        synthesized_from_carry: false,
        type_error: None,
        type_text,
        metadata,
    })
}

// ─── Config Block Parsing ───────────────────────────────────────────────────


/// Parse connections inside a group. Uses `self` instead of `in`/`out`.
/// `child.input = self.port` (child receives from group input)
/// `self.output = child.port` (group output receives from child)
/// `child.port = other_child.port` (internal wiring)
/// `(node, port, path)` of a wire reference written as a value:
/// `src.out` is a plain wire, `src.out.a.b` reads the keys `a` then
/// `b` off the value. Every segment is a bare identifier.
fn parse_dotted(s: &str) -> Option<(String, String, Vec<String>)> {
    let mut segments = s.split('.').map(str::trim);
    let node = segments.next()?;
    let port = segments.next()?;
    let path: Vec<String> = segments.map(str::to_string).collect();
    if node.is_empty() || port.is_empty() {
        return None;
    }
    if !is_bare_ident(node) || !is_bare_ident(port) || !path.iter().all(|k| is_bare_ident(k)) {
        return None;
    }
    Some((node.to_string(), port.to_string(), path))
}

/// Parse the argument of `@include(...)`: a single quoted path. `after` is
/// the text following `@include` (e.g. `("components/cleaner.weft")`).
fn parse_include_arg(after: &str) -> Result<String, String> {
    let inner = after
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| "@include expects (\"path\")".to_string())?
        .trim();
    if inner.len() >= 2 && inner.starts_with('"') && inner.ends_with('"') {
        let path = &inner[1..inner.len() - 1];
        if path.is_empty() {
            return Err("@include path is empty".into());
        }
        Ok(path.to_string())
    } else {
        Err(format!("@include path must be a quoted string, got {inner:?}"))
    }
}

/// Parses one `key: value` pair into `config`. Returns the key actually
/// stored (so the caller can record its source span), or `None` if the line
/// wasn't a valid pair or the value was rejected.
/// A JSON literal's text with every `@file`/`@asset` marker inside it
/// quoted, so `[@asset("a.png", Image)]` reads as
/// `["@asset(\"a.png\", Image)"]`: exactly the string a marker becomes
/// when it stands alone as a config value, so nothing downstream needs
/// to know whether a marker sat at the top or inside a list.
///
/// Text already inside a JSON string is left alone, so a genuine string
/// that mentions `@asset(...)` stays that string.
fn quote_markers(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0;
    let mut in_string = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            // Whole characters, never bytes: pushing a byte of a
            // multi-byte character as a char would mojibake every
            // non-ASCII string.
            let ch = raw[i..].chars().next().expect("i sits on a char boundary");
            out.push(ch);
            i += ch.len_utf8();
            if ch == '\\' {
                // An escape and the character it escapes travel
                // together, so a `\"` never reads as the string's end.
                if let Some(next) = raw[i..].chars().next() {
                    out.push(next);
                    i += next.len_utf8();
                }
                continue;
            }
            if ch == '"' {
                in_string = false;
            }
            continue;
        }
        if b == b'"' {
            in_string = true;
            out.push('"');
            i += 1;
            continue;
        }
        if b == b'@' {
            let len = marker_len(&raw[i..]);
            let marker = &raw[i..i + len];
            // Only the two real markers, WITH an argument list, get
            // quoted. Anything else that starts with `@` (a typo'd
            // `@aset(...)`, a bare `@`, a bare `@file` with no parens)
            // rides through unquoted so the JSON reader fails loud on
            // the text as written, never silently coerced to a string
            // the node would receive as literal marker text.
            let name = crate::cst::marker::directive(marker);
            if (name != "file" && name != "asset")
                || !crate::cst::marker::has_abutting_args(marker)
            {
                out.push('@');
                i += 1;
                continue;
            }
            out.push('"');
            for ch in marker.chars() {
                match ch {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    other => out.push(other),
                }
            }
            out.push('"');
            i += len;
            continue;
        }
        // Multi-byte UTF-8 rides through on its leading byte's iteration:
        // push the whole char and skip its width.
        let ch = raw[i..].chars().next().expect("i is on a char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}


/// Whether `key` may be a NODE's config key. The reserved vocabulary
/// (`_label`, `_tags`, the gates) is a node's concern only: a group, a
/// loop or an included file names its ports in its signature, and a
/// value written for one never comes through here (the container fill
/// checks the signature instead). Pushes its own error.
fn node_config_key_ok(key: &str, span: Span, errors: &mut Vec<SourceError>) -> bool {
    // `_label` is NOT a config value: it is the node's LABEL, set ONLY via the
    // body `_label: "..."` field (which routes through `parse_label_value` into
    // `node.label`, never here). Reaching this check with `_label` means a
    // connection-origin `node._label = ...`, which would misroute the label into
    // `config["_label"]` where nothing reads it. Reject loud so a label has one
    // home (`node.label`) and one syntax (the body field).
    if key == "_label" {
        errors.push(SourceError::at(span, "a node's label is set with a body field `_label: \"...\"`, not a connection `node._label = ...`".to_string()));
        return false;
    }
    // The other reserved keys ARE config keys (read from `config`
    // downstream); anything else with a leading underscore is rejected so
    // the user doesn't collide with a future reserved field.
    if key.starts_with('_') {
        // `_label` never reaches here (it is handled above), so the
        // allowed set is the reserved list minus that one.
        if !RESERVED_CONFIG_KEYS.contains(&key) {
            errors.push(SourceError::at(span, format!(
                "'{key}' starts with '_' which is reserved for internal config keys. \
                 Allowed reserved keys: {}",
                RESERVED_CONFIG_KEYS.join(", ")
            )));
            return false;
        }
    }
    true
}

/// The value a literal's source text stands for. `key` names the field
/// in the messages only; whether the key itself is allowed is the
/// target's question (`node_config_key_ok` for a node, the signature
/// for a container), asked where the target is known.
/// `@instance_filled` (each instance provides the value) or
/// `@instance_filled(<value>)` (and an instance that gave none gets `<value>`),
/// lowered to [`weft_core::instance::instance_filled_literal`]. The fallback is
/// any literal a field takes, read by the same reader, `@file`/`@asset`
/// included (resolved like a written one, inside the marker); any other
/// marker inside it is refused. `null` is the one value only a fallback
/// takes: an instance may leave the field empty
/// (`weft_core::instance::InstanceFilled::may_stay_empty`).
fn instance_filled_value(key: &str, raw: &str, span: Span, errors: &mut Vec<SourceError>) -> Option<serde_json::Value> {
    use crate::cst::marker::{args, MarkerArgs};
    if key.starts_with('_') {
        errors.push(SourceError::at(span, format!(
            "'{key}' is one of the program's own keys (the ones starting with `_`), so it holds one value \
             for every instance and cannot be `@instance_filled`"
        )));
        return None;
    }
    let fallback = match args(raw) {
        MarkerArgs::NoList if raw.trim() == format!("@{}", weft_core::instance::INSTANCE_FILLED_MARKER) => None,
        MarkerArgs::Args(body) if body.trim().is_empty() => {
            errors.push(SourceError::at(span, format!(
                "'{key}': `@instance_filled()` names no value; write `@instance_filled` alone, or put the value an \
                 instance that gives none gets inside the parentheses"
            )));
            return None;
        }
        MarkerArgs::Args(body) if body.trim() == "null" => Some(serde_json::Value::Null),
        MarkerArgs::Args(body) => {
            let body = body.trim();
            if body.starts_with('@') && !matches!(crate::cst::marker::directive(body), "file" | "asset") {
                errors.push(SourceError::at(span, format!(
                    "'{key}': the value inside `@instance_filled(...)` is a value or a file (`@file(...)`, \
                     `@asset(...)`), so it cannot be another marker (`{body}`)"
                )));
                return None;
            }
            Some(parse_config_literal(key, body, span, errors)?)
        }
        _ => {
            errors.push(SourceError::at(span, format!(
                "'{key}' has a malformed `@instance_filled` (`{raw}`): write `@instance_filled`, or \
                 `@instance_filled(<value>)` with the parenthesis right after the name"
            )));
            return None;
        }
    };
    Some(weft_core::instance::instance_filled_literal(fallback))
}

fn parse_config_literal(
    key: &str,
    raw: &str,
    span: Span,
    errors: &mut Vec<SourceError>,
) -> Option<serde_json::Value> {
    let raw = raw.trim();

    let mut value = if let Some(text) = unescape_heredoc(raw) {
        serde_json::Value::String(text)
    } else if raw == "true" {
        serde_json::Value::Bool(true)
    } else if raw == "false" {
        serde_json::Value::Bool(false)
    } else if raw.chars().all(|c| c.is_ascii_digit() || c == '.' || c == '-') && !raw.is_empty() {
        // A numeric-shaped value: parse as integer first, then float. A value that
        // can't become a finite JSON number (a malformed number like `1.2.3`, or a
        // magnitude that overflows f64 to infinity) is NEVER silently coerced, it
        // fails loud, same as the gate's other branches. `Number::from_f64`
        // returns None for non-finite, which is exactly the "no JSON number for
        // this" signal (`json!(f64::INFINITY)` would otherwise yield a silent
        // `null`). (A malformed numeric is in practice already lexed to an ERROR
        // token and never reaches here as a NUMBER, so the loud arm is the gate
        // holding by construction, not by luck.)
        let number = raw.parse::<i64>().ok().map(serde_json::Value::from)
            .or_else(|| raw.parse::<f64>().ok().and_then(serde_json::Number::from_f64).map(serde_json::Value::from));
        match number {
            Some(v) => v,
            None => {
                errors.push(SourceError::at(span, format!(
                    "'{key}' has a malformed or out-of-range numeric value `{raw}`. A literal string must be quoted (`{key}: \"...\"`)."
                )));
                return None;
            }
        }
    } else if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
        serde_json::Value::String(unescape(&raw[1..raw.len() - 1]))
    } else if raw.starts_with('[') || raw.starts_with('{') {
        // JSON array/object. A `@file`/`@asset` marker inside one is a
        // VALUE like any other (a list of attachments is a list of
        // markers), and a marker's value IS its own text, so each one is
        // quoted into the string it would be at the top level and the
        // whole thing is read by one JSON reader.
        //
        // Malformed JSON is NOT silently coerced to a string (that hid
        // `[a, b]`-style typos); it fails loud, quoting what was written
        // rather than the rewritten text.
        match serde_json::from_str::<serde_json::Value>(&quote_markers(raw)) {
            // The key an `@instance_filled` lowers to is the language's: a
            // written object carrying it would read as the marker.
            Ok(v) if v.get(weft_core::instance::INSTANCE_FILLED_KEY).is_some() => {
                errors.push(SourceError::at(span, format!(
                    "'{key}': `{}` is a key the language uses for `@instance_filled`; write `@instance_filled` \
                     instead, or name the key something else",
                    weft_core::instance::INSTANCE_FILLED_KEY
                )));
                return None;
            }
            Ok(v) => v,
            Err(e) => {
                // The commonest way here is a wire written inside the
                // brackets (`[self.a, other.b]`): the reader chokes on
                // the bare name at the second character, which says
                // nothing about what was meant. Name the real rule.
                let message = match first_wire_in_literal(raw) {
                    Some(wire) => format!(
                        "'{key}' is a list or object literal, which holds plain values only; \
                         it cannot carry a wire such as `{wire}`. To pass values from the graph, \
                         declare an input port per value and wire each one \
                         (`Node(a: String, b: String) {{ a: x.y, b: z.w }}`)."
                    ),
                    None => format!(
                        "'{key}' has an invalid JSON value `{raw}`: {e}. A literal string must be quoted (`{key}: \"...\"`)."
                    ),
                };
                errors.push(SourceError::at(span, message));
                return None;
            }
        }
    } else if raw.starts_with('@') {
        // `@file(...)` / `@asset(...)` (resolved downstream by file_ref) and
        // `@instance_filled` are the ONLY markers valid as a config value.
        // Any other `@...` (a typo, `@include`, `@require_one_of`, a bare
        // `@`) is not a value and fails loud rather than becoming a
        // literal string.
        match crate::cst::marker::directive(raw) {
            "file" | "asset" => serde_json::Value::String(raw.to_string()),
            weft_core::instance::INSTANCE_FILLED_MARKER => return instance_filled_value(key, raw, span, errors),
            _ => {
                errors.push(SourceError::at(span, format!(
                    "'{key}' has an invalid marker value `{raw}`: the only markers valid as a config value are \
                     `@file(\"path\")`, `@asset(\"path\", Type)` and `@instance_filled`."
                )));
                return None;
            }
        }
    } else if raw.is_empty() {
        // No value text reached us: the source had a key with nothing parseable
        // after it (e.g. a malformed token the lexer peeled off into an ERROR, so
        // `value: 1.2.3` arrives here as an empty value). Name the missing value
        // rather than printing empty backticks (`invalid value ``).
        errors.push(SourceError::at(span, format!(
            "'{key}' is missing a value (or its value is malformed). A literal string must be quoted (`{key}: \"...\"`); to wire a port, reference it as `node_id.port_name`."
        )));
        return None;
    } else {
        // An UNQUOTED, non-bool, non-numeric, non-marker scalar is not a valid
        // value: a string literal must be quoted (`"{raw}"`) and a port reference
        // must be dotted (`node.port`). A bare identifier here (e.g. `text = raw`
        // meaning to wire the port `raw`) was silently coerced to the string
        // `"raw"`, dropping the user's intent with no diagnostic. Reject loudly.
        errors.push(SourceError::at(span, format!(
            "'{key}' has an invalid value `{raw}`: a literal string must be quoted (`{key}: \"{raw}\"`); to wire a port, reference it as `node_id.port_name`."
        )));
        return None;
    };

    // _tags is the only reserved key that carries user-supplied
    // strings used downstream as filter values (token-scoped
    // enumeration). Validate the charset at parse time so the same
    // rule fires regardless of whether the project came from a
    // hand-edited .weft or from the AI builder.
    if key == weft_core::tag::TAGS_CONFIG_KEY {
        if let Some(arr) = value.as_array() {
            // Every element MUST be a string. `filter_map(as_str)` silently DROPPED
            // non-string elements, so `_tags: ["ok", 5, {}]` compiled "successfully"
            // as `["ok"]`, discarding user data with no error. Reject loudly instead.
            let mut tags: Vec<String> = Vec::with_capacity(arr.len());
            for v in arr {
                match v.as_str() {
                    Some(s) => tags.push(s.to_string()),
                    None => {
                        errors.push(SourceError::at(
                            span,
                            format!("_tags must contain only strings; found {v}"),
                        ));
                        return None;
                    }
                }
            }
            if let Err(e) = weft_core::tag::validate_tags(&tags) {
                errors.push(SourceError::at(span, format!("invalid _tags: {e}")));
                return None;
            }
        } else {
            errors.push(SourceError::at(span, "_tags must be a list of strings, e.g. _tags: [\"support\"]"));
            return None;
        }
    }

    // `_retry` is read by the engine at every firing of its node: a
    // value it could not read is refused here, with what it takes.
    if key == weft_core::retry::CONFIG_KEY {
        if let Err(why) = weft_core::retry::Policy::parse(&value) {
            errors.push(SourceError::at(span, format!("`{key}`: {why}")));
            return None;
        }
    }

    // Resolve type names while their lexical scope is active. The resulting
    // marker carries a self-contained type, so later include/asset passes
    // never have to reconstruct a scope that has already ended.
    crate::file_ref::resolve_marker_types(&mut value);
    Some(value)
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some(other) => { out.push('\\'); out.push(other); }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}


// ─── Flattener ──────────────────────────────────────────────────────────────

fn flatten(state: ParseState, bodies: Bodies, project_id: Uuid, errors: &mut Vec<SourceError>) -> ProjectDefinition {
    let mut nodes: Vec<NodeDefinition> = Vec::new();
    let mut connections: Vec<&ParsedConnection> = Vec::new();

    let now = chrono::Utc::now();

    // Add top-level nodes
    for pn in &state.nodes {
        nodes.push(parsed_to_node_def(pn));
    }
    connections.extend(&state.connections);

    // Collect the structured group tree BEFORE flattening so the
    // GroupDefinitions capture the pre-flatten shape (which node ids
    // are direct members, which are grandchildren, etc).
    let mut groups: Vec<weft_core::GroupDefinition> = Vec::new();
    for group in &state.groups {
        collect_group_definitions(group, None, &mut groups);
    }

    // Every group's members (and a loop's two boundaries), and the lines
    // written inside it. Every included file's body once, beside the
    // program's own groups: a top-level scope of its own whose members run
    // under a call frame.
    let mut kinds: std::collections::BTreeMap<String, &GroupKind> = std::collections::BTreeMap::new();
    let mut scopes: Vec<crate::wires::Scope> = Vec::new();
    for group in &state.groups {
        flatten_group(group, &mut nodes, &mut connections, &mut kinds, &mut scopes);
    }
    for body in &bodies.groups {
        collect_group_definitions(body, None, &mut groups);
        flatten_group(body, &mut nodes, &mut connections, &mut kinds, &mut scopes);
    }

    // Deduplicate nodes by id. A node-id collision is already a loud parse
    // error (`Duplicate id`) that aborts the strict build, but the lenient
    // render path (`compile_lenient`) always returns a project, so without
    // this it would hand the renderer two `NodeDefinition`s with one id (a
    // broken contract for anything keyed by id). Keep the first; the
    // diagnostic already tells the user to fix the source.
    {
        let mut seen = std::collections::HashSet::new();
        nodes.retain(|n| seen.insert(n.id.clone()));
    }

    // The lines joined into wires end to end (`crate::wires`).
    let legs: Vec<crate::wires::Leg> = connections.iter().map(|pc| leg_of(pc, &kinds)).collect();
    let edges = crate::wires::join(&legs, &scopes, errors);

    ProjectDefinition {
        id: project_id,
        nodes,
        edges,
        groups,
        created_at: now,
        updated_at: now,
        defaults: Default::default(),
        given: Default::default(),
        broken: Vec::new(),
        install: None,
        metadata_wires: Vec::new(),
    }
}

/// A line's two ends, resolved: a node, a group's port from outside or from
/// inside, or a loop's port, which is its `LoopIn` (where a value enters)
/// or its `LoopOut` (where a value leaves).
fn leg_of(pc: &ParsedConnection, kinds: &std::collections::BTreeMap<String, &GroupKind>) -> crate::wires::Leg {
    use crate::wires::End;
    let is_loop = |id: &str| matches!(kinds.get(id), Some(GroupKind::Loop { .. }));
    let is_group = |id: &str| kinds.get(id).is_some_and(|kind| !matches!(kind, GroupKind::Loop { .. }));
    let source = match (pc.source_inner, pc.source_id.as_str()) {
        (true, id) if is_loop(id) => End::Node(weft_core::project::loop_in_id(id)),
        (true, id) => End::Inner(id.to_string()),
        (false, id) if is_loop(id) => End::Node(weft_core::project::loop_out_id(id)),
        (false, id) if is_group(id) => End::Outer(id.to_string()),
        (false, id) => End::Node(id.to_string()),
    };
    let target = match (pc.target_inner, pc.target_id.as_str()) {
        (true, id) if is_loop(id) => End::Node(weft_core::project::loop_out_id(id)),
        (true, id) => End::Inner(id.to_string()),
        (false, id) if is_loop(id) => End::Node(weft_core::project::loop_in_id(id)),
        (false, id) if is_group(id) => End::Outer(id.to_string()),
        (false, id) => End::Node(id.to_string()),
    };
    crate::wires::Leg {
        source,
        source_port: pc.source_port.clone(),
        target,
        target_port: pc.target_port.clone(),
        path: pc.source_path.clone(),
        span: pc.span,
        source_file: pc.source_file.clone(),
    }
}

/// Walk the ParsedGroup tree and emit a GroupDefinition per group.
/// Direct children go into `node_ids`; nested groups go into
/// `child_group_ids` and recurse with their own entry.
fn collect_group_definitions(
    group: &ParsedGroup,
    parent_group_id: Option<String>,
    out: &mut Vec<weft_core::GroupDefinition>,
) {
    let in_ports: Vec<InputDefinition> = group
        .in_ports
        .iter()
        .map(|p| InputDefinition::from_wire_port(PortDefinition {
            name: p.name.clone(),
            port_type: p.port_type.clone(),
            required: p.required,
            description: None,
            synthesized_from_carry: p.synthesized_from_carry,
            // Containers rewrite their headers from the FULL rendered
            // signature, and this list can hold a synthesized carry
            // ghost, so a declared stamp here would contradict the
            // field's contract. Only NODE decl ports carry one.
            declared_type: None,
        })
        // The header's `?`, as on a node's declared input (refused on a
        // port that passes through, `check_pass_through_ports`).
        .with_optional(!p.required)
        .with_passes_through(group.passes_through(&p.name)))
        .collect();
    let out_ports: Vec<PortDefinition> = group
        .out_ports
        .iter()
        .map(|p| PortDefinition {
            name: p.name.clone(),
            port_type: p.port_type.clone(),
            // An output carries no optionality, so the wire says `true`
            // (the field's contract). `false` here reached the editor,
            // which wrote it back as an optional output when the group's
            // signature was next rewritten, and the edit was refused.
            required: true,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        })
        .collect();

    // Direct node members (already scoped to this group's id by the
    // parser's rescope pass).
    let node_ids: Vec<String> = group.nodes.iter().map(|n| n.id.clone()).collect();
    let child_group_ids: Vec<String> = group.child_groups.iter().map(|g| g.id.clone()).collect();
    // A loop's literals sit on its `LoopIn` alone (`push_loop_boundaries`),
    // which every reader, the editor's loop box included, takes them from.
    let is_loop = matches!(group.kind, GroupKind::Loop { .. });
    let (port_literals, port_literal_spans) = if is_loop {
        Default::default()
    } else {
        (group.port_literals.iter().map(|(k, v)| (k.clone(), v.clone())).collect(), group.port_literal_spans.clone())
    };

    out.push(weft_core::GroupDefinition {
        id: group.id.clone(),
        kind: group.kind.clone(),
        // No group-like decl carries a user label in the language, so
        // the wire says so honestly; the editor derives the display
        // name from the id's local segment (restating the full dotted
        // id here made every NESTED group render as "outer.inner").
        label: None,
        in_ports,
        out_ports,
        metadata_ports: group.metadata_ports.clone(),
        parent_group_id: parent_group_id.clone(),
        child_group_ids,
        node_ids,
        anonymous: group.anonymous,
        span: group.span,
        header_span: group.header_span,
        source_file: group.source_file.clone(),
        description: group.description.clone(),
        port_literals,
        port_literal_spans,
        // Written by enrich, where a metadata wire lands on a port.
        port_literal_types: Default::default(),
        // A `@file` / `@asset` literal on a port is resolved with the
        // program's other file references (`crate::file_ref`).
        file_refs: Default::default(),
        // A loop's bounds sit on its two boundaries, which carry its ports.
        type_params: if is_loop { Vec::new() } else { group.type_params.clone() },
        // Resolved per place by enrich.
        place_types: Vec::new(),
    });

    for child in &group.child_groups {
        collect_group_definitions(child, Some(group.id.clone()), out);
    }
}

/// Build the scope chain for a group ID.
/// "outer.inner" → ["outer", "outer.inner"]
/// "mygroup" → ["mygroup"]
fn build_scope_chain(group_id: &str) -> Vec<String> {
    let mut chain = Vec::new();
    let parts: Vec<&str> = group_id.split('.').collect();
    for i in 0..parts.len() {
        chain.push(parts[..=i].join("."));
    }
    chain
}

/// Flatten one group: its members into `nodes`, the lines written inside
/// it into `connections`, its kind into `kinds`, and, for a group that is
/// not a loop, what joining wires through it needs into `scopes`. A loop
/// also gets its two boundary nodes, `LoopIn` and `LoopOut`, which its
/// iterations run through; no other kind of group is a node.
fn flatten_group<'a>(
    group: &'a ParsedGroup,
    nodes: &mut Vec<NodeDefinition>,
    connections: &mut Vec<&'a ParsedConnection>,
    kinds: &mut std::collections::BTreeMap<String, &'a GroupKind>,
    scopes: &mut Vec<crate::wires::Scope>,
) {
    kinds.insert(group.id.clone(), &group.kind);
    if matches!(group.kind, GroupKind::Loop { .. }) {
        push_loop_boundaries(group, nodes);
    } else {
        scopes.push(crate::wires::Scope {
            id: group.id.clone(),
            calls: match &group.kind { GroupKind::Call { body, .. } => Some(body.clone()), _ => None },
            is_body: matches!(group.kind, GroupKind::Body),
            in_ports: group.in_ports.iter().map(|p| p.name.clone()).collect(),
            // A metadata port is read from outside like an output: a wire
            // leaving it starts at the group's own port, and enrich
            // resolves it (`crate::metadata`).
            out_ports: group.out_ports.iter().map(|p| p.name.clone())
                .chain(group.metadata_ports.iter().map(|m| m.name.clone()))
                .collect(),
        });
    }

    for pn in &group.nodes {
        nodes.push(parsed_to_node_def(pn));
    }
    connections.extend(&group.connections);
    for child in &group.child_groups {
        flatten_group(child, nodes, connections, kinds, scopes);
    }
}

/// A loop's two boundary nodes: `LoopIn`, which takes the loop's inputs
/// (and its gate) and launches each iteration, and `LoopOut`, which
/// gathers what each iteration writes and sends the loop's outputs.
fn push_loop_boundaries(group: &ParsedGroup, nodes: &mut Vec<NodeDefinition>) {
    let internal_scope = build_scope_chain(&group.id);
    let boundary_scope = if internal_scope.len() > 1 {
        internal_scope[..internal_scope.len() - 1].to_vec()
    } else {
        vec![]
    };
    // Loop-only: parse `over` / `carry` to derive the boundary port shapes.
    // For a Loop:
    //   - LoopIn.inputs (outer-in) mirror the user's input signature as
    //     declared (List[T] for ports in `over`, T for broadcast, T for
    //     carry initial).
    //   - LoopIn.outputs (inside-out) carry the per-iteration element
    //     type for `over` ports (T), the broadcast value (T), and add
    //     the implicit `self.index: Number` port.
    //   - LoopOut.inputs (inside-in) carry the body's writes: gather
    //     ports as T?, carry-write ports as T?, plus the implicit
    //     `self.done: Boolean?` port.
    //   - LoopOut.outputs (outer-out) are the assembled lists for
    //     gather ports (the user-declared List[T | Null]) and the final
    //     carry value for carry ports (T).
    //
    let loop_over = read_loop_port_list_vetted(group.loop_config(), "over");
    let loop_carry = read_loop_port_list_vetted(group.loop_config(), "carry");

    let elem_type = |ty: &weft_core::weft_type::WeftType| -> weft_core::weft_type::WeftType {
        // `over` on a stream: the body's per-iteration port carries
        // one item, exactly as a list's element does. `structural`
        // peels nominal aliases so `type Rows = List[Number]` (or a
        // stream alias) behaves like the spelled-out type.
        match ty.structural() {
            weft_core::weft_type::WeftType::Generator(inner)
            | weft_core::weft_type::WeftType::List(inner) => (**inner).clone(),
            other => other.clone(),
        }
    };

    let in_pt_id = weft_core::project::loop_in_id(&group.id);
    // A closed loop input is no reason to skip the loop: it reaches the
    // inside as a closure, and whichever node needs it skips there, except
    // for the ports it iterates or threads: with no list to walk, or no
    // seed to carry, there is no iteration to launch.
    let mut in_pt_inputs: Vec<InputDefinition> = group.in_ports.iter().map(|p| {
        let boundary_required = p.required && !group.passes_through(&p.name);
        InputDefinition::from_wire_port(PortDefinition {
            name: p.name.clone(),
            port_type: p.port_type.clone(),
            required: boundary_required,
            description: None,
            synthesized_from_carry: p.synthesized_from_carry,
            // Containers rewrite their headers from the FULL rendered
            // signature, and this list can hold a synthesized carry
            // ghost, so a declared stamp here would contradict the
            // field's contract. Only NODE decl ports carry one.
            declared_type: None,
        })
        .with_optional(!boundary_required)
    }).collect();
    // A loop takes `_should_flow` like any node, on its `LoopIn`: a
    // closure or a `false` there skips it, and everything inside the loop
    // with it. Enrich gives every catalog node this port; a loop's
    // boundaries are built here instead, so it is added here. `LoopOut`
    // never takes one: it gathers whatever reached it.
    in_pt_inputs.push(InputDefinition::from_wire_port(PortDefinition {
        name: weft_core::run::skip::SHOULD_FLOW_PORT.to_string(),
        // Its OWN type variable, never a `T` the group's ports might
        // also use.
        port_type: weft_core::weft_type::WeftType::port_var(weft_core::weft_type::PortSide::Input, weft_core::run::skip::SHOULD_FLOW_PORT),
        required: false,
        description: Some(
            "Whether this loop runs. A `false` value or a closed input skips it, and everything inside it closes in turn."
                .to_string(),
        ),
        synthesized_from_carry: false,
        declared_type: None,
    }).with_optional(true));
    // The same gate read the other way round, on the same boundary: a
    // whole loop that runs when the thing wired here did NOT happen. Both
    // spellings exist on every node, so they exist here too, or a loop
    // would be the one thing in the language that cannot be gated on an
    // absence.
    in_pt_inputs.push(InputDefinition::from_wire_port(PortDefinition {
        name: weft_core::run::skip::SHOULD_NOT_FLOW_PORT.to_string(),
        port_type: weft_core::weft_type::WeftType::port_var(weft_core::weft_type::PortSide::Input, weft_core::run::skip::SHOULD_NOT_FLOW_PORT),
        required: false,
        description: Some(
            "Whether this loop runs, read the other way round. A value here skips it; a CLOSED input (the thing never happened) is what runs it."
                .to_string(),
        ),
        synthesized_from_carry: false,
        declared_type: None,
    }).with_optional(true));
    let mut in_pt_outputs: Vec<PortDefinition> = group.in_ports.iter().map(|p| {
        let ty = if loop_over.contains(&p.name) {
            elem_type(&p.port_type)
        } else {
            p.port_type.clone()
        };
        PortDefinition {
            name: p.name.clone(),
            port_type: ty.clone(),
            // An output: always `true` on the wire.
            required: true,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        }
    }).collect();
    // Implicit `self.index: Number`. If the user declared a
    // port named `index` validate already emitted a reserved-name
    // diagnostic; skip pushing the implicit one rather than producing a
    // structurally duplicate port that downstream port-by-name lookups
    // would silently disambiguate.
    if !in_pt_outputs.iter().any(|p| p.name == "index") {
        in_pt_outputs.push(PortDefinition {
            name: "index".to_string(),
            port_type: weft_core::weft_type::WeftType::primitive(weft_core::weft_type::WeftPrimitive::Number),
            required: true,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        });
    }

    let in_features = NodeFeatures::default();
    // Stash loop config on the boundary node's `config` JSON so the
    // engine reads it without a separate registry. parentId is kept so
    // the existing webview rendering doesn't break.
    let mut in_cfg = serde_json::json!({"parentId": group.id});
    if let Some(lc) = group.loop_config() {
        if let Some(obj) = in_cfg.as_object_mut() {
            for (k, v) in lc {
                obj.insert(k.clone(), v.clone());
            }
            // `parallel` defaults to false (sequential): materialized
            // HERE so the flattened config always carries one explicit
            // value and the runtime never holds its own default. The
            // other knobs default by absence (`maxIters` = no cap,
            // `over`/`carry` = empty).
            obj.entry("parallel")
                .or_insert(serde_json::Value::Bool(false));
        }
    }
    nodes.push(NodeDefinition {
        id: in_pt_id.clone(),
        node_type: weft_core::project::boundary_types::LOOP_IN.to_string(),
        label: Some(loop_boundary_label(&group.id, weft_core::project::GroupBoundaryRole::In)),
        config: in_cfg,
        position: Position { x: 0.0, y: 0.0 },
        inputs: in_pt_inputs,
        outputs: in_pt_outputs,
        features: in_features,
        type_params: group.type_params.clone(),
        place_types: Vec::new(),
        scope: boundary_scope.clone(),
        group_boundary: Some(GroupBoundary { group_id: group.id.clone(), role: GroupBoundaryRole::In }),
        requires_infra: false, per_instance: None, per_instance_paths: Default::default(),
        images: Vec::new(),
        fires_with: Default::default(), baked_outputs: Default::default(), output_shapes: Default::default(), file_declarations: Default::default(), lists: Default::default(),
        published_service: None,
        connection_service: None,
        instance_rules: None,
        recheck: Vec::new(),
        span: None,
        // The loop's header is where a diagnostic about either
        // boundary points: the boundaries are the header's two
        // halves, and their own ids appear nowhere in the source.
        header_span: group.header_span,
        config_spans: group.loop_config_spans.clone(),
        optional_ports: Default::default(),
        // Literals written on the loop's interface ports. Enrich never sees
        // a boundary node, so what it would normally move onto the port is
        // placed here.
        port_literals: group.port_literals.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        port_literal_spans: group.port_literal_spans.clone(),
        port_literal_types: Default::default(),
        metadata_ports: Vec::new(),
        file_refs: Default::default(),
        include_path: None,
        include_contents: None,
        // The node's file covers its own spans (the loop config spans
        // above live in the group's file). Its port-literal spans may
        // each name a DIFFERENT file: an interface-port fill is written
        // in the including file and carries its own `source_file`, which
        // diagnostics take verbatim over the node's.
        source_file: group.source_file.clone(),
    });

    let out_pt_id = weft_core::project::loop_out_id(&group.id);
    let mut out_pt_inputs: Vec<InputDefinition> = group.out_ports.iter().map(|p| {
        let (ty, required) = if loop_carry.contains(&p.name) {
            // Carry-write port: T (engine reads optional/closed at runtime).
            (p.port_type.clone(), false)
        } else {
            // Gather-write port: the element under List[T | Null] is what
            // the body writes per iteration; the engine substitutes null
            // on closure.
            (elem_type(&p.port_type), false)
        };
        InputDefinition::from_wire_port(PortDefinition {
            name: p.name.clone(),
            port_type: ty.clone(),
            required,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        })
        .with_optional(!required)
    }).collect();
    // Implicit `self.done: Boolean`. Skip if the user declared a
    // port named `done` (validate reports the reserved-name collision);
    // a duplicate port would silently shadow at the next port-by-name lookup.
    if !out_pt_inputs.iter().any(|p| p.name == "done") {
        out_pt_inputs.push(InputDefinition::from_wire_port(PortDefinition {
            name: "done".to_string(),
            port_type: weft_core::weft_type::WeftType::primitive(weft_core::weft_type::WeftPrimitive::Boolean),
            required: false,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        }).with_optional(true));
    }
    let out_pt_outputs: Vec<PortDefinition> = group.out_ports.iter().map(|p| PortDefinition {
        name: p.name.clone(),
        port_type: p.port_type.clone(),
        // An output: always `true` on the wire.
        required: true,
        description: None,
        synthesized_from_carry: false,
        declared_type: None,
    }).collect();

    // The OUT boundary carries only the parent pointer. Loop config
    // (parallel, over, carry, maxIters, trimOnMismatch) is authoritative
    // on LoopIn; mirroring it on LoopOut would create two sources of truth
    // for the same fields.
    let out_cfg = serde_json::json!({"parentId": group.id});
    nodes.push(NodeDefinition {
        id: out_pt_id.clone(),
        node_type: weft_core::project::boundary_types::LOOP_OUT.to_string(),
        label: Some(loop_boundary_label(&group.id, weft_core::project::GroupBoundaryRole::Out)),
        config: out_cfg,
        position: Position { x: 0.0, y: 0.0 },
        inputs: out_pt_inputs,
        outputs: out_pt_outputs,
        features: NodeFeatures::default(),
        type_params: group.type_params.clone(),
        place_types: Vec::new(),
        scope: boundary_scope.clone(),
        group_boundary: Some(GroupBoundary { group_id: group.id.clone(), role: GroupBoundaryRole::Out }),
        requires_infra: false, per_instance: None, per_instance_paths: Default::default(),
        images: Vec::new(),
        fires_with: Default::default(), baked_outputs: Default::default(), output_shapes: Default::default(), file_declarations: Default::default(), lists: Default::default(),
        published_service: None,
        connection_service: None,
        instance_rules: None,
        recheck: Vec::new(),
        span: None,
        header_span: group.header_span,
        config_spans: Default::default(),
        optional_ports: Default::default(),
        port_literals: Default::default(),
        port_literal_spans: Default::default(),
        port_literal_types: Default::default(),
        metadata_ports: Vec::new(),
        file_refs: Default::default(),
        include_path: None,
        include_contents: None,
        source_file: group.source_file.clone(),
    });
}

fn parsed_to_node_def(pn: &ParsedNode) -> NodeDefinition {
    let mut config = serde_json::Value::Object(pn.config.clone());
    if let Some(pid) = &pn.parent_id {
        config.as_object_mut().unwrap().insert("parentId".to_string(), serde_json::Value::String(pid.clone()));
    }
    let inputs = pn.in_ports.iter().map(|p| {
        InputDefinition::from_wire_port(PortDefinition {
            name: p.name.clone(),
            port_type: p.port_type.clone(),
            required: p.required,
            description: None,
            synthesized_from_carry: false,
            // These ARE the node header's own declarations: the editor
            // round-trips the header from this, never from the rendered
            // type (which inference may later instantiate). The spelling
            // is the source's verbatim annotation, never a re-print of
            // the parsed type (see `ParsedPort::type_text`).
            declared_type: p.type_text.clone(),
        })
        // The header's `?`: runs without it even when its wire closed.
        .with_optional(!p.required)
        // An include's opaque node stands for the file's group, whose
        // ports pass through.
        .with_passes_through(pn.include_path.is_some())
    }).collect();
    let outputs = pn.out_ports.iter().map(|p| PortDefinition {
        name: p.name.clone(),
        port_type: p.port_type.clone(),
        required: p.required,
        description: None,
        synthesized_from_carry: false,
        declared_type: p.type_text.clone(),
    }).collect();
    let features = NodeFeatures {
        one_of_required: pn.one_of_required.clone(),
        ..NodeFeatures::default()
    };
    let scope = match &pn.parent_id {
        Some(pid) => build_scope_chain(pid),
        None => vec![],
    };
    NodeDefinition {
        id: pn.id.clone(),
        node_type: pn.node_type.clone(),
        label: pn.label.clone(),
        config,
        position: Position { x: 0.0, y: 0.0 },
        inputs,
        outputs,
        features,
        type_params: pn.type_params.clone(),
        place_types: Vec::new(),
        scope,
        group_boundary: None,
        requires_infra: false,
        // The mark only; enrich checks the node may carry it and the
        // propagation adds every node that reads from one.
        per_instance: pn.per_instance.then_some(weft_core::instance::PerInstance::Marked),
        per_instance_paths: Default::default(),
        images: Vec::new(),
        fires_with: Default::default(), baked_outputs: Default::default(), output_shapes: Default::default(), file_declarations: Default::default(), lists: Default::default(),
        published_service: None,
        connection_service: None,
        instance_rules: None,
        recheck: Vec::new(),
        span: pn.span,
        header_span: pn.header_span,
        config_spans: pn.config_spans.clone(),
        optional_ports: pn.optional_ports.clone(),
        // Populated by the enrich normalization once the full port list
        // is known; the parser leaves every body value in `config`.
        port_literals: Default::default(),
        port_literal_spans: Default::default(),
        port_literal_types: Default::default(),
        // An include's opaque node carries its file's; every other node
        // gets its type's from the catalog at enrich.
        metadata_ports: pn.metadata_ports.clone(),
        file_refs: Default::default(),
        include_path: pn.include_path.clone(),
        include_contents: pn.include_contents.clone(),
        source_file: pn.source_file.clone(),
    }
}

// ─── Inline Expressions ─────────────────────────────────────────────────────
//
// Inline syntax lets the user declare a short-lived child node directly in
// the position where its output would otherwise be wired:
//
//     target.port = Template { template: "hi" }.text
//
//     my_llm = LlmInference {
//       prompt: Template { template: "{{x}}" x: other.value }.text
//     }
//
// The parser recognizes the inline form natively during its main pass and
// emits a ParsedNode (the anon child) plus a ParsedConnection (the edge
// from anon.output to parent.field) into the current scope's InlineScope
// accumulator.
//
// Rules:
//   - Inline expressions are only allowed on the RHS of an edge assignment,
//     or as a config-field value inside a node declaration.
//   - The trailing `.portName` is mandatory.
//   - No post-config outputs: writing `Type { ... } -> (out: X).out` inline
//     is rejected. Declare the node with a name if you need post-config outs.
//   - Anon IDs: `{parent_id}__{field_or_port_name}`. Uniqueness is enforced
//     at the scope merge point (state.nodes / group.nodes).
//   - Nested inlines work naturally via recursion: the inline's body is a
//     config block parsed by the same config-body lowering that handles the
//     outer config, so a nested inline in a nested config field is picked
//     up in the same pass.



/// The first `node.port` reference written bare (outside any string)
/// inside a bracketed literal, or `None` when there is none. What
/// makes `[self.a, x.b]` a wire-in-a-list mistake rather than a JSON
/// typo, so the refusal can name the rule the author needs.
///
/// A candidate is only a word that STARTS a value (after `[`, `{`,
/// `,`, `:` or space), and it is a wire only if `parse_dotted` says so,
/// which is the compiler's one definition of a wire (`a.b`, or `a.b.c`
/// reading a key off the value). Both matter: without the first,
/// `[logs/app.log]` reports `app.log` and sends the author to declare a
/// port when the fix is a pair of quotes; without the second, `[1.5.2]`
/// is called a wire though nothing else in the compiler would read it
/// as one.
fn first_wire_in_literal(raw: &str) -> Option<String> {
    let mut in_string = false;
    let mut escaped = false;
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;
    // What may precede a value: nothing (the literal's own opener is
    // always first), a separator, or space.
    let mut value_may_start = true;
    while i < chars.len() {
        let c = chars[i];
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if c == '"' {
            in_string = true;
            value_may_start = false;
            i += 1;
            continue;
        }
        if value_may_start && (c.is_ascii_alphabetic() || c == '_') {
            let start = i;
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
            {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            if !matches!(word.as_str(), "true" | "false" | "null")
                && parse_dotted(&word).is_some()
            {
                return Some(word);
            }
            value_may_start = false;
            continue;
        }
        value_may_start = matches!(c, '[' | '{' | ',' | ':') || c.is_whitespace();
        i += 1;
    }
    None
}
