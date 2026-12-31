//! The rules about what a node returns and when it runs, on real
//! programs against the stdlib: bounded type parameters (on a node's
//! metadata, a group's header and an inline node), a dict keyed by text
//! only, open records, narrowable outputs, placeholders held to inputs,
//! a route's added ports read as its captures, the gate a node with only
//! optional inputs needs, and the words `file` and `asset` as plain
//! values.

use weft_catalog::FsCatalog;
use weft_compiler::enrich::enrich_collecting;
use weft_compiler::enrich::EnrichPolicy;
use weft_compiler::validate::validate;
use weft_compiler::weft_compiler::IncludeMode;
use crate::rig::{compile_with_mode, stdlib};
use weft_compiler::{CompileFs, Diagnostic};
use weft_core::weft_type::WeftType;

/// Compile, enrich and validate `source` read from `fs`: every message
/// any stage produced, with the project.
fn check_in(source: &str, fs: CompileFs) -> (weft_core::ProjectDefinition, Vec<String>, Vec<Diagnostic>) {
    check_with(stdlib(), source, fs)
}

/// [`check_in`] against `catalog`.
fn check_with(catalog: &FsCatalog, source: &str, fs: CompileFs) -> (weft_core::ProjectDefinition, Vec<String>, Vec<Diagnostic>) {
    let mut project = match compile_with_mode(source, uuid::Uuid::new_v4(), fs, IncludeMode::Full, None) {
        Ok(project) => project,
        Err(errors) => panic!("compile failed: {errors:?}"),
    };
    let enrich_errors = catalog
        .type_registry()
        .scoped(|| enrich_collecting(&mut project, catalog, EnrichPolicy::Strict))
        .into_iter()
        .map(|e| e.message)
        .collect();
    let diagnostics = validate(&project, catalog);
    (project, enrich_errors, diagnostics)
}

fn check(source: &str) -> (weft_core::ProjectDefinition, Vec<String>, Vec<Diagnostic>) {
    check_in(source, CompileFs::none())
}

/// The error codes validate reported.
fn codes(diagnostics: &[Diagnostic]) -> Vec<&str> {
    diagnostics.iter().filter(|d| d.severity == weft_compiler::Severity::Error).filter_map(|d| d.code.as_deref()).collect()
}

fn message_of<'a>(diagnostics: &'a [Diagnostic], code: &str) -> &'a str {
    diagnostics
        .iter()
        .find(|d| d.code.as_deref() == Some(code))
        .map(|d| d.message.as_str())
        .unwrap_or_else(|| panic!("no {code} in {diagnostics:?}"))
}

fn output_type(project: &weft_core::ProjectDefinition, node: &str, port: &str) -> WeftType {
    let node = project.nodes.iter().find(|n| n.id == node).unwrap_or_else(|| panic!("node {node}"));
    node.outputs.iter().find(|p| p.name == port).unwrap_or_else(|| panic!("port {port}")).port_type.clone()
}

/// The type of a group's out port, as enrich resolved it.
fn group_out(project: &weft_core::ProjectDefinition, group: &str, port: &str) -> WeftType {
    let group = project.groups.iter().find(|g| g.id == group).unwrap_or_else(|| panic!("group {group}"));
    group.out_ports.iter().find(|p| p.name == port).unwrap_or_else(|| panic!("port {port}")).port_type.clone()
}

fn ty(text: &str) -> WeftType {
    WeftType::try_parse(text).unwrap_or_else(|why| panic!("`{text}`: {why}"))
}

// ── Bounded type parameters ────────────────────────────────────────────

/// `KeepFile` is `T: File` in and out: a Video kept is a Video, and a
/// String is refused naming the bound.
#[test]
fn a_bounded_node_keeps_the_kind_it_was_given_and_refuses_what_its_bound_does_not_take() {
    let (project, enrich_errors, d) = check(
        r#"
src = ExecPython() -> (clip: Video) { code: "return {}" }
keep = KeepFile
keep.file = src.clip
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"type-bound"), "{d:?}");
    assert_eq!(output_type(&project, "keep", "file"), ty("Video"));

    let (_, _, d) = check(
        r#"
src = ExecPython() -> (name: String) { code: "return {}" }
keep = KeepFile
keep.file = src.name
"#,
    );
    let message = message_of(&d, "type-bound");
    assert!(message.contains("`T` has to fit in File") && message.contains("String"), "{message}");
}

/// A constant pins a variable the way a wire does: a picture written as
/// an `@asset` makes `T` an Image.
#[test]
fn a_written_constant_pins_a_type_variable() {
    let (project, enrich_errors, d) = check(
        r#"
keep = KeepFile { file: @asset("cat.png", Image) }
show = Debug
show.data = keep.file
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"unresolved-typevar"), "{d:?}");
    assert_eq!(output_type(&project, "keep", "file"), ty("Image"));
}

/// An included file's type variables are worked out per place it is
/// included: one site feeds an Image, another a Video, and each keeps
/// its type. The file's nodes stay one copy each and carry the types of
/// every place.
#[test]
fn an_included_files_type_variables_resolve_per_place() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
    std::fs::write(
        dir.path().join("lib/pass.weft"),
        "Group[T: Media](file: T) -> (out: T) {\n  keep = KeepFile\n  keep.file = self.file\n  self.out = keep.file\n}\n",
    )
    .expect("write");
    let source = r#"
pic = ExecPython() -> (a: Image, b: Video) { code: "return {}" }
img = @include("lib/pass.weft")
img.file = pic.a
vid = @include("lib/pass.weft")
vid.file = pic.b
still = ExecPython(x: Image) { code: "return {}" }
still.x = img.out
clip = ExecPython(x: Video) { code: "return {}" }
clip.x = vid.out
"#;
    let (project, enrich_errors, d) = check_in(source, CompileFs::disk(dir.path()));
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(codes(&d).is_empty(), "{d:?}");
    let keep = project.nodes.iter().find(|n| n.node_type == "KeepFile").expect("one shared KeepFile");
    assert_eq!(keep.place_types.len(), 2, "{:?}", keep.place_types);
    let at = |site: &str| keep.types_at(&[site]).output("file").cloned();
    let site_of = |name: &str| {
        project.groups.iter().find(|g| g.id.ends_with(name) && matches!(g.kind, weft_core::project::GroupKind::Call { .. })).map(|g| g.id.clone()).expect("site")
    };
    assert_eq!(at(&site_of("img")), Some(ty("Image")));
    assert_eq!(at(&site_of("vid")), Some(ty("Video")));

    // A place still holds its own bound.
    let blob = source.replace("b: Video", "b: Blob").replace("clip = ExecPython(x: Video)", "clip = ExecPython(x: Blob)");
    let (_, _, d) = check_in(&blob, CompileFs::disk(dir.path()));
    assert!(message_of(&d, "type-bound").contains("Blob"), "{d:?}");
}

/// A field each instance fills is one value for every place its node runs,
/// so a field whose type differs between places is refused.
#[test]
fn an_instance_filled_field_takes_one_type_at_every_place() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
    std::fs::write(
        dir.path().join("lib/pick.weft"),
        "Group(v: T) -> (o: T) {\n  p = ExecPython(k: T, v: T) -> (o: T) { code: \"return {}\", k: @instance_filled }\n  p.v = self.v\n  self.o = p.o\n}\n",
    )
    .expect("write");
    let source = r#"
pic = ExecPython() -> (a: Image, b: Video) { code: "return {}" }
img = @include("lib/pick.weft")
img.v = pic.a
vid = @include("lib/pick.weft")
vid.v = pic.b
still = ExecPython(x: Image) { code: "return {}" }
still.x = img.o
clip = ExecPython(x: Video) { code: "return {}" }
clip.x = vid.o
"#;
    let (_, _, d) = check_in(source, CompileFs::disk(dir.path()));
    assert!(message_of(&d, "instance-filled-place-types").contains("Image"), "{d:?}");
}

/// A file included inside an included file is a place under each outer
/// place: `img.inner` and `vid.inner` resolve apart.
#[test]
fn a_nested_include_is_its_own_place_under_each_outer_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
    std::fs::write(
        dir.path().join("lib/inner.weft"),
        "Group[T: Media](file: T) -> (out: T) {\n  self.out = self.file\n}\n",
    )
    .expect("write");
    std::fs::write(
        dir.path().join("lib/outer.weft"),
        "Group[T: Media](file: T) -> (out: T) {\n  inner = @include(\"inner.weft\")\n  inner.file = self.file\n  self.out = inner.out\n}\n",
    )
    .expect("write");
    let source = r#"
pic = ExecPython() -> (a: Image, b: Video) { code: "return {}" }
img = @include("lib/outer.weft")
img.file = pic.a
vid = @include("lib/outer.weft")
vid.file = pic.b
still = ExecPython(x: Image) { code: "return {}" }
still.x = img.out
clip = ExecPython(x: Video) { code: "return {}" }
clip.x = vid.out
"#;
    let (project, enrich_errors, d) = check_in(source, CompileFs::disk(dir.path()));
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(codes(&d).is_empty(), "{d:?}");
    // The inner file's own group is one group with a port type per place,
    // the way a node inside it would be.
    let inner = project.groups.iter()
        .find(|g| matches!(g.kind, weft_core::project::GroupKind::Body) && g.id.contains("inner"))
        .expect("the inner file's body");
    let outs: std::collections::BTreeSet<String> = inner.place_types.iter().map(|place| place.outputs["out"].to_string()).collect();
    assert_eq!(outs, ["Image".to_string(), "Video".to_string()].into(), "{:?}", inner.place_types);
    for place in &inner.place_types {
        assert_eq!(place.place.len(), 2, "under the outer site, then the inner one: {:?}", place.place);
    }
}

/// A wire out of one call of an included file into a group port nobody
/// reads is typed at that call alone: the other call, typed apart, is
/// never held to it.
#[test]
fn a_wire_to_an_unread_group_port_is_typed_at_its_own_call_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
    std::fs::write(
        dir.path().join("lib/f.weft"),
        "Group(x: T) -> (r: T) {\n  n = ExecPython(v: T) -> (r: T) { code: \"return {}\" }\n  n.v = self.x\n  self.r = n.r\n}\n",
    )
    .expect("write");
    let source = r#"
a = ExecPython() -> (s: String, k: Number) { code: "return {}" }
one = @include("lib/f.weft")
one.x = a.s
two = @include("lib/f.weft")
two.x = a.k
show = Debug
show.data = two.r
g = Group(y: String) -> (o: String) {
  self.o = self.y
}
g.y = one.r
"#;
    let (_, enrich_errors, d) = check_in(source, CompileFs::disk(dir.path()));
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"type-mismatch"), "{d:?}");
}

/// An included file's node fed by the file's port is decided only when
/// every site that includes it decides: one gated site says nothing
/// about another.
#[test]
fn the_gate_rule_asks_every_site_of_an_included_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
    std::fs::write(
        dir.path().join("lib/step.weft"),
        "Group(x: String) -> (r: String) {\n  n = ExecPython(v?: String) -> (r: String) { code: \"return {}\" }\n  n.v = self.x\n  self.r = n.r\n}\n",
    )
    .expect("write");
    let both = r#"
c = ExecPython() -> (ok: String) { code: "return {}" }
one = @include("lib/step.weft")
one.x = c.ok
one._should_flow = c.ok
two = @include("lib/step.weft")
two.x = c.ok
two._should_flow = c.ok
"#;
    let (_, _, d) = check_in(both, CompileFs::disk(dir.path()));
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");
    let one_gated = both.replace("two._should_flow = c.ok\n", "");
    let (_, _, d) = check_in(&one_gated, CompileFs::disk(dir.path()));
    assert!(codes(&d).contains(&"run-undecided"), "{d:?}");
}

/// A List's items share one `T`, so an Image and a Video wired in with no
/// type written on them need the list's type declared: `List[Media]` pins
/// `T` to Media and both fit.
#[test]
fn a_list_mixes_kinds_when_its_type_is_declared() {
    let mixed = r#"
src = ExecPython() -> (a: Image, b: Video) { code: "return {}" }
both = List -> (list: List[Media])
both.first = src.a
both.second = src.b
show = Debug
show.data = both.list
"#;
    let (project, enrich_errors, d) = check(mixed);
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(codes(&d).is_empty(), "{d:?}");
    assert_eq!(output_type(&project, "both", "list"), ty("List[Media]"));

    let undeclared = mixed.replace(" -> (list: List[Media])", "");
    let (_, _, d) = check(&undeclared);
    assert!(codes(&d).contains(&"type-mismatch"), "one T cannot be an Image and a Video: {d:?}");
}

/// An empty constant says nothing about its items: `[]` leaves `T` for
/// the wire to pin.
#[test]
fn an_empty_constant_pins_nothing() {
    let (project, enrich_errors, d) = check(
        r#"
src = ExecPython() -> (xs: List[Number]) { code: "return {}" }
g = Group(a: List[T], b: List[T]) -> (out: List[T]) {
  self.out = self.b
}
g.a = []
g.b = src.xs
show = Debug
show.data = g.out
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"type-mismatch"), "{d:?}");
    assert_eq!(group_out(&project, "g", "out"), ty("List[Number]"));
}

/// A group's header is one: `T` pinned on the way in is the `T` that
/// comes out, and the bound is reported once.
#[test]
fn a_group_type_parameter_is_one_variable_across_its_ports() {
    let (project, enrich_errors, d) = check(
        r#"
src = ExecPython() -> (clip: Video) { code: "return {}" }
g = Group[T: Media](file: T) -> (out: T) {
  self.out = self.file
}
g.file = src.clip
show = Debug
show.data = g.out
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(codes(&d).is_empty(), "{d:?}");
    assert_eq!(group_out(&project, "g", "out"), ty("Video"));

    let (_, _, d) = check(
        r#"
src = ExecPython() -> (doc: Blob) { code: "return {}" }
g = Group[T: Media](file: T) -> (out: T) {
  self.out = self.file
}
g.file = src.doc
"#,
    );
    assert_eq!(codes(&d).iter().filter(|c| **c == "type-bound").count(), 1, "{d:?}");

    // One variable: a String in and a Number out of the same `T` cannot
    // both hold.
    let (_, _, d) = check(
        r#"
src = ExecPython() -> (name: String) { code: "return {}" }
g = Group(a: T) -> (b: T) {
  n = ExecPython() -> (n: Number) { code: "return {}" }
  self.b = n.n
}
g.a = src.name
"#,
    );
    assert!(codes(&d).contains(&"type-mismatch"), "{d:?}");
}

/// The same bound written on an inline node checks its own ports.
#[test]
fn an_inline_node_takes_type_parameters() {
    let (_, enrich_errors, d) = check(
        r#"
src = ExecPython() -> (name: String) { code: "return {}" }
p = ExecPython[T: Media](f: T) -> (g: T) { code: "return {}" }
p.f = src.name
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(message_of(&d, "type-bound").contains("Media"), "{d:?}");
}

/// A parameter list that cannot be meant is refused where it is written.
#[test]
fn a_bad_type_parameter_list_is_refused_where_written() {
    let refused = |source: &str, needle: &str| {
        let errors = match compile_with_mode(source, uuid::Uuid::new_v4(), CompileFs::none(), IncludeMode::Full, None) {
            Ok(_) => panic!("`{source}` compiled"),
            Err(errors) => errors,
        };
        assert!(
            errors.iter().any(|e| e.message.contains(needle)),
            "`{source}`: expected {needle:?} in {errors:?}"
        );
    };
    refused("g = Group[X: Media](a: X) -> (b: X) {\n  self.b = self.a\n}\n", "not a type variable");
    refused("g = Group[T: Media](a: String) -> (b: String) {\n  self.b = self.a\n}\n", "no port uses it");
    refused(
        "g = Group[T1: List[T2], T2: List[T1]](a: T1, b: T2) -> (c: T1) {\n  self.c = self.a\n}\n",
        "T1 -> T2 -> T1",
    );
    refused("g = Group[T](a: T) -> (b: T) {\n  self.b = self.a\n}\n", "has no bound");

    // On a catalog node the parameter may bound the node's own variable.
    let (_, enrich_errors, _) = check("keep = KeepFile[T: Image] { file: @asset(\"cat.png\", Image) }\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    let (_, enrich_errors, _) = check("keep = KeepFile[T2: Image] { file: @asset(\"cat.png\", Image) }\n");
    assert!(enrich_errors.iter().any(|e| e.contains("no port uses it")), "{enrich_errors:?}");
}

// ── Dicts and records ──────────────────────────────────────────────────

#[test]
fn a_dict_keyed_by_anything_but_text_is_refused_naming_the_shape_that_works() {
    let errors = compile_with_mode(
        "p = ExecPython(d: Dict[Number, String]) { code: \"return {}\" }\n",
        uuid::Uuid::new_v4(),
        CompileFs::none(),
        IncludeMode::Full,
        None,
    )
    .expect_err("a number-keyed dict is no type");
    assert!(
        errors.iter().any(|e| e.message.contains("keys are always text") && e.message.contains("List[{key: Number")),
        "{errors:?}"
    );
}

#[test]
fn an_open_record_in_a_header_flows_into_a_closed_one_only_when_it_declares_less() {
    let (_, _, d) = check(
        r#"
src = ExecPython() -> (signup: { email: String, utm: String }) { code: "return {}" }
use = ExecPython(signup: { email: String, .. }) { code: "return {}" }
use.signup = src.signup
"#,
    );
    assert!(!codes(&d).contains(&"type-mismatch"), "an open target takes the extra field: {d:?}");
    let (_, _, d) = check(
        r#"
src = ExecPython() -> (signup: { email: String, utm: String }) { code: "return {}" }
use = ExecPython(signup: { email: String }) { code: "return {}" }
use.signup = src.signup
"#,
    );
    assert!(codes(&d).contains(&"type-mismatch"), "a closed target refuses it: {d:?}");
}

// ── Narrowable outputs ─────────────────────────────────────────────────

/// A route's `body` takes any type that fits in its bound; a fixed
/// output takes only its own type.
#[test]
fn a_narrowable_output_takes_a_fitting_type_and_a_fixed_one_only_its_own() {
    let (project, enrich_errors, _) = check(
        "r = Route -> (body: { email: String, .. }) { path: \"signup\", method: \"POST\", auth: \"none\" }\n",
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert_eq!(output_type(&project, "r", "body"), ty("{ email: String, .. }"));

    let (_, enrich_errors, _) = check("r = Route -> (body: Access) { path: \"signup\", auth: \"none\" }\n");
    assert!(enrich_errors.iter().any(|e| e.contains("widest type")), "{enrich_errors:?}");

    let (_, enrich_errors, _) = check("r = Route -> (path: Number) { path: \"signup\", auth: \"none\" }\n");
    assert!(enrich_errors.iter().any(|e| e.contains("always gives it String")), "{enrich_errors:?}");
}

/// The loop `docs/src/running/files.md` shows for reading a stored text a
/// part at a time builds.
#[test]
fn a_big_file_is_read_a_part_at_a_time_in_a_loop() {
    let (_, enrich_errors, diagnostics) = check(
        r#"
web = FirecrawlAccess
page = FetchPage -> (markdown: File) { url: "https://example.com/long" }
page.account = web.access
parts = Loop(file: File, at: Number) -> (at: Number, sizes: List[Number | Null]) {
  carry: ["at"]
  part = FileToText
  part.file = self.file
  part.startByte = self.at
  count = ExecPython(text: String) -> (size: Number) { code: "return {'size': len(text)}" }
  count.text = part.text
  last = Not
  last.value = part.hasMore
  self.sizes = count.size
  self.at = part.nextByte
  self.done = last.value
}
parts.file = page.markdown
parts.at = 0
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(codes(&diagnostics).is_empty(), "{diagnostics:?}");
}

/// An output declared `File` whose own type can be stored: the port is a
/// `File`, and the node carries what it sends, typed, for weft to store.
/// One no file can stand for is refused, saying what is stored.
#[test]
fn an_output_declared_file_is_stored_whole() {
    use weft_core::storage::fit::OutputShape;
    let shapes = |project: &weft_core::ProjectDefinition, id: &str| {
        project.nodes.iter().find(|n| n.id == id).expect("the node").output_shapes.clone()
    };
    let (project, enrich_errors, _) = check(
        r#"
t = Text -> (value: File) { value: "hi" }
py = ExecPython() -> (rows: File, plain: String) { code: "return {}" }
r = Route -> (body: File) { path: "up", method: "POST", dataType: "bytes", auth: "none" }
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert_eq!(output_type(&project, "t", "value"), WeftType::file());
    assert_eq!(shapes(&project, "t"), [("value".to_string(), OutputShape::StoredWhole(ty("String")))].into());
    assert_eq!(output_type(&project, "py", "rows"), WeftType::file());
    assert_eq!(shapes(&project, "py"), [("rows".to_string(), OutputShape::StoredWhole(WeftType::added_file_output()))].into());
    // The route's own type takes a file, so its `File` is the caller's and
    // weft stores nothing: what is left is what its author says of cutting.
    assert_eq!(shapes(&project, "r"), [("body".to_string(), OutputShape::Never)].into());

    // An output its node lets the program narrow is stored too, when a
    // file is none of the types it may be narrowed to.
    let (project, enrich_errors, _) = check("h = HttpRequest -> (body: File) { url: \"https://example.com\" }\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(matches!(shapes(&project, "h").get("body"), Some(OutputShape::StoredWhole(_))), "{:?}", shapes(&project, "h"));

    // A live handle, and a value that always fits a wire.
    for refused in ["n = Range -> (values: File) { to: 3 }\n", "h = HttpRequest -> (status: File) { url: \"https://example.com\" }\n"] {
        let (project, enrich_errors, _) = check(refused);
        assert!(enrich_errors.iter().any(|e| e.contains("Weft stores a text, a list, a dict or a record")), "{enrich_errors:?}");
        assert!(project.nodes[0].output_shapes.is_empty() || !project.nodes[0].output_shapes.values().any(|s| matches!(s, OutputShape::StoredWhole(_))));
    }
}

/// What an output declared `File` sends is known only once the wires tell
/// it: the type weft holds the node to is the one they told, and one that
/// turns out to hold a secret is refused like one typed so.
#[test]
fn an_output_stored_whole_is_typed_by_what_is_wired() {
    use weft_core::storage::fit::OutputShape;
    // The item's type told by the wire alone, and by the header.
    for declared in ["", "(a: ITEM)"] {
        let listed = |item: &str| {
            check(&format!(
                "src = ExecPython() -> (it: {item}) {{ code: \"return {{}}\" }}\nl = List{} -> (list: File)\nl.a = src.it\n",
                declared.replace("ITEM", item)
            ))
        };
        let (project, enrich_errors, _) = listed("String");
        assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
        let list = project.nodes.iter().find(|n| n.id == "l").expect("the node");
        assert_eq!(output_type(&project, "l", "list"), WeftType::file());
        assert_eq!(list.output_shapes.get("list"), Some(&OutputShape::StoredWhole(ty("List[String]"))));

        let (_, enrich_errors, _) = listed("Secret[String]");
        assert!(enrich_errors.iter().any(|e| e.contains("declared `File`") && e.contains("secret or a live handle")), "{enrich_errors:?}");
    }
}

/// The types written on added inputs name the node's outputs: their union,
/// one type when they agree. A type declared on the output stands instead.
#[test]
fn added_inputs_type_the_output() {
    for (source, port, expected) in [
        ("l = List(a: String, b: String) { a: \"x\", b: \"y\" }\n", "list", "List[String]"),
        ("l = List(a: String, b: Number) { a: \"x\", b: 1 }\n", "list", "List[String | Number]"),
        ("l = List(a: String, b: Number) -> (list: List[Json]) { a: \"x\", b: 1 }\n", "list", "List[Json]"),
        ("l = List(a: String) { a: \"x\" }\n", "list", "List[String]"),
        ("l = List(a: Image, b: Video, c: Image)\n", "list", "List[Image | Video]"),
        ("l = List(a: Image, b: Video | Null, c?: Audio)\n", "list", "List[Image | Video | Null | Audio]"),
        ("l = List(a: Image, b: Video) -> (list: List[Media])\n", "list", "List[Media]"),
        ("l = List(a: Access[slack], b: Access[openai])\n", "list", "List[Access[slack] | Access[openai]]"),
        ("l = FirstInOrder(a: Image, b: Video)\n", "value", "Image | Video"),
        ("l = FirstInOrder(a: Image, b: Video) -> (value: Media)\n", "value", "Media"),
    ] {
        let (project, enrich_errors, _) = check(source);
        assert!(enrich_errors.is_empty(), "{source}: {enrich_errors:?}");
        assert_eq!(output_type(&project, "l", port), ty(expected), "{source}");
    }
    // A named type on the output, and one naming no `T` that still holds
    // what the inputs make.
    let (_, enrich_errors, _) = check("type Pics = List[Image]\nl = List(a: Image) -> (list: Pics)\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    let (_, enrich_errors, _) = check("l = List(a: Image) -> (list: List[Image] | List[Video])\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
}

/// What reads the output is held to what the written types make it, in a
/// group and in a loop too, whichever line comes first.
#[test]
fn a_reader_is_held_to_what_the_added_inputs_make() {
    let src = "src = ExecPython() -> (img: Image, vid: Video) { code: \"return {}\" }\n";
    for (node, output, one, both) in [
        ("List", "list", "List[Image]", "List[Media]"),
        ("FirstInOrder", "value", "Image", "Media"),
    ] {
        let reading = |takes: &str, reader_first: bool| {
            let fed = format!("l = {node}(a: Image, b: Video)\nl.a = src.img\nl.b = src.vid\n");
            let read = format!("use = ExecPython(x: {takes}) {{ code: \"return {{}}\" }}\nuse.x = l.{output}\n");
            check(&if reader_first { format!("{src}{read}{fed}") } else { format!("{src}{fed}{read}") })
        };
        for reader_first in [false, true] {
            let (_, enrich_errors, d) = reading(one, reader_first);
            assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
            let message = message_of(&d, "type-mismatch");
            assert!(message.contains("Image | Video"), "{message}");
            let (_, enrich_errors, d) = reading(both, reader_first);
            assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
            assert!(!codes(&d).contains(&"type-mismatch"), "{d:?}");
        }
    }
    let (_, _, d) = check(
        "l = List(a: String, b: Number) { a: \"x\", b: 1 }\nuse = ExecPython(x: List[String]) { code: \"return {}\" }\nuse.x = l.list\n",
    );
    assert!(message_of(&d, "type-mismatch").contains("List[String | Number]"), "{d:?}");

    let (_, _, d) = check(&format!(
        "{src}g = Group(a: Image, b: Video) -> (all: List[Image]) {{\n  l = List(a: Image, b: Video)\n  l.a = self.a\n  l.b = self.b\n  self.all = l.list\n}}\ng.a = src.img\ng.b = src.vid\n"
    ));
    assert!(message_of(&d, "type-mismatch").contains("Image | Video"), "{d:?}");
    let (_, _, d) = check(
        "many = Loop(ns: List[Number]) -> (rows: List[List[Number] | Null]) {\n  over: [\"ns\"]\n  l = List(n: Number, s: String) { s: \"x\" }\n  l.n = self.ns\n  self.rows = l.list\n}\nmany.ns = [1, 2]\n",
    );
    assert!(message_of(&d, "type-mismatch").contains("Number | String"), "{d:?}");
}

/// An added input that does not fit what the node's output is declared as
/// is refused, naming the input, both types and an output that would hold
/// them all, and that output builds.
#[test]
fn an_added_input_fits_the_declared_output() {
    for (source, says) in [
        ("l = List(a: Image, b: Video) -> (list: List[Image])\n", ["input 'b' is Video", "'list' is declared List[Image]", "`-> (list: List[Image | Video])`"]),
        ("l = List(a: Video) -> (list: List[Image])\n", ["input 'a' is Video", "'list' is declared List[Image]", "`-> (list: List[Video])`"]),
        ("l = List(a: String, b: Number) -> (list: List[String])\n", ["input 'b' is Number", "'list' is declared List[String]", "`-> (list: List[String | Number])`"]),
        ("l = FirstInOrder(a: Image, b: Video) -> (value: Image)\n", ["input 'b' is Video", "'value' is declared Image", "`-> (value: Image | Video)`"]),
        ("l = FirstInOrder(a: String) -> (value: File)\n", ["input 'a' is String", "'value' is declared File", "`-> (value: String)`"]),
        // Null is a value like any other, on an optional input too.
        ("l = List(a?: String | Null) -> (list: List[String])\n", ["input 'a' is String | Null", "'list' is declared List[String]", "`-> (list: List[String | Null])`"]),
        // A sealed value never passes for the plain one.
        ("l = List(a: Secret[String]) -> (list: List[String])\n", ["input 'a' is Secret[String]", "'list' is declared List[String]", "`-> (list: List[Secret[String]])`"]),
        ("l = List(a: { t: Secret[String] }) -> (list: List[JsonDict])\n", ["input 'a' is", "'list' is declared List[JsonDict]", "Secret[String]"]),
        ("l = List(a: Access) -> (list: List[Access[slack]])\n", ["input 'a' is Access", "'list' is declared List[Access[slack]]", "`-> (list: List[Access])`"]),
        // An output declared as something that names no `T`.
        ("l = List(a: Image, b: Video) -> (list: List[Image] | List[Video])\n", ["output 'list' is declared", "make it List[Image | Video]", "`-> (list: List[Image | Video])`"]),
    ] {
        let (_, enrich_errors, _) = check(source);
        assert_eq!(enrich_errors.len(), 1, "{source}: {enrich_errors:?}");
        for part in says {
            assert!(enrich_errors[0].contains(part), "{source}: no `{part}` in {enrich_errors:?}");
        }
    }
    // The other way out for an input with a written type is to write another.
    let (_, enrich_errors, _) = check("l = List(a: Image, b: Video) -> (list: List[Image])\n");
    assert!(enrich_errors[0].contains("or write `b: Image`"), "{enrich_errors:?}");
    let (_, enrich_errors, _) = check("l = List(a: Image, b: Video) -> (list: List[Image | Video])\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
}

/// A stream is no whole value, and a node that takes one plain type on its
/// added inputs is held to it the same way.
#[test]
fn an_added_input_is_a_type_the_node_takes() {
    let (_, enrich_errors, _) = check("l = List(a: Generator[Number])\n");
    assert!(enrich_errors.iter().any(|e| e.contains("input 'a'") && e.contains("a stream")), "{enrich_errors:?}");
    // Said once: the output is not left open over it.
    let (_, enrich_errors, d) = check("l = List(a: Generator[Number])\nshow = Debug\nshow.data = l.list\n");
    assert_eq!(enrich_errors.len(), 1, "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"unresolved-typevar"), "{d:?}");
    let (_, enrich_errors, _) = check("t = TagRun(n: Number)\n");
    assert!(enrich_errors.iter().any(|e| e.contains("input 'n' is Number") && e.contains("declare it `n: String`")), "{enrich_errors:?}");
    let (_, enrich_errors, _) = check("t = TagRun(n: String)\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
}

/// A constant on an input the header names with no type is judged as a
/// value of what the node's inputs are, and cast to it like any constant,
/// never held to the shape its JSON happens to have.
#[test]
fn a_constant_on_an_untyped_added_input_is_judged_by_its_value() {
    let rec = "type Rec = { role: String, note?: String }\n";
    for (source, port, expected) in [
        ("l = List(a) -> (list: List[{ role: String }]) { a: { \"role\": \"x\" } }\n", "list", "List[{ role: String }]"),
        ("l = List(a) -> (list: List[Rec]) { a: { \"role\": \"x\" } }\n", "list", "List[Rec]"),
        ("l = List(a: Rec, b) { a: { \"role\": \"x\" }, b: { \"role\": \"y\" } }\n", "list", "List[Rec]"),
        ("l = List(a: Rec) { a: { \"role\": \"x\" }, b: { \"role\": \"y\" } }\n", "list", "List[Rec]"),
        ("l = FirstInOrder(a) -> (value: Rec) { a: { \"role\": \"x\" } }\n", "value", "Rec"),
        ("l = FirstInOrder(a: Rec, b) { b: { \"role\": \"y\" } }\n", "value", "Rec"),
        ("l = List(a) -> (list: List[Number]) { a: \"5\" }\n", "list", "List[Number]"),
        ("l = List(a, b) { a: 1, b: \"x\" }\n", "list", "List[Number | String]"),
    ] {
        let (project, enrich_errors, d) = check(&format!("{rec}{source}"));
        assert!(enrich_errors.is_empty(), "{source}: {enrich_errors:?}");
        assert!(!codes(&d).contains(&"config-type-mismatch"), "{source}: {d:?}");
        let made = output_type(&project, "l", port).to_string();
        let expected = if expected.contains("Rec") { expected.to_string() } else { ty(expected).to_string() };
        assert_eq!(made, expected, "{source}");
    }
    let (project, _, _) = check("l = List(a) -> (list: List[Number]) { a: \"5\" }\n");
    let five = project.nodes.iter().find(|n| n.id == "l").expect("the node").port_literals.get("a").cloned();
    assert_eq!(five.and_then(|v| v.as_f64()), Some(5.0), "cast like any constant");
    // What reads the output says what it is, and the constants are that.
    let (_, enrich_errors, d) = check(&format!(
        "{rec}l = List(a, b) {{ a: {{ \"role\": \"x\" }}, b: {{ \"role\": \"y\", \"note\": \"z\" }} }}\nuse = ExecPython(x: List[Rec]) {{ code: \"return {{}}\" }}\nuse.x = l.list\n"
    ));
    assert!(enrich_errors.is_empty() && !codes(&d).contains(&"type-mismatch"), "{enrich_errors:?} {d:?}");
    // One that is no such value is still refused, a file by its kind.
    for refused in [
        "l = List(a) -> (list: List[{ role: String }]) { a: { \"rule\": \"x\" } }\n",
        "l = List(a) -> (list: List[String]) { a: @asset(\"cat.png\", Image) }\n",
    ] {
        let (_, enrich_errors, _) = check(refused);
        assert!(enrich_errors.iter().any(|e| e.contains("input 'a' is")), "{refused}: {enrich_errors:?}");
    }
}

/// A node that takes a plain type on its added inputs refuses only a type
/// that never holds one, and takes a type that may.
#[test]
fn a_plain_added_input_takes_what_may_be_one() {
    for fine in [
        "t = TagRun(chat: String | Null)\n",
        "t = StopTagged(chat: Json)\n",
        "type Id = String\nt = TagRun(chat: Id)\n",
        "src = ExecPython() -> (maybe: String | Null) { code: \"return {}\" }\nt = TagRun(chat)\nt.chat = src.maybe\n",
    ] {
        let (_, enrich_errors, _) = check(fine);
        assert!(enrich_errors.is_empty(), "{fine}: {enrich_errors:?}");
    }
    for never in ["t = TagRun(n: Number)\n", "t = StopTagged(n: Number | Null)\n", "t = TagRun(n: List[String])\n"] {
        let (_, enrich_errors, _) = check(never);
        assert!(enrich_errors.iter().any(|e| e.contains("input 'n' is")), "{never}: {enrich_errors:?}");
    }
}

/// A secret on an added input is refused wherever the node's plain type
/// declares none: the node would get its sealed marker as data.
#[test]
fn a_plain_added_input_refuses_a_secret_its_type_does_not_declare() {
    let (_nodes, catalog) = with_test_nodes();
    for refused in [
        "t = TagRun(n: String | Secret[String])\n",
        "t = TagRun(n: Secret[String])\n",
        "t = TakesJson(n: { k: Secret[String] })\n",
        "t = TakesJson(n: List[{ k: Secret[String] }])\n",
        "t = TakesTexts(n: List[Secret[String]])\n",
        "src = ExecPython() -> (key: { k: Secret[String] }) { code: \"return {}\" }\nt = TakesJson(n)\nt.n = src.key\n",
    ] {
        let (_, enrich_errors, _) = check_with(&catalog, refused, CompileFs::none());
        assert!(
            enrich_errors.iter().any(|e| e.contains("input 'n' is") && e.contains("ctx.reveal")),
            "{refused}: {enrich_errors:?}"
        );
    }
    for fine in [
        "t = TakesJson(n: { k: String })\n",
        "t = TakesTexts(n: List[String])\n",
        "t = TakesKeys(n: { k: Secret[String] })\n",
    ] {
        let (_, enrich_errors, _) = check_with(&catalog, fine, CompileFs::none());
        assert!(enrich_errors.is_empty(), "{fine}: {enrich_errors:?}");
    }
}

/// Nodes of the test's own, beside the stdlib: `Gather` also makes a
/// Number input per entry of its `slots`, `Joiner` takes lists, and the
/// `Takes...` ones a plain type each.
fn with_test_nodes() -> (tempfile::TempDir, FsCatalog) {
    let nodes = tempfile::tempdir().expect("tempdir");
    for (node_type, rest) in [
        (
            "Gather",
            r#""inputs": [{ "name": "slots", "type": "List[JsonDict]", "required": true }],
               "outputs": [{ "name": "all", "type": "List[T]" }],
               "portsFromConfig": { "field": "slots", "specs": [
                 { "kind": "number", "keyField": "port", "label": "a number", "addsInputs": [{ "nameTemplate": "{key}", "portType": "Number" }] }
               ] },
               "features": { "canAddInputPorts": true, "customInputType": "T" }"#,
        ),
        (
            "Joiner",
            r#""inputs": [], "outputs": [{ "name": "all", "type": "List[T]" }],
               "features": { "canAddInputPorts": true, "customInputType": "List[T]" }"#,
        ),
        (
            "TakesJson",
            r#""inputs": [], "outputs": [], "features": { "canAddInputPorts": true, "customInputType": "Json" }"#,
        ),
        (
            "TakesTexts",
            r#""inputs": [], "outputs": [], "features": { "canAddInputPorts": true, "customInputType": "List[String]" }"#,
        ),
        (
            "TakesKeys",
            r#""inputs": [], "outputs": [],
               "features": { "canAddInputPorts": true, "customInputType": "{ k: Secret[String] }" }"#,
        ),
    ] {
        let dir = nodes.path().join(node_type.to_lowercase());
        std::fs::create_dir_all(&dir).expect("mkdir");
        std::fs::write(dir.join("mod.rs"), "// node impl\n").expect("write");
        std::fs::write(
            dir.join("metadata.json"),
            format!(r#"{{ "type": "{node_type}", "label": "{node_type}", "description": "a test node", {rest} }}"#),
        )
        .expect("write");
    }
    let stdlib = weft_catalog::stdlib_root().expect("stdlib root");
    let catalog = FsCatalog::discover_roots(&[stdlib.as_path(), nodes.path()]).expect("catalog");
    for node_type in ["Gather", "Joiner", "TakesJson", "TakesTexts", "TakesKeys"] {
        assert!(weft_core::node::MetadataCatalog::lookup(&catalog, node_type).is_some(), "{node_type} loads: {:?}", catalog.problems());
    }
    (nodes, catalog)
}

/// An input the node makes from its own config has the type its metadata
/// gives it, and is not one the program added.
#[test]
fn an_input_made_from_config_is_not_an_added_one() {
    let (_nodes, catalog) = with_test_nodes();
    for output in ["", " -> (all: List[String])"] {
        let source = format!(
            "g = Gather(a: String){output} {{\n  slots: [{{ \"kind\": \"number\", \"port\": \"count\" }}]\n  a: \"x\"\n  count: 1\n}}\n"
        );
        let (project, enrich_errors, _) = check_with(&catalog, &source, CompileFs::none());
        assert!(enrich_errors.is_empty(), "{source}: {enrich_errors:?}");
        let gather = project.nodes.iter().find(|n| n.id == "g").expect("the node");
        assert!(gather.inputs.iter().any(|p| p.name == "count" && p.port_type == ty("Number")), "{:?}", gather.inputs);
        assert_eq!(output_type(&project, "g", "all"), ty("List[String]"), "{source}");
    }
}

/// A type the node takes that is still open is shown by an example, never
/// by the metadata's own variable.
#[test]
fn an_open_shape_is_shown_by_an_example() {
    let (_nodes, catalog) = with_test_nodes();
    let (_, enrich_errors, _) = check_with(&catalog, "j = Joiner(n: Number)\n", CompileFs::none());
    assert_eq!(enrich_errors.len(), 1, "{enrich_errors:?}");
    assert!(enrich_errors[0].contains("a type like List[String]") && !enrich_errors[0].contains("[T]"), "{enrich_errors:?}");
    let (project, enrich_errors, _) = check_with(&catalog, "j = Joiner(a: List[Image], b: List[Video])\n", CompileFs::none());
    // Each list fits a list of both.
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert_eq!(output_type(&project, "j", "all"), ty("List[Image | Video]"));
}

/// Inputs the header names with no type join one a wire made, whichever
/// line comes first.
#[test]
fn an_untyped_header_input_joins_a_wire_made_one() {
    let src = "src = ExecPython() -> (img: Image, vid: Video) { code: \"return {}\" }\n";
    for wires in ["l.b = src.img\nl.c = src.vid\n", "l.c = src.vid\nl.b = src.img\n"] {
        let (project, enrich_errors, d) = check(&format!("{src}l = List(b)\n{wires}"));
        assert!(enrich_errors.is_empty(), "{wires}: {enrich_errors:?}");
        assert!(!codes(&d).contains(&"type-mismatch"), "{wires}: {d:?}");
        assert_eq!(output_type(&project, "l", "list"), ty("List[Image | Video]"), "{wires}");
    }
}

/// Two records joined: a key both have is read off either, and one only
/// some have is refused, showing an output declaration that builds.
#[test]
fn a_key_is_read_off_joined_records() {
    let program = |output: &str, key: &str, takes: &str| {
        check(&format!(
            "pick = FirstInOrder(a: {{ text: String }}, b: {{ text: String, score: Number }}){output}\nuse = ExecPython(x: {takes}) {{ code: \"return {{}}\" }}\nuse.x = pick.value.{key}\n"
        ))
    };
    let (_, enrich_errors, d) = program("", "text", "String");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"deref-path") && !codes(&d).contains(&"type-mismatch"), "{d:?}");
    let (_, _, d) = program("", "score", "Number");
    assert!(message_of(&d, "deref-path").contains("`{text: String, score?: Number}`"), "{d:?}");
    let (_, enrich_errors, d) = program(" -> (value: { text: String, score?: Number })", "score", "Number");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(!codes(&d).contains(&"deref-path") && !codes(&d).contains(&"type-mismatch"), "{d:?}");
}

/// An added input with no type written takes its wire's, and the ones
/// beside it are in the output's type with it: made by the wire or named
/// in the header, whichever line comes first.
#[test]
fn an_added_input_with_no_type_is_typed_by_its_wire() {
    for (node, output, expected) in [("List", "list", "List[String | Null]"), ("FirstInOrder", "value", "String | Null")] {
        for header in ["(a: String)", "(a: String, b)"] {
            let source = format!(
                "src = ExecPython() -> (maybe: String | Null) {{ code: \"return {{}}\" }}\nl = {node}{header} {{ a: \"x\" }}\nl.b = src.maybe\n"
            );
            let (project, enrich_errors, d) = check(&source);
            assert!(enrich_errors.is_empty(), "{source}: {enrich_errors:?}");
            assert!(!d.iter().any(|d| d.code.as_deref() == Some("type-mismatch")), "{source}: {d:?}");
            assert_eq!(output_type(&project, "l", output), ty(expected), "{source}");
        }
    }
    // The wire's type and the written one differ, and so do a constant's.
    let src = "src = ExecPython() -> (img: Image, vid: Video) { code: \"return {}\" }\n";
    for header in ["(a: Image)", "(a: Image, b)"] {
        let (project, enrich_errors, d) = check(&format!("{src}l = List{header}\nl.b = src.vid\nl.a = src.img\n"));
        assert!(enrich_errors.is_empty(), "{header}: {enrich_errors:?}");
        assert!(!codes(&d).contains(&"type-mismatch"), "{header}: {d:?}");
        assert_eq!(output_type(&project, "l", "list"), ty("List[Image | Video]"), "{header}");
    }
    let (project, enrich_errors, _) = check("l = List(a: String) { a: \"x\", b: 1 }\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert_eq!(output_type(&project, "l", "list"), ty("List[String | Number]"));
}

/// No way in for a value that does not fit when some types are written and
/// others come from wires: every mix is refused somewhere.
#[test]
fn a_mix_of_written_and_wired_inputs_is_held_to_one_type() {
    let src = "src = ExecPython() -> (img: Image, vid: Video) { code: \"return {}\" }\n";
    let read = "use = ExecPython(x: List[Image]) { code: \"return {}\" }\nuse.x = l.list\n";
    for header in ["(a: Image)", "(a: Image, b)", "(a, b)", ""] {
        let fed = format!("l = List{header}\nl.a = src.img\nl.b = src.vid\n");
        for source in [format!("{src}{fed}{read}"), format!("{src}{read}{fed}")] {
            let (_, enrich_errors, d) = check(&source);
            let refused = enrich_errors.iter().any(|e| e.contains("input 'b' is Video")) || codes(&d).contains(&"type-mismatch");
            assert!(refused, "{source}: {enrich_errors:?} {d:?}");
        }
        let declared = format!("{src}l = List{header} -> (list: List[Image])\nl.a = src.img\nl.b = src.vid\n");
        let (_, enrich_errors, d) = check(&declared);
        let refused = enrich_errors.iter().any(|e| e.contains("input 'b' is Video")) || codes(&d).contains(&"type-mismatch");
        assert!(refused, "{declared}: {enrich_errors:?} {d:?}");
    }
    // Nothing declares the output and a reader says what it takes: the way
    // out is to write the types.
    let (_, enrich_errors, _) = check(&format!("{src}{read}l = List(a, b)\nl.a = src.img\nl.b = src.vid\n"));
    assert_eq!(enrich_errors.len(), 1, "{enrich_errors:?}");
    assert!(enrich_errors[0].contains("input 'b' is Video") && enrich_errors[0].contains("Write a type on every input you add"), "{enrich_errors:?}");
}

/// A list weft stores whole is typed by its inputs like any other, so a
/// secret beside a plain text is refused.
#[test]
fn a_stored_list_of_mixed_inputs_is_checked_for_secrets() {
    let src = "src = ExecPython() -> (key: Secret[String]) { code: \"return {}\" }\n";
    for list in ["l = List(a: Secret[String], b: String) -> (list: File)\n", "l = List(a: String, b) -> (list: File)\nl.b = src.key\n"] {
        let (_, enrich_errors, _) = check(&format!("{src}{list}"));
        assert!(enrich_errors.iter().any(|e| e.contains("declared `File`") && e.contains("secret or a live handle")), "{list}: {enrich_errors:?}");
    }
    use weft_core::storage::fit::OutputShape;
    let (project, enrich_errors, _) = check("l = List(a: String, b: Number) -> (list: File) { a: \"x\", b: 1 }\n");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    let list = project.nodes.iter().find(|n| n.id == "l").expect("the node");
    assert_eq!(list.output_shapes.get("list"), Some(&OutputShape::StoredWhole(ty("List[String | Number]"))));
}

/// A bound the program writes is held to what the inputs make of it.
#[test]
fn a_bound_holds_what_the_added_inputs_make() {
    let (_, _, d) = check("l = List[T: Media](a: Image, b: String)\n");
    let message = message_of(&d, "type-bound");
    assert!(message.contains("Image | String"), "{message}");
    let (_, enrich_errors, d) = check("l = List[T: Media](a: Image, b: Video)\n");
    assert!(enrich_errors.is_empty() && !codes(&d).contains(&"type-bound"), "{enrich_errors:?} {d:?}");
}

/// An included file's list is typed at each place: a value one site sends
/// that does not fit is refused, and the site beside it is fine.
#[test]
fn an_included_files_added_inputs_are_held_per_place() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
    std::fs::write(
        dir.path().join("lib/both.weft"),
        "Group(x: T) -> (all: List[Media]) {\n  l = List(x) -> (list: List[Media])\n  l.x = self.x\n  self.all = l.list\n}\n",
    )
    .expect("write");
    let source = |second: &str| {
        format!(
            "src = ExecPython() -> (img: Image, txt: String) {{ code: \"return {{}}\" }}\none = @include(\"lib/both.weft\")\none.x = src.img\ntwo = @include(\"lib/both.weft\")\ntwo.x = src.{second}\n"
        )
    };
    let (_, enrich_errors, _) = check_in(&source("img"), CompileFs::disk(dir.path()));
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    let (_, enrich_errors, _) = check_in(&source("txt"), CompileFs::disk(dir.path()));
    assert_eq!(enrich_errors.len(), 1, "{enrich_errors:?}");
    assert!(enrich_errors[0].contains("input 'x' is String"), "{enrich_errors:?}");
}

/// A null is never stored as a file, so an output that may send one says so
/// in what it is declared: what reads it takes `File | Null`.
#[test]
fn an_output_that_may_be_null_is_declared_file_or_null() {
    let feed = |declared: &str| check(&format!("f = RssFeed -> (summary: {declared}) {{ feedUrl: \"https://example.com/feed\" }}\n"));
    let (project, enrich_errors, _) = feed("File | Null");
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert_eq!(output_type(&project, "f", "summary"), ty("File | Null"));
    let (_, enrich_errors, _) = feed("File");
    assert!(enrich_errors.iter().any(|e| e.contains("File | Null")), "{enrich_errors:?}");
}

/// A stored file wired where its text or value is wanted: refused, naming
/// both ways out.
#[test]
fn a_stored_file_into_a_text_input_names_the_way_out() {
    let (_, _, d) = check("t = Text -> (value: File) { value: \"hi\" }\nu = Text\nu.value = t.value\n");
    let message = message_of(&d, "type-mismatch");
    assert!(message.contains("FileToText") && message.contains("an input that takes a File"), "{message}");
    let (_, _, d) = check(
        r#"
src = ExecPython() -> (rows: File) { code: "return {}" }
use = ExecPython(rows: List[Json]) { code: "return {}" }
use.rows = src.rows
"#,
    );
    let message = message_of(&d, "type-mismatch");
    assert!(message.contains("leave that out") && !message.contains("FileToText"), "{message}");
    // An image holds no text, so there is no such way out.
    let (_, _, d) = check(
        r#"
src = ExecPython() -> (photo: Image) { code: "return {}" }
use = ExecPython(photo: String) { code: "return {}" }
use.photo = src.photo
"#,
    );
    assert!(!message_of(&d, "type-mismatch").contains("FileToText"), "{d:?}");
}

/// The body's type follows the route's `dataType`, checked at compile
/// time by the route's own rules.
#[test]
fn a_route_body_type_must_suit_its_data_type() {
    let (_, _, d) = check("r = Route { path: \"say\", method: \"POST\", dataType: \"text\", auth: \"none\" }\n");
    assert!(message_of(&d, "rule-structural").contains("text body"), "{d:?}");
    let (_, _, d) = check("r = Route -> (body: String) { path: \"say\", method: \"POST\", dataType: \"text\", auth: \"none\" }\n");
    assert!(!codes(&d).contains(&"rule-structural"), "{d:?}");
    let (_, _, d) = check("r = Route -> (body: Image) { path: \"say\", method: \"POST\", auth: \"none\" }\n");
    assert!(message_of(&d, "rule-structural").contains("json body"), "{d:?}");
    // A json body may be any JSON, a list or a bare value too, once declared so.
    for body in ["Json", "List[List[Number]]", "String"] {
        let (_, _, d) = check(&format!("r = Route -> (body: {body}) {{ path: \"say\", method: \"POST\", auth: \"none\" }}\n"));
        assert!(!codes(&d).contains(&"rule-structural"), "{body}: {d:?}");
    }
}

/// A port added to a route reads the path capture of its name, so one
/// the path does not capture, or one typed other than text, is refused.
#[test]
fn a_route_port_reads_a_capture_of_its_path() {
    let (_, _, d) = check("r = Route -> (id: String) { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n");
    assert!(!codes(&d).contains(&"route-output-not-a-capture"), "{d:?}");
    let (_, _, d) = check("r = Route -> (name: String) { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n");
    let message = message_of(&d, "route-output-not-a-capture");
    assert!(message.contains("`name`") && message.contains("`id`"), "{message}");
    let (_, _, d) = check("r = Route -> (id: Number) { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n");
    assert!(message_of(&d, "route-output-not-a-capture").contains("text"), "{d:?}");
}

/// A capture named like one of the route's own outputs could never be
/// read, with or without a declaration of that name.
#[test]
fn a_capture_may_not_share_a_name_with_an_output_of_the_node() {
    for source in [
        "r = Route { path: \"cards/{body}\", method: \"GET\", auth: \"none\" }\n",
        "r = Route -> (body: { title: String }) { path: \"cards/{body}\", method: \"POST\", auth: \"none\" }\n",
    ] {
        let (_, _, d) = check(source);
        let message = message_of(&d, "route-capture-shadows-output");
        assert!(message.contains("`body`") && message.contains("rename the capture"), "{d:?}");
    }
}

// ── Placeholders are inputs ────────────────────────────────────────────

#[test]
fn a_templates_placeholders_and_its_inputs_are_held_to_each_other() {
    let (_, _, d) = check(
        r#"
src = ExecPython() -> (name: String) { code: "return {}" }
f = Format(usr: String) { template: "Hi {{user}}, {{{{json}}}} stays text" }
f.usr = src.name
"#,
    );
    let unknown = message_of(&d, "placeholder-not-an-input");
    assert!(unknown.contains("`user`") && unknown.contains("did you mean `usr`"), "{unknown}");
    assert!(message_of(&d, "input-not-a-placeholder").contains("`usr`"), "{d:?}");

    let (_, _, d) = check(
        r#"
src = ExecPython() -> (name: String) { code: "return {}" }
f = Format(user: String) { template: "Hi {{ user }}, {{{{json}}}} stays text" }
f.user = src.name
"#,
    );
    assert!(!codes(&d).contains(&"placeholder-not-an-input"), "{d:?}");
    assert!(!codes(&d).contains(&"input-not-a-placeholder"), "{d:?}");
}

/// A query typo is found at build, knowing nothing of SQL: the node
/// declares its placeholder pattern, and a `$name` inside a string
/// literal is not one.
#[test]
fn a_query_placeholder_typo_is_found_at_build() {
    let (_, _, d) = check(
        r#"
db = PostgresAccess
src = ExecPython() -> (id: String) { code: "return {}" }
q = PostgresExecuteQuery(userId: String) { query: "SELECT '$literal' FROM cards WHERE owner = $userid" }
q.account = db.access
q.userId = src.id
"#,
    );
    let message = message_of(&d, "placeholder-not-an-input");
    assert!(message.contains("$userid") || message.contains("`userid`"), "{message}");
    assert!(!message.contains("literal"), "a string literal holds no placeholder: {d:?}");
}

/// A node that added no input is shown the declaration that adds one,
/// written the way the language declares a node: its name, then its type.
#[test]
fn a_placeholder_on_a_node_with_no_inputs_shows_the_declaration_to_write() {
    let (_, _, d) = check(
        r#"
db = PostgresAccess
q = PostgresExecuteQuery { query: "SELECT * FROM cards WHERE owner = $userId" }
q.account = db.access
"#,
    );
    let message = message_of(&d, "placeholder-not-an-input");
    assert!(message.contains("`q = PostgresExecuteQuery(userId: String)`"), "{message}");
}

/// Text read in through `@file` is held to the inputs the same way.
#[test]
fn a_template_read_from_a_file_is_checked_too() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("greeting.txt"), "Hello {{who}}").expect("write");
    let source = r#"
src = ExecPython() -> (name: String) { code: "return {}" }
f = Format(name: String) { template: @file("greeting.txt") }
f.name = src.name
"#;
    let (_, _, d) = check_in(source, CompileFs::disk(dir.path()));
    assert!(message_of(&d, "placeholder-not-an-input").contains("`who`"), "{d:?}");
}

// ── When a node runs ───────────────────────────────────────────────────

/// A node whose wired inputs are all optional runs whether or not they
/// arrive, so the build asks when it runs: its gate.
#[test]
fn a_node_with_only_optional_inputs_wired_needs_its_gate() {
    let ungated = r#"
r = Route -> (body: { title?: String }) { path: "note", method: "POST", auth: "none" }
o = JsonObject { title?: r.body.title }
"#;
    let (_, _, d) = check(ungated);
    let message = message_of(&d, "run-undecided");
    assert!(message.contains("_should_flow") && message.contains("title"), "{message}");

    let gated = format!("{ungated}o._should_flow = r.fired\n");
    let (_, _, d) = check(&gated);
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");
}

/// Not asked of a root, a join, a node using `@require_one_of`, or one
/// whose wired input is required only once wired.
#[test]
fn the_gate_rule_spares_roots_joins_one_of_groups_and_inputs_required_once_wired() {
    let (_, _, d) = check(
        r#"
a = ExecPython() -> (x: String) { code: "return {}" }
b = ExecPython() -> (x: String) { code: "return {}" }
first = FirstInOrder { one: a.x, two: b.x }
root = JsonObject { title?: "fixed" }
pick = ExecPython(p?: String, q?: String, @require_one_of(p, q)) { code: "return {}" }
pick.p = a.x
pick.q = b.x
params = LlmParams
params.systemPrompt = a.x
"#,
    );
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");
}

/// A group's gate decides for everything inside it, and a loop body's
/// node fed the current item always has it; an ungated group decides
/// nothing (its ports are optional inside).
#[test]
fn the_gate_rule_reads_the_scope_a_node_sits_in() {
    let gated_group = r#"
seed = Text { value: "x" }
g = Group(x: String) -> (o: String) {
  i = ExecPython(v?: String) -> (r: String) { code: "return {}" }
  i.v = self.x
  self.o = i.r
}
g.x = seed.value
g._should_flow = seed.value
"#;
    let (_, _, d) = check(gated_group);
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");

    let loop_item = r#"
seed = ExecPython() -> (items: List[String]) { code: "return {}" }
my = Loop(items: List[String]) -> (results: List[String | Null]) {
  over: ["items"]
  p = ExecPython(v?: String) -> (r: String) { code: "return {}" }
  p.v = self.items
  self.results = p.r
}
my.items = seed.items
"#;
    let (_, _, d) = check(loop_item);
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");

    let ungated_group = gated_group.replace("g._should_flow = seed.value\n", "");
    let (_, _, d) = check(&ungated_group);
    assert!(message_of(&d, "run-undecided").contains("'g.i'"), "{d:?}");

    // The group's gate decides what its ports carry, not what a node
    // inside makes: a node fed by another one inside still needs its own.
    let chained = gated_group.replace(
        "  self.o = i.r\n",
        "  j = ExecPython(v?: String) -> (r: String) { code: \"return {}\" }\n  j.v = i.r\n  self.o = j.r\n",
    );
    let (_, _, d) = check(&chained);
    let message = message_of(&d, "run-undecided");
    assert!(message.contains("'g.j'") && !message.contains("'g.i'"), "{d:?}");

    // A constant written on the group's port is always there.
    let constant = ungated_group.replace("g.x = seed.value\n", "g.x = \"hi\"\n");
    let (_, _, d) = check(&constant);
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");

    // Not on the output of the same name: nothing writes it, so nothing
    // arrives on it.
    let out_named_alike = r#"
h = Group(x: String) -> (x: String) {
  i = ExecPython(v?: String) -> (r: String) { code: "return {}" }
  i.v = self.x
}
h.x = "hi"
m = ExecPython(v?: String) -> (r: String) { code: "return {}" }
m.v = h.x
"#;
    let (_, _, d) = check(out_named_alike);
    assert!(message_of(&d, "run-undecided").contains("'m'"), "{d:?}");

    // A loop's index is always there too.
    let index = loop_item.replace("p = ExecPython(v?: String)", "p = ExecPython(v?: Number)").replace("p.v = self.items", "p.v = self.index");
    let (_, _, d) = check(&index);
    assert!(!codes(&d).contains(&"run-undecided"), "{d:?}");
}

// ── `file` and `asset` are words ───────────────────────────────────────

#[test]
fn the_words_file_and_asset_are_plain_values() {
    let (_, enrich_errors, d) = check(
        r#"
r = Route { path: "file", method: "GET", auth: "none" }
t = Text { value: "asset" }
"#,
    );
    assert!(enrich_errors.is_empty(), "{enrich_errors:?}");
    assert!(
        d.iter().all(|d| !d.message.contains("@file") && !d.message.contains("@asset")),
        "{d:?}"
    );
}
