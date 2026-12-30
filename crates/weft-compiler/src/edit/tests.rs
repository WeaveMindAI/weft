//! Layer-1 tests for the structured editor. Each applies an op (or batch) to
//! source and asserts the new source, against the real grammar.

use super::*;
use crate::cst::kind::SyntaxKind;
use crate::cst::nodes::WeftFile;
use crate::cst::parse;

/// Test rig: the public `apply_edits` with the builtin registry (no
/// test here edits a user-declared type name). Shadows the real name so
/// call sites stay signature-free.
fn apply_edits(
    source: &str,
    source_id: &str,
    ops: &[EditOp],
) -> Result<(String, TextEdit), EditError> {
    super::apply_edits(
        source,
        Some(source_id),
        ops,
        std::sync::Arc::new(weft_core::weft_type::TypeRegistry::builtin()),
    )
}

fn apply(source: &str, ops: Vec<EditOp>) -> String {
    apply_edits(source, "Untitled", &ops).expect("edits apply").0
}

fn apply_err(source: &str, ops: Vec<EditOp>) -> String {
    apply_edits(source, "Untitled", &ops).expect_err("edits must be refused").to_string()
}

/// Assert the source re-parses into a well-formed tree: it round-trips (lossless
/// guarantee), has no ERROR nodes, and no header carries a second `=` (the
/// signature of a corrupt rewrite like `n = Text(x) = Text {...}` which this
/// lenient grammar would otherwise parse clean). A node/group header has exactly
/// one `=` (`id = Type`); two means a decl got spliced into another.
fn parse_ok(source: &str) {
    let tree = parse(source);
    assert_eq!(tree.to_string(), source, "edited source must round-trip");
    let has_error = tree.descendants().any(|n| n.kind() == SyntaxKind::ERROR);
    assert!(!has_error, "edited source must parse without ERROR nodes:\n{source}");
    // Brace balance: the cheap catch-all for the "an edit left a body unclosed"
    // class (e.g. a comment first-line swallowing the close brace into itself).
    // The lenient parser tolerates an unclosed body at EOF with no ERROR node, so
    // round-trip alone misses it; a `{`/`}` count mismatch catches it.
    let count = |k| tree.descendants_with_tokens().filter(|e| e.kind() == k).count();
    assert_eq!(count(SyntaxKind::L_BRACE), count(SyntaxKind::R_BRACE), "unbalanced braces after edit (a body was left unclosed):\n{source}");
    for header in tree.descendants().filter(|n| n.kind() == SyntaxKind::HEADER) {
        let eqs = header
            .children_with_tokens()
            .filter(|e| e.kind() == SyntaxKind::EQ)
            .count();
        assert!(eqs <= 1, "header has {eqs} `=` (corrupt rewrite):\n{source}");
    }
    // Universal structural invariants a correct edit must preserve, the cheap
    // catch-all for "valid-but-wrong" corruption a lenient round-trip misses:
    //  (1) scoped node ids are unique (no decl spliced into a colliding scope);
    //  (2) no edge dangles, resolved by Weft's SAME-SCOPE rule (mirroring
    //      flatten/`endpoint_resolves_to`): an endpoint `{scope}.x` resolves to
    //      that node if it exists, else to a TOP-LEVEL `x`; `self` is a boundary.
    //      A bare-name-matches-anywhere fallback would miss cross-scope dangles.
    let s = structure(source);
    let ids: std::collections::HashSet<&str> = s.nodes.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(ids.len(), s.nodes.len(), "duplicate scoped node id after edit:\n{source}");
    let id_set: std::collections::HashSet<String> = s.nodes.iter().map(|n| n.id.clone()).collect();
    let resolves = |scoped_ep: &str| {
        let bare = scoped_ep.rsplit('.').next().unwrap_or(scoped_ep);
        // `self`/boundary; the exact scoped node; or a same-scope fall-through to
        // a TOP-LEVEL node of the bare name (a top-level id has no `.`).
        bare == "self" || id_set.contains(scoped_ep) || id_set.contains(bare)
    };
    for e in &s.edges {
        for (which, ep) in [("source", &e.source), ("target", &e.target)] {
            if !ep.is_empty() {
                assert!(resolves(ep), "edge {which} '{ep}' dangles (no such node) after edit:\n{source}");
            }
        }
    }
}

/// A CST-derived structural view for test assertions, replacing the old
/// `ProjectDefinition`-based `structure()`. Exposes scoped node ids and
/// scoped connection endpoints, which is what the assertions check.
struct Structure {
    nodes: Vec<NodeView>,
    edges: Vec<EdgeView>,
}
struct NodeView {
    id: String,
}
struct EdgeView {
    source: String,
    target: String,
}

/// Build the structural view by walking the CST: every decl's scoped id, and
/// every connection's scoped (source, target) endpoint ids. Scoped means the
/// dot-joined enclosing group labels, mirroring flatten.
fn structure(source: &str) -> Structure {
    let file = WeftFile::cast(parse(source)).expect("root is a weft file");
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    walk(file.syntax(), &mut Vec::new(), &mut nodes, &mut edges);
    Structure { nodes, edges }
}

fn walk(parent: &crate::cst::SyntaxNode, prefix: &mut Vec<String>, nodes: &mut Vec<NodeView>, edges: &mut Vec<EdgeView>) {
    let scoped = |prefix: &[String], local: &str| -> String {
        if prefix.is_empty() { local.to_string() } else { format!("{}.{}", prefix.join("."), local) }
    };
    for node in parent.children() {
        match node.kind() {
            SyntaxKind::NODE_DECL | SyntaxKind::GROUP_DECL | SyntaxKind::LOOP_DECL | SyntaxKind::INCLUDE_DECL => {
                if let Some(d) = crate::cst::nodes::Decl::cast(node.clone()) {
                    let local = d.local_id().unwrap_or_default();
                    nodes.push(NodeView { id: scoped(prefix, &local) });
                    let body = match &d {
                        crate::cst::nodes::Decl::Group(g) => g.body(),
                        crate::cst::nodes::Decl::Loop(l)  => l.body(),
                        _ => None,
                    };
                    if let Some(body) = body {
                        prefix.push(local);
                        walk(body.syntax(), prefix, nodes, edges);
                        prefix.pop();
                    }
                }
            }
            SyntaxKind::CONNECTION => {
                let ep = |nth: usize| -> String {
                    node.children()
                        .filter(|n| n.kind() == SyntaxKind::ENDPOINT)
                        .nth(nth)
                        .map(|ep| {
                            let id = ep
                                .children_with_tokens()
                                .filter_map(|e| e.into_token())
                                .find(|t| t.kind() == SyntaxKind::IDENT)
                                .map(|t| t.text().to_string())
                                .unwrap_or_default();
                            scoped(prefix, &id)
                        })
                        .unwrap_or_default()
                };
                // connection is `target = source`: endpoint 0 = target, 1 = source
                edges.push(EdgeView { target: ep(0), source: ep(1) });
            }
            _ => {}
        }
    }
}

/// Apply ops, then apply the returned inverse edit: the original source must
/// come back byte-for-byte (the reversible-action / undo contract).
fn assert_reversible(source: &str, ops: Vec<EditOp>) {
    let (new_source, inverse) = apply_edits(source, "Untitled", &ops).expect("edits apply");
    assert_ne!(new_source, source, "op should change source");
    let restored = apply_text_edit(&new_source, &inverse).expect("inverse applies");
    assert_eq!(restored, source, "inverse edit must restore the original exactly");
}

#[test]
fn apply_text_edit_rejects_bad_offsets_loudly() {
    // Untrusted host offsets must fail loud, never panic the server.
    let src = "café = Text {}\n"; // 'é' is 2 bytes, byte 4 is mid-char
    let edit = |start, end| TextEdit { start, end, text: "".into(), expected: "".into() };
    assert!(matches!(apply_text_edit(src, &edit(4, 4)), Err(EditError::InvalidArgument(_))));
    assert!(matches!(apply_text_edit(src, &edit(0, 9999)), Err(EditError::InvalidArgument(_))));
    assert!(matches!(apply_text_edit(src, &edit(5, 2)), Err(EditError::InvalidArgument(_))));
    // A valid boundary edit still works.
    let ok = TextEdit { start: 0, end: 3, text: "xyz".into(), expected: "abc".into() };
    assert_eq!(apply_text_edit("abc\n", &ok).unwrap(), "xyz\n");
}

#[test]
fn stale_inverse_refuses_instead_of_overwriting_a_text_edit() {
    // A graph edit, then somebody edits the text at the same place, then graph
    // undo: the inverse must refuse, never splice old bytes over the new text.
    let src = "t = Text {\n  value: \"a\"\n}\n";
    let (new_source, inverse) = apply_edits(src, "Untitled", &[
        EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"graph\"".into(), form: None },
    ]).expect("edits apply");
    let typed = new_source.replace("\"graph\"", "\"typed\"");
    assert_eq!(typed.len(), new_source.len(), "same offsets, different bytes");
    assert!(matches!(apply_text_edit(&typed, &inverse), Err(EditError::StaleTextEdit)));
    // Untouched text still undoes.
    assert_eq!(apply_text_edit(&new_source, &inverse).unwrap(), src);
}

#[test]
fn inverse_edit_restores_original_for_each_op() {
    assert_reversible(
        "t = Text {\n  value: \"old\"\n}\n",
        vec![EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"new\"".into(), form: None }],
    );
    assert_reversible(
        "t = Text {\n  value: \"x\"\n}\n",
        vec![EditOp::AddNode { id: "d".into(), node_type: "Debug".into(), parent_group: None }],
    );
    assert_reversible(
        "a = Text {\n  value: \"x\"\n}\nb = Debug\nb.data = a.value\n",
        vec![EditOp::RemoveNode { node: "a".into() }],
    );
    assert_reversible(
        "grp = Group() -> () {\n  t = Text { value: \"x\" }\n}\n",
        vec![EditOp::RemoveGroup { group: "grp".into() }],
    );
    // Every remaining op also has a byte-exact inverse (the undo contract is for
    // ALL ops, not the four above).
    assert_reversible(
        "t = Text {\n  value: \"x\"\n  style: \"bold\"\n}\n",
        vec![EditOp::RemoveConfig { node: "t".into(), key: "style".into(), form: None }],
    );
    assert_reversible(
        "t = Text {\n  value: \"x\"\n}\n",
        vec![EditOp::SetLabel { node: "t".into(), label: Some("Hi".into()) }],
    );
    assert_reversible(
        "a = Text { value: \"x\" }\nb = Debug\n",
        vec![EditOp::AddEdge { source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None, path: vec![] }],
    );
    assert_reversible(
        "a = Text { value: \"x\" }\nb = Debug\nb.data = a.value\n",
        vec![EditOp::RemoveEdge { source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None }],
    );
    assert_reversible(
        "t = Text { value: \"x\" }\n",
        vec![EditOp::AddGroup { label: "grp".into(), parent_group: None }],
    );
    assert_reversible(
        "grp = Group(inp: String) -> (outp: String) {\n  t = Text { value: \"x\" }\n  self.outp = t.value\n}\nd = Debug\nd.data = grp.outp\n",
        vec![EditOp::RenameGroup { group: "grp".into(), new_label: "proc".into() }],
    );
    assert_reversible(
        "grp = Group() -> () {\n  x = Text { value: \"a\" }\n}\nt = Text { value: \"b\" }\n",
        vec![EditOp::MoveNodeScope { node: "t".into(), target_group: Some("grp".into()) }],
    );
    assert_reversible(
        "outer = Group() -> () {\n  x = Debug\n}\ng = Group() -> () {\n  y = Debug\n}\n",
        vec![EditOp::MoveGroupScope { group: "g".into(), target_group: Some("outer".into()) }],
    );
    assert_reversible(
        "n = Text {\n  value: \"x\"\n}\n",
        vec![EditOp::UpdateNodePorts { node: "n".into(), inputs: vec![PortSig { name: "inp".into(), required: true, port_type: ("String".into()), metadata: false }], outputs: vec![], removed_inputs: vec![], removed_outputs: vec![] }],
    );
    assert_reversible(
        "g = Group() -> () {\n  x = Debug\n}\n",
        vec![EditOp::UpdateGroupPorts { group: "g".into(), inputs: vec![PortSig { name: "inp".into(), required: true, port_type: ("String".into()), metadata: false }], outputs: vec![PortSig { name: "outp".into(), required: true, port_type: ("String".into()), metadata: false }] }],
    );
    assert_reversible(
        "g = Group() -> () {\n  x = Debug\n}\n",
        vec![EditOp::SetGroupDescription { group: "g".into(), description: Some("does things".into()) }],
    );
}

#[test]
fn inverse_edit_preserves_file_marker() {
    // The faithfulness win over semantic-op inverses: a `@file(...)` token in a
    // field that gets changed-and-undone comes back as the MARKER, not the
    // resolved content (a semantic inverse from the resolved project couldn't).
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sys.txt"), "you are helpful").unwrap();
    let src = "t = Text {\n  value: @file(\"sys.txt\")\n}\n";
    let (new_source, inverse) = apply_edits(src, "Untitled", &[
        EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"replaced\"".into(), form: None },
    ]).expect("edits apply");
    assert!(new_source.contains("value: \"replaced\""), "{new_source}");
    let restored = apply_text_edit(&new_source, &inverse).expect("inverse applies");
    assert_eq!(restored, src, "the @file marker must be restored verbatim");
    assert!(restored.contains("@file(\"sys.txt\")"), "marker intact: {restored}");
}

#[test]
fn set_value_form_moves_a_value_between_forms_verbatim() {
    // Braces field -> statement line: the value text moves verbatim, the
    // field leaves the body, the line lands in the node's scope.
    let src = "f = FetchToStorage {\n  url: \"https://x.com/a\"\n}\nout = Debug\nout.data = f.file\n";
    let to_conn = apply(src, vec![EditOp::SetValueForm {
        node: "f".into(), key: "url".into(), form: ValueForm::Connection,
    }]);
    parse_ok(&to_conn);
    assert!(to_conn.contains("f.url = \"https://x.com/a\""), "{to_conn}");
    assert!(!to_conn.contains("url:"), "{to_conn}");

    // And back: the statement collapses into a braces field.
    let back = apply(&to_conn, vec![EditOp::SetValueForm {
        node: "f".into(), key: "url".into(), form: ValueForm::Inline,
    }]);
    parse_ok(&back);
    assert!(back.contains("url: \"https://x.com/a\""), "{back}");
    assert!(!back.contains("f.url ="), "{back}");

    // Already in the requested form: byte-identical no-op.
    let same = apply(&back, vec![EditOp::SetValueForm {
        node: "f".into(), key: "url".into(), form: ValueForm::Inline,
    }]);
    assert_eq!(same, back);
}

#[test]
fn set_value_form_inside_a_group_uses_the_group_scope() {
    let src = "G = Group() -> () {\n    f = FetchToStorage {\n        url: \"https://x.com/a\"\n    }\n}\n";
    let out = apply(src, vec![EditOp::SetValueForm {
        node: "G.f".into(), key: "url".into(), form: ValueForm::Connection,
    }]);
    parse_ok(&out);
    assert!(out.contains("f.url = \"https://x.com/a\""), "{out}");
}

#[test]
fn set_config_inline_field_replaces_in_place() {
    let src = "t = Text {\n  value: \"old\"\n}\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"new\"".into(), form: None }]);
    assert!(out.contains("value: \"new\""), "{out}");
    assert!(!out.contains("\"old\""), "{out}");
}

#[test]
fn set_config_writes_a_stored_file_marker_object() {
    // The FileDrop field's write path: after an upload it hands SetConfig the
    // stored-file MARKER object (`{"__weft_image__": {...}}`), not a string. The
    // object literal must insert as a config value and re-parse cleanly, so the
    // marker the runtime folds onto the media port survives the editor round-trip.
    let src = "sized = FileSize\n";
    let marker = r#"{"__weft_blob__": {"key": "local/project/p/abc", "mimeType": "application/octet-stream", "sizeBytes": 52, "filename": "picked.bin"}}"#;
    let out = apply(
        src,
        vec![EditOp::SetConfig { node: "sized".into(), key: "file".into(), value: marker.into(), form: None }],
    );
    parse_ok(&out);
    // The inserted config value is exactly the marker object (a later build parses
    // it back to the stored-file value the node reads).
    assert!(out.contains("__weft_blob__"), "marker key present: {out}");
    assert!(out.contains("\"key\": \"local/project/p/abc\""), "payload present: {out}");
    // And SetConfig round-trips: writing the marker then removing it restores the
    // freshly-added-node source with no `file` config.
    assert_reversible(src, vec![EditOp::SetConfig { node: "sized".into(), key: "file".into(), value: marker.into(), form: None }]);
}

#[test]
fn set_config_compact_object_into_one_liner_bodies() {
    // A COMPACT object value must be writable everywhere the editor can write:
    // replacing an existing scalar inside a ONE-LINER canonical body, and a
    // one-liner anon body. If the re-parse of `{ k: {"a": 1} }` on a single
    // line mis-nested (the body's `}` vs the object's), parse_ok catches it.
    let compact = r#"{"__weft_image__": {"key": "p/x/1", "mimeType": "image/png"}}"#;
    let one_liner = "t = Text { value: \"x\" }\n";
    let out = apply(
        one_liner,
        vec![EditOp::SetConfig { node: "t".into(), key: "value".into(), value: compact.into(), form: None }],
    );
    parse_ok(&out);
    assert!(out.contains("__weft_image__"), "{out}");

    let anon = "op = ExecPython() -> (a: Number) { code: \"return 1\" }\n";
    let out = apply(
        anon,
        vec![EditOp::SetConfig { node: "op".into(), key: "code".into(), value: compact.into(), form: None }],
    );
    parse_ok(&out);
    assert!(out.contains("__weft_image__"), "{out}");
}

#[test]
fn set_config_writes_a_multiline_object_value_everywhere() {
    // A MULTI-LINE `{`-object value is contained (its newlines live inside the
    // balanced brace-run) and the grammar parses it in EVERY value position
    // (pinned by tests/integration/parser_multiline_object.rs), so the editor accepts it:
    // bodyless node, one-liner body, and connection-origin field alike. This is
    // the form the webview emits for LARGE objects (a stored-file marker); the
    // historical failure mode was the gate refusing it and the FileDrop field
    // silently "unsetting itself".
    let marker = "{\n  \"__weft_image__\": {\n    \"key\": \"local/project/p/abc\",\n    \"mimeType\": \"image/png\",\n    \"sizeBytes\": 52,\n    \"filename\": \"x.png\"\n  }\n}";

    // Bodyless node (insert synthesizes the body).
    let src = "pick = ImagePick\nshow = MediaDisplay\n\nshow.media = pick.image\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "pick".into(), key: "file".into(), value: marker.into(), form: None }]);
    parse_ok(&out);
    assert!(out.contains("__weft_image__"), "{out}");
    assert_reversible(src, vec![EditOp::SetConfig { node: "pick".into(), key: "file".into(), value: marker.into(), form: None }]);

    // One-liner body (in-place replace of an existing scalar).
    let one_liner = "t = Text { value: \"x\" }\n";
    let out = apply(one_liner, vec![EditOp::SetConfig { node: "t".into(), key: "value".into(), value: marker.into(), form: None }]);
    parse_ok(&out);
    assert!(out.contains("__weft_image__"), "{out}");

    // Connection-origin field (`t.style = ...` line).
    let conn = "t = Text {\n  value: \"x\"\n}\nt.style = \"a\"\n";
    let out = apply(conn, vec![EditOp::SetConfig { node: "t".into(), key: "style".into(), value: marker.into(), form: None }]);
    parse_ok(&out);
    assert!(out.contains("t.style = {"), "keeps the connection form: {out}");
}

#[test]
fn set_config_writes_a_multiline_array_value() {
    // Arrays take a DIFFERENT containment path than `{`-objects: the lexer
    // folds `[...]` into one opaque JSON_VALUE token (checked via
    // `json_value_is_closed`), not a tracked brace-run, so a multi-line
    // array is its own case to pin, not covered by the object test above.
    let arr = "[\n  1,\n  2\n]";
    let src = "t = Text { value: \"x\" }\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "t".into(),
        key: "value".into(),
        value: arr.into(),
        form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("[\n  1,\n  2\n]"), "{out}");
}

#[test]
fn set_config_rejects_a_newline_outside_braces() {
    // A newline at brace depth 0 splits the VALUE itself across lines (it is
    // not multi-line JSON, it is two fragments), so the containment gate still
    // refuses it: this is the genuine break-out the gate exists for.
    let err = apply_edits(
        "t = Text { value: \"x\" }\n",
        "Untitled",
        &[EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "1\n2".into(), form: None }],
    )
    .expect_err("a bare newline-split value must be refused");
    assert!(
        format!("{err:?}").contains("break out of its field"),
        "refusal names the containment rule: {err:?}"
    );
}

#[test]
fn set_config_connection_field_keeps_prefix() {
    // `t.style = "a"` is a connection-line field; replacing it must keep the
    // `t.style = ` prefix, not turn into `style: `.
    let src = "t = Text {\n  value: \"x\"\n}\nt.style = \"a\"\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "style".into(), value: "\"b\"".into(), form: None }]);
    assert!(out.contains("t.style = \"b\""), "{out}");
}

#[test]
fn set_config_inserts_when_absent() {
    let src = "t = Text {\n  value: \"x\"\n}\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "style".into(), value: "\"bold\"".into(), form: None }]);
    assert!(out.contains("style: \"bold\""), "{out}");
    parse_ok(&out);
}

#[test]
fn set_config_expands_one_liner() {
    let src = "t = Text { value: \"x\" }\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "style".into(), value: "\"bold\"".into(), form: None }]);
    assert!(out.contains("value: \"x\""), "{out}");
    assert!(out.contains("style: \"bold\""), "{out}");
    parse_ok(&out);
}

#[test]
fn remove_config_drops_the_line() {
    let src = "t = Text {\n  value: \"x\"\n  style: \"bold\"\n}\n";
    let out = apply(src, vec![EditOp::RemoveConfig { node: "t".into(), key: "style".into(), form: None }]);
    assert!(!out.contains("style"), "{out}");
    assert!(out.contains("value: \"x\""), "{out}");
}

/// What the graph's retry editor writes: a number, then a record with a
/// longest wait, then another number, then nothing, each one compiling to
/// what was asked, a comment beside it kept.
#[test]
fn the_retry_editor_sets_changes_and_removes_the_retry() {
    let set = |src: &str, value: &str| {
        let out = apply(src, vec![EditOp::SetConfig { node: "call".into(), key: "_retry".into(), value: value.into(), form: None }]);
        parse_ok(&out);
        out
    };
    let src = "call = HttpRequest {\n  url: \"https://x.com\"  # the shop\n}\n";
    let number = set(src, "3");
    assert_eq!(compiled_config(&number, "call", "_retry"), Some(serde_json::json!(3)), "{number}");
    assert!(number.contains("\"https://x.com\"  # the shop"), "{number}");
    let commented = number.replace("_retry: 3", "_retry: 3  # busy at noon");
    let record = set(&commented, "{\"times\": 2, \"longestWaitSecs\": 600}");
    assert_eq!(compiled_config(&record, "call", "_retry"), Some(serde_json::json!({ "times": 2, "longestWaitSecs": 600 })), "{record}");
    assert!(record.contains("# busy at noon"), "{record}");
    let changed = set(&record, "5");
    assert_eq!(compiled_config(&changed, "call", "_retry"), Some(serde_json::json!(5)), "{changed}");
    let removed = apply(&changed, vec![EditOp::RemoveConfig { node: "call".into(), key: "_retry".into(), form: None }]);
    parse_ok(&removed);
    assert!(!removed.contains("_retry") && removed.contains("# the shop"), "{removed}");
}

#[test]
fn set_label_and_clear() {
    let src = "t = Text {\n  value: \"x\"\n}\n";
    let withlabel = apply(src, vec![EditOp::SetLabel { node: "t".into(), label: Some("Hi".into()) }]);
    assert!(withlabel.contains("_label: \"Hi\""), "{withlabel}");
    let cleared = apply(&withlabel, vec![EditOp::SetLabel { node: "t".into(), label: None }]);
    assert!(!cleared.contains("_label"), "{cleared}");
}

#[test]
fn add_node_top_level() {
    let src = "t = Text {\n  value: \"x\"\n}\n";
    let out = apply(src, vec![EditOp::AddNode { id: "d".into(), node_type: "Debug".into(), parent_group: None }]);
    assert!(out.contains("d = Debug {}"), "{out}");
    parse_ok(&out);
}

#[test]
fn remove_node_and_its_edges() {
    let src = "a = Text {\n  value: \"x\"\n}\nb = Debug\nb.data = a.value\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "a".into() }]);
    assert!(!out.contains("a = Text"), "{out}");
    assert!(!out.contains("b.data = a.value"), "connection to removed node dropped: {out}");
    assert!(out.contains("b = Debug"), "{out}");
}

#[test]
fn remove_scoped_node_keeps_same_local_name_edge_in_another_scope() {
    // A top-level `a` and a `grp.a` share the local name `a`. Removing grp.a
    // must NOT delete the top-level edge `b.data = a.value`.
    let src = "a = Text { value: \"x\" }\nb = Debug\nb.data = a.value\ngrp = Group() -> () {\n  a = Text { value: \"y\" }\n}\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "grp.a".into() }]);
    assert!(out.contains("b.data = a.value"), "top-level edge survives: {out}");
    assert!(out.contains("a = Text { value: \"x\" }"), "top-level a survives: {out}");
    // grp.a is gone (the group is now empty but present).
    let p = structure(&out);
    assert!(!p.nodes.iter().any(|n| n.id == "grp.a"), "grp.a removed: {out}");
}

#[test]
fn add_and_remove_edge() {
    let src = "a = Text {\n  value: \"x\"\n}\nb = Debug\n";
    let added = apply(src, vec![EditOp::AddEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None, path: vec![],
    }]);
    assert!(added.contains("b.data = a.value"), "{added}");
    let removed = apply(&added, vec![EditOp::RemoveEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None,
    }]);
    assert!(!removed.contains("b.data = a.value"), "{removed}");
}

#[test]
fn remove_edge_is_scope_disambiguated() {
    // Two groups each have `t = Text` wired into a `d = Debug` with the same
    // local quad. Removing the edge in `g1` must leave `g2`'s identical edge.
    let src = "g1 = Group() -> () {\n  t = Text { value: \"x\" }\n  d = Debug\n  d.data = t.value\n}\ng2 = Group() -> () {\n  t = Text { value: \"y\" }\n  d = Debug\n  d.data = t.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "t".into(), source_port: "value".into(), target: "d".into(), target_port: "data".into(), scope_group: Some("g1".into()),
    }]);
    let p = structure(&out);
    // g1's edge gone, g2's edge kept.
    assert!(!p.edges.iter().any(|e| e.source == "g1.t" && e.target == "g1.d"), "g1 edge removed: {out}");
    assert!(p.edges.iter().any(|e| e.source == "g2.t" && e.target == "g2.d"), "g2 edge kept: {out}");
}

#[test]
fn remove_edge_into_group_port() {
    // An edge into a group's port is written `grp.inp = a.value`; remove_edge
    // matches that connection by its as-written endpoints and drops it.
    let src = "a = Text { value: \"x\" }\ngrp = Group(inp: String) -> () {\n  t = Debug\n  t.data = self.inp\n}\ngrp.inp = a.value\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "a".into(), source_port: "value".into(), target: "grp".into(), target_port: "inp".into(), scope_group: None,
    }]);
    assert!(!out.contains("grp.inp = a.value"), "edge into group port removed: {out}");
    { parse_ok(&out); structure(&out) };
}

#[test]
fn add_edge_into_group_input_replaces_driver_no_double() {
    // Reconnecting a group input must replace the existing driver (single-
    // driver), not append a second line. The existing `grp.inp = a.value` line
    // is matched by its as-written endpoints and rewritten in place.
    let src = "a = Text { value: \"x\" }\nc = Text { value: \"y\" }\ngrp = Group(inp: String) -> () {\n  t = Debug\n  t.data = self.inp\n}\ngrp.inp = a.value\n";
    let out = apply(src, vec![EditOp::AddEdge {
        source: "c".into(), source_port: "value".into(), target: "grp".into(), target_port: "inp".into(), scope_group: None, path: vec![],
    }]);
    assert!(out.contains("grp.inp = c.value"), "new driver present: {out}");
    assert!(!out.contains("grp.inp = a.value"), "old driver replaced (no double): {out}");
    // Exactly one driver of grp.inp.
    assert_eq!(out.matches("grp.inp =").count(), 1, "single driver: {out}");
}

#[test]
fn add_edge_replaces_existing_driver() {
    let src = "a = Text {\n  value: \"x\"\n}\nc = Text {\n  value: \"y\"\n}\nb = Debug\nb.data = a.value\n";
    let out = apply(src, vec![EditOp::AddEdge {
        source: "c".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None, path: vec![],
    }]);
    assert!(out.contains("b.data = c.value"), "{out}");
    assert!(!out.contains("b.data = a.value"), "old driver removed: {out}");
}

#[test]
fn rename_group_updates_header_and_refs() {
    let src = "grp = Group(inp: String) -> (outp: String) {\n  t = Text { value: \"x\" }\n  self.outp = t.value\n}\nd = Debug\nd.data = grp.outp\n";
    let out = apply(src, vec![EditOp::RenameGroup { group: "grp".into(), new_label: "proc".into() }]);
    assert!(out.contains("proc = Group"), "header renamed: {out}");
    assert!(out.contains("d.data = proc.outp"), "ref renamed: {out}");
    assert!(!out.contains("grp"), "no stale grp: {out}");
}

/// A gathered value names the renamed group among other things, nested in
/// the value, from a scope the name resolves through; each name follows the
/// rename and the rest of the value stays as written. A same-named member
/// of the gathering group shadows the renamed one and is left alone.
#[test]
fn rename_group_rewrites_the_names_inside_a_gathered_value() {
    let src = "screen = Group() -> (*tools: List[String]) {\n  self.tools = [\"a\"]\n}\n\
outer = Group() -> (*tools: List[String]) {\n  inner = Group() -> (*tools: List[String], *one: String) {\n    self.tools = [...screen.tools, \"screen.tools\"]\n    self.one = { \"from\": screen.tools }\n  }\n  self.tools = inner.tools\n}\n\
shadow = Group() -> (*tools: List[String]) {\n  screen = Group() -> (*tools: List[String]) {\n    self.tools = []\n  }\n  self.tools = [...screen.tools]\n}\n";
    let out = apply(src, vec![EditOp::RenameGroup { group: "screen".into(), new_label: "display".into() }]);
    parse_ok(&out);
    assert!(out.contains("self.tools = [...display.tools, \"screen.tools\"]"), "list name renamed, string kept: {out}");
    assert!(out.contains("self.one = { \"from\": display.tools }"), "object name renamed: {out}");
    assert!(out.contains("  self.tools = [...screen.tools]\n}"), "the shadowing member is not the renamed group: {out}");
}

#[test]
fn rename_group_by_scoped_id_disambiguates_same_local_label() {
    // CONTRACT: RenameGroup carries the group's SCOPED id, so a group is identified
    // unambiguously even when two groups share a local label in different scopes.
    // Here `Inner` exists under both `A` and `B`; renaming A.Inner must rename ONLY
    // that one (the old bare-label op would have hit AmbiguousId and refused).
    let src = "A = Group() -> () {\n  Inner = Group() -> () {\n    d = Debug {}\n  }\n}\nB = Group() -> () {\n  Inner = Group() -> () {\n    e = Debug {}\n  }\n}\n";
    let out = apply(src, vec![EditOp::RenameGroup { group: "A.Inner".into(), new_label: "Renamed".into() }]);
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "A.Renamed"), "A.Inner renamed to A.Renamed: {out}");
    assert!(p.nodes.iter().any(|n| n.id == "B.Inner"), "B.Inner untouched: {out}");
    assert!(!p.nodes.iter().any(|n| n.id == "A.Inner"), "no stale A.Inner: {out}");
}

#[test]
fn update_group_ports_by_scoped_id_disambiguates_same_local_label() {
    // Same scoped-id contract for UpdateGroupPorts: editing ports on A.Inner when a
    // B.Inner also exists must resolve to exactly A.Inner, not error as ambiguous.
    let src = "A = Group() -> () {\n  Inner = Group() -> () {\n    d = Debug {}\n  }\n}\nB = Group() -> () {\n  Inner = Group() -> () {\n    e = Debug {}\n  }\n}\n";
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "A.Inner".into(),
        inputs: vec![PortSig { name: "x".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![],
    }]);
    parse_ok(&out);
    // A.Inner's header gained the input at its OWN (2-space) indent; B.Inner empty.
    // (No `-> ()` is emitted for an empty output clause.)
    assert_eq!(out, "A = Group() -> () {\n  Inner = Group(x: String) {\n    d = Debug {}\n  }\n}\nB = Group() -> () {\n  Inner = Group() -> () {\n    e = Debug {}\n  }\n}\n", "A.Inner got the port at its own indent, B.Inner untouched: {out}");
}

#[test]
fn set_group_description_inserts_as_first_body_line() {
    // A group's description is a plain `# ...` comment as its first body line.
    let src = "g = Group() -> () {\n  t = Text { value: \"x\" }\n}\n";
    let out = apply(src, vec![EditOp::SetGroupDescription { group: "g".into(), description: Some("does things".into()) }]);
    assert!(out.contains("# does things"), "{out}");
    parse_ok(&out);
    // it is the FIRST body line (before the child)
    let desc_pos = out.find("# does things").unwrap();
    let child_pos = out.find("t = Text").unwrap();
    assert!(desc_pos < child_pos, "description precedes the first child: {out}");
}

#[test]
fn set_group_description_on_inline_body_does_not_swallow_close_brace() {
    // Regression: adding a description to an inline `{}` group (the exact shape
    // AddGroup produces) inserted the `# ...` comment after the `{` but left the
    // `}` on the comment line, so the comment SWALLOWED the brace
    // (`# hello}` is one comment) and the group was left unclosed. The body must
    // be opened so the `}` drops to its own line.
    let out = apply("g = Group() -> () {}\n",
        vec![EditOp::SetGroupDescription { group: "g".into(), description: Some("hello".into()) }]);
    assert!(out.contains("# hello"), "{out}");
    parse_ok(&out); // brace-balance check would fail on the swallowed `}`
    // A follow-up edit into the now-well-formed body works.
    let out2 = apply(&out, vec![EditOp::AddNode { id: "n".into(), node_type: "Debug".into(), parent_group: Some("g".into()) }]);
    parse_ok(&out2);
    assert!(out2.contains("n = Debug"), "child added into the group: {out2}");
}

#[test]
fn batch_is_atomic_and_sequential() {
    // remove-then-add edge in one batch (the classic chain) lands correctly.
    let src = "a = Text {\n  value: \"x\"\n}\nc = Text {\n  value: \"y\"\n}\nb = Debug\nb.data = a.value\n";
    let out = apply(src, vec![
        EditOp::RemoveEdge { source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None },
        EditOp::AddEdge { source: "c".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None, path: vec![] },
    ]);
    assert!(out.contains("b.data = c.value"), "{out}");
}

#[test]
fn add_node_into_group() {
    let src = "grp = Group() -> () {\n  t = Text { value: \"x\" }\n}\n";
    let out = apply(src, vec![EditOp::AddNode { id: "d".into(), node_type: "Debug".into(), parent_group: Some("grp".into()) }]);
    parse_ok(&out);
    assert!(out.contains("d = Debug {}"), "{out}");
    let d_line = out.lines().find(|l| l.contains("d = Debug")).unwrap();
    assert!(d_line.starts_with("  "), "indented inside group: {d_line:?}");
}

#[test]
fn add_and_remove_group() {
    let src = "t = Text { value: \"x\" }\n";
    let added = apply(src, vec![EditOp::AddGroup { label: "grp".into(), parent_group: None }]);
    assert!(added.contains("grp = Group() -> () {}"), "{added}");
    parse_ok(&added);
    let removed = apply(&added, vec![EditOp::RemoveGroup { group: "grp".into() }]);
    assert!(!removed.contains("grp = Group"), "{removed}");
}

#[test]
fn move_node_into_group_then_out() {
    let src = "grp = Group() -> () {\n  x = Text { value: \"a\" }\n}\nt = Text { value: \"b\" }\n";
    let moved_in = apply(src, vec![EditOp::MoveNodeScope { node: "t".into(), target_group: Some("grp".into()) }]);
    parse_ok(&moved_in);
    // t now lives inside grp (the grp.t scoped id exists after re-parse).
    let p = structure(&moved_in);
    assert!(p.nodes.iter().any(|n| n.id == "grp.t"), "t moved into grp: {moved_in}");
}

#[test]
fn move_into_current_scope_is_a_noop_not_a_self_collision() {
    // CONTRACT: the editor identifies both the moved decl and the target group by
    // their SCOPED id (never a bare label). A move into the scope a decl already
    // lives in is a no-op: source unchanged, no error. (The old label-based op made
    // the no-op guard compare a bare target against a scoped parent path, so at
    // nesting depth >= 2 the guard misfired and the no-op move ran destructively,
    // see `move_into_current_scope_depth2_is_a_clean_noop` below.)
    let nested = apply(
        "myGroup2 = Group() -> () {\n  myGroup = Group() -> () {\n    debug4 = Debug {}\n  }\n}\n",
        vec![EditOp::MoveGroupScope { group: "myGroup2.myGroup".into(), target_group: Some("myGroup2".into()) }],
    );
    assert_eq!(nested, "myGroup2 = Group() -> () {\n  myGroup = Group() -> () {\n    debug4 = Debug {}\n  }\n}\n", "no-op move leaves source unchanged: {nested:?}");
    parse_ok(&nested);

    let root = apply(
        "a = Debug {}\nb = Debug {}\n",
        vec![EditOp::MoveNodeScope { node: "a".into(), target_group: None }],
    );
    assert_eq!(root, "a = Debug {}\nb = Debug {}\n", "no-op move to current (root) scope unchanged: {root:?}");
    parse_ok(&root);

    // A GENUINE collision (a DIFFERENT decl with the same local id already in the
    // target) must still fail loud, not be swallowed as a no-op.
    let err = apply_edits(
        "g = Group() -> () {\n  d = Debug {}\n}\nd = Debug {}\n",
        "Untitled",
        &[EditOp::MoveNodeScope { node: "d".into(), target_group: Some("g".into()) }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::DuplicateId(_)), "real same-id collision still errors: {err:?}");
}

#[test]
fn move_into_current_scope_depth2_is_a_clean_noop() {
    // Regression for the depth-2 corruption: a node TWO levels deep, "moved" into
    // the scope it already lives in (target = the SCOPED id of its current parent).
    // The old bare-label op compared "myGroup" (bare) against "myGroup2.myGroup"
    // (scoped parent), never matched, and the no-op move ran, mangling indentation
    // and braces. With scoped-id targets the no-op guard matches exactly: unchanged.
    let src = "myGroup2 = Group() -> () {\n  myGroup = Group() -> () {\n    debug4 = Debug {}\n  }\n}\n";
    let out = apply(src, vec![EditOp::MoveNodeScope { node: "myGroup2.myGroup.debug4".into(), target_group: Some("myGroup2.myGroup".into()) }]);
    assert_eq!(out, src, "depth-2 no-op must leave source byte-identical (no indent/brace corruption): {out:?}");
    parse_ok(&out);
}

#[test]
fn move_node_out_one_level_at_depth2() {
    // A real depth-2 move: debug4 from myGroup2.myGroup out to myGroup2 (target
    // = the scoped id of myGroup2). Confirms the scoped-target contract relocates
    // correctly, not just no-ops.
    let src = "myGroup2 = Group() -> () {\n  myGroup = Group() -> () {\n    debug4 = Debug {}\n  }\n}\n";
    let out = apply(src, vec![EditOp::MoveNodeScope { node: "myGroup2.myGroup.debug4".into(), target_group: Some("myGroup2".into()) }]);
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "myGroup2.debug4"), "debug4 moved up to myGroup2: {out}");
    assert!(!p.nodes.iter().any(|n| n.id == "myGroup2.myGroup.debug4"), "no longer in inner group: {out}");
}

#[test]
fn move_node_into_single_line_empty_group() {
    // A freshly-added group is `grp = Group() -> () {}` (one line, inline `{}`).
    // Moving a node into it must split the body open and nest the node INSIDE,
    // not splice it above the header. Regression: the inline `{}` case put the
    // node before the group line, leaving an orphan and an empty group.
    let src = "grp = Group() -> () {}\nt = Text { value: \"b\" }\n";
    let moved = apply(src, vec![EditOp::MoveNodeScope { node: "t".into(), target_group: Some("grp".into()) }]);
    parse_ok(&moved);
    let p = structure(&moved);
    assert!(p.nodes.iter().any(|n| n.id == "grp.t"), "t must nest inside grp: {moved}");
    // The node must not survive at top level (that would be the orphan bug).
    assert!(!p.nodes.iter().any(|n| n.id == "t"), "no top-level orphan t: {moved}");
}


#[test]
fn move_node_into_group_with_multiline_signature() {
    // A group with a multi-line port signature ending in an inline `{}` spans
    // several lines, but its body is still inline. The insertion must split the
    // `{}` open and nest the node inside, NOT splice it into the signature.
    let src = "grp = Group(\n  a: String\n) -> () {}\nt = Text { value: \"b\" }\n";
    let moved = apply(src, vec![EditOp::MoveNodeScope { node: "t".into(), target_group: Some("grp".into()) }]);
    parse_ok(&moved);
    let p = structure(&moved);
    assert!(p.nodes.iter().any(|n| n.id == "grp.t"), "t must nest inside grp: {moved}");
    assert!(!p.nodes.iter().any(|n| n.id == "t"), "no top-level orphan t: {moved}");
}

#[test]
fn update_node_ports_rewrites_signature() {
    let src = "g = Group() -> () {\n  x = Text { value: \"a\" }\n}\n";
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "g".into(),
        inputs: vec![PortSig { name: "inp".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![PortSig { name: "outp".into(), required: true, port_type: ("String".into()), metadata: false }],
    }]);
    assert!(out.contains("g = Group(inp: String) -> (outp: String)"), "{out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_on_node_with_body_preserves_body() {
    // Regression: rewriting a NODE's ports must replace the signature in place
    // and keep the body, not prepend a second `id = Type` (which parsed clean as
    // two nodes and shipped corrupted source). parse_ok now asserts no header
    // carries two `=`.
    let src = "n = Text {\n  value: \"x\"\n}\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "inp".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![],
        removed_inputs: vec![],
        removed_outputs: vec![],
    }]);
    assert!(out.contains("n = Text(inp: String)"), "signature rewritten: {out}");
    assert!(out.contains("value: \"x\""), "body preserved: {out}");
    assert_eq!(out.matches("Text").count(), 1, "no duplicated Type head: {out}");
    parse_ok(&out);
}


#[test]
fn update_node_ports_writes_only_the_custom_surface_and_spares_catalog_wires() {
    // A polluted header (the editor once restated the node type's whole
    // signature) shrinks to the custom surface on the next port edit, and a
    // wire to a port that merely LEFT the header survives: the catalog still
    // provides that port at enrich, and only `removed_*` kills a wire.
    let src = "n = Text(value: String) -> (value: String)\nd = Debug { }\nd.data = n.value\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![],
        outputs: vec![PortSig { name: "extra".into(), required: true, port_type: ("String".into()), metadata: false }],
        removed_inputs: vec![],
        removed_outputs: vec![],
    }]);
    assert!(out.contains("(extra: String)"), "header is the custom surface only: {out}");
    assert!(!out.contains("value: String)"), "restated catalog ports left the header: {out}");
    assert!(out.contains("d.data = n.value"), "catalog port's wire survives: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_drops_connections_on_removed_ports() {
    // Deleting a port must take its wires with it: a leftover
    // `x.y = n.removed` fails validation on the next build (the exact bug:
    // deleting the python node's `stop` output left
    // `self.done = execPython1.stop` behind). For a NODE the removal is
    // EXPLICIT (`removed_outputs`): the header is not the whole surface,
    // so absence from the signature alone must not kill a wire.
    let src = "n = Text() -> (kept: String, removed: String)\nd = Debug { }\nd.data = n.removed\nd2 = Debug { }\nd2.data = n.kept\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![],
        outputs: vec![PortSig { name: "kept".into(), required: true, port_type: ("String".into()), metadata: false }],
        removed_inputs: vec![],
        removed_outputs: vec!["removed".into()],
    }]);
    assert!(!out.contains("n.removed"), "wire on the removed port must die: {out}");
    assert!(out.contains("d2.data = n.kept"), "wire on the kept port survives: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_drops_every_fanout_wire_of_a_removed_output() {
    // An output port fans out to many targets; removing the port must drop
    // EVERY wire it feeds, while a sibling port's fan-out is untouched.
    let src = "n = Text() -> (kept: String, removed: String)\nd1 = Debug { }\nd1.data = n.removed\nd2 = Debug { }\nd2.data = n.removed\nd3 = Debug { }\nd3.data = n.removed\nk1 = Debug { }\nk1.data = n.kept\nk2 = Debug { }\nk2.data = n.kept\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![],
        outputs: vec![PortSig { name: "kept".into(), required: true, port_type: ("String".into()), metadata: false }],
        removed_inputs: vec![],
        removed_outputs: vec!["removed".into()],
    }]);
    assert!(!out.contains("n.removed"), "all three fan-out wires must die: {out}");
    assert_eq!(out.matches("= n.kept").count(), 2, "both kept-port wires survive: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_drops_incoming_connection_on_removed_input() {
    let src = "src1 = Text() -> (value: String)\nn = Text(a: String, b: String)\nn.a = src1.value\nn.b = src1.value\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "a".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![],
        removed_inputs: vec!["b".into()],
        removed_outputs: vec![],
    }]);
    assert!(!out.contains("n.b ="), "incoming wire on the removed input must die: {out}");
    assert!(out.contains("n.a = src1.value"), "kept input's wire survives: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_drops_body_driver_on_removed_input() {
    // A wire can live INSIDE the node's braces (`b: src.value`); the
    // parent-scope sweep never sees it, and left behind it re-creates
    // the port through the config key on the next enrich.
    let src = "src1 = Text() -> (value: String)\nn = Text(a: String, b: String) {\n  b: src1.value\n}\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "a".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![],
        removed_inputs: vec!["b".into()],
        removed_outputs: vec![],
    }]);
    assert!(!out.contains("src1.value") || !out.contains("b:"), "body driver on the removed input must die: {out}");
    assert!(!out.contains("b: src1.value"), "body driver line gone: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_round_trips_an_unparseable_declared_type() {
    // The parser keeps a typo'd type as recoverable (the port's own type
    // variable + a squiggle), so a gesture on such a node round-trips the verbatim
    // spelling: refusing it would block the whole gesture, rewriting it
    // would erase the author's text and the diagnostic pointing at it.
    let src = "n = Debug(data?: Strng)\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "data".into(), required: false, port_type: ("Strng".into()), metadata: false }],
        outputs: vec![PortSig { name: "extra".into(), required: true, port_type: ("String".into()), metadata: false }],
        removed_inputs: vec![],
        removed_outputs: vec![],
    }]);
    assert!(out.contains("data?: Strng"), "the typo survives verbatim: {out}");
    assert!(out.contains("extra: String"), "the unrelated gesture lands: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_keeps_a_bare_declared_port_bare() {
    // A declared port with no annotation (`(x)`) has the empty declared
    // spelling; a header rewrite writes it back as the bare name, never
    // dropped as undeclared and never given a type the author did not write.
    let src = "n = Text(x?)\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "x".into(), required: false, port_type: ("".into()), metadata: false }],
        outputs: vec![PortSig { name: "extra".into(), required: true, port_type: ("String".into()), metadata: false }],
        removed_inputs: vec![],
        removed_outputs: vec![],
    }]);
    assert!(out.contains("Text(x?) ->"), "bare port written back bare, not dropped: {out}");
    assert!(!out.contains("x?:"), "no type written for a port declared without one: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_refuses_a_header_breaking_type() {
    // Leniency stops where the string would change the HEADER's shape
    // (an unbracketed comma splits into a second port).
    let src = "n = Debug(data: String)\n";
    let err = apply_err(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "data".into(), required: false, port_type: ("String, fake: T".into()), metadata: false }],
        outputs: vec![],
        removed_inputs: vec![],
        removed_outputs: vec![],
    }]);
    assert!(err.contains("not a valid type"), "structure-breaking type refused: {err}");
    // The header lexer nests on `[...]` and `{...}`, so a comma or a
    // paren OUTSIDE them splits the port list on reparse whether or not
    // the spelling is a legal type (`Fn(Int)` reads back as a port
    // `Int`; a parenthesized union, a legal type, into phantom ports:
    // verified against the real parser). A bracket closed by the wrong
    // kind would send the lexer's balanced scan to end of file.
    for bad in ["Fn(Int)", "(String | Number)", "Dict[String}", "{a: String]"] {
        let err = apply_err(src, vec![EditOp::UpdateNodePorts {
            node: "n".into(),
            inputs: vec![PortSig { name: "data".into(), required: false, port_type: (bad.into()), metadata: false }],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        }]);
        assert!(err.contains("not a valid type"), "{bad}: {err}");
    }
}

#[test]
fn update_node_ports_carries_braces_the_header_can_hold() {
    // Braces nest like brackets (only a comma or a paren outside
    // `[...]`/`{...}` splits a port), so a record alias, a two-field
    // record and a brace inside brackets round-trip unchanged; refusing
    // them would block every gesture on a node whose header already
    // spells one.
    for ok in ["Rec={a: String}", "{a: String, b: Number}", "Dict[String, {a: String}]", "Rec{a,b}"] {
        let src = "n = Debug(data: String, other: String)\n";
        let out = apply(src, vec![EditOp::UpdateNodePorts {
            node: "n".into(),
            inputs: vec![
                PortSig { name: "data".into(), required: true, port_type: ok.into(), metadata: false },
                PortSig { name: "other".into(), required: true, port_type: "String".into(), metadata: false },
            ],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        }]);
        assert!(out.contains(&format!("data: {ok}")), "{ok} round-trips: {out}");
        parse_ok(&out);
    }
}

#[test]
fn update_node_ports_wire_shape() {
    // Cross-process op: pin the camelCase keys, and that the removal
    // lists are REQUIRED (a missing one is refused, never read as
    // "sweep nothing", which would strand a deleted port's wires).
    let op: EditOp = serde_json::from_str(
        r#"{"op":"update_node_ports","node":"n","inputs":[],"outputs":[],"removedInputs":["b"],"removedOutputs":[]}"#,
    ).unwrap();
    let EditOp::UpdateNodePorts { removed_inputs, removed_outputs, .. } = &op else {
        panic!("wrong variant");
    };
    assert_eq!(removed_inputs, &vec!["b".to_string()]);
    assert!(removed_outputs.is_empty());
    let missing = serde_json::from_str::<EditOp>(
        r#"{"op":"update_node_ports","node":"n","inputs":[],"outputs":[],"removedInputs":["b"]}"#,
    );
    assert!(missing.is_err(), "a missing removal list is refused, not defaulted");
    let no_required = serde_json::from_str::<EditOp>(
        r#"{"op":"update_node_ports","node":"n","inputs":[{"name":"a","portType":"String"}],"outputs":[],"removedInputs":[],"removedOutputs":[]}"#,
    );
    assert!(no_required.is_err(), "a sig without `required` is refused, never read as required");
    let empty = EditOp::UpdateNodePorts {
        node: "n".into(), inputs: vec![], outputs: vec![],
        removed_inputs: vec![], removed_outputs: vec![],
    };
    let json = serde_json::to_string(&empty).unwrap();
    assert!(json.contains("\"removedInputs\":[]") && json.contains("\"removedOutputs\":[]"), "empty lists still written: {json}");
}

#[test]
fn update_node_ports_sweeps_wires_of_any_removed_name() {
    // The removal list is TRUSTED: whether a name may be removed at all
    // is catalog knowledge only the editor holds (it hides the gesture
    // for catalog ports and reverts overrides instead of removing
    // them), so this layer sweeps exactly what it is told to.
    let src = "n = Text() -> (custom: String)\nd = Debug { }\nd.data = n.custom\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![], outputs: vec![],
        removed_inputs: vec![], removed_outputs: vec!["custom".into()],
    }]);
    assert!(!out.contains("n.custom"), "the removed port's wire dies: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_drops_another_nodes_body_read_of_a_removed_output() {
    // A removed OUTPUT can be read from inside another node's braces;
    // that reference must die with the port or the next parse
    // resurrects a wire the canvas already dropped.
    let src = "n = Text() -> (custom: String)\nd = Debug { data: n.custom }\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![], outputs: vec![],
        removed_inputs: vec![], removed_outputs: vec!["custom".into()],
    }]);
    assert!(!out.contains("n.custom"), "the braces-endpoint read dies: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_removes_a_config_created_port() {
    // `notes` exists only through its config key (no header entry); the
    // removal sweeps its wires and is legal, the key's own line dies
    // through the editor's paired RemoveConfig.
    let src = "src1 = Text() -> (value: String)\nn = Text {\n  notes: \"x\"\n}\nd = Debug { }\nd.data = src1.value\nn.notes = src1.value\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![], outputs: vec![],
        removed_inputs: vec!["notes".into()], removed_outputs: vec![],
    }]);
    assert!(!out.contains("n.notes = src1.value"), "the wire dies: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_ignores_an_unwired_unknown_removed_name() {
    // Idempotent: nothing declares or wires `ghost`, so there is
    // nothing to do and the edit succeeds unchanged.
    let src = "n = Text(a: String)\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "a".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![],
        removed_inputs: vec!["ghost".into()], removed_outputs: vec![],
    }]);
    assert!(out.contains("n = Text(a: String)"), "unchanged: {out}");
}

#[test]
fn update_node_ports_keeps_config_origin_lines() {
    // `n.key = "value"` shares the connection SYNTAX but is a config field
    // (one endpoint); the dangling-wire sweep must never eat it.
    // The removed name COLLIDES with the config key: without the
    // config-origin guard the sweep would eat the fill line.
    let src = "n = Text(value: String)\nn.value = \"hello\"\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![],
        outputs: vec![],
        removed_inputs: vec!["value".into()],
        removed_outputs: vec![],
    }]);
    assert!(out.contains("n.value = \"hello\""), "config-origin line survives: {out}");
    parse_ok(&out);
}

#[test]
fn update_group_ports_drops_self_wiring_on_removed_ports() {
    // Inside the body, `self` direction flips: `self.out = child.x` writes an
    // OUTPUT, `child.y = self.in` reads an INPUT. Removing either port must
    // drop its boundary wiring; the kept port's wiring survives.
    let src = "g = Group(inp: String) -> (outp: String, gone: String) {\n  x = Text(v: String) -> (value: String)\n  x.v = self.inp\n  self.outp = x.value\n  self.gone = x.value\n}\n";
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "g".into(),
        inputs: vec![PortSig { name: "inp".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![PortSig { name: "outp".into(), required: true, port_type: ("String".into()), metadata: false }],
    }]);
    assert!(!out.contains("self.gone"), "removed output's boundary wiring must die: {out}");
    assert!(out.contains("self.outp = x.value"), "kept output wiring survives: {out}");
    assert!(out.contains("x.v = self.inp"), "kept input wiring survives: {out}");
    parse_ok(&out);
}

#[test]
fn update_loop_ports_keeps_reserved_done_and_index() {
    // A Loop's implicit `self.done` (write) and `self.index` (read) are
    // reserved ports OUTSIDE the signature; the sweep must not treat them as
    // dangling. Removing the loop's `stop`-feeding output elsewhere is what
    // the gesture does; here we shrink the signature and assert the implicit
    // wiring survives while a removed iter input's wiring dies.
    let src = "l = Loop(items: List[String], extra: String) -> (acc: String) {\n  over: [\n  \"items\"\n]\n  x = Text(v: String, n: Number, e: String) -> (value: String, stop: Boolean)\n  x.v = self.items\n  x.n = self.index\n  x.e = self.extra\n  self.acc = x.value\n  self.done = x.stop\n}\nl2 = Debug { }\nl2.data = l.acc\n";
    let out = apply(src, vec![EditOp::UpdateLoopPorts {
        loop_id: "l".into(),
        inputs: vec![PortSig { name: "items".into(), required: true, port_type: ("List[String]".into()), metadata: false }],
        outputs: vec![PortSig { name: "acc".into(), required: true, port_type: ("String".into()), metadata: false }],
    }]);
    assert!(out.contains("self.done = x.stop"), "reserved self.done survives: {out}");
    assert!(out.contains("x.n = self.index"), "reserved self.index survives: {out}");
    assert!(!out.contains("self.extra"), "removed input's boundary wiring must die: {out}");
    assert!(out.contains("x.v = self.items"), "kept over-port wiring survives: {out}");
    assert!(out.contains("l2.data = l.acc"), "outer leg on a kept port survives: {out}");
    parse_ok(&out);
}

#[test]
fn carry_to_gather_batch_drops_the_carry_input_and_its_wires() {
    // The editor's "Make gather output" gesture: one batch flipping the carry
    // list AND removing the paired input from the signature. The input's
    // wires (the parent-scope seed, the body's `self.acc` read) die with it;
    // the gather output's wiring survives.
    let src = "seed = Text() -> (value: Number)\nl = Loop(acc: Number, items: List[Number]) -> (acc: Number) {\n  over: [\n  \"items\"\n]\n  carry: [\n  \"acc\"\n]\n  x = Text(v: Number, a: Number) -> (acc: Number)\n  x.v = self.items\n  x.a = self.acc\n  self.acc = x.acc\n}\nl.acc = seed.value\nd = Debug { }\nd.data = l.acc\n";
    let out = apply(src, vec![
        EditOp::SetLoopConfig { loop_id: "l".into(), key: "carry".into(), value: "[]".into() },
        EditOp::UpdateLoopPorts {
            loop_id: "l".into(),
            inputs: vec![PortSig { name: "items".into(), required: true, port_type: ("List[Number]".into()), metadata: false }],
            outputs: vec![PortSig { name: "acc".into(), required: true, port_type: ("Number".into()), metadata: false }],
        },
    ]);
    assert!(!out.contains("l.acc = seed.value"), "the carry input's seed wire must die: {out}");
    assert!(!out.contains("x.a = self.acc"), "the body read of the carry input must die: {out}");
    assert!(out.contains("self.acc = x.acc"), "the gather output's boundary wiring survives: {out}");
    assert!(out.contains("d.data = l.acc"), "the outer leg on the output survives: {out}");
    assert!(out.contains("x.v = self.items"), "the over port's wiring survives: {out}");
    parse_ok(&out);
}

#[test]
fn update_loop_ports_keeps_wires_of_a_surviving_carry() {
    // A carry input is SYNTHESIZED (not in the signature); a ports update on
    // the loop must not sweep its wires while the carry list still pairs it
    // with an output. Here the signature never declares `acc` as input, yet
    // its seed wire and body read survive an unrelated ports rewrite.
    let src = "seed = Text() -> (value: Number)\nl = Loop(items: List[Number]) -> (acc: Number) {\n  over: [\n  \"items\"\n]\n  carry: [\n  \"acc\"\n]\n  x = Text(v: Number, a: Number) -> (acc: Number)\n  x.v = self.items\n  x.a = self.acc\n  self.acc = x.acc\n}\nl.acc = seed.value\n";
    let out = apply(src, vec![EditOp::UpdateLoopPorts {
        loop_id: "l".into(),
        inputs: vec![PortSig { name: "items".into(), required: true, port_type: ("List[Number]".into()), metadata: false }],
        outputs: vec![PortSig { name: "acc".into(), required: true, port_type: ("Number".into()), metadata: false }],
    }]);
    assert!(out.contains("l.acc = seed.value"), "surviving carry's seed wire stays: {out}");
    assert!(out.contains("x.a = self.acc"), "surviving carry's body read stays: {out}");
    parse_ok(&out);
}

#[test]
fn update_node_ports_drops_inline_expr_wire_on_removed_input() {
    // An inline-expr RHS (`n.a = Text{...}.value`) is a wire with ONE endpoint,
    // not a config-origin line; removing its input port must take it with the
    // port (the s_id.is_none early-return previously kept it, then validation
    // failed on the next build). A kept input's inline-expr wire survives.
    let src = "n = Debug(a: String, b: String)\nn.a = Upper { text: \"x\" }.out\nn.b = Upper { text: \"y\" }.out\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(),
        inputs: vec![PortSig { name: "a".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![],
        removed_inputs: vec!["b".into()],
        removed_outputs: vec![],
    }]);
    assert!(!out.contains("n.b ="), "inline-expr wire on the removed input must die: {out}");
    assert!(out.contains("n.a = Upper { text: \"x\" }.out"), "inline-expr wire on the kept input survives: {out}");
    parse_ok(&out);
}

#[test]
fn add_edge_inside_loop_body_replaces_existing_driver() {
    // add_edge in a Loop body must REMOVE the existing driver of the target port
    // (one driver per input), exactly as in a Group body. A Group-only scope
    // resolver in find_connection silently failed the removal and appended a
    // SECOND driver line (two drivers on one port).
    let src = "l = Loop(items: List[String]) -> (acc: String) {\n  over: [\n  \"items\"\n]\n  a = Text() -> (value: String)\n  b = Text() -> (value: String)\n  x = Text(v: String) -> (value: String)\n  x.v = a.value\n  self.acc = x.value\n}\n";
    let out = apply(src, vec![EditOp::AddEdge {
        scope_group: Some("l".into()), path: vec![],
        source: "b".into(), source_port: "value".into(),
        target: "x".into(), target_port: "v".into(),
    }]);
    assert_eq!(out.matches("x.v =").count(), 1, "exactly one driver on x.v after re-drive: {out}");
    assert!(out.contains("x.v = b.value"), "the new driver replaced the old: {out}");
    assert!(!out.contains("x.v = a.value"), "the old driver was removed: {out}");
    parse_ok(&out);
}

#[test]
fn remove_edge_inside_loop_body_finds_the_wire() {
    // remove_edge in a Loop body must resolve its scope as a Loop, not error out
    // on a Group kind-mismatch (which would surface ConnectionNotFound).
    let src = "l = Loop(items: List[String]) -> (acc: String) {\n  over: [\n  \"items\"\n]\n  a = Text() -> (value: String)\n  x = Text(v: String) -> (value: String)\n  x.v = a.value\n  self.acc = x.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        scope_group: Some("l".into()),
        source: "a".into(), source_port: "value".into(),
        target: "x".into(), target_port: "v".into(),
    }]);
    assert!(!out.contains("x.v = a.value"), "the loop-body wire was removed: {out}");
    assert!(out.contains("self.acc = x.value"), "unrelated loop wiring stays: {out}");
    parse_ok(&out);
}

#[test]
fn update_group_ports_on_anonymous_root_sweeps_self_wiring() {
    // An anonymous root group (no `name =`) has no local id, so it can't be
    // named by a parent leg; the parent-scope sweep is skipped, but its own
    // `self.<port>` boundary wiring is still swept when a port is removed.
    let src = "Group(raw: String) -> (outp: String, gone: String) {\n  t = Text(v: String) -> (value: String)\n  t.v = self.raw\n  self.outp = t.value\n  self.gone = t.value\n}\n";
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "Untitled".into(),
        inputs: vec![PortSig { name: "raw".into(), required: true, port_type: ("String".into()), metadata: false }],
        outputs: vec![PortSig { name: "outp".into(), required: true, port_type: ("String".into()), metadata: false }],
    }]);
    assert!(!out.contains("self.gone"), "removed output's boundary wiring dies on an anon root: {out}");
    assert!(out.contains("self.outp = t.value"), "kept output wiring survives: {out}");
    assert!(out.contains("t.v = self.raw"), "kept input wiring survives: {out}");
    parse_ok(&out);
}

#[test]
fn add_edge_allows_an_outer_ref_from_inside_a_group() {
    // Weft connections may reference an OUTER node (the lowering's outward
    // scoping rule); the editor must accept an edge inside `g` whose source is
    // a top-level node with no `g.`-scoped namesake.
    let src = "a = Text() -> (value: String)\ng = Group() -> () {\n  sink = Debug { }\n}\n";
    let out = apply(src, vec![EditOp::AddEdge {
        scope_group: Some("g".into()), path: vec![],
        source: "a".into(), source_port: "value".into(),
        target: "sink".into(), target_port: "data".into(),
    }]);
    assert!(out.contains("sink.data = a.value"), "outer-ref edge added: {out}");
    parse_ok(&out);
}

#[test]
fn add_edge_rejects_a_dotted_endpoint_ref() {
    // An endpoint id must be a single segment; a dotted ref would author a
    // 3-segment endpoint the grammar silently truncates (mis-wiring). The
    // edit refuses it loudly instead.
    let src = "g = Group() -> () {\n  inner = Text() -> (value: String)\n}\nsink = Debug { }\n";
    let err = apply_edits(src, "Untitled", &[EditOp::AddEdge {
        scope_group: None, path: vec![],
        source: "g.inner".into(), source_port: "value".into(),
        target: "sink".into(), target_port: "data".into(),
    }]);
    assert!(err.is_err(), "a dotted endpoint ref must be refused: {err:?}");
}

#[test]
fn add_edge_rejects_an_intermediate_ancestor_ref() {
    // Connection scoping is TWO probes: immediate-scope child, else bare
    // top-level. There is NO intermediate-ancestor resolution. A ref `y`
    // inside `outer.inner` must NOT resolve to `outer.y` (the compiler would
    // leave the authored `sink.data = y.value` dangling), so the edit refuses.
    let src = "outer = Group() -> () {\n  y = Text() -> (value: String)\n  inner = Group() -> () {\n    sink = Debug { }\n  }\n}\n";
    let err = apply_edits(src, "Untitled", &[EditOp::AddEdge {
        scope_group: Some("outer.inner".into()), path: vec![],
        source: "y".into(), source_port: "value".into(),
        target: "sink".into(), target_port: "data".into(),
    }]);
    assert!(err.is_err(), "an intermediate-ancestor ref must be refused: {err:?}");
}

#[test]
fn add_edge_ref_is_scope_local_not_file_wide() {
    // An endpoint ref inside a group is SCOPE-LOCAL: `inner` in scope `g` means
    // `g.inner`. A same-named `inner` at top level must NOT satisfy the
    // endpoint requirement, and the file-wide resolver must not reject the
    // scoped ref as ambiguous because the local name is reused elsewhere.
    let src = "inner = Text() -> (value: String)\ng = Group() -> () {\n  inner = Text() -> (value: String)\n  sink = Debug { }\n}\n";
    let out = apply(src, vec![EditOp::AddEdge {
        scope_group: Some("g".into()), path: vec![],
        source: "inner".into(), source_port: "value".into(),
        target: "sink".into(), target_port: "data".into(),
    }]);
    assert!(out.contains("sink.data = inner.value"), "edge added with scope-local refs: {out}");
    parse_ok(&out);
}

#[test]
fn remove_node_drops_edges_in_other_scopes() {
    // Regression: RemoveNode must drop edges referencing the node in ANY scope,
    // including a child group's body, not only the node's own scope.
    let src = "a = Text { value: \"x\" }\ng = Group() -> () {\n  b = Debug\n  b.data = a.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "a".into() }]);
    assert!(!out.contains("b.data = a.value"), "cross-scope edge to removed node dropped: {out}");
    assert!(!out.contains("a = Text"), "{out}");
    parse_ok(&out);
}

#[test]
fn remove_scoped_node_spares_same_name_other_scope_edges() {
    // Regression: scope-aware matching. Removing `grp.a` must drop only grp.a's
    // edge, never a same-named top-level `a`'s edge.
    let src = "a = Text { value: \"x\" }\nb = Debug\nb.data = a.value\ngrp = Group() -> () {\n  a = Text { value: \"y\" }\n  c = Debug\n  c.data = a.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "grp.a".into() }]);
    assert!(out.contains("b.data = a.value"), "top-level a's edge survives: {out}");
    assert!(!out.contains("c.data = a.value"), "grp.a's edge removed: {out}");
    parse_ok(&out);
}

#[test]
fn rename_group_to_taken_id_fails_loud() {
    // Regression: renaming onto an existing id would make two same-id decls and
    // self-referential edges. Must fail loud instead.
    let src = "d = Debug\ngrp = Group() -> (o: String) {\n  t = Text { value: \"x\" }\n  self.o = t.value\n}\nd.data = grp.o\n";
    let err = apply_edits(src, "Untitled", &[EditOp::RenameGroup { group: "grp".into(), new_label: "d".into() }]).unwrap_err();
    assert!(matches!(err, EditError::DuplicateId(_)), "{err:?}");
}

#[test]
fn move_node_preserves_heredoc_content() {
    // Regression: moving a node with a heredoc must NOT re-indent the heredoc's
    // literal body (only the decl's own layout shifts).
    let src = "g = Group() -> () {}\nt = Code {\n  src: ```\nline1\n  indented\n```\n}\n";
    let out = apply(src, vec![EditOp::MoveNodeScope { node: "t".into(), target_group: Some("g".into()) }]);
    assert!(out.contains("\nline1\n"), "heredoc line 'line1' not re-indented: {out}");
    assert!(out.contains("\n  indented\n"), "heredoc line '  indented' unchanged: {out}");
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "g.t"), "node moved into g: {out}");
}

#[test]
fn unparseable_edit_fails_loud_not_silent() {
    // Targeting a node that doesn't exist is a hard error, never a silent no-op
    // that loses the user's intent.
    let src = "t = Text { value: \"x\" }\n";
    let err = apply_edits(src, "Untitled", &[EditOp::RemoveNode { node: "nope".into() }]).unwrap_err();
    assert!(matches!(err, EditError::NodeNotFound(_)), "{err:?}");
}

#[test]
fn set_config_must_not_clobber_a_wiring_edge() {
    // Regression: a body-settable input port can be driven by EITHER a config
    // value (`b.data = "lit"`, one endpoint) OR a real edge (`b.data = a.value`,
    // two endpoints). SetConfig/RemoveConfig only edit the one-endpoint
    // config-origin form; a real edge into the same port must be left intact, not
    // rewritten into a literal or deleted. The bug was a missing one-endpoint
    // guard in `find_connection_origin_field` (it matched the edge by target).
    let src = "a = Text { value: \"x\" }\nb = Debug\nb.data = a.value\n";
    // SetConfig on the wired port must ADD a config field, never touch the edge.
    let (out, _) = apply_edits(src, "Untitled",
        &[EditOp::SetConfig { node: "b".into(), key: "data".into(), value: "\"lit\"".into(), form: None }]).expect("set config");
    assert!(out.contains("b.data = a.value"), "wiring edge survives SetConfig: {out}");
    parse_ok(&out);
    // RemoveConfig on the wired port must NOT delete the edge.
    let (out2, _) = apply_edits(src, "Untitled",
        &[EditOp::RemoveConfig { node: "b".into(), key: "data".into(), form: None }]).expect("remove config");
    assert!(out2.contains("b.data = a.value"), "wiring edge survives RemoveConfig: {out2}");
    parse_ok(&out2);

    // The genuine config-origin form (one endpoint) is still edited in place.
    let cfg = "b = Debug\nb.data = \"old\"\n";
    let (out3, _) = apply_edits(cfg, "Untitled",
        &[EditOp::SetConfig { node: "b".into(), key: "data".into(), value: "\"new\"".into(), form: None }]).expect("set config-origin");
    assert!(out3.contains("b.data = \"new\"") && !out3.contains("\"old\""), "config-origin edited in place: {out3}");
    parse_ok(&out3);
}

#[test]
fn set_config_never_destroys_an_inline_expression() {
    // An inline-expr RHS (`b.data = Upper{...}.out`) is a node+edge
    // SYNTHESIS. Writing a literal over that key means "replace the
    // driver": the inline node is EXTRACTED as a named orphan (never
    // silently deleted with its subgraph) and the literal takes the
    // slot. RemoveConfig likewise drops the driver but keeps the node.
    let src = "b = Debug\nb.data = Upper { text: \"hi\" }.out\n";
    let (out, _) = apply_edits(src, "Untitled",
        &[EditOp::SetConfig { node: "b".into(), key: "data".into(), value: "\"lit\"".into(), form: None }]).expect("set config");
    parse_ok(&out);
    assert!(out.contains("bData = Upper { text: \"hi\" }"), "the subgraph survives, de-inlined: {out}");
    assert!(compiled_edges(&out).is_empty(), "the literal replaced the wire: {out}");
    let (out2, _) = apply_edits(src, "Untitled",
        &[EditOp::RemoveConfig { node: "b".into(), key: "data".into(), form: None }]).expect("remove config");
    parse_ok(&out2);
    assert!(out2.contains("bData = Upper { text: \"hi\" }"), "the subgraph survives, de-inlined: {out2}");
    assert!(compiled_edges(&out2).is_empty(), "the driver is dropped: {out2}");
}

#[test]
fn edit_inside_anonymous_root_resolves_by_source_id() {
    // Regression (the bug that motivated dropping the relabel pass): a standalone
    // anonymous component file is rendered with its members scoped under the
    // FILENAME-derived id (`MyCleaner.child`). An edit targeting that scoped id
    // must resolve, because the editor resolves against the SAME source id the
    // render used. Before, render renamed `__include_root__` -> `MyCleaner` but
    // the edit path kept the sentinel, so `MyCleaner.child` was "node not found".
    //
    // Two same-local `strip` nodes (one at root, one in a nested group) make the
    // bare local AMBIGUOUS, so resolution can only succeed via the exact scoped
    // id, which proves the source-id prefix is load-bearing (not bare-local luck).
    let src = "Group(raw: String) -> (cleaned: String) {\n  strip = Text { value: \"x\" }\n  sub = Group() -> (o: String) {\n    strip = Text { value: \"z\" }\n    self.o = strip.value\n  }\n  self.cleaned = strip.value\n}\n";
    // Edit the ROOT child by its source-id-scoped id, the form the editor sends.
    let (out, _) = apply_edits(
        src,
        "MyCleaner",
        &[EditOp::SetConfig { node: "MyCleaner.strip".into(), key: "value".into(), value: "\"y\"".into(), form: None }],
    )
    .expect("edit by source-id-scoped id resolves");
    assert!(out.contains("value: \"y\""), "root child config updated: {out}");
    assert!(out.contains("value: \"z\""), "nested same-local child untouched: {out}");
    parse_ok(&out);

    // The SAME scoped id under the wrong source id must NOT resolve: `MyCleaner`
    // isn't the root prefix, and the bare local `strip` is ambiguous, so it's a
    // hard not-found rather than a silent guess.
    let err = apply_edits(
        src,
        "Untitled",
        &[EditOp::SetConfig { node: "MyCleaner.strip".into(), key: "value".into(), value: "\"y\"".into(), form: None }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::AmbiguousId(_) | EditError::NodeNotFound(_)), "{err:?}");
}

#[test]
fn remove_group_ungroups_children_up_one_scope() {
    // Deleting a group keeps its nodes: they move up to the parent scope.
    let src = "grp = Group(inp: String) -> (outp: String) {\n  t = Text { value: \"x\" }\n  self.outp = t.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveGroup { group: "grp".into() }]);
    assert!(!out.contains("grp = Group"), "group header gone: {out}");
    assert!(out.contains("t = Text"), "child survives (ungroup): {out}");
    assert!(!out.contains("self.outp"), "group's own boundary wiring dropped: {out}");
    parse_ok(&out);
}

#[test]
fn remove_group_keeps_inner_edge_when_child_shadows_group_name() {
    // Regression: ungroup classified a connection as boundary wiring if any
    // endpoint id equalled the GROUP's local name. But inside the body that name
    // resolves to a CHILD of the same name, so a real wire between two children
    // (`d.data = g.value`, where a child is also named `g`) was wrongly dropped.
    // Only `self.*` is internal boundary wiring; the child-to-child edge survives.
    let src = "g = Group() -> () {\n  g = Text { value: \"x\" }\n  d = Debug\n  d.data = g.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveGroup { group: "g".into() }]);
    assert!(out.contains("d.data = g.value"), "inner child-to-child edge survives ungroup: {out}");
    assert!(out.contains("g = Text"), "child `g` survives: {out}");
    parse_ok(&out);
}

#[test]
fn remove_nested_group_reindents_every_surviving_child() {
    // Regression: ungroup de-indented children by swapping the inner indent for the
    // group's, but a child's `to_string()` has NO indent on its first line (it's a
    // sibling trivia token), so only the FIRST surviving child (which inherits the
    // splice point's whitespace) landed right; every later child fell to column 0.
    // `parse_ok` can't catch it (whitespace is trivia), so we assert exact layout:
    // every surviving child sits at the group's own indent (2 spaces here).
    let src = "outer = Group() -> () {\n  mid = Group() -> () {\n    a = Text {}\n    b = Debug\n    c = Debug\n  }\n}\n";
    let out = apply(src, vec![EditOp::RemoveGroup { group: "outer.mid".into() }]);
    assert_eq!(out, "outer = Group() -> () {\n  a = Text {}\n  b = Debug\n  c = Debug\n}\n", "every ungrouped child re-indented to the group's level: {out:?}");
    parse_ok(&out);
}

#[test]
fn remove_nested_group_preserves_multiline_heredoc_child() {
    // A surviving child carrying a MULTI-LINE heredoc must not have its body lines
    // re-indented (literal content) AND the heredoc must not desync the per-line
    // indent of the children below it. Both are handled in one heredoc-aware pass.
    let src = "outer = Group() -> () {\n  mid = Group() -> () {\n    a = Text { value: ```\nl1\nl2\n``` }\n    b = Debug\n  }\n}\n";
    let out = apply(src, vec![EditOp::RemoveGroup { group: "outer.mid".into() }]);
    assert_eq!(out, "outer = Group() -> () {\n  a = Text { value: ```\nl1\nl2\n``` }\n  b = Debug\n}\n", "heredoc body verbatim, sibling below at group indent: {out:?}");
    parse_ok(&out);
}

#[test]
fn remove_empty_group_leaves_no_dangling_blank_line() {
    // Ungrouping a group with no surviving children (empty, or only boundary
    // wiring) must collapse the slot cleanly, not leave a whitespace-only indented
    // line where the group used to be. `parse_ok` can't catch this (the stray line
    // is trivia), so we assert exact bytes.
    let nested = apply(
        "outer = Group() -> () {\n  mid = Group() -> () {}\n}\n",
        vec![EditOp::RemoveGroup { group: "outer.mid".into() }],
    );
    assert_eq!(nested, "outer = Group() -> () {\n}\n", "no dangling indented blank line: {nested:?}");
    parse_ok(&nested);

    // Deleting the only top-level group collapses to the file's trailing newline.
    // (`remove_with_leading_ws` removes the decl and any leading whitespace; the
    // decl's trailing line terminator is a separate root token that stays. A lone
    // newline is a clean empty-ish file, NOT the indented-blank-line corruption
    // the nested case had.)
    let toplevel = apply(
        "g = Group() -> () {}\n",
        vec![EditOp::RemoveGroup { group: "g".into() }],
    );
    assert_eq!(toplevel, "\n", "top-level empty ungroup leaves only the trailing newline: {toplevel:?}");
    parse_ok(&toplevel);
}

#[test]
fn remove_top_level_group_with_preceding_sibling_keeps_separators() {
    // Regression: a top-level group's leading newline is the group node's OWN first
    // child (not a sibling), so splicing the group out removed that newline and the
    // ungrouped children glued onto the PRECEDING decl (`d = Debugx = Text...`).
    // The fix re-emits the group's leading line break and indents every child, so
    // the children land on their own lines. `parse_ok` can't catch the glue (it's
    // whitespace), so assert exact bytes. The bug only shows when a decl PRECEDES
    // the group (so the group is not the file's first element); this test puts a
    // `d = Debug` in front to hit it.
    let after_decl = apply(
        "d = Debug\ng = Group() -> (out: String) {\n  x = Text { value: \"x\" }\n  self.out = x.value\n}\n",
        vec![EditOp::RemoveGroup { group: "g".into() }],
    );
    assert_eq!(after_decl, "d = Debug\nx = Text { value: \"x\" }\n", "ungrouped child sits on its own line after the preceding decl: {after_decl:?}");
    parse_ok(&after_decl);

    // Ungrouping the SECOND of two top-level groups: the first group's `}` must not
    // glue onto the surviving child.
    let second_of_two = apply(
        "a = Group() -> () {\n  p = Debug\n}\nb = Group() -> () {\n  q = Debug\n}\n",
        vec![EditOp::RemoveGroup { group: "b".into() }],
    );
    assert_eq!(second_of_two, "a = Group() -> () {\n  p = Debug\n}\nq = Debug\n", "second group's child on its own line: {second_of_two:?}");
    parse_ok(&second_of_two);
}

#[test]
fn ambiguous_bare_id_fails_loud() {
    // Two `t` in different groups: a bare `t` op must error, never guess + splice
    // the wrong node.
    let src = "g1 = Group() -> () {\n  t = Text { value: \"a\" }\n}\ng2 = Group() -> () {\n  t = Text { value: \"b\" }\n}\n";
    let err = apply_edits(src, "Untitled", &[EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"z\"".into(), form: None }]).unwrap_err();
    assert!(matches!(err, EditError::AmbiguousId(_)), "{err:?}");
}

#[test]
fn add_duplicate_id_fails_loud() {
    let src = "t = Text { value: \"x\" }\n";
    let err = apply_edits(src, "Untitled", &[EditOp::AddNode { id: "t".into(), node_type: "Debug".into(), parent_group: None }]).unwrap_err();
    assert!(matches!(err, EditError::DuplicateId(_)), "{err:?}");
}

#[test]
fn add_edge_to_missing_endpoint_fails_loud() {
    let src = "b = Debug\n";
    let err = apply_edits(src, "Untitled", &[EditOp::AddEdge {
        source: "ghost".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None, path: vec![],
    }]).unwrap_err();
    assert!(matches!(err, EditError::NodeNotFound(_)), "{err:?}");
}

#[test]
fn rename_group_to_empty_fails_loud() {
    let src = "grp = Group() -> () {\n  t = Text { value: \"x\" }\n}\n";
    let err = apply_edits(src, "Untitled", &[EditOp::RenameGroup { group: "grp".into(), new_label: "".into() }]).unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "{err:?}");
}

#[test]
fn set_label_on_group_fails_loud() {
    // A set_label targeting a container would write a `_label` field into
    // the group body, which the lowering rejects as a compile error.
    // The edit must fail at edit time with a kind mismatch instead.
    let src = "grp = Group() -> () {\n  t = Text { value: \"x\" }\n}\n";
    let err = apply_edits(src, "Untitled", &[EditOp::SetLabel { node: "grp".into(), label: Some("Hi".into()) }]).unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "{err:?}");
}

#[test]
fn set_group_description_replaces_and_clears() {
    // Replace an existing description, then clear it (None removes the line).
    let src = "g = Group() {\n  # old\n  t = Text {}\n}\n";
    let replaced = apply(src, vec![EditOp::SetGroupDescription { group: "g".into(), description: Some("new".into()) }]);
    assert!(replaced.contains("# new"), "{replaced}");
    assert!(!replaced.contains("# old"), "{replaced}");
    parse_ok(&replaced);
    let cleared = apply(&replaced, vec![EditOp::SetGroupDescription { group: "g".into(), description: None }]);
    assert!(!cleared.contains("# new"), "description cleared: {cleared}");
    parse_ok(&cleared);
}

/// Every op that writes a caller-supplied string into the source as an
/// IDENTIFIER refuses anything that is not one, at the door. Without this a
/// string carrying whitespace / a newline / braces stops being one identifier
/// and becomes extra source: the file would gain declarations nobody asked
/// for. Covers the id, the node type, and a rename target.
#[test]
fn ops_refuse_an_identifier_that_would_inject_source() {
    let src = "a = Text {}\n";
    let inject = "b = Text {}\nevil";

    let cases: Vec<EditOp> = vec![
        EditOp::AddNode {
            id: inject.into(),
            node_type: "Text".into(),
            parent_group: None,
        },
        EditOp::AddNode {
            id: "ok".into(),
            node_type: "Text {}\nevil = Text {}\nx".into(),
            parent_group: None,
        },
        EditOp::AddGroup { label: inject.into(), parent_group: None },
        EditOp::AddLoop { label: inject.into(), parent_group: None },
    ];
    for op in cases {
        let err = apply_edits(src, "Untitled", std::slice::from_ref(&op)).unwrap_err();
        assert!(
            matches!(err, EditError::InvalidArgument(_)),
            "op {op:?} must be refused, got {err:?}"
        );
    }

    // A rename target is written as an IDENT too.
    let with_group = "g = Group() {\n  t = Text {}\n}\n";
    let err = apply_edits(
        with_group,
        "Untitled",
        &[EditOp::RenameGroup { group: "g".into(), new_label: inject.into() }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "got {err:?}");

    // And the ordinary identifiers still work.
    let ok = apply(src, vec![EditOp::AddNode {
        id: "b_2-x".into(),
        node_type: "Text".into(),
        parent_group: None,
    }]);
    assert!(ok.contains("b_2-x = Text {}"), "{ok}");
    parse_ok(&ok);
}

/// A NAME reaches the source in more places than a decl's id: a connection's
/// PORT names, a config KEY, and a port signature's name/type all get written
/// into the file and reparsed. Every one of them is guarded, or the same
/// injection just moves to whichever door was left open.
#[test]
fn every_name_written_into_source_is_guarded() {
    let two = "a = Text {}\nb = Debug {}\n";
    let inject = "x = Text {}\nevil";

    // A connection's port names.
    for op in [
        EditOp::AddEdge {
            source: "a".into(),
            source_port: inject.into(),
            target: "b".into(),
            target_port: "data".into(),
            scope_group: None, path: vec![],
        },
        EditOp::AddEdge {
            source: "a".into(),
            source_port: "value".into(),
            target: "b".into(),
            target_port: inject.into(),
            scope_group: None, path: vec![],
        },
    ] {
        let err = apply_edits(two, "Untitled", &[op]).unwrap_err();
        assert!(matches!(err, EditError::InvalidArgument(_)), "port name: {err:?}");
    }

    // A config key.
    let err = apply_edits(
        two,
        "Untitled",
        &[EditOp::SetConfig { node: "a".into(), key: inject.into(), value: "1".into(), form: None }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "config key: {err:?}");

    // A port signature's name, and its type expression.
    let err = apply_edits(
        two,
        "Untitled",
        &[EditOp::UpdateNodePorts {
            node: "a".into(),
            inputs: vec![PortSig { name: inject.into(), port_type: "String".into(), required: true, metadata: false }],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "port sig name: {err:?}");

    let err = apply_edits(
        two,
        "Untitled",
        &[EditOp::UpdateNodePorts {
            node: "a".into(),
            inputs: vec![PortSig {
                name: "p".into(),
                port_type: ("String) -> ()\nevil = Text {}\nq: (r".into()),
                required: true,
                metadata: false,
            }],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "port sig type: {err:?}");
}

/// An unterminated OPAQUE token (a bare `[`, an opening heredoc fence, a bare
/// `}`) lexes as one token that balances and carries no newline, yet on reparse
/// swallows the rest of the file. It must be refused wherever a value or a type
/// is written into source: through a config value, and through a port type.
#[test]
fn opaque_token_that_would_swallow_the_file_is_refused() {
    let two = "n = Text {}\nafter = Debug {}\n";

    // Config value. Includes a TRAILING COMMENT (`1 # x`), which on a
    // single-line body runs to end-of-line and swallows the `}`; unterminated
    // opaque tokens (a bare `[`, a heredoc/string fence, an unterminated marker
    // `@file(`); an INTERNALLY-unbalanced array that still ends in `]` (`[[]`,
    // which the lexer pads greedily to EOF); and an unbalanced closer.
    for harmful in [
        "[", "```", "}", "a\nb", "1 # x", "\"", "x)", "\"unterminated",
        "@file(", "@include(\"x\"", "[[]", "[[a]",
        // A `)` inside a marker's string with the real paren unclosed, and a
        // `[`-array whose interior is unbalanced though it ends in `]`: both
        // re-lex greedily and would eat the field's `}`.
        "@file(\"a)", "[[]}", "[\"\nx\"]",
        // An unterminated string whose LAST byte is an ESCAPED quote (never a
        // real close): the scan runs it to end-of-input.
        "\"\\\"", "\"abc\\\"",
    ] {
        let err = apply_edits(
            two,
            "Untitled",
            &[EditOp::SetConfig { node: "n".into(), key: "value".into(), value: harmful.into(), form: None }],
        )
        .unwrap_err();
        assert!(matches!(err, EditError::InvalidArgument(_)), "config value {harmful:?}: {err:?}");
    }
    // Harmless values are still accepted: an operator, terminated literals, a
    // JSON object/array, a marker, a multi-line heredoc (its newlines live
    // inside one token), and a string with an escaped quote.
    for ok in [
        "String | Number",
        "[1, 2]",
        "\"text\"",
        "{ \"a\": 1 }",
        "@file(\"p.txt\")",
        "@include(\"x.weft\")",
        // A `)` inside a marker string with the marker properly closed, and a
        // `]` inside a JSON string: the string-skipping must not miscount these.
        "@file(\"p)q.txt\")",
        "[\"a]b\"]",
        "[{\"a\": 1}, {\"b\": 2}]",
        "{\"a\": [1, 2], \"b\": {\"c\": 3}}",
        "```\ncode\n```",
        "\"has \\\" quote\"",
        "\"a]b[\"",
        "\"ends with escaped backslash \\\\\"",
    ] {
        assert!(
            apply_edits(
                two,
                "Untitled",
                &[EditOp::SetConfig { node: "n".into(), key: "value".into(), value: ok.into(), form: None }],
            )
            .is_ok(),
            "value {ok:?} must be accepted"
        );
    }

    // Port TYPE: an injection through the type position, and a legal type.
    for harmful in ["[", "```", "String) -> ()\nevil = Text {}\nq: (r", "Number, evil: String"] {
        let err = apply_edits(
            two,
            "Untitled",
            &[EditOp::UpdateNodePorts {
                node: "n".into(),
                inputs: vec![PortSig { name: "p".into(), port_type: (harmful.into()), required: true, metadata: false }],
                outputs: vec![],
                removed_inputs: vec![],
                removed_outputs: vec![],
            }],
        )
        .unwrap_err();
        assert!(matches!(err, EditError::InvalidArgument(_)), "port type {harmful:?}: {err:?}");
    }
    for ok in ["String | Null", "List[Number]", "Dict[String, Number]"] {
        assert!(
            apply_edits(
                two,
                "Untitled",
                &[EditOp::UpdateNodePorts {
                    node: "n".into(),
                    inputs: vec![PortSig { name: "p".into(), port_type: (ok.into()), required: true, metadata: false }],
                    outputs: vec![],
                    removed_inputs: vec![],
                    removed_outputs: vec![],
                }],
            )
            .is_ok(),
            "port type {ok:?} must be accepted"
        );
    }
}

/// `Group`/`Loop`/`true`/`false` are not IDENTs (they lex as keywords/numbers),
/// so `validate_ident` (which asks the lexer) must refuse them wherever a plain
/// name is written; and a node TYPE additionally may not be a reserved type
/// keyword.
#[test]
fn keyword_shaped_names_are_refused() {
    let src = "a = Text {}\n";
    // As a config key (lexes as keyword/number, not IDENT).
    for kw in ["Group", "Loop", "true", "false"] {
        let err = apply_edits(
            src,
            "Untitled",
            &[EditOp::SetConfig { node: "a".into(), key: kw.into(), value: "1".into(), form: None }],
        )
        .unwrap_err();
        assert!(matches!(err, EditError::InvalidArgument(_)), "config key {kw:?}: {err:?}");
    }
    // As a node type: reserved type keywords are refused (they must not be
    // authored as a plain node through this door).
    for kw in ["Group", "Loop", "LoopIn", "LoopOut"] {
        let err = apply_edits(
            src,
            "Untitled",
            &[EditOp::AddNode { id: "c".into(), node_type: kw.into(), parent_group: None }],
        )
        .unwrap_err();
        assert!(matches!(err, EditError::InvalidArgument(_)), "node type {kw:?}: {err:?}");
    }
}

/// A name the LANGUAGE reserves must be refused by the op, or it authors a
/// file the compiler then refuses. The membership rule is the compiler's
/// (`is_reserved_local`), not a second list living in the editor.
#[test]
fn ops_refuse_a_reserved_local_id() {
    let src = "a = Text {}\n";
    for bad in ["self", "Group", "Loop", "LoopIn", "LoopOut", "a__b"] {
        let err = apply_edits(
            src,
            "Untitled",
            &[EditOp::AddNode {
                id: bad.into(),
                node_type: "Text".into(),
                parent_group: None,
            }],
        )
        .unwrap_err();
        assert!(matches!(err, EditError::InvalidArgument(_)), "reserved {bad:?}: {err:?}");
    }
}

/// A description carrying a newline would parse as extra source (injected
/// nodes / connections) spliced into the group body. It is refused loudly at
/// the op boundary, never applied.
#[test]
fn set_group_description_refuses_a_newline() {
    let src = "g = Group() {\n  t = Text {}\n}\n";
    let err = apply_edits(
        src,
        "Untitled",
        &[EditOp::SetGroupDescription {
            group: "g".into(),
            description: Some("note\nx = ExecPython { code: \"boom\" }".into()),
        }],
    )
    .unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "got {err:?}");
}

/// Within ONE batch (all ops on one tree, no reparse between them), a
/// just-inserted description is a real GROUP_DESC, so a following clear finds
/// and removes it instead of no-oping and leaving the line behind. This is
/// what the synthetic-wrapper GROUP_DESC splice buys.
#[test]
fn set_group_description_insert_then_clear_in_one_batch_clears() {
    let src = "g = Group() {\n  t = Text {}\n}\n";
    let out = apply(
        src,
        vec![
            EditOp::SetGroupDescription { group: "g".into(), description: Some("temp".into()) },
            EditOp::SetGroupDescription { group: "g".into(), description: None },
        ],
    );
    assert!(!out.contains("# temp"), "the batch's clear must remove the just-inserted line: {out}");
    parse_ok(&out);
}

// ── formatting / comment / error-line preservation guarantees ───────────────
// Formatting, comment, and error-line preservation, the group-layout matrix,
// and an edit-level soak: the proof that the corruption bug class is
// structurally impossible.

#[test]
fn editing_one_node_leaves_other_bytes_identical() {
    // A user's hand-alignment, blank-line sections, and comments OUTSIDE the
    // edited region must come back byte-for-byte: minimal-span re-serialization
    // re-emits only the changed subtree and leaves every other byte untouched.
    let src = "\
# a header comment

a   =   Text {
  value:   \"keep my spacing\"
}


# a section divider, two blank lines above

b = Debug {
  data: \"target\"
}
";
    let out = apply(src, vec![EditOp::SetConfig { node: "b".into(), key: "data".into(), value: "\"changed\"".into(), form: None }]);
    // Everything before `b`'s body is byte-identical.
    let untouched_prefix = src.split("b = Debug").next().unwrap();
    assert!(out.starts_with(untouched_prefix), "bytes before the edit are identical:\n{out}");
    assert!(out.contains("value:   \"keep my spacing\""), "hand-alignment preserved: {out}");
    assert!(out.contains("# a section divider, two blank lines above"), "comment preserved: {out}");
    assert!(out.contains("data: \"changed\""), "the edit landed: {out}");
}

#[test]
fn error_line_numbers_outside_edit_are_stable() {
    // An edit to a later line must not shift the line count of earlier lines.
    // We assert by line position: the line index of an early marker is unchanged.
    let src = "a = Text {\n  value: \"x\"\n}\nb = Debug {\n  data: \"y\"\n}\n";
    let a_line_before = src.lines().position(|l| l.contains("a = Text")).unwrap();
    let out = apply(src, vec![EditOp::SetConfig { node: "b".into(), key: "data".into(), value: "\"z\"".into(), form: None }]);
    let a_line_after = out.lines().position(|l| l.contains("a = Text")).unwrap();
    assert_eq!(a_line_before, a_line_after, "earlier line numbers unchanged by a later edit:\n{out}");
}

#[test]
fn comment_adjacent_to_edit_survives() {
    // A comment immediately above and a trailing comment on the edited node both
    // survive the edit (trivia attachment is structural, not luck).
    let src = "# documents t\nt = Text {\n  value: \"x\"  # inline note\n}\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"y\"".into(), form: None }]);
    assert!(out.contains("# documents t"), "leading comment survives: {out}");
    assert!(out.contains("# inline note"), "trailing inline comment survives: {out}");
    assert!(out.contains("value: \"y\""), "{out}");
}

#[test]
fn every_group_layout_handles_add_child_without_corruption() {
    // Every group layout (inline `{}`, multi-line, same-line and separate-line
    // post-body output ports, multi-line signature) must accept a new child
    // INSIDE the body and reparse cleanly with the child nested.
    let layouts = [
        "g = Group() -> () {}\n",                              // inline empty
        "g = Group() {\n  x = Text {}\n}\n",                  // multi-line bare close
        "g = Group(\n  a: String\n) -> () {}\n",             // multi-line signature
    ];
    for layout in layouts {
        let out = apply(layout, vec![EditOp::AddNode {
            id: "added".into(), node_type: "Debug".into(), parent_group: Some("g".into()),
        }]);
        parse_ok(&out);
        let p = structure(&out);
        assert!(p.nodes.iter().any(|n| n.id == "g.added"), "child nested in g for layout {layout:?}:\n{out}");
        assert!(!p.nodes.iter().any(|n| n.id == "added"), "no top-level orphan for layout {layout:?}:\n{out}");
    }
}

#[test]
fn every_group_layout_handles_remove_child_and_ungroup() {
    let layouts = [
        "g = Group() {\n  x = Text {}\n}\n",
    ];
    for layout in layouts {
        let out = apply(layout, vec![EditOp::RemoveGroup { group: "g".into() }]);
        parse_ok(&out);
        assert!(!out.contains("Group("), "group declaration gone for {layout:?}:\n{out}");
        let p = structure(&out);
        assert!(p.nodes.iter().any(|n| n.id == "x"), "child survives ungroup for {layout:?}:\n{out}");
    }
}

#[test]
fn edit_soak_never_corrupts() {
    // Apply random edit sequences to varied shapes; every result must reparse
    // cleanly (no ERROR nodes) and round-trip. This is the corruption-impossible
    // guarantee at the EDIT level (the parse-level soak lives in cst::parser).
    let mut rng = 0x9E3779B97F4A7C15u64;
    let mut next = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let bases = [
        "a = Text { value: \"x\" }\nb = Debug\n",
        "g = Group() -> (out: String) {\n  x = Text {}\n  self.out = x.value\n}\n",
        "a = Text {}\nb = Debug\nb.data = a.value\n",
        // a node with a heredoc + a group with a nested group (gnarly shapes)
        "n = Code {\n  src: ```\nline\n  indented\n```\n}\n",
        "outer = Group() -> () {\n  inner = Group() -> () {\n    y = Debug\n  }\n}\nz = Text {}\n",
        // Loop base: forces the fuzzer through the Loop-specific
        // edit paths (rename/remove/move + config fields in the
        // body). Without a loop in the bases, the seven Loop edit
        // ops are exercised but always target a Group/Node id and
        // are silently rejected by the ContainerKind check.
        "myloop = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n  body = Text {}\n}\n",
        // Mixed Group+Loop base. The earlier loop-only base has no
        // Group target, so MoveLoopScope { Some(target) } never
        // lands successfully. This base gives the fuzzer a real
        // target for the move-into-container path.
        "container = Group() -> () {\n}\nmyloop = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n}\n",
    ];
    // Targets drawn from the ids the bases actually contain (top-level + scoped).
    let targets = ["a", "b", "x", "z", "g", "g.x", "outer", "outer.inner", "outer.inner.y", "myloop", "myloop.body", "container"];
    let pick = |n: u64, slice: &[&str]| slice[(n as usize) % slice.len()].to_string();
    for _ in 0..600 {
        let mut src = bases[(next() as usize) % bases.len()].to_string();
        for _ in 0..4 {
            let op = match next() % 23 {
                0 => EditOp::AddNode { id: format!("n{}", next() % 1000), node_type: "Debug".into(), parent_group: None },
                1 => EditOp::SetConfig { node: pick(next(), &targets), key: "value".into(), value: format!("\"{}\"", next() % 100), form: None },
                2 => EditOp::AddGroup { label: format!("grp{}", next() % 1000), parent_group: None },
                3 => EditOp::RemoveNode { node: pick(next(), &targets) },
                4 => EditOp::SetLabel { node: pick(next(), &targets), label: Some(format!("L{}", next() % 100)) },
                5 => EditOp::AddEdge { source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None, path: vec![] },
                6 => EditOp::RemoveEdge { source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None },
                7 => EditOp::RemoveConfig { node: pick(next(), &targets), key: "value".into(), form: None },
                8 => EditOp::RemoveGroup { group: pick(next(), &targets) },
                9 => EditOp::RenameGroup { group: pick(next(), &targets), new_label: format!("r{}", next() % 1000) },
                10 => EditOp::MoveNodeScope { node: pick(next(), &targets), target_group: Some(pick(next(), &targets)) },
                11 => EditOp::MoveNodeScope { node: pick(next(), &targets), target_group: None },
                12 => EditOp::MoveGroupScope { group: pick(next(), &targets), target_group: Some(pick(next(), &targets)) },
                13 => EditOp::UpdateNodePorts { node: pick(next(), &targets), inputs: vec![PortSig { name: "i".into(), required: true, port_type: ("String".into()), metadata: false }], outputs: vec![], removed_inputs: vec![], removed_outputs: vec![] },
                14 => EditOp::SetGroupDescription { group: pick(next(), &targets), description: Some(format!("d{}", next() % 100)) },
                // Loop ops. Some will fail kind-mismatch checks (the
                // Group-targeted RenameGroup at arm 9 etc. already do
                // the same); successful Loop edits exercise the
                // body-with-config-fields paths the Group ops don't
                // cover.
                15 => EditOp::AddLoop { label: format!("lp{}", next() % 1000), parent_group: None },
                16 => EditOp::RemoveLoop { loop_id: pick(next(), &targets) },
                17 => EditOp::RenameLoop { loop_id: pick(next(), &targets), new_label: format!("lr{}", next() % 1000) },
                18 => EditOp::MoveLoopScope { loop_id: pick(next(), &targets), target_group: Some(pick(next(), &targets)) },
                19 => EditOp::MoveLoopScope { loop_id: pick(next(), &targets), target_group: None },
                20 => EditOp::UpdateLoopPorts { loop_id: pick(next(), &targets), inputs: vec![PortSig { name: "items".into(), required: true, port_type: ("List[String]".into()), metadata: false }], outputs: vec![PortSig { name: "results".into(), required: true, port_type: ("List[String | Null]".into()), metadata: false }] },
                21 => EditOp::SetLoopConfig { loop_id: pick(next(), &targets), key: "maxIters".into(), value: format!("{}", next() % 100) },
                _ => EditOp::RemoveLoopConfig { loop_id: pick(next(), &targets), key: "maxIters".into() },
            };
            // Ops that legitimately error (bad target, collision, ...) are skipped;
            // every SUCCESSFUL edit must satisfy the full structural invariants.
            if let Ok((new_src, _)) = apply_edits(&src, "Untitled", &[op]) {
                parse_ok(&new_src);
                src = new_src;
            }
        }
    }
}

// ── Layer-2 wire-shape: EditOp serde round-trip ─────────────────────────────
// The editor (TS) emits EditOps as JSON with a camelCase `op` tag + camelCase
// fields. A renamed variant/field silently breaks that contract; these pin it.

#[test]
fn editop_wire_shape_round_trips() {
    use serde_json::json;
    // (json the TS side emits, expected variant predicate)
    let cases: Vec<serde_json::Value> = vec![
        json!({"op":"set_config","node":"n","key":"k","value":"\"v\""}),
        json!({"op":"remove_config","node":"n","key":"k"}),
        json!({"op":"set_label","node":"n","label":"L"}),
        json!({"op":"set_label","node":"n","label":null}),
        json!({"op":"add_node","id":"n","nodeType":"Debug","parentGroup":null}),
        json!({"op":"remove_node","node":"n"}),
        json!({"op":"add_edge","source":"a","sourcePort":"value","target":"b","targetPort":"data","scopeGroup":null}),
        json!({"op":"remove_edge","source":"a","sourcePort":"value","target":"b","targetPort":"data","scopeGroup":"g"}),
        json!({"op":"add_group","label":"g","parentGroup":null}),
        json!({"op":"remove_group","group":"g"}),
        json!({"op":"rename_group","group":"a","newLabel":"b"}),
        json!({"op":"move_node_scope","node":"n","targetGroup":"g"}),
        json!({"op":"move_group_scope","group":"g","targetGroup":null}),
        json!({"op":"update_node_ports","node":"n","inputs":[{"name":"i","required":true,"portType":"String","metadata":false}],"outputs":[],"removedInputs":[],"removedOutputs":[]}),
        json!({"op":"update_group_ports","group":"g","inputs":[],"outputs":[{"name":"tool","required":true,"portType":"LlmTool","metadata":true}]}),
        json!({"op":"set_metadata_value","group":"g","port":"tool","value":"{ \"name\": \"x\" }"}),
        json!({"op":"set_metadata_value","group":"g","port":"tool","value":null}),
        json!({"op":"set_group_description","group":"g","description":"d"}),
        // Loop ops: same wire-contract guarantee as the Group/Node
        // ops above. A serde rename here breaks the webview silently.
        json!({"op":"add_loop","label":"l","parentGroup":null}),
        json!({"op":"remove_loop","loopId":"l"}),
        json!({"op":"rename_loop","loopId":"a","newLabel":"b"}),
        json!({"op":"move_loop_scope","loopId":"l","targetGroup":"g"}),
        json!({"op":"move_loop_scope","loopId":"l","targetGroup":null}),
        json!({"op":"update_loop_ports","loopId":"l","inputs":[{"name":"i","required":true,"portType":"List[String]","metadata":false}],"outputs":[{"name":"o","required":true,"portType":"List[String | Null]","metadata":false}]}),
        json!({"op":"set_loop_config","loopId":"l","key":"parallel","value":"true"}),
        json!({"op":"remove_loop_config","loopId":"l","key":"maxIters"}),
    ];
    for c in cases {
        let op: EditOp = serde_json::from_value(c.clone()).unwrap_or_else(|e| panic!("deserialize {c}: {e}"));
        // FULL round-trip: the re-serialized JSON must equal the input exactly,
        // so a renamed field/tag (the wire contract with the TS extension) fails
        // here, not silently as a defaulted-None.
        let back = serde_json::to_value(&op).unwrap();
        assert_eq!(back, c, "wire shape changed on round-trip");
    }
    // A port sig always says whether it is a metadata port: an older
    // editor's sig without the flag is refused, never read as an output.
    assert!(serde_json::from_value::<EditOp>(json!({"op":"update_group_ports","group":"g","inputs":[],"outputs":[{"name":"o","required":true,"portType":"String"}]})).is_err());
    // The deleted variant must NOT deserialize (guards against its return).
    assert!(serde_json::from_value::<EditOp>(serde_json::json!({"op":"setProjectMeta","name":"x","description":null})).is_err());
}

// ── round-2 regression tests: exact output, one per fixed bug ───────────────

#[test]
fn set_config_does_not_double_indent_or_compound() {
    // Replacing a field must swap only the value, not re-emit leading indent
    // (which doubled it, compounding on every edit).
    let src = "n = Text {\n  value: \"x\"\n}\n";
    let o1 = apply(src, vec![EditOp::SetConfig { node: "n".into(), key: "value".into(), value: "\"y\"".into(), form: None }]);
    assert_eq!(o1, "n = Text {\n  value: \"y\"\n}\n");
    let o2 = apply(&o1, vec![EditOp::SetConfig { node: "n".into(), key: "value".into(), value: "\"z\"".into(), form: None }]);
    assert_eq!(o2, "n = Text {\n  value: \"z\"\n}\n", "indent must not compound");
}

#[test]
fn set_config_on_a_bodyless_node_nested_in_a_group_matches_sibling_indent() {
    // A bodyless decl in a group body gets a body synthesized in place. Its
    // leading newline+indent is a SIBLING token that survives the splice, so
    // the rebuilt text must not re-emit the indent (it used to, double-
    // indenting the decl: two spaces became four).
    let src = "g = Group() -> () {\n  a = Text {\n    value: \"x\"\n  }\n  t = Text\n}\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "value".into(), value: "\"y\"".into(), form: None }]);
    assert_eq!(
        out,
        "g = Group() -> () {\n  a = Text {\n    value: \"x\"\n  }\n  t = Text {\n    value: \"y\"\n  }\n}\n",
        "the synthesized body sits at the sibling's indent"
    );
    parse_ok(&out);
}

#[test]
fn set_config_on_a_bodyless_node_nested_in_a_loop_matches_sibling_indent() {
    let src = "l = Loop(items: List[String]) -> (acc: String) {\n  over: [\n  \"items\"\n]\n  x = Text\n  self.acc = x.value\n}\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "x".into(), key: "value".into(), value: "\"y\"".into(), form: None }]);
    assert_eq!(
        out,
        "l = Loop(items: List[String]) -> (acc: String) {\n  over: [\n  \"items\"\n]\n  x = Text {\n    value: \"y\"\n  }\n  self.acc = x.value\n}\n",
        "the synthesized body sits at the sibling's indent"
    );
    parse_ok(&out);
}

#[test]
fn set_config_preserves_trailing_comment() {
    let src = "n = Text {\n  value: \"x\"  # keep me\n}\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "n".into(), key: "value".into(), value: "\"y\"".into(), form: None }]);
    assert_eq!(out, "n = Text {\n  value: \"y\"  # keep me\n}\n");
}

#[test]
fn set_config_connection_origin_keeps_newline() {
    // Editing `t.style = "a"` must not eat the leading newline.
    let src = "t = Text { value: \"x\" }\nt.style = \"a\"\n";
    let out = apply(src, vec![EditOp::SetConfig { node: "t".into(), key: "style".into(), value: "\"b\"".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\" }\nt.style = \"b\"\n");
}

#[test]
fn move_group_into_group_nests_and_reparses() {
    let src = "outer = Group() -> () {\n  x = Debug\n}\ng = Group() -> () {\n  y = Debug\n}\n";
    let out = apply(src, vec![EditOp::MoveGroupScope { group: "g".into(), target_group: Some("outer".into()) }]);
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "outer.g"), "g nested under outer: {out}");
    assert!(p.nodes.iter().any(|n| n.id == "outer.g.y"), "g's child re-scoped: {out}");
    assert!(!p.nodes.iter().any(|n| n.id == "g"), "no top-level orphan g: {out}");
}

#[test]
fn set_label_escapes_triple_backtick_value() {
    // A multi-line label containing ``` encodes as the escaped inner
    // fence (`\```` ``` ``) and round-trips verbatim through the
    // compiler's heredoc decode. Only the escape's own literal spelling
    // (`\```` inside the value) is unencodable and errs loudly.
    let src = "n = Text { value: \"x\" }\n";
    let (out, _) = apply_edits(src, "Untitled", &[EditOp::SetLabel {
        node: "n".into(),
        label: Some("a\n```\nb".into()),
    }])
    .expect("inner fence encodes");
    assert!(out.contains("\\```"), "escaped fence in source: {out}");
    let (project, errors) = crate::weft_compiler::compile_lenient(
        &out, uuid::Uuid::nil(), crate::CompileFs::none(), crate::weft_compiler::IncludeMode::Full, None,
    );
    assert!(errors.is_empty(), "edited source parses: {errors:?}");
    let n = project.nodes.iter().find(|n| n.id == "n").expect("node");
    assert_eq!(n.label.as_deref(), Some("a\n```\nb"), "label round-trips verbatim");

    let err = apply_edits(src, "Untitled", &[EditOp::SetLabel {
        node: "n".into(),
        label: Some("a\n\\```\nb".into()),
    }])
    .unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "{err:?}");
}

#[test]
fn heredoc_content_is_verbatim() {
    // Indentation and trailing spaces inside a multi-line value are the
    // VALUE, byte for byte: no dedent guessing, no end trim. (Past bug:
    // a uniformly indented snippet lost its indentation, and trailing
    // spaces on the last line vanished.)
    let src = "n = Text { value: \"x\" }\n";
    let content = "    line1\n    line2   ";
    let (out, _) = apply_edits(src, "Untitled", &[EditOp::SetConfig {
        node: "n".into(),
        key: "value".into(),
        value: format!("```\n{content}\n```"),
        form: None,
    }])
    .expect("edit applies");
    let (project, errors) = crate::weft_compiler::compile_lenient(
        &out, uuid::Uuid::nil(), crate::CompileFs::none(), crate::weft_compiler::IncludeMode::Full, None,
    );
    assert!(errors.is_empty(), "edited source parses: {errors:?}");
    let n = project.nodes.iter().find(|n| n.id == "n").expect("node");
    assert_eq!(
        n.config.get("value").and_then(|v| v.as_str()),
        Some(content),
        "content survives byte for byte"
    );
}

#[test]
fn insert_and_replace_config_value_agree_on_containment() {
    // Symmetry: a value that would break out of its field (an unbalanced `}`)
    // must be rejected by BOTH paths. Before, only the in-place REPLACE path was
    // gated; the INSERT path (a new field with no prior value) re-parsed the line
    // and a stray `}` closed the node body early, silently corrupting the tree.
    let bad = "}}}";
    // INSERT path: the key doesn't exist yet -> insert_field.
    let insert_err = apply_edits("n = Text {}\n", "Untitled",
        &[EditOp::SetConfig { node: "n".into(), key: "k".into(), value: bad.into(), form: None }]).unwrap_err();
    assert!(matches!(insert_err, EditError::InvalidArgument(_)), "insert must reject uncontained value: {insert_err:?}");
    // REPLACE path: the key already exists -> replace_value_after.
    let replace_err = apply_edits("n = Text { k: \"old\" }\n", "Untitled",
        &[EditOp::SetConfig { node: "n".into(), key: "k".into(), value: bad.into(), form: None }]).unwrap_err();
    assert!(matches!(replace_err, EditError::InvalidArgument(_)), "replace must reject uncontained value: {replace_err:?}");

    // And BOTH accept a well-formed multi-line heredoc value (its newlines live
    // inside one opaque token, so they don't break containment).
    let (inserted, _) = apply_edits("n = Text {}\n", "Untitled",
        &[EditOp::SetLabel { node: "n".into(), label: Some("line1\nline2".into()) }]).expect("insert heredoc label");
    parse_ok(&inserted);
    assert!(inserted.contains("line1\nline2"), "heredoc body present: {inserted}");
    let (replaced, _) = apply_edits("n = Text { _label: \"old\"\n  value: \"x\" }\n", "Untitled",
        &[EditOp::SetLabel { node: "n".into(), label: Some("line1\nline2".into()) }]).expect("replace heredoc label");
    parse_ok(&replaced);
    assert!(replaced.contains("line1\nline2"), "heredoc body present: {replaced}");
}

// ── round-3 regression tests ────────────────────────────────────────────────

#[test]
fn set_config_empty_value_does_not_collapse_brace() {
    // `value:` with no value: editing it must produce a clean field, not pull
    // the `}` onto the value line.
    let out = apply("n = Text {\n  value:\n}\n", vec![EditOp::SetConfig { node: "n".into(), key: "value".into(), value: "\"x\"".into(), form: None }]);
    assert_eq!(out, "n = Text {\n  value: \"x\"\n}\n");
}

#[test]
fn set_config_over_a_oneliner_inline_extracts_then_sets() {
    let out = apply("g = Template { template: Upper { text: \"hi\" }.out }\n",
        vec![EditOp::SetConfig { node: "g".into(), key: "template".into(), value: "\"plain\"".into(), form: None }]);
    parse_ok(&out);
    assert!(out.contains("gTemplate = Upper { text: \"hi\" }"), "old driver extracted: {out}");
    assert_eq!(compiled_config(&out, "g", "template"), Some(serde_json::json!("plain")), "{out}");
}

#[test]
fn set_config_rejects_value_that_breaks_containment() {
    // The value gate forbids content that would ESCAPE the field and corrupt the
    // tree: an unbalanced closing brace (would close the body early) and a raw
    // newline (would split the line). Lossless content that stays in value
    // position (an operator like `|` in a type expr, even an NBSP) is allowed:
    // it round-trips and the compiler flags an invalid value downstream.
    let src = "n = Text { value: \"x\" }\n";
    let reject = |v: &str| apply_edits(src, "Untitled", &[EditOp::SetConfig { node: "n".into(), key: "value".into(), value: v.into(), form: None }]);
    assert!(matches!(reject("}"), Err(EditError::InvalidArgument(_))), "bare close brace");
    assert!(matches!(reject("a\nb"), Err(EditError::InvalidArgument(_))), "raw newline");
    // A union type expression is legitimate value content, NOT rejected.
    assert!(reject("String | Number").is_ok(), "union type value must be accepted");
}

#[test]
fn add_node_with_free_local_in_target_scope_succeeds() {
    // `c` is free in `a.b` even though a top-level `c` exists (exact-scoped
    // membership, not bare-local-anywhere).
    let out = apply("c = Text {}\na = Group() -> () {\n  b = Group() -> () {}\n}\n",
        vec![EditOp::AddNode { id: "c".into(), node_type: "Debug".into(), parent_group: Some("a.b".into()) }]);
    parse_ok(&out);
    assert!(structure(&out).nodes.iter().any(|n| n.id == "a.b.c"));
}

#[test]
fn move_node_into_occupied_scope_fails_loud() {
    let src = "g = Group() -> () {\n  x = Debug\n}\nx = Text { value: \"a\" }\n";
    let err = apply_edits(src, "Untitled", &[EditOp::MoveNodeScope { node: "x".into(), target_group: Some("g".into()) }]).unwrap_err();
    assert!(matches!(err, EditError::DuplicateId(_)), "{err:?}");
}

#[test]
fn move_node_takes_its_connection_origin_config() {
    // `x.style = "bold"` is x's config (written as a connection); moving x takes
    // it along, not stranded in the old scope.
    let out = apply("g = Group() -> () {}\nx = Text { value: \"a\" }\nx.style = \"bold\"\n",
        vec![EditOp::MoveNodeScope { node: "x".into(), target_group: Some("g".into()) }]);
    parse_ok(&out);
    assert!(out.contains("x.style = \"bold\""), "config travelled: {out}");
    // and it's now INSIDE the group (after the moved node), not at top level
    let after_open = out.split_once('{').map(|(_, r)| r).unwrap_or("");
    assert!(after_open.contains("x.style"), "config is inside the group: {out}");
}

// ── round-4 edit regressions ────────────────────────────────────────────────

#[test]
fn move_node_wired_across_scope_refused() {
    // x is wired by a top-level edge; moving it into g would dangle that edge
    // (same-scope-only), so the move is refused loudly (matches the graph view's
    // pre-move guard).
    let src = "g = Group() -> () {}\nx = Text { value: \"a\" }\ny = Debug\ny.data = x.value\n";
    let err = apply_edits(src, "Untitled", &[EditOp::MoveNodeScope { node: "x".into(), target_group: Some("g".into()) }]).unwrap_err();
    assert!(matches!(err, EditError::InvalidArgument(_)), "{err:?}");
}

#[test]
fn move_node_into_inline_empty_group_no_glue() {
    // Moving into an inline `{}` group opens the body cleanly, no glued brace line.
    let out = apply("g = Group() -> () {}\nx = Text { value: \"a\" }\n",
        vec![EditOp::MoveNodeScope { node: "x".into(), target_group: Some("g".into()) }]);
    assert_eq!(out, "g = Group() -> () {\n  x = Text { value: \"a\" }\n}\n");
    parse_ok(&out);
}

#[test]
fn add_node_into_inline_empty_group_no_glue() {
    let out = apply("g = Group() -> () {}\n",
        vec![EditOp::AddNode { id: "x".into(), node_type: "Debug".into(), parent_group: Some("g".into()) }]);
    parse_ok(&out);
    assert!(out.contains("{\n"), "body opened on its own line: {out:?}");
    assert!(!out.contains("{  "), "no glue onto the open brace: {out:?}");
}

#[test]
fn add_node_into_nested_inline_empty_group_indents_close_brace() {
    // Opening a NESTED single-line body must drop its `}` to the GROUP's own
    // indent, not to column 0. The old `insert_before_close` only prepended a
    // newline, so `C`'s close brace landed at column 0 (valid-but-corrupt source
    // that compounds on later edits). Byte-exact to pin the indentation.
    let src = "A = Group() -> () {\n  C = Group() -> () {}\n}\n";
    let out = apply(src, vec![EditOp::AddNode { id: "d".into(), node_type: "Debug".into(), parent_group: Some("A.C".into()) }]);
    assert_eq!(out, "A = Group() -> () {\n  C = Group() -> () {\n    d = Debug {}\n  }\n}\n", "C's close brace at its own 2-space indent: {out:?}");
    parse_ok(&out);
}

// ─── Loop edit op tests ─────────────────────────────────────────────────────

#[test]
fn add_loop_at_top_level() {
    let src = "x = Text { value: \"a\" }\n";
    let out = apply(src, vec![EditOp::AddLoop { label: "my_loop".into(), parent_group: None }]);
    parse_ok(&out);
    assert!(out.contains("my_loop = Loop() -> () {"), "loop added: {out:?}");
    // Default body is empty: parallel defaults to false (sequential).
    assert!(!out.contains("parallel:"), "default config is empty: {out:?}");
}

#[test]
fn add_loop_inside_group() {
    let src = "g = Group() -> () {\n  x = Text { value: \"a\" }\n}\n";
    let out = apply(src, vec![EditOp::AddLoop { label: "inner".into(), parent_group: Some("g".into()) }]);
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "g.inner"), "inner loop nested in g: {out}");
}

#[test]
fn add_node_inside_loop() {
    let src = "my = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n}\n";
    let out = apply(src, vec![EditOp::AddNode { id: "p".into(), node_type: "Text".into(), parent_group: Some("my".into()) }]);
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "my.p"), "p nested in my loop: {out}");
}

#[test]
fn remove_loop_ungroups_children() {
    let src = "my = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n  body = Text {}\n}\n";
    let out = apply(src, vec![EditOp::RemoveLoop { loop_id: "my".into() }]);
    parse_ok(&out);
    assert!(!out.contains("Loop("), "loop declaration gone: {out:?}");
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "body"), "child body survives ungroup: {out:?}");
    // The config fields are gone (they belong to the loop).
    assert!(!out.contains("parallel:"), "config field removed: {out:?}");
}

#[test]
fn rename_loop_rewrites_header_and_outside_refs() {
    let src = "my = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n}\nd = Debug\nd.data = my.results\n";
    let out = apply(src, vec![EditOp::RenameLoop {
        loop_id: "my".into(),
        new_label: "renamed".into(),
    }]);
    parse_ok(&out);
    assert!(
        out.contains("renamed = Loop(items: List[String]) -> (results: List[String | Null])"),
        "header renamed: {out}",
    );
    assert!(
        out.contains("d.data = renamed.results"),
        "external reference rewritten: {out}",
    );
    assert!(!out.contains("my ="), "old header gone: {out}");
    assert!(!out.contains("my.results"), "old reference gone: {out}");
}

#[test]
fn rename_loop_scoped_id_disambiguates_same_local_label() {
    // CONTRACT: RenameLoop carries the loop's SCOPED id (mirror of RenameGroup),
    // so a loop is identified unambiguously even when two loops share a local
    // label in different scopes. Here `Inner` is a Loop under both `A` and `B`;
    // renaming A.Inner must rename ONLY that one (a bare-label op would hit
    // AmbiguousId and refuse). This is the depth>=2 case the scoped-id upgrade
    // unlocked.
    let src = "A = Group() -> () {\n  Inner = Loop() -> () {\n    d = Debug {}\n  }\n}\nB = Group() -> () {\n  Inner = Loop() -> () {\n    e = Debug {}\n  }\n}\n";
    let out = apply(src, vec![EditOp::RenameLoop { loop_id: "A.Inner".into(), new_label: "Renamed".into() }]);
    parse_ok(&out);
    let p = structure(&out);
    assert!(p.nodes.iter().any(|n| n.id == "A.Renamed"), "A.Inner loop renamed to A.Renamed: {out}");
    assert!(p.nodes.iter().any(|n| n.id == "B.Inner"), "B.Inner loop untouched: {out}");
    assert!(!p.nodes.iter().any(|n| n.id == "A.Inner"), "no stale A.Inner: {out}");
}

/// `is_err()` alone is too permissive: a regression that errored for
/// the WRONG reason (parse failure, NodeNotFound from a name
/// collision) would pass. Assert the specific kind-mismatch error
/// message so the ContainerKind tightening is locked in.
fn assert_kind_mismatch<T: std::fmt::Debug>(
    result: Result<T, EditError>,
    expected_kind: &str,
    actual_kind: &str,
) {
    let err = result.expect_err("expected kind-mismatch error");
    let msg = format!("{err}");
    assert!(
        msg.contains(&format!("a {actual_kind} decl")) && msg.contains(&format!("not a {expected_kind}")),
        "expected kind-mismatch error citing {expected_kind} vs {actual_kind}, got: {msg}"
    );
}

#[test]
fn rename_group_rejects_loop_target() {
    // RenameGroup is Group-only; routing a loop rename through it is
    // a caller bug, not a fallback we silently absorb. The webview
    // must emit RenameLoop for loops.
    let src = "my = Loop() -> () {\n  parallel: true\n}\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::RenameGroup {
            group: "my".into(),
            new_label: "newname".into(),
        }],
    );
    assert_kind_mismatch(result, "Group", "Loop");
}

#[test]
fn remove_group_rejects_loop_target() {
    // RemoveGroup is Group-only; same rationale as the rename pair.
    let src = "my = Loop() -> () {\n  parallel: true\n  body = Text {}\n}\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::RemoveGroup { group: "my".into() }],
    );
    // The honest kind-mismatch shape: the id EXISTS but is a Loop.
    // A "not found" here would send the user hunting for a typo in
    // an id that is perfectly fine.
    let err = result.expect_err("RemoveGroup on a Loop must error");
    let msg = format!("{err}");
    assert!(msg.contains("my"), "error must name the offending id: {msg}");
    assert!(
        msg.contains("is a Loop decl, not a Group"),
        "error must name the kind mismatch, not claim the container is missing: {msg}"
    );
}

#[test]
fn rename_loop_rejects_group_target() {
    // Symmetric: RenameLoop is Loop-only.
    let src = "g = Group() -> () {\n}\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::RenameLoop {
            loop_id: "g".into(),
            new_label: "other".into(),
        }],
    );
    assert_kind_mismatch(result, "Loop", "Group");
}

#[test]
fn rename_loop_rejects_node_target() {
    let src = "n = Text { value: \"x\" }\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::RenameLoop {
            loop_id: "n".into(),
            new_label: "other".into(),
        }],
    );
    assert_kind_mismatch(result, "Loop", "Node");
}

#[test]
fn update_loop_ports_rewrites_signature() {
    let src = "my = Loop() -> () {\n  parallel: true\n}\n";
    let out = apply(src, vec![EditOp::UpdateLoopPorts {
        loop_id: "my".into(),
        inputs: vec![PortSig { name: "items".into(), required: true, port_type: ("List[String]".into()), metadata: false }],
        outputs: vec![PortSig { name: "results".into(), required: true, port_type: ("List[String | Null]".into()), metadata: false }],
    }]);
    parse_ok(&out);
    assert!(out.contains("my = Loop(items: List[String]) -> (results: List[String | Null])"), "{out}");
    assert!(out.contains("parallel: true"), "config preserved: {out}");
}

#[test]
fn set_loop_config_inserts_field() {
    let src = "my = Loop() -> () {\n  parallel: true\n}\n";
    let out = apply(src, vec![EditOp::SetLoopConfig {
        loop_id: "my".into(),
        key: "maxIters".into(),
        value: "100".into(),
    }]);
    parse_ok(&out);
    assert!(out.contains("maxIters: 100"), "maxIters inserted: {out}");
    assert!(out.contains("parallel: true"), "existing config kept: {out}");
}

#[test]
fn set_loop_config_replaces_field_in_place() {
    let src = "my = Loop() -> () {\n  parallel: true\n  maxIters: 10\n}\n";
    let out = apply(src, vec![EditOp::SetLoopConfig {
        loop_id: "my".into(),
        key: "maxIters".into(),
        value: "999".into(),
    }]);
    parse_ok(&out);
    assert!(out.contains("maxIters: 999"), "value replaced: {out}");
    assert!(!out.contains("maxIters: 10"), "old value gone: {out}");
}

#[test]
fn remove_loop_config_field() {
    let src = "my = Loop() -> () {\n  parallel: true\n  maxIters: 10\n}\n";
    let out = apply(src, vec![EditOp::RemoveLoopConfig { loop_id: "my".into(), key: "maxIters".into() }]);
    parse_ok(&out);
    assert!(!out.contains("maxIters"), "field removed: {out}");
    assert!(out.contains("parallel: true"), "siblings kept: {out}");
}

#[test]
fn move_node_into_loop_works() {
    let src = "p = Text { value: \"a\" }\nmy = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n}\n";
    let out = apply(src, vec![EditOp::MoveNodeScope { node: "p".into(), target_group: Some("my".into()) }]);
    parse_ok(&out);
    let pp = structure(&out);
    assert!(pp.nodes.iter().any(|n| n.id == "my.p"), "p moved into loop: {out:?}");
    assert!(!pp.nodes.iter().any(|n| n.id == "p"), "no top-level orphan p: {out:?}");
}

#[test]
fn move_loop_scope_relocates_loop_into_group() {
    let src = "outer = Group() -> () {\n}\nmy = Loop() -> () {\n  parallel: true\n}\n";
    let out = apply(src, vec![EditOp::MoveLoopScope {
        loop_id: "my".into(),
        target_group: Some("outer".into()),
    }]);
    parse_ok(&out);
    // The loop's source-level decl now lives inside outer's body.
    // The lowered boundary nodes get scoped ids `outer.my__in` /
    // `outer.my__out` via flatten; here we just check the source
    // shape (the round-trip through structure() is exercised by the
    // group-move tests already).
    assert!(out.contains("outer = Group"), "outer survives: {out:?}");
    assert!(out.contains("my = Loop"), "my still present: {out:?}");
    assert!(out.contains("  my = Loop"), "my is indented under outer: {out:?}");
    assert!(!out.contains("\nmy = Loop"), "no top-level `my = Loop`: {out:?}");
    // Body content must travel with the loop. A regression where
    // move_scope rebuilt only the header would drop this.
    assert!(out.contains("parallel: true"), "loop config preserved across move: {out:?}");
}

#[test]
fn move_loop_scope_blocks_when_wired_across_scope() {
    // Symmetric with MoveGroupScope: Weft is same-scope-only, so a
    // move that would leave external wires referencing the loop
    // across the new scope boundary bails loudly. Exercises the
    // `connections_referencing` path for loops, which the basic
    // relocate test doesn't touch.
    let src = "outer = Group() -> () {\n}\nmy = Loop(items: List[String]) -> (results: List[String | Null]) {\n  parallel: true\n  over: [\"items\"]\n}\nd = Debug\nd.data = my.results\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::MoveLoopScope {
            loop_id: "my".into(),
            target_group: Some("outer".into()),
        }],
    );
    let err = result.expect_err("move with cross-scope wiring must bail");
    let msg = format!("{err}");
    assert!(
        msg.contains("connection") || msg.contains("scope"),
        "error must explain the scope-boundary block: {msg}"
    );
}

#[test]
fn move_group_scope_rejects_loop_target() {
    // MoveGroupScope is Group-only; webview must emit MoveLoopScope
    // for loops. Mirrors the rename/remove tightening.
    let src = "outer = Group() -> () {\n}\nmy = Loop() -> () {\n  parallel: true\n}\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::MoveGroupScope {
            group: "my".into(),
            target_group: Some("outer".into()),
        }],
    );
    assert_kind_mismatch(result, "Group", "Loop");
}

#[test]
fn move_loop_scope_rejects_group_target() {
    let src = "outer = Group() -> () {\n}\ng = Group() -> () {\n}\n";
    let result = apply_edits(
        src,
        "Untitled",
        &[EditOp::MoveLoopScope {
            loop_id: "g".into(),
            target_group: Some("outer".into()),
        }],
    );
    assert_kind_mismatch(result, "Loop", "Group");
}

#[test]
fn set_config_multiline_array_replaces_in_place() {
    let src = "my = Loop(test?) {\n  parallel: true\n  over: []\n  carry: []\n}\n";
    let out = apply(src, vec![EditOp::SetLoopConfig {
        loop_id: "my".into(),
        key: "carry".into(),
        value: "[\n  \"test\"\n]".into(),
    }]);
    parse_ok(&out);
    assert_eq!(out.matches("carry:").count(), 1, "carry should appear once: {out}");

    let out2 = apply(&out, vec![EditOp::SetLoopConfig {
        loop_id: "my".into(),
        key: "carry".into(),
        value: "[\n  \"test\",\n  \"foo\"\n]".into(),
    }]);
    parse_ok(&out2);
    assert_eq!(out2.matches("carry:").count(), 1, "second set still one carry: {out2}");
}

#[test]
fn set_config_batched_multiple_keys_replace_in_place() {
    // Simulate what the webview does: one click sends an update containing
    // ALL keys in data.config (because the optimistic update is `{...data.config, [key]: value}`).
    // createNodeUpdateHandler emits one set_config per key. None should duplicate.
    let src = "my = Loop() -> () {\n  parallel: true\n}\n";
    let out = apply(src, vec![
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "parallel".into(), value: "true".into() },
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "carry".into(), value: "[\n  \"a\"\n]".into() },
    ]);
    parse_ok(&out);
    assert_eq!(out.matches("carry:").count(), 1);
    assert_eq!(out.matches("parallel:").count(), 1);

    let out2 = apply(&out, vec![
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "parallel".into(), value: "true".into() },
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "carry".into(), value: "[\n  \"a\",\n  \"b\"\n]".into() },
    ]);
    parse_ok(&out2);
    assert_eq!(out2.matches("carry:").count(), 1);
    assert_eq!(out2.matches("parallel:").count(), 1);
}

#[test]
fn set_config_collapses_existing_duplicates() {
    // If the source already contains multiple fields with the same key (a
    // hand-edited file can hold anything), set_config edits the first AND
    // removes any duplicates so the next round-trip is clean.
    let src = "my = Loop() -> () {\n  parallel: true\n  carry: []\n  carry: [\"a\"]\n}\n";
    let out = apply(src, vec![
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "carry".into(), value: "[\n  \"b\"\n]".into() },
    ]);
    parse_ok(&out);
    assert_eq!(out.matches("carry:").count(), 1, "duplicates collapsed: {out}");
}

#[test]
fn set_config_same_key_twice_in_batch() {
    // Two set_config ops for the same key in one batch (two clicks within
    // debounce). The second must REPLACE the value the first set, not
    // append a second field.
    let src = "my = Loop() -> () {\n  parallel: true\n}\n";
    let out = apply(src, vec![
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "carry".into(), value: "[\"a\"]".into() },
        EditOp::SetLoopConfig { loop_id: "my".into(), key: "carry".into(), value: "[\"a\", \"b\"]".into() },
    ]);
    parse_ok(&out);
    assert_eq!(out.matches("carry:").count(), 1, "same-key batch should leave one: {out}");
}

#[test]
fn set_config_node_same_key_twice_in_batch() {
    let src = "t = Text {\n  value: \"x\"\n}\n";
    let out = apply(src, vec![
        EditOp::SetConfig { node: "t".into(), key: "style".into(), value: "\"a\"".into(), form: None },
        EditOp::SetConfig { node: "t".into(), key: "style".into(), value: "\"b\"".into(), form: None },
    ]);
    parse_ok(&out);
    assert_eq!(out.matches("style:").count(), 1, "same-key batch should leave one: {out}");
}

#[test]
fn end_to_end_recover_broken_loop_file() {
    // The broken file Quentin saw: duplicate over/carry from a pre-fix
    // race. A single set_config per key collapses its duplicates.
    let src = "myLoop = Loop(test?) {\n  parallel: true\n  over: []\n  over: []\n  carry: []\n  carry: [\n  \"test\"\n]\n  carry: [\n  \"test\"\n]\n}\n";
    let out = apply(src, vec![
        EditOp::SetLoopConfig { loop_id: "myLoop".into(), key: "carry".into(), value: "[\n  \"test\"\n]".into() },
    ]);
    parse_ok(&out);
    assert_eq!(out.matches("carry:").count(), 1, "carry collapsed: {out}");
    // over still duplicated until the user edits it; the next edit on over
    // collapses those too.
    let out2 = apply(&out, vec![
        EditOp::SetLoopConfig { loop_id: "myLoop".into(), key: "over".into(), value: "[]".into() },
    ]);
    parse_ok(&out2);
    assert_eq!(out2.matches("over:").count(), 1, "over collapsed: {out2}");
}

#[test]
fn set_config_does_not_accumulate_blank_lines() {
    // Each set_config must layout the inserted field cleanly: one newline
    // between the previous decl's last token and the new one, never more.
    // Without the explicit-layout helper, every iteration leaked an extra
    // blank line into the body (snippet trailing + body trailing).
    let src0 = "myLoop = Loop() -> () {\n  parallel: true\n}\n";
    let src1 = apply(src0, vec![
        EditOp::SetLoopConfig { loop_id: "myLoop".into(), key: "over".into(), value: "[\n  \"test\"\n]".into() },
    ]);
    let src2 = apply(&src1, vec![
        EditOp::SetLoopConfig { loop_id: "myLoop".into(), key: "carry".into(), value: "[]".into() },
    ]);
    let src3 = apply(&src2, vec![
        EditOp::SetLoopConfig { loop_id: "myLoop".into(), key: "over".into(), value: "[\n  \"test2\"\n]".into() },
    ]);
    parse_ok(&src3);
    // No three-in-a-row newlines: that pattern is the symptom of a leaked
    // blank line between two adjacent decls.
    assert!(!src3.contains("\n\n\n"), "no triple-newline run: {src3}");
    assert!(!src3.contains("\n\n  parallel"), "no blank before parallel: {src3}");
    assert!(!src3.contains("\n\n  over"), "no blank before over: {src3}");
    assert!(!src3.contains("\n\n  carry"), "no blank before carry: {src3}");
}


#[test]
fn update_ports_inside_loop_body_keeps_layout() {
    // Editing a port on a decl that lives inside a loop body must not touch
    // the surrounding decls or the loop's config layout.
    let src = "myLoop = Loop(numbers?: List[Number]) -> () {\n  carry: []\n  over: [\"numbers\"]\n  execPython1 = ExecPython() {}\n}\n\nrange1 = Range {\n  from: \"0\"\n}\nmyLoop.numbers = range1.values\n";
    let out = apply(src, vec![
        EditOp::UpdateNodePorts {
            node: "myLoop.execPython1".into(),
            inputs: vec![
                crate::edit::PortSig { name: "number".into(), required: false, port_type: ("".into()), metadata: false },
            ],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        },
    ]);
    parse_ok(&out);
    assert!(out.contains("\n  execPython1 = ExecPython(number?) {}"), "2-space indent preserved: {out}");
    assert!(out.ends_with("myLoop.numbers = range1.values\n"), "trailing connection intact: {out}");
}

#[test]
fn update_ports_at_root_does_not_glue_onto_preceding_connection() {
    // Bug repro: at file root, the parser attaches a decl's leading
    // newline as the decl's OWN first child token. splice_decl removes the
    // whole decl (including that token) on a port edit; if the replacement
    // doesn't re-inject the newline, the new decl glues onto the previous
    // CONNECTION line. Quentin saw this produce
    // `myLoop.numbers = range1.valuesexecPython1 = ExecPython...`.
    let src = "myLoop = Loop() -> () {\n  parallel: true\n}\n\nrange1 = Range {\n  from: \"0\"\n}\nmyLoop.numbers = range1.values\nexecPython1 = ExecPython() {}\n";
    let out = apply(src, vec![
        EditOp::UpdateNodePorts {
            node: "execPython1".into(),
            inputs: vec![
                crate::edit::PortSig { name: "test".into(), required: false, port_type: ("".into()), metadata: false },
            ],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        },
    ]);
    parse_ok(&out);
    assert!(!out.contains("range1.valuesexec_python"), "no glue: {out}");
    assert!(out.contains("range1.values\nexecPython1"), "newline kept between connection and decl: {out}");
}

#[test]
fn update_ports_does_not_double_indent() {
    // Bug repro: rebuild_decl used to prepend the decl's current
    // leading_indent AND keep the leading-WS sibling token, doubling the
    // indent on every edit (a 2-space child would become 4, then 8...).
    let src = "myLoop = Loop() -> () {\n  parallel: true\n  execPython1 = ExecPython() {}\n}\n";
    let out = apply(src, vec![
        EditOp::UpdateNodePorts {
            node: "myLoop.execPython1".into(),
            inputs: vec![
                crate::edit::PortSig { name: "test".into(), required: false, port_type: ("".into()), metadata: false },
            ],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        },
    ]);
    parse_ok(&out);
    assert!(out.contains("\n  execPython1 = ExecPython(test"), "still 2-space: {out}");
    assert!(!out.contains("\n    execPython1 = ExecPython(test"), "no 4-space drift: {out}");

    // Edit again. The indent must remain 2-space.
    let out2 = apply(&out, vec![
        EditOp::UpdateNodePorts {
            node: "myLoop.execPython1".into(),
            inputs: vec![
                crate::edit::PortSig { name: "again".into(), required: false, port_type: ("".into()), metadata: false },
            ],
            outputs: vec![],
            removed_inputs: vec![],
            removed_outputs: vec![],
        },
    ]);
    parse_ok(&out2);
    assert!(out2.contains("\n  execPython1 = ExecPython(again"), "still 2-space after second edit: {out2}");
    assert!(!out2.contains("\n    execPython1"), "no drift on repeat: {out2}");
}

#[test]
fn move_scope_into_loop_uses_body_indent() {
    let src = "myLoop = Loop(numbers?: List[Number]) -> () {\n  parallel: true\n}\nexecPython1 = ExecPython() {}\n";
    let out = apply(src, vec![
        EditOp::MoveNodeScope {
            node: "execPython1".into(),
            target_group: Some("myLoop".into()),
        },
    ]);
    parse_ok(&out);
    assert!(out.contains("\n  execPython1 = ExecPython"), "moved decl gets 2-space indent: {out}");
}

#[test]
fn move_scope_into_loop_with_multiline_carry_field() {
    // The body's last child before `}` is a multi-line JSON value. The
    // helper that finds the body's content indent must read the body's
    // first field, not the JSON value's closing line.
    let src = "myLoop = Loop(numbers?: List[Number]) -> () {\n  carry: [\n  \"acc\"\n]\n  over: [\n  \"numbers\"\n]\n}\nexecPython1 = ExecPython() {}\n";
    let out = apply(src, vec![
        EditOp::MoveNodeScope {
            node: "execPython1".into(),
            target_group: Some("myLoop".into()),
        },
    ]);
    parse_ok(&out);
    assert!(out.contains("\n  execPython1 = ExecPython"), "moved decl gets body's 2-space indent: {out}");
}

#[test]
fn set_loop_config_preserves_nested_closing_brace_indent() {
    // Inserting a config field into a NESTED container used to splice
    // a bare trailing "\n" before `}`, dropping the brace's own indent
    // to column 0 (and the misalignment persisted across edits).
    let src = "g = Group {\n  my = Loop() -> () {\n    parallel: true\n  }\n}\n";
    let out = apply(src, vec![EditOp::SetLoopConfig {
        loop_id: "g.my".into(),
        key: "maxIters".into(),
        value: "5".into(),
    }]);
    parse_ok(&out);
    assert!(
        out.contains("maxIters: 5\n  }"),
        "the loop's closing brace keeps its 2-space indent: {out}"
    );
}

#[test]
fn move_container_into_own_descendant_is_rejected_before_mutating() {
    // Remove-then-resolve would otherwise fail mid-mutation with a
    // misleading NodeNotFound for a target that exists (it was
    // removed along with the moved subtree).
    let src = "outer = Group {\n  inner = Group {\n    t = Text {}\n  }\n}\n";
    let err = apply_edits(
        src,
        "Untitled",
        &[EditOp::MoveGroupScope { group: "outer".into(), target_group: Some("outer.inner".into()) }],
    )
    .expect_err("moving a container into its own descendant must error");
    let msg = format!("{err}");
    assert!(
        msg.contains("itself or its own descendant"),
        "error names the actual problem: {msg}"
    );

    let err2 = apply_edits(
        src,
        "Untitled",
        &[EditOp::MoveGroupScope { group: "outer".into(), target_group: Some("outer".into()) }],
    )
    .expect_err("moving a container into itself must error");
    let msg2 = format!("{err2}");
    assert!(
        msg2.contains("itself or its own descendant"),
        "error names the actual problem: {msg2}"
    );
}

// ── inline-expression nodes are addressable ─────────────────────────────────
//
// The graph renders an inline expression's synthesized anon node
// (`host__key`) as a normal node; these pin that the edit layer can
// resolve and edit it in place (SetConfig / RemoveConfig), remove the
// whole expression (RemoveNode), and refuses everything that would need
// the anon id to exist in source (wiring, renaming, labeling).

/// Fetch a compiled node's config value, to prove an edit's value
/// round-trips source -> parse -> value (not just source text).
fn compiled_config(src: &str, node_id: &str, key: &str) -> Option<serde_json::Value> {
    let (project, _) = crate::weft_compiler::compile_lenient(
        src,
        uuid::Uuid::nil(),
        crate::file_reader::CompileFs::none(),
        crate::weft_compiler::IncludeMode::Interface,
        None,
    );
    let node = project.nodes.iter().find(|n| n.id == node_id)?;
    node.config.get(key).cloned()
}

#[test]
fn set_config_edits_an_inline_node_in_config_field_form() {
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data".into(), key: "value".into(), value: "\"bye\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("value: \"bye\""), "{out}");
    assert_eq!(compiled_config(&out, "a__data", "value"), Some(serde_json::json!("bye")));
    assert_reversible(src, vec![EditOp::SetConfig {
        node: "a__data".into(), key: "value".into(), value: "\"bye\"".into(), form: None,
    }]);
}

#[test]
fn set_config_edits_an_inline_node_in_assignment_form() {
    let src = "b = Debug\nb.data = Text { value: \"x\" }.value\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "b__data".into(), key: "value".into(), value: "\"y\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("value: \"y\""), "{out}");
    assert_eq!(compiled_config(&out, "b__data", "value"), Some(serde_json::json!("y")));
}

#[test]
fn set_config_edits_a_nested_inline_node() {
    // The inner inline is the value of the outer inline's `value` field:
    // its anon id is `a__data__value` (host `a__data`, key `value`).
    let src = "a = Debug\na.data = Text { value: Template { template: \"t\" }.text }.value\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data__value".into(), key: "template".into(), value: "\"u\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("template: \"u\""), "{out}");
    assert_eq!(compiled_config(&out, "a__data__value", "template"), Some(serde_json::json!("u")));
}

#[test]
fn set_config_edits_a_group_scoped_inline_node() {
    let src = "g = Group() -> () {\n  b = Debug\n  b.data = Text { value: \"x\" }.value\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "g.b__data".into(), key: "value".into(), value: "\"z\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("value: \"z\""), "{out}");
    assert_eq!(compiled_config(&out, "g.b__data", "value"), Some(serde_json::json!("z")));
}

#[test]
fn set_config_inserts_a_fresh_field_on_an_inline_node() {
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data".into(), key: "style".into(), value: "\"loud\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert_eq!(compiled_config(&out, "a__data", "style"), Some(serde_json::json!("loud")));
}

#[test]
fn remove_config_on_an_inline_node_removes_the_field() {
    let src = "a = Debug {\n  data: Text { value: \"hi\" style: \"soft\" }.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveConfig {
        node: "a__data".into(), key: "style".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(!out.contains("style"), "{out}");
    assert!(out.contains("value: \"hi\""), "the other field survives: {out}");
}

#[test]
fn set_config_on_an_inline_node_refuses_the_statement_form() {
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n}\n";
    let err = apply_edits(src, "Untitled", &[EditOp::SetConfig {
        node: "a__data".into(), key: "value".into(), value: "\"x\"".into(),
        form: Some(ValueForm::Connection),
    }])
    .expect_err("an inline node's fields have no statement form");
    assert!(format!("{err}").contains("inline node"), "{err}");
}

#[test]
fn remove_node_on_an_inline_deletes_the_whole_expression() {
    // Config-field form: the field goes, the host node stays.
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n  style: \"loud\"\n}\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "a__data".into() }]);
    parse_ok(&out);
    assert!(!out.contains("Text"), "{out}");
    assert!(out.contains("style: \"loud\""), "sibling field survives: {out}");
    assert!(out.contains("a = Debug"), "host survives: {out}");

    // Assignment form: the statement line goes, the host stays bare.
    let src = "b = Debug\nb.data = Text { value: \"x\" }.value\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "b__data".into() }]);
    parse_ok(&out);
    assert!(!out.contains("Text"), "{out}");
    assert!(out.contains("b = Debug"), "{out}");
}

#[test]
fn wiring_an_inline_node_de_inlines_it_with_the_wire_kept() {
    // Fan-out from an inline's output: the inline is extracted as a
    // named node, its wire to the host becomes explicit, and the new
    // edge lands on the extracted node.
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n}\nc = Sink\n";
    let out = apply(src, vec![EditOp::AddEdge {
        source: "a__data".into(), source_port: "value".into(),
        target: "c".into(), target_port: "input".into(), scope_group: None, path: vec![],
    }]);
    parse_ok(&out);
    assert!(out.contains("aData = Text"), "extracted named node: {out}");
    assert!(out.contains("data: aData.value"), "the host wire became explicit: {out}");
    assert!(out.contains("c.input = aData.value"), "the new edge exists: {out}");
    let edges = compiled_edges(&out);
    assert!(edges.contains(&("aData".into(), "a".into())), "host wire survives: {edges:?}");
    assert!(edges.contains(&("aData".into(), "c".into())), "new edge exists: {edges:?}");
}

#[test]
fn labeling_an_inline_node_works_in_place() {
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n}\n";
    let out = apply(src, vec![EditOp::SetLabel {
        node: "a__data".into(), label: Some("My Text".into()),
    }]);
    parse_ok(&out);
    assert!(out.contains("_label: \"My Text\""), "{out}");
    assert!(out.contains("data: Text {"), "still inline: {out}");
}

#[test]
fn moving_an_inline_within_its_own_scope_is_a_no_op() {
    let src = "a = Debug {\n  data: Text { value: \"hi\" }.value\n}\n";
    let (out, _) = apply_edits(src, "Untitled", &[EditOp::MoveNodeScope {
        node: "a__data".into(), target_group: None,
    }]).expect("in-place move is a no-op");
    assert_eq!(out, src, "a drag ended in place must not restructure the source");
}

// ── per-widget value round-trips ────────────────────────────────────────────
//
// One value per widget-kind value SHAPE: set through the edit layer,
// re-parse, and compare the COMPILED value (not source text), so a
// formatter/parser drift on any shape fails here. (defect 6 of the
// unified-input audit: no such round-trip existed, which is how dead
// defaults and dropped members survived.)
#[test]
fn per_widget_value_shapes_round_trip_through_source() {
    let cases: Vec<(&str, serde_json::Value)> = vec![
        ("\"text value\"", serde_json::json!("text value")),          // text/textarea/password/select/code
        ("2.5", serde_json::json!(2.5)),                              // number (float)
        ("42", serde_json::json!(42)),                                // number (integer)
        ("true", serde_json::json!(true)),                            // checkbox
        ("[\"a\", \"b\"]", serde_json::json!(["a", "b"])),           // multiselect
        (
            "[{\"kind\": \"display\", \"key\": \"k\"}]",
            serde_json::json!([{"kind": "display", "key": "k"}]),
        ),                                                            // entry_list
        (
            "{\"id\": \"grant-1\", \"identity\": \"Q @ Acme\"}",
            serde_json::json!({"id": "grant-1", "identity": "Q @ Acme"}),
        ),                                                            // access ({id, identity} connect handle)
        (
            "{\"id\": \"C42\", \"label\": \"#general\"}",
            serde_json::json!({"id": "C42", "label": "#general"}),
        ),                                                            // remote_select ({id, label} pick)
    ];
    for (token, expected) in cases {
        let src = "t = Text\n";
        let out = apply(src, vec![EditOp::SetConfig {
            node: "t".into(), key: "value".into(), value: token.into(), form: None,
        }]);
        parse_ok(&out);
        assert_eq!(
            compiled_config(&out, "t", "value"),
            Some(expected.clone()),
            "shape {token} must survive set -> source -> parse"
        );
    }
}

#[test]
fn set_config_edits_a_three_level_nested_inline_node() {
    // X's field v holds Y, whose field w holds Z: anon ids chain
    // `a__data`, `a__data__v`, `a__data__v__w`.
    let src = "a = Debug\na.data = X { v: Y { w: Z { u: \"1\" }.o }.o }.o\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data__v__w".into(), key: "u".into(), value: "\"2\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("u: \"2\""), "{out}");
    assert_eq!(compiled_config(&out, "a__data__v__w", "u"), Some(serde_json::json!("2")));

    // Editing the MIDDLE of the chain works too (a fresh field lands in
    // Y's body, not in X's or Z's).
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data__v".into(), key: "extra".into(), value: "5".into(), form: None,
    }]);
    parse_ok(&out);
    assert_eq!(compiled_config(&out, "a__data__v", "extra"), Some(serde_json::json!(5)));
    assert_eq!(compiled_config(&out, "a__data", "extra"), None, "the outer inline is untouched");
    assert_eq!(compiled_config(&out, "a__data__v__w", "extra"), None, "the inner inline is untouched");
}

#[test]
fn remove_node_on_a_middle_inline_extracts_its_children() {
    // GRAPH semantics: deleting Y removes Y and its wires; Z (Y's own
    // driver) survives, DE-INLINED into a named orphan node. The outer
    // X keeps its other fields and simply loses its `v` driver.
    let src = "a = Debug\na.data = X { v: Y { w: Z { u: \"1\" }.o }.o keep: \"k\" }.o\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "a__data__v".into() }]);
    parse_ok(&out);
    assert!(!out.contains("Y {"), "the removed inline is gone: {out}");
    assert!(out.contains("X {"), "the outer inline survives: {out}");
    assert!(out.contains("keep: \"k\""), "the outer inline's sibling field survives: {out}");
    // Z survives as a named node with its config intact.
    assert!(out.contains("= Z {"), "the nested child was extracted, not deleted: {out}");
    let nodes = compiled_node_ids(&out);
    assert!(nodes.iter().any(|n| n == "aDataVW"), "extracted orphan exists: {nodes:?}");
    assert_eq!(compiled_config(&out, "aDataVW", "u"), Some(serde_json::json!("1")));
}

#[test]
fn sibling_inline_nodes_edit_independently() {
    let src = "h = Sink {\n  x: Text { value: \"1\" }.value\n  y: Text { value: \"2\" }.value\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "h__x".into(), key: "value".into(), value: "\"changed\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert_eq!(compiled_config(&out, "h__x", "value"), Some(serde_json::json!("changed")));
    assert_eq!(compiled_config(&out, "h__y", "value"), Some(serde_json::json!("2")), "the sibling is untouched");
}

/// Inline GROUPS stay forbidden: the source parses (so the graph can
/// render the error) but the compile rejects it loudly, and the edit
/// layer can still cleanly DELETE the bad expression (the recovery),
/// while in-place edits on it behave like any inline (no corruption).
#[test]
fn inline_groups_are_rejected_by_compile_and_removable_by_edit() {
    let src = "a = Debug {\n  data: Group { }.out\n}\n";
    let (_, errors) = crate::weft_compiler::compile_lenient(
        src,
        uuid::Uuid::nil(),
        crate::file_reader::CompileFs::none(),
        crate::weft_compiler::IncludeMode::Interface,
        None,
    );
    assert!(
        errors.iter().any(|e| e.message.contains("a Group cannot be written inline")),
        "{errors:?}"
    );

    // The recovery: removing the anon node deletes the whole bad value.
    let out = apply(src, vec![EditOp::RemoveNode { node: "a__data".into() }]);
    parse_ok(&out);
    assert!(!out.contains("Group"), "{out}");
    assert!(out.contains("a = Debug"), "{out}");
}

/// Compiled node ids + edges of a source, for asserting graph shape
/// after de-inlining ops (the source text may legally differ as long as
/// the graph is the same).
fn compiled_node_ids(src: &str) -> Vec<String> {
    let (project, _) = crate::weft_compiler::compile_lenient(
        src,
        uuid::Uuid::nil(),
        crate::file_reader::CompileFs::none(),
        crate::weft_compiler::IncludeMode::Interface,
        None,
    );
    project.nodes.iter().map(|n| n.id.clone()).collect()
}

fn compiled_edges(src: &str) -> Vec<(String, String)> {
    let (project, _) = crate::weft_compiler::compile_lenient(
        src,
        uuid::Uuid::nil(),
        crate::file_reader::CompileFs::none(),
        crate::weft_compiler::IncludeMode::Interface,
        None,
    );
    project.edges.iter().map(|e| (e.source.clone(), e.target.clone())).collect()
}

#[test]
fn removing_the_synthesized_wire_extracts_the_inline_as_an_orphan() {
    // Statement form: unlink `a__data.value -> a.data`. The wire goes,
    // the node survives named, the host input is bare.
    let src = "a = Debug\na.data = Text { value: \"x\" }.value\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "a__data".into(), source_port: "value".into(),
        target: "a".into(), target_port: "data".into(), scope_group: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("aData = Text"), "orphan extracted: {out}");
    assert!(compiled_edges(&out).is_empty(), "the wire is gone: {out}");
    assert_eq!(compiled_config(&out, "aData", "value"), Some(serde_json::json!("x")));

    // Braces form: same semantics.
    let src = "a = Debug {\n  data: Text { value: \"x\" }.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "a__data".into(), source_port: "value".into(),
        target: "a".into(), target_port: "data".into(), scope_group: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("aData = Text"), "orphan extracted: {out}");
    assert!(compiled_edges(&out).is_empty(), "the wire is gone: {out}");
}

#[test]
fn removing_a_braces_endpoint_wire_drops_the_field() {
    let src = "t = Text { value: \"v\" }\na = Debug {\n  data: t.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "t".into(), source_port: "value".into(),
        target: "a".into(), target_port: "data".into(), scope_group: None,
    }]);
    parse_ok(&out);
    assert!(compiled_edges(&out).is_empty(), "{out}");
    assert!(out.contains("t = Text"), "the source node survives: {out}");
}

#[test]
fn replacing_an_inline_driver_with_an_edge_extracts_it_as_an_orphan() {
    let src = "t = Text { value: \"new\" }\na = Debug\na.data = Old { v: \"1\" }.o\n";
    let out = apply(src, vec![EditOp::AddEdge {
        source: "t".into(), source_port: "value".into(),
        target: "a".into(), target_port: "data".into(), scope_group: None, path: vec![],
    }]);
    parse_ok(&out);
    assert!(out.contains("aData = Old"), "old driver survives as an orphan: {out}");
    let edges = compiled_edges(&out);
    assert!(edges.contains(&("t".into(), "a".into())), "{edges:?}");
    assert!(!edges.iter().any(|(s, _)| s == "aData"), "old driver is unwired: {edges:?}");
}

#[test]
fn replacing_a_braces_endpoint_driver_removes_that_field() {
    let src = "t = Text { value: \"1\" }\nu = Text { value: \"2\" }\na = Debug {\n  data: t.value\n}\n";
    let out = apply(src, vec![EditOp::AddEdge {
        source: "u".into(), source_port: "value".into(),
        target: "a".into(), target_port: "data".into(), scope_group: None, path: vec![],
    }]);
    parse_ok(&out);
    let edges = compiled_edges(&out);
    assert!(edges.contains(&("u".into(), "a".into())), "{edges:?}");
    assert!(!edges.contains(&("t".into(), "a".into())), "old driver replaced: {edges:?}");
}

#[test]
fn set_config_over_an_inline_driven_key_extracts_the_old_driver() {
    let src = "a = Debug {\n  data: Text { value: \"x\" }.value\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a".into(), key: "data".into(), value: "\"literal\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("aData = Text"), "old driver survives as an orphan: {out}");
    assert_eq!(compiled_config(&out, "aData", "value"), Some(serde_json::json!("x")));
    // The literal now drives the input (it lands in the compiled
    // definition on the host).
    let (project, _) = crate::weft_compiler::compile_lenient(
        &out, uuid::Uuid::nil(), crate::file_reader::CompileFs::none(),
        crate::weft_compiler::IncludeMode::Interface, None,
    );
    let a = project.nodes.iter().find(|n| n.id == "a").unwrap();
    let value = a.port_literals.get("data").or_else(|| a.config.get("data"));
    assert_eq!(value, Some(&serde_json::json!("literal")), "{out}");
}

#[test]
fn removing_a_host_extracts_its_inline_drivers_as_orphans() {
    // Braces AND statement drivers, plus a braces-endpoint wire from a
    // third node: deleting the host keeps every neighbor alive.
    let src = "t = Text { value: \"t\" }\na = Sink {\n  x: One { v: \"1\" }.o\n  y: t.value\n}\na.z = Two { w: \"2\" }.o\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "a".into() }]);
    parse_ok(&out);
    assert!(!out.contains("a = Sink"), "{out}");
    assert!(out.contains("aX = One"), "braces inline driver extracted: {out}");
    assert!(out.contains("aZ = Two"), "statement inline driver extracted: {out}");
    assert!(out.contains("t = Text"), "plain neighbor survives: {out}");
    assert!(compiled_edges(&out).is_empty(), "every wire died with the node: {out}");
    assert_eq!(compiled_config(&out, "aX", "v"), Some(serde_json::json!("1")));
    assert_eq!(compiled_config(&out, "aZ", "w"), Some(serde_json::json!("2")));
}

#[test]
fn removing_a_node_clears_braces_endpoint_wires_to_it() {
    // `a` consumes `t.value` in braces form; deleting `t` must clear
    // that field or it dangles into a compile error.
    let src = "t = Text { value: \"v\" }\na = Debug {\n  data: t.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "t".into() }]);
    parse_ok(&out);
    assert!(!out.contains("t.value"), "the dangling braces wire is cleared: {out}");
    assert!(out.contains("a = Debug"), "{out}");
}

#[test]
fn inserting_into_a_one_line_body_keeps_it_one_line() {
    // A one-liner grows comma-joined instead of having newline layout
    // spliced mid-line (which would mangle an inline node's body).
    let src = "a = Debug\na.data = Custom { x: 1 }.out\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data".into(), key: "v".into(), value: "\"2\"".into(), form: None,
    }]);
    parse_ok(&out);
    assert!(out.contains("Custom { x: 1, v: \"2\" }.out"), "one line stays one line: {out}");
    assert_eq!(compiled_config(&out, "a__data", "v"), Some(serde_json::json!("2")), "{out}");
}

#[test]
fn set_config_on_a_bodyless_inline_synthesizes_a_body_and_keeps_the_wire() {
    // `data: Foo().out` is a bodyless inline expression. Parentheses
    // distinguish creation from a reference to an uppercase node ID.
    // Inserting a field must preserve the type, signature and output,
    // never degrade the value into a JSON object literal (which would
    // silently delete the node and its wire).
    let src = "a = Debug {\n  data: Foo().out\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "a__data".into(), key: "v".into(), value: "\"x\"".into(), form: None,
    }]);
    parse_ok(&out);
    let nodes = compiled_node_ids(&out);
    assert!(nodes.iter().any(|n| n == "a__data"), "the inline node survives: {nodes:?}\n{out}");
    assert!(
        compiled_edges(&out).iter().any(|(s, t)| s == "a__data" && t == "a"),
        "the wire survives: {out}"
    );
    assert_eq!(compiled_config(&out, "a__data", "v"), Some(serde_json::json!("x")), "{out}");
}

#[test]
fn removing_a_host_clears_a_self_reference_inside_its_own_inline_driver() {
    // The braces-endpoint wire back to the host lives INSIDE the
    // host's own inline driver. Extraction re-parses the driver, so
    // the reference must be cleared BEFORE the extraction or the
    // extracted orphan keeps a dangling `a.value`.
    let src = "a = Debug {\n  data: Custom {\n    inner: a.value\n  }.out\n}\n";
    let out = apply(src, vec![EditOp::RemoveNode { node: "a".into() }]);
    parse_ok(&out);
    assert!(!out.contains("a.value"), "no dangling reference to the removed host: {out}");
    let nodes = compiled_node_ids(&out);
    assert!(nodes.iter().any(|n| n == "aData"), "the driver survives as an orphan: {nodes:?}\n{out}");
    assert!(!nodes.iter().any(|n| n == "a"), "{nodes:?}");
    assert!(
        compiled_edges(&out).iter().all(|(s, t)| s != "a" && t != "a"),
        "no compiled edge references the removed host: {out}"
    );
}

#[test]
fn extraction_inside_a_group_stays_in_the_group() {
    let src = "g = Group() -> () {\n  b = Debug\n  b.data = Text { value: \"x\" }.value\n}\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "g.b__data".into(), source_port: "value".into(),
        target: "b".into(), target_port: "data".into(), scope_group: Some("g".into()),
    }]);
    parse_ok(&out);
    let nodes = compiled_node_ids(&out);
    assert!(nodes.iter().any(|n| n == "g.bData"), "orphan lives INSIDE the group: {nodes:?}\n{out}");
}

#[test]
fn updating_ports_on_an_inline_de_inlines_it() {
    let src = "a = Debug\na.data = Custom { v: \"1\" }.o\n";
    let out = apply(src, vec![EditOp::UpdateNodePorts {
        node: "a__data".into(),
        inputs: vec![],
        outputs: vec![PortSig { name: "o".into(), required: true, port_type: ("String".into()), metadata: false }],
        removed_inputs: vec![],
        removed_outputs: vec![],
    }]);
    parse_ok(&out);
    assert!(out.contains("aData = Custom"), "{out}");
    assert!(out.contains("-> (o: String)"), "signature written: {out}");
    assert!(compiled_edges(&out).contains(&("aData".into(), "a".into())), "wire kept: {out}");
}
#[test]
fn set_config_on_a_bodyless_decl_keeps_its_leading_newlines() {
    // A decl can CARRY the newlines separating it from the previous
    // statement as its own leading trivia. Synthesizing a body rebuilds
    // the whole decl, so that trivia must be re-emitted verbatim; the
    // historical failure fused the decl onto the line above
    // (`debug1.data = n.rowsgoogleAccess1 = GoogleAccess {`),
    // corrupting the source. Exactly the connect gesture's shape: a
    // bodyless access node, mid-file, receiving its connection handle.
    let src = "googleSheetsRead1 = GoogleSheetsRead\n\ndebug1 = Debug {}\ndebug1.data = googleSheetsRead1.rows\n\ngoogleAccess1 = GoogleAccess\ngoogleSheetsRead1.account = googleAccess1.access\n";
    let value = "{\n  \"id\": \"6a46700e\",\n  \"identity\": \"admin@weavemind.ai\"\n}";
    let ops = vec![EditOp::SetConfig {
        node: "googleAccess1".into(),
        key: "account".into(),
        value: value.into(),
        form: None,
    }];
    let out = apply(src, ops.clone());
    parse_ok(&out);
    assert!(!out.contains("rowsgoogleAccess1"), "newline eaten: {out}");
    assert!(
        out.contains("googleSheetsRead1.rows\n\ngoogleAccess1 = GoogleAccess {"),
        "the blank line between statements survives: {out}"
    );
    assert_reversible(src, ops);
}




/// A container's interface port takes a value from the editor, written
/// as a statement beside the container. `_should_flow` is the one key a
/// container also reads inside its braces, so it keeps whichever form
/// the author wrote.
#[test]
fn set_config_writes_a_container_port_value() {
    let src = "g = Group(x: String) -> (y: String) {\n  self.y = self.x\n}\n";

    let out = apply(src, vec![EditOp::SetConfig {
        node: "g".into(), key: "x".into(), value: "\"hi\"".into(), form: None,
    }]);
    assert!(out.contains("g.x = \"hi\""), "statement form beside the group: {out}");

    // A second write finds the statement and rewrites it in place.
    let out2 = apply(&out, vec![EditOp::SetConfig {
        node: "g".into(), key: "x".into(), value: "\"bye\"".into(), form: None,
    }]);
    assert!(out2.contains("g.x = \"bye\""), "{out2}");
    assert_eq!(out2.matches("g.x =").count(), 1, "one statement, not two: {out2}");

    // `_should_flow` in the braces stays in the braces.
    let braced = "g = Group(x: String) -> (y: String) {\n  _should_flow: false\n  self.y = self.x\n}\n";
    let out3 = apply(braced, vec![EditOp::SetConfig {
        node: "g".into(), key: "_should_flow".into(), value: "true".into(),
        form: Some(crate::edit::ValueForm::Inline),
    }]);
    assert!(out3.contains("_should_flow: true"), "{out3}");
}

/// Only a DECLARED in-port may be written as `g.key = value`: anything
/// else would emit source the compiler then rejects. A loop knob is
/// refused with a pointer at its real home.
#[test]
fn set_config_refuses_a_key_that_is_not_a_container_port() {
    let group = "g = Group(x: String) -> (y: String) {\n  self.y = self.x\n}\n";
    let err = apply_edits(group, "Untitled", &[EditOp::SetConfig {
        node: "g".into(), key: "typo".into(), value: "\"v\"".into(), form: None,
    }])
    .unwrap_err();
    assert!(
        matches!(&err, EditError::InvalidArgument(m) if m.contains("not a port of the group")),
        "{err:?}"
    );

    let lp = "l = Loop(x: String) -> (y: String) {\n  over: items\n  self.y = self.x\n}\n";
    let err = apply_edits(lp, "Untitled", &[EditOp::SetConfig {
        node: "l".into(), key: "over".into(), value: "\"v\"".into(), form: None,
    }])
    .unwrap_err();
    assert!(
        matches!(&err, EditError::InvalidArgument(m) if m.contains("SetLoopConfig")),
        "loop knobs are named to their real home: {err:?}"
    );
}

/// An include alias is a container with no braces: a value for one of
/// its ports is the statement `alias.key = value` and nothing else. The
/// braces form is refused, a rewrite finds the statement, clearing
/// removes it, the gate goes the same way, and the form toggle has
/// nothing to flip.
#[test]
fn set_config_writes_an_include_port_value_as_a_statement() {
    let src = "keep = @include(\"store.weft\")\nout = Debug {}\nout.data = keep.stored\n";

    let out = apply(src, vec![EditOp::SetConfig {
        node: "keep".into(), key: "n".into(), value: "7".into(), form: Some(crate::edit::ValueForm::Connection),
    }]);
    assert!(out.contains("keep.n = 7"), "statement form beside the alias: {out}");

    let out2 = apply(&out, vec![EditOp::SetConfig {
        node: "keep".into(), key: "n".into(), value: "8".into(), form: None,
    }]);
    assert!(out2.contains("keep.n = 8"), "{out2}");
    assert_eq!(out2.matches("keep.n =").count(), 1, "one statement, not two: {out2}");

    let out3 = apply(&out2, vec![EditOp::SetConfig {
        node: "keep".into(), key: "_should_flow".into(), value: "false".into(), form: None,
    }]);
    assert!(out3.contains("keep._should_flow = false"), "the gate is a statement too: {out3}");

    let out4 = apply(&out3, vec![EditOp::RemoveConfig {
        node: "keep".into(), key: "n".into(), form: Some(crate::edit::ValueForm::Connection),
    }]);
    assert!(!out4.contains("keep.n"), "cleared: {out4}");

    let err = apply_edits(src, "Untitled", &[EditOp::SetConfig {
        node: "keep".into(), key: "n".into(), value: "7".into(), form: Some(crate::edit::ValueForm::Inline),
    }])
    .unwrap_err();
    assert!(
        matches!(&err, EditError::InvalidArgument(m) if m.contains("has no braces form")),
        "{err:?}"
    );
    let err = apply_edits(&out, "Untitled", &[EditOp::SetValueForm {
        node: "keep".into(), key: "n".into(), form: crate::edit::ValueForm::Inline,
    }])
    .unwrap_err();
    assert!(matches!(&err, EditError::InvalidArgument(_)), "no toggle on an include: {err:?}");
}

/// A loop's carry seed is a PORT even when the header never declares
/// it: the compiler synthesizes the in-port from the `carry:` list, so
/// the editor's write of the seed (`l.acc = 0`) must be accepted.
#[test]
fn set_config_accepts_a_synthesized_carry_seed() {
    let src = "l = Loop(items: List[Number]) -> (acc: Number) {\n  over: [\"items\"]\n  carry: [\"acc\"]\n  self.acc = self.items\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "l".into(), key: "acc".into(), value: "0".into(), form: None,
    }]);
    assert!(out.contains("l.acc = 0"), "carry seed written as a statement: {out}");
}

/// The in-port list is read off the parsed tree, so a port TYPE
/// carrying commas or brackets never splits the list wrong: a later
/// port stays recognized, and a phantom name from inside a type is
/// never accepted.
#[test]
fn set_config_reads_ports_from_the_tree_not_the_header_text() {
    let src =
        "g = Group(cfg: Dict[String, Number], items: String) -> (out: String) {\n  self.out = self.items\n}\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "g".into(), key: "items".into(), value: "\"v\"".into(), form: None,
    }]);
    assert!(out.contains("g.items = \"v\""), "{out}");
    let err = apply_edits(src, "Untitled", &[EditOp::SetConfig {
        node: "g".into(), key: "Number]".into(), value: "\"v\"".into(), form: None,
    }])
    .unwrap_err();
    assert!(
        matches!(&err, EditError::InvalidArgument(m) if m.contains("not a port of the group")),
        "a fragment of a type is not a port: {err:?}"
    );
}

/// Removing a field from a ONE-LINE body takes its list comma with it
/// (the comma before it, or, for the first field, the one after), and
/// keeps the space before the closing brace. Without this, every
/// removal stranded a comma: `{ a: 1,}`, `{ a: 1,, c: 3 }`, `{, b: 2 }`.
#[test]
fn remove_config_inline_takes_its_comma() {
    let src = "t = Text { value: \"x\", style: \"bold\", size: 3 }\n";
    let mid = apply(src, vec![EditOp::RemoveConfig { node: "t".into(), key: "style".into(), form: None }]);
    assert_eq!(mid, "t = Text { value: \"x\", size: 3 }\n");
    parse_ok(&mid);
    let last = apply(src, vec![EditOp::RemoveConfig { node: "t".into(), key: "size".into(), form: None }]);
    assert_eq!(last, "t = Text { value: \"x\", style: \"bold\" }\n");
    parse_ok(&last);
    let first = apply(src, vec![EditOp::RemoveConfig { node: "t".into(), key: "value".into(), form: None }]);
    assert_eq!(first, "t = Text { style: \"bold\", size: 3 }\n");
    parse_ok(&first);

    // A body with a trailing comma: removing the last field takes the
    // dangling comma too.
    let trailing = "t = Text { value: \"x\", size: 3, }\n";
    let out = apply(trailing, vec![EditOp::RemoveConfig { node: "t".into(), key: "size".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\" }\n");
    parse_ok(&out);

    // Space before the separating comma: no double space survives.
    let spaced = "t = Text { value: \"x\" , size: 3 }\n";
    let out = apply(spaced, vec![EditOp::RemoveConfig { node: "t".into(), key: "size".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\" }\n");
    parse_ok(&out);

    // Spaced commas around the FIRST field: still exactly one space
    // survives (the removed field's own trailing run must not splice
    // back beside the surviving gap).
    let spaced_first = "t = Text { value: \"x\" , style: \"b\" , size: 3 }\n";
    let out = apply(spaced_first, vec![EditOp::RemoveConfig { node: "t".into(), key: "value".into(), form: None }]);
    assert_eq!(out, "t = Text { style: \"b\" , size: 3 }\n");
    parse_ok(&out);
}

/// A comment alone on its line above a field describes that field, so it
/// leaves with it; a trailing comment on the PREVIOUS line's content
/// stays where it is.
#[test]
fn remove_config_takes_the_fields_own_comment_line() {
    let src = "t = Text {\n  value: \"x\" # keep me\n  # about style\n  style: \"bold\"\n}\n";
    let out = apply(src, vec![EditOp::RemoveConfig { node: "t".into(), key: "style".into(), form: None }]);
    assert_eq!(out, "t = Text {\n  value: \"x\" # keep me\n}\n");
    parse_ok(&out);
}

/// A trailing comment on a content line inside the body keeps the
/// newline that terminates it. Removing the LAST field after such a
/// comment once deleted that newline, sliding the closing brace up
/// into the comment and swallowing every declaration after the node.
#[test]
fn remove_config_never_feeds_the_brace_to_a_comment() {
    let src = "t = Text { value: \"x\", # note\n  size: 3 }\nu = Text { value: \"y\" }\n";
    let out = apply(src, vec![EditOp::RemoveConfig { node: "t".into(), key: "size".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\" # note\n  }\nu = Text { value: \"y\" }\n");
    parse_ok(&out);
    // The declaration after the node is still editable: the brace never
    // joined the comment.
    let again = apply(&out, vec![EditOp::SetConfig {
        node: "u".into(),
        key: "size".into(),
        value: "4".into(),
        form: None,
    }]);
    assert!(again.contains("u = Text { value: \"y\""), "u survived: {again}");

    // A comment between the comma and the field: the comma is still
    // found and taken, the comment stays.
    let between = "t = Text { value: \"x\",\n  # rationale\n  size: 3 }\n";
    let out = apply(between, vec![EditOp::RemoveConfig { node: "t".into(), key: "size".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\" }\n");
    parse_ok(&out);

    // A surviving trailing comment between the separator and a MIDDLE
    // field: the comma AFTER the field goes instead, so no separator
    // strands alone after the comment.
    let mid = "t = Text { value: \"x\", # c\n  style: \"b\", size: 3 }\n";
    let out = apply(mid, vec![EditOp::RemoveConfig { node: "t".into(), key: "style".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\", # c\n  size: 3 }\n");
    parse_ok(&out);

    // A surviving comment AND a dangling trailing comma after the LAST
    // field: both the trailing comma and the separator before the field
    // go, so neither strands (`{ value: "x", }` is the exact shape this
    // function exists to prevent).
    let trailing = "t = Text { value: \"x\", # c\n  size: 3, }\n";
    let out = apply(trailing, vec![EditOp::RemoveConfig { node: "t".into(), key: "size".into(), form: None }]);
    assert_eq!(out, "t = Text { value: \"x\" # c\n  }\n");
    parse_ok(&out);
}

/// Collapsing a duplicate key through SetConfig removes the stale
/// sibling WITH its comma, same as a RemoveConfig would.
#[test]
fn set_config_collapses_duplicates_without_stranding_commas() {
    let src = "t = Text { value: \"x\", value: \"y\", size: 3 }\n";
    let out = apply(src, vec![EditOp::SetConfig {
        node: "t".into(),
        key: "value".into(),
        value: "\"z\"".into(),
        form: None,
    }]);
    assert_eq!(out, "t = Text { value: \"z\", size: 3 }\n");
    parse_ok(&out);
}

/// Removing a field-form wire (`key: src.port` in a one-line body) is a
/// field removal too: the comma goes with it.
#[test]
fn remove_edge_field_form_takes_its_comma() {
    let src = "s = Const { value: \"v\" }\nt = Text { value: \"x\", extra: s.out }\n";
    let out = apply(src, vec![EditOp::RemoveEdge {
        source: "s".into(),
        source_port: "out".into(),
        target: "t".into(),
        target_port: "extra".into(),
        scope_group: None,
    }]);
    assert_eq!(out, "s = Const { value: \"v\" }\nt = Text { value: \"x\" }\n");
    parse_ok(&out);
}

/// The same comma rule inside an INLINE node expression's one-line
/// body (a connection handle removed off `Provider { ... }.port`):
/// removing the last field leaves the body exactly as it was before
/// the field was added, byte for byte.
#[test]
fn remove_config_inline_expression_round_trips() {
    let src = "draft = LlmInference {\n  prompt: \"x\"\n  provider: OpenRouterProvider { model: \"m\", connection: {\"id\":\"g\"} }.provider\n}\n";
    let out = apply(src, vec![EditOp::RemoveConfig { node: "draft__provider".into(), key: "connection".into(), form: None }]);
    assert_eq!(out, "draft = LlmInference {\n  prompt: \"x\"\n  provider: OpenRouterProvider { model: \"m\" }.provider\n}\n");
    parse_ok(&out);
}

/// An edge with a path writes the keys after the source port, and the
/// same RemoveEdge (a target port has one driver) takes it back out.
#[test]
fn rewiring_a_port_keeps_the_spelling_it_was_written_in() {
    let add = |path: &[&str]| EditOp::AddEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(),
        scope_group: None, path: path.iter().map(|k| k.to_string()).collect(),
    };
    // Braces form stays braces form, in place, and nothing lands at the
    // end of the file.
    let braces = "a = Text {\n  value: \"x\"\n}\nb = Debug {\n  data: a.value\n}";
    let out = apply(braces, vec![add(&["skill", "name"])]);
    assert_eq!(out, "a = Text {\n  value: \"x\"\n}\nb = Debug {\n  data: a.value.skill.name\n}", "{out}");
    let back = apply(&out, vec![add(&[])]);
    assert_eq!(back, braces, "{back}");
    // Statement form stays a statement, on its own line, comment kept.
    let stmt = "a = Text { value: \"x\" }\nb = Debug\nb.data = a.value # why\n";
    let out = apply(stmt, vec![add(&["skill"])]);
    assert_eq!(out, "a = Text { value: \"x\" }\nb = Debug\nb.data = a.value.skill # why\n", "{out}");
    // A new wire on a file with no trailing newline goes on its own line.
    let out = apply("a = Text {\n  value: \"x\"\n}\nb = Debug {\n}", vec![add(&["skill"])]);
    assert_eq!(out, "a = Text {\n  value: \"x\"\n}\nb = Debug {\n}\nb.data = a.value.skill\n", "{out}");
    // Inside a group body, the braces spelling is kept there too.
    let grouped = "g = Group() -> () {\n  a = Text { value: \"x\" }\n  b = Debug {\n    data: a.value\n  }\n}\n";
    let out = apply(grouped, vec![EditOp::AddEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(),
        scope_group: Some("g".into()), path: vec!["k".into()],
    }]);
    assert_eq!(out, "g = Group() -> () {\n  a = Text { value: \"x\" }\n  b = Debug {\n    data: a.value.k\n  }\n}\n", "{out}");
}

#[test]
fn add_edge_with_a_path_writes_the_dotted_source() {
    let src = "a = Text {\n  value: \"x\"\n}\nb = Debug\n";
    let added = apply(src, vec![EditOp::AddEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(),
        scope_group: None, path: vec!["profile".into(), "wpm".into()],
    }]);
    assert!(added.contains("b.data = a.value.profile.wpm"), "{added}");
    let removed = apply(&added, vec![EditOp::RemoveEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(), scope_group: None,
    }]);
    assert!(!removed.contains("b.data"), "{removed}");
    let err = apply_edits(src, "Untitled", &[EditOp::AddEdge {
        source: "a".into(), source_port: "value".into(), target: "b".into(), target_port: "data".into(),
        scope_group: None, path: vec!["bad key".into()],
    }]).expect_err("a path key is an identifier");
    assert!(format!("{err}").contains("path key"), "{err}");
}

#[test]
fn remove_group_drops_braces_form_external_wires_and_keeps_its_type_decl() {
    // An outside node may read the group's output in its braces
    // (`data: grp.outp`) rather than on a statement line; ungrouping
    // drops that reference like the statement form. A `type` declared
    // in the group body moves up with the children (it is a member of
    // the scope, not wiring).
    let src = "grp = Group() -> (outp: String) {\n  type Local = String\n  t = Text { value: \"x\" }\n  self.outp = t.value\n}\nd = Debug { data: grp.outp }\n";
    let out = apply(src, vec![EditOp::RemoveGroup { group: "grp".into() }]);
    assert!(!out.contains("grp.outp"), "braces-form reference dropped: {out}");
    assert!(out.contains("type Local = String"), "type declaration survives the ungroup: {out}");
    assert!(out.contains("t = Text"), "{out}");
    parse_ok(&out);
}

#[test]
fn rename_group_rewrites_braces_form_references() {
    let src = "grp = Group() -> (outp: String) {\n  t = Text { value: \"x\" }\n  self.outp = t.value\n}\nd = Debug { data: grp.outp }\n";
    let out = apply(src, vec![EditOp::RenameGroup { group: "grp".into(), new_label: "proc".into() }]);
    assert!(out.contains("data: proc.outp"), "braces-form reference renamed: {out}");
    assert!(!out.contains("grp"), "no stale grp: {out}");
    parse_ok(&out);
}

#[test]
fn move_node_blocks_on_a_braces_form_wire_at_either_end() {
    let src = "t = Text { value: \"a\" }\nd = Debug { data: t.value }\ngrp = Group() -> () {}\n";
    // The target of the braces wire carries it inside its own body.
    let err = apply_err(src, vec![EditOp::MoveNodeScope { node: "d".into(), target_group: Some("grp".into()) }]);
    assert!(err.contains("cross the scope boundary"), "{err}");
    // The source is referenced from another node's braces.
    let err = apply_err(src, vec![EditOp::MoveNodeScope { node: "t".into(), target_group: Some("grp".into()) }]);
    assert!(err.contains("cross the scope boundary"), "{err}");
}

#[test]
fn move_node_out_of_the_scope_declaring_its_port_type_is_refused() {
    // `Local` is declared inside `grp`; moving the node that names it to the
    // file root would leave the name unresolvable (or, had a same-named type
    // existed there, silently change the port's contract).
    let src = "grp = Group() -> () {\n  type Local = String\n  n = Text(inp: Local)\n}\n";
    let err = apply_err(src, vec![EditOp::MoveNodeScope { node: "grp.n".into(), target_group: None }]);
    assert!(err.contains("scope change would"), "{err}");
    // The same node moves freely when the type is visible at the destination.
    let src = "type Local = String\ngrp = Group() -> () {\n  n = Text(inp: Local)\n}\n";
    let out = apply(src, vec![EditOp::MoveNodeScope { node: "grp.n".into(), target_group: None }]);
    assert!(structure(&out).nodes.iter().any(|n| n.id == "n"), "{out}");
    parse_ok(&out);
}

#[test]
fn add_edge_refuses_a_port_holding_an_explicit_literal_in_either_form() {
    for src in [
        "t = Text { value: \"a\" }\nd = Debug { data: \"lit\" }\n",
        "t = Text { value: \"a\" }\nd = Debug\nd.data = \"lit\"\n",
    ] {
        let err = apply_err(src, vec![EditOp::AddEdge {
            source: "t".into(), source_port: "value".into(),
            target: "d".into(), target_port: "data".into(),
            scope_group: None, path: vec![],
        }]);
        assert!(err.contains("explicit literal"), "{err}");
    }
}

#[test]
fn port_updates_reject_a_duplicate_port_name_per_side() {
    let src = "g = Group() -> () {\n  x = Text { value: \"a\" }\n}\nn = Text\n";
    let dup = vec![
        PortSig { name: "a".into(), required: true, port_type: "String".into(), metadata: false },
        PortSig { name: "a".into(), required: true, port_type: "Number".into(), metadata: false },
    ];
    let err = apply_err(src, vec![EditOp::UpdateGroupPorts { group: "g".into(), inputs: dup.clone(), outputs: vec![] }]);
    assert!(err.contains("duplicate input port 'a'"), "{err}");
    let err = apply_err(src, vec![EditOp::UpdateNodePorts { node: "n".into(), inputs: vec![], outputs: dup, removed_inputs: vec![], removed_outputs: vec![] }]);
    assert!(err.contains("duplicate output port 'a'"), "{err}");
}

/// The editor's gate toggle, as the ops it actually sends.
///
/// Flipping a gate is not a new operation: a wire moves with
/// RemoveEdge + AddEdge and a written value with RemoveConfig +
/// SetConfig, so it undoes and round-trips like any other edit. This
/// pins that those ops accept the reserved gate ports, because nothing
/// else in the editor writes to one and a refusal here would surface as
/// a right-click that silently does nothing.
#[test]
fn the_gate_toggles_between_its_two_spellings() {
    // A WIRED gate: the wire moves to the other port.
    let wired = "src = Text { value: \"x\" }\nn = Debug\nn.data = src.value\nn._should_flow = src.value\n";
    let out = apply(wired, vec![
        EditOp::RemoveEdge {
            source: "src".into(), source_port: "value".into(),
            target: "n".into(), target_port: "_should_flow".into(),
            scope_group: None,
        },
        EditOp::AddEdge {
            source: "src".into(), source_port: "value".into(),
            target: "n".into(), target_port: "_should_not_flow".into(),
            scope_group: None, path: Vec::new(),
        },
    ]);
    assert!(out.contains("n._should_not_flow = src.value"), "{out}");
    assert!(!out.contains("n._should_flow ="), "the old spelling is gone: {out}");
    parse_ok(&out);

    // And back again, so the gesture is reversible by the same route.
    let back = apply(&out, vec![
        EditOp::RemoveEdge {
            source: "src".into(), source_port: "value".into(),
            target: "n".into(), target_port: "_should_not_flow".into(),
            scope_group: None,
        },
        EditOp::AddEdge {
            source: "src".into(), source_port: "value".into(),
            target: "n".into(), target_port: "_should_flow".into(),
            scope_group: None, path: Vec::new(),
        },
    ]);
    assert!(back.contains("n._should_flow = src.value"), "{back}");
    assert!(!back.contains("_should_not_flow"), "{back}");
    parse_ok(&back);

    // A WRITTEN gate: the two forms mirror each other, so the value
    // flips with the key (`_should_flow: false` means the same as
    // `_should_not_flow: true`).
    let written = "n = Debug {\n  _should_flow: false\n}\n";
    let flipped = apply(written, vec![
        EditOp::RemoveConfig { node: "n".into(), key: "_should_flow".into(), form: None },
        EditOp::SetConfig {
            node: "n".into(), key: "_should_not_flow".into(), value: "true".into(), form: None,
        },
    ]);
    assert!(flipped.contains("_should_not_flow: true"), "{flipped}");
    assert!(!flipped.contains("_should_flow: false"), "{flipped}");
    parse_ok(&flipped);
}

fn per_instance_of(source: &str, id: &str) -> Option<weft_core::instance::PerInstance> {
    let (project, errors) = crate::weft_compiler::compile_lenient(
        source, uuid::Uuid::nil(), crate::file_reader::CompileFs::none(),
        crate::weft_compiler::IncludeMode::Full, None,
    );
    assert!(errors.is_empty(), "{errors:?}");
    project.nodes.into_iter().find(|n| n.id == id).and_then(|n| n.per_instance)
}

fn set_per_instance(node: &str, per_instance: bool) -> EditOp {
    EditOp::SetPerInstance { node: node.into(), per_instance }
}

/// The toggle round-trips every body shape: none, one line, many lines.
/// The lowering reads the written line back as the mark.
#[test]
fn set_per_instance_adds_and_removes_the_line() {
    for src in [
        "bridge = Bridge\n",
        "bridge = Bridge {}\n",
        "bridge = Bridge { a: 1 }\n",
        "bridge = Bridge {\n  a: 1\n}\n",
    ] {
        let on = apply(src, vec![set_per_instance("bridge", true)]);
        parse_ok(&on);
        assert!(on.contains("\n  @per_instance\n"), "{src:?} -> {on:?}");
        assert_eq!(per_instance_of(&on, "bridge"), Some(weft_core::instance::PerInstance::Marked), "{on}");
        let again = apply(&on, vec![set_per_instance("bridge", true)]);
        assert_eq!(again, on, "adding twice writes one line");
        let off = apply(&on, vec![set_per_instance("bridge", false)]);
        parse_ok(&off);
        assert!(!off.contains("@per_instance"), "{off}");
        assert_eq!(per_instance_of(&off, "bridge"), None, "{off}");
    }
}

/// A node nested in a group gets the line at the node's own indent.
#[test]
fn set_per_instance_inside_a_group() {
    let src = "g = Group() -> () {\n  bridge = Bridge {\n    a: 1\n  }\n}\n";
    let on = apply(src, vec![set_per_instance("g.bridge", true)]);
    parse_ok(&on);
    assert!(on.contains("    a: 1\n    @per_instance\n  }"), "{on}");
    let off = apply(&on, vec![set_per_instance("g.bridge", false)]);
    assert_eq!(off, src);
}

/// Only a node carries it: a group, and a node written inside another
/// node's value, are refused with the reason.
#[test]
fn set_per_instance_refuses_what_cannot_carry_it() {
    let err = apply_err("g = Group() -> () {}\n", vec![set_per_instance("g", true)]);
    assert!(err.contains("set_per_instance"), "{err}");
    let err = apply_err("d = Debug {\n  data: Text { value: \"x\" }.value\n}\n", vec![set_per_instance("d__data", true)]);
    assert!(err.contains("its own line"), "{err}");
}

/// A port gesture on a group keeps the type parameters its ports still
/// use and drops the ones nothing uses any more (the build refuses an
/// unused one), along with the brackets when none is left.
#[test]
fn update_group_ports_keeps_used_type_params_and_drops_the_rest() {
    let src = "g = Group[T: Image | Video | Audio, T2: List[T]](file: T) -> (out: T2) {\n  x = Debug\n}\n";
    let sig = |name: &str, ty: &str| PortSig { name: name.into(), required: true, port_type: ty.into(), metadata: false };
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "g".into(),
        inputs: vec![sig("file", "Image")],
        outputs: vec![sig("out", "T2")],
    }]);
    assert!(out.starts_with("g = Group[T: Image | Video | Audio, T2: List[T]](file: Image) -> (out: T2)"), "{out}");
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "g".into(),
        inputs: vec![sig("file", "T")],
        outputs: vec![sig("out", "Image")],
    }]);
    assert!(out.starts_with("g = Group[T: Image | Video | Audio](file: T) -> (out: Image)"), "{out}");
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "g".into(),
        inputs: vec![sig("file", "Image")],
        outputs: vec![sig("out", "Image")],
    }]);
    assert!(out.starts_with("g = Group(file: Image) -> (out: Image)"), "{out}");
}

fn sig(name: &str, ty: &str, metadata: bool) -> PortSig {
    PortSig { name: name.into(), required: true, port_type: ty.into(), metadata }
}

/// A metadata port is written `*name: Type`, after the ordinary outputs
/// whatever order the sigs come in.
#[test]
fn a_group_signature_writes_its_metadata_ports_after_the_outputs() {
    let src = "g = Group() -> () {\n  x = Text { value: \"a\" }\n}\n";
    let out = apply(src, vec![EditOp::UpdateGroupPorts {
        group: "g".into(),
        inputs: vec![sig("q", "String", false)],
        outputs: vec![sig("tool", "LlmTool", true), sig("results", "String", false)],
    }]);
    assert!(out.contains("g = Group(q: String) -> (results: String, *tool: LlmTool)"), "{out}");
    parse_ok(&out);
    let out = apply("l = Loop() -> () {}\n", vec![EditOp::UpdateLoopPorts {
        loop_id: "l".into(),
        inputs: vec![],
        outputs: vec![sig("tool", "LlmTool", true)],
    }]);
    assert!(out.contains("l = Loop() -> (*tool: LlmTool)"), "{out}");
}

/// The sigs the lowering would refuse are never written.
#[test]
fn a_metadata_sig_the_language_refuses_is_refused_at_the_door() {
    let src = "g = Group() -> () {}\nn = Text\n";
    let in_inputs = apply_err(src, vec![EditOp::UpdateGroupPorts { group: "g".into(), inputs: vec![sig("tool", "String", true)], outputs: vec![] }]);
    assert!(in_inputs.contains("goes in the outputs"), "{in_inputs}");
    let untyped = apply_err(src, vec![EditOp::UpdateGroupPorts { group: "g".into(), inputs: vec![], outputs: vec![sig("tool", "", true)] }]);
    assert!(untyped.contains("needs a type"), "{untyped}");
    let clash = apply_err(src, vec![EditOp::UpdateGroupPorts { group: "g".into(), inputs: vec![sig("tool", "String", false)], outputs: vec![sig("tool", "String", true)] }]);
    assert!(clash.contains("name of an input"), "{clash}");
    let on_node = apply_err(src, vec![EditOp::UpdateNodePorts {
        node: "n".into(), inputs: vec![], outputs: vec![sig("tool", "String", true)], removed_inputs: vec![], removed_outputs: vec![],
    }]);
    assert!(on_node.contains("metadata.json"), "{on_node}");
}

/// Removing a metadata port from the signature takes its value line and
/// every wire reading it with it.
#[test]
fn removing_a_metadata_port_removes_its_value_and_its_wires() {
    let src = "g = Group() -> (*tool: String) {\n  self.tool = \"x\"\n}\nl = List\nl.g = g.tool\n";
    let out = apply(src, vec![EditOp::UpdateGroupPorts { group: "g".into(), inputs: vec![], outputs: vec![] }]);
    assert!(!out.contains("self.tool"), "{out}");
    assert!(!out.contains("l.g = g.tool"), "{out}");
    parse_ok(&out);
}

/// The value line is written, rewritten in place, and removed.
#[test]
fn a_metadata_value_is_set_in_place_and_removed() {
    let src = "g = Group() -> (*tool: { name: String }) {\n  x = Text { value: \"a\" }\n}\n";
    let set = |src: &str, value: Option<&str>| apply(src, vec![EditOp::SetMetadataValue {
        group: "g".into(), port: "tool".into(), value: value.map(str::to_string),
    }]);
    let written = set(src, Some("{ \"name\": \"one\" }"));
    assert!(written.contains("  self.tool = { \"name\": \"one\" }\n}"), "{written}");
    parse_ok(&written);
    let rewritten = set(&written, Some("{ \"name\": \"two\" }"));
    assert_eq!(rewritten.matches("self.tool").count(), 1, "{rewritten}");
    assert!(rewritten.contains("self.tool = { \"name\": \"two\" }"), "{rewritten}");
    // A reference to another metadata port is the line too.
    let referenced = "g = Group() -> (*tool: String) {\n  self.tool = inner.tool\n}\n";
    let replaced = set(referenced, Some("\"plain\""));
    assert!(replaced.contains("self.tool = \"plain\"") && !replaced.contains("inner.tool"), "{replaced}");
    let removed = set(&rewritten, None);
    assert!(!removed.contains("self.tool"), "{removed}");
    parse_ok(&removed);
}

#[test]
fn a_metadata_value_needs_a_declared_metadata_port_and_a_contained_value() {
    let src = "g = Group() -> (out: String, *tool: String) {}\nn = Text\n";
    let err = |port: &str, group: &str, value: &str| apply_err(src, vec![EditOp::SetMetadataValue {
        group: group.into(), port: port.into(), value: Some(value.into()),
    }]);
    assert!(err("out", "g", "\"x\"").contains("not a metadata port"));
    assert!(err("tool", "n", "\"x\"").contains("not a Group or Loop"));
    assert!(err("tool", "g", "\"x\" }\nevil = Text {").contains("break out"));
}
