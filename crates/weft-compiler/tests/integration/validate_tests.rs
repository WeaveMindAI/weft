//! End-to-end tests for the validate pass. Each test compiles a
//! weft source, enriches strictly, then asserts on the diagnostics.

use weft_catalog::{stdlib_root, FsCatalog};
use weft_compiler::validate::validate;
use crate::rig::{compile, enrich, stdlib};
use weft_compiler::{CompileFs, Diagnostic, Severity};

/// The sources here are validated as a COMPONENT file (parsed under a
/// source name), so the ones written as one anonymous top-level group,
/// an included file's shape, compile; the entry file refuses that shape,
/// which `parser_tests` covers and nothing here is about.
const COMPONENT: Option<&str> = Some("Component");

fn parse_enrich(source: &str) -> weft_core::ProjectDefinition {
    use crate::rig::compile_with_mode;
    use weft_compiler::weft_compiler::IncludeMode;
    let mut project = compile_with_mode(source, uuid::Uuid::new_v4(), CompileFs::none(), IncludeMode::Full, COMPONENT)
        .expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    project
}

fn codes(diagnostics: &[Diagnostic]) -> Vec<&str> {
    diagnostics
        .iter()
        .filter_map(|d| d.code.as_deref())
        .collect()
}

fn errors(diagnostics: &[Diagnostic]) -> Vec<&Diagnostic> {
    diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .collect()
}

#[test]
fn loop_in_missing_parallel_is_a_loud_invariant_error() {
    // Flatten always materializes `parallel` into the LoopIn config, so
    // a clean program never hits this. Simulate the invariant breaking
    // (a LoopIn that reached validate without `parallel`) by stripping
    // the field, and confirm validate fails LOUD instead of silently
    // defaulting to sequential and skipping every parallel rule.
    let mut project = parse_enrich(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
"#,
    );
    let loop_in = project
        .nodes
        .iter_mut()
        .find(|n| n.node_type == "LoopIn")
        .expect("LoopIn present");
    loop_in
        .config
        .as_object_mut()
        .expect("LoopIn config is an object")
        .remove("parallel")
        .expect("parallel was materialized by flatten");

    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"loop-config-missing-parallel"),
        "expected loud missing-parallel invariant error, got: {:?}",
        codes(&d)
    );
}

#[test]
fn clean_program_has_no_diagnostics() {
    let project = parse_enrich(
        r#"

hi = Text { value: "hello" }
out = Debug
out.data = hi.value
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "unexpected errors: {:?}", d);
}

#[test]
fn a_port_wired_and_body_set_is_a_double_driver_error() {
    // FetchToStorage's `url` is a body-settable input port: setting it in
    // the body routes the value onto the port. Wiring the SAME port from
    // upstream gives it two drivers; validate rejects it.
    let project = parse_enrich(
        r#"
n = Text { value: "https://x.com/a" }
f = FetchToStorage { url: "https://x.com/b" }
f.url = n.value
out = Debug
out.data = f.file
"#,
    );
    let d = validate(&project, stdlib());
    let hits: Vec<_> =
        d.iter().filter(|e| e.code.as_deref() == Some("double-driven-port")).collect();
    assert_eq!(hits.len(), 1, "expected one double-driven-port error, got {d:?}");
    assert!(hits[0].message.contains("'url'"), "{}", hits[0].message);

    // The body-only form (no wire) stays legal: one driver.
    let project = parse_enrich(
        r#"
f = FetchToStorage { url: "https://x.com/b" }
out = Debug
out.data = f.file
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        !codes(&d).contains(&"double-driven-port"),
        "body-only config must not trip the rule: {d:?}"
    );
}

#[test]
fn input_accepts_gates_each_family_whatever_the_spelling() {
    // `accepts: ["wire"]` (LlmInference's `params` port): no written
    // value in ANY spelling. The braces form...
    let project = parse_enrich(
        r#"
n = LlmInference -> (response: String) { params: {"temperature": 0.5} }
n.prompt = "hi"
out = Debug
out.data = n.response
"#,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("input-accepts"));
    assert!(hit.is_some_and(|e| e.message.contains("`params` accepts: wire")), "braces literal on a wire-only port must error: {d:?}");

    // ...and the statement form are refused the same way.
    let project = parse_enrich(
        r#"
n = LlmInference -> (response: String) {}
n.params = {"temperature": 0.5}
n.prompt = "hi"
out = Debug
out.data = n.response
"#,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("input-accepts"));
    assert!(hit.is_some_and(|e| e.message.contains("`params` accepts: wire")), "statement literal on a wire-only port must error: {d:?}");

    // A file-typed port takes a marker in either spelling: the value is
    // a constant like any other, and it homes in `port_literals`.
    let project = parse_enrich(
        r#"
n = MediaDisplay { media: @asset("a.png", Image) }
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"input-accepts") && !codes(&d).contains(&"config-type-mismatch"), "{d:?}");
    let node = project.nodes.iter().find(|n| n.id == "n").unwrap();
    assert!(node.port_literals.contains_key("media"), "{:?}", node.port_literals);
    assert!(node.config.get("media").is_none(), "one home: {:?}", node.config);

    // A String where the port wants an Image is a type error, never a
    // placement error: the marker's declared type is what is checked.
    let project = parse_enrich(
        r#"
n = MediaDisplay { media: "not-a-file" }
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"config-type-mismatch"), "{d:?}");
    assert!(!codes(&d).contains(&"input-accepts"), "{d:?}");
    let project = parse_enrich(
        r#"
n = FalUpscaleImage { image: @asset("a.mp4", Video) }
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"config-type-mismatch"), "a Video marker on an Image port: {d:?}");

    // A wire-only port that is BOTH wired and written is one mistake,
    // not two: double-driven-port owns it ("remove one driver"), and the
    // family error stays silent, since the port is already wired.
    let project = parse_enrich(
        r#"
cfg = LlmParams {}
n = LlmInference -> (response: String) {}
n.params = cfg.params
n.params = {"temperature": 0.5}
n.prompt = "hi"
out = Debug
out.data = n.response
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"double-driven-port"), "{d:?}");
    assert!(!codes(&d).contains(&"input-accepts"), "double-driven-port owns the wired-and-written case: {d:?}");
}

/// On a node that takes no custom inputs, a config key naming one of
/// its outputs is `value-on-output`, never a silently accepted key: an
/// output takes no value.
#[test]
fn a_value_on_an_output_of_a_fixed_node_is_refused() {
    let project = parse_enrich(
        r#"
r = Range { to: 3, values: [1] }
"#,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("value-on-output")).unwrap_or_else(|| panic!("{d:?}"));
    assert!(hit.message.contains("'values' is an output port") && hit.message.contains("`r.values`"), "{}", hit.message);
    assert!(!codes(&d).contains(&"undeclared-port-no-custom"), "one finding, the precise one: {d:?}");
}

/// A gate decides whether the node runs, so it is a yes or a no and
/// nothing else. Both spellings are gates and both are held to it: a
/// value that is not a boolean is refused rather than read as one,
/// because guessing here silently changes whether the node runs.
///
/// A WIRE into a gate is a different matter and deliberately allowed:
/// what a wire carries is not knowable until the run, so that is the
/// runtime's to judge.
#[test]
fn a_written_gate_must_be_a_boolean() {
    for gate in ["_should_flow", "_should_not_flow"] {
        // The parser turns away a few shapes before validation ever
        // sees them (an unquoted object, a bare `null`), so these are
        // the ones that reach the gate check.
        for value in ["\"yes\"", "1", "[true]"] {
            let project = parse_enrich(&format!("t = Text {{ value: \"x\", {gate}: {value} }}"));
            let d = validate(&project, stdlib());
            let hit = d
                .iter()
                .find(|e| e.code.as_deref() == Some("gate-not-boolean"))
                .unwrap_or_else(|| panic!("{gate}: {value} is not a yes or a no: {d:?}"));
            assert!(hit.message.contains(gate), "the message names the gate: {}", hit.message);
            assert!(hit.message.contains('t'), "and the node: {}", hit.message);
        }

        // A boolean written either way passes, as does a wire, whose
        // value nobody can know before the run.
        let project = parse_enrich(&format!("t = Text {{ value: \"x\", {gate}: true }}"));
        assert!(!codes(&validate(&project, stdlib())).contains(&"gate-not-boolean"));
        let project = parse_enrich(&format!("t = Text {{ value: \"x\" }}\nt.{gate} = false"));
        assert!(!codes(&validate(&project, stdlib())).contains(&"gate-not-boolean"));
    }
}

#[test]
fn node_named_after_a_type_is_flagged() {
    // Naming a node after a catalog type (`Debug`) is ambiguous: a later
    // `Debug.port` reference would parse as an inline Debug node. Flagged as a
    // reserved-name error on the declaration line (line 1 here).
    let project = parse_enrich("Debug = Debug {}\n");
    let d = validate(&project, stdlib());
    let reserved: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("reserved-name")).collect();
    assert_eq!(reserved.len(), 1, "expected one reserved-name error, got {d:?}");
    assert_eq!(reserved[0].line, 1, "must point at the declaration line");
    assert_eq!(reserved[0].severity, Severity::Error);
}

#[test]
fn node_named_after_a_type_inside_a_group_is_flagged() {
    // The ambiguity is about the LOCAL name. A node `Debug` inside a group gets
    // scoped id `grp.Debug`, but the source reference is still local `Debug.port`.
    // The check must compare the local segment, not the scoped id.
    let project = parse_enrich("grp = Group() -> () {\n  Debug = Debug {}\n}\n");
    let d = validate(&project, stdlib());
    let reserved: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("reserved-name")).collect();
    assert_eq!(reserved.len(), 1, "nested type-named node must be flagged, got {d:?}");
    assert!(reserved[0].message.contains("'Debug'"), "message names the local id: {:?}", reserved[0].message);
}

#[test]
fn duplicate_node_id_is_flagged() {
    // Parser rejects same-scope duplicates at parse time. But a
    // hand-constructed project with dup ids (can happen via direct
    // JSON import) should still be caught by validate.
    let mut project = parse_enrich(
        r#"
one = Text { value: "a" }
two = Text { value: "b" }
"#,
    );
    project.nodes[1].id = "one".into();
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"duplicate-node-id"), "{d:?}");
}

#[test]
fn unknown_target_port_with_suggestion() {
    let mut project = parse_enrich(
        r#"
hello = Text { value: "a" }
out = Debug
out.data = hello.value
"#,
    );
    // Corrupt the edge to a typo'd input port name.
    project.edges[0].target_handle = Some("dat".into());
    let d = validate(&project, stdlib());
    let hit = d
        .iter()
        .find(|x| x.code.as_deref() == Some("unknown-target-port"))
        .expect("should flag unknown-target-port");
    assert!(
        hit.message.contains("Did you mean 'data'"),
        "expected did-you-mean hint, got: {}",
        hit.message
    );
}

#[test]
fn duplicate_input_port_is_flagged() {
    let mut project = parse_enrich(
        r#"
a = Text { value: "x" }
b = Text { value: "y" }
out = Debug
out.data = a.value
"#,
    );
    // Add a second edge driving the same target input.
    let dup = weft_core::project::Edge {
        id: "dup".into(),
        source: "b".into(),
        target: "out".into(),
        source_handle: Some("value".into()),
        target_handle: Some("data".into()),
        path: Vec::new(),
        via: Vec::new(),
        span: None,
        source_file: None,
    };
    project.edges.push(dup);
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"duplicate-input-port"), "{d:?}");
}

#[test]
fn type_mismatch_is_flagged() {
    use weft_core::weft_type::{WeftPrimitive, WeftType};
    let mut project = parse_enrich(
        r#"
one = Text { value: "x" }
out = Debug
out.data = one.value
"#,
    );
    let one = project.nodes.iter_mut().find(|n| n.id == "one").unwrap();
    one.outputs[0].port_type = WeftType::primitive(WeftPrimitive::Number);
    let out = project.nodes.iter_mut().find(|n| n.id == "out").unwrap();
    out.inputs[0].port_type = WeftType::primitive(WeftPrimitive::String);
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"type-mismatch"), "{d:?}");
}

#[test]
fn config_type_mismatch_is_flagged() {
    use weft_core::weft_type::{WeftPrimitive, WeftType};
    // Construct a scenario where a port takes literals anywhere and is
    // typed: manually inject an input port with a String type and drive
    // it with an UNCASTABLE literal (an object). A castable value (say
    // a bare number) is deliberately silent here: validate only flags
    // what the compile's cast pass cannot fix, and names why.
    let mut project = parse_enrich(r#"
t = Text
"#);
    let t = &mut project.nodes[0];
    t.inputs.push(weft_core::project::InputDefinition {
        port: weft_core::project::PortDefinition {
            name: "value".into(),
            port_type: WeftType::primitive(WeftPrimitive::String),
            required: false,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        },
        accepts: weft_core::node::Accepts::both(),
        optional: false,
        passes_through: false,
        widget: None,
        default: None,
        label: None,
        placeholder: None,
        from_spec: false,
        requires_scopes: None,
        requires_values: None,
        keeps_blank: false,
    });
    t.port_literals.insert("value".into(), serde_json::json!({"not": "a string"}));
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"config-type-mismatch"), "{d:?}");
}

#[test]
fn required_port_unmet_is_flagged() {
    // We construct a Text with a manually-required port and no driver
    // to exercise the required-port-unmet diagnostic.
    let mut project = parse_enrich(r#"
t = Text { value: "ok" }
"#);
    project.nodes[0].inputs.push(weft_core::project::InputDefinition {
        port: weft_core::project::PortDefinition {
            name: "foo".into(),
            port_type: weft_core::weft_type::WeftType::primitive(
                weft_core::weft_type::WeftPrimitive::String,
            ),
            required: true,
            description: None,
            synthesized_from_carry: false,
            declared_type: None,
        },
        accepts: weft_core::node::Accepts::wire_only(),
        optional: false,
        passes_through: false,
        widget: None,
        default: None,
        label: None,
        placeholder: None,
        from_spec: false,
        requires_scopes: None,
        requires_values: None,
        keeps_blank: false,
    });
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"required-port-unmet"), "{d:?}");
}

#[test]
fn unknown_edge_node_ref_is_flagged() {
    let mut project = parse_enrich(
        r#"
a = Text { value: "x" }
out = Debug
out.data = a.value
"#,
    );
    project.edges[0].source = "ghost".into();
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"unknown-source-node"), "{d:?}");
}

#[test]
fn top_level_include_does_not_make_project_look_like_a_component() {
    // Regression: a Full-mode @include must NOT leave its group flagged
    // `anonymous`. The anonymous root of a component file is that file's
    // own interface (validate treats it as the includer's business); an
    // INCLUDED group is an ordinary node of the project, and the flag is
    // what tells the two apart.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("comp.weft"),
        "Group(raw: String) -> (cleaned: String) {\n s = Text { value: \"x\" }\n self.cleaned = s.value\n}\n",
    ).unwrap();

    let src = "c = @include(\"comp.weft\")\nc.raw = Text { value: \"hi\" }.value\n";
    let mut p = compile(src, uuid::Uuid::new_v4(), CompileFs::disk(dir.path())).expect("compile");
    enrich(&mut p, stdlib()).expect("enrich");
    let included = p.groups.iter().find(|g| g.id == "c").expect("the include is a group of the project");
    assert!(
        !included.anonymous,
        "an included group is a node of the project, not a component's own root: {included:?}"
    );
    let d = validate(&p, stdlib());
    assert!(d.is_empty(), "the include compiles clean: {d:?}");
}

// ── declarative-rule engine (a `value` rule's `matches`) ─────────────────────

/// The Route node carries a declarative rule: a `value` rule whose
/// `matches` asks whether `path` starts with `/`. These tests exercise the
/// declarative-rule engine end to end, including an absent field (the rule
/// must NOT fire when the field is missing: absent is false whenever a
/// check is given).
#[test]
fn a_value_matches_rule_fires_only_when_the_pattern_matches() {
    // path starts with `/` -> the rule fires (warning).
    let with_slash = parse_enrich("t = Route { path: \"/hook\", auth: \"none\" }\n");
    let d = validate(&with_slash, stdlib());
    assert!(
        d.iter().any(|x| x.message.contains("path starts with '/'")),
        "the `matches` rule must fire for a leading slash: {d:?}"
    );

    // path without a leading slash -> no rule.
    let no_slash = parse_enrich("t = Route { path: \"hook\", auth: \"none\" }\n");
    let d2 = validate(&no_slash, stdlib());
    assert!(
        !d2.iter().any(|x| x.message.contains("path starts with '/'")),
        "the `matches` rule must NOT fire without a leading slash: {d2:?}"
    );

    // path absent entirely -> no rule (fail-closed: an absent field is not a
    // match, matching every sibling ConfigX condition; the old `unwrap_or(true)`
    // wrongly fired this).
    let absent = parse_enrich("t = Route { auth: \"none\" }\n");
    let d3 = validate(&absent, stdlib());
    assert!(
        !d3.iter().any(|x| x.message.contains("path starts with '/'")),
        "the `matches` rule must NOT fire when the field is absent: {d3:?}"
    );
}

/// A Route that outlives its caller must be recorded: once its caller
/// leaves, the run carries on from its record (on a cloud install it is
/// handed to another call), and the refusal says which to turn back.
#[test]
fn an_unrecorded_route_that_outlives_its_caller_is_refused() {
    let both = parse_enrich("t = Route { path: \"status\", recorded: false, outlivesCaller: true, auth: \"none\" }\n");
    let d = validate(&both, stdlib());
    let hit = errors(&d).into_iter().find(|x| x.code.as_deref() == Some("run-settings")).unwrap_or_else(|| panic!("{d:?}"));
    assert!(hit.message.contains("outlivesCaller") && hit.message.contains("recorded"), "{}", hit.message);
}

/// Every trigger states how its runs are kept through the inputs the
/// language gives it, and a durable run that is not recorded is refused
/// where it is written, on any kind of trigger.
#[test]
fn a_durable_trigger_that_is_not_recorded_is_refused() {
    for source in [
        "t = Route { path: \"pay\", durable: true, recorded: false, auth: \"none\" }\n",
        "t = Cron { cron: \"0 * * * *\", durable: true, recorded: false }\n",
    ] {
        let d = validate(&parse_enrich(source), stdlib());
        let hit = errors(&d).into_iter().find(|x| x.code.as_deref() == Some("run-settings")).unwrap_or_else(|| panic!("{source}: {d:?}"));
        assert!(hit.message.contains("durable") && hit.message.contains("recorded"), "{}", hit.message);
    }
    let fine = parse_enrich("t = Route { path: \"pay\", durable: true, auth: \"none\" }\n");
    assert!(!validate(&fine, stdlib()).iter().any(|x| x.code.as_deref() == Some("run-settings")));
}

/// `LlmInference` answers text on `response` and takes no added output
/// ports: a program wanting the model's JSON uses LlmInferenceJson and
/// declares the type of its `response`.
#[test]
fn llm_inference_takes_no_added_output_ports() {
    use crate::rig::compile_with_mode;
    use weft_compiler::weft_compiler::IncludeMode;
    let mut project = compile_with_mode(
        "n = LlmInference -> (verdict: String) { prompt: \"judge\" }\n",
        uuid::Uuid::new_v4(),
        CompileFs::none(),
        IncludeMode::Full,
        COMPONENT,
    )
    .expect("compile ok");
    let err = enrich(&mut project, stdlib()).expect_err("an added output is refused");
    assert!(format!("{err:?}").contains("does not support custom output ports"), "{err:?}");

    let json = parse_enrich("n = LlmInferenceJson -> (response: { verdict: String, score: Number }) { prompt: \"judge\" }\n");
    let response = json.nodes.iter().find(|n| n.id == "n").and_then(|n| n.outputs.iter().find(|p| p.name == "response")).expect("response");
    assert_eq!(response.port_type.to_string(), "{verdict: String, score: Number}");
}

// ─── Loop validate tests ────────────────────────────────────────────────────

fn parse_enrich_lenient(source: &str) -> (weft_core::ProjectDefinition, Vec<weft_compiler::weft_compiler::SourceError>) {
    use weft_compiler::weft_compiler::{compile_lenient, IncludeMode};
    let (mut project, errs) = compile_lenient(source, uuid::Uuid::new_v4(), CompileFs::none(), IncludeMode::Interface, COMPONENT);
    // Use lenient enrich so an unknown type doesn't bail before validate runs.
    let _ = weft_compiler::enrich::enrich_collecting(&mut project, stdlib(), weft_compiler::enrich::EnrichPolicy::Lenient);
    (project, errs)
}

#[test]
fn loop_without_parallel_defaults_to_sequential() {
    // No `parallel` field: defaults to false (sequential), with the
    // default MATERIALIZED into the flattened LoopIn config by the
    // compiler (the runtime never carries its own default). No
    // diagnostic, and the sequential-mode rules apply.
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text { value: "x" }
self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let cs = codes(&d);
    assert!(!cs.contains(&"loop-parallel-not-boolean"), "no parallel diagnostic: {cs:?}");
    assert!(!cs.contains(&"parallel-without-over"), "no parallel-without-over: {cs:?}");
    let loop_in = project
        .nodes
        .iter()
        .find(|n| n.node_type == "LoopIn")
        .expect("LoopIn boundary exists");
    assert_eq!(
        loop_in.config.get("parallel"),
        Some(&serde_json::Value::Bool(false)),
        "flatten materializes the sequential default"
    );
    // The loop config keys (`over`, materialized `parallel`) live on
    // the LoopIn boundary node, which declares no matching inputs;
    // check_loop_config owns their validation, so the generic
    // undeclared-key check must not fire on boundary nodes.
    assert!(
        !cs.contains(&"undeclared-port-no-custom"),
        "loop config keys are not undeclared inputs: {cs:?}"
    );
}

#[test]
fn loop_parallel_non_boolean_is_rejected() {
    // `parallel: "yes"` must NOT coerce to sequential: it would run
    // the wrong drive mode AND skip the parallel-interplay rules.
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: "yes"
    over: ["items"]
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let cs = codes(&d);
    assert!(cs.contains(&"loop-parallel-not-boolean"), "{cs:?}");
}

#[test]
fn loop_unknown_config_key_is_rejected() {
    // A typo'd knob (`max_itres`) silently running the loop uncapped
    // is the masked-bug class the language forbids.
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
    max_itres: 10
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let cs = codes(&d);
    assert!(cs.contains(&"loop-unknown-config-field"), "{cs:?}");
}

#[test]
fn loop_snake_case_settings_are_rejected_naming_the_camel_case_ones() {
    // Loop settings are camelCase like every other setting, with no
    // alias: a program still written `max_iters` / `trim_on_mismatch`
    // must not compile (and must not run uncapped), and the error lists
    // the names to write instead.
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
    max_iters: 10
    trim_on_mismatch: false
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let hits: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("loop-unknown-config-field")).collect();
    assert_eq!(hits.len(), 2, "{d:?}");
    for key in ["'max_iters'", "'trim_on_mismatch'"] {
        assert!(hits.iter().any(|e| e.message.contains(key)), "{key} flagged: {d:?}");
    }
    for e in &hits {
        assert!(e.message.contains("maxIters") && e.message.contains("trimOnMismatch"), "{}", e.message);
    }
}

#[test]
fn loop_max_iters_and_trim_types_are_enforced() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
    maxIters: "ten"
    trimOnMismatch: "nope"
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let cs = codes(&d);
    assert!(cs.contains(&"loop-max-iters-not-integer"), "{cs:?}");
    assert!(cs.contains(&"loop-trim-not-boolean"), "{cs:?}");
}

#[test]
fn parallel_with_carry_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null], acc: String) {
    parallel: true
    over: ["items"]
    carry: ["acc"]
    p = Text { value: "x" }
    self.results = p.value
    self.acc = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"parallel-with-carry"), "expected parallel-with-carry, got {:?}", codes(&d));
}

#[test]
fn parallel_without_over_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop() -> () {
    parallel: true
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"parallel-without-over"), "expected parallel-without-over, got {:?}", codes(&d));
}

#[test]
fn parallel_with_done_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
    p = Text { value: "x" }
    self.results = p.value
    self.done = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"parallel-with-done"), "expected parallel-with-done, got {:?}", codes(&d));
}

#[test]
fn sequential_loop_without_termination_fires() {
    // No `over`, no `maxIters`, no `self.done` write: provably
    // infinite, rejected at compile time.
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop() -> () {
    parallel: false
    p = Text { value: "x" }
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"loop-unbounded-no-termination"),
        "expected loop-unbounded-no-termination, got {:?}", codes(&d));
}

#[test]
fn done_wired_sequential_loop_is_accepted_unbounded() {
    // A `self.done = ...` write is a termination condition: the loop
    // is the user's own program, trusted and unbounded.
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop() -> () {
    parallel: false
    p = Text { value: "x" }
    self.done = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"loop-unbounded-no-termination"),
        "done-wired loop must not be flagged unbounded, got {:?}", codes(&d));
}

#[test]
fn max_iters_only_sequential_loop_is_accepted() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop() -> () {
    parallel: false
    maxIters: 5
    p = Text { value: "x" }
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"loop-unbounded-no-termination"),
        "maxIters-capped loop must not be flagged unbounded, got {:?}", codes(&d));
}

#[test]
fn over_and_carry_overlap_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (items: String) {
    parallel: false
    over: ["items"]
    carry: ["items"]
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"over-and-carry-overlap"), "expected over-and-carry-overlap, got {:?}", codes(&d));
}

#[test]
fn gather_output_must_be_nullable_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String]) {
    parallel: true
    over: ["items"]
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"gather-output-must-be-nullable"),
        "expected gather-output-must-be-nullable, got {:?}", codes(&d));
}

#[test]
fn reserved_port_name_index_input_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(index: Number, items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"reserved-port-name"),
        "expected reserved-port-name for 'index' input, got {:?}", codes(&d));
}

#[test]
fn reserved_port_name_done_output_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null], done: Boolean) {
    parallel: true
    over: ["items"]
    p = Text { value: "x" }
    self.results = p.value
    self.done = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"reserved-port-name"),
        "expected reserved-port-name for 'done' output, got {:?}", codes(&d));
}

#[test]
fn over_not_a_list_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(threshold: Number) -> (results: List[String | Null]) {
    parallel: true
    over: ["threshold"]
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"over-not-a-list"),
        "expected over-not-a-list, got {:?}", codes(&d));
}

#[test]
fn loop_over_unknown_port_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["ghost"]
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"loop-over-unknown-port"),
        "expected loop-over-unknown-port, got {:?}", codes(&d));
}

#[test]
fn loop_carry_unknown_port_fires() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: false
    over: ["items"]
    carry: ["ghost"]
    p = Text { value: "x" }
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"loop-carry-unknown-port"),
        "expected loop-carry-unknown-port, got {:?}", codes(&d));
}

#[test]
fn clean_parallel_map_loop_validates() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let only_loop_errors: Vec<&str> = d.iter()
        .filter(|x| x.severity == Severity::Error)
        .filter_map(|x| x.code.as_deref())
        .filter(|c| c.starts_with("loop-") || c.starts_with("parallel-") || c == &"reserved-port-name" || c == &"gather-output-must-be-nullable" || c == &"over-and-carry-overlap" || c == &"over-not-a-list" || c == &"carry-port-type-mismatch" || c == &"carry-port-missing-output")
        .collect();
    assert!(only_loop_errors.is_empty(), "expected no loop-specific errors, got {:?}", only_loop_errors);
}

#[test]
fn clean_sequential_fold_loop_validates() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null], acc: String) {
    parallel: false
    over: ["items"]
    carry: ["acc"]
    p = Text {}
    p.value = self.items
    self.results = p.value
    self.acc = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let only_loop_errors: Vec<&str> = d.iter()
        .filter(|x| x.severity == Severity::Error)
        .filter_map(|x| x.code.as_deref())
        .filter(|c| c.starts_with("loop-") || c.starts_with("parallel-") || c == &"reserved-port-name" || c == &"gather-output-must-be-nullable" || c == &"over-and-carry-overlap" || c == &"over-not-a-list" || c == &"carry-port-type-mismatch" || c == &"carry-port-missing-output")
        .collect();
    assert!(only_loop_errors.is_empty(), "expected no loop-specific errors, got {:?}", only_loop_errors);
}

#[test]
fn same_name_nested_loops_compile_clean() {
    // Two loops both named `my_loop`, one nested inside the other, are valid:
    // the inner is fully-scoped as `my_loop.my_loop`, so the boundary ids
    // (`my_loop__in/out` vs `my_loop.my_loop__in/out`) cannot collide.
    let (project, _) = parse_enrich_lenient(
        r#"
my_loop = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: false
    over: ["items"]
    my_loop = Loop(inner: List[String]) -> (inner_results: List[String | Null]) {
        parallel: true
        over: ["inner"]
        p = Text {}
        p.value = self.inner
        self.inner_results = p.value
    }
    my_loop.inner = self.items
    self.results = my_loop.inner_results
}
"#,
    );
    let d = validate(&project, stdlib());
    let loop_errs: Vec<&str> = d.iter()
        .filter(|x| x.severity == Severity::Error)
        .filter_map(|x| x.code.as_deref())
        .filter(|c| c.starts_with("loop-") || c.starts_with("parallel-") || *c == "reserved-port-name")
        .collect();
    assert!(loop_errs.is_empty(), "expected clean nested same-name loops, got {:?}", loop_errs);

    // Two distinct LoopIn boundary ids, two distinct LoopOut boundary ids.
    let in_ids: Vec<&str> = project.nodes.iter()
        .filter(|n| n.node_type == "LoopIn")
        .map(|n| n.id.as_str())
        .collect();
    let out_ids: Vec<&str> = project.nodes.iter()
        .filter(|n| n.node_type == "LoopOut")
        .map(|n| n.id.as_str())
        .collect();
    assert_eq!(in_ids.len(), 2, "two LoopIns: {:?}", in_ids);
    assert_eq!(out_ids.len(), 2, "two LoopOuts: {:?}", out_ids);
    // Distinct fully-scoped ids: `my_loop__in` and `my_loop.my_loop__in`.
    assert!(in_ids.contains(&"my_loop__in"), "{:?}", in_ids);
    assert!(in_ids.contains(&"my_loop.my_loop__in"), "{:?}", in_ids);
}

#[test]
fn same_name_loops_at_same_scope_clash() {
    // Two loops both named `my_loop` declared at the SAME scope level must
    // fail compile with the existing duplicate-identifier diagnostic.
    use weft_compiler::weft_compiler::{compile_lenient, IncludeMode};
    let src = r#"
my_loop = Loop(items: List[String]) -> (results: List[String | Null]) {
    parallel: true
    over: ["items"]
}
my_loop = Loop(other: List[String]) -> (out: List[String | Null]) {
    parallel: true
    over: ["other"]
}
"#;
    let (_, errs) = compile_lenient(src, uuid::Uuid::new_v4(), CompileFs::none(), IncludeMode::Interface, None);
    assert!(errs.iter().any(|e| e.message.contains("Duplicate id")),
        "expected Duplicate id error, got {:?}", errs);
}

#[test]
fn storage_plane_example_chain_validates_clean() {
    // FetchToStorage emits a File (any stored file). DownloadLink and
    // KeepFile take File, so those edges are File -> File. MediaDisplay
    // demands displayable media, which File does NOT satisfy. The author NARROWS the
    // fetch's output port to Image in the node header (`-> (file: Image)`):
    // legal because Image is a sub-case of the declared File, and the
    // narrowed Image then satisfies MediaDisplay. The runtime holds the
    // node to the narrow it wrote: fetching a non-image here fails the
    // send, inside the node that made it, and nothing reaches the port.
    let project = parse_enrich(
        r#"
file_url = Text { value: "https://example.com/x.png" }

fetch = FetchToStorage -> (file: Image)
fetch.url = file_url.value

show = MediaDisplay
show.media = fetch.file

link = DownloadLink
link.file = fetch.file

kept = KeepFile { ttlDays: 30 }
kept.file = fetch.file
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "storage chain should validate clean: {:?}", d);
}

#[test]
fn output_narrow_to_incompatible_type_is_rejected() {
    // FetchToStorage outputs File. Narrowing to Image is legal (sub-case);
    // "narrowing" to Number is NOT (Number is not a sub-case of File), so
    // enrich must reject it loud instead of silently adopting the bogus
    // type. This is the legality gate behind output-port type narrowing.
    let mut project = compile(
        r#"
fetch = FetchToStorage -> (file: Number)
"#,
        uuid::Uuid::new_v4(),
        CompileFs::none(),
    )
    .expect("compile ok");
    let err = enrich(&mut project, stdlib());
    assert!(err.is_err(), "narrowing File to Number must be rejected");
    let msg = format!("{:?}", err.unwrap_err());
    assert!(
        msg.contains("is declared Number") && msg.contains("widest type"),
        "error should explain the narrow does not fit: {msg}"
    );
}

// ── graph-shape rules (cycles, trigger placement) ────────────────────────────

#[test]
fn a_wire_cycle_is_a_compile_error() {
    let mut project = parse_enrich(
        r#"
a = Text { value: "x" }
b = Text
b.value = a.value
out = Debug
out.data = b.value
"#,
    );
    // Hand-close the cycle (the parser has no syntax that lowers to a
    // back edge today; the rule guards the definition shape itself).
    project.edges.push(weft_core::project::Edge {
        id: "back".into(),
        source: "b".into(),
        target: "a".into(),
        source_handle: Some("value".into()),
        target_handle: Some("value".into()),
        path: Vec::new(),
        via: Vec::new(),
        span: None,
        source_file: None,
    });
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"graph-cycle"), "{d:?}");
}

/// A loop starts once all its inputs are there, so one that needs its own
/// result to start never starts, whether or not its body wires the two.
#[test]
fn a_loop_waiting_on_its_own_result_is_a_cycle() {
    let looped = |first: &str| {
        format!(
            r#"
list = Text {{ value: "x" }}
a = Text
l = Loop(x: String) -> (seed: String) {{
    parallel: false
    maxIters: 2
    carry: ["seed"]
    inner = Debug
    inner.data = self.x
    other = Text {{ value: "s" }}
    self.seed = other.value
}}
l.x = {first}
a.value = l.seed
"#
        )
    };
    let waits = validate(&parse_enrich(&looped("a.value")), stdlib());
    assert!(codes(&waits).contains(&"graph-cycle"), "{waits:?}");
    let chain = validate(&parse_enrich(&looped("list.value")), stdlib());
    assert!(!codes(&chain).contains(&"graph-cycle"), "{chain:?}");
}

#[test]
fn trigger_wiring_rules_are_compile_errors() {
    // trigger-into-trigger, via a plain node in between (transitive).
    let project = parse_enrich(
        r#"
t1 = Cron { cron: "0 * * * * *" }
mid = Debug
mid.data = t1.scheduledTime
t2 = HumanTrigger
t2.fields = mid.data
out = Debug
out.data = t2.submitted
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"trigger-into-trigger"), "{d:?}");
}

#[test]
fn a_trigger_inside_a_loop_is_a_compile_error() {
    let project = parse_enrich(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    t = Cron { cron: "0 * * * * *" }
    p = Text {}
    p.value = self.items
    self.results = p.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"trigger-in-loop"), "{d:?}");
}

/// A trigger inside an included file is inside a loop when the site
/// that includes the file is: the body runs once per iteration there.
#[test]
fn a_trigger_in_an_included_file_called_from_a_loop_is_a_compile_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("timer.weft"), "Group() -> (out: String) {\n  t = Cron { cron: \"0 * * * * *\" }\n  self.out = t.scheduledTime\n}\n").unwrap();
    let source = r#"
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    c = @include("timer.weft")
    self.results = c.out
}
"#;
    let mut project = compile(source, uuid::Uuid::new_v4(), CompileFs::disk(dir.path())).expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    let d = validate(&project, stdlib());
    let found = d.iter().find(|d| d.code.as_deref() == Some("trigger-in-loop")).unwrap_or_else(|| panic!("{d:?}"));
    assert!(found.message.contains("'t' is in an included file that 'my.c' includes from inside the Loop 'my'"), "{}", found.message);
    let mut project = compile("c = @include(\"timer.weft\")\n", uuid::Uuid::new_v4(), CompileFs::disk(dir.path())).expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    assert!(!codes(&validate(&project, stdlib())).contains(&"trigger-in-loop"));
}

#[test]
fn an_infra_node_inside_a_loop_is_a_compile_error() {
    // No stdlib infra node fits a loop body's ports, so mark the member
    // infra by hand; the rule guards the definition shape itself.
    let mut project = parse_enrich(
        r#"
my = Loop(items: List[String]) -> (results: List[String]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
"#,
    );
    project
        .nodes
        .iter_mut()
        .find(|n| n.id == "my.p")
        .expect("the body's node is present")
        .requires_infra = true;
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"infra-in-loop"), "{d:?}");
}

#[test]
fn a_trigger_wired_into_an_infra_node_is_a_compile_error() {
    // trigger-into-infra, via a plain node in between (transitive). No
    // stdlib infra node takes inputs, so mark the sink infra by hand;
    // the rule guards the definition shape itself.
    let mut project = parse_enrich(
        r#"
t = Cron { cron: "0 * * * * *" }
mid = Debug
mid.data = t.scheduledTime
sink = Debug
sink.data = mid.data
"#,
    );
    project
        .nodes
        .iter_mut()
        .find(|n| n.id == "sink")
        .expect("sink present")
        .requires_infra = true;
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"trigger-into-infra"), "{d:?}");
}

// ── unified-input diagnostics ───────────────────────────────────────────────

#[test]
fn a_setting_takes_a_wire_by_default_and_a_compiler_read_port_never_does() {
    // HttpRequest's `method` is a select: a setting, and a program may
    // still compute it.
    let project = parse_enrich(
        r#"
t = Text { value: "GET" }
req = HttpRequest { url: "http://x" }
req.method = t.value
out = Debug
out.data = req.body
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"input-accepts"), "a setting is wireable by default: {d:?}");

    // HumanQuery's `fields` is the list its ports come from: the
    // compiler reads it to build the node, so no wire and no marker.
    let project = parse_enrich(
        r#"
src = ExecPython() -> (fields: List[JsonDict]) { code: "return {'fields': []}" }
q = HumanQuery { title: "t" }
q.fields = src.fields
"#,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("input-accepts"));
    assert!(hit.is_some_and(|e| e.message.contains("read by the compiler")), "{d:?}");

    let project = parse_enrich(
        r#"
q = HumanQuery { title: "t", fields: @asset("https://x/fields.json", List[JsonDict]) }
"#,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("input-accepts"));
    assert!(hit.is_some_and(|e| e.message.contains("no @file, no @asset")), "{d:?}");
}

#[test]
fn a_type_mismatched_wire_onto_a_compiler_read_port_fires_only_input_accepts() {
    // The edge is illegal as a whole; input-accepts owns it. The type
    // machinery must stay silent instead of stacking type-mismatch on
    // top of the real cause.
    let project = parse_enrich(
        r#"
n = Range { from: 1, to: 3 }
q = HumanQuery { title: "t" }
q.fields = n.values
"#,
    );
    let d = validate(&project, stdlib());
    let cs = codes(&d);
    assert!(cs.contains(&"input-accepts"), "{d:?}");
    assert!(!cs.contains(&"type-mismatch"), "one mistake, one diagnostic: {d:?}");
}

#[test]
fn an_access_node_stamps_its_service_and_materializes_no_permission_input() {
    // Permissions are ticked once at connect time and live on the
    // stored connection, never in source: enrich stamps the service
    // name onto the access widget and materializes NOTHING else.
    let project = parse_enrich(
        r#"
ws = SlackAccess
send = SlackSendMessage { channel: "C1", text: "hi" }
send.account = ws.access
"#,
    );
    let ws = project.nodes.iter().find(|n| n.id == "ws").expect("ws node");
    assert!(
        !ws.inputs.iter().any(|i| i.name == "scopes"),
        "no permission input is materialized; permissions live on the connection"
    );
    // The connect widget carries the compiler-stamped service.
    let account = ws.inputs.iter().find(|i| i.name == "account").expect("account input");
    match &account.widget {
        Some(weft_core::node::Widget::Access { service, optional }) => {
            assert_eq!(service.as_deref(), Some("slack"));
            assert!(!optional, "slack's recipe does not declare connectionOptional");
        }
        other => panic!("account input is not an access widget: {other:?}"),
    }
    // A consumer input's declared requirement is mirrored onto the
    // INSTANCE, for the runtime to stamp onto the marker.
    let send = project.nodes.iter().find(|n| n.id == "send").expect("send node");
    let account = send.inputs.iter().find(|i| i.name == "account").expect("account input");
    assert_eq!(
        account.requires_scopes.as_deref(),
        Some(&["chat:write".to_string()][..]),
        "requiresScopes rides the compiled instance"
    );
}

#[test]
fn a_remote_select_pick_literal_passes_the_type_check() {
    // The channel picker stores `{id, label}` on a String input; the
    // widget's contract legalizes the object form (the runtime unwraps
    // it to the bare id), while a plain pasted string stays a string.
    let project = parse_enrich(
        r##"
ws = SlackAccess
send = SlackSendMessage { channel: {"id": "C42", "label": "#general"}, text: "hi" }
send.account = ws.access
"##,
    );
    let d = validate(&project, stdlib());
    assert!(
        !codes(&d).contains(&"config-type-mismatch"),
        "the {{id, label}} pick form is legal on a remote_select: {d:?}"
    );
}

#[test]
fn a_number_literal_outside_the_widget_range_is_rejected() {
    // LlmParams' `temperature` widget declares max 2.0.
    let project = parse_enrich(
        r#"
cfg = LlmParams { temperature: 5.0 }
out = Debug
out.data = cfg.params
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"literal-out-of-range"), "{:?}", d);

    let project = parse_enrich(
        r#"
cfg = LlmParams { temperature: 0.7 }
out = Debug
out.data = cfg.params
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"literal-out-of-range"), "{:?}", d);
}

#[test]
fn a_literal_outside_a_selects_options_is_rejected_naming_them() {
    // HttpRequest's `method` is a select over the methods it takes.
    let project = parse_enrich(
        r#"
req = HttpRequest { url: "http://x", method: "FETCH" }
out = Debug
out.data = req.body
"#,
    );
    let d = validate(&project, stdlib());
    let refusal = d.iter().find(|d| d.code.as_deref() == Some("literal-not-an-option")).unwrap_or_else(|| panic!("{d:?}"));
    assert!(refusal.message.contains("'FETCH' is not one of the options"), "{}", refusal.message);
    assert!(refusal.message.contains("'GET', 'POST'"), "{}", refusal.message);

    let project = parse_enrich(
        r#"
req = HttpRequest { url: "http://x", method: "POST" }
out = Debug
out.data = req.body
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"literal-not-an-option"), "{:?}", d);
}

#[test]
fn a_free_text_select_takes_a_value_its_options_never_listed() {
    // LlmParams' `reasoningEffort` lists suggestions (`freeText`): an
    // effort level a provider added after the list was written compiles.
    let project = parse_enrich(
        r#"
cfg = LlmParams { reasoningEffort: "xhigh" }
out = Debug
out.data = cfg.params
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"literal-not-an-option"), "{:?}", d);
}

#[test]
fn a_required_input_with_a_default_is_satisfied() {
    // HttpRequest's `method` is required but declares default "GET":
    // dragging the node and running without touching Method must compile
    // (the runtime supplies the default). This is the audit's defect 1.
    let project = parse_enrich(
        r#"
req = HttpRequest { url: "http://x" }
out = Debug
out.data = req.body
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        !codes(&d).contains(&"required-port-unmet"),
        "a defaulted required input needs no driver: {:?}",
        d
    );
}

#[test]
fn declaring_a_compiler_read_input_as_a_header_port_is_an_enrich_error() {
    let mut project = compile(
        r#"
q = HumanQuery(fields: List[JsonDict]) { title: "t" }
"#,
        uuid::Uuid::new_v4(),
        CompileFs::none(),
    )
    .expect("compile ok");
    let err = enrich(&mut project, stdlib()).expect_err("a compiler-read input as a port must fail enrich");
    let msg = err;
    assert!(msg.contains("read by the compiler"), "{msg}");
}

#[test]
fn a_castable_literal_is_cast_instead_of_failing() {
    // `temperature: "0.7"` (a string on a Number input): unambiguously a
    // number, so the compile CASTS it in the compiled definition rather
    // than failing dumbly. The range check then runs on the cast value.
    let project = parse_enrich(
        r#"
cfg = LlmParams { temperature: "0.7" }
out = Debug
out.data = cfg.params
"#,
    );
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"config-type-mismatch"), "{:?}", d);
    let cfg = project.nodes.iter().find(|n| n.id == "cfg").unwrap();
    assert_eq!(
        cfg.port_literals.get("temperature"),
        Some(&serde_json::json!(0.7)),
        "the compiled definition carries the CAST number, in the one home"
    );

    // An out-of-range value stays out of range after the cast.
    let project = parse_enrich(
        r#"
cfg = LlmParams { temperature: "5.0" }
out = Debug
out.data = cfg.params
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"literal-out-of-range"), "{:?}", d);

    // A genuinely uncastable literal still fails loudly.
    let project = parse_enrich(
        r#"
cfg = LlmParams { temperature: "banana" }
out = Debug
out.data = cfg.params
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"config-type-mismatch"), "{:?}", d);
}

/// The checked-cast semantic (`features.castPorts`): the compiler holds
/// the resolved (input, output) pair to the one weft-core conversion
/// table, keyed on the metadata FEATURE (never a node-type name).
#[test]
fn cast_pair_is_checked_against_the_conversion_table() {
    // Parse text into a number: allowed, no diagnostics.
    let project = parse_enrich(
        r#"
src = Text { value: "42" }
c = Cast() -> (value: Number)
c.value = src.value
out = Debug
out.data = c.value
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "String -> Number cast must be clean: {:?}", errors(&d));

    // A structured dict into a Number: nonsense, refused at compile time.
    let project = parse_enrich(
        r#"
p = ExecPython() -> (out: JsonDict) {
    code: "out = {}"
}
c = Cast() -> (value: Number)
c.value = p.out
out = Debug
out.data = c.value
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"cast-not-allowed"),
        "JsonDict -> Number must die at compile time: {:?}",
        codes(&d)
    );
}

/// A NESTED typevar port (`List[T]`) wired to a concrete list on both
/// sides resolves cleanly (a bare-`T`-only binder left nested vars
/// unresolved forever, which the validator then rejected on a perfectly
/// wired graph), and a genuinely unwired one is refused. Both halves sit
/// on a node's port: a group's port is no node, and enrich binds no
/// variable on it.
#[test]
fn nested_typevar_resolves_through_edges_or_fails_loud() {
    let wired = r#"
py = ExecPython(a: Number) -> (b: List[Number]) { code: "return {'b': [a]}", a: 1 }
count = ExecPython(items: List[T]) -> (n: Number) { code: "return {'n': len(items)}" }
count.items = py.b
sink = Debug
sink.data = count.n
"#;
    let errors = |source: &str| -> Vec<Diagnostic> {
        let (_, diagnostics) = weft_compiler::compile_strict(
            source,
            uuid::Uuid::new_v4(),
            CompileFs::none(),
            stdlib(),
            weft_compiler::validate::ValidationMode::Structural,
            None,
        );
        diagnostics.into_iter().filter(|d| matches!(d.severity, Severity::Error)).collect()
    };
    let wired_errors = errors(wired);
    assert!(wired_errors.is_empty(), "a wired List[T] must resolve: {wired_errors:?}");

    let unwired = r#"
make = ExecPython() -> (items: List[T]) { code: "return {'items': []}" }
sink = Debug
sink.data = make.items
"#;
    let refused = errors(unwired);
    assert!(!refused.is_empty(), "an unwired List[T] port must be refused");
    // Nothing binds `T`: the output stays `List[T]`, and the wire out of
    // it is refused.
    let err = weft_compiler::render_diagnostics(&refused);
    assert!(err.contains("source port 'make.items' type 'List[T]' unresolved"), "{err}");
}

/// A Cast output nothing pins (no declaration, and it feeds a port of
/// any type) is the ordinary unresolved type variable: the program has
/// to say what to cast into.
#[test]
fn cast_without_a_target_is_an_unresolved_typevar() {
    let project = parse_enrich(
        r#"
src = Text { value: "42" }
c = Cast
c.value = src.value
out = Debug
out.data = c.value
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"unresolved-typevar"),
        "a Cast output nothing pins must be refused: {:?}",
        codes(&d)
    );
}

/// The port a Cast feeds is a target as good as a declaration: wired
/// into a Number port it casts into a Number.
#[test]
fn cast_takes_its_target_from_the_port_it_feeds() {
    let project = parse_enrich(
        r#"
src = Text { value: "42" }
c = Cast
c.value = src.value
use = ExecPython(n: Number) { code: "return {}" }
use.n = c.value
"#,
    );
    let c = project.nodes.iter().find(|n| n.id == "c").expect("cast");
    assert_eq!(c.outputs[0].port_type.to_string(), "Number");
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"unresolved-typevar") && !codes(&d).contains(&"cast-not-allowed"), "{d:?}");
}


// ----- Generator[T] wiring rules -------------------------------------

/// A `Socket`'s `inbound` is narrowable: the author's `-> (inbound:
/// Generator[JsonDict])` restates the item type and a Loop over it
/// validates clean, exactly like a Range stream.
#[test]
fn a_declared_socket_inbound_drives_a_loop_clean() {
    let (project, errs) = parse_enrich_lenient(
        r#"
sock = Socket -> (inbound: Generator[JsonDict]) { path: "chat", auth: "none" }
turn = Loop(msg: Generator[JsonDict]) -> (results: List[Boolean | Null]) {
    parallel: false
    over: ["msg"]
    say = Reply
    say.body = self.msg
    self.results = say.done
}
turn.msg = sock.inbound
bye = Close
bye.code = 1000
"#,
    );
    assert!(errs.is_empty(), "compiles: {errs:?}");
    let sock = project.nodes.iter().find(|n| n.id == "sock").expect("the socket node");
    let inbound = sock.outputs.iter().find(|p| p.name == "inbound").expect("inbound port");
    assert_eq!(inbound.port_type.to_string(), "Generator[JsonDict]", "the declaration resolves the element");
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "expected a clean socket loop, got {:?}", errors(&d));
}

/// With NO declaration, a socket's items are `JsonDict`, wired as such;
/// a text socket must say its items are `String`, which its own rule
/// asks at compile time.
#[test]
fn an_undeclared_socket_inbound_is_json_and_a_text_one_must_say_string() {
    let loop_over = r#"
turn = Loop(msg: Generator[JsonDict]) -> (results: List[Boolean | Null]) {
    parallel: false
    over: ["msg"]
    say = Reply
    say.body = self.msg
    self.results = say.done
}
turn.msg = sock.inbound
"#;
    let (project, _) = parse_enrich_lenient(&format!("sock = Socket {{ path: \"chat\", auth: \"none\" }}\n{loop_over}"));
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"unresolved-typevar") && !codes(&d).contains(&"type-mismatch"), "{:?}", errors(&d));

    let (project, _) = parse_enrich_lenient("sock = Socket { path: \"chat\", dataType: \"text\", auth: \"none\" }\n");
    let d = validate(&project, stdlib());
    assert!(
        errors(&d).iter().any(|x| x.message.contains("text messages")),
        "a text socket left at JsonDict is refused, got {:?}",
        errors(&d)
    );
}

/// A route reading a body declares its type and reads a field off it;
/// one that ignores its body declares nothing and is still a valid
/// trigger.
#[test]
fn a_route_with_a_typed_body_and_one_with_none_both_validate() {
    let (project, errs) = parse_enrich_lenient(
        r#"
hello = Route -> (body: { name: String }) { path: "hello", method: "POST", auth: "none" }
answer = Reply { status: 201 }
answer.body = hello.body.name
"#,
    );
    assert!(errs.is_empty(), "compiles: {errs:?}");
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "a typed body's field wires clean, got {:?}", errors(&d));

    let (project, errs) = parse_enrich_lenient(
        r#"
ping = Route { path: "ping", method: "GET", auth: "none" }
answer = Reply
answer.body = ping.path
"#,
    );
    assert!(errs.is_empty(), "compiles: {errs:?}");
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "a bodiless route wires clean, got {:?}", errors(&d));
}

/// The streaming shape: an LLM stream's bus into a Stream node behind a
/// route validates clean (a Bus port connects to a Bus port).
#[test]
fn a_bus_into_a_stream_node_validates_clean() {
    let (project, errs) = parse_enrich_lenient(
        r#"
ask = Route -> (body: { prompt: String }) { path: "chat", method: "POST", auth: "none" }
ai = OpenRouterAccess
prov = OpenRouterModel { model: "openai/gpt-4.1-nano" }
prov.access = ai.access
live = LlmStream
live.provider = prov.provider
live.prompt = ask.body.prompt
out = Stream { format: "sse" }
out.bus = live.stream
"#,
    );
    assert!(errs.is_empty(), "compiles: {errs:?}");
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "a bus into Stream wires clean, got {:?}", errors(&d));
}

#[test]
fn clean_stream_loop_over_a_generator_validates() {
    // The flagship shape: Range yields a stream, the loop pulls one
    // number per iteration. No generator- or loop-specific errors.
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
my = Loop(values: Generator[Number]) -> (results: List[Number | Null]) {
    parallel: false
    over: ["values"]
    p = ExecPython(n: Number) -> (out: Number) { code: "return {'out': n * 2}" }
    p.n = self.values
    self.results = p.out
}
my.values = nums.values
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "expected a clean stream loop, got {:?}", errors(&d));
}

#[test]
fn a_parallel_stream_loop_validates_clean() {
    // Parallel mode over a stream is a supported shape (the runtime
    // launches a lane per arriving item); pin that no rule rejects it.
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
my = Loop(values: Generator[Number]) -> (results: List[Number | Null]) {
    parallel: true
    over: ["values"]
    p = ExecPython(n: Number) -> (out: Number) { code: "return {'out': n * 2}" }
    p.n = self.values
    self.results = p.out
}
my.values = nums.values
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "expected a clean parallel stream loop, got {:?}", errors(&d));
}

#[test]
fn a_stream_in_over_must_be_alone() {
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
my = Loop(values: Generator[Number], names: List[String]) -> (results: List[Number | Null]) {
    over: ["values", "names"]
    p = ExecPython(n: Number) -> (out: Number) { code: "return {'out': n}" }
    p.n = self.values
    self.results = p.out
}
my.values = nums.values
my.names = @json(["a"])
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"over-stream-not-alone"),
        "expected over-stream-not-alone, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_generator_loop_input_outside_over_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
my = Loop(rows: Generator[Number], items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
my.rows = nums.values
my.items = @json(["a"])
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-not-iterated"),
        "expected generator-not-iterated, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_stream_with_two_consumers_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
a = ExecPython(rows: Generator[Number]) -> (done: Boolean) { code: "return {'done': True}" }
b = ExecPython(rows: Generator[Number]) -> (done: Boolean) { code: "return {'done': True}" }
a.rows = nums.values
b.rows = nums.values
out = Debug
out.data = a.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-multiple-consumers"),
        "expected generator-multiple-consumers, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_stream_crossing_a_group_boundary_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 3 }
grp = Group(vals: Generator[Number]) -> (done: Boolean) {
    c = ExecPython(rows: Generator[Number]) -> (done: Boolean) { code: "return {'done': True}" }
    c.rows = self.vals
    self.done = c.done
}
grp.vals = nums.values
out = Debug
out.data = grp.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-through-group"),
        "expected generator-through-group, got {:?}",
        codes(&d)
    );
    // One crossing, ONE diagnostic: the ban lives on the boundary
    // node, and the synthesized boundary's flatten shape must not
    // stack extra rules (generator-input-must-be-required) on top.
    assert_eq!(
        errors(&d).len(),
        1,
        "one stream crossing reports exactly once, got {:?}",
        codes(&d)
    );
}

/// A stream declared on the PROJECT'S OWN input boundary has no
/// incoming edge at all, so an edge-based rule would let it compile
/// clean and ship an unsatisfiable graph (nothing can hand a
/// run a live stream as an input).
#[test]
fn a_stream_on_the_projects_input_boundary_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
Group(rows: Generator[Number]) -> (done: Boolean) {
    p = ExecPython(rows: Generator[Number]) -> (done: Boolean) { code: "return {'done': True}" }
    p.rows = self.rows
    self.done = p.done
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-through-group"),
        "expected generator-through-group on the project input boundary, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_generator_nested_in_a_container_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
p = ExecPython(xs: List[Generator[Number]]) -> (done: Boolean) { code: "return {'done': True}" }
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-in-container"),
        "expected generator-in-container, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_stream_cannot_be_carried_between_iterations() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(items: List[String]) -> (results: List[String | Null], acc: Generator[Number]) {
    over: ["items"]
    carry: ["acc"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
my.items = @json(["a"])
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-not-carriable"),
        "expected generator-not-carriable, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_stream_into_a_generic_port_is_rejected() {
    // The single most likely user mistake: Range straight into Debug.
    // Debug's `data` is a generic `T`; without a dedicated rule the
    // binding would compile and the consumer would receive the raw
    // handle marker it never pulls (the producer then dies at its
    // buffer cap with a misleading backpressure error at runtime).
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
out = Debug
out.data = nums.values
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-into-generic-port"),
        "expected generator-into-generic-port, got {:?}",
        codes(&d)
    );
    // This rule OWNS the edge's error: the leftover unbound `T` must
    // not also surface as unresolved-typevar ("connect it to something
    // concrete" would mislead: the port IS connected).
    assert!(
        !codes(&d).contains(&"unresolved-typevar"),
        "the generic-port rule owns the edge; got {:?}",
        codes(&d)
    );
}

/// A loop's stream `over` port mirrors the user's own declaration, so
/// marking it optional must still be rejected: an optional stream
/// would compile as a loop nothing can ever wire or satisfy.
#[test]
fn an_optional_stream_over_port_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
my = Loop(values?: Generator[Number]) -> (results: List[Number | Null]) {
    over: ["values"]
    p = ExecPython(n: Number) -> (out: Number) { code: "return {'out': n}" }
    p.n = self.values
    self.results = p.out
}
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-input-must-be-required"),
        "expected generator-input-must-be-required on the loop's over port, got {:?}",
        codes(&d)
    );
}

/// The mirror of the stream-into-generic ban: a generic SOURCE cannot
/// produce the live stream a Generator input needs, and the rule owns
/// that edge too (no misleading unresolved-typevar stacked on it).
#[test]
fn a_generic_source_into_a_stream_port_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
seed = ExecPython() -> (out: T) { code: "return {'out': 1}" }
p = ExecPython(rows: Generator[Number]) -> (done: Boolean) { code: "return {'done': True}" }
p.rows = seed.out
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-into-generic-port"),
        "expected generator-into-generic-port on the generic source, got {:?}",
        codes(&d)
    );
    assert!(
        !d.iter().any(|e| {
            e.code.as_deref() == Some("unresolved-typevar") && e.message.contains("seed.out")
        }),
        "the generic-port rule owns the edge, got {d:?}"
    );
}

/// A generic stream CONSUMER is well-typed: `Generator[T]` wired to a
/// `Generator[Number]` source binds `T = Number` element-wise and
/// compiles clean (only a bare `T` receiving a whole stream is
/// refused).
#[test]
fn a_generic_stream_port_binds_its_element_from_the_source() {
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
p = ExecPython(rows: Generator[T]) -> (done: Boolean) { code: "return {'done': True}" }
p.rows = nums.values
out = Debug
out.data = p.done
"#,
    );
    let rows = project
        .nodes
        .iter()
        .find(|n| n.id == "p")
        .and_then(|n| n.inputs.iter().find(|i| i.name == "rows"))
        .expect("p.rows present");
    assert_eq!(
        rows.port_type.to_string(),
        "Generator[Number]",
        "the element binds from the source"
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "a bound generic stream port is clean: {:?}", errors(&d));
}

/// An untyped header port (`(xs)`, typed with its own variable) behind
/// a stream source is ONE mistake with one owner:
/// `generator-into-generic-port` reports it, and nothing else stacks on
/// the edge (an unresolved-typevar's "declare a concrete type" advice
/// would contradict "declare Generator[T]").
#[test]
fn a_stream_into_an_untyped_port_reports_once() {
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
p = ExecPython(xs) -> (done: Boolean) { code: "return {'done': True}" }
p.xs = nums.values
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert_eq!(
        codes(&d).iter().filter(|c| **c == "generator-into-generic-port").count(),
        1,
        "the stream edge reports exactly once, got {:?}",
        codes(&d)
    );
    // Nothing else names the stream edge's target port.
    assert!(
        !errors(&d).iter().any(|e| {
            e.code.as_deref() != Some("generator-into-generic-port") && e.message.contains("p.xs")
        }),
        "the generic-port rule owns the stream edge, got {d:?}"
    );
}

/// "Generic" means any unresolved leaf at any depth, not just a bare
/// `T`: enrich refuses the binding for all of them, so without this
/// rule a stream into `List[T]` would compile with ZERO diagnostics.
#[test]
fn a_stream_into_a_container_of_typevars_is_rejected() {
    for target in ["xs: List[T]", "xs: Dict[String, T]"] {
        let (project, _) = parse_enrich_lenient(&format!(
            r#"
nums = Range {{ to: 5 }}
p = ExecPython({target}) -> (done: Boolean) {{ code: "return {{'done': True}}" }}
p.xs = nums.values
out = Debug
out.data = p.done
"#
        ));
        let d = validate(&project, stdlib());
        assert!(
            codes(&d).contains(&"generator-into-generic-port"),
            "{target}: expected generator-into-generic-port, got {:?}",
            codes(&d)
        );
    }
}

#[test]
fn a_stream_element_type_mismatch_is_rejected() {
    // Generator is invariant in T: Number items never satisfy a
    // String stream port.
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
p = ExecPython(rows: Generator[String]) -> (done: Boolean) { code: "return {'done': True}" }
p.rows = nums.values
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"type-mismatch"),
        "expected type-mismatch, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_generator_of_generators_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
p = ExecPython(xs: Generator[Generator[Number]]) -> (done: Boolean) { code: "return {'done': True}" }
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-in-container"),
        "expected generator-in-container for Generator[Generator[..]], got {:?}",
        codes(&d)
    );
}

#[test]
fn a_generator_nested_in_an_output_container_is_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
p = ExecPython() -> (xs: List[Generator[Number]]) { code: "return {'xs': []}" }
out = Debug
out.data = p.xs
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-in-container"),
        "expected generator-in-container on the OUTPUT side, got {:?}",
        codes(&d)
    );
}

#[test]
fn an_optional_generator_input_is_rejected() {
    // An unwired stream has no meaning (no zero value, no default), so
    // a Generator input must be required.
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
p = ExecPython(rows?: Generator[Number]) -> (done: Boolean) { code: "return {'done': True}" }
p.rows = nums.values
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-input-must-be-required"),
        "expected generator-input-must-be-required, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_stream_into_a_loop_gather_port_is_rejected() {
    // A gather is a per-iteration VALUE write; a stream wired into the
    // loop's outward boundary has no meaning.
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
my = Loop(items: List[String]) -> (results: List[String | Null], rows: Generator[Number]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
    self.rows = nums.values
}
my.items = @json(["a"])
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"generator-through-group"),
        "expected generator-through-group on the LoopOut edge, got {:?}",
        codes(&d)
    );
}

#[test]
fn two_streams_in_over_are_rejected() {
    let (project, _) = parse_enrich_lenient(
        r#"
a = Range { to: 5 }
b = Range { to: 5 }
my = Loop(xs: Generator[Number], ys: Generator[Number]) -> (results: List[Number | Null]) {
    over: ["xs", "ys"]
    p = ExecPython(n: Number, m: Number) -> (out: Number) { code: "return {'out': n}" }
    p.n = self.xs
    p.m = self.ys
    self.results = p.out
}
my.xs = a.values
my.ys = b.values
out = Debug
out.data = my.results
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"over-stream-not-alone"),
        "expected over-stream-not-alone for two streams, got {:?}",
        codes(&d)
    );
}

#[test]
fn a_stream_into_a_plain_list_input_is_a_type_mismatch() {
    // The old workaround shape (Range's list into a List port) now
    // reads as what it is: a stream is not a list.
    let (project, _) = parse_enrich_lenient(
        r#"
nums = Range { to: 5 }
p = ExecPython(xs: List[Number]) -> (done: Boolean) { code: "return {'done': True}" }
p.xs = nums.values
out = Debug
out.data = p.done
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"type-mismatch"),
        "expected type-mismatch, got {:?}",
        codes(&d)
    );
}

/// named-type-conflict: two ports restating one type name with two
/// different bodies must be a loud error (nominal compatibility
/// compares the name alone, so a silent fork would wire mismatched
/// shapes together). Built by mutating enriched port types, because
/// the wire form (`Name=Body`) is not weft-source syntax.
#[test]
fn a_named_type_restated_with_two_bodies_is_rejected() {
    let mut project = parse_enrich(
        r#"
a = Text { value: "x" }
b = Debug
b.data = a.value
"#,
    );
    let named = |body: &str| weft_core::weft_type::WeftType::Named {
        name: "Feed".into(),
        body: Box::new(weft_core::weft_type::WeftType::parse(body).expect("body parses")),
    };
    project
        .nodes
        .iter_mut()
        .find(|n| n.id == "a")
        .and_then(|n| n.outputs.first_mut())
        .expect("a.value present")
        .port_type = named("Generator[Number]");
    project
        .nodes
        .iter_mut()
        .find(|n| n.id == "b")
        .and_then(|n| n.inputs.first_mut())
        .expect("b.data present")
        .port_type = named("Generator[String]");
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"named-type-conflict"),
        "expected named-type-conflict, got {:?}",
        codes(&d)
    );
}

/// The registry half of named-type-conflict: a port restating a name
/// the catalog's registry DECLARES with a different body errors, and
/// the scope travels with `validate` itself (a caller cannot forget
/// it; the build path once did, silently no-op-ing this half).
#[test]
fn a_restatement_contradicting_the_declared_type_is_rejected() {
    struct DeclaringCatalog {
        inner: &'static FsCatalog,
        registry: std::sync::Arc<weft_core::weft_type::TypeRegistry>,
    }
    impl weft_core::node::MetadataCatalog for DeclaringCatalog {
        fn lookup(&self, node_type: &str) -> Option<&weft_core::node::NodeMetadata> {
            self.inner.lookup(node_type)
        }
        fn all(&self) -> Vec<&weft_core::node::NodeMetadata> {
            self.inner.all()
        }
        fn type_registry(&self) -> std::sync::Arc<weft_core::weft_type::TypeRegistry> {
            self.registry.clone()
        }
    }
    let declaring = DeclaringCatalog {
        inner: stdlib(),
        registry: std::sync::Arc::new(
            weft_core::weft_type::TypeRegistry::build(&[(
                "Feed".to_string(),
                "Generator[Number]".to_string(),
                "test".to_string(),
            )])
            .expect("registry builds"),
        ),
    };
    let mut project = parse_enrich(
        r#"
a = Text { value: "x" }
out = Debug
out.data = a.value
"#,
    );
    project
        .nodes
        .iter_mut()
        .find(|n| n.id == "a")
        .and_then(|n| n.outputs.first_mut())
        .expect("a.value present")
        .port_type = weft_core::weft_type::WeftType::Named {
        name: "Feed".into(),
        body: Box::new(weft_core::weft_type::WeftType::parse("Generator[String]").expect("parses")),
    };
    let d = validate(&project, &declaring);
    assert!(
        d.iter().any(|e| {
            e.code.as_deref() == Some("named-type-conflict")
                && e.message.contains("declared as")
        }),
        "expected the registry half of named-type-conflict, got {:?}",
        codes(&d)
    );
}

/// A `Switch`'s cases are checked the way a type is: before anything
/// runs. Each of these is a case that would otherwise be a branch that
/// silently never fires, or one that swallows the branches after it.
#[test]
fn a_switch_holds_its_cases_to_what_they_claim() {
    let switch_over = |cases: &str| {
        let source = format!(
            r#"
words = Text {{ value: "an error happened" }}

route = Switch {{
  value: words.value
  cases: {cases}
}}

out = Debug {{ data: route.taken }}
"#
        );
        let project = parse_enrich(&source);
        let diagnostics = validate(&project, stdlib());
        codes(&diagnostics).iter().map(|c| c.to_string()).collect::<Vec<_>>()
    };

    // A test whose value the matched input could never hold.
    assert!(switch_over(
        r#"[{ "kind": "equals", "value": 42, "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"config-entry-bad-value".to_string()));

    // A comparison against something that is not a number: the branch
    // could never be taken.
    assert!(switch_over(
        r#"[{ "kind": "gte", "value": 3, "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"config-entry-bad-value".to_string()));

    // A regular expression that does not compile.
    assert!(switch_over(
        r#"[{ "kind": "matches", "value": "[unclosed", "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"config-entry-bad-value".to_string()));

    // A case whose kind needs a value and does not carry one.
    assert!(switch_over(
        r#"[{ "kind": "equals", "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"config-entry-missing-value".to_string()));

    // A mistyped key on a case that does not take it.
    let typo = switch_over(
        r#"[{ "kind": "equals", "value": "err", "vlaue": "err", "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#,
    );
    assert!(typo.contains(&"unknown-config-entry-key".to_string()), "{typo:?}");

    // A range needs both ends.
    assert!(switch_over(
        r#"[{ "kind": "between", "min": 1, "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"config-entry-missing-value".to_string()));

    // A catch-all with entries after it: everything below could never be
    // reached.
    assert!(switch_over(
        r#"[{ "kind": "otherwise", "port": "taken" }, { "kind": "equals", "value": "err", "port": "rest" }]"#
    )
    .contains(&"catch-all-not-last".to_string()));

    // Two catch-alls.
    assert!(switch_over(
        r#"[{ "kind": "otherwise", "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"duplicate-catch-all".to_string()));

    // A kind this node does not offer.
    assert!(switch_over(
        r#"[{ "kind": "text_input", "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#
    )
    .contains(&"unknown-config-entry-kind".to_string()));

    // And the shape that is CORRECT stays clean: a test, then a
    // catch-all last.
    let clean = switch_over(
        r#"[{ "kind": "contains", "value": "err", "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#,
    );
    assert!(
        !clean.iter().any(|c| c.starts_with("config-entry") || c.starts_with("catch-all")
            || c.starts_with("unknown-config-entry") || c == "duplicate-catch-all"),
        "a well-formed switch has nothing to say: {clean:?}"
    );

    // A required field set to null is MISSING, not mistyped: the entry
    // needs a value, and the message says so instead of arguing about
    // null's type. Both directions pinned: the missing-value code
    // appears AND the bad-value code is gone, since emitting both was
    // exactly the pre-fix behavior.
    let nulled = switch_over(
        r#"[{ "kind": "equals", "value": null, "port": "taken" }, { "kind": "otherwise", "port": "rest" }]"#,
    );
    assert!(nulled.contains(&"config-entry-missing-value".to_string()), "{nulled:?}");
    assert!(!nulled.contains(&"config-entry-bad-value".to_string()), "{nulled:?}");
}

/// A present `null` on an OPTIONAL spec field counts as absent, the
/// same rule record types apply: the editor clears a box by writing
/// null, and the runtime reads null as "not filled in" (a form field's
/// label falls back to its key). Refusing it made a graph-built form
/// fail activation over a label nobody typed.
#[test]
fn a_null_optional_entry_field_counts_as_absent() {
    let project = parse_enrich(
        r#"
ask = HumanQuery {
  title: "Approve?"
  fields: [
    { "kind": "display", "key": "question", "label": null },
    { "kind": "approve_reject", "key": "send" }
  ]
}
q = Text { value: "ok to send?" }
ask.question = q.value
out = Debug { data: ask.sendApproved }
"#,
    );
    let d = validate(&project, stdlib());
    // A cleared label must trip NO entry diagnostic: `label` is a
    // declared optional field, and null is how the editor clears it.
    let entry_codes: Vec<&str> = codes(&d)
        .into_iter()
        .filter(|c| c.starts_with("config-entry") || c.starts_with("unknown-config-entry"))
        .collect();
    assert!(
        entry_codes.is_empty(),
        "a cleared optional label is absent, not an error: {entry_codes:?}"
    );
}

#[test]
fn a_null_unknown_key_is_still_a_typo() {
    // null-is-absent applies to a DECLARED field's value, never to the
    // key itself: a mistyped key whose value happens to be null must
    // still surface, or the typo silently vanishes.
    let project = parse_enrich(
        r#"
ask = HumanQuery {
  title: "Approve?"
  fields: [
    { "kind": "display", "key": "question", "lbael": null },
    { "kind": "approve_reject", "key": "send" }
  ]
}
q = Text { value: "ok to send?" }
ask.question = q.value
out = Debug { data: ask.sendApproved }
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"unknown-config-entry-key"),
        "a null-valued typo'd key must still be flagged: {d:?}"
    );
}

#[test]
fn an_empty_required_choice_set_is_refused() {
    // "Chose nothing" satisfies no requirement: a select with zero
    // options would ship a human a dropdown with nothing in it.
    let project = parse_enrich(
        r#"
ask = HumanQuery {
  title: "Pick"
  fields: [
    { "kind": "select", "key": "choice", "options": [] }
  ]
}
out = Debug { data: ask.choice }
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        codes(&d).contains(&"config-entry-bad-value"),
        "an empty required choice set must be refused: {d:?}"
    );
}

#[test]
fn an_empty_list_as_a_matched_value_is_legitimate() {
    // Where the list is one VALUE being matched (`equals` against a
    // list-typed input), `[]` routes the empty-list case and must
    // compile clean; only a CHOICE SET reads emptiness as "chose
    // nothing".
    let project = parse_enrich(
        r#"
sw = Switch {
  cases: [
    { "kind": "equals", "port": "empty", "value": [] },
    { "kind": "otherwise", "port": "rest" }
  ]
}
a = Debug { data: sw.empty }
b = Debug { data: sw.rest }
"#,
    );
    let d = validate(&project, stdlib());
    let entry_codes: Vec<&str> = codes(&d)
        .into_iter()
        .filter(|c| c.starts_with("config-entry"))
        .collect();
    assert!(
        entry_codes.is_empty(),
        "`equals: []` on a list input is a legitimate value: {entry_codes:?}"
    );
}

/// The gate rule is about upstream values that may not arrive: a node
/// whose every wired input is optional must say when it runs, and a
/// node built from written constants alone (an inline `LlmParams`) has
/// no upstream and is not asked.
#[test]
fn the_gate_rule_needs_a_wire_to_ask_about() {
    let project = parse_enrich(
        r#"
p = LlmParams { temperature: 0.2 }
t = Text { value: "hi" }
loose = ExecPython(value?: String) -> (out: String) { code: "return {'out': value or ''}" }
loose.value = t.value
out = Debug { data: loose.out }
"#,
    );
    let d = validate(&project, stdlib());
    let asked: Vec<&str> = d
        .iter()
        .filter(|x| x.code.as_deref() == Some("run-undecided"))
        .filter_map(|x| x.message.split('\'').nth(1))
        .collect();
    assert!(asked.contains(&"loose"), "an all-optional wired node is asked: {d:?}");
    assert!(!asked.contains(&"p"), "a constants-only node has no upstream: {d:?}");
}

/// A leaf is how a program ends (the last node sends the message,
/// writes the row), so a node whose outputs nobody reads is not warned
/// about. Telling one that acts from one that only computes needs
/// something the language does not have; see TODO.md, "A node whose
/// outputs nobody reads".
#[test]
fn a_node_whose_outputs_nobody_reads_is_not_warned_about() {
    let project = parse_enrich(
        r#"
t = Text { value: "hi" }
sink = Debug { _label: "sink" }
sink.data = t.value
loose = Cast(value: String) -> (value: String) {}
loose.value = t.value
"#,
    );
    let d = validate(&project, stdlib());
    assert!(d.is_empty(), "a leaf carries no diagnostic of its own: {d:?}");
}

#[test]
fn group_boundary_nodes_are_not_unknown_types() {
    // Group lowering synthesizes Passthrough boundary nodes. They have no
    // catalog entry by design; the lenient parse path must not paint them
    // as unknown node types (the phantom line-0 warnings).
    let (_, d) = weft_compiler::parse_only(
        r#"
g = Group(text: String) -> (out: String) {
  inner = Cast(value: String) -> (value: String) {}
  inner.value = self.text
  self.out = inner.value
}
g.text = "hi"
sink = Debug {}
sink.value = g.out
"#,
        uuid::Uuid::new_v4(),
        CompileFs::none(),
        stdlib(),
        None,
    );
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("unknown-type")),
        "{d:?}"
    );
}

/// An access node's connection is picked on each install, never written
/// in the source: the compiler marks the field picked on the install, so
/// no mode of the compile can say whether one is there (the install says
/// so when a run starts, `weft_core::picks::run_picks`), and a recipe
/// that declares the connection optional makes the field optional.
#[test]
fn an_access_nodes_connection_is_picked_on_the_install() {
    use weft_compiler::validate::{validate_with_mode, ValidationMode};
    let project = parse_enrich("ws = SlackAccess\n");
    let node = &project.nodes.iter().find(|n| n.id == "ws").unwrap();
    assert!(weft_core::picks::is_install_picked(&node.port_literals["account"]));
    let runtime = validate_with_mode(&project, stdlib(), ValidationMode::Runtime);
    assert!(!codes(&runtime).contains(&"rule-runtime"), "{runtime:?}");
    let optional = parse_enrich("p = CustomProvider { baseUrl: \"http://localhost:1\", model: \"m\" }\n");
    let provider = optional.nodes.iter().find(|n| n.id == "p").unwrap();
    let picked: Vec<&str> = weft_core::picks::picked_fields(provider).collect();
    assert_eq!(picked.len(), 1);
    assert!(matches!(
        provider.inputs.iter().find(|i| i.name == picked[0]).unwrap().widget,
        Some(weft_core::node::Widget::Access { optional: true, .. })
    ));
}

/// A connection written in the source is the old way, refused naming the
/// fix and the page that explains it.
#[test]
fn a_connection_written_in_the_source_is_refused() {
    use crate::rig::compile_with_mode;
    use weft_compiler::weft_compiler::IncludeMode;
    let mut project = compile_with_mode(
        "ws = SlackAccess { account: {\"id\":\"g-1\",\"identity\":\"q\"} }\n",
        uuid::Uuid::new_v4(),
        CompileFs::none(),
        IncludeMode::Full,
        COMPONENT,
    )
    .unwrap();
    let e = enrich(&mut project, stdlib()).unwrap_err().to_string();
    assert!(e.contains("old way") && e.contains("weft connect ws"), "{e}");
    assert!(e.contains(weft_core::picks::PICKS_DOC), "{e}");
}

#[test]
fn an_instances_fallback_connection_is_refused() {
    use crate::rig::compile_with_mode;
    use weft_compiler::weft_compiler::IncludeMode;
    let mut project = compile_with_mode(
        "ws = SlackAccess { account: @instance_filled({\"id\":\"g-1\",\"identity\":\"q\"}) }\n",
        uuid::Uuid::new_v4(),
        CompileFs::none(),
        IncludeMode::Full,
        COMPONENT,
    )
    .unwrap();
    let e = enrich(&mut project, stdlib()).unwrap_err().to_string();
    assert!(e.contains("falls back to a connection") && e.contains("`@instance_filled` alone"), "{e}");
}

/// A metadata that still carries its OWN rule on the picker field (a
/// project's copied catalog predating the synthesized rule) checks a
/// instance's connection ONCE: the declared rule stands, the twin is not
/// synthesized.
#[test]
fn declared_picker_rule_suppresses_the_synthesized_twin() {
    let dir = tempfile::tempdir().unwrap();
    let node_dir = dir.path().join("legacy");
    std::fs::create_dir_all(&node_dir).unwrap();
    // The description alone leaves a node out of the catalog (not ready yet).
    std::fs::write(node_dir.join("mod.rs"), "// node impl\n").unwrap();
    std::fs::write(
        node_dir.join("metadata.json"),
        r#"{
  "type": "LegacyAccess",
  "label": "Legacy access",
  "description": "a copied catalog predating the synthesized rule",
  "service": { "service": "legacy",
               "acquisition": { "kind": "static", "ways": [{ "fields": [{ "name": "key" }] }] } },
  "inputs": [
    { "name": "account", "type": "Access[legacy]",
      "widget": { "kind": "access" } }
  ],
  "outputs": [{ "name": "access", "type": "Access[legacy]" }],
  "validate": [
    { "when": { "kind": "not", "of": { "kind": "value", "field": "account", "nonempty": true } },
      "then": { "message": "the old boilerplate wording",
                "level": "runtime", "field": "account" } }
  ]
}"#,
    )
    .unwrap();
    let legacy = FsCatalog::discover(dir.path()).expect("legacy catalog");
    let mut project =
        compile("a = LegacyAccess { account: @instance_filled }\n", uuid::Uuid::new_v4(), CompileFs::none()).expect("compile");
    enrich(&mut project, &legacy).expect("enrich");
    let rules = &project.nodes[0].instance_rules.as_ref().expect("an instance's rules ride along").rules;
    let on_account: Vec<_> = rules.iter().filter(|r| r.then.field.as_deref() == Some("account")).collect();
    assert_eq!(on_account.len(), 1, "exactly one rule: {rules:?}");
    assert!(on_account[0].then.message.contains("old boilerplate"), "the DECLARED rule wins: {}", on_account[0].then.message);
}

/// The mirror of the above, pinning the guard's NARROWNESS: an
/// UNRELATED declared rule on the picker field (any condition other
/// than the synthesized not-nonempty shape) must not swallow the
/// connection requirement, so the synthesized "no connection picked"
/// is still among the rules an instance's connection is held to.
#[test]
fn unrelated_picker_rule_does_not_suppress_the_synthesized_one() {
    let dir = tempfile::tempdir().unwrap();
    let node_dir = dir.path().join("legacy");
    std::fs::create_dir_all(&node_dir).unwrap();
    // The description alone leaves a node out of the catalog (not ready yet).
    std::fs::write(node_dir.join("mod.rs"), "// node impl\n").unwrap();
    std::fs::write(
        node_dir.join("metadata.json"),
        r#"{
  "type": "LegacyAccess",
  "label": "Legacy access",
  "description": "declares its own unrelated runtime rule on the picker field",
  "service": { "service": "legacy",
               "acquisition": { "kind": "static", "ways": [{ "fields": [{ "name": "key" }] }] } },
  "inputs": [
    { "name": "account", "type": "Access[legacy]",
      "widget": { "kind": "access" } }
  ],
  "outputs": [{ "name": "access", "type": "Access[legacy]" }],
  "validate": [
    { "when": { "kind": "value", "field": "account", "nonempty": true },
      "then": { "message": "an unrelated declared rule",
                "level": "runtime", "field": "account" } }
  ]
}"#,
    )
    .unwrap();
    let legacy = FsCatalog::discover(dir.path()).expect("legacy catalog");
    let mut project =
        compile("a = LegacyAccess { account: @instance_filled }\n", uuid::Uuid::new_v4(), CompileFs::none()).expect("compile");
    enrich(&mut project, &legacy).expect("enrich");
    let rules = &project.nodes[0].instance_rules.as_ref().expect("an instance's rules ride along").rules;
    assert!(
        rules.iter().any(|r| r.then.message.contains("has no legacy connection picked")),
        "the synthesized rule is still there: {rules:?}"
    );
}

/// The `declared_type` stamp: enrich marks every port with the type the
/// SOURCE header spells for it (the editor rewrites headers from this),
/// and nothing else. A redeclared catalog port keeps the AUTHORED
/// spelling even though the merge clones the catalog port; catalog-only
/// ports, `_should_flow`, and config-created ports carry none.
#[test]
fn enrich_stamps_declared_types_from_the_header_only() {
    let dir = tempfile::tempdir().unwrap();
    let node_dir = dir.path().join("gadget");
    std::fs::create_dir_all(&node_dir).unwrap();
    // The description alone leaves a node out of the catalog (not ready yet).
    std::fs::write(node_dir.join("mod.rs"), "// node impl\n").unwrap();
    std::fs::write(
        node_dir.join("metadata.json"),
        r#"{
  "type": "Gadget",
  "label": "Gadget",
  "description": "declared-type stamping fixture",
  "inputs": [
    { "name": "data", "type": "T" },
    { "name": "seed", "type": "String", "required": false }
  ],
  "outputs": [{ "name": "out", "type": "String" }, { "name": "gen", "type": "T" }],
  "features": { "canAddInputPorts": true, "canAddOutputPorts": true }
}"#,
    )
    .unwrap();
    let catalog = FsCatalog::discover(dir.path()).expect("fixture catalog");
    let mut project = compile(
        "g = Gadget(data: T, extra: String) -> (haiku: String, gen: T) {\n  made: \"x\"\n}\n",
        uuid::Uuid::new_v4(),
        CompileFs::none(),
    )
    .expect("compile");
    enrich(&mut project, &catalog).expect("enrich");
    let g = project.nodes.iter().find(|n| n.id == "g").expect("node g");
    let input_decl = |name: &str| {
        g.inputs.iter().find(|p| p.name == name).unwrap_or_else(|| panic!("input {name}")).declared_type.clone()
    };
    assert_eq!(input_decl("data"), Some("T".into()), "redeclared catalog port keeps the authored spelling");
    assert_eq!(input_decl("extra"), Some("String".into()), "custom header port is stamped");
    assert_eq!(input_decl("seed"), None, "untouched catalog port carries no stamp");
    assert_eq!(input_decl("_should_flow"), None, "enrich's own synthesis carries none");
    assert_eq!(input_decl("made"), None, "a config-created port carries none");
    let haiku = g.outputs.iter().find(|p| p.name == "haiku").expect("output haiku");
    assert_eq!(haiku.declared_type, Some("String".into()), "custom output is stamped");
    let out = g.outputs.iter().find(|p| p.name == "out").expect("output out");
    assert_eq!(out.declared_type, None, "catalog output carries none");
    let gen = g.outputs.iter().find(|p| p.name == "gen").expect("output gen");
    assert_eq!(
        gen.declared_type,
        Some("T".into()),
        "redeclared catalog OUTPUT keeps the authored spelling through the merge"
    );
}

/// Narrowing a typevar port in the header narrows it on every port of
/// that node that shares the var. `Wait(value: String)` pins the `T`
/// the pass-through carries in AND out; before this, only the input
/// narrowed and the output stayed `T`, so the program that had just
/// named its type failed with `unresolved-typevar`.
#[test]
fn declaring_a_typevar_port_narrows_the_whole_node() {
    let dir = tempfile::tempdir().unwrap();
    let node_dir = dir.path().join("hold");
    std::fs::create_dir_all(&node_dir).unwrap();
    // The description alone leaves a node out of the catalog (not ready yet).
    std::fs::write(node_dir.join("mod.rs"), "// node impl\n").unwrap();
    std::fs::write(
        node_dir.join("metadata.json"),
        r#"{
  "type": "Hold",
  "label": "Hold",
  "description": "pass-through fixture",
  "inputs": [{ "name": "value", "type": "T", "required": false }],
  "outputs": [{ "name": "value", "type": "T" }, { "name": "many", "type": "List[T]" }]
}"#,
    )
    .unwrap();
    let catalog = FsCatalog::discover(dir.path()).expect("fixture catalog");
    let mut project =
        compile("h = Hold(value: String)\n", uuid::Uuid::new_v4(), CompileFs::none())
            .expect("compile");
    enrich(&mut project, &catalog).expect("enrich");
    let h = project.nodes.iter().find(|n| n.id == "h").expect("node h");
    let out = h.outputs.iter().find(|p| p.name == "value").expect("output value");
    assert_eq!(out.port_type.wire_string(), "String", "the pass-through output narrowed too");
    let many = h.outputs.iter().find(|p| p.name == "many").expect("output many");
    assert_eq!(many.port_type.wire_string(), "List[String]", "a nested occurrence narrows as well");
}

/// Two ports that pin the same type variable to different types is a
/// contradiction: the node would get a contract it never had, so
/// enrich refuses it naming both types.
#[test]
fn two_declarations_of_one_typevar_must_agree() {
    let dir = tempfile::tempdir().unwrap();
    let node_dir = dir.path().join("pick");
    std::fs::create_dir_all(&node_dir).unwrap();
    // The description alone leaves a node out of the catalog (not ready yet).
    std::fs::write(node_dir.join("mod.rs"), "// node impl\n").unwrap();
    std::fs::write(
        node_dir.join("metadata.json"),
        r#"{
  "type": "Pick",
  "label": "Pick",
  "description": "two ports of one var",
  "inputs": [
    { "name": "a", "type": "T", "required": false },
    { "name": "b", "type": "T", "required": false }
  ],
  "outputs": [{ "name": "out", "type": "T" }]
}"#,
    )
    .unwrap();
    let catalog = FsCatalog::discover(dir.path()).expect("fixture catalog");
    let mut project =
        compile("p = Pick(a: String, b: Number)\n", uuid::Uuid::new_v4(), CompileFs::none())
            .expect("compile");
    let err = enrich(&mut project, &catalog).expect_err("a contradiction is refused");
    let text = format!("{err:?}");
    assert!(text.contains("String") && text.contains("Number"), "{text}");

    // Agreeing declarations are fine, and narrow the whole node.
    let mut project =
        compile("p = Pick(a: String, b: String)\n", uuid::Uuid::new_v4(), CompileFs::none())
            .expect("compile");
    enrich(&mut project, &catalog).expect("agreeing declarations enrich");
    let p = project.nodes.iter().find(|n| n.id == "p").expect("node p");
    assert_eq!(
        p.outputs.iter().find(|o| o.name == "out").unwrap().port_type.wire_string(),
        "String"
    );
}

/// `declared_type` is the VERBATIM header annotation, never a re-print of
/// the parsed type. A re-print would expand a registry alias and, worse,
/// turn an unparseable annotation into the port's own type variable,
/// which the editor's next ports gesture would write back over the
/// author's text (destroying both the typo and the squiggle naming it).
#[test]
fn declared_type_is_the_verbatim_header_spelling() {
    use weft_compiler::weft_compiler::{compile_lenient, IncludeMode};
    let (project, _) = compile_lenient(
        "n = Debug(data?: Strng)\n",
        uuid::Uuid::new_v4(),
        CompileFs::none(),
        IncludeMode::Full,
        None,
    );
    let n = project.nodes.iter().find(|n| n.id == "n").expect("node n");
    let data = n.inputs.iter().find(|p| p.name == "data").expect("input data");
    assert_eq!(data.declared_type, Some("Strng".into()), "the typo round-trips as typed");
    assert_eq!(data.port_type, weft_core::weft_type::WeftType::port_var(weft_core::weft_type::PortSide::Input, "data"), "the parsed type is the port's own variable");
}

/// An `@include` line declares no ports: the interface node's ports come
/// from the INCLUDED file's group header, so they must carry no declared
/// spelling (a stamp would make the editor write a signature onto a decl
/// that has no signature slot).
#[test]
fn include_interface_ports_carry_no_declared_type() {
    use weft_compiler::weft_compiler::{compile_lenient, IncludeMode};
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("sub.weft"),
        "Group(inp: String) -> (outp: String) {\n  t = Text { value: \"x\" }\n  self.outp = self.inp\n}\n",
    )
    .unwrap();
    let (project, _) = compile_lenient(
        "c = @include(\"sub.weft\")\n",
        uuid::Uuid::new_v4(),
        CompileFs::disk(dir.path()),
        IncludeMode::Interface,
        None,
    );
    let c = project.nodes.iter().find(|n| n.id == "c").expect("include node c");
    assert!(
        c.inputs.iter().all(|p| p.declared_type.is_none()),
        "include inputs unstamped: {:?}", c.inputs
    );
    assert!(c.outputs.iter().all(|p| p.declared_type.is_none()), "include outputs unstamped: {:?}", c.outputs);
}

/// A finding inside an `@include`d file carries that file's path on the
/// diagnostic, so every consumer can point at the right buffer.
#[test]
fn diagnostics_carry_the_included_file() {
    use weft_compiler::validate::{validate_with_mode, ValidationMode};
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("sub.weft"),
        "Group() -> (out: Number) {\n  r = Range { from: \"x\" }\n  self.out = r.value\n}\n",
    )
    .unwrap();
    let mut project = compile(
        "c = @include(\"sub.weft\")\nout = Debug\nout.data = c.out\n",
        uuid::Uuid::new_v4(),
        CompileFs::disk(dir.path()),
    )
    .expect("compile");
    enrich(&mut project, stdlib()).expect("enrich");
    let diags = validate_with_mode(&project, stdlib(), ValidationMode::Runtime);
    let hit = diags
        .iter()
        .find(|d| d.code.as_deref() == Some("config-type-mismatch"))
        .expect("the included node's mistake is reported");
    assert!(
        hit.file.as_deref().unwrap_or_default().ends_with("sub.weft"),
        "the finding names the included file: {:?}",
        hit.file
    );
}

/// `@require_one_of` on a catalog-typed node survives enrich (the
/// catalog's features once replaced it wholesale, so it guarded
/// nothing), a name that is not a port is refused naming the inputs,
/// and a satisfied group counts as deciding when the node runs.
#[test]
fn require_one_of_survives_the_catalog_merge_and_checks_its_names() {
    let project = parse_enrich(
        r#"
seed = Text { value: "x" }
act = ExecPython(a?: String, b?: String, @require_one_of(a, b)) -> (out: String) {
    code: "return {'out': a or b}"
    a: seed.value
}
"#,
    );
    let act = project.nodes.iter().find(|n| n.id == "act").expect("act");
    assert_eq!(act.features.one_of_required, vec![vec!["a".to_string(), "b".to_string()]]);
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"run-undecided"), "the group counts as a requirement: {d:?}");
    assert!(!codes(&d).contains(&"require-one-of-unmet"), "a is wired: {d:?}");

    // A name that is not a port on a node whose ports are the
    // catalog's is a typo, and the directive guarded nothing.
    let project = parse_enrich(
        r#"
seed = Text { value: "x" }
look = Debug(@require_one_of(data, bogus))
look.data = seed.value
"#,
    );
    let d = validate(&project, stdlib());
    let unknown = d
        .iter()
        .find(|e| e.code.as_deref() == Some("require-one-of-unknown-port"))
        .expect("an unknown name in the directive is refused");
    assert!(unknown.message.contains("'bogus'") && unknown.message.contains("Inputs: ["), "{}", unknown.message);

    // Where the author can add input ports, a name is a port once the
    // header declares it, a wire lands on it, or a config key names it;
    // a name that is none of those does not exist, whatever the node
    // type, and is refused the same way.
    let project = parse_enrich(
        r#"
seed = Text { value: "x" }
act = ExecPython(@require_one_of(a, b)) -> (out: String) {
    code: "return {'out': a}"
    a: seed.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let unknown = d
        .iter()
        .find(|e| e.code.as_deref() == Some("require-one-of-unknown-port"))
        .expect("`b` is no port of this instance");
    assert!(unknown.message.contains("'b'"), "{}", unknown.message);

    let project = parse_enrich(
        r#"
seed = Text { value: "x" }
act = ExecPython(b?: String, @require_one_of(a, b)) -> (out: String) {
    code: "return {'out': a}"
    a: seed.value
}
"#,
    );
    let d = validate(&project, stdlib());
    assert!(
        !codes(&d).contains(&"require-one-of-unknown-port"),
        "declared in the header, `b` exists even unwired: {d:?}"
    );
}

/// One unknown node type must not switch type inference off for the
/// whole file: the generic nodes elsewhere still resolve, so the
/// only diagnostics are the unknown type's own.
#[test]
fn an_unknown_node_type_does_not_unresolve_every_typevar() {
    let (project, _) = parse_enrich_lenient(
        r#"
seed = Text { value: "yes" }
route = Switch {
    value: seed.value
    cases: [
        { "kind": "equals", "value": "yes", "port": "go" },
        { "kind": "otherwise", "port": "stop" }
    ]
}
show = Debug { data: route.go }
ghost = NoSuchNodeType { x: seed.value }
"#,
    );
    let d = validate(&project, stdlib());
    let typevars: Vec<&Diagnostic> = d
        .iter()
        .filter(|e| e.code.as_deref() == Some("unresolved-typevar"))
        .collect();
    assert!(typevars.is_empty(), "the Switch and Debug resolved against the Text: {typevars:?}");
}

/// `self.<port>` inside a loop nested in a group, where the port is the
/// GROUP's input: the rule holds (`self` is the loop's own boundary)
/// and the message says so, naming the fix, instead of reading like
/// the port does not exist.
#[test]
fn a_loop_reading_the_enclosing_groups_self_is_told_to_thread_it_in() {
    let (project, _) = parse_enrich_lenient(
        r#"
outer = Group(db: String, items: List[String]) -> (done: List[String | Null]) {
    run = Loop(items: List[String]) -> (results: List[String | Null]) {
        over: ["items"]
        py = ExecPython(row: String, db: String) -> (out: String) {
            code: "return {'out': row + db}"
            row: self.items
            db: self.db
        }
        self.results = py.out
    }
    run.items = self.items
    self.done = run.results
}
"#,
    );
    let d = validate(&project, stdlib());
    let hint = d
        .iter()
        .find(|e| e.code.as_deref() == Some("unknown-source-port"))
        .expect("the missing port is reported");
    assert!(hint.message.contains("inside the loop 'outer.run'"), "{}", hint.message);
    assert!(hint.message.contains("enclosing group 'outer'"), "{}", hint.message);
    assert!(hint.message.contains("run.db = self.db"), "{}", hint.message);
}

/// The same for a group nested in a group: `self.db` inside `inner` is
/// `inner`'s own input, which it lacks, and the message names the
/// enclosing group that has it and how to thread it in. Nothing reaches
/// that port, so the wire from it exists only for the mistake to be
/// reported on its own line, once.
#[test]
fn a_group_reading_the_enclosing_groups_self_is_told_to_thread_it_in() {
    let (project, _) = parse_enrich_lenient(
        r#"
outer = Group(db: String) -> (done: String) {
    inner = Group() -> (out: String) {
        py = ExecPython(db: String) -> (out: String) {
            code: "return {'out': db}"
            db: self.db
        }
        self.out = py.out
    }
    self.done = inner.out
}
"#,
    );
    let d = validate(&project, stdlib());
    let hints: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("unknown-source-port")).collect();
    assert_eq!(hints.len(), 1, "{d:?}");
    assert!(hints[0].message.contains("inside the group 'outer.inner'"), "{}", hints[0].message);
    assert!(hints[0].message.contains("enclosing group 'outer'"), "{}", hints[0].message);
    assert!(hints[0].message.contains("inner.db = self.db"), "{}", hints[0].message);
    assert_eq!(hints[0].line, 6, "on the line that reads it: {:?}", hints[0]);
}

/// A line starting at a group port the group does not declare is reported
/// on that line, from outside (`g.yy`) and from inside (`self.xx`) alike,
/// though no wire could start there.
#[test]
fn a_line_from_a_missing_group_port_is_reported() {
    let (project, _) = parse_enrich_lenient(
        r#"
g = Group(x: String) -> (y: String) {
    t = Text { value: self.x }
    self.y = t.value
}
g.x = "seed"
b = Debug
b.data = g.yy
"#,
    );
    let d = validate(&project, stdlib());
    let unknown: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("unknown-source-port")).collect();
    assert_eq!(unknown.len(), 1, "{d:?}");
    assert!(unknown[0].message.contains("group 'g' has no output 'yy'. Did you mean 'y'?"), "{}", unknown[0].message);
    assert_eq!(unknown[0].line, 8, "{:?}", unknown[0]);

    let (project, _) = parse_enrich_lenient(
        r#"
g = Group(x: String) -> (y: String) {
    self.y = self.xx
}
g.x = "seed"
b = Debug
b.data = g.y
"#,
    );
    let d = validate(&project, stdlib());
    let unknown: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("unknown-source-port")).collect();
    assert_eq!(unknown.len(), 1, "{d:?}");
    assert!(unknown[0].message.contains("group 'g' has no input 'xx'. Did you mean 'x'?"), "{}", unknown[0].message);
    assert_eq!(unknown[0].line, 3, "{:?}", unknown[0]);
}

/// Group ports joined into a loop with no node on it would pass a value
/// round for ever: refused once, however many lines make the loop.
#[test]
fn a_loop_of_group_ports_alone_is_refused_once() {
    let (_, errors) = parse_enrich_lenient(
        r#"
g = Group(x: String) -> (y: String) {
    self.y = self.x
}
g.x = g.y
"#,
    );
    let loops: Vec<_> = errors.iter().filter(|e| e.message.contains("come back to it without passing any node")).collect();
    assert_eq!(loops.len(), 1, "{errors:?}");
}

/// A wrong type on the line into a group's port is reported once, on that
/// line: the stretch past the port fits, and the wire is not checked end
/// to end on top.
#[test]
fn a_mismatch_into_a_group_port_is_reported_once_on_its_line() {
    let project = parse_enrich(
        r#"
a = Text { value: "x" }
g = Group(x: Number) -> (out: Number) {
    m = ExecPython(n: Number) -> (r: Number) { code: "return {'r': n}" }
    m.n = self.x
    self.out = m.r
}
g.x = a.value
sink = Debug
sink.data = g.out
"#,
    );
    let d = validate(&project, stdlib());
    let mismatches: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("type-mismatch")).collect();
    assert_eq!(mismatches.len(), 1, "{d:?}");
    assert_eq!(mismatches[0].line, 8, "on `g.x = a.value`: {:?}", mismatches[0]);
}

/// Two lines into one port: the one written first is the driver the second
/// is told about, whatever the order the wires are kept in.
#[test]
fn a_second_driver_names_the_first_written() {
    let project = parse_enrich(
        r#"
a = Text { value: "x" }
b = Text { value: "y" }
out = Debug
out.data = b.value
out.data = a.value
"#,
    );
    let d = validate(&project, stdlib());
    let dup: Vec<_> = d.iter().filter(|e| e.code.as_deref() == Some("duplicate-input-port")).collect();
    assert_eq!(dup.len(), 1, "{d:?}");
    assert_eq!(dup[0].line, 6, "{:?}", dup[0]);
    assert!(dup[0].message.contains("already has a driver at line 5"), "{}", dup[0].message);
}

/// A container's boundaries hold their ports optional by construction
/// (a closed group input reaches the inside as a closure; a loop's
/// gathers are optional), so the "no required input" warning never
/// lands on either side. The OUT side's own warning, nobody consuming
/// the loop's results, names the loop at its header (the boundary id
/// `my__out` appears nowhere in the source, and line 0 is nowhere to
/// point).
#[test]
fn boundary_warnings_name_the_group_at_its_header() {
    let project = parse_enrich(
        r#"
seed = ExecPython() -> (items: List[String]) { code: "return {'items': ['a']}" }
my = Loop(items?: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
my.items = seed.items
out = Debug { data: my.results }
"#,
    );
    let d = validate(&project, stdlib());
    let on_boundaries: Vec<&Diagnostic> = d
        .iter()
        .filter(|e| e.message.contains("__out") || e.message.contains("__in"))
        .collect();
    assert!(on_boundaries.is_empty(), "no diagnostic names a boundary node: {on_boundaries:?}");
    assert!(
        !d.iter().any(|e| e.code.as_deref() == Some("run-undecided")),
        "a container's optional boundary is not a node with no required input: {d:?}"
    );

    let unread = parse_enrich(
        r#"
seed = ExecPython() -> (items: List[String]) { code: "return {'items': ['a']}" }
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
my.items = seed.items
out = Debug { data: seed.items }
"#,
    );
    let d = validate(&unread, stdlib());
    assert!(
        !d.iter().any(|e| e.message.contains("__out") || e.message.contains("__in")),
        "no diagnostic names a boundary node: {d:?}"
    );

    // A mistyped group port names the group, not the boundary the
    // edge was rewritten onto.
    let typo = parse_enrich(
        r#"
seed = ExecPython() -> (items: List[String]) { code: "return {'items': ['a']}" }
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
my.itmes = seed.items
out = Debug { data: my.results }
"#,
    );
    let d = validate(&typo, stdlib());
    assert!(
        d.iter().any(|e| e.code.as_deref() == Some("unknown-target-port") && e.message.contains("loop 'my' has no input 'itmes'")),
        "the typo is refused under the loop's name: {d:?}"
    );
    assert!(
        !d.iter().any(|e| e.message.contains("__out") || e.message.contains("__in")),
        "no diagnostic names a boundary node (the unmet required input included): {d:?}"
    );

    // Two drivers on a group port, and a wrong type into one: named
    // after the group as well.
    let driven_twice = parse_enrich(
        r#"
seed = ExecPython() -> (items: List[String], n: Number) { code: "return {'items': ['a'], 'n': 1}" }
my = Loop(items: List[String]) -> (results: List[String | Null]) {
    over: ["items"]
    p = Text {}
    p.value = self.items
    self.results = p.value
}
my.items = seed.items
my.items = seed.n
out = Debug { data: my.results }
"#,
    );
    let d = validate(&driven_twice, stdlib());
    assert!(
        d.iter().any(|e| e.code.as_deref() == Some("duplicate-input-port") && e.message.contains("'my.items'")),
        "{d:?}"
    );
    assert!(
        !d.iter().any(|e| e.message.contains("__out") || e.message.contains("__in")),
        "no diagnostic names a boundary node: {d:?}"
    );

    // A component file's root boundaries are its interface: nothing
    // inside consumes its outputs by construction, and that warns on
    // nobody.
    let component = parse_enrich(
        r#"
Group(raw: String) -> (cleaned: String) {
    s = Text { value: "x" }
    self.cleaned = s.value
}
"#,
    );
    let d = validate(&component, stdlib());
    assert!(
        !d.iter().any(|e| e.code.as_deref() == Some("run-undecided")),
        "a component's input is the includer's to connect: {d:?}"
    );
}



// ─── Reading a key off a wire ───────────────────────────────────────────────

/// The type a dereferencing wire carries is the last key's type: a
/// String key into a Number port is a plain type mismatch naming the
/// path, and a Number key into a Number port is clean.
#[test]
fn a_path_is_type_checked_at_the_key_it_reads() {
    let clean = parse_enrich(r#"
s = ExecPython() -> (out: { profile: { wpm: Number, name?: String } }) { code: "x" }
t = ExecPython(n: Number) -> (r: Number) { code: "x" }
t.n = s.out.profile.wpm
"#);
    let d = validate(&clean, stdlib());
    assert!(!codes(&d).contains(&"type-mismatch") && !codes(&d).contains(&"deref-path"), "{d:?}");

    let wrong = parse_enrich(r#"
s = ExecPython() -> (out: { profile: { wpm: Number, name?: String } }) { code: "x" }
t = ExecPython(n: Number) -> (r: Number) { code: "x" }
t.n = s.out.profile.name
"#);
    let d = validate(&wrong, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("type-mismatch")).expect("type-mismatch");
    assert!(m.message.contains("'s.out.profile.name: String'"), "{}", m.message);
}

/// A path that does not fit the type is its own error: a key that is
/// not there names what is, and a type with no keys at all (JsonDict, a
/// scalar) says to declare the shape or Cast first.
#[test]
fn a_path_that_does_not_fit_the_source_type_is_refused() {
    let missing = parse_enrich(r#"
s = ExecPython() -> (out: { profile: { wpm: Number } }) { code: "x" }
t = ExecPython(n: Number) -> (r: Number) { code: "x" }
t.n = s.out.profile.speed
"#);
    let d = validate(&missing, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("deref-path")).expect("deref-path");
    assert!(m.message.contains("cannot read 's.out.profile.speed'") && m.message.contains("Available: wpm"), "{}", m.message);

    let dict = parse_enrich(r#"
s = ExecPython() -> (out: JsonDict) { code: "x" }
t = ExecPython(n: Number) -> (r: Number) { code: "x" }
t.n = s.out.wpm
"#);
    let d = validate(&dict, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("deref-path")).expect("deref-path");
    assert!(m.message.contains("declare the type on the source port or Cast first"), "{}", m.message);
    assert!(!codes(&d).contains(&"type-mismatch"), "one error for one wire: {d:?}");
}

/// A port created by a dereferencing wire takes the type of the key it
/// reads, the way a plain wire gives a created port its source's type.
#[test]
fn a_created_port_takes_the_type_of_the_key_it_reads() {
    let project = parse_enrich(r#"
s = ExecPython() -> (out: { profile: { wpm: Number } }) { code: "x" }
t = ExecPython -> (r: Number) {
  code: "x"
  speed: s.out.profile.wpm
}
"#);
    let t = project.nodes.iter().find(|n| n.id == "t").unwrap();
    let speed = t.inputs.iter().find(|p| p.name == "speed").expect("created port");
    assert_eq!(speed.port_type, weft_core::weft_type::WeftType::parse("Number").unwrap());
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"unresolved-typevar"), "{d:?}");
}

/// Sixteen wired-together nodes at the top level warn once, anchored on
/// the first of them (the level has no header of its own); the same
/// work as three groups of six warns nothing, because the warning is
/// about what one LEVEL holds, not node count.
#[test]
fn a_level_past_fifteen_warns_and_a_grouped_one_does_not() {
    let d = validate(&parse_enrich(&chain("t", 16, None)), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "one warning for the one crowded level: {d:?}");
    assert!(
        warned[0].message.contains("one connected part of the top level holds 16 items"),
        "{}",
        warned[0].message
    );
    assert_eq!(warned[0].line, 2, "anchored on the branch's first item: {warned:?}");

    let mut grouped = String::from("\n");
    for g in 0..3 {
        grouped.push_str(&format!("g{g} = Group -> (out: String) {{\n  # stage {g}\n"));
        for i in 0..6 {
            grouped.push_str(&format!("  d{i} = Debug {{ data: \"{g}-{i}\" }}\n"));
        }
        grouped.push_str("  last = Text { value: \"end\" }\n  self.out = last.value\n}\n");
    }
    let d2 = validate(&parse_enrich(&grouped), stdlib());
    assert!(
        !codes(&d2).contains(&"level-too-large"),
        "three groups of six is the shape the rule asks for: {d2:?}"
    );
}

/// The top level is measured per branch: sixteen nodes as two chains
/// of eight that never touch are two levels of eight to the reader,
/// and warn nothing.
#[test]
fn two_unconnected_branches_answer_for_their_own_width() {
    let src = format!("{}{}", chain("a", 8, None), chain("b", 8, None).trim_start_matches('\n'));
    let d = validate(&parse_enrich(&src), stdlib());
    assert!(!codes(&d).contains(&"level-too-large"), "{d:?}");
}

/// A database both chains read links them: the top level splits only
/// where no wire links anything, so eight and seven plus the database
/// is one part of sixteen and warns, anchored on the first item written.
#[test]
fn an_infra_node_links_the_chains_that_read_it() {
    let src = format!(
        "\ndb = Debug {{ data: \"shared\" }}\n{}{}",
        chain("a", 8, Some("db.data")).trim_start_matches('\n'),
        chain("b", 7, Some("db.data")).trim_start_matches('\n')
    );
    let mut project = parse_enrich(&src);
    mark_infra(&mut project, "db");
    let d = validate(&project, stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(warned[0].message.contains("one connected part of the top level holds 16 items"), "{}", warned[0].message);
    assert_eq!(warned[0].line, 2, "anchored on the first item written: {warned:?}");
}

/// Two chains of fifteen reading one database are one part of thirty
/// one, and warn once.
#[test]
fn chains_sharing_an_infra_node_warn_once_as_one_part() {
    let src = format!(
        "\ndb = Debug {{ data: \"shared\" }}\n{}{}",
        chain("a", 15, Some("db.data")).trim_start_matches('\n'),
        chain("b", 15, Some("db.data")).trim_start_matches('\n')
    );
    let mut project = parse_enrich(&src);
    mark_infra(&mut project, "db");
    assert_eq!(level_warnings(&validate(&project, stdlib())).len(), 1);
}

/// The flattened node list puts a scope's plain nodes before its
/// groups, and the warning still lands where the author's eye starts:
/// a branch that begins with a group anchors on the group's line.
#[test]
fn a_branch_starting_with_a_group_anchors_on_the_group() {
    let mut src = String::from(
        "\nfirst = Group(x: String) -> (out: String) {\n  q = Text { value: self.x }\n  self.out = q.value\n}\nfirst.x = \"seed\"\n",
    );
    src.push_str(chain("t", 16, Some("first.out")).trim_start_matches('\n'));
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "17 connected items: {d:?}");
    assert!(warned[0].message.contains("holds 17 items"), "{}", warned[0].message);
    assert_eq!(warned[0].line, 2, "anchored on the group, the branch's first item: {warned:?}");
}

/// A node lowered from an inline expression has no header line of its
/// own and must not sort ahead of the nodes the author wrote: the
/// branch still anchors on its first written node, never on line 0.
#[test]
fn an_inline_expression_node_never_anchors_the_warning() {
    let mut src = chain("t", 15, None);
    src.push_str("last = Debug { data: Text { value: t14.data }.value }\n");
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(warned[0].message.contains("holds 17 items"), "{}", warned[0].message);
    assert_eq!(warned[0].line, 2, "anchored on the first written node: {warned:?}");
}

/// A file with an anonymous group beside loose nodes is a program, and
/// the anonymous group is one more item of its top level: sixteen
/// chained loose nodes plus the group they feed warn once, with 17.
#[test]
fn an_anonymous_group_beside_loose_nodes_is_an_ordinary_item() {
    let mut src = chain("z", 16, None);
    src.push_str("Group(raw: String) -> (out: String) {\n  q = Text { value: self.raw }\n  self.out = q.value\n}\n");
    let mut project = parse_enrich(&src);
    // Wire the last loose node into the anonymous group by its id.
    let root = project
        .groups
        .iter()
        .find(|g| g.anonymous)
        .map(|g| g.id.clone())
        .expect("the anonymous group");
    // The wire the group's unfed `raw` sent from its own port now comes
    // from the loose node.
    let into = project.edges.iter_mut().find(|edge| edge.source == root).expect("the group's own input reaches q");
    into.source = "z15".into();
    into.source_handle = Some("data".into());
    let d = validate(&project, stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(warned[0].message.contains("holds 17 items"), "{}", warned[0].message);
    assert_eq!(warned[0].line, 2, "{warned:?}");
}

/// An infra node inside a group ends nothing: the group is an item, and
/// two chains that both reach a database through it are one branch.
#[test]
fn an_infra_node_inside_a_group_does_not_end_the_walk() {
    let src = format!(
        "\nwrap = Group -> (out: String) {{\n  db = Debug {{ data: \"shared\" }}\n  self.out = db.data\n}}\n{}{}",
        chain("a", 8, Some("wrap.out")).trim_start_matches('\n'),
        chain("b", 8, Some("wrap.out")).trim_start_matches('\n')
    );
    let mut project = parse_enrich(&src);
    mark_infra(&mut project, "wrap.db");
    let d = validate(&project, stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "one branch of 17 through the group: {d:?}");
    assert!(warned[0].message.contains("holds 17 items"), "{}", warned[0].message);
}

/// A wire reaching INTO a group from the outside (a member reading an
/// outer node directly rather than through `self`) joins the group to
/// that node's branch: 15 chained nodes plus the group whose inside
/// reads the last of them is one branch of 16.
#[test]
fn a_wire_into_a_group_joins_the_group_to_the_branch() {
    let mut src = chain("t", 15, None);
    src.push_str(
        "one = Group -> (out: String) {\n  inner = Text { value: t14.data }\n  self.out = inner.value\n}\n",
    );
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "16 connected items at the top level: {d:?}");
    assert!(
        warned[0].message.contains("one connected part of the top level holds 16 items"),
        "{}",
        warned[0].message
    );
}

/// A wire through an include site links the site to both of its ends:
/// eight nodes into the site and eight out of it are one part of
/// seventeen, though the wires run to the body's member and no node of
/// this level touches the site.
#[test]
fn a_wire_through_an_include_site_joins_the_branch() {
    let main = format!(
        "{}alias = @include(\"sub.weft\")\nalias.x = a7.data\n{}",
        chain("a", 8, None),
        chain("b", 8, Some("alias.y")).trim_start_matches('\n')
    );
    let project = compile_with_files(
        &main,
        &[("sub.weft", "Group(x: String) -> (y: String) {\n  t = Text { value: self.x }\n  self.y = t.value\n}\n")],
    );
    let d = validate(&project, stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(warned[0].message.contains("one connected part of the top level holds 17 items"), "{}", warned[0].message);
}

/// A component file's members live under its root group, and that IS
/// the file's top level: measured per branch and anchored on the
/// branch's first node, the same as a program file. Sixteen chained
/// members warn; two chains of eight fed from the file's own input do
/// not, because the interface joins nothing.
#[test]
fn a_component_files_top_level_is_measured_per_branch() {
    let crowded = format!(
        "\nGroup(raw: String) -> (out: String) {{\n{}  self.out = t15.data\n}}\n",
        chain("t", 16, Some("self.raw")).trim_start_matches('\n')
    );
    let d = validate(&parse_enrich(&crowded), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(
        warned[0].message.contains("one connected part of the top level holds 16 items"),
        "{}",
        warned[0].message
    );
    assert_eq!(warned[0].line, 3, "anchored on the branch's first member: {warned:?}");

    let split = format!(
        "\nGroup(raw: String) -> (out: String) {{\n{}{}  self.out = b7.data\n}}\n",
        chain("a", 8, Some("self.raw")).trim_start_matches('\n'),
        chain("b", 8, Some("self.raw")).trim_start_matches('\n')
    );
    let d = validate(&parse_enrich(&split), stdlib());
    assert!(!codes(&d).contains(&"level-too-large"), "two branches of eight: {d:?}");
}

/// A group takes ONE seat at its parent's table: its In and Out
/// boundary halves dedupe, so 15 wired nodes plus the group they feed
/// is 16 items and warns, while the group's own inside (one node)
/// stays quiet.
#[test]
fn a_group_counts_as_one_item_and_its_two_halves_dedupe() {
    let mut src = chain("t", 15, None);
    src.push_str(
        "one = Group(x: String) -> (out: String) {\n  inner = Text { value: self.x }\n  self.out = inner.value\n}\none.x = t14.data\n",
    );
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "16 items at the top level: {d:?}");
    assert!(
        warned[0].message.contains("one connected part of the top level holds 16 items"),
        "{}",
        warned[0].message
    );
}

/// The rule reaches the inside of every group, and the warning names
/// which inside it is and lands on that group's own header line, not
/// on the file: 16 direct members of `big`. The inside is measured
/// whole: these members are not wired to each other and still count
/// together, because a group is one job by construction.
#[test]
fn a_group_inside_past_fifteen_warns_naming_the_group() {
    let mut src = String::from("big = Group(x: String) -> (out: String) {\n");
    for i in 0..15 {
        src.push_str(&format!("  d{i} = Debug {{ data: \"{i}\" }}\n"));
    }
    src.push_str("  last = Text { value: self.x }\n  self.out = last.value\n}\nbig.x = \"seed\"\n");
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(
        warned[0].message.contains("the inside of 'big' holds 16 items"),
        "{}",
        warned[0].message
    );
    assert_eq!(warned[0].line, 1, "anchored on the group's own header line: {warned:?}");
}

/// A level made only of groups still counts its items: 16 groups
/// chained on the top level with no plain node among them warn,
/// anchored on the first group's line (the branch's first item).
#[test]
fn a_top_level_of_only_groups_warns_too() {
    let mut src = String::from("\n");
    for g in 0..16 {
        src.push_str(&format!(
            "g{g} = Group(x: String) -> (out: String) {{\n  inner = Text {{ value: self.x }}\n  self.out = inner.value\n}}\n"
        ));
        let feed = if g == 0 { "\"seed\"".to_string() } else { format!("g{}.out", g - 1) };
        src.push_str(&format!("g{g}.x = {feed}\n"));
    }
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "each group holds one node; only the top level is crowded: {d:?}");
    assert!(
        warned[0].message.contains("one connected part of the top level holds 16 items"),
        "{}",
        warned[0].message
    );
    assert_eq!(warned[0].line, 2, "anchored on the branch's first item: {warned:?}");
}

/// Every level answers for itself, each on its own line: one file with
/// a crowded top level AND a crowded group inside gets two warnings at
/// two different lines, not one warning painted over the file.
#[test]
fn crowded_levels_warn_each_on_its_own_line() {
    let mut lines: Vec<String> = vec![String::new()];
    for i in 0..15 {
        let feed = if i == 0 { "\"0\"".to_string() } else { format!("a{}.data", i - 1) };
        lines.push(format!("a{i} = Debug {{ data: {feed} }}"));
    }
    let wrap_line = lines.len() + 1;
    lines.push("wrap = Group(x: String) -> (out: String) {".to_string());
    for i in 0..15 {
        lines.push(format!("  d{i} = Debug {{ data: \"w{i}\" }}"));
    }
    lines.push("  last = Text { value: self.x }".to_string());
    lines.push("  self.out = last.value".to_string());
    lines.push("}".to_string());
    lines.push("wrap.x = a14.data".to_string());
    let src = lines.join("\n");

    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 2, "two crowded levels, two warnings: {d:?}");
    let top = warned
        .iter()
        .find(|x| x.message.contains("the top level"))
        .expect("the top level (15 nodes + the group) holds 16");
    let inside = warned
        .iter()
        .find(|x| x.message.contains("the inside of 'wrap'"))
        .expect("the inside of wrap holds 16");
    assert_eq!(top.line, 2, "the top level's first item: {top:?}");
    assert_eq!(inside.line, wrap_line, "the group's own header line: {inside:?}");
}

/// A loop body is a level like any other: 16 direct members of a loop
/// warn, naming the loop's inside and landing on its header line.
#[test]
fn a_loop_body_past_fifteen_warns_naming_the_loop() {
    let mut src = String::from(
        "l = Loop(items: List[String]) -> (results: List[String | Null]) {\n  over: [\"items\"]\n",
    );
    for i in 0..15 {
        src.push_str(&format!("  d{i} = Debug {{ data: \"{i}\" }}\n"));
    }
    src.push_str("  last = Text { value: \"x\" }\n  self.results = last.value\n}\nl.items = [\"a\"]\n");
    let d = validate(&parse_enrich(&src), stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(
        warned[0].message.contains("the inside of 'l' holds 16 items"),
        "{}",
        warned[0].message
    );
    assert_eq!(warned[0].line, 1, "anchored on the loop's own header line: {warned:?}");
}

/// `n` Debug nodes named `<prefix>0..n`, each fed by the one before
/// it, after a leading blank line so the first sits on line 2. The
/// first reads `head` when given, else a literal.
fn chain(prefix: &str, n: usize, head: Option<&str>) -> String {
    let mut src = String::from("\n");
    for i in 0..n {
        let feed = match (i, head) {
            (0, Some(head)) => head.to_string(),
            (0, None) => "\"0\"".to_string(),
            (i, _) => format!("{prefix}{}.data", i - 1),
        };
        src.push_str(&format!("{prefix}{i} = Debug {{ data: {feed} }}\n"));
    }
    src
}

/// No stdlib infra node takes or gives a wire, so tests mark one by
/// hand; the rule reads the flag, not the node type.
fn mark_infra(project: &mut weft_core::ProjectDefinition, id: &str) {
    project
        .nodes
        .iter_mut()
        .find(|n| n.id == id)
        .expect("the node is present")
        .requires_infra = true;
}

fn level_warnings(d: &[Diagnostic]) -> Vec<&Diagnostic> {
    d.iter().filter(|x| x.code.as_deref() == Some("level-too-large")).collect()
}

/// A `null` constant is data only on a port whose type admits Null.
/// There it fills a required port and satisfies a `@require_one_of`; on
/// a plain port it is no value, and the rules read it the way the firing
/// will. (The source grammar refuses a bare `null`; the constant reaches
/// the port through the editor's projection.)
#[test]
fn a_null_constant_fills_a_nullable_port_and_no_other() {
    let mut project = parse_enrich(
        r#"
act = ExecPython(a: String | Null, b?: String, @require_one_of(a, b)) -> (out: String) {
  code: "return {'out': 'x'}"
}
"#,
    );
    project.nodes[0].port_literals.insert("a".into(), serde_json::Value::Null);
    let d = validate(&project, stdlib());
    assert!(!codes(&d).contains(&"required-port-unmet"), "null is data on `String | Null`: {d:?}");
    assert!(!codes(&d).contains(&"require-one-of-unmet"), "{d:?}");

    let mut project = parse_enrich(
        r#"
act = ExecPython(a: String, b?: String, @require_one_of(a, b)) -> (out: String) {
  code: "return {'out': 'x'}"
}
"#,
    );
    project.nodes[0].port_literals.insert("a".into(), serde_json::Value::Null);
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"required-port-unmet"), "null on a plain String is no value: {d:?}");
    assert!(codes(&d).contains(&"require-one-of-unmet"), "{d:?}");
}

/// A text marker on a compiler-read port is read into its value by the
/// compile, so the ban has to see the field's file-ref record rather
/// than the marker text.
#[test]
fn a_text_marker_on_a_compiler_read_port_is_refused_after_it_resolved() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("fields.json"), "[]").unwrap();
    let mut project = compile(
        "q = HumanQuery { title: \"t\", fields: @file(\"fields.json\", List[JsonDict]) }\n",
        uuid::Uuid::new_v4(),
        CompileFs::disk(dir.path()),
    )
    .expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    assert_eq!(project.nodes[0].port_literals["fields"], serde_json::json!([]), "the marker resolved");
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("input-accepts"));
    assert!(hit.is_some_and(|e| e.message.contains("no @file, no @asset")), "{d:?}");
}

/// The object form on a connection widget is legal by the widget's
/// contract, and held to it: a pick without a string `id` is refused
/// at compile time with the rule the runtime applies to the bag.
#[test]
fn a_malformed_widget_handle_is_refused_at_compile_time() {
    let project = parse_enrich(
        r##"
ws = SlackAccess
send = SlackSendMessage { channel: {"label": "#general"}, text: "hi" }
send.account = ws.access
"##,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("config-type-mismatch"));
    assert!(hit.is_some_and(|e| e.message.contains("string `id`")), "{d:?}");

}









/// `run_reaches`: a route whose run never reaches an answering node
/// is flagged at edit time, and so is an answering node no trigger's
/// run reaches. The run is the fire's own selection, so a group or an
/// included file hanging off the route through `_should_flow` alone
/// counts as reached, the way it runs.
#[test]
fn a_route_whose_run_answers_nobody_is_flagged_and_a_gated_group_counts() {
    let answers = |source: &str| -> bool {
        let d = validate(&parse_enrich(source), stdlib());
        !d.iter().any(|x| x.message.contains("never answers its caller"))
    };
    let orphaned = |source: &str| -> bool {
        let d = validate(&parse_enrich(source), stdlib());
        d.iter().any(|x| x.message.contains("answers nobody"))
    };
    // Wired by data: fine both ways.
    let wired = "t = Route -> (body: { text: String }) { path: \"hook\", auth: \"none\" }\nr = Reply\nr.body = t.body.text\n";
    assert!(answers(wired) && !orphaned(wired));
    // Nothing behind the route, and a reply nothing reaches.
    let alone = "t = Route { path: \"hook\", auth: \"none\" }\nr = Reply { body: \"x\" }\n";
    assert!(!answers(alone) && orphaned(alone), "{:?}", validate(&parse_enrich(alone), stdlib()));
    // The reply inside a group the route runs through `_should_flow`.
    let gated = "t = Route { path: \"hook\", auth: \"none\" }\nwork = Group() {\n  r = Reply { body: \"x\" }\n}\nwork._should_flow = t.method\n";
    assert!(answers(gated) && !orphaned(gated), "{:?}", validate(&parse_enrich(gated), stdlib()));
    // A route whose only connection is to a group's door, with nothing inside.
    let empty = "t = Route { path: \"hook\", auth: \"none\" }\nwork = Group() {\n  n = ExecPython() -> (out: String) { code: \"return {'out': 'x'}\" }\n}\nwork._should_flow = t.method\n";
    assert!(!answers(empty));
}

fn messages(source: &str) -> Vec<String> {
    validate(&parse_enrich(source), stdlib()).into_iter().map(|d| d.message).collect()
}

/// `custom_inputs_declared`: a decision node judges only the inputs the
/// program adds, so one with none is refused when the program is built.
/// The gate port the language gives every node is not an added input.
#[test]
fn a_node_that_needs_added_inputs_is_refused_without_one() {
    let refused = |source: &str| messages(source).iter().any(|m| m.contains("has nothing to decide about"));
    assert!(refused("d = DecisionYesNo { instructions: \"Bug?\" }\n"));
    assert!(refused(
        "t = Text { value: \"x\" }\nd = DecisionYesNo { instructions: \"Bug?\" }\nd._should_flow = t.value\n"
    ));
    assert!(!refused("t = Text { value: \"x\" }\nd = DecisionYesNo(ticket: String) { instructions: \"Bug?\", ticket: t.value }\n"));
}

/// `custom_inputs_fit`: a decision node takes, on each added input,
/// exactly one of a value made of JSON, a file or a list of files, so a
/// file inside a record, a list mixing files with text and a port that is
/// a value or a file are refused when the program is built, naming the
/// port.
#[test]
fn a_decision_input_holding_a_file_inside_a_value_is_refused() {
    let unfit = |ports: &str| {
        messages(&format!("d = DecisionYesNo({ports}) {{ instructions: \"Bug?\" }}\n"))
            .into_iter()
            .find(|m| m.contains("these are none of those"))
    };
    let refused = unfit("listing: { title: String, photo: Image }, ticket: String").expect("a file inside a record");
    assert!(refused.contains("'listing'") && !refused.contains("'ticket'"), "{refused}");
    assert!(unfit("items: List[Image | String]").is_some(), "a list mixing files with text");
    assert!(unfit("note: String | Image").is_some(), "a value or a file, as one type");
    assert_eq!(
        unfit("ticket: String, listing: { title: String }, data: JsonDict, photo: Image, scan?: Image, photos: List[Image], pages: List[File]"),
        None
    );
}

/// `custom_inputs_fit_event`: the inputs a program adds to a
/// `SendToTrigger` are the event's fields, held at build to what the
/// trigger it names fires with, which for a `ProgramEvent` is the ports
/// the program declares on it. Each thing wrong is named by its field.
#[test]
fn an_event_a_program_sends_itself_is_held_to_its_trigger_at_build() {
    let sending = |sender: &str| {
        let source = format!("followUp = ProgramEvent -> (chatId: String, note: String | Null)\nd = Debug {{ data: followUp.chatId }}\n{sender}\n");
        messages(&source).into_iter().filter(|m| m.contains("SendToTrigger 's'")).collect::<Vec<_>>()
    };
    let none: Vec<String> = Vec::new();
    assert_eq!(sending("s = SendToTrigger(chatId: String) { trigger: \"followUp\", chatId: \"c1\" }"), none);
    assert_eq!(sending("s = SendToTrigger(chatId: String, note: String) { trigger: \"followUp\", chatId: \"c1\", note: \"n\" }"), none);
    let one = |sender: &str| {
        let said = sending(sender);
        assert_eq!(said.len(), 1, "{said:?}");
        said[0].clone()
    };
    let missing = one("s = SendToTrigger(note: String) { trigger: \"followUp\", note: \"n\" }");
    assert!(missing.contains("'chatId' (String) is missing"), "{missing}");
    let wrong = one("s = SendToTrigger(chatId: Number) { trigger: \"followUp\", chatId: 3 }");
    assert!(wrong.contains("'chatId' is Number, and it takes String"), "{wrong}");
    let unknown = one("s = SendToTrigger(chatId: String, chat: String) { trigger: \"followUp\", chatId: \"c1\", chat: \"x\" }");
    assert!(unknown.contains("'chat' is no field of it") && !unknown.contains("'chatId'"), "{unknown}");
    let bare = one("s = SendToTrigger { trigger: \"followUp\" }");
    assert!(bare.contains("'chatId' (String) is missing"), "{bare}");
    // Nothing to send is fine for a trigger that needs nothing, and for
    // one with an event of its own; every other one needs a field.
    let to = |trigger: &str| {
        messages(&format!("{trigger}\ns = SendToTrigger {{ trigger: \"t\" }}\n")).into_iter().filter(|m| m.contains("SendToTrigger 's'")).collect::<Vec<_>>()
    };
    assert_eq!(to("t = ProgramEvent"), none);
    assert_eq!(to("t = Cron { cron: \"0 0 9 * * *\" }"), none);
    let human = to("t = HumanTrigger");
    assert!(human.iter().any(|m| m.contains("has no event of its own to run on")), "{human:?}");
}

/// The end-to-end test's program, and the nodes that send, date and take
/// back an event, compile with nothing said against them.
#[test]
fn a_program_that_sends_dates_and_cancels_its_own_events_compiles() {
    let e2e = include_str!("../../../weft-e2e/fixtures/sent_events/src/main.weft").replace("__E2E_PATH__", "sent");
    assert_eq!(messages(&e2e), Vec::<String>::new());
    let reminder = "\
        followUp = ProgramEvent -> (chatId: String)\n\
        seen = Debug { data: followUp.chatId }\n\
        remind = SendToTrigger(chatId: String) { trigger: \"followUp\", chatId: \"c1\", at: \"2026-09-03T09:00:00Z\", key: \"chat-1\" }\n\
        drop = CancelSend { trigger: \"followUp\", key: \"chat-1\" }\n\
        was = Debug { data: drop.wasWaiting }\n";
    assert_eq!(messages(reminder), Vec::<String>::new());
    assert!(messages("c = CancelSend { trigger: \"nobody\", key: \"k\" }\n").iter().any(|m| m.contains("no trigger of this program")));
}

/// A `SendToTrigger` names a trigger of the program that has no caller
/// waiting on it, and one that waits for a date has a key.
#[test]
fn a_send_to_what_takes_no_event_is_refused_at_build() {
    let said = |source: &str| messages(source).into_iter().filter(|m| m.contains("SendToTrigger 's'")).collect::<Vec<_>>();
    let nobody = said("s = SendToTrigger { trigger: \"nobody\" }\n");
    assert!(nobody.iter().any(|m| m.contains("no trigger of this program")), "{nobody:?}");
    let route = said("hook = Route { path: \"hook\", auth: \"none\" }\nr = Reply { body: \"x\" }\nr._should_flow = hook.method\ns = SendToTrigger { trigger: \"hook\" }\n");
    assert!(route.iter().any(|m| m.contains("whose caller waits")), "{route:?}");
    let tick = "tick = Cron { cron: \"0 9 * * *\" }\nd = Debug { data: tick.scheduledTime }\n";
    assert_eq!(said(&format!("{tick}s = SendToTrigger {{ trigger: \"tick\" }}\n")), Vec::<String>::new(), "run now");
    let keyless = said(&format!("{tick}s = SendToTrigger {{ trigger: \"tick\", at: \"2026-09-03T09:00:00Z\" }}\n"));
    assert!(keyless.iter().any(|m| m.contains("with no `key`")), "{keyless:?}");
    let dateless = said(&format!("{tick}s = SendToTrigger {{ trigger: \"tick\", key: \"k\" }}\n"));
    assert!(dateless.iter().any(|m| m.contains("a `key` and no `at`")), "{dateless:?}");
}

/// A `ProgramEvent` output that only means something inside its run (a
/// bus) is refused: no event can carry one.
#[test]
fn a_program_event_with_an_output_no_event_carries_is_refused() {
    use weft_compiler::weft_compiler::IncludeMode;
    let source = "followUp = ProgramEvent -> (talk: Bus)\nd = Debug { data: followUp.talk }\n";
    let mut project = crate::rig::compile_with_mode(source, uuid::Uuid::new_v4(), CompileFs::none(), IncludeMode::Full, COMPONENT).expect("compile ok");
    let said = format!("{:?}", enrich(&mut project, stdlib()).expect_err("no event carries a bus"));
    assert!(said.contains("output 'talk' is a") && said.contains("an event cannot carry one"), "{said}");
}

/// `per_instance`: a route that reads an instance's value would need
/// one public address per instance, so it is refused naming the node
/// that made it per instance and the way that works. A shared route is
/// fine.
#[test]
fn a_route_that_ended_up_per_instance_is_refused_naming_why() {
    let per_instance = "gate = PostgresAccess { account: @instance_filled }\nt = Route { path: \"hook\", auth: \"none\" }\nt._should_flow = gate.access\nr = Reply { body: \"x\" }\nr._should_flow = t.method\n";
    let found = messages(per_instance);
    let hit = found.iter().find(|m| m.contains("would exist once per instance"));
    assert!(hit.is_some_and(|m| m.contains("because it reads 'gate'") && m.contains("Weft-Instance")), "{found:?}");
    let shared = "gate = PostgresAccess {}\nt = Route { path: \"hook\", auth: \"none\" }\nt._should_flow = gate.access\nr = Reply { body: \"x\" }\nr._should_flow = t.method\n";
    assert!(!messages(shared).iter().any(|m| m.contains("would exist once per instance")));
}

/// The refusal tells the path the way it runs. A route reading a group's
/// port that carries the instance's value reads that value. A route
/// reading ANOTHER port of that group is shared: each wire through a
/// group carries only its own value. A group whose gate reads the
/// instance's value runs once per instance, and so does everything in
/// it, so the message says the route sits inside that group.
#[test]
fn the_per_instance_refusal_names_the_path_through_a_group() {
    let refusal = |source: &str| -> String {
        let found = messages(source);
        found.into_iter().find(|m| m.contains("would exist once per instance")).expect("the route is refused")
    };
    let through_port = "gate = PostgresAccess { account: @instance_filled }\nwork = Group(k: Access) {\n  t = Route { path: \"hook\", auth: \"none\" }\n  t._should_flow = self.k\n  r = Reply { body: \"x\" }\n  r._should_flow = t.method\n}\nwork.k = gate.access\n";
    let m = refusal(through_port);
    assert!(m.contains("because it reads 'gate', but"), "{m}");

    let beside = "gate = PostgresAccess { account: @instance_filled }\nshared = PostgresAccess {}\nwork = Group(k: Access, o: Access) {\n  t = Route { path: \"hook\", auth: \"none\" }\n  t._should_flow = self.o\n  r = Reply { body: \"x\" }\n  r._should_flow = t.method\n  d = Debug\n  d.data = self.k\n}\nwork.k = gate.access\nwork.o = shared.access\n";
    let found = messages(beside);
    assert!(!found.iter().any(|m| m.contains("would exist once per instance")), "{found:?}");

    let gated = "gate = PostgresAccess { account: @instance_filled }\nshared = PostgresAccess {}\nwork = Group(o: Access) {\n  t = Route { path: \"hook\", auth: \"none\" }\n  t._should_flow = self.o\n  r = Reply { body: \"x\" }\n  r._should_flow = t.method\n}\nwork.o = shared.access\nwork._should_flow = gate.access\n";
    let m = refusal(gated);
    assert!(m.contains("because it sits inside group 'work', whose gate reads 'gate', but"), "{m}");
    assert!(!m.contains("it reads"), "{m}");
}

/// An included file runs wherever a call site of it runs, so a site whose
/// gate reads the instance's value runs the file's route once per
/// instance, and the refusal names that site.
#[test]
fn the_per_instance_refusal_names_the_call_site_whose_gate_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("hook.weft"),
        "Group() {\n  t = Route { path: \"hook\", auth: \"none\" }\n  r = Reply { body: \"x\" }\n  r._should_flow = t.method\n}\n",
    ).unwrap();
    let src = "gate = PostgresAccess { account: @instance_filled }\none = @include(\"hook.weft\")\none._should_flow = gate.access\n";
    let found: Vec<String> = entry_program(src, dir.path()).into_iter().map(|d| d.message).collect();
    let m = found.iter().find(|m| m.contains("would exist once per instance")).unwrap_or_else(|| panic!("the route is refused: {found:?}"));
    assert!(m.contains("because it sits inside group 'one', whose gate reads 'gate', but"), "{m}");
}

/// A loop runs everything inside it once per item its list holds, so a
/// list made from the instance's value runs the loop's route once per
/// instance, and the refusal names the loop.
#[test]
fn the_per_instance_refusal_names_the_loop_whose_list_reads_it() {
    let src = "gate = PostgresAccess { account: @instance_filled }\nlist = ExecPython(a: Access) -> (items: List[String]) { code: \"x\" }\nlist.a = gate.access\neach = Loop(items: List[String]) -> (seen: List[String | Null]) {\n  parallel: false\n  over: [\"items\"]\n  t = Route { path: \"hook\", auth: \"none\" }\n  r = Reply { body: \"x\" }\n  r._should_flow = t.method\n  self.seen = self.items\n}\neach.items = list.items\n";
    let found = messages(src);
    let m = found.iter().find(|m| m.contains("would exist once per instance")).unwrap_or_else(|| panic!("the route is refused: {found:?}"));
    assert!(m.contains("because it sits inside loop 'each', which runs on what 'gate' gives it, but"), "{m}");
}

/// `run_reaches` with a capability: a route counts any node declaring
/// `answersCaller`, and an answering node counts any trigger declaring
/// `liveConnection`, whatever their types.
#[test]
fn a_route_counts_any_node_that_answers_its_caller() {
    for answer in ["Reply { body: \"x\" }", "Close { status: 404 }", "Stream {}"] {
        let source = format!("t = Route {{ path: \"hook\", auth: \"none\" }}\na = {answer}\na._should_flow = t.method\n");
        let found = messages(&source);
        assert!(!found.iter().any(|m| m.contains("never answers its caller") || m.contains("answers nobody")), "{answer}: {found:?}");
    }
}

/// `downstream_of`: a Reply or a Stream after a Stream on an HTTP caller
/// can never go out (the head already did), so it is refused pointing at
/// Close. A Close after it is the right shape, and a socket has no head.
#[test]
fn a_second_response_head_after_a_stream_is_refused() {
    let after = |trigger: &str, next: &str| -> Vec<String> {
        messages(&format!(
            "t = {trigger} {{ path: \"hook\", auth: \"none\" }}\ns = Stream {{}}\ns._should_flow = t.method\nn = {next}\nn._should_flow = s.done\n"
        ))
    };
    let reply = after("Route", "Reply { body: \"x\" }");
    assert!(reply.iter().any(|m| m.contains("runs after 's'") && m.contains("Close")), "{reply:?}");
    let stream = after("Route", "Stream {}");
    assert!(stream.iter().any(|m| m.contains("runs after 's'")), "{stream:?}");
    assert!(!after("Route", "Close {}").iter().any(|m| m.contains("runs after")));
    assert!(!after("Socket", "Reply { body: \"x\" }").iter().any(|m| m.contains("runs after")));
    // A Reply BEFORE the stream (the stream waits on it) is no second head.
    let before = messages(
        "t = Route { path: \"hook\", auth: \"none\" }\nr = Reply { body: \"x\" }\nr._should_flow = t.method\ns = Stream {}\ns._should_flow = r.done\n",
    );
    assert!(!before.iter().any(|m| m.contains("'r' runs after")), "{before:?}");
}

/// `input_names` with a node: a node naming an infra node by text is held to
/// the program's infra nodes and their kind at compile time; a wired
/// name is known only at run time and not checked. With an `instance` it
/// names a `@per_instance` node, without one a shared node (the program's
/// own copy).
#[test]
fn an_infra_name_is_held_to_the_programs_infra_nodes() {
    let base = "bridge = BaileyBridge {\n  @per_instance\n}\npg = PostgresDatabase { database: \"app\" }\n";
    let named = |node: &str| messages(&format!("{base}{node}\n"));
    let refused = |found: &[String], name: &str| found.iter().any(|m| m.contains(&format!("names '{name}'")));
    assert!(!refused(&named("go = StartInfra { node: \"bridge\", instance: \"u1\" }"), "bridge"));
    assert!(refused(&named("go = StartInfra { node: \"ghost\", instance: \"u1\" }"), "ghost"));
    assert!(refused(&named("go = StopInfra { node: \"pg\", instance: \"u1\" }"), "pg"), "shared infra is no instance's");
    assert!(!refused(&named("go = StopInfra { node: \"pg\" }"), "pg"), "no instance is the program's own copy");
    assert!(refused(&named("go = TerminateInfra { node: \"bridge\" }"), "bridge"), "a per-instance node needs an instance");
    assert!(refused(&named("go = StartInfra { node: \"ghost\" }"), "ghost"));
    let given = named("pick = Text { value: \"u1\" }\ngo = StartInfra { node: \"bridge\" }\ngo.instance = pick.value");
    assert!(!refused(&given, "bridge"), "a wired instance is one given: {given:?}");
    assert!(!refused(&named("ls = ListInstanceInfra { node: \"pg\" }"), "pg"), "listing takes a shared one");
    let wipe = named("w = WipeInstance { instance: \"u1\", infra: [\"bridge\", \"ghost\"] }");
    assert!(refused(&wipe, "ghost") && !refused(&wipe, "bridge"), "{wipe:?}");
    let wired = named("pick = Text { value: \"ghost\" }\ngo = StartInfra { instance: \"u1\" }\ngo.node = pick.value");
    assert!(!refused(&wired, "ghost"), "{wired:?}");
}

/// `input_names` with a trigger: `only` names per-instance triggers when
/// the node is given an `instance`, and shared ones (the program's own)
/// when it is not.
#[test]
fn a_trigger_name_follows_whose_triggers_the_node_acts_on() {
    let base = "mine = Cron { cron: @instance_filled }\ndaily = Cron { cron: \"0 0 7 * * *\" }\n";
    let named = |node: &str| messages(&format!("{base}{node}\n"));
    let refused = |found: &[String], name: &str| found.iter().any(|m| m.contains(&format!("names '{name}'")));
    assert!(!refused(&named("on = ActivateTriggers { instance: \"u1\", only: [\"mine\"] }"), "mine"));
    assert!(refused(&named("on = ActivateTriggers { instance: \"u1\", only: [\"daily\"] }"), "daily"), "a shared trigger is no instance's");
    assert!(!refused(&named("off = DeactivateTriggers { only: [\"daily\"] }"), "daily"), "no instance is the program's own triggers");
    assert!(refused(&named("off = DeactivateTriggers { only: [\"mine\"] }"), "mine"), "a per-instance trigger needs an instance");
}

/// `input_names` with a field: SetInstanceValues keys its `values` and
/// lists its `clear` by `node.field`, and each must be a field this
/// program writes `@instance_filled`. Renaming the node leaves the old
/// name behind, and the compiler says so.
#[test]
fn set_instance_values_names_fields_an_instance_fills() {
    let base = "cron = Cron { cron: @instance_filled }\n";
    let named = |node: &str| messages(&format!("{base}{node}\n"));
    let refused = |found: &[String], name: &str| found.iter().any(|m| m.contains(&format!("'{name}'")) && m.contains("@instance_filled"));
    let good = named("set = SetInstanceValues { instance: \"u1\", values: {\"cron.cron\": \"0 0 7 * * *\"}, clear: [\"cron.cron\"] }");
    assert!(!good.iter().any(|m| m.contains("SetInstanceValues")), "{good:?}");
    let renamed = named("set = SetInstanceValues { instance: \"u1\", values: {\"digest.cron\": \"0 0 7 * * *\"}, clear: [\"digest.cron\"] }");
    assert_eq!(renamed.iter().filter(|m| m.contains("'digest.cron'")).count(), 2, "{renamed:?}");
    assert!(refused(&named("set = SetInstanceValues { instance: \"u1\", clear: [\"cron.nope\"] }"), "cron.nope"), "no such field");
    assert!(refused(&named("set = SetInstanceValues { instance: \"u1\", clear: [\"set.instance\"] }"), "set.instance"), "a field nobody fills");
}

/// A trigger fires on its event, never on its inputs, so the gate rule
/// never applies to one: a route with only its gate wired is a correct
/// program.
#[test]
fn a_trigger_is_never_asked_when_it_runs() {
    let project = parse_enrich(
        r#"
gate = PostgresAccess {}
t = Route { path: "hook", auth: "none" }
t._should_flow = gate.access
"#,
    );
    let d = validate(&project, stdlib());
    let warned: Vec<&Diagnostic> = d.iter().filter(|x| x.code.as_deref() == Some("run-undecided")).collect();
    assert!(warned.is_empty(), "a trigger's inputs are settings, not what fires it: {warned:?}");
}

/// A node whose gate is wired is never asked when it runs: the author
/// already said. A JsonObject whose every key is optional, gated on the
/// route, builds `{}` when no key arrives; the same node with no gate is
/// refused.
#[test]
fn a_wired_gate_decides_when_an_all_optional_node_runs() {
    let undecided = |source: &str| -> bool {
        validate(&parse_enrich(source), stdlib()).iter().any(|d| d.code.as_deref() == Some("run-undecided"))
    };
    let base = "t = Route -> (body: { why?: String }) { path: \"gone\", method: \"DELETE\", auth: \"none\" }\n\
                obj = JsonObject { why?: t.body.why }\n";
    assert!(undecided(base), "every wired input of the object is optional and nothing gates it");
    assert!(!undecided(&format!("{base}obj._should_flow = t.fired\n")), "the gate is the author's decision");
}

/// Close's two wires have one field each, and the pair that cannot work
/// (a message under a status that carries no body) is caught while the
/// author is still typing, not at the moment a caller is waiting.
#[test]
fn close_says_at_edit_time_which_wire_its_fields_belong_to() {
    let says = |source: &str, needle: &str| -> bool {
        validate(&parse_enrich(source), stdlib()).iter().any(|d| d.message.contains(needle))
    };
    let route = "t = Route { path: \"gone\", method: \"DELETE\", auth: \"none\" }\nstep = ExecPython(method: String) -> (n: Number) { code: \"return {'n': 1}\" }\nstep.method = t.method\nbye = Close ";
    // A reason under a 204 cannot reach the caller.
    assert!(says(&format!("{route}{{ status: 204, reason: \"gone\" }}\nbye._should_flow = step.n\n"), "carries no body"));
    assert!(!says(&format!("{route}{{ status: 404, reason: \"gone\" }}\nbye._should_flow = step.n\n"), "carries no body"));
    assert!(!says(&format!("{route}{{ status: 204 }}\nbye._should_flow = step.n\n"), "carries no body"));
    // A socket's close code behind a Route, and an HTTP status behind a socket.
    assert!(says(&format!("{route}{{ code: 4001 }}\nbye._should_flow = step.n\n"), "WebSocket close code"));
    let socket = "s = Socket { path: \"chat\", auth: \"none\" }\nstep = ExecPython(path: String) -> (n: Number) { code: \"return {'n': 1}\" }\nstep.path = s.path\nbye = Close { status: 404 }\nbye._should_flow = step.n\n";
    assert!(says(socket, "an HTTP status"));
    assert!(!says(socket, "WebSocket close code"));
}

/// A declared type is still a type: wiring one into a port that wants a
/// LIST of it is a mismatch, and it must be named. The nesting is the
/// point, so this uses a record inside the list rather than a bare
/// scalar: the shape has to survive the name on both sides for the
/// comparison to mean anything.
#[test]
fn a_declared_type_wired_into_a_list_of_itself_is_a_mismatch() {
    let project = parse_enrich(
        r#"
type Order = { id: String, lines: List[{ sku: String, qty: Number }] }
type Orders = List[Order]

seed = ExecPython() -> (raw: JsonDict) { code: "return {'raw': {}}" }
one = Cast() -> (value: Order)
one.value = seed.raw
many = ExecPython(o: Orders) -> (n: Number) { code: "return {'n': len(o)}" }
many.o = one.value
out = Debug
out.data = many.n
"#,
    );
    let d = validate(&project, stdlib());
    let codes = codes(&d);
    assert!(
        codes.contains(&"type-mismatch"),
        "an Order where a List[Order] goes must be refused, got {codes:?}: {:?}",
        errors(&d).iter().map(|e| &e.message).collect::<Vec<_>>()
    );
}

/// The same graph with the port declared as the type it is actually
/// fed: nothing to report, so the refusal above is the mismatch's
/// doing and not something else in the shape.
#[test]
fn the_same_declared_type_on_both_ends_is_fine() {
    let project = parse_enrich(
        r#"
type Order = { id: String, lines: List[{ sku: String, qty: Number }] }

seed = ExecPython() -> (raw: JsonDict) { code: "return {'raw': {}}" }
one = Cast() -> (value: Order)
one.value = seed.raw
read = ExecPython(o: Order) -> (n: Number) { code: "return {'n': 1}" }
read.o = one.value
out = Debug
out.data = read.n
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "{:?}", errors(&d));
}

/// `?` on an OUTPUT port is meaningless: an output either fires or it
/// does not, and nothing about the declaration can say which. Only an
/// INPUT can be optional (it means "this node runs even if nothing
/// arrives here"). Writing one should be refused rather than quietly
/// accepted, because it reads as a promise the language cannot keep.
#[test]
fn an_optional_marker_on_an_output_is_refused() {
    let refusal = compile(
        r#"
src = ExecPython() -> (a: String, b?: String) { code: "return {'a': 'x'}" }
out = Debug
out.data = src.a
"#,
        uuid::Uuid::new_v4(),
        CompileFs::none(),
    )
    .expect_err("an optional output never reaches enrich");
    let said = format!("{refusal:?}");
    assert!(
        said.contains("output port") && said.contains("no optionality") && said.contains("CLOSES it"),
        "the refusal has to say what an output's absence DOES mean: {said}"
    );
    // And what to do about it, which is the half an author actually
    // needs: the body key that may be missing is fine as a plain port,
    // and the node behind it marks its own input optional to survive.
    assert!(said.contains("mark ITS input optional"), "it names the fix on the other side: {said}");
}

// ── two-gates ────────────────────────────────────────────────────────────────

/// `_should_flow` and `_should_not_flow` are one decision read two
/// ways, so a node carrying both asks one question twice and there is
/// nothing to combine. Written as body values is the shape an author
/// reaches for first.
#[test]
fn both_gates_written_on_one_node_are_refused() {
    let p = parse_enrich("t = Text { value: \"x\", _should_flow: true, _should_not_flow: false }\n");
    let d = validate(&p, stdlib());
    let found: Vec<&Diagnostic> =
        d.iter().filter(|x| x.code.as_deref() == Some("two-gates")).collect();
    assert_eq!(found.len(), 1, "one node, one finding: {d:?}");
    // The author is looking at one line and has to know which half to
    // drop, so the message names the node and both spellings.
    let said = &found[0].message;
    assert!(
        said.contains("'t'") && said.contains("_should_flow") && said.contains("_should_not_flow"),
        "the finding names the node and both gates: {said}"
    );
}

/// The same node, gated from upstream instead: a wire lands on the
/// port exactly as a written value does, so the rule reads both
/// drivers the same way.
#[test]
fn both_gates_arriving_as_wires_are_refused() {
    let p = parse_enrich(
        "yes = Text { value: \"y\" }\n\
         no = Text { value: \"n\" }\n\
         t = Text { value: \"x\" }\n\
         t._should_flow = yes.value\n\
         t._should_not_flow = no.value\n",
    );
    let d = validate(&p, stdlib());
    assert_eq!(
        d.iter().filter(|x| x.code.as_deref() == Some("two-gates")).count(),
        1,
        "two wires on one node is the same one question twice: {d:?}"
    );
}

/// One gate is the normal case and neither spelling is special, so
/// both have to pass clean on their own.
#[test]
fn one_gate_alone_is_fine_in_either_spelling() {
    for source in [
        "a = Text { value: \"y\" }\nt = Text { value: \"x\" }\nt._should_flow = a.value\n",
        "a = Text { value: \"y\" }\nt = Text { value: \"x\" }\nt._should_not_flow = a.value\n",
        "t = Text { value: \"x\", _should_flow: false }\n",
        "t = Text { value: \"x\", _should_not_flow: false }\n",
    ] {
        let p = parse_enrich(source);
        let d = validate(&p, stdlib());
        assert!(
            !d.iter().any(|x| x.code.as_deref() == Some("two-gates")),
            "one gate is the whole point of the port: {source} -> {d:?}"
        );
    }
}

/// A group takes a gate too (it decides whether the whole subgraph
/// runs). Both gates there is the same mistake as on a node: one
/// written in the group's body, one filled from outside.
#[test]
fn both_gates_on_a_group_are_refused() {
    let p = parse_enrich(
        "g = Group() -> (out: String) {\n\
        \x20   _should_flow: true\n\
        \x20   p = Text { value: \"x\" }\n\
        \x20   self.out = p.value\n\
         }\n\
         g._should_not_flow = false\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        d.iter().any(|x| x.code.as_deref() == Some("two-gates")),
        "a group has one gate like any node: {d:?}"
    );
}

/// A group's gate written in its braces and wired from outside has two
/// drivers, as a node's gate would.
#[test]
fn a_group_gate_written_and_wired_is_double_driven() {
    let p = parse_enrich(
        "a = Text { value: \"y\" }\n\
         g = Group() -> (out: String) {\n\
        \x20   _should_flow: false\n\
        \x20   p = Text { value: \"x\" }\n\
        \x20   self.out = p.value\n\
         }\n\
         g._should_flow = a.value\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        d.iter().any(|x| x.code.as_deref() == Some("double-driven-port") && x.message.contains("'_should_flow'")),
        "{d:?}"
    );
}

/// An included file's call site is gated the same way, so the pair is
/// caught after the include is expanded rather than shipping a program
/// whose subgraph has two answers.
#[test]
fn both_gates_on_an_included_file_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("lib.weft"),
        "Group() -> (out: String) {\n  p = Text { value: \"x\" }\n  self.out = p.value\n}\n",
    )
    .unwrap();
    let source = "c = @include(\"lib.weft\")\nc._should_flow = false\nc._should_not_flow = false\n";
    let mut project =
        compile(source, uuid::Uuid::new_v4(), CompileFs::disk(dir.path())).expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    let d = validate(&project, stdlib());
    assert!(
        d.iter().any(|x| x.code.as_deref() == Some("two-gates")),
        "the include's boundary node has one gate too: {d:?}"
    );
}

// ── route-overlap ────────────────────────────────────────────────────────────

/// Two routes of one program that a single call could both reach. The
/// dispatcher refuses this pair at activation, where it can also see
/// the author's other projects; these cases are the half the source
/// alone answers, so it is answered while the file is being written.
///
/// A literal segment beside a capture that also matches it is the most
/// common shape in any API, and it has an obvious answer: `cards/count`
/// takes that one call and `cards/{id}` takes every other. Sharing a
/// call is not what gets refused; having no way to pick between the two
/// is.
#[test]
fn a_literal_route_lives_beside_the_capture_that_would_swallow_it() {
    let p = parse_enrich(
        "count = Route { path: \"cards/count\", method: \"GET\", auth: \"none\" }\n\
         one = Route { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "the literal is the more specific, so it serves that call: {d:?}"
    );
}

/// Two captures on one shape: `cards/7` reaches both and there is
/// nothing to prefer, so the pair cannot stand.
#[test]
fn two_captures_on_one_shape_are_refused() {
    let p = parse_enrich(
        "by_id = Route { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n\
         by_slug = Route { path: \"cards/{slug}\", method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    let found: Vec<&Diagnostic> =
        d.iter().filter(|x| x.code.as_deref() == Some("route-overlap")).collect();
    assert_eq!(found.len(), 1, "one pair, one finding: {d:?}");
    // The message is only useful if it names the OTHER node: the author
    // is looking at one line and has to find the line it fights with.
    let said = &found[0].message;
    assert!(
        said.contains("cards/{id}") && said.contains("cards/{slug}") && said.contains("by_id"),
        "the finding names both paths and the node already there: {said}"
    );
}

/// Each pattern spells out a segment the other captures, so `a/b/c`
/// reaches both with two equal claims. Counting captures would call
/// these equally specific and pick whichever was seen first, which is
/// exactly the guess the refusal exists to prevent.
#[test]
fn two_routes_that_each_win_a_position_are_refused() {
    let p = parse_enrich(
        "mid = Route { path: \"a/{x}/c\", method: \"GET\", auth: \"none\" }\n\
         last = Route { path: \"a/b/{y}\", method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "neither is the more specific, so the call has no answer: {d:?}"
    );
}

/// Different methods on one path is the ordinary REST shape and has to
/// stay legal: a call carries one method, so only one of them answers.
#[test]
fn one_path_under_two_methods_is_fine() {
    let p = parse_enrich(
        "read = Route { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n\
         drop = Route { path: \"cards/{id}\", method: \"DELETE\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "two methods on one path serve different calls: {d:?}"
    );
}

/// A route with no method serves every method, so it collides with one
/// that names a method on the same shape.
#[test]
fn a_route_serving_every_method_collides_with_a_named_one() {
    let p = parse_enrich(
        "any = Route { path: \"cards\", auth: \"none\" }\n\
         post = Route { path: \"cards\", method: \"POST\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "an unset method is every method: {d:?}"
    );
}

/// Paths of different lengths, and two captures in different places,
/// cannot both take one call.
#[test]
fn routes_that_cannot_take_the_same_call_are_left_alone() {
    let p = parse_enrich(
        "a = Route { path: \"cards\", method: \"GET\", auth: \"none\" }\n\
         b = Route { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n\
         c = Route { path: \"decks/{id}\", method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "different lengths and different literals never meet: {d:?}"
    );
}

/// A path that is not a pattern at all. This is the only place either
/// half of a claim is read at compile time, so letting it through
/// would compile clean and die at `weft activate`.
#[test]
fn a_path_that_is_not_a_pattern_is_refused() {
    for path in ["cards/{id", "a//b", "/cards"] {
        let p = parse_enrich(&format!("r = Route {{ path: \"{path}\", method: \"GET\", auth: \"none\" }}\n"));
        let d = validate(&p, stdlib());
        let found = d
            .iter()
            .find(|x| x.code.as_deref() == Some("route-path-invalid"))
            .unwrap_or_else(|| panic!("{path} is not servable: {d:?}"));
        // The author has to know what to change, so the message repeats
        // the path it choked on.
        assert!(found.message.contains(path), "{}", found.message);
    }
}

/// A trigger with no address at all. At run time an absent path is
/// read as the project's own address, so two triggers that both forgot
/// one both claim it and the second dies at activation. Refused here,
/// where the person can see which node it is.
#[test]
fn a_route_with_no_address_is_refused() {
    for source in [
        "r = Route { method: \"GET\", auth: \"none\" }\n",
        "r = Route { path: \"\", method: \"GET\", auth: \"none\" }\n",
        "s = Socket { auth: \"none\" }\n",
    ] {
        let p = parse_enrich(source);
        let d = validate(&p, stdlib());
        let found = d
            .iter()
            .find(|x| x.code.as_deref() == Some("route-path-missing"))
            .unwrap_or_else(|| panic!("no address is refused: {source} -> {d:?}"));
        // The message has to leave the author knowing what to type, so
        // it names the field and shows one.
        assert!(
            found.message.contains("path") && found.message.contains("hooks/stripe"),
            "{}",
            found.message
        );
    }
}

/// A route or socket that never says who may call it does not build:
/// leaving it open is `auth: "none"`, written, and the refusal says so,
/// naming the choices, through the generic required-input check (the
/// input's description and its select's options, nothing Route-specific).
#[test]
fn a_route_or_socket_without_auth_is_refused_naming_the_choices() {
    for (source, place) in [
        ("r = Route { path: \"cards\", method: \"GET\" }\n", "'r.auth'"),
        ("s = Socket { path: \"chat\" }\n", "'s.auth'"),
    ] {
        let d = validate(&parse_enrich(source), stdlib());
        let unmet: Vec<&Diagnostic> = d.iter().filter(|x| x.code.as_deref() == Some("required-port-unmet")).collect();
        assert_eq!(unmet.len(), 1, "{source}: {d:?}");
        let message = &unmet[0].message;
        assert_eq!(unmet[0].severity, Severity::Error, "{message}");
        assert!(message.contains(place), "{message}");
        assert!(message.contains("`none` lets anyone with the URL"), "it says what `none` means: {message}");
        assert!(
            message.contains("'none', 'api_keys', 'hmac_sha256', 'hmac_sha1', 'hmac_sha512', 'ed25519', 'ecdsa_p256', 'oidc'"),
            "it names every choice: {message}"
        );
    }
}

/// Written, either answer builds: `"none"` keeps the door open, a check
/// closes it (its connection is the install's pick, not the source's).
#[test]
fn a_route_with_auth_written_builds() {
    for auth in ["\"none\"", "\"api_keys\""] {
        let source = format!("r = Route {{ path: \"cards\", method: \"GET\", auth: {auth} }}\nok = Reply {{ body: \"x\" }}\nok._should_flow = r.method\n");
        let d = validate(&parse_enrich(&source), stdlib());
        assert!(!d.iter().any(|x| x.severity == Severity::Error), "{auth}: {d:?}");
    }
}

/// Two triggers that both forgot their address are the reason the one
/// above is an error: this is what used to compile clean.
#[test]
fn two_addressless_routes_do_not_compile() {
    let p = parse_enrich(
        "a = Route { method: \"GET\", auth: \"none\" }\n\
         b = Route { method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert_eq!(
        d.iter().filter(|x| x.code.as_deref() == Some("route-path-missing")).count(),
        2,
        "each one is named, not just the pair: {d:?}"
    );
}

/// A path computed by the program is not an address this pass can read,
/// so it is left alone rather than reported as missing.
#[test]
fn a_wired_path_is_not_called_missing() {
    let p = parse_enrich(
        "src = Text { value: \"hooks/stripe\" }\n\
         r = Route { method: \"GET\", auth: \"none\" }\n\
         r.path = src.out\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("route-path-missing")),
        "a wired path is computed at setup, not missing: {d:?}"
    );
}

/// A misspelled method (`GTE`). Worse than late: an empty method list
/// reads as "any method", so swallowing the typo would widen what the
/// node claims to every verb.
#[test]
fn a_method_that_is_not_an_http_method_is_refused() {
    let p = parse_enrich("r = Route { path: \"cards\", method: \"GTE\", auth: \"none\" }\n");
    let d = validate(&p, stdlib());
    let found = d
        .iter()
        .find(|x| x.code.as_deref() == Some("literal-not-an-option"))
        .unwrap_or_else(|| panic!("{d:?}"));
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("route-method-unknown")),
        "one finding for one mistake: {d:?}"
    );
    assert!(
        found.message.contains("GTE") && found.message.contains("GET"),
        "it names the typo and the methods there are: {}",
        found.message
    );
    // And the broken claim is out of the overlap comparison, so the
    // author reads one finding about one mistake.
    let p = parse_enrich(
        "bad = Route { path: \"cards\", method: \"GTE\", auth: \"none\" }\n\
         ok = Route { path: \"cards\", method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        !d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "a claim that does not parse claims nothing: {d:?}"
    );
}

/// A Socket claims a path the same way and through the same key, so the
/// rule holds across node types without knowing what either one is.
#[test]
fn a_socket_and_a_route_claiming_one_path_collide() {
    let p = parse_enrich(
        "live = Socket { path: \"chat/{room}\", auth: \"none\" }\n\
         http = Route { path: \"chat/{room}\", method: \"GET\", auth: \"none\" }\n",
    );
    let d = validate(&p, stdlib());
    assert!(
        d.iter().any(|x| x.code.as_deref() == Some("route-overlap")),
        "one address, one node, whatever kind of node it is: {d:?}"
    );
}

/// `main` compiled as the program of a fresh project directory that
/// holds `files` (name, contents), then enriched and validated.
fn validate_with_files(main: &str, files: &[(&str, &str)]) -> Vec<Diagnostic> {
    validate(&compile_with_files(main, files), stdlib())
}

/// `main` compiled as the program of a fresh project directory that
/// holds `files` (name, contents), then enriched.
fn compile_with_files(main: &str, files: &[(&str, &str)]) -> weft_core::ProjectDefinition {
    let dir = tempfile::tempdir().unwrap();
    for (name, body) in files {
        std::fs::write(dir.path().join(name), body).unwrap();
    }
    let mut project = compile(main, uuid::Uuid::new_v4(), CompileFs::disk(dir.path())).expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    project
}

/// An included file that serves the address it spells out.
const DOOR_WRITTEN: &str = "Group() -> (out: String) {\n  door = Route { path: \"hooks/in\", method: \"POST\", auth: \"none\" }\n  self.out = door.method\n}\n";

/// An included file whose address each site gives through its input.
const DOOR_WIRED: &str = "Group(path: String) -> (out: String) {\n  door = Route { method: \"POST\", auth: \"none\" }\n  door.path = self.path\n  self.out = door.method\n}\n";

fn overlaps(d: &[Diagnostic]) -> Vec<&Diagnostic> {
    d.iter().filter(|x| x.code.as_deref() == Some("route-overlap")).collect()
}

/// A file with a written address, included once, serves it once.
#[test]
fn a_route_in_a_file_included_once_compiles() {
    let d = validate_with_files("one = @include(\"door.weft\")\n", &[("door.weft", DOOR_WRITTEN)]);
    assert!(overlaps(&d).is_empty(), "one include, one claim: {d:?}");
}

/// The compiled program holds the file's Route once, but each include
/// serves its own copy, so two includes claim `hooks/in` twice and a
/// call to it has no answer. The finding sits on the second include
/// line, which is the line that made the second claim, and says both
/// ways out.
#[test]
fn a_route_in_a_file_included_twice_is_refused_on_the_second_include() {
    let d = validate_with_files(
        "one = @include(\"door.weft\")\ntwo = @include(\"door.weft\")\n",
        &[("door.weft", DOOR_WRITTEN)],
    );
    let found = overlaps(&d);
    assert_eq!(found.len(), 1, "one pair, one finding: {d:?}");
    let said = &found[0].message;
    assert!(said.contains("one.door") && said.contains("two.door"), "it names both places: {said}");
    assert!(said.contains("hooks/in"), "it names the address: {said}");
    assert!(
        said.contains("Include the file once") && said.contains("from an input of the file"),
        "it says how to fix it: {said}"
    );
    assert_eq!((found[0].line, found[0].file.as_deref()), (2, None), "on the second include line: {:?}", found[0]);
}

/// Each include gives its own address through the file's input, so the
/// two copies claim different paths and nothing is compared here.
#[test]
fn a_route_in_a_file_included_twice_with_a_wired_path_compiles() {
    let d = validate_with_files(
        "one = @include(\"door.weft\")\none.path = \"hooks/one\"\ntwo = @include(\"door.weft\")\ntwo.path = \"hooks/two\"\n",
        &[("door.weft", DOOR_WIRED)],
    );
    assert!(overlaps(&d).is_empty(), "each include gives its own path: {d:?}");
}

/// The Route is one file further down: `mid.weft` includes it once, and
/// the program includes `mid.weft` twice. That is still two copies of
/// the Route, and the line to change is the second include of `mid`.
#[test]
fn a_route_reached_twice_through_a_nested_include_is_refused() {
    let mid = "Group() -> (out: String) {\n  inner = @include(\"door.weft\")\n  self.out = inner.out\n}\n";
    let d = validate_with_files(
        "a = @include(\"mid.weft\")\nb = @include(\"mid.weft\")\n",
        &[("door.weft", DOOR_WRITTEN), ("mid.weft", mid)],
    );
    let found = overlaps(&d);
    assert_eq!(found.len(), 1, "one pair, one finding: {d:?}");
    let said = &found[0].message;
    assert!(said.contains("a.inner.door") && said.contains("b.inner.door"), "it names both places: {said}");
    assert_eq!((found[0].line, found[0].file.as_deref()), (2, None), "on the second include of mid: {:?}", found[0]);
}

/// The two places part inside an included file: `mid.weft` includes the
/// Route's file twice, and the program includes `mid.weft` once. The
/// line to change is the second include in `mid.weft`, so that is where
/// the finding sits.
#[test]
fn a_route_included_twice_inside_an_included_file_is_refused_there() {
    let mid = "Group() -> (out: String) {\n  one = @include(\"door.weft\")\n  two = @include(\"door.weft\")\n  self.out = one.out\n}\n";
    let d = validate_with_files("m = @include(\"mid.weft\")\n", &[("door.weft", DOOR_WRITTEN), ("mid.weft", mid)]);
    let found = overlaps(&d);
    assert_eq!(found.len(), 1, "one pair, one finding: {d:?}");
    let said = &found[0].message;
    assert!(said.contains("m.one.door") && said.contains("m.two.door"), "it names both places: {said}");
    assert_eq!(found[0].line, 3, "on the second include line in mid.weft: {:?}", found[0]);
    assert!(found[0].file.as_deref().is_some_and(|file| file.ends_with("mid.weft")), "in mid.weft: {:?}", found[0]);
}

/// Two different Routes that fight each other, in a file included twice.
/// That is three mistakes, each named once: each Route is served twice
/// (one finding per Route, on the second include), and the two Routes
/// collide (one finding, on the one written later, naming every place
/// of both).
#[test]
fn two_colliding_routes_in_a_file_included_twice_are_each_named_once() {
    let pair = "Group() -> (out: String) {\n  a = Route { path: \"cards/{id}\", method: \"GET\", auth: \"none\" }\n  b = Route { path: \"cards/{slug}\", method: \"GET\", auth: \"none\" }\n  self.out = a.method\n}\n";
    let d = validate_with_files(
        "one = @include(\"pair.weft\")\ntwo = @include(\"pair.weft\")\n",
        &[("pair.weft", pair)],
    );
    let found = overlaps(&d);
    assert_eq!(found.len(), 3, "each Route served twice, and the pair, each once: {d:?}");
    let on_the_include: Vec<&&Diagnostic> =
        found.iter().filter(|x| (x.line, x.file.as_deref()) == (2, None)).collect();
    assert_eq!(on_the_include.len(), 2, "both Routes' own duplicates sit on the second include: {d:?}");
    assert!(on_the_include.iter().any(|x| x.message.contains("one.a") && x.message.contains("two.a")), "{d:?}");
    assert!(on_the_include.iter().any(|x| x.message.contains("one.b") && x.message.contains("two.b")), "{d:?}");
    let pair_finding = found
        .iter()
        .find(|x| x.line == 3 && x.file.as_deref().is_some_and(|file| file.ends_with("pair.weft")))
        .unwrap_or_else(|| panic!("the pair sits on b, the one written later: {d:?}"));
    let said = &pair_finding.message;
    assert!(
        ["one.a", "two.a", "one.b", "two.b", "cards/{id}", "cards/{slug}"].iter().all(|part| said.contains(part)),
        "it names every place of both: {said}"
    );
}

/// A path each instance provides is compared at activation, where the
/// instance's value is known, so two includes of it are not refused here.
#[test]
fn an_instance_filled_route_in_a_file_included_twice_compiles() {
    let door = "Group() -> (out: String) {\n  door = Route { path: @instance_filled, method: \"POST\", auth: \"none\" }\n  self.out = door.method\n}\n";
    let d = validate_with_files(
        "one = @include(\"door.weft\")\ntwo = @include(\"door.weft\")\n",
        &[("door.weft", door)],
    );
    assert!(overlaps(&d).is_empty(), "each instance gives its own path: {d:?}");
}

/// A body no site calls serves nothing, so its Route claims nothing and
/// cannot collide with the program's own; a path in it that does not
/// parse is still reported, because the author wrote it.
#[test]
fn a_route_in_a_body_nothing_calls_claims_nothing_but_is_still_checked() {
    let lib = "Group() -> (out: String) {\n  same = Route { path: \"hooks/in\", method: \"POST\", auth: \"none\" }\n  bad = Route { path: \"a//b\", method: \"POST\", auth: \"none\" }\n  self.out = same.method\n}\n";
    let mut project = compile_with_files(
        "lib = @include(\"lib.weft\")\nmine = Route { path: \"hooks/in\", method: \"POST\", auth: \"none\" }\n",
        &[("lib.weft", lib)],
    );
    // Drop the only site, leaving its body uncalled.
    project.groups.retain(|group| !matches!(group.kind, weft_core::project::GroupKind::Call { .. }));
    let d = validate(&project, stdlib());
    assert!(overlaps(&d).is_empty(), "an uncalled body claims nothing: {d:?}");
    let invalid = d
        .iter()
        .find(|x| x.code.as_deref() == Some("route-path-invalid"))
        .unwrap_or_else(|| panic!("the uncalled body's bad path is still named: {d:?}"));
    assert!(invalid.file.as_deref().is_some_and(|file| file.ends_with("lib.weft")), "{invalid:?}");
}

// ── output_wired ─────────────────────────────────────────────────────────────

/// `count` is how many rows came BACK. A write with no `RETURNING`
/// answers none, so `count` is 0 on a statement that changed a hundred
/// rows, and a node gated on it never fires. It reads as "the write did
/// nothing" and it sends you hunting a bug that is not there.
///
/// The rule can only fire when somebody actually READS the port, which
/// is what `output_wired` is for: a program that ignores `count` is not
/// wrong and must not be shouted at.
#[test]
fn a_write_whose_count_is_read_must_return_its_rows() {
    let wired = parse_enrich(
        r#"
db = PostgresAccess
mark = PostgresExecuteQuery { query: "update cards set judged = true where judged = false" }
mark.account = db.access
seen = Debug
seen.data = mark.count
"#,
    );
    let said = format!("{:?}", errors(&validate(&wired, stdlib())));
    assert!(said.contains("RETURNING"), "it names the fix: {said}");
    assert!(said.contains("came BACK"), "it says what count actually counts: {said}");

    // The same statement with nobody reading `count` is an ordinary
    // write and says nothing.
    let ignored = parse_enrich(
        r#"
db = PostgresAccess
mark = PostgresExecuteQuery { query: "update cards set judged = true where judged = false" }
mark.account = db.access
"#,
    );
    assert!(errors(&validate(&ignored, stdlib())).is_empty());

    // And with RETURNING the number means what the reader thinks.
    let returning = parse_enrich(
        r#"
db = PostgresAccess
mark = PostgresExecuteQuery { query: "update cards set judged = true where judged = false returning id" }
mark.account = db.access
seen = Debug
seen.data = mark.count
"#,
    );
    assert!(errors(&validate(&returning, stdlib())).is_empty());
}

// ── container inputs that a node inside needs ────────────────────────────────

fn entry_program(src: &str, dir: &std::path::Path) -> Vec<Diagnostic> {
    let mut p = compile(src, uuid::Uuid::new_v4(), CompileFs::disk(dir)).expect("compile");
    enrich(&mut p, stdlib()).expect("enrich");
    validate(&p, stdlib())
}

fn unmet(d: &[Diagnostic]) -> Vec<&str> {
    d.iter().filter(|d| d.code.as_deref() == Some("required-port-unmet")).map(|d| d.message.as_str()).collect()
}

/// The report's repro: `g.b` is wired from nowhere, and inside it is
/// `f.y`, which `Format` needs. The group requires nothing of its own,
/// so the port inherits the requirement from the node it ends at.
#[test]
fn a_group_input_a_required_node_needs_must_be_connected() {
    let dir = tempfile::tempdir().unwrap();
    let src = "src = Text { value: \"hi\" }\n\
        g = Group(a: String, b: String) -> (out: String) {\n\
          f = Format(x: String, y: String) { template: \"{{x}} {{y}}\", x: self.a, y: self.b }\n\
          self.out = f.text\n\
        }\n\
        g.a = src.value\n\
        d = Debug { data: g.out }\n";
    let d = entry_program(src, dir.path());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains("'g.b'") && unmet[0].contains("'g.f.y'"), "{}", unmet[0]);

    let wired = src.replace("g.a = src.value\n", "g.a = src.value\ng.b = src.value\n");
    assert!(unmet_is_empty(&entry_program(&wired, dir.path())));
}

/// A default fills only an unwired input. Inside, `req.method` is wired
/// from `g.verb`, so when that port closes the request skips, default or
/// not, and the port is required.
#[test]
fn a_group_input_feeding_a_defaulted_input_must_be_connected() {
    let dir = tempfile::tempdir().unwrap();
    let src = "g = Group(verb: String) -> (out: Number) {\n\
          req = HttpRequest { url: \"http://x\", method: self.verb }\n\
          self.out = req.status\n\
        }\n\
        d = Debug { data: g.out }\n";
    let d = entry_program(src, dir.path());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains("'g.verb'") && unmet[0].contains("'g.req.method'"), "{}", unmet[0]);
}

fn unmet_is_empty(d: &[Diagnostic]) -> bool {
    unmet(d).is_empty()
}

/// A port nothing inside needs may stay unconnected: the closure flows
/// in and the optional input it reaches takes it like any closure.
#[test]
fn a_group_input_only_optional_inputs_read_may_stay_unconnected() {
    let dir = tempfile::tempdir().unwrap();
    let src = "g = Group(a: String) -> (out: String) {\n\
          f = Format(x?: String) { template: \"{{x}}\", x: self.a }\n\
          self.out = f.text\n\
        }\n\
        d = Debug { data: g.out }\n";
    assert!(unmet_is_empty(&entry_program(src, dir.path())));
}

/// The requirement is found through every boundary on the way: a group
/// inside a group, then the node.
#[test]
fn a_requirement_is_found_through_nested_groups() {
    let dir = tempfile::tempdir().unwrap();
    let src = "outer = Group(a: String) -> (out: String) {\n\
          inner = Group(b: String) -> (out: String) {\n\
            f = Format(y: String) { template: \"{{y}}\", y: self.b }\n\
            self.out = f.text\n\
          }\n\
          inner.b = self.a\n\
          self.out = inner.out\n\
        }\n\
        d = Debug { data: outer.out }\n";
    let d = entry_program(src, dir.path());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains("'outer.a'") && unmet[0].contains("'outer.inner.f.y'"), "{}", unmet[0]);
}

/// An include site is a container too: its port ends in the included
/// file, at whatever node there needs it.
#[test]
fn an_include_input_a_required_node_needs_must_be_connected() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("busy.weft"),
        "Group(chat: String) -> (out: String) {\n  f = Format(y: String) { template: \"{{y}}\", y: self.chat }\n  self.out = f.text\n}\n",
    ).unwrap();
    let src = "one = @include(\"busy.weft\")\nd = Debug { data: one.out }\n";
    let d = entry_program(src, dir.path());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains("'one.chat'"), "{}", unmet[0]);

    let wired = "one = @include(\"busy.weft\")\none.chat = Text { value: \"x\" }.value\nd = Debug { data: one.out }\n";
    assert!(unmet_is_empty(&entry_program(wired, dir.path())));
}

/// The same file opened on its own (the editor's view of it) is a
/// component: its root's inputs are its interface, which only an include
/// site can leave unconnected, so the file itself is clean. An internal
/// group's input still answers inside the file.
#[test]
fn a_component_root_input_is_the_include_sites_to_connect() {
    let busy = "Group(chat: String) -> (out: String) {\n  f = Format(y: String) { template: \"{{y}}\", y: self.chat }\n  self.out = f.text\n}\n";
    let d = validate(&parse_enrich(busy), stdlib());
    assert!(unmet_is_empty(&d), "{d:?}");

    let inner = "Group(chat: String) -> (out: String) {\n  g = Group(b: String) -> (out: String) {\n    f = Format(y: String) { template: \"{{y}}\", y: self.b }\n    self.out = f.text\n  }\n  self.out = g.out\n}\n";
    let d = validate(&parse_enrich(inner), stdlib());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains(".g.b'"), "{}", unmet[0]);

    // A component that itself includes a file: that file's body sits at
    // the top level beside the root and leaves it a component.
    use crate::rig::compile_with_mode;
    use weft_compiler::weft_compiler::IncludeMode;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("echo.weft"), "Group(v: String) -> (out: String) {\n  self.out = self.v\n}\n").unwrap();
    let nesting = "Group(chat: String) -> (out: String) {\n  e = @include(\"echo.weft\")\n  f = Format(y: String) { template: \"{{y}}\", y: self.chat }\n  e.v = f.text\n  self.out = e.out\n}\n";
    let mut p = compile_with_mode(nesting, uuid::Uuid::new_v4(), CompileFs::disk(dir.path()), IncludeMode::Full, COMPONENT)
        .expect("compile ok");
    enrich(&mut p, stdlib()).expect("enrich ok");
    let d = validate(&p, stdlib());
    assert!(unmet_is_empty(&d), "{d:?}");
}

/// A loop's port it neither iterates nor carries is walked through like
/// a group's.
#[test]
fn a_loop_input_a_required_node_needs_must_be_connected() {
    let dir = tempfile::tempdir().unwrap();
    let src = "items = Text { value: \"x\" }\n\
        l = Loop(items: List[String], prefix: String) -> (out: List[String | Null]) {\n\
          over: [\"items\"]\n\
          f = Format(p: String, i: String) { template: \"{{p}}{{i}}\", p: self.prefix, i: self.items }\n\
          self.out = f.text\n\
        }\n\
        l.items = [\"a\"]\n\
        d = Debug { data: l.out }\n";
    let d = entry_program(src, dir.path());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains("'l.prefix'"), "{}", unmet[0]);
}

/// A group port that is the only way a `@require_one_of` set inside can
/// be met is required too; wiring the other member lets it stay open.
#[test]
fn a_group_input_the_last_of_a_one_of_set_needs_must_be_connected() {
    let dir = tempfile::tempdir().unwrap();
    let src = "g = Group(a: String) -> (out: String) {\n\
          act = ExecPython(p?: String, q?: String, @require_one_of(p, q)) -> (out: String) {\n\
            code: \"return {'out': p or q}\"\n\
            p: self.a\n\
          }\n\
          self.out = act.out\n\
        }\n\
        d = Debug { data: g.out }\n";
    let d = entry_program(src, dir.path());
    let unmet = unmet(&d);
    assert_eq!(unmet.len(), 1, "{d:?}");
    assert!(unmet[0].contains("'g.a'") && unmet[0].contains("@require_one_of(p, q)"), "{}", unmet[0]);

    let other = src.replace("p: self.a\n", "p: self.a\n            q: \"x\"\n");
    assert!(unmet_is_empty(&entry_program(&other, dir.path())));
}

/// A value a loop makes on its own (`index`) is a value: the other
/// member of the set gets it, so the loop's port may stay unconnected.
#[test]
fn a_one_of_member_fed_by_the_loop_index_is_fed() {
    let dir = tempfile::tempdir().unwrap();
    let src = "l = Loop(items: List[String], k: String) -> (out: List[String | Null]) {\n\
          over: [\"items\"]\n\
          act = ExecPython(p?: String, q?: Number, @require_one_of(p, q)) -> (out: String) {\n\
            code: \"return {'out': 'x'}\"\n\
            p: self.k\n\
            q: self.index\n\
          }\n\
          self.out = act.out\n\
        }\n\
        l.items = [\"a\"]\n\
        d = Debug { data: l.out }\n";
    assert!(unmet_is_empty(&entry_program(src, dir.path())));
}

/// A connection gating two chains links them too: eight and seven plus the
/// connection node is one part of sixteen, and warns.
#[test]
fn a_connection_node_links_the_chains_it_gates() {
    let src = format!(
        "\ngate = PostgresAccess\n{}{}",
        chain("a", 8, Some("gate.access")).trim_start_matches('\n'),
        chain("b", 7, Some("gate.access")).trim_start_matches('\n')
    );
    let d = validate(&parse_enrich(&src), stdlib());
    assert_eq!(level_warnings(&d).len(), 1, "one part of 16 with the connection node: {d:?}");
}

/// A provider's model counts as given whether it is written on the node
/// or wired in; only a node with neither is told it has no model.
#[test]
fn a_wired_model_is_a_model() {
    use weft_compiler::validate::{validate_with_mode, ValidationMode};
    let no_model = |src: &str| {
        validate_with_mode(&parse_enrich(src), stdlib(), ValidationMode::Runtime)
            .into_iter()
            .any(|d| d.message.contains("has no model"))
    };
    assert!(!no_model("m = Text { value: \"openai/gpt-5\" }\np = OpenRouterModel { model: m.value }\n"));
    assert!(!no_model("p = OpenRouterModel { model: \"openai/gpt-5\" }\n"));
    assert!(no_model("p = OpenRouterModel\n"));
}

/// A cron expression is checked while it is typed: five fields (the
/// minute-first cron) is refused naming the six-field shape, and six or
/// seven (a year) pass.
#[test]
fn a_five_field_cron_is_refused_as_it_is_typed() {
    let refused = |cron: &str| {
        validate(&parse_enrich(&format!("c = Cron {{ cron: \"{cron}\" }}\n")), stdlib())
            .into_iter()
            .any(|d| d.message.contains("needs six fields"))
    };
    assert!(refused("0 3 * * *"));
    assert!(!refused("0 0 3 * * *"));
    assert!(!refused("0 0 3 * * * 2027"));
}


/// An included file's page has no header of its own in any file, so a
/// crowded one warns on its first item instead of crashing the checker
/// looking for one.
#[test]
fn a_crowded_included_file_warns_on_its_first_item() {
    let dir = tempfile::tempdir().unwrap();
    let mut body = String::from("Group(seed: String) -> (out: String) {\n");
    body.push_str("  t0 = Debug { data: self.seed }\n");
    for i in 1..16 {
        body.push_str(&format!("  t{i} = Debug {{ data: t{}.data }}\n", i - 1));
    }
    body.push_str("  self.out = t15.data\n}\n");
    std::fs::write(dir.path().join("crowd.weft"), body).unwrap();
    let mut project = compile(
        "c = @include(\"crowd.weft\")\nc.seed = \"go\"\n",
        uuid::Uuid::new_v4(),
        CompileFs::disk(dir.path()),
    )
    .expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    let d = validate(&project, stdlib());
    let warned = level_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert!(warned[0].message.contains("this included file holds 16 items"), "{}", warned[0].message);
}

/// An `Infra` input takes only the handle an infra node emits: the
/// bridge's own handle wires clean, a URL string off a wire is a type
/// error, and a written URL is refused because no person can write a
/// handle.
#[test]
fn an_infra_input_takes_only_an_infra_handle() {
    let project = parse_enrich(
        r#"
whatsapp = BaileyBridge
send = BaileySend { to: "49151", message: "hi" }
send.bridge = whatsapp.bridge
"#,
    );
    let d = validate(&project, stdlib());
    assert!(errors(&d).is_empty(), "the bridge's handle wires clean, got {:?}", errors(&d));

    let project = parse_enrich(
        r#"
url = Text { value: "http://bridge:8090" }
send = BaileySend { to: "49151", message: "hi" }
send.bridge = url.value
"#,
    );
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"type-mismatch"), "a String into an Infra input must be refused: {d:?}");

    let project = parse_enrich(
        r#"
send = BaileySend { bridge: "http://bridge:8090", to: "49151", message: "hi" }
"#,
    );
    let d = validate(&project, stdlib());
    let hit = d.iter().find(|e| e.code.as_deref() == Some("input-accepts"));
    assert!(hit.is_some_and(|e| e.message.contains("`bridge` accepts: wire")), "a written URL must be refused: {d:?}");
}

/// An input the metadata calls optional is optional while unwired (no
/// `required-port-unmet`), and counts as required once wired (no
/// `run-undecided`: a closed wire skips the node).
#[test]
fn an_optional_input_is_optional_unwired_and_required_wired() {
    let unwired = parse_enrich("\nsvc = Text { value: \"x\" }\ns = StartInfra { node: \"svc\" }\n");
    let d = validate(&unwired, stdlib());
    assert!(!codes(&d).contains(&"required-port-unmet"), "{d:?}");

    let wired = parse_enrich("\nid = Text { value: \"ada\" }\ns = StartInfra { node: \"svc\" }\ns.instance = id.value\n");
    let d = validate(&wired, stdlib());
    assert!(!codes(&d).contains(&"required-port-unmet"), "{d:?}");
    assert!(!codes(&d).contains(&"run-undecided"), "a closed wire on `instance` skips the node: {d:?}");

    // Written `?`, the wire no longer decides when it runs.
    let written_optional = parse_enrich("\nid = Text { value: \"ada\" }\ns = StartInfra(instance?: String) { node: \"svc\" }\ns.instance = id.value\n");
    let d = validate(&written_optional, stdlib());
    assert!(codes(&d).contains(&"run-undecided"), "{d:?}");
}

// ── not-camel-case ───────────────────────────────────────────────────────────

fn casing_warnings(d: &[Diagnostic]) -> Vec<&Diagnostic> {
    d.iter().filter(|x| x.code.as_deref() == Some("not-camel-case")).collect()
}

/// A snake_case node name warns once, on its own line, naming the
/// spelling that fits; the program still builds.
#[test]
fn a_snake_case_node_name_warns_with_the_fix() {
    let d = validate(&parse_enrich("\nhit_body = Text { value: \"x\" }\nout = Debug { data: hit_body.value }\n"), stdlib());
    let warned = casing_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert_eq!(warned[0].severity, Severity::Warning);
    assert_eq!(warned[0].message, "node 'hit_body' is not camelCase: write 'hitBody'");
    assert_eq!(warned[0].line, 2, "on the declaration: {warned:?}");
}

/// A port a header declares is the author's: a snake_case one warns on
/// a node and on a group, once per name even when both sides declare it,
/// and so do the group's and loop's own names.
#[test]
fn a_snake_case_declared_port_warns_with_the_fix() {
    let d = validate(
        &parse_enrich(
            r#"
py = ExecPython(ttl_days: Number) -> (ttl_days: Number) { code: "return {'ttl_days': ttl_days}", ttl_days: 1 }
work_stage = Group(raw_text: String) -> (out: String) {
  t = Text { value: "x" }
  self.out = t.value
}
work_stage.raw_text = "hi"
"#,
        ),
        stdlib(),
    );
    let mut messages: Vec<&str> = casing_warnings(&d).iter().map(|x| x.message.as_str()).collect();
    messages.sort();
    assert_eq!(
        messages,
        vec![
            "group 'work_stage' is not camelCase: write 'workStage'",
            "port 'raw_text' is not camelCase: write 'rawText'",
            "port 'ttl_days' is not camelCase: write 'ttlDays'",
        ],
        "{d:?}"
    );
    let loop_d = validate(
        &parse_enrich(
            r#"
each_item = Loop(the_items: List[String]) -> (results: List[String | Null]) {
  parallel: true
  over: ["the_items"]
  d = Debug { data: self.the_items }
  self.results = d.data
}
each_item.the_items = ["a"]
"#,
        ),
        stdlib(),
    );
    let mut loop_messages: Vec<&str> = casing_warnings(&loop_d).iter().map(|x| x.message.as_str()).collect();
    loop_messages.sort();
    assert_eq!(
        loop_messages,
        vec![
            "loop 'each_item' is not camelCase: write 'eachItem'",
            "port 'the_items' is not camelCase: write 'theItems'",
        ],
        "{loop_d:?}"
    );
}

/// Silent on what the author did not write or spelled right: camelCase
/// names and ports, a node type's own ports, the gates, the ids the
/// compiler mints for groups, loops and inline expressions.
#[test]
fn camel_case_catalog_ports_gates_and_generated_ids_do_not_warn() {
    let d = validate(
        &parse_enrich(
            r#"
hitBody = Text { value: "x" }
llm = LlmInference { prompt: Text { value: "hi" }.value }
work = Group(rawText: String, _should_flow: Boolean) -> (out: String) {
  inner = Debug { data: Text { value: "y" }.value }
  self.out = inner.data
}
work.rawText = hitBody.value
work._should_flow = true
each = Loop(items: List[String]) -> (results: List[String | Null]) {
  parallel: true
  over: ["items"]
  d = Debug { data: self.items }
  self.results = d.data
}
each.items = ["a"]
"#,
        ),
        stdlib(),
    );
    assert!(casing_warnings(&d).is_empty(), "{d:?}");
}

/// A node type's own ports are the catalog's to spell: a project node
/// whose input is snake_case warns in the catalog, on its own
/// metadata.json, and never on the program nodes that use it, whether
/// they set the input in the body or narrow it in a header.
#[test]
fn a_node_types_own_snake_case_input_is_the_catalogs_warning_not_the_programs() {
    let nodes = tempfile::tempdir().unwrap();
    let shout = nodes.path().join("shout");
    std::fs::create_dir_all(&shout).unwrap();
    std::fs::write(
        shout.join("metadata.json"),
        r#"{"type": "Shout", "label": "Shout", "description": "d",
            "inputs": [{"name": "user_name", "type": "String"}],
            "outputs": [{"name": "out", "type": "String"}]}"#,
    )
    .unwrap();
    std::fs::write(shout.join("mod.rs"), "// impl\n").unwrap();
    let stdlib = stdlib_root().expect("stdlib root");
    let catalog = FsCatalog::discover_roots(&[stdlib.as_path(), nodes.path()]).expect("catalog");
    assert!(
        catalog.warnings().iter().any(|w| w.message.contains("input 'user_name' is not camelCase")),
        "the catalog owns the warning: {:?}",
        catalog.warnings()
    );

    use crate::rig::compile_with_mode;
    use weft_compiler::weft_compiler::IncludeMode;
    let source = r#"
first = Shout { user_name: "ada" }
second = Shout(user_name: String) -> (out: String) { user_name: "bob" }
d = Debug { data: first.out }
e = Debug { data: second.out }
"#;
    let mut project = compile_with_mode(source, uuid::Uuid::new_v4(), CompileFs::none(), IncludeMode::Full, COMPONENT)
        .expect("compile ok");
    enrich(&mut project, &catalog).expect("enrich ok");
    let d = validate(&project, &catalog);
    assert!(casing_warnings(&d).is_empty(), "{d:?}");
}

/// An included file's names are checked once, on that file's own lines,
/// however many sites call it: the site's ports are the file's, and the
/// body's id (its path) is not a name anyone wrote.
#[test]
fn an_included_file_is_checked_once_on_its_own_lines() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("clean_text.weft"),
        "Group(raw_text: String) -> (out: String) {\n  t = Text { value: \"x\" }\n  self.out = t.value\n}\n",
    )
    .unwrap();
    let mut project = compile(
        "first = @include(\"clean_text.weft\")\nfirst.raw_text = \"a\"\nsecond = @include(\"clean_text.weft\")\nsecond.raw_text = \"b\"\n",
        uuid::Uuid::new_v4(),
        CompileFs::disk(dir.path()),
    )
    .expect("compile ok");
    enrich(&mut project, stdlib()).expect("enrich ok");
    let d = validate(&project, stdlib());
    let warned = casing_warnings(&d);
    assert_eq!(warned.len(), 1, "{d:?}");
    assert_eq!(warned[0].message, "port 'raw_text' is not camelCase: write 'rawText'");
    assert!(
        warned[0].file.as_deref().is_some_and(|f| f.ends_with("clean_text.weft")) && warned[0].line == 1,
        "on the included file's header: {warned:?}"
    );
}

/// A node whose added ports are named after outside data
/// (`addedPortsAreDataKeys`) keeps that data's spelling: a body's
/// `user_id` key is the port `user_id`, and nothing warns. The node's
/// own name is still the author's, and still checked.
#[test]
fn ports_named_after_outside_data_do_not_warn() {
    let d = validate(
        &parse_enrich("\nbody_out = JsonObject(user_id: String) { user_id: \"42\" }\nout = Debug { data: body_out.object }\n"),
        stdlib(),
    );
    let messages: Vec<&str> = casing_warnings(&d).iter().map(|x| x.message.as_str()).collect();
    assert_eq!(messages, vec!["node 'body_out' is not camelCase: write 'bodyOut'"], "{d:?}");
}

/// A port made by writing a key in a node's body is the author's name
/// too, and warns like a header port; a catalog setting written in the
/// body (`code`) is the node type's and does not.
#[test]
fn a_snake_case_input_made_by_a_body_key_warns() {
    let d = validate(&parse_enrich("\npy = ExecPython { code: \"return {}\", user_id: 3 }\n"), stdlib());
    let messages: Vec<&str> = casing_warnings(&d).iter().map(|x| x.message.as_str()).collect();
    assert_eq!(messages, vec!["port 'user_id' is not camelCase: write 'userId'"], "{d:?}");
}

/// The subjects of the one error with `code`, sorted (a cycle's order is
/// the walk's, not the author's).
fn subjects_of(d: &[Diagnostic], code: &str) -> Vec<String> {
    let hits: Vec<&Diagnostic> = errors(d).into_iter().filter(|e| e.code.as_deref() == Some(code)).collect();
    assert_eq!(hits.len(), 1, "one {code} expected: {d:?}");
    let mut subjects = hits[0].subjects.clone();
    subjects.sort();
    subjects
}

/// Closes `from.value -> to.value` by hand (no syntax lowers to a back edge).
fn wire_back(project: &mut weft_core::ProjectDefinition, from: &str, to: &str) {
    project.edges.push(weft_core::project::Edge {
        id: format!("{from}->{to}"),
        source: from.into(),
        target: to.into(),
        source_handle: Some("value".into()),
        target_handle: Some("value".into()),
        path: Vec::new(),
        via: Vec::new(),
        span: None,
        source_file: None,
    });
}

/// Each finding names the parts a cut has to keep to hit it: the node for
/// a value on a node, both ends for a wire, the loop (never its boundary
/// node) for a loop's config, and every node on a cycle.
#[test]
fn every_error_names_the_parts_it_is_about() {
    use weft_core::weft_type::{WeftPrimitive, WeftType};

    // A node: a written gate that is not a Boolean.
    let project = parse_enrich("\nt = Text { value: \"ok\", _should_flow: 3 }\n");
    assert_eq!(subjects_of(&validate(&project, stdlib()), "gate-not-boolean"), vec!["t"]);

    // A wire: a cut keeping only one end does not carry it.
    let mut project = parse_enrich("\none = Text { value: \"x\" }\nout = Debug\nout.data = one.value\n");
    project.nodes.iter_mut().find(|n| n.id == "one").unwrap().outputs[0].port_type = WeftType::primitive(WeftPrimitive::Number);
    project.nodes.iter_mut().find(|n| n.id == "out").unwrap().inputs[0].port_type = WeftType::primitive(WeftPrimitive::String);
    assert_eq!(subjects_of(&validate(&project, stdlib()), "type-mismatch"), vec!["one", "out"]);

    // A loop: its config sits on its `LoopIn`, and the finding names the loop.
    let (project, _) = parse_enrich_lenient("\nmy = Loop() -> () {\n    parallel: false\n    p = Text { value: \"x\" }\n}\n");
    let loop_id = project
        .groups
        .iter()
        .find(|g| matches!(g.kind, weft_core::project::GroupKind::Loop { .. }))
        .expect("the loop")
        .id
        .clone();
    assert_eq!(subjects_of(&validate(&project, stdlib()), "loop-unbounded-no-termination"), vec![loop_id]);

    // A cycle: wrong only with every node on it kept, and `c`, which only
    // reads from the cycle, is not on it.
    let mut project = parse_enrich("\na = Text { value: \"x\" }\nb = Text\nb.value = a.value\nc = Debug\nc.data = b.value\n");
    wire_back(&mut project, "b", "a");
    assert_eq!(subjects_of(&validate(&project, stdlib()), "graph-cycle"), vec!["a", "b"]);
}

/// No validate check is about the program as a whole: in a program broken
/// several ways at once, every error names the parts it is about.
#[test]
fn no_error_of_a_broken_program_is_about_the_whole_program() {
    use weft_core::weft_type::{WeftPrimitive, WeftType};
    let mut project = parse_enrich(
        r#"
a = Text { value: "x" }
b = Text
b.value = a.value
one = Text { value: "x" }
out = Debug
out.data = one.value
t = Text { value: "ok", _should_flow: 3 }
f = FetchToStorage { url: "https://x.com/b" }
f.url = a.value
sink = Debug
sink.data = f.file
"#,
    );
    wire_back(&mut project, "b", "a");
    project.nodes.iter_mut().find(|n| n.id == "one").unwrap().outputs[0].port_type = WeftType::primitive(WeftPrimitive::Number);
    project.nodes.iter_mut().find(|n| n.id == "out").unwrap().inputs[0].port_type = WeftType::primitive(WeftPrimitive::String);
    let d = validate(&project, stdlib());
    for code in ["graph-cycle", "type-mismatch", "gate-not-boolean", "double-driven-port"] {
        assert!(codes(&d).contains(&code), "{code} expected: {d:?}");
    }
    let ids: Vec<&str> = project.nodes.iter().map(|n| n.id.as_str()).chain(project.groups.iter().map(|g| g.id.as_str())).collect();
    for e in errors(&d) {
        assert!(!e.subjects.is_empty(), "an error with no subjects: {e:?}");
        assert!(e.subjects.iter().all(|s| ids.contains(&s.as_str())), "a subject that is no part: {e:?}");
    }
}

/// A `?` on a container's port that passes through is refused: a group's,
/// and a loop's that it neither iterates nor carries. On a port the loop
/// iterates, the `?` keeps its meaning.
#[test]
fn a_question_mark_on_a_port_that_passes_through_is_refused() {
    let project = parse_enrich(
        r#"
g = Group(x?: String) {
  d = Debug {}
  d.data = self.x
}
each = Loop(items?: List[String], prefix?: String) -> (results: List[String | Null]) {
  over: ["items"]
  t = Text {}
  t.value = self.items
  self.results = t.value
}
"#,
    );
    let d = validate(&project, stdlib());
    let refused: Vec<&str> = d.iter()
        .filter(|e| e.code.as_deref() == Some("optional-pass-through-port"))
        .map(|e| e.message.as_str())
        .collect();
    assert_eq!(refused.len(), 2, "{d:#?}");
    assert!(refused.iter().any(|m| m.contains("'x'") && m.contains("group 'g'")), "{refused:#?}");
    assert!(refused.iter().any(|m| m.contains("'prefix'") && m.contains("loop 'each'")), "{refused:#?}");
}

/// A loop's output is read from outside the loop, as a group's is: read by
/// the loop's name from anywhere inside it (a node in its body, a group in
/// it, a loop nested in it, a carried port), the line is refused once.
#[test]
fn a_loops_own_output_is_not_read_from_inside_it() {
    for (source, port) in [
        (r#"
each = Loop(items: List[String]) -> (results: List[String | Null]) {
  over: ["items"]
  t = Text { value: self.items }
  self.results = t.value
  peek = Debug { data: each.results }
}
each.items = ["a"]
"#, "results"),
        (r#"
each = Loop(items: List[String]) -> (results: List[String | Null]) {
  over: ["items"]
  self.results = self.items
  g = Group() {
    peek = Debug { data: each.results }
  }
}
each.items = ["a"]
"#, "results"),
        (r#"
outer = Loop(items: List[String]) -> (results: List[String | Null]) {
  over: ["items"]
  self.results = self.items
  inner = Loop(xs: List[String]) -> (rs: List[String | Null]) {
    over: ["xs"]
    self.rs = self.xs
    peek = Debug { data: outer.results }
  }
  inner.xs = ["a"]
}
outer.items = ["a"]
"#, "results"),
        (r#"
each = Loop(items: List[String], acc: String) -> (results: List[String | Null], acc: String) {
  over: ["items"]
  carry: ["acc"]
  t = Text { value: self.items }
  self.results = t.value
  self.acc = t.value
  peek = Debug { data: each.acc }
}
each.items = ["a"]
each.acc = ""
"#, "acc"),
    ] {
        let d = validate(&parse_enrich(source), stdlib());
        let found: Vec<&str> = errors(&d).iter().map(|e| e.message.as_str()).collect();
        assert_eq!(found.len(), 1, "{source}\n{d:#?}");
        assert!(found[0].contains(&format!("'self.{port}' is an output of")), "{source}\n{d:#?}");
    }
}


// ─── Secret[T] ──────────────────────────────────────────────────────────────

/// A secret stays sealed on its way: wired into a port that takes its
/// value plain, it is a type mismatch saying the receiving node must take
/// the secret and reveal it; into a port that takes it, it is clean.
#[test]
fn a_secret_wired_into_a_plain_port_says_to_take_it_and_reveal_it() {
    let refused = parse_enrich(r#"
s = ExecPython() -> (token: Secret[String]) { code: "x" }
t = ExecPython(n: String) -> (r: String) { code: "x" }
t.n = s.token
"#);
    let d = validate(&refused, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("type-mismatch")).expect("type-mismatch");
    assert!(m.message.contains("must take Secret[String]") && m.message.contains("reveal it"), "{}", m.message);

    let clean = parse_enrich(r#"
s = ExecPython() -> (token: Secret[String]) { code: "x" }
t = ExecPython(n: String | Secret[String]) -> (r: String) { code: "x" }
t.n = s.token
"#);
    assert!(!codes(&validate(&clean, stdlib())).contains(&"type-mismatch"));
}

/// A wire's key path never steps into a secret: what flows is its marker.
#[test]
fn a_path_into_a_secret_is_refused() {
    let project = parse_enrich(r#"
s = ExecPython() -> (out: { session: Secret[{ token: String }] }) { code: "x" }
t = ExecPython(n: String) -> (r: String) { code: "x" }
t.n = s.out.session.token
"#);
    let d = validate(&project, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("deref-path")).expect("deref-path");
    assert!(m.message.contains("stays sealed on its way"), "{}", m.message);
}

/// Only a node makes a secret: a value written on a secret port, a
/// secret's marker written anywhere, and a Cast into a secret are each
/// refused naming who makes one.
#[test]
fn a_program_never_writes_a_secret() {
    let plain = parse_enrich(r#"
t = ExecPython(n: Secret[String]) -> (r: String) { code: "x", n: "hunter2" }
"#);
    let d = validate(&plain, stdlib());
    assert!(d.iter().any(|x| x.message.contains("ctx.secret")), "{d:?}");

    let marker = parse_enrich(r#"
t = ExecPython(n: JsonDict) -> (r: String) { code: "x", n: { "__weft_secret__": { "secretId": "00000000-0000-0000-0000-000000000001" } } }
"#);
    let d = validate(&marker, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("secret-literal")).expect("secret-literal");
    assert!(m.message.contains("ctx.secret"), "{}", m.message);

    let cast = parse_enrich(r#"
src = Text { value: "x" }
c = Cast() -> (value: Secret[String])
c.value = src.value
t = ExecPython(n: Secret[String]) -> (r: String) { code: "x" }
t.n = c.value
"#);
    let d = validate(&cast, stdlib());
    let m = d.iter().find(|x| x.code.as_deref() == Some("cast-not-allowed")).expect("cast-not-allowed");
    assert!(m.message.contains("ctx.secret"), "{}", m.message);
}

/// An instance's value comes from outside every run, so a field holding a
/// secret cannot be `@instance_filled`.
#[test]
fn an_instance_filled_secret_is_refused() {
    let project = parse_enrich(r#"
t = ExecPython(n: Secret[String]) -> (r: String) { code: "x", n: @instance_filled }
"#);
    let d = validate(&project, stdlib());
    assert!(codes(&d).contains(&"instance-filled-secret"), "{d:?}");
}

/// A loop output nothing inside writes could only gather nulls: refused,
/// naming the port. Written, it builds.
#[test]
fn a_loop_output_nothing_inside_writes_is_refused() {
    let build = |inside: &str| {
        let mut project = compile(
            &format!(
                "t = ExecPython() -> (items: List[String]) {{ code: \"x\" }}\n\
                 l = Loop(items: List[String]) -> (res: List[String | Null]) {{\n  over: [\"items\"]\n  {inside}\n}}\n\
                 l.items = t.items\nout = Debug\nout.data = l.res\n"
            ),
            uuid::Uuid::new_v4(),
            CompileFs::none(),
        )
        .expect("compile ok");
        enrich(&mut project, stdlib()).expect("enrich ok");
        validate(&project, stdlib())
    };
    let unwritten = build("d = Debug\n  d.data = self.items");
    let refusal = unwritten
        .iter()
        .find(|d| d.code.as_deref() == Some("loop-output-unwritten"))
        .unwrap_or_else(|| panic!("refused: {unwritten:?}"));
    assert!(refusal.message.contains("`self.res`"), "{}", refusal.message);
    assert!(!codes(&build("self.res = self.items")).contains(&"loop-output-unwritten"));
}

// ── private addresses the program writes ─────────────────────────────────────

/// A private address written in the program opens for it as if it were
/// listed, exact host and port, wherever it is written: a node's setting,
/// a list or an object inside one, a group's input. A public-looking
/// name, a bare host, a sentence naming one, a template, a metadata
/// address and a field each instance fills open nothing.
#[test]
fn a_private_address_the_program_writes_opens_for_it() {
    let mut project = parse_enrich(
        r#"
local = CustomProvider { baseUrl: "http://localhost:11434/v1", model: "llama3", name: "Ollama" }
home = HttpRequest { url: "http://nas.local/files", headers: { "X-From": "http://192.168.1.20:9000/me" } }
other = HttpRequest { url: "http://127.0.0.1:14111/p/other/ask" }
public = HttpRequest { url: "https://models.example/v1" }
cloud = HttpRequest { url: "http://metadata.google.internal/computeMetadata/v1" }
numbers = HttpRequest { url: "http://169.254.169.254/latest" }
bare = Text { value: "localhost:5432" }
no_port = Text { value: "nas.lan" }
ratio = Text { value: "16:9" }
words = Text { value: "open http://localhost:3000 to see it" }
built = Format(host: String) { template: "http://{{host}}:8000/api" }
built.host = "nas"
bare_words = Text { value: "open localhost:3001 to see it" }
theirs = RssFeed { feedUrl: @instance_filled }
work = Group(url: String) -> (out: String) {
  t = Text { value: self.url }
  self.out = t.value
}
work.url = "http://[::1]:8080/x"
"#,
    );
    project.defaults.private_hosts = vec!["localhost:11434".into(), "db.example".into()];
    project.open_written_hosts();
    assert_eq!(
        project.defaults.private_hosts,
        ["localhost:11434", "db.example", "127.0.0.1:14111", "192.168.1.20:9000", "[::1]:8080", "localhost:5432", "nas.local:80"],
        "what weft.toml lists stays first, and nothing is listed twice"
    );
}

/// An address no setting opens warns where it is written; every other
/// private address the program writes is open, so none of those does.
#[test]
fn a_metadata_address_written_in_the_program_warns() {
    let d = validate(
        &parse_enrich(
            r#"
a = HttpRequest { url: "http://169.254.169.254/latest" }
b = HttpRequest { url: "http://metadata.google.internal/x" }
c = HttpRequest { url: "http://localhost:3000/x" }
d = Text { value: "169.254.169.254:80" }
"#,
        ),
        stdlib(),
    );
    let warned: Vec<_> = d.iter().filter(|x| x.code.as_deref() == Some("never-reached-address")).collect();
    assert_eq!(warned.iter().map(|x| (x.line, x.severity)).collect::<Vec<_>>(), [(2, Severity::Warning), (3, Severity::Warning), (5, Severity::Warning)], "{d:?}");
    assert!(warned[0].message.contains("'a.url' names '169.254.169.254:80'"), "{}", warned[0].message);
}

/// The costs of an instance read page by page in a program: a page's
/// `next` is what the next read's `after` takes, null included, straight
/// or carried around a loop from an unset start.
#[test]
fn a_costs_page_feeds_the_next_read() {
    let d = validate(
        &parse_enrich(
            r#"
who = Text { value: "ada" }
first = InstanceCosts { instance: "ada", limit: 200 }
second = InstanceCosts { instance: "ada", limit: 200 }
second.after = first.next

pages = Loop(instance: String, mark?: { startedAt: Number, run: String, seq: Number, idx: Number } | Null) -> (mark: { startedAt: Number, run: String, seq: Number, idx: Number } | Null) {
  carry: ["mark"]
  maxIters: 50
  page = InstanceCosts(after?: { startedAt: Number, run: String, seq: Number, idx: Number } | Null) { instance: self.instance, limit: 200 }
  page.after = self.mark
  self.mark = page.next
}
pages.instance = who.value
"#,
        ),
        stdlib(),
    );
    let errors: Vec<_> = d.iter().filter(|x| x.severity == Severity::Error).collect();
    assert!(errors.is_empty(), "{errors:?}");
}

// ── _retry ───────────────────────────────────────────────────────────────────

const CALL: &str = "call = HttpRequest { url: \"https://example.com\", method: \"GET\"";

/// `_retry` is the number of extra tries, or a record that also says the
/// longest wait. Anything else is refused where it is written, with what
/// it takes; `0` says to leave it out.
#[test]
fn retry_is_a_number_of_extra_tries_or_a_record() {
    for (written, times, longest) in [("3", 3, 300), ("{ \"times\": 2, \"longestWaitSecs\": 600 }", 2, 600)] {
        let project = parse_enrich(&format!("{CALL}, _retry: {written} }}\n"));
        let policy = project.nodes[0].retry().expect("it reads").expect("it is set");
        assert_eq!((policy.times, policy.longest_wait_secs), (times, longest), "{written}");
        let d = validate(&project, stdlib());
        assert!(!codes(&d).iter().any(|code| code.starts_with("retry-")), "{written}: {d:?}");
    }
    for (written, says) in [
        ("0", "leave `_retry` out"),
        ("11", "from 1 to 10"),
        ("\"often\"", "the number of extra tries"),
        ("{ \"tries\": 2 }", "'tries' is not a field"),
        ("{ \"times\": 2, \"longestWaitSecs\": 0 }", "`longestWaitSecs` must be"),
        ("@instance_filled", "one value for every instance and cannot be `@instance_filled`"),
    ] {
        let (_, errs) = parse_enrich_lenient(&format!("{CALL}, _retry: {written} }}\n"));
        assert!(errs.iter().any(|e| e.message.contains(says)), "`_retry: {written}` is refused saying '{says}': {errs:?}");
    }
}

/// `_retry` goes on a node. A group or a loop is told to put it on the
/// node inside, whether it is written in the braces or on the name.
#[test]
fn retry_on_a_group_or_a_loop_says_where_it_goes() {
    for source in [
        "g = Group(x: String) -> (y: String) {\n  _retry: 3\n  self.y = self.x\n}\n",
        "g = Group(x: String) -> (y: String) {\n  self.y = self.x\n}\ng._retry = 3\n",
        "my = Loop(items: List[String]) -> (results: List[String | Null]) {\n  over: [\"items\"]\n  _retry: 3\n  self.results = self.items\n}\n",
    ] {
        let (_, errs) = parse_enrich_lenient(source);
        assert!(
            errs.iter().any(|e| {
                e.message.ends_with(
                    "is a group, a loop or an included file, and `_retry` goes on a node: trying a whole group again would \
                     run again every node in it that already worked. Write `_retry` on the node inside it whose service can \
                     be busy (`_retry: 3` in that node's braces)",
                )
            }),
            "{source}: {errs:?}"
        );
    }
}

/// `_retry` is refused, with what to do instead, on a node a second run
/// is never right for: a trigger, an infra node, a node that answers its
/// run's caller, and a node whose metadata says it calls no service.
#[test]
fn retry_is_refused_where_a_second_run_is_never_right() {
    for (source, why) in [
        ("t = Text { value: \"x\", _retry: 3 }\n", "its metadata.json says it calls no service (`features.pure`)"),
        ("r = Route { path: \"/x\", _retry: 3 }\n", "it is a trigger"),
        ("db = PostgresDatabase { _retry: 3 }\n", "it is an infra node"),
        ("r = Reply { _retry: 3 }\n", "it answers its run's caller"),
    ] {
        let (project, _) = parse_enrich_lenient(source);
        let d = validate(&project, stdlib());
        let refused: Vec<&Diagnostic> = d.iter().filter(|x| x.code.as_deref() == Some("retry-refused")).collect();
        assert_eq!(refused.len(), 1, "{source}: {d:?}");
        assert!(refused[0].message.contains(why) && refused[0].severity == Severity::Error, "{}", refused[0].message);
    }
}

/// The stdlib with every node's own libraries replaced by one that reaches
/// outside.
struct AllReachOutside;

impl weft_core::node::MetadataCatalog for AllReachOutside {
    fn lookup(&self, node_type: &str) -> Option<&weft_core::node::NodeMetadata> {
        weft_core::node::MetadataCatalog::lookup(stdlib(), node_type)
    }
    fn all(&self) -> Vec<&weft_core::node::NodeMetadata> {
        weft_core::node::MetadataCatalog::all(stdlib())
    }
    fn own_ways_outside(&self, _node_type: &str) -> Vec<String> {
        vec!["smtp-thing".into()]
    }
}

/// A node with a library weft does not see through takes `_retry` once
/// its metadata says what it does there is declared, or safe twice; until
/// then the refusal names the library and the lines to add.
#[test]
fn retry_waits_for_a_node_with_its_own_library_to_say_what_it_does() {
    let refusals = |features: fn(&mut weft_core::node::NodeFeatures)| -> Vec<String> {
        let mut project = parse_enrich(&format!("{CALL}, _retry: 3 }}\n"));
        project.nodes[0].features.declares_outside_work = false;
        features(&mut project.nodes[0].features);
        validate(&project, &AllReachOutside)
            .into_iter()
            .filter(|d| d.code.as_deref() == Some("retry-refused"))
            .map(|d| d.message)
            .collect()
    };
    let refused = refusals(|_| {});
    assert_eq!(refused.len(), 1, "{refused:?}");
    for says in ["`smtp-thing`", "`\"declaresOutsideWork\": true`", "ctx.done_outside", "`\"safeToRepeat\": true`"] {
        assert!(refused[0].contains(says), "{says}: {}", refused[0]);
    }
    assert!(refusals(|features| features.declares_outside_work = true).is_empty());
    assert!(refusals(|features| features.safe_to_repeat = true).is_empty());
}

/// The nodes people reach for with `_retry` take it.
#[test]
fn the_common_calling_nodes_take_retry() {
    for ty in ["HttpRequest", "LlmInference", "LlmInferenceJson", "LlmStream", "LlmEmbed", "SlackSendMessage", "TelegramSendMessage"] {
        assert!(weft_core::node::MetadataCatalog::lookup(stdlib(), ty).is_some(), "{ty} is in the stdlib");
        let (project, _) = parse_enrich_lenient(&format!("n = {ty} {{ _retry: 3 }}\n"));
        let d = validate(&project, stdlib());
        assert!(!codes(&d).contains(&"retry-refused"), "{ty}: {d:?}");
    }
}

/// `_retry` is written, never wired: a wire into it is refused with one
/// message of its own, on the line that wires it, saying where to write it.
#[test]
fn a_wired_retry_is_refused() {
    let (project, _) = parse_enrich_lenient(&format!("{CALL} }}\nn = Text {{ value: \"3\" }}\ncall._retry = n.value\n"));
    let d = validate(&project, stdlib());
    let found: Vec<&str> = codes(&d).into_iter().filter(|code| *code == "retry-wired" || *code == "unknown-target-port").collect();
    assert_eq!(found, vec!["retry-wired"], "{d:?}");
    let refused = d.iter().find(|x| x.code.as_deref() == Some("retry-wired")).unwrap();
    assert_eq!(refused.line, 3, "on `call._retry = n.value`: {refused:?}");
}
