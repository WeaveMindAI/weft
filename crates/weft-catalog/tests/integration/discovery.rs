//! Discovery over a synthetic `nodes/` tree. Proves the two unit
//! forms (bare node, package), arbitrary nesting depth, auto-detected
//! package members, and the rule that a clash leaves every claimant out
//! while the rest of the tree loads. And over the standard library: the
//! loader gives every node its `_error` output.

use std::fs;
use std::path::Path;

use weft_catalog::{CatalogError, FsCatalog};
use weft_core::node::MetadataCatalog;

/// Write a minimal valid `metadata.json` declaring `node_type`.
fn write_node(dir: &Path, node_type: &str) {
    fs::create_dir_all(dir).unwrap();
    fs::write(
        dir.join("metadata.json"),
        format!(
            r#"{{ "type": "{node_type}", "label": "{node_type}", "description": "", "inputs": [], "outputs": [] }}"#
        ),
    )
    .unwrap();
    fs::write(dir.join("mod.rs"), "// node impl\n").unwrap();
}

/// Write a `package.toml` naming the package (members auto-detected).
fn write_package_toml(dir: &Path, name: &str) {
    fs::create_dir_all(dir).unwrap();
    fs::write(
        dir.join("package.toml"),
        format!("[package]\nname = \"{name}\"\n\n[dependencies]\n"),
    )
    .unwrap();
}

/// A bare node sitting directly under `nodes/` is discovered, and is
/// its own degenerate one-member package.
#[test]
fn bare_node_at_depth_one() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    write_node(&nodes.join("debug"), "Debug");

    let cat = FsCatalog::discover(&nodes).unwrap();
    assert!(cat.entry("Debug").is_some());
    let pkg = cat.package_of("Debug").expect("bare node is its own package");
    assert_eq!(pkg.node_types, vec!["Debug".to_string()]);
    assert!(pkg.shared_rs.is_empty());
    assert!(pkg.package_deps.is_none());
}

/// Position and depth are irrelevant: a unit ten levels deep is found
/// just like one at the top.
#[test]
fn units_found_at_arbitrary_depth() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    write_node(&nodes.join("text"), "Text");
    let deep = nodes.join("a/b/c/d/e/f/g/h/i/j");
    write_node(&deep.join("buried"), "Buried");

    let cat = FsCatalog::discover(&nodes).unwrap();
    assert!(cat.entry("Text").is_some(), "shallow node missing");
    assert!(cat.entry("Buried").is_some(), "deep node missing");
}

/// A package root auto-detects its member nodes (every immediate
/// subdir with a `metadata.json`); no hand-maintained node list. Shared
/// `.rs` files at the root are collected. Members share the package_key.
#[test]
fn package_members_auto_detected() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    let pkg_root = nodes.join("nested/human");
    write_package_toml(&pkg_root, "human");
    write_node(&pkg_root.join("query"), "HumanQuery");
    write_node(&pkg_root.join("trigger"), "HumanTrigger");
    fs::write(pkg_root.join("form_helpers.rs"), "// shared\n").unwrap();

    let cat = FsCatalog::discover(&nodes).unwrap();
    let pkg = cat.package_of("HumanQuery").expect("package missing");
    assert_eq!(pkg.name, "human");
    assert_eq!(pkg.node_types.len(), 2, "both members auto-detected");
    assert!(pkg.node_types.iter().any(|t| t == "HumanQuery"));
    assert!(pkg.node_types.iter().any(|t| t == "HumanTrigger"));
    assert_eq!(pkg.shared_rs.len(), 1, "form_helpers.rs collected");
    assert!(pkg.package_deps.is_some(), "package deps present");
    let q = cat.entry("HumanQuery").unwrap();
    let t = cat.entry("HumanTrigger").unwrap();
    assert_eq!(q.package_key, t.package_key, "members share package_key");
}

/// A package root does not descend into its members looking for
/// sub-packages: the unit stops at the package boundary.
#[test]
fn package_does_not_nest() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    let pkg_root = nodes.join("pkg");
    write_package_toml(&pkg_root, "pkg");
    write_node(&pkg_root.join("member"), "Member");
    // A `metadata.json` two levels below the package root must NOT be
    // picked up as a separate unit: discovery stops at the package.
    write_node(&pkg_root.join("member/inner"), "InnerShouldBeIgnored");

    let cat = FsCatalog::discover(&nodes).unwrap();
    assert!(cat.entry("Member").is_some());
    assert!(
        cat.entry("InnerShouldBeIgnored").is_none(),
        "discovery must not descend past a unit boundary",
    );
}

/// Two units declaring the same `node_type` is ambiguous, not a
/// shadow: both are left out, the one problem names both folders, and
/// a program naming the type is told so. Other nodes load.
#[test]
fn duplicate_node_type_leaves_both_out() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    write_node(&nodes.join("first"), "Dup");
    write_node(&nodes.join("second"), "Dup");
    write_node(&nodes.join("third"), "Fine");

    let cat = FsCatalog::discover(&nodes).expect("a collision never fails the catalog");
    assert!(cat.entry("Dup").is_none(), "neither claimant wins");
    assert!(!cat.packages().any(|p| p.node_types.iter().any(|t| t == "Dup")));
    assert!(cat.entry("Fine").is_some());
    match cat.problems() {
        [problem] => match &problem.error {
            CatalogError::Collision { node_type, dirs } => {
                assert_eq!(node_type, "Dup");
                assert_eq!(dirs, &[nodes.join("first"), nodes.join("second")]);
            }
            other => panic!("expected Collision, got {other:?}"),
        },
        other => panic!("expected one problem, got {other:?}"),
    }
    let told = cat.unavailable("Dup").expect("named");
    assert!(told.contains("failed to load") && told.contains("first") && told.contains("second"), "{told}");
}

/// Two nodes claiming the same SERVICE is ambiguous the same way two
/// claiming one type is: everything that stores or publishes a
/// connection finds the service by name alone, so a second claimant
/// would make that a coin toss. Both claimants are left out.
///
/// The names in the message are pinned too, in the tree's order: the
/// filesystem's own order is not the tree's, so an unsorted walk would
/// word the message differently per machine.
#[test]
fn duplicate_service_leaves_both_out() {
    fn write_service_node(dir: &Path, node_type: &str, service: &str) {
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("metadata.json"),
            format!(
                r#"{{ "type": "{node_type}", "label": "{node_type}", "description": "",
                      "inputs": [{{ "name": "account", "type": "Access[{service}]",
                                    "widget": {{ "kind": "access" }} }}],
                      "outputs": [],
                      "service": {{ "service": "{service}",
                                    "acquisition": {{ "kind": "static",
                                                      "ways": [{{ "fields": [{{ "name": "host" }}] }}] }} }} }}"#
            ),
        )
        .unwrap();
        fs::write(dir.join("mod.rs"), "// node impl\n").unwrap();
    }

    for _ in 0..8 {
        let tmp = tempfile::tempdir().unwrap();
        let nodes = tmp.path().join("nodes");
        write_service_node(&nodes.join("bbb"), "Second", "shared");
        write_service_node(&nodes.join("aaa"), "First", "shared");

        let cat = FsCatalog::discover(&nodes).expect("a service clash never fails the catalog");
        assert!(cat.entry("First").is_none() && cat.entry("Second").is_none());
        match cat.problems() {
            [problem] => match &problem.error {
                CatalogError::ServiceCollision { service, node_types, dirs } => {
                    assert_eq!(service, "shared");
                    assert_eq!(node_types, &["First", "Second"], "the tree's order, every time");
                    assert!(dirs[0].ends_with("aaa"), "each claimant's folder, in the same order: {dirs:?}");
                }
                other => panic!("expected ServiceCollision, got {other:?}"),
            },
            other => panic!("expected one problem, got {other:?}"),
        }
        assert!(cat.unavailable("Second").is_some_and(|t| t.contains("'shared' service")));
    }
}

/// An access node hands out connections typed with its own service, and
/// a node that publishes a service with that one: an output typed with
/// another service (or with none) leaves the node out, naming the type
/// it should have. An old `input_source_type` rule or `minItems` key
/// leaves the node out naming what replaced it.
#[test]
fn a_connection_output_names_its_own_service() {
    fn write_node(dir: &Path, node_type: &str, body: &str) {
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("metadata.json"),
            format!(r#"{{ "type": "{node_type}", "label": "{node_type}", "description": "", {body} }}"#),
        )
        .unwrap();
        fs::write(dir.join("mod.rs"), "// node impl\n").unwrap();
    }
    let access_node_taking = |input: &str, output: &str| {
        format!(
            r#""inputs": [{{ "name": "account", "type": "{input}", "widget": {{ "kind": "access" }} }}],
               "outputs": [{{ "name": "access", "type": "{output}" }}],
               "service": {{ "service": "tg", "acquisition": {{ "kind": "static", "ways": [{{ "fields": [{{ "name": "token" }}] }}] }} }}"#
        )
    };
    let access_node = |output: &str| access_node_taking("Access[tg]", output);
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    write_node(&nodes.join("own"), "Own", &access_node("Access[tg]"));
    write_node(&nodes.join("other"), "Other", &access_node("Access[slack]"));
    write_node(&nodes.join("bare"), "Bare", &access_node("Access"));
    write_node(&nodes.join("taking_other"), "TakingOther", &access_node_taking("Access[slack]", "Access[tg]"));
    write_node(&nodes.join("taking_any"), "TakingAny", &access_node_taking("Access", "Access[tg]"));
    write_node(&nodes.join("publisher"), "Publisher", r#""publishes": "pg", "outputs": [{ "name": "access", "type": "Access[mysql]" }]"#);
    write_node(
        &nodes.join("sourced"),
        "Sourced",
        r#""inputs": [{ "name": "account", "type": "Access" }],
           "validate": [{ "when": { "kind": "input_source_type", "port": "account", "oneOf": ["SlackAccess"] },
                          "then": { "message": "x" } }]"#,
    );
    write_node(&nodes.join("counted"), "Counted", r#""inputs": [{ "name": "texts", "type": "List[String]", "minItems": 1 }]"#);

    let cat = FsCatalog::discover(&nodes).expect("a refused node never fails the catalog");
    assert!(cat.entry("Own").is_some(), "{:?}", cat.problems());
    for (node_type, says) in [
        ("Other", "so it is typed `Access[tg]`"),
        ("Bare", "so it is typed `Access[tg]`"),
        ("TakingOther", "input 'account' is typed Access[slack]"),
        ("TakingAny", "input 'account' is typed Access,"),
        ("Publisher", "so it is typed `Access[pg]`"),
        ("Sourced", "\"type\": \"Access[slack]\""),
        ("Counted", "`minItems` is gone"),
    ] {
        assert!(cat.entry(node_type).is_none(), "{node_type} is left out");
        let told = cat.unavailable(node_type).unwrap_or_else(|| panic!("{node_type} is named"));
        assert!(told.contains(says), "{node_type}: {told}");
    }
}

/// `package_roots_for` (the build-staging source) returns the deduped
/// package root per referenced node: members of one package collapse
/// to a single root, a bare node yields its own dir, unknown types are
/// skipped. This is what staging copies instead of re-walking nodes/.
#[test]
fn package_roots_for_dedupes_by_package() {
    use std::collections::BTreeSet;
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    // A package with two members + a bare node elsewhere.
    let pkg = nodes.join("deep/pkg");
    write_package_toml(&pkg, "pkg");
    write_node(&pkg.join("a"), "AA");
    write_node(&pkg.join("b"), "BB");
    write_node(&nodes.join("solo"), "Solo");

    let cat = FsCatalog::discover(&nodes).unwrap();
    let referenced: BTreeSet<String> =
        ["AA", "BB", "Solo"].iter().map(|s| s.to_string()).collect();
    let roots = cat.package_roots_for(&referenced);
    // AA + BB collapse to the one package root; Solo is its own. Two.
    assert_eq!(roots.len(), 2, "got {roots:?}");
    assert!(roots.iter().any(|r| r.ends_with("deep/pkg")));
    assert!(roots.iter().any(|r| r.ends_with("solo")));

    // An unknown type is skipped, not an error.
    let unknown: BTreeSet<String> = ["Nope".to_string()].into_iter().collect();
    assert!(cat.package_roots_for(&unknown).is_empty());
}

/// A collision inside packages takes out only the clashing type: each
/// package keeps its other members and lists only what it serves.
#[test]
fn a_collision_takes_out_only_the_clashing_members() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    write_package_toml(&nodes.join("one"), "one");
    write_node(&nodes.join("one/dup"), "Dup");
    write_node(&nodes.join("one/own"), "OwnA");
    write_package_toml(&nodes.join("two"), "two");
    write_node(&nodes.join("two/dup"), "Dup");
    write_node(&nodes.join("two/own"), "OwnB");

    let cat = FsCatalog::discover(&nodes).unwrap();
    assert!(cat.entry("Dup").is_none());
    assert!(cat.entry("OwnA").is_some() && cat.entry("OwnB").is_some());
    let claimers = cat
        .packages()
        .filter(|p| p.node_types.iter().any(|t| t == "Dup"))
        .count();
    assert_eq!(claimers, 0, "no package lists a type it does not serve");
}

/// Discovery follows symlinks anywhere in a node tree, so a project's
/// `nodes/base_catalog` can be one symlink into a weft checkout's
/// `catalog/` (this repo's `examples/` do exactly that). The staging
/// copy, the pack, and the source-hash walk follow the same way, so
/// what is discovered and what reaches the build context agree.
/// Covers both the recursive descent and the package member loop.
#[test]
#[cfg(unix)]
fn discovery_follows_symlinked_members() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");

    // A real package with one real member.
    let pkg = nodes.join("pkg");
    write_package_toml(&pkg, "pkg");
    write_node(&pkg.join("real"), "Real");

    // A node living OUTSIDE nodes/, symlinked into the package as a
    // member.
    let external = tmp.path().join("external");
    write_node(&external, "Linked");
    symlink(&external, pkg.join("linked")).unwrap();

    let cat = FsCatalog::discover(&nodes).unwrap();
    assert!(cat.entry("Real").is_some(), "real member discovered");
    assert!(cat.entry("Linked").is_some(), "symlinked member discovered");
    let mut members = cat.package_of("Real").expect("pkg").node_types.clone();
    members.sort();
    assert_eq!(members, vec!["Linked".to_string(), "Real".to_string()]);
}

/// A unit defined by a SYMLINKED marker file is a real unit: the
/// symlink-following staging copy and hash walk carry the target's
/// bytes, so what is discovered is exactly what builds.
#[test]
#[cfg(unix)]
fn symlinked_marker_defines_a_unit() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");

    // A shared metadata.json elsewhere, symlinked in as a node's marker.
    let shared_meta = tmp.path().join("shared_metadata.json");
    fs::write(
        &shared_meta,
        r#"{ "type": "Sneaky", "label": "Sneaky", "description": "", "inputs": [], "outputs": [] }"#,
    )
    .unwrap();
    let node = nodes.join("sneaky");
    fs::create_dir_all(&node).unwrap();
    fs::write(node.join("mod.rs"), "// impl\n").unwrap();
    symlink(&shared_meta, node.join("metadata.json")).unwrap();

    let cat = FsCatalog::discover(&nodes).unwrap();
    assert!(cat.entry("Sneaky").is_some(), "symlink-marked node discovered");
}

/// A symlink cycle in a node tree is recorded as a problem instead of
/// walking forever, and the rest of the tree loads.
#[test]
#[cfg(unix)]
fn symlink_cycle_is_a_recorded_problem() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    let a = nodes.join("a");
    fs::create_dir_all(&a).unwrap();
    symlink(&nodes, a.join("back")).unwrap();
    write_node(&nodes.join("fine"), "Fine");

    let cat = FsCatalog::discover(&nodes).expect("a cycle never fails the catalog");
    assert!(cat.entry("Fine").is_some());
    assert!(
        cat.problems().iter().any(|p| p.error.to_string().contains("symlink cycle")),
        "the problem names the cycle: {:?}",
        cat.problems()
    );
}

/// Two symlinks to the SAME shared directory are a DAG, not a cycle:
/// the guard watches the descent chain, so reaching one directory
/// twice by different paths walks fine. (The two copies then collide
/// as duplicate node types, which is the honest error for that shape;
/// here the shared target holds no node so discovery just succeeds.)
#[test]
#[cfg(unix)]
fn two_symlinks_to_one_target_are_not_a_cycle() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");
    fs::create_dir_all(&nodes).unwrap();
    let shared = tmp.path().join("shared");
    fs::create_dir_all(&shared).unwrap();
    symlink(&shared, nodes.join("one")).unwrap();
    symlink(&shared, nodes.join("two")).unwrap();

    FsCatalog::discover(&nodes).expect("a DAG of symlinks walks clean");
}

/// A `portsFromConfig` metadata value with a single spec whose `kind`
/// is `tag` (so a test can tell WHICH definition site won the merge).
fn specs_json(tag: &str) -> String {
    format!(
        r#"{{ "field": "fields", "specs": [{{ "kind": "{tag}", "label": "{tag}",
              "render": {{ "component": "text" }},
              "addsOutputs": [{{ "nameTemplate": "{{key}}", "portType": "String" }}] }}] }}"#
    )
}

/// A node that declares the `fields` config input its ports come from,
/// with `body` folded in (its own `portsFromConfig`, or nothing when the
/// package root supplies it).
fn write_derived_ports_node(dir: &Path, node_type: &str, body: &str) {
    fs::create_dir_all(dir).unwrap();
    fs::write(
        dir.join("metadata.json"),
        format!(
            r#"{{ "type": "{node_type}", "label": "{node_type}", "description": "",
                  "inputs": [{{ "name": "fields", "type": "List[JsonDict]" }}],
                  "outputs": []{body} }}"#
        ),
    )
    .unwrap();
    fs::write(dir.join("mod.rs"), "// node impl\n").unwrap();
}

/// Package-level metadata defaults: a PARTIAL `metadata.json` at the package
/// root is merged into every member key-by-key, the member's own key winning
/// wholesale. Exercised on the two shared keys that exist today
/// (`portsFromConfig`, `provider`); the mechanism is key-agnostic.
#[test]
fn package_metadata_defaults_merge_key_by_key_member_wins() {
    let tmp = tempfile::tempdir().unwrap();
    let nodes = tmp.path().join("nodes");

    // Package with root defaults and two members: one plain (inherits both
    // keys), one that carries its own `portsFromConfig` (overrides that key,
    // still inherits `provider`).
    let pkg = nodes.join("pack");
    write_package_toml(&pkg, "pack");
    fs::write(
        pkg.join("metadata.json"),
        format!(r#"{{ "portsFromConfig": {} }}"#, specs_json("root_spec")),
    )
    .unwrap();
    write_derived_ports_node(&pkg.join("inherits"), "Inherits", "");
    write_derived_ports_node(
        &pkg.join("overrides"),
        "Overrides",
        &format!(r#", "portsFromConfig": {}"#, specs_json("member_spec")),
    );

    // A bare node with its own key beside nothing: no defaults in play.
    write_derived_ports_node(
        &nodes.join("bare"),
        "Bare",
        &format!(r#", "portsFromConfig": {}"#, specs_json("bare_spec")),
    );

    let cat = FsCatalog::discover(&nodes).unwrap();

    let kind = |t: &str| {
        cat.entry(t)
            .unwrap()
            .metadata
            .ports_from_config
            .as_ref()
            .and_then(|p| p.specs.first())
            .map(|s| s.kind.clone())
    };
    assert_eq!(kind("Inherits"), Some("root_spec".into()), "member inherits package defaults");
    assert_eq!(kind("Overrides"), Some("member_spec".into()), "member's own key wins wholesale");
    assert_eq!(kind("Bare"), Some("bare_spec".into()), "bare node reads its own metadata");
}

/// A package-level `metadata.json` that sets an IDENTITY key (`type`,
/// `label`, or `description`, the things that name one node) is a
/// contradiction, never a shared default: the package is left out with
/// that error, never merged. The refusal lives in
/// `weft_core::node::merge_package_defaults`, so the catalog and the
/// `#[derive(NodeManifest)]` runtime path enforce the identical rule.
#[test]
fn package_metadata_defaults_refuse_identity_keys() {
    for key in ["type", "label", "description"] {
        let tmp = tempfile::tempdir().unwrap();
        let nodes = tmp.path().join("nodes");
        let pkg = nodes.join("pack");
        write_package_toml(&pkg, "pack");
        fs::write(pkg.join("metadata.json"), format!(r#"{{ "{key}": "shared" }}"#)).unwrap();
        write_node(&pkg.join("member"), "Member");

        let cat = FsCatalog::discover(&nodes).unwrap();
        assert!(cat.entry("Member").is_none());
        let err = cat.unavailable("Member").expect("the member is told why");
        assert!(err.contains(key), "the error names the offending key `{key}`: {err}");
        assert!(err.contains(&pkg.join("metadata.json").display().to_string()), "and the package's file: {err}");
    }
}

/// The `types` metadata key: declared at a package root, harvested
/// into the catalog's registry BEFORE metadata parses, so member port
/// types may use the declared names; a project-level declaration with
/// a conflicting body leaves both declarers out, each told of the clash.
#[test]
fn types_declarations_resolve_member_port_types() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("nodes");
    let pkg = root.join("chat");
    fs::create_dir_all(pkg.join("ask")).unwrap();
    fs::write(pkg.join("package.toml"), "[package]\nname = \"chat\"\n").unwrap();
    fs::write(
        pkg.join("metadata.json"),
        serde_json::json!({
            "types": {
                "ChatHistory": "List[ChatMessage]",
                "ChatMessage": "{ role: String, content: String }",
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        pkg.join("ask").join("metadata.json"),
        serde_json::json!({
            "type": "Ask", "label": "Ask", "description": "d",
            "inputs": [{ "name": "history", "type": "ChatHistory" }],
            "outputs": [{ "name": "history", "type": "ChatHistory" }],
        })
        .to_string(),
    )
    .unwrap();
    fs::write(pkg.join("ask").join("mod.rs"), "// impl\n").unwrap();

    let cat = FsCatalog::discover(&root).expect("declared types must resolve member metadata");
    let ask = cat.entry("Ask").unwrap();
    let input = &ask.metadata.inputs[0];
    assert!(
        matches!(&input.input_type, weft_core::weft_type::WeftType::Named { name, .. } if name == "ChatHistory"),
        "port resolved to the declared nominal type, got {}",
        input.input_type
    );
    // The registry is exposed for the compile pipeline.
    assert_eq!(cat.type_registry().nominal_entries().len(), 2);

    // A second declaration of the same name with a DIFFERENT body:
    // Both declarers are out, neither outranks the other.
    let clash = root.join("other");
    fs::create_dir_all(&clash).unwrap();
    fs::write(
        clash.join("metadata.json"),
        serde_json::json!({
            "type": "Other", "label": "O", "description": "d",
            "types": { "ChatMessage": "{ role: Number, content: String }" },
        })
        .to_string(),
    )
    .unwrap();
    fs::write(clash.join("mod.rs"), "// impl\n").unwrap();
    let cat = FsCatalog::discover(&root).unwrap();
    for node_type in ["Ask", "Other"] {
        assert!(cat.entry(node_type).is_none());
        let told = cat.unavailable(node_type).expect("told why");
        assert!(told.contains("declared twice"), "{told}");
    }
}

/// Every node the standard library loads has the language's `_error`
/// output exactly once, as text, and no `metadata.json` declares it: the
/// loader gives it to each, a trigger and a node that only shapes values
/// alike, and none opts in.
#[test]
fn every_stdlib_node_has_the_error_output() {
    let root = weft_catalog::stdlib_root().expect("stdlib root");
    let catalog = FsCatalog::discover(&root).expect("stdlib catalog");
    let mut nodes = 0;
    for entry in catalog.iter() {
        let errors: Vec<_> = entry.metadata.outputs.iter().filter(|o| o.name == weft_core::node::ERROR_PORT).collect();
        assert_eq!(errors.len(), 1, "{}", entry.node_type);
        assert_eq!(
            errors[0].port_type,
            weft_core::weft_type::WeftType::primitive(weft_core::weft_type::WeftPrimitive::String),
            "{}",
            entry.node_type
        );
        let authored = std::fs::read_to_string(entry.source_dir.join("metadata.json")).expect("the node's metadata");
        assert!(!authored.contains(&format!("\"{}\"", weft_core::node::ERROR_PORT)), "{} declares it", entry.node_type);
        nodes += 1;
    }
    assert!(nodes > 100, "the standard library loaded: {nodes} nodes");
}

/// What `_retry` is refused on until a node says what it does there: the
/// crates of its own that can reach outside, its package's included.
#[test]
fn a_node_with_a_library_that_reaches_outside_is_known_by_its_dependencies() {
    use weft_core::node::MetadataCatalog;
    let catalog = FsCatalog::discover(&weft_catalog::stdlib_root().expect("stdlib root")).expect("stdlib catalog");
    assert_eq!(catalog.own_ways_outside("HttpRequest"), ["reqwest"]);
    assert_eq!(catalog.own_ways_outside("LlmInference"), ["minillmlib"]);
    assert!(catalog.own_ways_outside("SlackSendMessage").is_empty());
}

/// Every node of the standard library that a program may write `_retry` on
/// says what the libraries it is built with do outside, so the compiler
/// refuses `_retry` on none of them for that.
#[test]
fn every_standard_node_says_what_its_libraries_do_outside() {
    use weft_core::node::MetadataCatalog;
    let catalog = FsCatalog::discover(&weft_catalog::stdlib_root().expect("stdlib root")).expect("stdlib catalog");
    let silent: Vec<String> = catalog
        .all()
        .into_iter()
        .filter(|meta| !meta.features.is_trigger && !meta.requires_infra && !meta.features.pure)
        .filter(|meta| !meta.features.declares_outside_work && !meta.features.safe_to_repeat)
        .filter(|meta| !catalog.own_ways_outside(&meta.node_type).is_empty())
        .map(|meta| meta.node_type.clone())
        .collect();
    assert!(silent.is_empty(), "add `declaresOutsideWork` or `safeToRepeat` to the metadata.json of {silent:?}");
}
