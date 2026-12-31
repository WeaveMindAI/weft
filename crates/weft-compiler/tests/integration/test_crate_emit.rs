//! Shape of the emitted per-package node-test crate
//! (`codegen::emit_test_crate`) and the worker-side guarantee that
//! tests never compile into a worker binary.

use crate::rig::{copy_dir, stdlib};
use weft_catalog::FsCatalog;
use weft_compiler::codegen::{emit_test_crate, emit_test_workspace, EmitPaths};

/// The emitted package crate's directory: `<ident>-<slot>`, where the
/// slot is a content digest (`codegen::write_package_crates`), so tests
/// find it by its prefix.
fn package_dir(root: &std::path::Path, ident: &str) -> std::path::PathBuf {
    let prefix = format!("{ident}-");
    let mut found: Vec<_> = std::fs::read_dir(root)
        .expect("emitted crate root")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(&prefix)))
        .collect();
    assert_eq!(found.len(), 1, "exactly one {prefix}* directory: {found:?}");
    found.remove(0)
}

/// A local emission whose package crates sit in `root`, beside the test
/// crate, as one test crate alone would have them.
fn local(root: &std::path::Path) -> EmitPaths {
    EmitPaths::Local { weft_root: weft_catalog::weft_repo_root().expect("weft root"), package_crates: root.to_path_buf() }
}

/// The emitted test crate: runner main + registry + the one package
/// crate with the `node-tests` feature ENABLED, locked to the
/// workspace's versions, on the pinned toolchain.
#[test]
fn emitted_test_crate_has_the_expected_shape() {
    let catalog = stdlib();
    let dir = tempfile::tempdir().expect("temp dir");
    let test_crate = emit_test_crate(
        dir.path(),
        catalog,
        "slack",
        &local(dir.path()),
    )
    .expect("emit");

    assert_eq!(test_crate.binary_name, "slack_tests");
    assert!(test_crate.node_types.iter().any(|t| t == "SlackSendMessage"));

    let root_toml = std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap();
    assert!(
        root_toml.contains(r#"features = ["node-tests"]"#),
        "the test crate enables the package's node-tests feature:\n{root_toml}"
    );
    // The ENGINE dep specifically must carry the feature (the rig +
    // runner live behind it); a substring hit on the package dep's
    // feature line must not satisfy this.
    let engine_dep = root_toml
        .lines()
        .find(|l| l.trim_start().starts_with("weft-engine"))
        .expect("an engine dep line exists");
    assert!(
        engine_dep.contains("node-tests"),
        "weft-engine's dep entry enables node-tests:\n{root_toml}"
    );

    let pkg_toml = std::fs::read_to_string(package_dir(dir.path(), "pkg_slack").join("Cargo.toml")).unwrap();
    assert!(
        pkg_toml.contains("node-tests = []"),
        "the package crate declares the feature:\n{pkg_toml}"
    );

    let main_rs = std::fs::read_to_string(dir.path().join("src/main.rs")).unwrap();
    // The recipe of the service the package's nodes call is baked, so
    // the rig sends a test's request through the recipe's own steps.
    assert!(
        main_rs.contains(r#"weft_engine::test_runner::main(&registry::PROJECT_CATALOG, "[{\"service\":\"slack\""#),
        "the slack recipe is baked:\n{main_rs}"
    );
    assert!(main_rs.contains("TypeRegistry::install"), "baked types installed first");

    let registry = std::fs::read_to_string(dir.path().join("src/registry.rs")).unwrap();
    assert!(registry.contains("\"SlackSendMessage\""), "{registry}");

    // A local crate is a MEMBER of the shared test workspace: the lock,
    // the toolchain pin and the dev profile live at the workspace root
    // (`emit_test_workspace`), never in the member.
    assert!(!dir.path().join("Cargo.lock").exists(), "a member carries no lock of its own");
    assert!(!dir.path().join("rust-toolchain.toml").exists(), "a member carries no toolchain pin");
    assert!(
        !std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap().contains("[workspace]"),
        "a member declares no workspace of its own"
    );

    let lib_rs = std::fs::read_to_string(package_dir(dir.path(), "pkg_slack").join("src/lib.rs")).unwrap();
    assert!(
        lib_rs.contains("/catalog/slack/send_message/mod.rs"),
        "local mode includes real absolute node paths:\n{lib_rs}"
    );
}

/// Cargo never warns somebody of a dependency weft put in a generated
/// crate and the crate's code does not use: a package's crate can always
/// reach `weft-providers`, whether or not it defines a meter.
#[test]
fn a_package_crate_allows_the_dependencies_weft_gives_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let emitted = emit_test_crate(&dir.path().join("slack"), stdlib(), "slack", &local(dir.path())).expect("emit");
    let package_crate = &emitted.package_crates["slack"];
    let manifest: toml::Value = toml::from_str(&std::fs::read_to_string(package_crate.join("Cargo.toml")).unwrap()).unwrap();
    assert!(manifest["dependencies"].get("weft-providers").is_some(), "{manifest}");
    assert_eq!(manifest["lints"]["cargo"]["unused_dependencies"].as_str(), Some("allow"));
}

/// The test workspace compiles under the weft workspace's own dev
/// profile, so the third-party crates the two build into one target
/// folder are one copy: the same `debug` for the members and for every
/// other crate, and line tables named back in for the crates that are
/// weft's or the project's and are path dependencies here.
#[test]
fn the_test_workspace_builds_under_the_weft_workspaces_dev_profile() {
    let dir = tempfile::tempdir().expect("temp dir");
    let package_crates = dir.path().join("package-crates");
    let paths = EmitPaths::Local { weft_root: weft_catalog::weft_repo_root().expect("weft root"), package_crates: package_crates.clone() };
    emit_test_crate(&dir.path().join("slack"), stdlib(), "slack", &paths).expect("emit");
    emit_test_workspace(dir.path(), &["slack".to_string()], &package_crates).expect("emit the workspace");

    let read = |path: std::path::PathBuf| -> toml::Value { toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap() };
    let emitted = read(dir.path().join("Cargo.toml"));
    let root = read(weft_catalog::weft_repo_root().unwrap().join("Cargo.toml"));
    let (emitted, root) = (&emitted["profile"]["dev"], &root["profile"]["dev"]);
    assert_eq!(emitted["debug"], root["debug"]);
    assert_eq!(emitted["package"]["*"], root["package"]["*"], "every other crate, as in the weft workspace");
    let named: Vec<&String> = emitted["package"].as_table().unwrap().keys().filter(|name| *name != "*").collect();
    for own in ["weft-core", "weft-engine", "pkg_slack"] {
        assert_eq!(emitted["package"][own]["debug"], root["debug"], "{own} keeps what a member has: {named:?}");
    }
    assert!(named.iter().all(|name| name.starts_with("weft-") || name.starts_with("pkg_")), "{named:?}");
    assert!(!named.iter().any(|name| *name == "weft-workspace-hack"), "{named:?}");
}

/// A package whose nodes publish a connection bakes the recipe of each
/// service they publish into the runner's main, resolved against the
/// whole catalog the way a project build resolves it, so the fake rig
/// holds a publish to the recipe production holds it to.
#[test]
fn emitted_test_crate_bakes_the_services_its_nodes_publish() {
    let catalog = stdlib();
    let dir = tempfile::tempdir().expect("temp dir");
    emit_test_crate(dir.path(), catalog, "postgres", &local(dir.path()))
        .expect("emit");

    let main_rs = std::fs::read_to_string(dir.path().join("src/main.rs")).unwrap();
    let baked = main_rs
        .lines()
        .find(|l| l.contains("weft_engine::test_runner::main(&registry::PROJECT_CATALOG, "))
        .expect("the runner is called with the baked services");
    let literal = baked
        .trim()
        .trim_start_matches("weft_engine::test_runner::main(&registry::PROJECT_CATALOG, ")
        .trim_end_matches(')');
    // The literal is the Debug form of the JSON string: unescape it the
    // way the compiler will, then read the recipes back.
    let json: String = serde_json::from_str(literal).expect("a string literal JSON reads as well");
    let specs: Vec<weft_core::AccessSpec> = serde_json::from_str(&json).expect("the baked recipes read");
    assert_eq!(
        specs.iter().map(|s| s.service.as_str()).collect::<Vec<_>>(),
        vec!["postgres"],
        "the database node publishes the postgres service:\n{main_rs}"
    );
}

/// Stage a minimal project holding just the slack package, so
/// container-mode emission and the hash have a real project root.
fn staged_slack_project() -> tempfile::TempDir {
    let project_dir = tempfile::tempdir().expect("temp project");
    copy_dir(
        &weft_catalog::stdlib_root().expect("stdlib root").join("slack"),
        &project_dir.path().join("nodes").join("slack"),
    );
    std::fs::write(
        project_dir.path().join("weft.toml"),
        "[package]\nid = \"00000000-0000-0000-0000-000000000001\"\nname = \"probe\"\n",
    )
    .expect("weft.toml");
    project_dir
}

/// A node-test crate compiles on the machine, never in an image: asking
/// for one in container mode is refused, naming the package.
#[test]
fn a_test_crate_is_never_emitted_for_an_image() {
    let project_dir = staged_slack_project();
    let catalog = FsCatalog::discover(&project_dir.path().join("nodes")).expect("discover");
    let dir = tempfile::tempdir().expect("temp dir");
    let err = emit_test_crate(
        dir.path(),
        &catalog,
        "slack",
        &EmitPaths::Container { project_root: project_dir.path().to_path_buf() },
    )
    .expect_err("refused")
    .to_string();
    assert!(err.contains("'slack'") && err.contains("image"), "{err}");
}

/// The package crate's directory is named by its content: the same
/// package emits to the same slot twice (so two projects share one
/// rlib in the host's compile cache), and one edited byte in a node's
/// source moves it (so an edited copy never passes for the stock one).
#[test]
fn a_package_crate_slot_follows_its_content() {
    let stock = stdlib();
    let first = tempfile::tempdir().expect("temp dir");
    let second = tempfile::tempdir().expect("temp dir");
    emit_test_crate(first.path(), stock, "slack", &local(first.path())).expect("emit");
    emit_test_crate(second.path(), stock, "slack", &local(second.path())).expect("emit");
    let slot = |root: &std::path::Path| package_dir(root, "pkg_slack").file_name().unwrap().to_owned();
    assert_eq!(slot(first.path()), slot(second.path()), "same content, same slot");

    let project = staged_slack_project();
    let source = project.path().join("nodes/slack/send_message/mod.rs");
    let mut code = std::fs::read_to_string(&source).expect("node source");
    code.push_str("\n// edited\n");
    std::fs::write(&source, code).expect("edit node source");
    let edited = FsCatalog::discover(&project.path().join("nodes")).expect("discover edited copy");
    let third = tempfile::tempdir().expect("temp dir");
    emit_test_crate(third.path(), &edited, "slack", &local(third.path())).expect("emit");
    assert_ne!(slot(first.path()), slot(third.path()), "an edited node moves the slot");
}

/// Re-emitting into a dirty directory yields a clean tree: the crate
/// is a pure function of its inputs, never an accumulation.
#[test]
fn re_emission_wipes_stale_files() {
    let catalog = stdlib();
    let dir = tempfile::tempdir().expect("temp dir");
    let stale = dir.path().join("pkg_oldname");
    std::fs::create_dir_all(&stale).expect("stale dir");
    std::fs::write(stale.join("Cargo.toml"), "[package]\nname = \"old\"").expect("stale file");
    emit_test_crate(
        dir.path(),
        catalog,
        "slack",
        &local(dir.path()),
    )
    .expect("emit over dirty dir");
    assert!(!stale.exists(), "stale package dirs are wiped on re-emission");
    assert!(package_dir(dir.path(), "pkg_slack").is_dir());
}

/// The test hash is the test server's staleness rule: stable on
/// unchanged inputs, flipped by a package source edit and a sibling's type
/// edit, and left alone by what only an image is built with (weft.toml's
/// `[build.worker]`): a test server is a program compiled on the machine.
#[test]
fn node_test_hash_tracks_sources_not_the_image_recipe() {
    let project_dir = staged_slack_project();
    let weft_root = weft_catalog::weft_repo_root().expect("weft root");
    let package_root = project_dir.path().join("nodes").join("slack");
    // A SIBLING package, for the type-registry flip below.
    copy_dir(
        &weft_catalog::stdlib_root().expect("stdlib root").join("basic"),
        &project_dir.path().join("nodes").join("basic"),
    );
    let catalog = || {
        FsCatalog::discover(&project_dir.path().join("nodes")).expect("project catalog")
    };

    let h1 =
        weft_compiler::hash::compute_node_test_hash(&package_root, &weft_root, &catalog())
            .expect("hash");
    let h2 =
        weft_compiler::hash::compute_node_test_hash(&package_root, &weft_root, &catalog())
            .expect("hash again");
    assert_eq!(h1, h2, "unchanged inputs = a cache hit");

    // A package source edit flips it.
    let probe = package_root.join("api.rs");
    let original = std::fs::read_to_string(&probe).expect("read api.rs");
    std::fs::write(&probe, format!("{original}\n// probe edit\n")).expect("edit");
    let h3 =
        weft_compiler::hash::compute_node_test_hash(&package_root, &weft_root, &catalog())
            .expect("hash after source edit");
    assert_ne!(h1, h3, "a node source edit must flip the test hash");

    // A SIBLING package's type declaration flips it too: the test
    // crate's main.rs bakes the FULL catalog type registry, so a type
    // edit anywhere changes this package's test binary bytes.
    let sibling_meta =
        project_dir.path().join("nodes").join("basic").join("debug").join("metadata.json");
    let meta = std::fs::read_to_string(&sibling_meta).expect("read sibling metadata");
    let mut parsed: serde_json::Value = serde_json::from_str(&meta).expect("metadata parses");
    parsed["types"]["ProbeType"] = serde_json::json!("{ probe: String }");
    std::fs::write(&sibling_meta, serde_json::to_string_pretty(&parsed).unwrap())
        .expect("edit sibling metadata");
    let h3b =
        weft_compiler::hash::compute_node_test_hash(&package_root, &weft_root, &catalog())
            .expect("hash after sibling type edit");
    assert_ne!(h3, h3b, "a sibling package's type declaration must flip the test hash");

    // An image-recipe edit (weft.toml) does not: no image is built.
    std::fs::write(
        project_dir.path().join("weft.toml"),
        "[package]\nid = \"00000000-0000-0000-0000-000000000001\"\nname = \"probe\"\n\n\
         [build.worker]\nbase_image = \"debian:trixie-slim\"\n",
    )
    .expect("edit weft.toml");
    let h4 =
        weft_compiler::hash::compute_node_test_hash(&package_root, &weft_root, &catalog())
            .expect("hash after recipe edit");
    assert_eq!(h3b, h4, "an image-recipe edit leaves a test server alone");
}

/// An unknown package is a loud error naming the known set.
#[test]
fn unknown_package_is_refused_with_the_known_set() {
    let catalog = stdlib();
    let dir = tempfile::tempdir().expect("temp dir");
    let err = emit_test_crate(
        dir.path(),
        catalog,
        "nope",
        &local(dir.path()),
    )
    .expect_err("unknown package refused")
    .to_string();
    assert!(err.contains("no package named 'nope'") && err.contains("slack"), "{err}");
}

/// The worker binary NEVER contains tests: every generated package
/// crate declares `node-tests` (so mod.rs's cfg gate is a known
/// feature name) but the WORKER root crate never enables it. Pinned
/// against the real worker emission on a minimal project.
#[test]
fn worker_emission_declares_but_never_enables_node_tests() {
    use weft_core::project::{NodeDefinition, Position, ProjectDefinition};
    let node = NodeDefinition {
        id: "send".into(),
        node_type: "SlackSendMessage".into(),
        type_params: Vec::new(),
        place_types: Vec::new(),
        label: None,
        config: serde_json::Value::Object(Default::default()),
        position: Position { x: 0.0, y: 0.0 },
        inputs: Vec::new(),
        outputs: Vec::new(),
        features: weft_core::NodeFeatures::default(),
        scope: Vec::new(),
        group_boundary: None,
        requires_infra: false, per_instance: None, per_instance_paths: Default::default(),
        images: Vec::new(),
        fires_with: Default::default(), baked_outputs: Default::default(), output_shapes: Default::default(), file_declarations: Default::default(), lists: Default::default(),
        published_service: None,
        connection_service: None,
        instance_rules: None,
        recheck: Vec::new(),
        span: None,
        header_span: None,
        config_spans: Default::default(),
        optional_ports: Default::default(),
        port_literals: Default::default(),
        port_literal_spans: Default::default(),
        port_literal_types: Default::default(),
        metadata_ports: Vec::new(),
        file_refs: Default::default(),
        include_path: None,
        include_contents: None,
        source_file: None,
    };
    let project = ProjectDefinition {
        id: uuid::Uuid::nil(),
        nodes: vec![node],
        edges: Vec::new(),
        groups: Vec::new(),
        given: Default::default(),
        broken: Vec::new(),
        install: None,
        metadata_wires: Vec::new(),
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
        defaults: Default::default(),
    };
    // Worker (container-mode) emission maps includes relative to
    // `<project_root>/nodes`, so stage a minimal project holding just
    // the slack package.
    let project_dir = tempfile::tempdir().expect("temp project");
    copy_dir(
        &weft_catalog::stdlib_root().expect("stdlib root").join("slack"),
        &project_dir.path().join("nodes").join("slack"),
    );
    let catalog = FsCatalog::discover(&project_dir.path().join("nodes"))
        .expect("staged catalog discovers");
    let dir = tempfile::tempdir().expect("temp dir");
    weft_compiler::codegen::emit(
        &project,
        dir.path(),
        &catalog,
        "probe",
        weft_core::builds::NodeSet::Referenced,
        &weft_compiler::codegen::EmitPaths::Container { project_root: project_dir.path().to_path_buf() },
    )
    .expect("worker emission");

    let worker_toml = std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap();
    assert!(
        !worker_toml.contains("node-tests"),
        "the worker root must never enable node-tests:\n{worker_toml}"
    );
    let pkg_toml = std::fs::read_to_string(package_dir(dir.path(), "pkg_slack").join("Cargo.toml")).unwrap();
    assert!(
        pkg_toml.contains("node-tests = []"),
        "the package crate declares the feature so the cfg name is known:\n{pkg_toml}"
    );
    assert!(
        !pkg_toml.contains(r#"features = ["node-tests"]"#),
        "and nothing enables it in a worker build"
    );
}

/// A package's test crate compiles every package it uses beside it, whole,
/// so a workspace testing both holds one crate of the used package: the
/// agents package uses the computer's, under the name `computer`.
#[test]
fn a_test_crate_compiles_the_packages_its_package_uses() {
    let catalog = stdlib();
    let dir = tempfile::tempdir().expect("temp dir");
    let test_crate = emit_test_crate(dir.path(), catalog, "agents", &local(dir.path())).expect("emit");
    assert_eq!(test_crate.package_crates.keys().map(String::as_str).collect::<Vec<_>>(), ["agents", "computer"]);
    assert!(test_crate.compiled_node_types.iter().any(|t| t == "RunCommand"), "the used package compiles whole");
    assert!(!test_crate.node_types.iter().any(|t| t == "RunCommand"), "the registry holds the tested package alone");

    let agents: toml::Value =
        toml::from_str(&std::fs::read_to_string(test_crate.package_crates["agents"].join("Cargo.toml")).unwrap()).unwrap();
    let computer = &agents["dependencies"]["computer"];
    assert_eq!(computer["package"].as_str(), Some("pkg_computer"));
    assert_eq!(std::path::Path::new(computer["path"].as_str().unwrap()), test_crate.package_crates["computer"]);
}
