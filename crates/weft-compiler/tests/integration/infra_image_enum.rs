//! A build must enumerate a `requiresInfra` node's declared images. This
//! replicates the compile (seed base catalog -> load + enrich ->
//! `image_set::infra_images`) on the `infra_min` fixture, and asserts
//! the mini_service image is found. An infra project that produces ZERO infra
//! images never becomes runnable, so this pins the enumeration at L3.

use std::path::Path;

use crate::rig::copy_dir;

#[test]
fn cloud_compile_enumerates_the_infra_nodes_image() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../weft-e2e/fixtures/infra_min");
    assert!(fixture.is_dir(), "fixture missing at {}", fixture.display());
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture, tmp.path());

    // `seed_base_catalog` resolves the stdlib root itself and fails
    // loudly (with the resolver's full recovery text) on a stripped
    // checkout; no separate precondition needed.
    weft_compiler::project::seed_base_catalog(tmp.path()).expect("seed base catalog");

    let project = weft_compiler::project::Project::load(tmp.path()).expect("load project");
    let (definition, catalog) =
        weft_compiler::hash::load_program(&project, None).expect("compile + enrich");

    let svc = definition
        .nodes
        .iter()
        .find(|n| n.node_type == "MiniService")
        .expect("MiniService node present in the enriched definition");
    assert!(svc.requires_infra, "MiniService must be requires_infra");

    let images = weft_compiler::image_set::infra_images(&definition, &catalog, &weft_compiler::hash::DISK)
        .expect("enumerate infra images");
    assert_eq!(images.len(), 1, "expected exactly one infra image, got {images:?}");
    assert_eq!(images[0].image_name, "mini_service");
    assert_eq!(images[0].node_id, svc.id);
    assert!(images[0].source_dir.join("Dockerfile").is_file());
}

/// A build carries the private addresses the program writes with the ones
/// its `weft.toml` lists, which is what a worker and a trigger read.
#[test]
fn a_build_carries_the_private_hosts_the_program_writes() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join("src")).unwrap();
    std::fs::write(
        tmp.path().join("weft.toml"),
        "[package]\nname = \"local\"\nid = \"00000000-0000-0000-0000-000000000007\"\nversion = \"0.1.0\"\n\n[network]\nprivate_hosts = [\"nas.local\"]\n",
    )
    .unwrap();
    std::fs::write(tmp.path().join("src/main.weft"), "ask = HttpRequest { url: \"http://localhost:14111/ask\" }\n").unwrap();
    weft_compiler::project::seed_base_catalog(tmp.path()).expect("seed base catalog");
    let project = weft_compiler::project::Project::load(tmp.path()).expect("load project");
    let (definition, _) = weft_compiler::hash::load_program(&project, None).expect("compile");
    assert_eq!(definition.defaults.private_hosts, ["nas.local", "localhost:14111"]);
}
