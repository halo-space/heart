use std::path::{Path, PathBuf};

fn rust_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(path) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn source(root: &str) -> String {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut content = String::new();
    for path in rust_files(&manifest.join(root)) {
        content.push_str(&std::fs::read_to_string(path).expect("module source is readable"));
        content.push('\n');
    }
    content
}

#[test]
fn core_does_not_depend_on_runtime() {
    let source = source("src/core");
    assert!(!source.contains("crate::runtime"));
    assert!(!source.contains("use crate::runtime"));
    assert!(!source.contains("crate::server"));
    assert!(!source.contains("crate::harness"));
}

#[test]
fn components_do_not_depend_on_business_layers() {
    let source = source("src/components");
    assert!(!source.contains("crate::core"));
    assert!(!source.contains("crate::runtime"));
    assert!(!source.contains("crate::harness"));
    assert!(!source.contains("crate::server"));
}

#[test]
fn runtime_does_not_depend_on_outer_service_layers() {
    let source = source("src/runtime");
    assert!(!source.contains("crate::server"));
    assert!(!source.contains("crate::harness"));
}

#[test]
fn runtime_uses_only_stable_core_entrypoints() {
    let source = source("src/runtime");
    assert!(!source.contains("crate::core::lifecycle"));
    assert!(!source.contains("crate::core::tool::"));
    assert!(!source.contains("crate::core::dispatch::call"));
}

#[test]
fn server_does_not_depend_on_harness() {
    let source = source("src/server");
    assert!(!source.contains("crate::harness"));
}

#[test]
fn workflow_does_not_depend_on_agent_execution_internals() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut workflow = source("src/runtime/workflow");
    // `runtime/workflow.rs` is the public facade and sits beside the module
    // directory, so include it in the same dependency check.
    workflow.push_str(
        &std::fs::read_to_string(manifest.join("src/runtime/workflow.rs"))
            .expect("workflow facade is readable"),
    );
    for forbidden in [
        "crate::runtime::agent::chat",
        "crate::runtime::agent::react",
        "crate::runtime::agent::graph",
        "crate::runtime::agent::model_steps",
        "crate::runtime::agent::completion",
        "crate::runtime::agent::lifecycle",
        "crate::runtime::agent::subagent",
        "crate::runtime::agent::reply",
        "crate::runtime::agent::wait",
        "crate::runtime::agent::identity",
        "crate::runtime::agent::node",
    ] {
        assert!(
            !workflow.contains(forbidden),
            "Workflow must not depend on Agent execution internals: {forbidden}"
        );
    }
}

#[test]
fn reply_and_wait_protocols_are_runtime_shared() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let reply = std::fs::read_to_string(manifest.join("src/runtime/reply.rs"))
        .expect("shared reply source is readable");
    let wait = std::fs::read_to_string(manifest.join("src/runtime/wait.rs"))
        .expect("shared wait source is readable");
    for source in [reply, wait] {
        assert!(!source.contains("crate::runtime::agent::reply"));
        assert!(!source.contains("crate::runtime::agent::wait"));
    }
}

#[test]
fn shared_runtime_memory_does_not_depend_on_agent_internals() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut memory = source("src/runtime/memory");
    memory.push_str(
        &std::fs::read_to_string(manifest.join("src/runtime/memory.rs"))
            .expect("memory facade is readable"),
    );
    assert!(
        !memory.contains("crate::runtime::agent"),
        "shared Runtime memory must not depend on Agent internals"
    );
}

#[test]
fn sandbox_implementation_lives_in_core() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    assert!(manifest.join("src/core/sandbox/local.rs").is_file());
    assert!(!manifest.join("src/components/sandbox/local.rs").exists());

    let components = source("src/components/sandbox.rs");
    assert!(!components.contains("pub mod local"));
    assert!(!components.contains("pub use local::Local"));
}
