use std::fs;
use std::path::{Path, PathBuf};

// Test modules are attached to the generated source mirror, never to the
// production source tree. This keeps private implementation tests in their
// owning module without changing the crate's public API.
const TESTS: &[(&str, &str, &str, &str)] = &[
    (
        "src/cancellation.rs",
        "tests/unit/embedded/src_cancellation_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/channels/dingtalk.rs",
        "tests/unit/embedded/src_channels_dingtalk_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/channels/feishu.rs",
        "tests/unit/embedded/src_channels_feishu_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/checkpoint.rs",
        "tests/unit/embedded/src_components_checkpoint_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/function.rs",
        "tests/unit/embedded/src_components_function_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/goal.rs",
        "tests/unit/embedded/src_components_goal_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/knowledge.rs",
        "tests/unit/embedded/src_components_knowledge_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/memory/extraction.rs",
        "tests/unit/embedded/src_components_memory_extraction_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/middleware.rs",
        "tests/unit/embedded/src_components_middleware_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/model/asr.rs",
        "tests/unit/embedded/src_components_model_asr_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/model/chat.rs",
        "tests/unit/embedded/src_components_model_chat_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/model/embed.rs",
        "tests/unit/embedded/src_components_model_embed_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/model/multimodal.rs",
        "tests/unit/embedded/src_components_model_multimodal_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/model/tts.rs",
        "tests/unit/embedded/src_components_model_tts_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/prompt.rs",
        "tests/unit/embedded/src_components_prompt_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/components/tool.rs",
        "tests/unit/embedded/src_components_tool_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/checkpoint.rs",
        "tests/unit/embedded/src_core_checkpoint_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/dispatch.rs",
        "tests/unit/embedded/src_core_dispatch_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/document/chunker/semantic.rs",
        "tests/unit/embedded/src_core_document_chunker_semantic_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/document/extraction.rs",
        "tests/unit/embedded/src_core_document_extraction_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/memory/short.rs",
        "tests/unit/embedded/src_core_memory_short_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/memory.rs",
        "tests/unit/embedded/src_core_memory_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/message_transform.rs",
        "tests/unit/embedded/src_core_message_transform_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/permission.rs",
        "tests/unit/embedded/src_core_permission_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/plan.rs",
        "tests/unit/embedded/src_core_plan_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/protocol/a2a.rs",
        "tests/unit/embedded/src_core_protocol_a2a_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/protocol/ag_ui.rs",
        "tests/unit/embedded/src_core_protocol_ag_ui_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/provider/compatible.rs",
        "tests/unit/embedded/src_core_provider_compatible_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/provider/gemini.rs",
        "tests/unit/embedded/src_core_provider_gemini_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/provider/zhipu.rs",
        "tests/unit/embedded/src_core_provider_zhipu_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/core/sandbox/docker.rs",
        "tests/unit/embedded/src_core_sandbox_docker_tests.rs",
        "tests",
        "all(test, unix)",
    ),
    (
        "src/core/workflow/dsl.rs",
        "tests/unit/embedded/src_core_workflow_dsl_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/harness/context.rs",
        "tests/unit/embedded/src_harness_context_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/harness/observe.rs",
        "tests/unit/embedded/src_harness_observe_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/harness/policy.rs",
        "tests/unit/embedded/src_harness_policy_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/access.rs",
        "tests/unit/embedded/src_runtime_agent_access_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/chat.rs",
        "tests/unit/embedded/src_runtime_agent_chat_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/graph.rs",
        "tests/unit/embedded/src_runtime_agent_graph_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/graph.rs",
        "tests/unit/embedded/src_runtime_agent_plan_execution_tests.rs",
        "plan_execution_tests",
        "test",
    ),
    (
        "src/runtime/agent/lifecycle.rs",
        "tests/unit/embedded/src_runtime_agent_tool_prepare_tests.rs",
        "tool_prepare_tests",
        "test",
    ),
    (
        "src/runtime/agent/lifecycle.rs",
        "tests/unit/embedded/src_runtime_agent_model_partial_tests.rs",
        "model_partial_tests",
        "test",
    ),
    (
        "src/runtime/agent/node.rs",
        "tests/unit/embedded/src_runtime_agent_node_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/react/execution.rs",
        "tests/unit/embedded/src_runtime_agent_react_execution_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/reply/restore.rs",
        "tests/unit/embedded/src_runtime_agent_reply_restore_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/reply.rs",
        "tests/unit/embedded/src_runtime_agent_reply_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/agent/reply.rs",
        "tests/unit/embedded/src_runtime_agent_external_reply_tests.rs",
        "external_reply_tests",
        "test",
    ),
    (
        "src/runtime/agent/subagent.rs",
        "tests/unit/embedded/src_runtime_agent_subagent_result_message_tests.rs",
        "result_message_tests",
        "test",
    ),
    (
        "src/runtime/agent/subagent.rs",
        "tests/unit/embedded/src_runtime_agent_subagent_observation_tests.rs",
        "observation_tests",
        "test",
    ),
    (
        "src/runtime/agent/subagent.rs",
        "tests/unit/embedded/src_runtime_agent_subagent_relay_tests.rs",
        "relay_tests",
        "test",
    ),
    (
        "src/runtime/agent/subagent.rs",
        "tests/unit/embedded/src_runtime_agent_subagent_definition_tests.rs",
        "definition_tests",
        "test",
    ),
    (
        "src/runtime/agent/subagent.rs",
        "tests/unit/embedded/src_runtime_agent_subagent_progress_tests.rs",
        "progress_tests",
        "test",
    ),
    (
        "src/runtime/agent/wait.rs",
        "tests/unit/embedded/src_runtime_agent_wait_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/lifecycle.rs",
        "tests/unit/embedded/src_runtime_lifecycle_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/memory/compression.rs",
        "tests/unit/embedded/src_runtime_memory_compression_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/memory/extraction.rs",
        "tests/unit/embedded/src_runtime_memory_extraction_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/middlewares.rs",
        "tests/unit/embedded/src_runtime_middlewares_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/observation.rs",
        "tests/unit/embedded/src_runtime_observation_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/trace/fastrace.rs",
        "tests/unit/embedded/src_runtime_trace_fastrace_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/workflow/node.rs",
        "tests/unit/embedded/src_runtime_workflow_node_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/workflow/tool.rs",
        "tests/unit/embedded/src_runtime_workflow_tool_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/workflow.rs",
        "tests/unit/embedded/src_runtime_workflow_runtime_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/runtime/workflow.rs",
        "tests/support/workflow.rs",
        "workflow_support",
        "test",
    ),
    (
        "src/runtime/workflow.rs",
        "tests/unit/embedded/src_runtime_workflow_batch_tests.rs",
        "batch_tests",
        "test",
    ),
    (
        "src/runtime/workflow.rs",
        "tests/unit/embedded/src_runtime_agent_preparation_recovery_tests.rs",
        "agent_preparation_recovery_tests",
        "test",
    ),
    (
        "src/runtime/workflow.rs",
        "tests/unit/embedded/src_runtime_lifecycle_ownership_tests.rs",
        "lifecycle_ownership_tests",
        "test",
    ),
    (
        "src/runtime/workflow.rs",
        "tests/unit/embedded/src_runtime_workflow_graph_retry_tests.rs",
        "graph_retry_tests",
        "test",
    ),
    (
        "src/server/a2a.rs",
        "tests/unit/embedded/src_server_a2a_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/server/axum.rs",
        "tests/unit/embedded/src_server_axum_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/server/client.rs",
        "tests/unit/embedded/src_server_client_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/server/sse.rs",
        "tests/unit/embedded/src_server_sse_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/server/task/memory.rs",
        "tests/unit/embedded/src_server_task_memory_tests.rs",
        "tests",
        "test",
    ),
    (
        "src/server/webhook.rs",
        "tests/unit/embedded/src_server_webhook_tests.rs",
        "tests",
        "test",
    ),
];

fn copy_dir(source: &Path, target: &Path) {
    fs::create_dir_all(target).expect("create generated test source directory");
    for entry in fs::read_dir(source).expect("read source directory") {
        let entry = entry.expect("read source entry");
        let path = entry.path();
        let target_path = target.join(entry.file_name());
        if path.is_dir() {
            copy_dir(&path, &target_path);
        } else {
            fs::copy(&path, &target_path).expect("copy source file");
        }
    }
}

fn copy_tests(source: &Path, target: &Path) {
    fs::create_dir_all(target).expect("create generated test directory");
    for entry in fs::read_dir(source).expect("read test directory") {
        let entry = entry.expect("read test entry");
        let path = entry.path();
        let target_path = target.join(entry.file_name());
        if path.is_dir() {
            copy_tests(&path, &target_path);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let mut text = fs::read_to_string(&path).expect("read test source");
            // These files were originally nested in the owning production
            // module. The generated mirror keeps that scope, while `halo`
            // needs to resolve to the mirror's local module rather than the
            // external library dependency of this integration target.
            text = text
                .lines()
                .map(|line| {
                    let line = line.replace("halo::", "crate::halo::");
                    if let Some(rest) = line.strip_prefix("//!") {
                        format!("//{rest}")
                    } else if let Some(rest) = line.strip_prefix("#![") {
                        format!("#[{rest}")
                    } else {
                        line
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            fs::write(target_path, text).expect("write generated test source");
        } else {
            fs::copy(path, target_path).expect("copy test fixture");
        }
    }
}

fn main() {
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=tests/unit");
    println!("cargo:rerun-if-changed=tests/unit/embedded");
    println!("cargo:rerun-if-changed=tests/support/workflow.rs");

    let manifest = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("manifest path"));
    let source = manifest.join("src");
    let generated =
        PathBuf::from(std::env::var_os("OUT_DIR").expect("out dir")).join("heart_test_src");
    if generated.exists() {
        fs::remove_dir_all(&generated).expect("remove generated test source");
    }
    copy_dir(&source, &generated);

    let test_root =
        PathBuf::from(std::env::var_os("OUT_DIR").expect("out dir")).join("heart_test_files");
    if test_root.exists() {
        fs::remove_dir_all(&test_root).expect("remove generated test files");
    }
    copy_tests(&manifest.join("tests/unit"), &test_root.join("unit"));
    copy_tests(&manifest.join("tests/support"), &test_root.join("support"));

    for (source_path, test_path, module, cfg) in TESTS {
        let path = generated.join(
            source_path
                .strip_prefix("src/")
                .expect("source path under src"),
        );
        let mut text = fs::read_to_string(&path).expect("read generated source");
        text.push_str("\n\n");
        let test_file = test_root.join(
            test_path
                .strip_prefix("tests/")
                .expect("test path under tests"),
        );
        text.push_str(&format!("#[allow(dead_code, unused_imports, unused_variables, ambiguous_glob_imports, ambiguous_glob_imported_traits)]\n#[cfg({cfg})]\nmod {module} {{\n    include!({:?});\n}}\n", test_file.to_string_lossy()));
        fs::write(path, text).expect("write generated test module");
    }

    // lib.rs is included at the root of tests/unit.rs. Remove crate-level
    // documentation and the self alias because the integration target has
    // its own local `halo` module for tests that use the public path.
    let lib = generated.join("lib.rs");
    let text = fs::read_to_string(&lib).expect("read generated lib");
    let text = text
        .lines()
        .filter(|line| !line.starts_with("//!"))
        .filter(|line| *line != "extern crate self as halo;")
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(lib, text).expect("write generated lib");
}
