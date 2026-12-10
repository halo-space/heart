//! Real-provider acceptance for a Native DSL Agent node.
//!
//! This test is intentionally environment-gated. It verifies that the DSL
//! declaration, Agent binding, Workflow runtime and real provider all use the
//! same public Agent input/output contract.

use futures_util::StreamExt;
use halo::agent::core::provider::deepseek::DeepSeek;
use halo::agent::workflow::from_dsl;
use halo::agent::{self, Cancellation, Input, Messages, Payload, event::Event, model::chat};
use serde_json::{Value, json};

#[tokio::test]
#[ignore = "requires DEEPSEEK_API_KEY and sends a live model request"]
async fn native_dsl_binds_and_runs_a_real_agent_node() {
    let provider = DeepSeek::builder()
        .base_url(
            std::env::var("DEEPSEEK_BASE_URL")
                .unwrap_or_else(|_| "https://api.deepseek.com".into()),
        )
        .api_key(std::env::var("DEEPSEEK_API_KEY").expect("set DEEPSEEK_API_KEY"))
        .build()
        .expect("construct real DeepSeek provider");
    let model = provider
        .chat(chat::Config::new(
            std::env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-flash".into()),
        ))
        .expect("construct real Chat model");
    let agent = agent::chat()
        .model(model)
        .system_prompt("Reply with exactly HEART_NATIVE_DSL_AGENT_OK and nothing else.")
        .build()
        .expect("build real Agent");

    let input_schema = serde_json::to_value(schemars::schema_for!(halo::agent::Input))
        .expect("serialize Agent input schema");
    let output_schema = serde_json::to_value(schemars::schema_for!(Messages))
        .expect("serialize Messages output schema");
    let mut builder = from_dsl(json!({
        "version": 2,
        "definition_id": "real-agent-dsl",
        "nodes": {
            "agent": {
                "type": "agent",
                "name": "chat",
                "schema": {"input": input_schema, "output": output_schema}
            }
        },
        "edges": [
            {"from": "START", "to": "agent"},
            {"from": "agent", "to": "END"}
        ]
    }))
    .expect("create Agent DSL builder");
    builder.bind_agent("agent", agent).expect("bind Agent node");
    let workflow = builder.compile().expect("compile Agent DSL");
    let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
    let workflow = halo::agent::workflow::with_compile(workflow)
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(|| 72);
    let user = Input {
        metadata: Default::default(),
        payload: vec![Payload::text("Return the required token.")],
    };
    let mut events = workflow
        .run(Cancellation::new(), 71, 71, user, true)
        .await
        .expect("start real Agent DSL workflow");
    let mut final_text = String::new();
    while let Some(event) = events.next().await {
        if let Event::Complete { message, .. } = event.expect("Agent DSL event") {
            final_text = message
                .parts
                .iter()
                .filter(|part| part.r#type == "text")
                .filter_map(|part| part.data.get("value").and_then(Value::as_str))
                .collect();
        }
    }
    assert!(final_text.contains("HEART_NATIVE_DSL_AGENT_OK"));
    let state: halo::agent::workflow::State = serde_json::from_value(
        halo::agent::checkpoint::Checkpoint::load(
            checkpoint.as_ref(),
            71,
            71,
            &Cancellation::new(),
        )
        .await
        .expect("workflow checkpoint"),
    )
    .expect("workflow state");
    let execution = state.nodes["agent"]
        .executions
        .values()
        .next()
        .expect("Agent execution");
    assert!(execution.attempts[0].usage.is_some());
    assert_eq!(state.status, halo::agent::workflow::Status::Succeeded);
}
