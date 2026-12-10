//! Harness identity validation before a configured Goal can reach a model.

use halo::agent::{Agent, Cancellation, Input, Payload, core::provider::vllm::Vllm, model::chat};
use halo::harness;
use serde_json::Map;

fn configured_chat() -> impl chat::Chat {
    Vllm::builder()
        .api_key("compile-only")
        .build()
        .expect("construct VLLM provider")
        .chat(chat::Config::new("compile-only"))
        .expect("construct Chat")
}

#[tokio::test]
async fn goal_requires_positive_chat_id_before_model_dispatch() {
    let agent = harness::builder()
        .model(configured_chat())
        .goal(halo::agent::core::goal::Memory::new())
        .build()
        .expect("build Harness");
    let input = Input {
        metadata: Map::new(),
        payload: vec![Payload::text("hello")],
    };

    let error = match agent.run(Cancellation::new(), 1, 0, input, true).await {
        Err(error) => error,
        Ok(_) => panic!("Goal-backed Harness must require a positive chat_id"),
    };
    assert_eq!(error.code.as_str(), "INVALID_ARGUMENTS");
    assert_eq!(error.message, "chat_id must be positive");
}

#[test]
fn building_harness_requires_a_model() {
    let result = halo::harness::builder().build();
    assert!(matches!(result, Err(error) if error.code.as_str() == "INVALID_ARGUMENTS"));
}
