//! Real Document/RAG composition acceptance.
//!
//! The framework supplies parsing, chunking, embedding and the memory vector
//! contract. The application composes those pieces and decides where the
//! document index is stored. This test uses the real LiteParse fixture, the
//! real Zhipu embedding endpoint and Heart's vector-capable in-memory backend.

use halo::agent::{
    Cancellation, core,
    core::provider::zhipu::Zhipu,
    document::{self, Chunker as _, Loader as _, Parser as _},
    memory::{self, long::Store as _},
    model,
};
use serde_json::{Map, Value, json};

fn embed() -> Result<impl model::embed::Embed, halo::agent::Error> {
    let provider =
        Zhipu::builder()
            .base_url(
                std::env::var("HEART_EMBED_BASE_URL")
                    .unwrap_or_else(|_| "https://open.bigmodel.cn/api/paas/v4".into()),
            )
            .api_key(std::env::var("HEART_EMBED_API_KEY").map_err(|_| {
                halo::agent::Error::new("AUTHENTICATION", "set HEART_EMBED_API_KEY")
            })?)
            .build()?;
    provider.embed(model::embed::Config {
        model_name: std::env::var("HEART_EMBED_MODEL").unwrap_or_else(|_| "embedding-3".into()),
        options: Map::new(),
    })
}

async fn vector(
    embed: &impl model::embed::Embed,
    content: &str,
) -> Result<Vec<f32>, halo::agent::Error> {
    let response = embed
        .embed(model::embed::Request {
            input: content.to_owned(),
            dimensions: None,
            options: Map::new(),
        })
        .await?;
    response
        .values
        .get("vector")
        .and_then(Value::as_array)
        .ok_or_else(|| halo::agent::Error::new("INVALID_RESPONSE", "embedding has no vector"))?
        .iter()
        .map(|value| {
            value
                .as_f64()
                .filter(|value| value.is_finite())
                .map(|value| value as f32)
                .ok_or_else(|| halo::agent::Error::new("INVALID_RESPONSE", "invalid vector value"))
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires HEART_EMBED_API_KEY and sends live embedding requests"]
async fn real_document_pipeline_retrieves_source_evidence() -> Result<(), halo::agent::Error> {
    let cancellation = Cancellation::new();
    let source = document::Source {
        uri: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/liteparse.pdf").into(),
    };
    let bytes = document::LocalLoader.load(&source, &cancellation).await?;
    let parser = document::parser::new("general", json!({"format":"pdf"}))?;
    let mut parsed = parser.parse(&bytes, &cancellation).await?;
    assert!(
        !parsed.is_empty(),
        "the real PDF parser returned no documents"
    );
    for document in &mut parsed {
        document.doc_id = Some(70_001);
        document
            .metadata
            .insert("source".into(), json!({"uri": source.uri}));
    }

    let chunker = document::chunker::new("fixed", json!({"max_chars":500}))?;
    let mut next_id = 70_100_i64;
    let chunks = chunker
        .chunk(parsed, &cancellation, &mut || {
            next_id += 1;
            next_id
        })
        .await?;
    assert!(!chunks.is_empty(), "the document produced no chunks");

    let embed = embed()?;
    let probe = vector(&embed, "Heart LiteParse integration").await?;
    let store = core::memory::long::Memory::with_vector_dimension(probe.len())?;
    for chunk in &chunks {
        let vector = vector(&embed, &chunk.content).await?;
        store
            .write(
                memory::Request {
                    id: chunk
                        .id
                        .expect("chunk IDs are assigned by the application callback"),
                    r#type: memory::Type::Summary,
                    user_id: 70_001,
                    agent_id: None,
                    session_id: None,
                    from: 1,
                    to: 2,
                    content: chunk.content.clone(),
                    metadata: Some(chunk.metadata.clone()),
                    vector: Some(vector),
                },
                &cancellation,
            )
            .await?;
    }

    let results = store
        .vector(
            memory::vector::Request {
                vector: probe,
                options: Map::from_iter([(
                    "filter".into(),
                    json!({
                        "user_id": 70_001,
                        "agent_id": null,
                        "session_id": null,
                        "type": "summary"
                    }),
                )]),
            },
            &cancellation,
        )
        .await?;
    assert!(
        !results.is_empty(),
        "real vector retrieval returned no result"
    );
    assert_eq!(
        results[0].metadata.as_ref().unwrap()["source"]["uri"],
        source.uri
    );
    assert_eq!(
        results[0].metadata.as_ref().unwrap()["location"]["page"]["from"],
        1
    );
    println!(
        "LIVE_DOCUMENT_RAG_RESULT={}",
        serde_json::to_string(&results[0]).expect("serialize retrieved evidence")
    );
    Ok(())
}
