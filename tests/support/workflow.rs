//! Test-only collection of the new run stream followed by reading saved results.

use futures_util::StreamExt;
use halo::agent::workflow::{Compile, Workflow, graph, node};
use halo::agent::{Cancellation, Error, Input, Messages};
use serde_json::Value;
use std::sync::Arc;

/// Store a snapshot in the configured Checkpoint and return a Workflow whose
/// normal run/reply boundary will load it. This keeps recovery tests on the
/// same path used by applications instead of calling a snapshot constructor.
#[allow(dead_code)]
pub async fn from_checkpoint(
    workflow: Compile,
    chat_id: i64,
    snapshot: Value,
) -> Result<Workflow, Error> {
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    halo::agent::checkpoint::Checkpoint::save(
        checkpoint.as_ref(),
        chat_id,
        chat_id,
        snapshot,
        &Cancellation::new(),
    )
    .await?;
    Ok(halo::agent::workflow::with_compile(workflow).with_checkpoint(checkpoint))
}

#[allow(dead_code)]
pub async fn run_workflow(
    workflow: &Workflow,
    initial: Input,
    cancellation: Cancellation,
) -> Result<Messages, Error> {
    run_workflow_for(workflow, 1, 1, initial, cancellation).await
}

pub async fn run_workflow_for(
    workflow: &Workflow,
    session_id: i64,
    chat_id: i64,
    initial: Input,
    cancellation: Cancellation,
) -> Result<Messages, Error> {
    let mut events = workflow
        .run(cancellation, session_id, chat_id, initial, true)
        .await?;
    while let Some(event) = events.next().await {
        event?;
    }
    let state = events.state()?;
    Ok(Messages::new(
        state
            .nodes
            .values()
            .flat_map(|node| node.executions.values())
            .filter(|execution| {
                execution.status == node::status::execution::Status::Succeeded
                    && execution.to.iter().any(|to| to == graph::END)
            })
            .flat_map(|execution| execution.messages.as_slice().iter().cloned()),
    ))
}
