//! Workflow recovery through the public Checkpoint and run interfaces.

use halo::agent::workflow::{Compile, Workflow};
use halo::agent::{Cancellation, Error};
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
) -> Result<(Workflow, Arc<halo::agent::core::checkpoint::Memory>), Error> {
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    halo::agent::checkpoint::Checkpoint::save(
        checkpoint.as_ref(),
        chat_id,
        chat_id,
        snapshot,
        &Cancellation::new(),
    )
    .await?;
    Ok((
        halo::agent::workflow::with_compile(workflow).with_checkpoint(checkpoint.clone()),
        checkpoint,
    ))
}
