//! Test-only collection of the new run stream followed by reading saved results.

use futures_util::StreamExt;
use halo::agent::workflow::{Runtime, graph, node};
use halo::agent::{Cancellation, Error, Messages};

pub async fn run_workflow(
    runtime: &mut Runtime,
    initial: Messages,
    cancellation: Cancellation,
) -> Result<Messages, Error> {
    {
        let mut events = runtime.run(initial, cancellation).await?;
        while let Some(event) = events.next().await {
            event?;
        }
    }
    Ok(Messages::new(
        runtime
            .state()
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
