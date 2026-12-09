//! Let Runtime persist and restore a complete Workflow state by chat id.
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

use futures_util::StreamExt;
use halo::agent::{Cancellation, Error, Input, Message};
use halo::agent::{
    core,
    workflow::{
        GraphError, builder,
        graph::{END, START},
        with_compile,
    },
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    // File keeps the one current Runtime State per chat id across process
    // restarts. Set HEART_CHECKPOINT_DIR to choose another local directory.
    let checkpoint_root =
        std::env::var("HEART_CHECKPOINT_DIR").unwrap_or_else(|_| "./heart-checkpoints".into());
    let checkpoint = Arc::new(core::checkpoint::file::File::new(checkpoint_root)?);
    let next_id = Arc::new(AtomicI64::new(1));
    let workflow_config = with_compile(workflow()?.compile()?)
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(move || next_id.fetch_add(1, Ordering::SeqCst));
    let mut events = workflow_config
        .run(9001, 9001, Input::default(), true, Cancellation::new())
        .await?;
    while let Some(event) = events.next().await {
        println!("event = {:?}", event?);
    }
    drop(events);

    // A new Runtime loads the current State by chat_id. The application does
    // not deserialize or pass the snapshot to Runtime itself.
    let restored = with_compile(workflow()?.compile()?)
        .with_checkpoint(checkpoint)
        .with_id_fn(|| 2);
    let events = restored
        .run(9001, 9001, Input::default(), true, Cancellation::new())
        .await?;
    println!("restored events = {}", events.count().await);
    Ok(())
}

fn workflow() -> Result<halo::agent::workflow::Builder, Error> {
    let mut builder = builder::new("checkpoint-example");
    builder
        .add_node(
            "answer",
            |mut message: Message, _: Cancellation| async move {
                message.values.insert("value".into(), "checkpointed".into());
                Ok::<_, Error>(message)
            },
        )
        .map_err(graph_error)?;
    builder.add_edge(START, "answer").map_err(graph_error)?;
    builder.add_edge("answer", END).map_err(graph_error)?;
    Ok(builder)
}

fn graph_error(error: GraphError) -> Error {
    Error {
        code: error.code,
        message: error.message,
        details: error.details,
    }
}
