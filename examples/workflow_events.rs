//! Workflow.run returns the shared observation stream; values stay in state.
use std::sync::atomic::{AtomicI64, Ordering};

use futures_util::StreamExt;
use halo::agent::{Cancellation, Error, Input, Message};
use halo::agent::{
    event::Event,
    workflow::{
        builder,
        graph::{END, START},
        with_compile,
    },
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut builder = builder::new("example");
    builder.add_node("answer", |message: Message, _: Cancellation| async move {
        let mut output = message;
        output.values.insert("answer".into(), serde_json::json!(42));
        Ok::<_, Error>(output)
    })?;
    builder.add_edge(START, "answer")?;
    builder.add_edge("answer", END)?;
    let ids = AtomicI64::new(100);
    let workflow =
        with_compile(builder.compile()?).with_id_fn(move || ids.fetch_add(1, Ordering::SeqCst));
    {
        let mut events = workflow
            .run(Cancellation::new(), 1, 1, Input::default(), true)
            .await?;
        while let Some(event) = events.next().await {
            match event? {
                Event::Delta { message } => println!("增量：{:?}", message.parts),
                Event::Complete { message, .. } => println!("完成：{:?}", message.parts),
            }
        }
    }
    Ok(())
}
