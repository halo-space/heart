//! Workflow.run returns the shared observation stream; values stay in state.
use std::sync::atomic::{AtomicI64, Ordering};

use futures_util::StreamExt;
use halo::agent::{Cancellation, Error, Messages};
use halo::agent::{
    event::Event,
    workflow::{
        Runtime, builder,
        graph::{END, START},
    },
};
use schemars::JsonSchema;
use serde::Serialize;

#[derive(Serialize, JsonSchema)]
struct Answer {
    answer: i64,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut builder = builder::new("example");
    builder.add_node("answer", |_: Messages, _: Cancellation| async {
        Ok::<_, Error>(Answer { answer: 42 })
    })?;
    builder.add_edge(START, "answer")?;
    builder.add_edge("answer", END)?;
    let ids = AtomicI64::new(100);
    let mut runtime = Runtime::with_compile(builder.compile()?)
        .with_id_fn(move || ids.fetch_add(1, Ordering::SeqCst));
    {
        let mut events = runtime
            .run(1, 1, Messages::default(), true, Cancellation::new())
            .await?;
        while let Some(event) = events.next().await {
            match event? {
                Event::Delta { message } => println!("增量：{:?}", message.content),
                Event::Complete { message, .. } => println!("完成：{:?}", message.content),
            }
        }
    }
    println!(
        "业务结果：{:?}",
        runtime.state().nodes["answer"].executions[&100].messages.0[0].values
    );
    Ok(())
}
