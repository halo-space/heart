//! Native function and component Node declarations; no provider calls.
use futures_executor::block_on;
use futures_util::StreamExt;
use halo::agent::{Cancellation, Error, Input, Message, Payload};
use halo::{
    agent::workflow::{
        GraphError, builder,
        graph::{END, START},
        with_compile,
    },
    node,
};
struct Compute;
#[node(call = calculate)]
impl Compute {
    async fn calculate(&self, mut input: Message, _: Cancellation) -> Result<Message, Error> {
        let value = input
            .values
            .get("value")
            .and_then(|value| value.as_i64())
            .unwrap_or_default();
        input.values.insert("answer".into(), (value + 1).into());
        Ok(input)
    }
}
fn graph_error(error: GraphError) -> Error {
    Error {
        code: error.code,
        message: error.message,
        details: error.details,
    }
}
fn main() -> Result<(), Error> {
    block_on(async {
        let mut builder = builder::new("node-macro");
        builder
            .add_node("calculate", Compute)
            .map_err(graph_error)?;
        builder.add_edge(START, "calculate").map_err(graph_error)?;
        builder.add_edge("calculate", END).map_err(graph_error)?;
        let workflow = with_compile(builder.compile()?).with_id_fn(|| 701);
        {
            let mut events = workflow
                .run(
                    8301,
                    8301,
                    Input {
                        metadata: Default::default(),
                        payload: vec![Payload {
                            r#type: "json".into(),
                            data: serde_json::json!({"value": 41}),
                            mime_type: None,
                        }],
                    },
                    true,
                    Cancellation::new(),
                )
                .await?;
            while let Some(event) = events.next().await {
                println!("事件：{:?}", event?);
            }
        }
        Ok(())
    })
}
