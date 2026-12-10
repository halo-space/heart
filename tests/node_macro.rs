//! Node macros use the same complete-Message contract as ordinary Nodes.
use futures_executor::block_on;
use futures_util::StreamExt;
use halo::agent::node::{Node, Signal, Wait};
use halo::agent::workflow::{
    Builder,
    graph::{END, START},
};
use halo::agent::{Cancellation, Error, Input, Message};
use halo::node;

#[node]
async fn copy(message: Message, _: Cancellation) -> Result<Message, Error> {
    Ok(message)
}

struct Approval;

#[node(signal = check)]
impl Approval {
    async fn check(&self, message: Message, _: Cancellation) -> Result<Signal<Message>, Error> {
        if message.values.get("wait").and_then(|value| value.as_bool()) == Some(true) {
            return Ok(Signal::Wait(Wait {
                wait_id: "approval".into(),
            }));
        }
        Ok(Signal::Complete(message))
    }
}

#[test]
fn function_macro_implements_message_node() {
    block_on(async {
        let message = Message::new(halo::agent::message::Role::User);
        let output = Node::call(&copy, message.clone(), Cancellation::new())
            .await
            .unwrap();
        assert_eq!(output, Signal::Complete(message));
    });
}

#[test]
fn method_macro_preserves_wait_signal() {
    block_on(async {
        let mut message = Message::new(halo::agent::message::Role::User);
        message.values.insert("wait".into(), true.into());
        let output = Node::call(&Approval, message, Cancellation::new())
            .await
            .unwrap();
        assert_eq!(
            output,
            Signal::Wait(Wait {
                wait_id: "approval".into()
            })
        );
    });
}

#[test]
fn message_node_runs_in_workflow() {
    block_on(async {
        let mut builder = Builder::new("message-node-macro");
        builder.add_node("copy", copy).unwrap();
        builder.add_edge(START, "copy").unwrap();
        builder.add_edge("copy", END).unwrap();
        let workflow =
            halo::agent::workflow::with_compile(builder.compile().unwrap()).with_id_fn(|| 701);
        let events = workflow
            .run(Cancellation::new(), 8301, 8301, Input::default(), true)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(events.iter().all(Result::is_ok));
    });
}
