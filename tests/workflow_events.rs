//! Public Workflow stream tests: no private executor or observation API.
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_executor::block_on;
use futures_util::{StreamExt, poll, stream};
use halo::agent::{Cancellation, Error, Message, Payload};
use halo::{
    agent::checkpoint::Checkpoint as _,
    agent::event::Event,
    agent::message::Role,
    agent::model::{parts::Part, token::Usage},
    agent::node::{Node, Signal, Wait},
    agent::workflow::{
        Builder, Compile, FieldSource, InputBinding, NodeAttrs, Runtime,
        graph::{self, END, START},
        node, with_compile,
    },
    agent::{Agent, Input},
};
use serde_json::json;
use tokio::sync::oneshot;

#[path = "support/workflow.rs"]
mod support;

fn text(role: Role, value: &str) -> Message {
    let mut message = Message::new(role);
    message.parts.push(Part {
        r#type: "text".into(),
        data: json!({"value":value}).as_object().unwrap().clone(),
        mime_type: None,
    });
    message
}

fn complete(value: &str, answer: i64, tokens: u64) -> Event {
    let mut message = text(Role::Assistant, value);
    message.values.insert("answer".into(), json!(answer));
    Event::Complete {
        message,
        usage: Some(Usage {
            input: Some(tokens),
            output: Some(0),
            total: Some(tokens),
            ..Default::default()
        }),
        finish_reason: Some("stop".into()),
    }
}

fn ids(start: i64) -> impl Fn() -> i64 + Send + Sync {
    let next = AtomicI64::new(start);
    move || next.fetch_add(1, Ordering::SeqCst)
}

fn tool_input(names: &[&str]) -> Input {
    Input {
        metadata: Default::default(),
        payload: names
            .iter()
            .enumerate()
            .map(|(idx, name)| Payload {
                r#type: "tool_call".into(),
                data: json!({
                    "call_id": name,
                    "name": name,
                    "arguments": {},
                    "index": idx,
                }),
                mime_type: None,
            })
            .collect(),
    }
}

struct ReadyAgent {
    events: Vec<Result<Event, Error>>,
    calls: Arc<AtomicUsize>,
}
impl Agent for ReadyAgent {
    async fn reply(
        &self,
        _: i64,
        _: i64,
        _: halo::agent::Input,
        _: halo::agent::Cancellation,
    ) -> Result<(), halo::agent::Error> {
        Err(halo::agent::Error::new(
            "NOT_FOUND",
            "fixture has no live feedback handler",
        ))
    }
    type Stream = stream::Iter<std::vec::IntoIter<Result<Event, Error>>>;
    async fn run(
        &self,
        _: i64,
        _: i64,
        _: Input,
        _stream: bool,
        _: Cancellation,
    ) -> Result<Self::Stream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(stream::iter(self.events.clone()))
    }
}

fn graph_with_agent<A: Agent + 'static>(
    agent: A,
    depth: usize,
    downstream: Arc<AtomicUsize>,
) -> Compile {
    let mut builder = Builder::new("observed-agent-and-function");
    builder.add_agent_node("agent", agent).unwrap();
    builder
        .add_node("double", move |input: Message, _: Cancellation| {
            let downstream = downstream.clone();
            async move {
                downstream.fetch_add(1, Ordering::SeqCst);
                let answer = input
                    .values
                    .get("answer")
                    .and_then(|value| value.as_i64())
                    .unwrap_or_default();
                let mut output = input;
                output.values.insert("doubled".into(), json!(answer * 2));
                Ok::<_, Error>(output)
            }
        })
        .unwrap();
    builder
        .set_attrs(
            "double",
            NodeAttrs {
                input: std::collections::BTreeMap::from([(
                    "answer".into(),
                    InputBinding {
                        from: FieldSource {
                            node_id: "agent".into(),
                            field: "answer".into(),
                        },
                    },
                )]),
            },
        )
        .unwrap();
    builder.add_edge(START, "agent").unwrap();
    builder.add_edge("agent", "double").unwrap();
    builder.add_edge("double", END).unwrap();
    let mut compiled = builder.compile().unwrap();
    for level in 0..depth {
        let mut wrapper = Builder::new(format!("observation-wrapper-{level}"));
        wrapper.add_graph_node("child", &compiled).unwrap();
        wrapper.add_edge(START, "child").unwrap();
        wrapper.add_edge("child", END).unwrap();
        compiled = wrapper.compile().unwrap();
    }
    compiled
}

fn leaf(state: &graph::State) -> &graph::State {
    if let Some(child) = state.nodes.get("child") {
        leaf(
            child
                .executions
                .values()
                .next()
                .unwrap()
                .attempts
                .last()
                .unwrap()
                .graph
                .as_ref()
                .unwrap(),
        )
    } else {
        state
    }
}

fn message(event: &Event) -> &Message {
    match event {
        Event::Delta { message } | Event::Complete { message, .. } => message,
    }
}

#[test]
fn nested_graphs_forward_each_real_event_once_with_message_values() {
    block_on(async {
        let calls = Arc::new(AtomicUsize::new(0));
        let downstream = Arc::new(AtomicUsize::new(0));
        let mut tool = text(Role::Tool, "weather result");
        tool.values.insert("private".into(), json!("tool data"));
        tool.metadata.insert("call_id".into(), json!("weather_1"));
        let sequence = vec![
            Ok(Event::Delta {
                message: text(Role::Assistant, "delta-only-marker"),
            }),
            Ok(complete("model call one", 0, 10)),
            Ok(Event::Complete {
                message: tool,
                usage: None,
                finish_reason: None,
            }),
            Ok(complete("final model answer", 21, 20)),
        ];
        let compiled = graph_with_agent(
            ReadyAgent {
                events: sequence.clone(),
                calls: calls.clone(),
            },
            2,
            downstream.clone(),
        );
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let mut runtime = Runtime::with_compile(compiled)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(10000));
        let observed = {
            let mut events = runtime
                .run(1001, 1001, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            let mut observed = Vec::new();
            while let Some(event) = events.next().await {
                observed.push(event.unwrap());
            }
            observed
        };
        assert_eq!(observed.len(), 5, "no container aggregate Complete");
        assert!(matches!(observed[0], Event::Delta { .. }));
        for (actual, original) in observed[..4].iter().zip(sequence) {
            let original = original.unwrap();
            assert_eq!(message(actual).parts, message(&original).parts);
            assert_eq!(message(actual).values, message(&original).values);
        }
        let model = &observed[1];
        let Event::Complete {
            message: model_message,
            usage,
            finish_reason,
        } = model
        else {
            panic!("model Complete")
        };
        assert_eq!(model_message.usage, *usage);
        assert_eq!(finish_reason.as_deref(), Some("stop"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(downstream.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.state().usage.as_ref().unwrap().total, Some(30));
        let state = leaf(runtime.state());
        let agent = state.nodes["agent"].executions.values().next().unwrap();
        assert_eq!(agent.messages.0[0].values["answer"], 21);
        assert_eq!(agent.attempts[0].messages.0.len(), 3);
        let output = state.nodes["double"].executions.values().next().unwrap();
        assert_eq!(output.messages.0[0].values["doubled"], 42);
        for event in &observed[..4] {
            assert_eq!(message(event).metadata["chat_id"], 1001);
            assert_eq!(message(event).metadata["node_id"], "agent");
            assert_eq!(message(event).metadata["exec_id"], agent.exec_id);
        }
        assert_eq!(message(&observed[4]).metadata["node_id"], "double");
        assert_eq!(message(&observed[4]).metadata["exec_id"], output.exec_id);
        for original in agent
            .messages
            .0
            .iter()
            .chain(agent.attempts[0].messages.0.iter())
            .chain(output.messages.0.iter())
        {
            for key in ["chat_id", "node_id", "exec_id"] {
                assert!(!original.metadata.contains_key(key));
            }
        }
        assert_eq!(
            agent.attempts[0].messages.0[1].metadata["call_id"],
            "weather_1"
        );
        assert!(
            !runtime
                .snapshot()
                .unwrap()
                .to_string()
                .contains("delta-only-marker")
        );
        assert_eq!(
            checkpoint
                .load(1001, 1001, &Cancellation::new())
                .await
                .unwrap(),
            runtime.snapshot().unwrap()
        );
    });
}

struct Gated {
    first: Option<Event>,
    gate: oneshot::Receiver<()>,
    done: bool,
}

#[test]
fn invocation_completes_do_not_assert_agent_or_workflow_completion() {
    block_on(async {
        let calls = Arc::new(AtomicUsize::new(0));
        let downstream = Arc::new(AtomicUsize::new(0));
        let workflow = graph_with_agent(
            ReadyAgent {
                events: vec![
                    Ok(complete("first model call", 0, 2)),
                    Ok(Event::Complete {
                        message: text(Role::Tool, "actual tool result"),
                        usage: None,
                        finish_reason: None,
                    }),
                    Ok(complete("final model call", 21, 3)),
                ],
                calls: calls.clone(),
            },
            0,
            downstream.clone(),
        );
        let mut runtime = Runtime::with_compile(workflow).with_id_fn(ids(21000));
        {
            let mut events = runtime
                .run(1011, 1011, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            for content in ["first model call", "actual tool result", "final model call"] {
                let event = events.next().await.unwrap().unwrap();
                assert!(matches!(event, Event::Complete { .. }));
                assert_eq!(message(&event).parts[0].data["value"], content);
                assert_eq!(message(&event).metadata["node_id"], "agent");
                assert!(!message(&event).metadata.contains_key("status"));
                assert_eq!(
                    downstream.load(Ordering::SeqCst),
                    0,
                    "an invocation Complete is not the containing Node's commit"
                );
            }
            let committed_function = events.next().await.unwrap().unwrap();
            assert!(matches!(committed_function, Event::Complete { .. }));
            assert_eq!(message(&committed_function).metadata["node_id"], "double");
            assert_eq!(downstream.load(Ordering::SeqCst), 1);
            assert!(
                events.next().await.is_none(),
                "no independent status notifications"
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.state().status, graph::Status::Succeeded);
        let execution = runtime.state().nodes["agent"]
            .executions
            .values()
            .next()
            .unwrap();
        assert_eq!(execution.status, node::status::execution::Status::Succeeded);
        assert_eq!(
            execution.attempts.last().unwrap().status,
            node::status::attempt::Status::Succeeded
        );
        assert_eq!(execution.messages.0[0].values["answer"], 21);
    });
}
impl Stream for Gated {
    type Item = Result<Event, Error>;
    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(first) = self.first.take() {
            return Poll::Ready(Some(Ok(first)));
        }
        if self.done {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.gate).poll(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(_) => {
                self.done = true;
                Poll::Ready(Some(Ok(complete(
                    "provider-complete-not-delta-concatenation",
                    21,
                    7,
                ))))
            }
        }
    }
}

struct GatedAgent(Mutex<Option<oneshot::Receiver<()>>>);
impl Agent for GatedAgent {
    async fn reply(
        &self,
        _: i64,
        _: i64,
        _: halo::agent::Input,
        _: halo::agent::Cancellation,
    ) -> Result<(), halo::agent::Error> {
        Err(halo::agent::Error::new(
            "NOT_FOUND",
            "fixture has no live feedback handler",
        ))
    }
    type Stream = Gated;
    async fn run(
        &self,
        _: i64,
        _: i64,
        _: Input,
        _stream: bool,
        _: Cancellation,
    ) -> Result<Self::Stream, Error> {
        Ok(Gated {
            first: Some(Event::Delta {
                message: text(Role::Assistant, "live delta"),
            }),
            gate: self.0.lock().unwrap().take().unwrap(),
            done: false,
        })
    }
}

#[test]
fn delta_arrives_before_agent_and_downstream_completion() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let downstream = Arc::new(AtomicUsize::new(0));
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let compiled = graph_with_agent(GatedAgent(Mutex::new(Some(gate))), 1, downstream.clone());
        let mut runtime = Runtime::with_compile(compiled)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(11000));
        {
            let mut events = runtime
                .run(1002, 1002, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            assert!(matches!(
                events.next().await.unwrap().unwrap(),
                Event::Delta { .. }
            ));
            assert_eq!(downstream.load(Ordering::SeqCst), 0);
            assert_eq!(
                checkpoint
                    .load(1002, 1002, &Cancellation::new())
                    .await
                    .unwrap_err()
                    .code
                    .as_str(),
                "NOT_FOUND"
            );
            let mut pending = Box::pin(events.next());
            assert!(poll!(pending.as_mut()).is_pending());
            drop(pending);
            release.send(()).unwrap();
            let complete = events.next().await.unwrap().unwrap();
            assert_eq!(
                message(&complete).parts[0].data["value"],
                "provider-complete-not-delta-concatenation"
            );
            while let Some(event) = events.next().await {
                event.unwrap();
            }
        }
        assert_eq!(downstream.load(Ordering::SeqCst), 1);
        assert_eq!(runtime.state().status, graph::Status::Succeeded);
        assert_eq!(
            checkpoint
                .load(1002, 1002, &Cancellation::new())
                .await
                .unwrap(),
            runtime.snapshot().unwrap()
        );
    });
}

#[test]
fn concurrent_root_runs_do_not_cross_observation_scopes() {
    block_on(async {
        let mut left = Runtime::with_compile(graph_with_agent(
            ReadyAgent {
                events: vec![Ok(complete("left", 21, 1))],
                calls: Default::default(),
            },
            0,
            Default::default(),
        ))
        .with_id_fn(ids(12000));
        let mut right = Runtime::with_compile(graph_with_agent(
            ReadyAgent {
                events: vec![Ok(complete("right", 21, 1))],
                calls: Default::default(),
            },
            1,
            Default::default(),
        ))
        .with_id_fn(ids(13000));
        {
            let left = left
                .run(1003, 1003, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            let right = right
                .run(1004, 1004, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            let (left, right) =
                futures_util::join!(left.collect::<Vec<_>>(), right.collect::<Vec<_>>());
            assert_eq!(left.len(), 2);
            assert_eq!(right.len(), 2);
            assert_eq!(
                message(left[0].as_ref().unwrap()).parts[0].data["value"],
                "left"
            );
            assert_eq!(
                message(right[0].as_ref().unwrap()).parts[0].data["value"],
                "right"
            );
        }
        assert_eq!(left.state().status, graph::Status::Succeeded);
        assert_eq!(right.state().status, graph::Status::Succeeded);
    });
}

#[test]
fn final_error_is_direct_and_checkpoint_is_saved_before_it_is_delivered() {
    block_on(async {
        let error = Error::new("TIMEOUT", "raw provider error").with_details("provider diagnosis");
        let mut builder = Builder::new("observed-failure");
        builder
            .add_agent_node(
                "agent",
                ReadyAgent {
                    events: vec![
                        Ok(Event::Delta {
                            message: text(Role::Assistant, "partial"),
                        }),
                        Err(error.clone()),
                    ],
                    calls: Default::default(),
                },
            )
            .unwrap();
        builder.add_edge(START, "agent").unwrap();
        builder.add_edge("agent", END).unwrap();
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let mut runtime = Runtime::with_compile(builder.compile().unwrap())
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(14000));
        {
            let mut events = runtime
                .run(1005, 1005, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            assert!(matches!(
                events.next().await.unwrap().unwrap(),
                Event::Delta { .. }
            ));
            assert_eq!(events.next().await.unwrap().unwrap_err(), error);
            let saved = checkpoint
                .load(1005, 1005, &Cancellation::new())
                .await
                .unwrap();
            assert_eq!(saved["status"], "failed");
            assert_eq!(
                saved["nodes"]["agent"]["executions"]["14000"]["attempts"][0]["error"],
                serde_json::to_value(&error).unwrap()
            );
            assert!(events.next().await.is_none());
            assert!(events.next().await.is_none());
        }
        assert_eq!(runtime.state().status, graph::Status::Failed);
        assert!(
            runtime.state().nodes["agent"].executions[&14000]
                .messages
                .is_empty()
        );
    });
}

struct Review;
impl Node<Error> for Review {
    async fn call(&self, _: Message, _: Cancellation) -> Result<Signal<Message>, Error> {
        Ok(Signal::Wait(Wait {
            wait_id: "review".into(),
        }))
    }
}

#[test]
fn waiting_stream_ends_after_saving_the_same_waiting_scene() {
    block_on(async {
        let mut builder = Builder::new("observed-wait");
        builder.add_node("review", Review).unwrap();
        builder.add_edge(START, "review").unwrap();
        builder.add_edge("review", END).unwrap();
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let mut runtime = Runtime::with_compile(builder.compile().unwrap())
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(15000));
        {
            let mut events = runtime
                .run(1006, 1006, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            assert_eq!(
                events.next().await.unwrap().unwrap_err().code.as_str(),
                "WAITING"
            );
            let saved = checkpoint
                .load(1006, 1006, &Cancellation::new())
                .await
                .unwrap();
            assert_eq!(saved["status"], "paused");
            assert_eq!(saved["waits"], json!([]));
            assert_eq!(
                saved["nodes"]["review"]["executions"]["15000"]["waits"]["review"]["status"],
                "waiting"
            );
            assert!(events.next().await.is_none());
        }
        assert_eq!(
            runtime.state().nodes["review"].executions[&15000]
                .attempts
                .len(),
            1
        );
        assert_eq!(
            runtime.state().nodes["review"].executions[&15000].status,
            node::status::execution::Status::Waiting
        );
    });
}

#[test]
fn new_runtime_loads_the_current_checkpoint_by_chat_id() {
    block_on(async {
        fn builder() -> Builder {
            let mut builder = Builder::new("local-runtime-recovery");
            builder.add_node("echo", halo::agent::node::Echo).unwrap();
            builder.add_edge(START, "echo").unwrap();
            builder.add_edge("echo", END).unwrap();
            builder
        }

        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let runtime = Runtime::with_compile(builder().compile().unwrap())
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(|| 16_001);
        let events = runtime
            .run(1012, 1012, Input::default(), true, Cancellation::new())
            .await
            .unwrap();
        assert!(events.collect::<Vec<_>>().await.iter().all(Result::is_ok));

        let restored = Runtime::with_compile(builder().compile().unwrap())
            .with_checkpoint(checkpoint)
            .with_id_fn(|| panic!("a terminal checkpoint must not allocate a new execution"));
        let observed = restored
            .run(1012, 1012, Input::default(), true, Cancellation::new())
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(observed.iter().all(Result::is_ok));
        assert_eq!(restored.snapshot().unwrap()["status"], "succeeded");
    });
}

#[tokio::test(flavor = "current_thread")]
async fn workflow_events_can_move_to_an_independent_task() {
    let mut builder = Builder::new("owned-workflow-events");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder.add_edge(START, "echo").unwrap();
    builder.add_edge("echo", END).unwrap();

    let mut runtime = Runtime::with_compile(builder.compile().unwrap()).with_id_fn(|| 16_101);
    let events = runtime
        .run(1013, 1013, Input::default(), true, Cancellation::new())
        .await
        .unwrap();
    let observed = tokio::spawn(async move { events.collect::<Vec<_>>().await })
        .await
        .unwrap();

    assert!(observed.iter().all(Result::is_ok));
    assert_eq!(runtime.state().status, graph::Status::Succeeded);
}

#[test]
fn terminal_run_observes_cached_results_without_calls_or_new_ids() {
    block_on(async {
        let calls = Arc::new(AtomicUsize::new(0));
        let downstream = Arc::new(AtomicUsize::new(0));
        let workflow = graph_with_agent(
            ReadyAgent {
                events: vec![Ok(complete("answer", 21, 9))],
                calls: calls.clone(),
            },
            2,
            downstream.clone(),
        );
        let mut runtime = Runtime::with_compile(workflow.clone()).with_id_fn(ids(17000));
        {
            let events = runtime
                .run(1008, 1008, Input::default(), true, Cancellation::new())
                .await
                .unwrap();
            assert_eq!(events.collect::<Vec<_>>().await.len(), 2);
        }
        let snapshot = runtime.snapshot().unwrap();
        let source_id = leaf(runtime.state()).nodes["double"]
            .executions
            .values()
            .next()
            .unwrap()
            .exec_id;
        let restored = support::from_checkpoint(workflow, 1008, snapshot.clone())
            .await
            .unwrap()
            .with_id_fn(|| panic!("terminal read allocates no ids"));
        {
            let observed = restored
                .run(1008, 1008, Input::default(), true, Cancellation::new())
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;
            assert_eq!(observed.len(), 1);
            assert!(matches!(observed[0], Ok(Event::Complete { .. })));
            assert_eq!(message(observed[0].as_ref().unwrap()).values["doubled"], 42);
            let source = &message(observed[0].as_ref().unwrap()).metadata;
            assert_eq!(source["chat_id"], 1008);
            assert_eq!(source["node_id"], "double");
            assert_eq!(source["exec_id"], source_id);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(downstream.load(Ordering::SeqCst), 1);
        assert_eq!(restored.snapshot().unwrap(), snapshot);
    });
}

struct LocalEvents {
    events: std::vec::IntoIter<Result<Event, Error>>,
    marker: Arc<()>,
}
impl Stream for LocalEvents {
    type Item = Result<Event, Error>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        assert_eq!(Arc::strong_count(&self.marker), 1);
        Poll::Ready(self.events.next())
    }
}
struct LocalAgent;
impl Agent for LocalAgent {
    async fn reply(
        &self,
        _: i64,
        _: i64,
        _: halo::agent::Input,
        _: halo::agent::Cancellation,
    ) -> Result<(), halo::agent::Error> {
        Err(halo::agent::Error::new(
            "NOT_FOUND",
            "fixture has no live feedback handler",
        ))
    }
    type Stream = LocalEvents;
    async fn run(
        &self,
        _: i64,
        _: i64,
        _: Input,
        _stream: bool,
        _: Cancellation,
    ) -> Result<Self::Stream, Error> {
        Ok(LocalEvents {
            events: vec![Ok(complete("local", 21, 4))].into_iter(),
            marker: Arc::new(()),
        })
    }
}

#[test]
fn native_send_agent_stream_runs_without_extra_executor() {
    block_on(async {
        let mut runtime =
            Runtime::with_compile(graph_with_agent(LocalAgent, 1, Default::default()))
                .with_id_fn(ids(18000));
        {
            let events = runtime
                .run(1009, 1009, Input::default(), true, Cancellation::new())
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;
            assert_eq!(events.len(), 2);
            assert!(events.iter().all(Result::is_ok));
        }
        assert_eq!(runtime.state().status, graph::Status::Succeeded);
    });
}

#[test]
fn model_message_usage_is_preserved_when_the_event_usage_is_missing() {
    block_on(async {
        let Event::Complete {
            mut message, usage, ..
        } = complete("message usage", 21, 5)
        else {
            unreachable!()
        };
        message.usage = usage.clone();
        let agent = ReadyAgent {
            events: vec![Ok(Event::Complete {
                message,
                usage: None,
                finish_reason: Some("stop".into()),
            })],
            calls: Default::default(),
        };
        let mut runtime = Runtime::with_compile(graph_with_agent(agent, 0, Default::default()))
            .with_id_fn(ids(20000));
        {
            let observed = runtime
                .run(1011, 1011, Input::default(), true, Cancellation::new())
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;
            let Event::Complete {
                message,
                usage: observed_usage,
                ..
            } = observed[0].as_ref().unwrap()
            else {
                panic!("model Complete")
            };
            assert_eq!(*observed_usage, usage);
            assert_eq!(message.usage, usage);
        }
        assert_eq!(runtime.state().usage, usage);
    });
}

struct BatchTool {
    definition: halo::agent::tool::ToolDefinition,
    calls: Arc<AtomicUsize>,
    fail_first: bool,
}
impl halo::agent::tool::Tool for BatchTool {
    fn definition(&self) -> &halo::agent::tool::ToolDefinition {
        &self.definition
    }
    async fn call(&self, _: &halo::agent::tool::Call, _: &Cancellation) -> Result<Message, Error> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 && self.fail_first {
            Err(Error::new("TIMEOUT", "raw batch tool failure"))
        } else {
            let mut result = text(Role::Tool, &self.definition.name);
            result.values.insert("private".into(), json!(42));
            Ok(result)
        }
    }
}
fn batch_tool(name: &str, calls: Arc<AtomicUsize>, fail_first: bool) -> BatchTool {
    BatchTool {
        definition: halo::agent::tool::ToolDefinition {
            name: name.into(),
            description: name.into(),
            parameters: json!({"type":"object"}).as_object().unwrap().clone(),
        },
        calls,
        fail_first,
    }
}

#[test]
fn native_tool_batch_observes_saved_successes_once_without_error_messages() {
    block_on(async {
        for max_retries in [0, 1] {
            let good = Arc::new(AtomicUsize::new(0));
            let bad = Arc::new(AtomicUsize::new(0));
            let tools =
                halo::agent::workflow::tool::Node::new(batch_tool("good", good.clone(), false))
                    .tool(batch_tool("bad", bad.clone(), true));
            let mut builder = Builder::new("observed-tool-batch");
            builder.add_node("tools", tools).unwrap();
            builder
                .set_retry(
                    "tools",
                    halo::agent::middleware::RetryPolicy {
                        max_retries,
                        min_delay_ms: 0,
                        max_delay_ms: 0,
                    },
                )
                .unwrap();
            builder.add_edge(START, "tools").unwrap();
            builder.add_edge("tools", END).unwrap();
            let input = tool_input(&["good", "bad"]);
            let mut runtime =
                Runtime::with_compile(builder.compile().unwrap()).with_id_fn(ids(19000));
            let events = {
                runtime
                    .run(1010, 1010, input, true, Cancellation::new())
                    .await
                    .unwrap()
                    .collect::<Vec<_>>()
                    .await
            };
            assert_eq!(good.load(Ordering::SeqCst), 1);
            assert_eq!(bad.load(Ordering::SeqCst), max_retries as usize + 1);
            assert_eq!(events.len(), 2);
            let Event::Complete {
                message: good_event,
                usage,
                finish_reason,
            } = events[0].as_ref().unwrap()
            else {
                panic!("tool Complete")
            };
            assert_eq!(good_event.metadata["call_id"], "good");
            assert_eq!(good_event.role, Role::Tool);
            assert_eq!(good_event.values["private"], 42);
            assert!(usage.is_none() && finish_reason.is_none());
            let execution = &runtime.state().nodes["tools"].executions[&19000];
            assert_eq!(execution.attempts[0].messages.0[0].values["private"], 42);
            if max_retries == 0 {
                assert_eq!(events[1].as_ref().unwrap_err().code.as_str(), "TIMEOUT");
                assert!(execution.messages.is_empty());
                assert_eq!(runtime.state().status, graph::Status::Failed);
            } else {
                assert_eq!(
                    message(events[1].as_ref().unwrap()).metadata["call_id"],
                    "bad"
                );
                assert_eq!(execution.messages.0.len(), 2);
                assert_eq!(runtime.state().status, graph::Status::Succeeded);
            }
        }
    });
}

#[test]
fn workflow_accepts_one_explicit_input() {
    block_on(async {
        let mut response = Message::new(Role::Assistant);
        response.values.insert("answer".into(), json!(21));
        let workflow = graph_with_agent(
            ReadyAgent {
                events: vec![Ok(Event::Complete {
                    message: response,
                    usage: None,
                    finish_reason: Some("stop".into()),
                })],
                calls: Default::default(),
            },
            0,
            Default::default(),
        );
        let runtime = Runtime::with_compile(workflow).with_id_fn(ids(19000));
        let mut events = runtime
            .run(1014, 1014, Input::default(), true, Cancellation::new())
            .await
            .expect("explicit Input starts the workflow");
        while let Some(event) = events.next().await {
            event.expect("workflow event");
        }
    });
}

#[test]
fn compiled_workflow_run_returns_owned_handle() {
    block_on(async {
        let mut builder = Builder::new("owned-workflow-run");
        builder.add_node("echo", halo::agent::node::Echo).unwrap();
        builder.add_edge(START, "echo").unwrap();
        builder.add_edge("echo", END).unwrap();
        let workflow = with_compile(builder.compile().unwrap()).with_id_fn(|| 20_000);
        let mut run = workflow
            .run(2000, 2001, Input::default(), true, Cancellation::new())
            .await
            .unwrap();
        assert_eq!(run.state().unwrap().chat_id, 2001);
        assert_eq!(run.state().unwrap().status, graph::Status::Running);
        let events = run.by_ref().collect::<Vec<_>>().await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(run.state().unwrap().status, graph::Status::Succeeded);
    });
}
