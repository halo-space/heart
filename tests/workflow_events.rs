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
        Builder, Compile, FieldSource, InputBinding, NodeAttrs,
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
    type Reply = halo::agent::reply::Handle;
    async fn reply(
        &self,
        _: halo::agent::Cancellation,
        _: i64,
        _: i64,
        _: halo::agent::Input,
    ) -> Result<(), halo::agent::Error> {
        Err(halo::agent::Error::new(
            "NOT_FOUND",
            "fixture has no live feedback handler",
        ))
    }
    type Stream = stream::Iter<std::vec::IntoIter<Result<Event, Error>>>;
    async fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<halo::agent::Run<Self::Stream>, Error> {
        let calls = self.calls.clone();
        let events = self.events.clone();
        Ok(halo::agent::Run::new(
            cancellation,
            session_id,
            chat_id,
            input,
            stream,
            move |_, _, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                stream::iter(events)
            },
        ))
    }
}

#[tokio::test]
async fn custom_agent_run_manages_state_and_delivers_structured_results() {
    let calls = Arc::new(AtomicUsize::new(0));
    let agent = ReadyAgent {
        events: vec![
            Ok(Event::Delta {
                message: text(Role::Assistant, "incremental"),
            }),
            Ok(complete("business result", 21, 4)),
        ],
        calls: calls.clone(),
    };
    let mut run = agent
        .run(Cancellation::new(), 1001, 1002, Input::default(), false)
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let state = run.state().unwrap();
    assert_eq!(state.chat_id, Some(1002));
    assert_eq!(state.metadata["session_id"], 1001);
    assert_eq!(json!(state.status), "running");
    assert!(!state.stream);

    let event = run.next().await.unwrap().unwrap();
    assert!(matches!(event, Event::Complete { .. }));
    assert_eq!(message(&event).values["answer"], 21);
    let state = run.state().unwrap();
    assert_eq!(state.messages.as_slice().len(), 1);
    assert_eq!(state.messages.as_slice()[0].values["answer"], 21);
    assert_eq!(state.usage.unwrap().total, Some(4));
    assert!(state.final_message.is_none());
    assert!(run.next().await.is_none());
    let state = run.state().unwrap();
    assert_eq!(json!(state.status), "succeeded");
    assert_eq!(state.final_message.unwrap().values["answer"], 21);
}

#[tokio::test]
async fn cancellation_wakes_a_pending_custom_agent_run() {
    let cancellation = Cancellation::new();
    let mut run: halo::agent::Run<_> = halo::agent::Run::new(
        cancellation.clone(),
        1001,
        1002,
        Input::default(),
        true,
        |_, _, _| stream::pending(),
    );
    let (event, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(run.next(), async {
            tokio::task::yield_now().await;
            cancellation.cancel();
        })
    })
    .await
    .unwrap();
    assert_eq!(
        event.unwrap().unwrap_err().code,
        halo::agent::ErrorCode::Cancelled
    );
    assert!(run.next().await.is_none());
    assert_eq!(json!(run.state().unwrap().status), "cancelled");
}

#[tokio::test]
async fn cancelled_custom_agent_complete_retains_its_result_at_closeout() {
    let agent = ReadyAgent {
        events: vec![Ok(Event::Complete {
            message: Message::function(json!({"partial": 21})),
            usage: None,
            finish_reason: Some("cancelled".into()),
        })],
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let cancellation = Cancellation::new();
    let mut run = agent
        .run(cancellation.clone(), 1001, 1002, Input::default(), true)
        .await
        .unwrap();
    let event = run.next().await.unwrap().unwrap();
    assert_eq!(message(&event).values["partial"], 21);
    cancellation.cancel();
    assert!(run.next().await.is_none());
    let state = run.state().unwrap();
    assert_eq!(json!(state.status), "cancelled");
    assert_eq!(state.final_message.unwrap().values["partial"], 21);
}

fn graph_with_agent<A: Agent<Reply = halo::agent::reply::Handle> + 'static>(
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

async fn saved(checkpoint: &impl halo::agent::checkpoint::Checkpoint, id: i64) -> graph::State {
    let value = checkpoint.load(id, id, &Cancellation::new()).await.unwrap();
    serde_json::from_value(value).unwrap()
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
        let runtime = halo::agent::workflow::with_compile(compiled)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(10000));
        let (observed, state) = {
            let mut events = runtime
                .run(Cancellation::new(), 1001, 1001, Input::default(), true)
                .await
                .unwrap();
            let mut observed = Vec::new();
            while let Some(event) = events.next().await {
                observed.push(event.unwrap());
            }
            let state = saved(checkpoint.as_ref(), 1001).await;
            (observed, state)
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
        assert_eq!(state.usage.as_ref().unwrap().total, Some(30));
        let state = leaf(&state);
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
            !serde_json::to_value(state)
                .unwrap()
                .to_string()
                .contains("delta-only-marker")
        );
        assert_eq!(
            checkpoint
                .load(1001, 1001, &Cancellation::new())
                .await
                .unwrap()["status"],
            "succeeded"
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
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let runtime = halo::agent::workflow::with_compile(workflow)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(21000));
        let state = {
            let mut events = runtime
                .run(Cancellation::new(), 1011, 1011, Input::default(), true)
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
            saved(checkpoint.as_ref(), 1011).await
        };
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.status, graph::Status::Succeeded);
        let execution = state.nodes["agent"].executions.values().next().unwrap();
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
    type Reply = halo::agent::reply::Handle;
    async fn reply(
        &self,
        _: halo::agent::Cancellation,
        _: i64,
        _: i64,
        _: halo::agent::Input,
    ) -> Result<(), halo::agent::Error> {
        Err(halo::agent::Error::new(
            "NOT_FOUND",
            "fixture has no live feedback handler",
        ))
    }
    type Stream = Gated;
    async fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<halo::agent::Run<Self::Stream>, Error> {
        let gate = self.0.lock().unwrap().take().unwrap();
        Ok(halo::agent::Run::new(
            cancellation,
            session_id,
            chat_id,
            input,
            stream,
            move |_, _, _| Gated {
                first: Some(Event::Delta {
                    message: text(Role::Assistant, "live delta"),
                }),
                gate,
                done: false,
            },
        ))
    }
}

#[test]
fn delta_arrives_before_agent_and_downstream_completion() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let downstream = Arc::new(AtomicUsize::new(0));
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let compiled = graph_with_agent(GatedAgent(Mutex::new(Some(gate))), 1, downstream.clone());
        let runtime = halo::agent::workflow::with_compile(compiled)
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(11000));
        let state = {
            let mut events = runtime
                .run(Cancellation::new(), 1002, 1002, Input::default(), true)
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
            saved(checkpoint.as_ref(), 1002).await
        };
        assert_eq!(downstream.load(Ordering::SeqCst), 1);
        assert_eq!(state.status, graph::Status::Succeeded);
        assert_eq!(
            checkpoint
                .load(1002, 1002, &Cancellation::new())
                .await
                .unwrap(),
            serde_json::to_value(state).unwrap()
        );
    });
}

#[test]
fn concurrent_root_runs_do_not_cross_observation_scopes() {
    block_on(async {
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let left = halo::agent::workflow::with_compile(graph_with_agent(
            ReadyAgent {
                events: vec![Ok(complete("left", 21, 1))],
                calls: Default::default(),
            },
            0,
            Default::default(),
        ))
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(ids(12000));
        let right = halo::agent::workflow::with_compile(graph_with_agent(
            ReadyAgent {
                events: vec![Ok(complete("right", 21, 1))],
                calls: Default::default(),
            },
            1,
            Default::default(),
        ))
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(ids(13000));
        let (left_state, right_state) = {
            let mut left = left
                .run(Cancellation::new(), 1003, 1003, Input::default(), true)
                .await
                .unwrap();
            let mut right = right
                .run(Cancellation::new(), 1004, 1004, Input::default(), true)
                .await
                .unwrap();
            let (left_events, right_events) = futures_util::join!(
                left.by_ref().collect::<Vec<_>>(),
                right.by_ref().collect::<Vec<_>>()
            );
            assert_eq!(left_events.len(), 2);
            assert_eq!(right_events.len(), 2);
            assert_eq!(
                message(left_events[0].as_ref().unwrap()).parts[0].data["value"],
                "left"
            );
            assert_eq!(
                message(right_events[0].as_ref().unwrap()).parts[0].data["value"],
                "right"
            );
            (
                saved(checkpoint.as_ref(), 1003).await,
                saved(checkpoint.as_ref(), 1004).await,
            )
        };
        assert_eq!(left_state.status, graph::Status::Succeeded);
        assert_eq!(right_state.status, graph::Status::Succeeded);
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
        let runtime = halo::agent::workflow::with_compile(builder.compile().unwrap())
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(14000));
        let state = {
            let mut events = runtime
                .run(Cancellation::new(), 1005, 1005, Input::default(), true)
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
            serde_json::from_value::<graph::State>(saved).unwrap()
        };
        assert_eq!(state.status, graph::Status::Failed);
        assert!(state.nodes["agent"].executions[&14000].messages.is_empty());
    });
}

struct Review {
    calls: Arc<AtomicUsize>,
    checkpoint: Arc<halo::agent::core::checkpoint::file::File>,
    hold_reply: Arc<std::sync::atomic::AtomicBool>,
}

impl Node<Error> for Review {
    async fn call(
        &self,
        mut message: Message,
        cancellation: Cancellation,
    ) -> Result<Signal<Message>, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if !message.values.contains_key("decision") {
            return Ok(Signal::Wait(Wait {
                wait_id: "review".into(),
            }));
        }
        let saved = self.checkpoint.load(1006, 1006, &cancellation).await?;
        let record = &saved["nodes"]["review"]["executions"]["15000"]["waits"]["review"];
        assert_eq!(record["status"], "resolved");
        assert_eq!(record["response"][0]["values"]["decision"], "accept");
        assert_eq!(message.parts[0].data["value"], "reviewed");
        assert_eq!(message.metadata["reviewer"], "local user");
        if self.hold_reply.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        message.role = Role::Function;
        Ok(Signal::Complete(message))
    }
}

#[tokio::test]
async fn ordinary_node_keeps_its_attempt_on_live_and_restored_reply() {
    for (restart, reload, stop_after_reply) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (false, false, true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let checkpoint =
            Arc::new(halo::agent::core::checkpoint::file::File::new(directory.path()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let hold = Arc::new(std::sync::atomic::AtomicBool::new(stop_after_reply));
        let mut builder = Builder::new("observed-wait");
        builder
            .add_node(
                "review",
                Review {
                    calls: calls.clone(),
                    checkpoint: checkpoint.clone(),
                    hold_reply: hold.clone(),
                },
            )
            .unwrap();
        builder.add_edge(START, "review").unwrap();
        builder.add_edge("review", END).unwrap();
        let compiled = builder.compile().unwrap();
        let workflow = || with_compile(compiled.clone()).with_checkpoint(checkpoint.clone());
        let runtime = workflow().with_id_fn(ids(15000));
        let mut run = runtime
            .run(Cancellation::new(), 1006, 1006, Input::default(), true)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let mut next = Box::pin(run.next());
                assert!(poll!(next.as_mut()).is_pending());
                drop(next);
                if run.state().unwrap().status == graph::Status::Paused {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let snapshot = checkpoint
            .load(1006, 1006, &Cancellation::new())
            .await
            .unwrap();
        assert_eq!(snapshot["status"], "paused");
        assert_eq!(snapshot["waits"][0]["wait_id"], "review");
        assert_eq!(
            snapshot["nodes"]["review"]["executions"]["15000"]["waits"]["review"]["status"],
            "waiting"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        if restart {
            drop(run);
            if reload {
                drop(runtime);
                let runtime = workflow().with_id_fn(|| panic!("resuming a Node must keep its ID"));
                run = runtime
                    .run(Cancellation::new(), 1006, 1006, Input::default(), true)
                    .await
                    .unwrap();
            } else {
                run = runtime
                    .run(Cancellation::new(), 1006, 1006, Input::default(), true)
                    .await
                    .unwrap();
            }
        }
        let input = Input {
            payload: vec![
                Payload::text("reviewed"),
                Payload {
                    r#type: "json".into(),
                    data: json!({"value":{"decision":"accept"}}),
                    mime_type: None,
                },
            ],
            metadata: json!({"reviewer":"local user"})
                .as_object()
                .unwrap()
                .clone(),
        };
        run.reply(Cancellation::new(), input.clone()).await.unwrap();
        run.reply(Cancellation::new(), input).await.unwrap();
        if stop_after_reply {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while calls.load(Ordering::SeqCst) < 2 {
                    let mut next = Box::pin(run.next());
                    assert!(poll!(next.as_mut()).is_pending());
                    drop(next);
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let snapshot = checkpoint
                .load(1006, 1006, &Cancellation::new())
                .await
                .unwrap();
            assert_eq!(
                snapshot["nodes"]["review"]["executions"]["15000"]["waits"]["review"]["status"],
                "resolved"
            );
            drop(run);
            hold.store(false, Ordering::SeqCst);
            let runtime = workflow().with_id_fn(|| panic!("an answered wait keeps its ID"));
            run = runtime
                .run(Cancellation::new(), 1006, 1006, Input::default(), true)
                .await
                .unwrap();
        }
        let output =
            tokio::time::timeout(std::time::Duration::from_secs(5), run.collect::<Vec<_>>())
                .await
                .unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(
            message(output[0].as_ref().unwrap()).values["decision"],
            "accept"
        );
        let state = saved(checkpoint.as_ref(), 1006).await;
        let execution = &state.nodes["review"].executions[&15000];
        assert_eq!(state.status, graph::Status::Succeeded);
        assert!(state.waits.is_empty());
        assert_eq!(execution.attempts.len(), 1);
        assert_eq!(execution.status, node::status::execution::Status::Succeeded);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            if stop_after_reply { 3 } else { 2 }
        );
    }
}

struct Feedback {
    name: &'static str,
    calls: Arc<AtomicUsize>,
}

impl Node<Error> for Feedback {
    async fn call(&self, message: Message, _: Cancellation) -> Result<Signal<Message>, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(match message.parts.first() {
            Some(part) => Signal::Complete(Message::function(
                json!({"node": self.name, "answer": part.data["value"]}),
            )),
            None => Signal::Wait(Wait {
                wait_id: self.name.into(),
            }),
        })
    }
}

#[tokio::test]
async fn failed_reply_checkpoint_preserves_fifo_and_closes_the_old_handle() {
    for nested in [false, true] {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().join("checkpoints");
            let backup = directory.path().join("saved");
            let checkpoint =
                Arc::new(halo::agent::core::checkpoint::file::File::new(&root).unwrap());
            let calls = Arc::new(AtomicUsize::new(0));
            let mut builder = Builder::new("reply-fifo");
            for name in ["review", "approve"] {
                builder
                    .add_node(
                        name,
                        Feedback {
                            name,
                            calls: calls.clone(),
                        },
                    )
                    .unwrap();
                builder.add_edge(START, name).unwrap();
                builder.add_edge(name, END).unwrap();
            }
            let compiled = builder.compile().unwrap();
            let compiled = if nested {
                let mut parent = Builder::new("reply-fifo-parent");
                parent.add_graph_node("child", &compiled).unwrap();
                parent.add_edge(START, "child").unwrap();
                parent.add_edge("child", END).unwrap();
                parent.compile().unwrap()
            } else {
                compiled
            };
            let workflow = with_compile(compiled)
                .with_id_fn(ids(15000))
                .with_checkpoint(checkpoint.clone());
            let start = || workflow.run(Cancellation::new(), 1006, 1006, Input::default(), true);
            let reply = |text: &str| Input {
                payload: vec![Payload::text(text)],
                ..Default::default()
            };
            let mut old = start().await.unwrap();
            let waiting = loop {
                assert!(poll!(old.next()).is_pending());
                let state = old.state().unwrap();
                if state.waits.len() == 2 {
                    break serde_json::to_value(state).unwrap();
                }
                tokio::task::yield_now().await;
            };
            let saved = checkpoint
                .load(1006, 1006, &Cancellation::new())
                .await
                .unwrap();
            assert_eq!(waiting, saved);

            // Force a real File error after both wait records have been written.
            tokio::fs::rename(&root, &backup).await.unwrap();
            tokio::fs::write(&root, b"blocks checkpoint writes")
                .await
                .unwrap();
            old.reply(Cancellation::new(), reply("lost save"))
                .await
                .unwrap();
            let error = old.next().await.unwrap().unwrap_err();
            assert_eq!(error.code.as_str(), "IO_ERROR");
            assert!(old.next().await.is_none());
            assert_eq!(calls.load(Ordering::SeqCst), 2);

            tokio::fs::remove_file(&root).await.unwrap();
            tokio::fs::rename(&backup, &root).await.unwrap();
            assert_eq!(
                checkpoint
                    .load(1006, 1006, &Cancellation::new())
                    .await
                    .unwrap(),
                saved
            );
            let mut current = start().await.unwrap();
            assert_eq!(
                serde_json::to_value(current.state().unwrap()).unwrap(),
                saved
            );
            let error = old
                .reply(Cancellation::new(), reply("stale"))
                .await
                .unwrap_err();
            assert_eq!(error.code, halo::agent::ErrorCode::NotFound);

            for (index, answer) in ["first", "second"].into_iter().enumerate() {
                current
                    .reply(Cancellation::new(), reply(answer))
                    .await
                    .unwrap();
                let event = current.next().await.unwrap().unwrap();
                let result = message(&event);
                assert_eq!(result.values["node"], saved["waits"][index]["wait_id"]);
                assert_eq!(result.values["answer"], answer);
            }
            assert!(current.next().await.is_none());
            assert_eq!(calls.load(Ordering::SeqCst), 4);
            let state = checkpoint
                .load(1006, 1006, &Cancellation::new())
                .await
                .unwrap();
            assert_eq!(state["status"], "succeeded");
        })
        .await
        .unwrap();
    }
}

struct ReceiptAgent {
    receipt: std::path::PathBuf,
}

impl Agent for ReceiptAgent {
    type Reply = halo::agent::reply::Handle;
    type Stream = Pin<Box<dyn Stream<Item = Result<Event, Error>> + Send>>;

    async fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<halo::agent::Run<Self::Stream>, Error> {
        let path = self.receipt.clone();
        Ok(halo::agent::Run::new(
            cancellation,
            session_id,
            chat_id,
            input,
            stream,
            move |_, _, completed| {
                Box::pin(
                    stream::once(async move {
                        if let Some(receipt) = completed.as_slice().first() {
                            let answer = receipt.values["receipt"].as_i64().unwrap();
                            let mut message = text(Role::Assistant, "receipt saved");
                            message.values.insert("answer".into(), json!(answer));
                            return Ok(vec![Ok(Event::Complete {
                                message,
                                usage: None,
                                finish_reason: Some("stop".into()),
                            })]);
                        }

                        // Exclusive creation makes any repeated execution visible.
                        use tokio::io::AsyncWriteExt as _;
                        let mut file = tokio::fs::OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(path)
                            .await
                            .map_err(|error| Error::new("BACKEND", error.to_string()))?;
                        file.write_all(b"21")
                            .await
                            .map_err(|error| Error::new("BACKEND", error.to_string()))?;
                        file.flush()
                            .await
                            .map_err(|error| Error::new("BACKEND", error.to_string()))?;
                        let receipt = Message::function(json!({
                            "receipt": 21,
                            "waits": "business value",
                            "usage": "business value",
                            "status": "recorded",
                        }));
                        Ok(vec![
                            Ok(Event::Complete {
                                message: receipt,
                                usage: None,
                                finish_reason: None,
                            }),
                            Err(Error::new("WAITING", "receipt recorded")),
                        ])
                    })
                    .flat_map(|result| {
                        stream::iter(result.unwrap_or_else(|error: Error| vec![Err(error)]))
                    }),
                ) as Self::Stream
            },
        ))
    }

    async fn reply(&self, _: Cancellation, _: i64, _: i64, _: Input) -> Result<(), Error> {
        Err(Error::new("NOT_FOUND", "receipt Agent has no question"))
    }
}

#[tokio::test]
async fn workflow_restores_custom_agent_from_its_parent_attempt() {
    let directory = tempfile::tempdir().unwrap();
    let receipt = directory.path().join("receipt");
    let checkpoint_path = directory.path().join("checkpoints");
    let checkpoint = || halo::agent::core::checkpoint::file::File::new(&checkpoint_path).unwrap();
    let downstream = Arc::new(AtomicUsize::new(0));
    let workflow = || {
        with_compile(graph_with_agent(
            ReceiptAgent {
                receipt: receipt.clone(),
            },
            1,
            downstream.clone(),
        ))
        .with_checkpoint(checkpoint())
        .with_id_fn(ids(17_501))
    };
    let (session_id, chat_id) = (1007, 1008);
    let first = workflow();
    let mut run = first
        .run(
            Cancellation::new(),
            session_id,
            chat_id,
            Input::default(),
            true,
        )
        .await
        .unwrap();
    assert!(!receipt.exists(), "Agent work begins when polled");
    let event = run.next().await.unwrap().unwrap();
    assert_eq!(message(&event).values["waits"], "business value");
    assert_eq!(message(&event).values["usage"], "business value");
    assert_eq!(
        run.next().await.unwrap().unwrap_err().code,
        halo::agent::ErrorCode::Waiting
    );
    assert!(run.next().await.is_none());
    let paused = run.state().unwrap();
    let (exec_id, execution) = leaf(&paused).nodes["agent"]
        .executions
        .first_key_value()
        .unwrap();
    let child = execution.attempts[0].agent.as_ref().unwrap();
    assert_eq!(child["status"], "waiting");
    assert_eq!(child["messages"][0]["values"]["receipt"], 21);
    assert_eq!(child["waits"], json!([]));
    assert!(child["final_message"].is_null());
    assert!(child["usage"].is_null());
    assert!(execution.waits.is_empty());
    assert_eq!(downstream.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read(&receipt).unwrap(), b"21");
    drop(run);
    drop(first);

    let restored = workflow();
    let mut run = restored
        .run(
            Cancellation::new(),
            session_id,
            chat_id,
            Input::default(),
            true,
        )
        .await
        .unwrap();
    let events = run.by_ref().collect::<Vec<_>>().await;
    assert!(events.iter().all(Result::is_ok), "{events:?}");
    let saved = checkpoint()
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .unwrap();
    let state: graph::State = serde_json::from_value(saved).unwrap();
    assert_eq!(state.status, graph::Status::Succeeded);
    let executions = &leaf(&state).nodes["agent"].executions;
    assert_eq!(executions.len(), 1);
    assert_eq!(executions[exec_id].attempts.len(), 1);
    let child = executions[exec_id].attempts[0].agent.as_ref().unwrap();
    assert_eq!(child["status"], "succeeded");
    assert_eq!(child["messages"].as_array().unwrap().len(), 2);
    assert_eq!(child["final_message"]["values"]["answer"], 21);
    assert_eq!(downstream.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn new_runtime_loads_the_current_checkpoint_by_chat_id() {
    let mut builder = Builder::new("local-runtime-recovery");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder
        .set_attrs(
            "echo",
            NodeAttrs {
                input: std::collections::BTreeMap::from([(
                    "started_at".into(),
                    InputBinding {
                        from: FieldSource {
                            node_id: START.into(),
                            field: "system_time".into(),
                        },
                    },
                )]),
            },
        )
        .unwrap();
    builder.add_edge(START, "echo").unwrap();
    builder.add_edge("echo", END).unwrap();
    let workflow = builder.compile().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let checkpoint = || halo::agent::core::checkpoint::file::File::new(directory.path()).unwrap();
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let time = "2026-12-10T12:00:00+08:00";
    let runtime = with_compile(workflow.clone())
        .with_checkpoint(checkpoint())
        .with_id_fn(|| 16_001)
        .system_time({
            let clock_calls = clock_calls.clone();
            move || {
                clock_calls.fetch_add(1, Ordering::SeqCst);
                time.into()
            }
        });
    let input = Input {
        payload: vec![Payload::text("echo the Workflow start time")],
        ..Default::default()
    };
    let mut events = runtime
        .run(Cancellation::new(), 1011, 1012, input.clone(), true)
        .await
        .unwrap();
    let initial_time = &events.state().unwrap().initial.unwrap().0[0].values["system_time"];
    assert_eq!(initial_time, time);
    let output = events.by_ref().collect::<Vec<_>>().await;
    assert!(output.iter().all(Result::is_ok));
    assert!(output.iter().any(|event| matches!(
        event,
        Ok(Event::Complete { message, .. })
            if message.values.get("started_at") == Some(&json!(time))
    )));
    assert_eq!(clock_calls.load(Ordering::SeqCst), 1);
    drop(events);
    drop(runtime);

    let restored = with_compile(workflow)
        .with_checkpoint(checkpoint())
        .with_id_fn(|| panic!("a terminal checkpoint must not allocate a new execution"))
        .system_time(|| panic!("a saved Workflow must not sample the clock again"));
    let mut input = input;
    input.payload.push(Payload {
        r#type: "json".into(),
        data: json!({"value": {"system_time": "a different caller time"}}),
        mime_type: None,
    });
    for input in [input, Input::default()] {
        let mut events = restored
            .run(Cancellation::new(), 1011, 1012, input, true)
            .await
            .unwrap();
        assert_eq!(
            events.state().unwrap_err().code,
            halo::agent::ErrorCode::NotFound
        );
        let observed = events.by_ref().collect::<Vec<_>>().await;
        assert!(observed.iter().all(Result::is_ok));
    }
    let saved = checkpoint()
        .load(1011, 1012, &Cancellation::new())
        .await
        .unwrap();
    assert_eq!(saved["status"], "succeeded");
    assert_eq!(saved["initial"][0]["values"]["system_time"], time);
}

#[test]
fn workflow_clock_overrides_input_and_passes_strict_node_schemas() {
    block_on(async {
        let time = "2026-12-10T12:00:00+08:00";
        let schema = json!({
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
            "additionalProperties": false
        });
        let mut builder = Builder::new("reserved-workflow-time");
        builder
            .add_node_with_schema(
                "echo",
                move |message: Message, _: Cancellation| async move {
                    assert_eq!(message.values["system_time"], time);
                    Ok::<_, Error>(message)
                },
                halo::agent::workflow::Schema {
                    input: schema.clone(),
                    output: schema,
                },
            )
            .unwrap();
        builder.add_edge(START, "echo").unwrap();
        builder.add_edge("echo", END).unwrap();
        let workflow = with_compile(builder.compile().unwrap())
            .with_id_fn(ids(16_050))
            .system_time(move || time.into());
        let json_payload = |data| Payload {
            r#type: "json".into(),
            data: json!({"value": data}),
            mime_type: None,
        };
        let input = Input {
            payload: vec![
                json_payload(json!({"name": "review", "system_time": "caller time"})),
                json_payload(json!({"system_time": "other caller time"})),
            ],
            ..Default::default()
        };
        let events = workflow
            .run(Cancellation::new(), 1011, 1014, input, true)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(events.iter().all(Result::is_ok), "{events:?}");
        assert!(events.iter().any(|event| matches!(
            event,
            Ok(Event::Complete { message, .. })
                if message.values["name"] == "review" && message.values["system_time"] == time
        )));

        let invalid = Input {
            payload: vec![json_payload(json!({"name": "review", "extra": true}))],
            ..Default::default()
        };
        let events = workflow
            .run(Cancellation::new(), 1011, 1015, invalid, true)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                Err(error) if error.code.as_str() == "INVALID_ARGUMENTS"
            )),
            "{events:?}"
        );
    });
}

#[tokio::test]
async fn workflow_reply_rejects_empty_and_tool_call_input() {
    let mut builder = Builder::new("reply-input");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder.add_edge(START, "echo").unwrap();
    builder.add_edge("echo", END).unwrap();
    let workflow = with_compile(builder.compile().unwrap()).with_id_fn(|| 16_101);
    let run = workflow
        .run(
            Cancellation::new(),
            1013,
            1014,
            Input {
                payload: vec![Payload::text("initial message")],
                ..Default::default()
            },
            true,
        )
        .await
        .unwrap();

    let mut mixed = tool_input(&["echo"]);
    mixed.payload.insert(0, Payload::text("ordinary reply"));
    for invalid in [Input::default(), tool_input(&["echo"]), mixed] {
        let error = run.reply(Cancellation::new(), invalid).await.unwrap_err();
        assert_eq!(error.code, halo::agent::ErrorCode::InvalidArguments);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn workflow_events_can_move_to_an_independent_task() {
    let mut builder = Builder::new("owned-workflow-events");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder.add_edge(START, "echo").unwrap();
    builder.add_edge("echo", END).unwrap();

    let runtime =
        halo::agent::workflow::with_compile(builder.compile().unwrap()).with_id_fn(|| 16_101);
    let mut events = runtime
        .run(Cancellation::new(), 1013, 1013, Input::default(), true)
        .await
        .unwrap();
    let (observed, state) = tokio::spawn(async move {
        let observed = events.by_ref().collect::<Vec<_>>().await;
        let state = events.state().unwrap_err();
        (observed, state)
    })
    .await
    .unwrap();

    assert!(observed.iter().all(Result::is_ok));
    assert_eq!(state.code, halo::agent::ErrorCode::NotFound);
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
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let runtime = halo::agent::workflow::with_compile(workflow.clone())
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(ids(17000));
        let snapshot = {
            let mut events = runtime
                .run(Cancellation::new(), 1008, 1008, Input::default(), true)
                .await
                .unwrap();
            assert_eq!(events.by_ref().collect::<Vec<_>>().await.len(), 2);
            let state = saved(checkpoint.as_ref(), 1008).await;
            let source_id = leaf(&state).nodes["double"]
                .executions
                .values()
                .next()
                .unwrap()
                .exec_id;
            (serde_json::to_value(state).unwrap(), source_id)
        };
        let (snapshot, source_id) = snapshot;
        let (restored, _) = support::from_checkpoint(workflow, 1008, snapshot.clone())
            .await
            .unwrap();
        let restored = restored.with_id_fn(|| panic!("terminal read allocates no ids"));
        {
            let mut restored_run = restored
                .run(Cancellation::new(), 1008, 1008, Input::default(), true)
                .await
                .unwrap();
            let observed = restored_run.by_ref().collect::<Vec<_>>().await;
            assert_eq!(observed.len(), 1);
            assert!(matches!(observed[0], Ok(Event::Complete { .. })));
            assert_eq!(message(observed[0].as_ref().unwrap()).values["doubled"], 42);
            let source = &message(observed[0].as_ref().unwrap()).metadata;
            assert_eq!(source["chat_id"], 1008);
            assert_eq!(source["node_id"], "double");
            assert_eq!(source["exec_id"], source_id);
            assert_eq!(
                restored_run.state().unwrap_err().code,
                halo::agent::ErrorCode::NotFound
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(downstream.load(Ordering::SeqCst), 1);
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
    type Reply = halo::agent::reply::Handle;
    async fn reply(
        &self,
        _: halo::agent::Cancellation,
        _: i64,
        _: i64,
        _: halo::agent::Input,
    ) -> Result<(), halo::agent::Error> {
        Err(halo::agent::Error::new(
            "NOT_FOUND",
            "fixture has no live feedback handler",
        ))
    }
    type Stream = LocalEvents;
    async fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<halo::agent::Run<Self::Stream>, Error> {
        Ok(halo::agent::Run::new(
            cancellation,
            session_id,
            chat_id,
            input,
            stream,
            move |_, _, _| LocalEvents {
                events: vec![Ok(complete("local", 21, 4))].into_iter(),
                marker: Arc::new(()),
            },
        ))
    }
}

#[test]
fn native_send_agent_stream_runs_without_extra_executor() {
    block_on(async {
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let runtime = halo::agent::workflow::with_compile(graph_with_agent(
            LocalAgent,
            1,
            Default::default(),
        ))
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(ids(18000));
        let state = {
            let mut events = runtime
                .run(Cancellation::new(), 1009, 1009, Input::default(), true)
                .await
                .unwrap();
            let observed = events.by_ref().collect::<Vec<_>>().await;
            assert_eq!(observed.len(), 2);
            assert!(observed.iter().all(Result::is_ok));
            saved(checkpoint.as_ref(), 1009).await
        };
        assert_eq!(state.status, graph::Status::Succeeded);
        let wrapper = state.nodes["child"].executions.values().next().unwrap();
        let nested = wrapper.attempts[0].graph.as_ref().unwrap();
        let execution = nested.nodes["agent"].executions.values().next().unwrap();
        let child = execution.attempts[0].agent.as_ref().unwrap();
        assert_eq!(child["type"], "agent");
        assert_eq!(child["status"], "succeeded");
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
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let runtime =
            halo::agent::workflow::with_compile(graph_with_agent(agent, 0, Default::default()))
                .with_checkpoint(checkpoint.clone())
                .with_id_fn(ids(20000));
        let state = {
            let mut run = runtime
                .run(Cancellation::new(), 1011, 1011, Input::default(), true)
                .await
                .unwrap();
            let observed = run.by_ref().collect::<Vec<_>>().await;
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
            saved(checkpoint.as_ref(), 1011).await
        };
        assert_eq!(state.usage, usage);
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
            let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
            let runtime = halo::agent::workflow::with_compile(builder.compile().unwrap())
                .with_checkpoint(checkpoint.clone())
                .with_id_fn(ids(19000));
            let (events, state) = {
                let mut run = runtime
                    .run(Cancellation::new(), 1010, 1010, input, true)
                    .await
                    .unwrap();
                let events = run.by_ref().collect::<Vec<_>>().await;
                let state = saved(checkpoint.as_ref(), 1010).await;
                (events, state)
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
            let execution = &state.nodes["tools"].executions[&19000];
            assert_eq!(execution.attempts[0].messages.0[0].values["private"], 42);
            if max_retries == 0 {
                assert_eq!(events[1].as_ref().unwrap_err().code.as_str(), "TIMEOUT");
                assert!(execution.messages.is_empty());
                assert_eq!(state.status, graph::Status::Failed);
            } else {
                assert_eq!(
                    message(events[1].as_ref().unwrap()).metadata["call_id"],
                    "bad"
                );
                assert_eq!(execution.messages.0.len(), 2);
                assert_eq!(state.status, graph::Status::Succeeded);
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
        let runtime = halo::agent::workflow::with_compile(workflow).with_id_fn(ids(19000));
        let mut events = runtime
            .run(Cancellation::new(), 1014, 1014, Input::default(), true)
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
            .run(Cancellation::new(), 2000, 2001, Input::default(), true)
            .await
            .unwrap();
        assert_eq!(run.state().unwrap().chat_id, 2001);
        assert_eq!(run.state().unwrap().status, graph::Status::Running);
        let events = run.by_ref().collect::<Vec<_>>().await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(
            run.state().unwrap_err().code,
            halo::agent::ErrorCode::NotFound
        );
    });
}

#[tokio::test]
async fn failed_file_checkpoint_save_retries_without_executing_nodes() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("checkpoints");
    let obstruction = root.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let node_calls = calls.clone();
    let mut builder = Builder::new("retry-final-checkpoint");
    builder
        .add_node("work", move |_: Message, _: Cancellation| {
            let calls = node_calls.clone();
            let obstruction = obstruction.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::fs::write(obstruction, b"blocks the checkpoint directory")
                    .await
                    .unwrap();
                Ok::<_, Error>(Message::function(json!({"receipt": 42})))
            }
        })
        .unwrap();
    builder.add_edge(START, "work").unwrap();
    builder.add_edge("work", END).unwrap();
    let checkpoint = Arc::new(halo::agent::core::checkpoint::file::File::new(&root).unwrap());
    let runtime = with_compile(builder.compile().unwrap())
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(ids(6_201));
    let mut first = runtime
        .run(Cancellation::new(), 6200, 6200, Input::default(), true)
        .await
        .unwrap();
    let events = first.by_ref().collect::<Vec<_>>().await;
    assert_eq!(
        events.last().unwrap().as_ref().unwrap_err().code.as_str(),
        "IO_ERROR"
    );
    assert_eq!(
        first.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    tokio::fs::remove_file(&root).await.unwrap();
    let mut retry = runtime
        .run(Cancellation::new(), 6200, 6200, Input::default(), true)
        .await
        .unwrap();
    let events = retry.by_ref().collect::<Vec<_>>().await;
    assert_eq!(events.len(), 1);
    assert_eq!(message(events[0].as_ref().unwrap()).values["receipt"], 42);
    let state = saved(checkpoint.as_ref(), 6200).await;
    assert_eq!(state.status, graph::Status::Succeeded);
    assert!(state.nodes["work"].executions.contains_key(&6_201));
    assert_eq!(
        retry.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );

    let replay = runtime
        .run(Cancellation::new(), 6200, 6200, Input::default(), true)
        .await
        .unwrap();
    assert!(replay.collect::<Vec<_>>().await.iter().all(Result::is_ok));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn workflow_configuration_applies_to_new_runs_with_an_existing_handle() {
    let mut builder = Builder::new("configure-next-run");
    builder.add_node("echo", halo::agent::node::Echo).unwrap();
    builder.add_edge(START, "echo").unwrap();
    builder.add_edge("echo", END).unwrap();
    let workflow =
        with_compile(builder.compile().unwrap()).system_time(|| "2026-12-10T08:00:00Z".into());
    let missing_id = workflow
        .run(Cancellation::new(), 6310, 6311, Input::default(), true)
        .await;
    assert_eq!(
        missing_id.err().unwrap().code,
        halo::agent::ErrorCode::InvalidArguments
    );

    let mut first = workflow.with_id_fn(|| 1);
    let mut run = first
        .run(Cancellation::new(), 6310, 6311, Input::default(), true)
        .await
        .unwrap();
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    first = first
        .with_checkpoint(checkpoint.clone())
        .system_time(|| "2026-12-10T09:00:00Z".into())
        .with_id_fn(|| 2)
        .with_max_concurrency(1)
        .unwrap();
    let mut later = first
        .run(Cancellation::new(), 6310, 6312, Input::default(), true)
        .await
        .unwrap();
    assert_eq!(
        run.state().unwrap().initial.unwrap().0[0].values["system_time"],
        "2026-12-10T08:00:00Z"
    );
    assert_eq!(
        later.state().unwrap().initial.unwrap().0[0].values["system_time"],
        "2026-12-10T09:00:00Z"
    );
    assert!(
        run.by_ref()
            .collect::<Vec<_>>()
            .await
            .iter()
            .all(Result::is_ok)
    );
    assert!(
        later
            .by_ref()
            .collect::<Vec<_>>()
            .await
            .iter()
            .all(Result::is_ok)
    );
    assert_eq!(
        checkpoint
            .load(6310, 6311, &Cancellation::new())
            .await
            .unwrap_err()
            .code,
        halo::agent::ErrorCode::NotFound
    );
    let second = checkpoint
        .load(6310, 6312, &Cancellation::new())
        .await
        .unwrap();
    assert_eq!(second["nodes"]["echo"]["executions"]["2"]["exec_id"], 2);
}
