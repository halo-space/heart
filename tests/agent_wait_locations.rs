//! Native waiting-position validation, not a completed live reply consumer.
use futures_util::StreamExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use halo::agent::{Cancellation, Message, Messages, event::Event};
use halo::{
    agent::checkpoint::Checkpoint,
    agent::core,
    agent::message::Role,
    agent::model::content::part::Part,
    agent::state::State,
    agent::wait::{Node, Wait},
    agent::{self, Agent, Input},
};
use serde_json::{Value, json};

struct ObservedChat<C> {
    inner: C,
    calls: Arc<AtomicUsize>,
}

impl<C: halo::agent::model::chat::Chat> halo::agent::model::chat::Chat for ObservedChat<C> {
    type Stream = C::Stream;

    async fn stream(
        &self,
        request: halo::agent::model::chat::Request,
    ) -> Result<Self::Stream, halo::agent::model::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.stream(request).await
    }
}

fn model(calls: Arc<AtomicUsize>) -> ObservedChat<halo::agent::core::provider::vllm::chat::Chat> {
    let provider = halo::agent::core::provider::vllm::Vllm::builder()
        .base_url("http://127.0.0.1:1/v1")
        .api_key("compile-only")
        .build()
        .unwrap();
    let chat = provider
        .chat(halo::agent::model::chat::Config::new("compile-only"))
        .unwrap();
    ObservedChat { inner: chat, calls }
}

fn input() -> Input {
    serde_json::from_value(json!({"metadata":{"chat_id":1001},"payload":[{"type":"text","data":{"value":"question"}}]})).unwrap()
}

fn step(id: &str, reply_id: i64) -> Value {
    let mut question = Message::new(Role::Assistant);
    question.metadata.insert("chat_id".into(), json!(1001));
    question.metadata.insert("reply_id".into(), json!(reply_id));
    serde_json::to_value(halo::agent::state::node::Step {
        id: id.into(),
        kind: "human".into(),
        status: halo::agent::state::node::status::step::Status::Waiting,
        waits: [(
            reply_id,
            halo::agent::state::node::Wait {
                count: 1,
                kind: "approval".into(),
                status: halo::agent::state::node::status::wait::Status::Waiting,
                question,
                feedback: Default::default(),
            },
        )]
        .into(),
        ..Default::default()
    })
    .unwrap()
}

fn selected_messages(steps: &[Value]) -> Value {
    let mut system = Message::new(Role::System);
    system.content.push(Part::text("system"));
    let mut user = Message::new(Role::User);
    user.content.push(Part::text("question"));
    let Some(call) = steps.iter().find_map(|step| step.get("call")) else {
        return serde_json::to_value(Messages::new([system, user])).unwrap();
    };
    let mut message = Message::new(Role::Assistant);
    message.content.push(Part {
        r#type: "tool_call".into(),
        data: json!({
            "call_id": call["call_id"],
            "name": call["name"],
            "arguments": call["arguments"],
        })
        .as_object()
        .unwrap()
        .clone(),
        mime_type: None,
    });
    serde_json::to_value(Messages::new([system, user, message])).unwrap()
}

fn attempt(steps: Vec<Value>, nodes: Value, agent: Value) -> Value {
    json!({"idx":0,"status":"waiting","created_time":1,"finished_time":null,
        "usage":null,"finish_reason":null,"steps":steps,"messages":selected_messages(&steps),"nodes":nodes,
        "agent":agent,"error":null})
}

fn execution(exec_id: i64, attempt: Value) -> Value {
    json!({"exec_id":exec_id,"attempts":[attempt],"messages":[],"usage":null,"error":null})
}

fn node(exec_id: i64, steps: Vec<Value>, nodes: Value, agent: Value) -> Value {
    json!({"status":"waiting","messages":null,"usage":null,
        "execution":execution(exec_id,attempt(steps,nodes,agent))})
}

fn coordinate(id: &str, exec_id: i64) -> Value {
    json!({"node_id":id,"exec_id":exec_id,"idx":0})
}

fn scene(steps: Vec<Value>) -> Value {
    let parsed_steps: Vec<halo::agent::state::node::Step> = steps
        .iter()
        .cloned()
        .map(|value| serde_json::from_value(value).unwrap())
        .collect();
    serde_json::to_value(State {
        chat_id: Some(1001),
        r#type: "agent".into(),
        status: halo::agent::state::Status::Waiting,
        messages: serde_json::from_value(selected_messages(&steps)).unwrap(),
        steps: parsed_steps,
        ..Default::default()
    })
    .unwrap()
}

fn positioned(mut base: Value, nodes: Vec<Value>) -> Value {
    let mut original = input();
    original.metadata.insert("session_id".into(), json!(1001));
    base["query"] = serde_json::to_value(original).unwrap();
    base["messages"] = selected_messages(&[]);
    base["status"] = json!("waiting");
    base["final_message"] = Value::Null;
    base["final_usage"] = Value::Null;
    base["finish_reason"] = Value::Null;
    base["error"] = Value::Null;
    base["waits"] = json!([{"nodes":nodes,"step":"review"}]);
    base
}

async fn reject<A: Agent>(
    agent: &A,
    checkpoint: &core::checkpoint::Memory,
    calls: &AtomicUsize,
    state: Value,
    code: &str,
    message: &str,
) {
    // Every fixture remains representable by the canonical State, while the
    // same saved JSON retains each Agent's own additional recovery fields.
    let _: State = serde_json::from_value(state.clone()).unwrap();
    checkpoint
        .save(1001, state.clone(), &Cancellation::new())
        .await
        .unwrap();
    let before = calls.load(Ordering::SeqCst);
    let error = match agent
        .run(1001, 1001, input(), false, Cancellation::new())
        .await
    {
        Err(error) => Some(error),
        Ok(events) => {
            futures_util::pin_mut!(events);
            match events.next().await {
                Some(Err(error)) => Some(error),
                Some(Ok(Event::Complete { message, .. })) if code == "WAITING" => {
                    assert!(message.metadata.get("reply_id").is_some());
                    None
                }
                Some(Ok(event)) => panic!("waiting position unexpectedly emitted {event:?}"),
                None => panic!("waiting position unexpectedly ended without an error"),
            }
        }
    };
    if let Some(error) = error {
        assert_eq!(error.code, code);
        assert_eq!(error.message, message);
        assert_eq!(
            checkpoint.load(1001, &Cancellation::new()).await.unwrap(),
            state
        );
    } else {
        assert_eq!(code, "WAITING");
        let saved = checkpoint.load(1001, &Cancellation::new()).await.unwrap();
        assert_eq!(saved["waits"], state["waits"]);
        assert_eq!(saved["steps"], state["steps"]);
    }
    assert_eq!(calls.load(Ordering::SeqCst), before);
}

async fn cases<A: Agent>(
    agent: A,
    checkpoint: Arc<core::checkpoint::Memory>,
    calls: Arc<AtomicUsize>,
) {
    let base = serde_json::to_value(State {
        chat_id: Some(1001),
        r#type: "agent".into(),
        status: halo::agent::state::Status::Succeeded,
        ..Default::default()
    })
    .unwrap();
    let mut root = positioned(base.clone(), vec![]);
    root["steps"] = json!([step("review", 5001)]);
    root["messages"] = selected_messages(root["steps"].as_array().unwrap());
    reject(
        &agent,
        &checkpoint,
        &calls,
        root.clone(),
        "WAITING",
        "saved wait requires its dedicated consumer",
    )
    .await;

    for count in [0, 2] {
        let mut invalid_count = root.clone();
        invalid_count["steps"][0]["waits"]["5001"]["count"] = json!(count);
        reject(
            &agent,
            &checkpoint,
            &calls,
            invalid_count,
            "INVALID_STATE",
            "invalid Agent Step waiting record",
        )
        .await;
    }

    let mut planned = positioned(base.clone(), vec![coordinate("research", 7001)]);
    planned["graph"] = json!({"plan":{"version":1,"nodes":{"research":{"name":"research","objective":"research"}},"edges":[]}});
    planned["nodes"] =
        json!({"research":node(7001,vec![step("review",5001)],json!({}),Value::Null)});
    reject(
        &agent,
        &checkpoint,
        &calls,
        planned.clone(),
        "WAITING",
        "saved wait requires its dedicated consumer",
    )
    .await;

    let mut unrelated = planned.clone();
    let mut finished = attempt(vec![], json!({}), Value::Null);
    finished["status"] = json!("succeeded");
    unrelated["execution"] = execution(6000, finished);
    reject(
        &agent,
        &checkpoint,
        &calls,
        unrelated,
        "WAITING",
        "saved wait requires its dedicated consumer",
    )
    .await;

    let child = node(9102, vec![], json!({}), scene(vec![step("review", 5002)]));
    let mut direct = positioned(base.clone(), vec![coordinate("9101", 9102)]);
    direct["execution"] = execution(6000, attempt(vec![], json!({"9101":child}), Value::Null));
    reject(
        &agent,
        &checkpoint,
        &calls,
        direct.clone(),
        "WAITING",
        "saved wait requires its dedicated consumer",
    )
    .await;

    let mut nested = positioned(
        planned.clone(),
        vec![coordinate("research", 7001), coordinate("9101", 9102)],
    );
    nested["nodes"]["research"]["execution"]["attempts"][0]["steps"] = json!([]);
    nested["nodes"]["research"]["execution"]["attempts"][0]["nodes"] = json!({"9101":child});
    reject(
        &agent,
        &checkpoint,
        &calls,
        nested.clone(),
        "WAITING",
        "saved wait requires its dedicated consumer",
    )
    .await;

    // A child's own Plan remains inside its Attempt.agent scene; repeated
    // Step IDs in other owners must not change this exact containment route.
    let mut deep = nested.clone();
    let inner = &mut deep["nodes"]["research"]["execution"]["attempts"][0]["nodes"]["9101"]["execution"]
        ["attempts"][0]["agent"];
    inner["steps"] = json!([]);
    inner["nodes"] = json!({"inner":node(9200,vec![step("review",5003)],json!({}),Value::Null)});
    inner["graph"] = json!({"plan":{"version":1,"nodes":{"inner":{"name":"inner","objective":"inner"}},"edges":[]}});
    deep["waits"][0]["nodes"]
        .as_array_mut()
        .unwrap()
        .push(coordinate("inner", 9200));
    reject(
        &agent,
        &checkpoint,
        &calls,
        deep.clone(),
        "WAITING",
        "saved wait requires its dedicated consumer",
    )
    .await;

    let mut bad = deep;
    bad["nodes"]["research"]["execution"]["attempts"][0]["nodes"]["9101"]["execution"]["attempts"]
        [0]["agent"]["status"] = json!("succeeded");
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator Agent scene is not active",
    )
    .await;

    let mut bad = planned.clone();
    bad["waits"][0]["nodes"][0]["exec_id"] = json!(6999);
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator execution identity is stale",
    )
    .await;
    let mut bad = planned.clone();
    let mut current = bad["nodes"]["research"]["execution"]["attempts"][0].clone();
    current["idx"] = json!(1);
    bad["nodes"]["research"]["execution"]["attempts"]
        .as_array_mut()
        .unwrap()
        .push(current);
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator attempt is not current",
    )
    .await;
    let mut bad = root.clone();
    bad["waits"] = json!([]);
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "Agent waiting question has no active locator",
    )
    .await;
    let mut bad = nested.clone();
    bad["waits"] = json!([]);
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "Agent waiting question has no active locator",
    )
    .await;
    let mut bad = root.clone();
    bad["steps"]
        .as_array_mut()
        .unwrap()
        .push(step("other", 5002));
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "Agent waiting question has no active locator",
    )
    .await;

    let mut bad = root.clone();
    bad["steps"]
        .as_array_mut()
        .unwrap()
        .push(step("review", 5002));
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator Step identity is ambiguous",
    )
    .await;
    let mut bad = root.clone();
    bad["steps"][0]["waits"]["5001"]["status"] = json!("resolved");
    bad["steps"][0]["waits"]["5001"]["feedback"] = json!([Message::new(Role::User)]);
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator has no unresolved question",
    )
    .await;
    let mut bad = root.clone();
    bad["waits"]
        .as_array_mut()
        .unwrap()
        .push(root["waits"][0].clone());
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "duplicate Agent waiting locator",
    )
    .await;
    let mut bad = root.clone();
    bad["steps"]
        .as_array_mut()
        .unwrap()
        .push(step("other", 5001));
    bad["waits"]
        .as_array_mut()
        .unwrap()
        .push(json!({"nodes":[],"step":"other"}));
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "Agent waiting reply identity is ambiguous",
    )
    .await;
    let mut bad = planned.clone();
    bad["execution"] = execution(
        6000,
        attempt(
            vec![],
            json!({"research":node(7001,vec![step("review",5001)],json!({}),Value::Null)}),
            Value::Null,
        ),
    );
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator node ownership is ambiguous",
    )
    .await;
    let mut bad = planned;
    bad["nodes"]["research"]["status"] = json!("succeeded");
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator references an inactive execution",
    )
    .await;
    let mut bad = nested;
    bad["nodes"]["research"]["execution"]["attempts"][0]["nodes"]["9101"]["execution"]["attempts"]
        [0]["agent"]["status"] = json!("succeeded");
    reject(
        &agent,
        &checkpoint,
        &calls,
        bad,
        "INVALID_STATE",
        "waiting locator Agent scene is not active",
    )
    .await;
}

#[tokio::test]
async fn restored_locations_follow_current_containment_without_dispatch_or_rewriting() {
    let calls = Arc::new(AtomicUsize::new(0));
    let checkpoint = Arc::new(core::checkpoint::Memory::new());
    cases(
        agent::chat()
            .model(model(calls.clone()))
            .checkpoint(checkpoint.clone())
            .build()
            .unwrap(),
        checkpoint,
        calls,
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let checkpoint = Arc::new(core::checkpoint::Memory::new());
    cases(
        agent::react()
            .model(model(calls.clone()))
            .checkpoint(checkpoint.clone())
            .build()
            .unwrap(),
        checkpoint,
        calls,
    )
    .await;
}

#[test]
fn native_wait_array_preserves_fifo_and_exact_execution_coordinates() {
    let waits = vec![
        Wait {
            nodes: vec![Node {
                node_id: "z".into(),
                exec_id: 9_007_199_254_740_993,
                idx: 2,
            }],
            step: "tool_9".into(),
        },
        Wait {
            nodes: vec![],
            step: "tool_0".into(),
        },
    ];
    let state = State {
        waits: waits.clone(),
        ..Default::default()
    };
    let restored: State = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(restored.waits, waits);
    assert_eq!(
        serde_json::to_value(State::default()).unwrap()["waits"],
        json!([])
    );
}
