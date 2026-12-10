//! End-to-end Workflow acceptance with a real DeepSeek-backed Agent node.

use std::sync::{
    Arc,
    atomic::{AtomicI64, AtomicUsize, Ordering},
};

use futures_util::StreamExt;
use halo::{
    agent::workflow::{
        Builder,
        graph::{END, START},
    },
    agent::{
        self, Cancellation, Error, Input, Message, Payload,
        checkpoint::Checkpoint as _,
        core::provider::{
            deepseek::DeepSeek,
            vllm::{Config, Vllm},
        },
        event::Event,
        message::Role,
        model::chat,
        permission::{Behavior, Decision, Permission, Request as PermissionRequest},
        tool::{Call, Tool, ToolDefinition},
    },
};
use serde_json::json;

fn text_input(value: &str) -> Input {
    Input {
        metadata: Default::default(),
        payload: vec![Payload::text(value)],
    }
}

struct ApprovalClock(Arc<AtomicUsize>);

impl Tool for ApprovalClock {
    fn definition(&self) -> &ToolDefinition {
        static DEFINITION: std::sync::LazyLock<ToolDefinition> =
            std::sync::LazyLock::new(|| ToolDefinition {
                name: "current_time".into(),
                description: "返回当前 Unix 时间戳（秒）".into(),
                parameters: serde_json::from_value(json!({
                    "type":"object",
                    "properties":{},
                    "additionalProperties":false
                }))
                .expect("valid clock schema"),
            });
        &DEFINITION
    }

    async fn call(&self, _: &Call, _: &Cancellation) -> Result<Message, Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| Error::new("INTERNAL", error.to_string()))?
            .as_secs();
        Ok(Message::function(json!({"unix_seconds":timestamp})))
    }
}

struct AskForApproval;

fn next_workflow_approval_id() -> i64 {
    static NEXT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(8_273_100);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

fn next_team_id() -> i64 {
    static NEXT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(9_300_100);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

impl Permission for AskForApproval {
    async fn check(&self, _: &PermissionRequest, _: &Cancellation) -> Result<Decision, Error> {
        Ok(Decision {
            behavior: Behavior::Ask,
            reason: Some("Approve reading the live clock".into()),
        })
    }
}

#[derive(Clone, Default)]
struct ModelGate {
    entered: Arc<std::sync::atomic::AtomicBool>,
    release: Arc<tokio::sync::Notify>,
}

impl halo::agent::middleware::Middleware for ModelGate {
    async fn before_model(&self, _: &mut serde_json::Value, _: &Cancellation) -> Result<(), Error> {
        if !self.entered.swap(true, Ordering::AcqRel) {
            self.release.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires a real DeepSeek API key"]
async fn workflow_runs_embedded_agent_with_real_model() {
    let provider = DeepSeek::builder()
        .base_url(
            std::env::var("DEEPSEEK_BASE_URL")
                .unwrap_or_else(|_| "https://api.deepseek.com".into()),
        )
        .api_key(std::env::var("DEEPSEEK_API_KEY").expect("set DEEPSEEK_API_KEY"))
        .build()
        .expect("construct the real DeepSeek provider");
    let model = provider
        .chat(
            chat::Config::new(
                std::env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-flash".into()),
            )
            .options(serde_json::Map::from_iter([(
                "thinking".into(),
                json!({"type":"enabled"}),
            )])),
        )
        .expect("construct the real Chat model");
    let gate = ModelGate::default();
    let worker = agent::chat()
        .middleware(gate.clone())
        .model(model)
        .system_prompt("Follow the user's exact output instruction.")
        .build()
        .expect("build the real Agent");

    let mut builder = Builder::new("live-deepseek-agent-workflow");
    builder
        .add_agent_node("agent", worker)
        .expect("add the Agent as a Workflow node");
    builder.add_edge(START, "agent").expect("connect START");
    builder
        .add_edge("agent", END)
        .expect("connect Agent to END");

    let workflow = builder.compile().expect("compile the Workflow");
    let next_id = Arc::new(AtomicI64::new(8_271_002));
    let ids = Arc::clone(&next_id);
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let workflow = || {
        halo::agent::workflow::with_compile(workflow.clone()).with_checkpoint(checkpoint.clone())
    };
    let user =
        text_input("Reply with exactly this token and nothing else: HEART_WORKFLOW_AGENT_OK");
    // Store the scene before polling the original Run. Recovery must apply
    // the saved non-streaming mode to real embedded Agent output.
    let original = workflow().with_id_fn(|| panic!("unpolled run allocates no IDs"));
    let run = original
        .run(Cancellation::new(), 8_271_001, 8_271_001, user, false)
        .await
        .expect("initialize the real Workflow");
    checkpoint
        .save(
            8_271_001,
            8_271_001,
            serde_json::to_value(run.state().unwrap()).unwrap(),
            &Cancellation::new(),
        )
        .await
        .expect("save the initialized scene");
    drop(run);
    drop(original);
    let runtime = workflow().with_id_fn(move || ids.fetch_add(1, Ordering::SeqCst));
    let mut events = runtime
        .run(
            Cancellation::new(),
            8_271_001,
            8_271_001,
            Input::default(),
            true,
        )
        .await
        .expect("recover the live Workflow");
    assert!(!events.state().unwrap().stream);
    // Advance the real Agent as far as its before_model hook, without any
    // model event or terminal result having been delivered.
    let mut next = Box::pin(events.next());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            assert!(futures_util::poll!(next.as_mut()).is_pending());
            if gate.entered.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the real Agent reaches before_model");
    drop(next);
    let active = events.state().unwrap();
    let attempt = &active.nodes["agent"]
        .executions
        .values()
        .next()
        .unwrap()
        .attempts[0];
    assert_eq!(attempt.agent.as_ref().unwrap()["type"], "chat");
    gate.release.notify_one();

    let mut final_text = String::new();
    while let Some(event) = events.next().await {
        let event = event.expect("Workflow event");
        assert!(
            !matches!(event, Event::Delta { .. }),
            "recovery must keep the saved mode"
        );
        if let Event::Complete { message, .. } = event
            && message.role == halo::agent::message::Role::Assistant
        {
            final_text = message
                .parts
                .iter()
                .filter(|part| part.r#type == "text")
                .filter_map(|part| part.data.get("value").and_then(|value| value.as_str()))
                .collect::<String>();
        }
    }
    assert!(
        final_text.contains("HEART_WORKFLOW_AGENT_OK"),
        "real model did not follow the requested output: {final_text:?}"
    );
    assert_eq!(
        events.state().unwrap_err().code,
        halo::agent::ErrorCode::NotFound
    );
    let state: halo::agent::workflow::State = serde_json::from_value(
        checkpoint
            .load(8_271_001, 8_271_001, &Cancellation::new())
            .await
            .unwrap(),
    )
    .unwrap();
    let execution = state.nodes["agent"]
        .executions
        .values()
        .next()
        .expect("Workflow should persist the Agent execution");
    assert_eq!(
        execution.status,
        halo::agent::workflow::node::status::execution::Status::Succeeded
    );
    assert!(execution.attempts[0].usage.is_some());
    println!("LIVE_WORKFLOW_AGENT_OUTPUT={final_text}");
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn workflow_runs_embedded_static_team_with_real_model() {
    let provider = Vllm::new(Config {
        base_url: std::env::var("HEART_VLLM_BASE_URL").expect("set HEART_VLLM_BASE_URL"),
        api_key: std::env::var("HEART_VLLM_API_KEY").expect("set HEART_VLLM_API_KEY"),
        ..Config::default()
    })
    .expect("construct real VLLM provider");
    let model = || {
        provider
            .chat(
                chat::Config::new(std::env::var("HEART_VLLM_MODEL").expect("set HEART_VLLM_MODEL"))
                    .options(serde_json::Map::from_iter([(
                        "chat_template_kwargs".into(),
                        json!({"enable_thinking": false}),
                    )])),
            )
            .expect("construct real VLLM Chat")
    };
    let researcher = agent::chat()
        .model(model())
        .system_prompt("你是 researcher。收到任务后只回复 RESEARCH_OK。")
        .build()
        .expect("build researcher");
    let team = agent::team()
        .leader(
            agent::react()
                .model(model())
                .system_prompt(
                    "你是 Team Leader。必须且只调用一次 team_assign，把完整 agent::Input 任务交给 researcher。team_assign 的参数必须是合法 JSON 对象，严格包含 name 和 input 两个字段，input 必须包含 metadata 对象与 payload 数组。不要在 JSON 中加入注释、XML、字符串类型标签或额外文本。成员完成后只回复一句汇总。",
                ),
        )
        .member(
            agent::SubAgent::new("researcher", researcher)
                .expect("register researcher")
                .description("负责研究"),
        )
        .with_id_fn(next_team_id)
        .build()
        .expect("build Team");
    let mut builder = Builder::new("live-team-workflow");
    builder
        .add_agent_node("team", team)
        .expect("add Team as Workflow Agent node");
    builder.add_edge(START, "team").expect("connect START");
    builder.add_edge("team", END).expect("connect END");
    let workflow = builder.compile().expect("compile Team Workflow");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let runtime = halo::agent::workflow::with_compile(workflow)
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(next_team_id);
    let user = text_input("协调 researcher 完成研究并汇总结果。");
    let mut events = runtime
        .run(Cancellation::new(), 9_300_001, 9_300_001, user, true)
        .await
        .expect("run Team Workflow");
    let mut member_events = 0usize;
    while let Some(event) = events.next().await {
        let event = event.expect("Team Workflow event");
        let message = match event {
            Event::Delta { message } | Event::Complete { message, .. } => message,
        };
        if message.metadata.contains_key("node_id") {
            member_events += 1;
        }
    }
    assert!(
        member_events > 0,
        "Workflow must expose embedded Team member events"
    );
    let state: halo::agent::workflow::State = serde_json::from_value(
        checkpoint
            .load(9_300_001, 9_300_001, &Cancellation::new())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        state.nodes["team"].status,
        halo::agent::workflow::node::status::Status::Succeeded
    );
}

#[tokio::test]
#[ignore = "requires a real DeepSeek API key"]
async fn workflow_forwards_a_real_partial_complete_after_cancellation() {
    let provider = DeepSeek::builder()
        .base_url(
            std::env::var("DEEPSEEK_BASE_URL")
                .unwrap_or_else(|_| "https://api.deepseek.com".into()),
        )
        .api_key(std::env::var("DEEPSEEK_API_KEY").expect("set DEEPSEEK_API_KEY"))
        .build()
        .expect("construct the real DeepSeek provider");
    let model = provider
        .chat(chat::Config::new(
            std::env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-flash".into()),
        ))
        .expect("construct the real Chat model");
    let worker = agent::chat()
        .model(model)
        .system_prompt(
            "Write a detailed, multi-paragraph explanation of how the water cycle works.",
        )
        .build()
        .expect("build the real Agent");

    let mut builder = Builder::new("live-workflow-agent-cancellation");
    builder
        .add_agent_node("agent", worker)
        .expect("add the Agent as a Workflow node");
    builder.add_edge(START, "agent").expect("connect START");
    builder
        .add_edge("agent", END)
        .expect("connect Agent to END");
    let workflow = builder.compile().expect("compile the Workflow");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let runtime = halo::agent::workflow::with_compile(workflow)
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(|| 8_272_002);
    let user = text_input("Explain the water cycle in detail.");
    let cancellation = Cancellation::new();
    let mut events = runtime
        .run(cancellation.clone(), 8_272_001, 8_272_001, user, true)
        .await
        .expect("run the real Workflow");

    let first = tokio::time::timeout(std::time::Duration::from_secs(60), events.next())
        .await
        .expect("real Provider should stream its first Delta")
        .expect("Workflow should emit a Delta")
        .expect("real Provider event should succeed");
    assert!(matches!(first, Event::Delta { .. }));
    cancellation.cancel();

    let rest = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("Workflow should close after cancellation");
    let partial = rest
        .iter()
        .filter_map(|event| match event.as_ref().ok()? {
            Event::Complete {
                message,
                usage,
                finish_reason,
            } if finish_reason.as_deref() == Some("cancelled") => Some((message, usage.as_ref())),
            _ => None,
        })
        .next_back()
        .expect("Workflow should forward the Agent's partial cancelled Complete");
    assert!(!partial.0.parts.is_empty() || !partial.0.values.is_empty());
    assert!(partial.1.and_then(|usage| usage.total).unwrap_or_default() > 0);
    assert!(
        rest.iter()
            .any(|event| matches!(event, Err(error) if error.code.as_str() == "CANCELLED"))
    );
    assert_eq!(
        checkpoint
            .load(8_272_001, 8_272_001, &Cancellation::new())
            .await
            .unwrap()["status"],
        "cancelled"
    );
    println!("LIVE_WORKFLOW_CANCELLED_PARTIAL={:?}", partial.0);
}

struct Review(Arc<AtomicUsize>);

impl halo::agent::node::Node<Error> for Review {
    async fn call(
        &self,
        message: Message,
        _: Cancellation,
    ) -> Result<halo::agent::node::Signal<Message>, Error> {
        use halo::agent::node::{Signal, Wait};
        self.0.fetch_add(1, Ordering::SeqCst);
        if message
            .parts
            .first()
            .is_some_and(|part| part.data["value"] == "本地审核通过")
        {
            Ok(Signal::Complete(Message::function(
                json!({"reviewed":true}),
            )))
        } else {
            Ok(Signal::Wait(Wait {
                wait_id: "review".into(),
            }))
        }
    }
}

#[tokio::test]
#[ignore = "requires real HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_workflow_agent_waits_for_approval_then_resumes_the_live_tool_step() {
    let provider = Vllm::new(Config {
        base_url: std::env::var("HEART_VLLM_BASE_URL").expect("set HEART_VLLM_BASE_URL"),
        api_key: std::env::var("HEART_VLLM_API_KEY").expect("set HEART_VLLM_API_KEY"),
        ..Config::default()
    })
    .expect("construct real VLLM provider");
    let model = provider
        .chat(
            chat::Config::new(std::env::var("HEART_VLLM_MODEL").expect("set HEART_VLLM_MODEL"))
                .options(serde_json::Map::from_iter([(
                    "chat_template_kwargs".into(),
                    json!({"enable_thinking":false}),
                )])),
        )
        .expect("construct real Chat");
    let calls = Arc::new(AtomicUsize::new(0));
    let question_ids = Arc::new(std::sync::atomic::AtomicI64::new(8_273_500));
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let gate = ModelGate::default();
    let worker = agent::react()
        .model(model)
        .middleware(gate.clone())
        .system_prompt(
            "第一步必须直接发起一次 current_time 工具调用，arguments 必须为空对象，不要先输出解释文字。该工具需要用户批准，批准前不能执行；批准后只使用工具返回的真实 Unix 时间戳回答。",
        )
        .tools(ApprovalClock(Arc::clone(&calls)))
        .permission(AskForApproval)
        .with_id_fn({
            let question_ids = question_ids.clone();
            move || question_ids.fetch_add(1, Ordering::SeqCst)
        })
        .system_time({
            let clock_calls = clock_calls.clone();
            move || {
                clock_calls.fetch_add(1, Ordering::SeqCst);
                jiff::Zoned::now().to_string()
            }
        })
        .build()
        .expect("build embedded ReAct Agent");

    let mut builder = Builder::new("live-workflow-agent-approval");
    builder
        .add_agent_node("agent", worker)
        .expect("add Agent node");
    builder.add_edge(START, "agent").expect("connect START");
    builder.add_edge("agent", END).expect("connect END");
    let review_calls = Arc::new(AtomicUsize::new(0));
    let completed_calls = Arc::new(AtomicUsize::new(0));
    let completed = completed_calls.clone();
    let mut review = Builder::new("live-workflow-review");
    review
        .add_node("prepare", move |message: Message, _: Cancellation| {
            let completed = completed.clone();
            async move {
                completed.fetch_add(1, Ordering::SeqCst);
                Ok::<_, Error>(message)
            }
        })
        .unwrap();
    review
        .add_node("review", Review(review_calls.clone()))
        .unwrap();
    review.add_edge(START, "prepare").unwrap();
    review.add_edge("prepare", "review").unwrap();
    review.add_edge("review", END).unwrap();
    builder
        .add_graph_node("review_graph", &review.compile().unwrap())
        .unwrap();
    builder.add_edge(START, "review_graph").unwrap();
    builder.add_edge("review_graph", END).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let checkpoint =
        Arc::new(halo::agent::core::checkpoint::file::File::new(directory.path()).unwrap());
    let session_id = 8_273_002;
    let chat_id = 8_273_001;
    let workflow = builder.compile().expect("compile Workflow");
    let workflow_clock_calls = Arc::new(AtomicUsize::new(0));
    let workflow_time = "2026-12-10T12:00:00+08:00";
    let runtime = halo::agent::workflow::with_compile(workflow.clone())
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(next_workflow_approval_id)
        .system_time({
            let workflow_clock_calls = workflow_clock_calls.clone();
            move || {
                workflow_clock_calls.fetch_add(1, Ordering::SeqCst);
                workflow_time.into()
            }
        });

    let initial = text_input("查询当前 Unix 时间戳，先申请工具权限。");
    let mut events = runtime
        .run(
            Cancellation::new(),
            session_id,
            chat_id,
            initial.clone(),
            true,
        )
        .await
        .expect("start Workflow");
    // Let the ordinary Node establish the first FIFO entry while the Agent
    // is gated before its real model call.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let mut next = Box::pin(events.next());
            match futures_util::poll!(next.as_mut()) {
                std::task::Poll::Ready(Some(event)) => {
                    event.expect("Workflow event");
                }
                std::task::Poll::Ready(None) => panic!("Workflow closed before waiting"),
                std::task::Poll::Pending => {}
            }
            drop(next);
            let state = serde_json::to_value(events.state().unwrap()).unwrap();
            if state["waits"][0]["wait_id"] == "review" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ordinary Node enters the shared FIFO");
    gate.release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let event = events.next().await.expect("Workflow remains active")?;
            if matches!(
                event,
                Event::Complete {
                    finish_reason: None,
                    ..
                }
            ) {
                return Ok::<_, Error>(());
            }
        }
    })
    .await
    .expect("real model should ask for approval")
    .expect("approval question event");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "approval gates the Tool");
    assert_eq!(question_ids.load(Ordering::SeqCst), 8_273_501);
    assert!(clock_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(workflow_clock_calls.load(Ordering::SeqCst), 1);
    let before = checkpoint
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .unwrap();
    assert_eq!(before["waits"].as_array().unwrap().len(), 2);
    assert_eq!(before["waits"][0]["wait_id"], "review");
    assert!(before["waits"][1]["step"].is_string());
    assert_eq!(review_calls.load(Ordering::SeqCst), 1);

    // Rebuild the Workflow handle before submitting the response. This is the
    // same sequence used after a process restart: run restores the waiting
    // scene and reattaches the Event Stream, then reply delivers FIFO input.
    drop(events);
    drop(runtime);
    let restored = halo::agent::workflow::with_compile(workflow)
        .with_checkpoint(checkpoint.clone())
        .with_id_fn(next_workflow_approval_id)
        .system_time(|| panic!("recovery must use the saved Workflow time"));
    let mut events = restored
        .run(Cancellation::new(), session_id, chat_id, initial, true)
        .await
        .expect("restore Workflow waiting state");
    events
        .reply(Cancellation::new(), text_input("本地审核通过"))
        .await
        .expect("restore the saved FIFO and route the first reply to the Node");
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut reviewed = false;
        let mut asked = false;
        while !reviewed || !asked {
            let event = events
                .next()
                .await
                .expect("restored Workflow remains active")?;
            if let Event::Complete {
                message,
                finish_reason: None,
                ..
            } = event
            {
                reviewed |= message.values.get("reviewed") == Some(&json!(true));
                asked |= message
                    .metadata
                    .get("node_id")
                    .and_then(serde_json::Value::as_str)
                    == Some("agent");
            }
        }
        Ok::<_, Error>(())
    })
    .await
    .expect("the restored Node and Agent both become ready")
    .expect("restored Workflow event");
    assert_eq!(
        events.state().unwrap().status,
        halo::agent::workflow::Status::Paused
    );
    assert_eq!(review_calls.load(Ordering::SeqCst), 2);
    assert_eq!(completed_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the Node's reply cannot approve the Agent"
    );

    let invalid = Input {
        payload: vec![Payload {
            r#type: "tool_call".into(),
            data: json!({"call_id":"unexpected", "name":"current_time", "arguments":{}}),
            mime_type: None,
        }],
        ..Default::default()
    };
    let error = events
        .reply(Cancellation::new(), invalid)
        .await
        .expect_err("a tool call cannot answer an approval question");
    assert_eq!(error.code, halo::agent::ErrorCode::InvalidArguments);

    let approval = Input {
        metadata: serde_json::Map::from_iter([
            ("chat_id".into(), json!(chat_id)),
            ("session_id".into(), json!(session_id)),
        ]),
        payload: vec![Payload {
            r#type: "json".into(),
            data: json!({"value":{"approved":true}}),
            mime_type: None,
        }],
    };
    events
        .reply(Cancellation::new(), approval)
        .await
        .expect("submit approval to the embedded Agent");
    let output = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("Workflow should finish after approval");
    assert!(output.iter().all(Result::is_ok), "{output:?}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "Tool executes once after approval"
    );

    let timestamp = output
        .iter()
        .filter_map(|event| match event.as_ref().ok()? {
            Event::Complete { message, .. } if message.role == Role::Assistant => Some(message),
            _ => None,
        })
        .flat_map(|message| message.parts.iter())
        .filter(|part| part.r#type == "text")
        .filter_map(|part| part.data.get("value").and_then(|value| value.as_str()))
        .flat_map(|text| text.split(|character: char| !character.is_ascii_digit()))
        .find(|candidate| candidate.len() == 10)
        .and_then(|candidate| candidate.parse::<u64>().ok())
        .expect("final response must use the live Tool timestamp");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after Unix epoch")
        .as_secs();
    assert!(timestamp.abs_diff(now) <= 10);
    let saved = checkpoint
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .expect("Workflow Checkpoint was persisted");
    assert_eq!(saved["status"], "succeeded");
    let parent = saved["nodes"]["review_graph"]["executions"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    let child = &parent["attempts"][0]["graph"]["nodes"]["review"]["executions"];
    let review = child.as_object().unwrap().values().next().unwrap();
    assert_eq!(review["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(review["waits"]["review"]["status"], "resolved");
    assert_eq!(completed_calls.load(Ordering::SeqCst), 1);
    assert_eq!(saved["initial"][0]["values"]["system_time"], workflow_time);
    println!("LIVE_WORKFLOW_APPROVAL_TIMESTAMP={timestamp}");
}
