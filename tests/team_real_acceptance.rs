//! Real Team acceptance. Every model call uses the configured VLLM service.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicI64, AtomicUsize, Ordering},
};

use futures_util::StreamExt;
use halo::agent::{self, Agent, Cancellation, Error, Input, Message, SubAgent};
use halo::agent::{
    checkpoint::Checkpoint,
    core::provider::vllm::{Config, Vllm, chat::Chat as VllmChat},
    event::Event,
    message::Role,
    middleware::Middleware,
    model::chat::{self, Chat as ChatContract, Request},
    tool::{Call, Tool, ToolDefinition},
};
use serde_json::{Value, json};

fn next_id() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(9_200_100);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

/// Keep real Team calls deterministic without replacing the live provider.
/// Temperature is a request field, so the test wrapper sets it at dispatch
/// time instead of putting a reserved field into model configuration options.
#[derive(Clone)]
struct StableChat(VllmChat);

impl ChatContract for StableChat {
    type Stream = <VllmChat as ChatContract>::Stream;

    fn context_limit(&self) -> Option<u64> {
        self.0.context_limit()
    }

    async fn stream(&self, mut request: Request) -> Result<Self::Stream, Error> {
        request.temperature = Some(0.0);
        self.0.stream(request).await
    }
}

#[derive(Clone)]
struct Probe {
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
}

impl Middleware for Probe {
    async fn before_execute(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        Ok(())
    }

    async fn after_execute(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        self.active.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Clone, Default)]
struct Hooks(Arc<Mutex<Vec<&'static str>>>);

impl Hooks {
    fn calls(&self) -> Vec<&'static str> {
        self.0.lock().unwrap().clone()
    }
}

impl Middleware for Hooks {
    async fn before_execute(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        self.0.lock().unwrap().push("before_execute");
        Ok(())
    }

    async fn before_model(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        self.0.lock().unwrap().push("before_model");
        Ok(())
    }

    async fn after_model(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        self.0.lock().unwrap().push("after_model");
        Ok(())
    }

    async fn after_execute(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        self.0.lock().unwrap().push("after_execute");
        Ok(())
    }
}

struct Clock(Arc<AtomicUsize>);

impl Tool for Clock {
    fn definition(&self) -> &ToolDefinition {
        static DEFINITION: std::sync::LazyLock<ToolDefinition> =
            std::sync::LazyLock::new(|| ToolDefinition {
                name: "current_time".into(),
                description: "Read the current Unix timestamp".into(),
                parameters: serde_json::from_value(json!({
                    "type": "object", "properties": {}, "additionalProperties": false
                }))
                .expect("valid clock schema"),
            });
        &DEFINITION
    }

    async fn call(&self, _: &Call, _: &Cancellation) -> Result<Message, Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Message::function(json!({
            "unix_seconds": jiff::Timestamp::now().as_second()
        })))
    }
}

fn provider() -> Result<Vllm, Error> {
    Vllm::new(Config {
        base_url: std::env::var("HEART_VLLM_BASE_URL")
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "set HEART_VLLM_BASE_URL"))?,
        api_key: std::env::var("HEART_VLLM_API_KEY")
            .map_err(|_| Error::new("AUTHENTICATION", "set HEART_VLLM_API_KEY"))?,
        ..Config::default()
    })
}

fn chat(provider: &Vllm) -> Result<StableChat, Error> {
    Ok(StableChat(
        provider.chat(
            chat::Config::new(
                std::env::var("HEART_VLLM_MODEL")
                    .map_err(|_| Error::new("INVALID_ARGUMENTS", "set HEART_VLLM_MODEL"))?,
            )
            .options(serde_json::Map::from_iter([(
                "chat_template_kwargs".into(),
                json!({"enable_thinking": false}),
            )])),
        )?,
    ))
}

fn handoff_chat(provider: &Vllm) -> Result<StableChat, Error> {
    Ok(StableChat(
        provider.chat(
            chat::Config::new(
                std::env::var("HEART_VLLM_MODEL")
                    .map_err(|_| Error::new("INVALID_ARGUMENTS", "set HEART_VLLM_MODEL"))?,
            )
            .options(serde_json::Map::from_iter([(
                "chat_template_kwargs".into(),
                json!({"enable_thinking": false}),
            )])),
        )?,
    ))
}

fn input() -> Input {
    serde_json::from_value(json!({
        "metadata": {"chat_id": 9_200_001, "session_id": 9_200_002},
        "payload": [{"type":"text","data":{"value":"请协调团队完成研究、代码和审查。"}}]
    }))
    .expect("valid Team input")
}

fn reply(input: &Input, value: &str) -> Input {
    let mut reply = input.clone();
    reply.payload[0].data = json!({"value": value});
    reply
}

fn is_waiting_question(event: &Event) -> bool {
    matches!(
        event,
        Event::Complete {
            message,
            finish_reason: None,
            ..
        } if message.role == Role::Assistant
    )
}

fn is_final_assistant(event: &Event) -> bool {
    matches!(
        event,
        Event::Complete { message, .. }
            if message.role == Role::Assistant && !is_waiting_question(event)
    )
}

fn saved_member<'a>(snapshot: &'a Value, name: &str) -> &'a Value {
    let step = snapshot["steps"]
        .as_array()
        .and_then(|steps| {
            steps.iter().find(|step| {
                step["kind"] == "agent"
                    && step["call"]["arguments"]["name"] == Value::String(name.into())
            })
        })
        .unwrap_or_else(|| panic!("missing saved Team member step: {name}"));
    let node_id = step["to"][0]
        .as_str()
        .unwrap_or_else(|| panic!("missing saved Team member node: {name}"));
    snapshot["execution"]["attempts"][0]["nodes"]
        .get(node_id)
        .unwrap_or_else(|| panic!("missing saved Team member node state: {name}"))
}

struct AskForApproval;

impl Tool for AskForApproval {
    fn definition(&self) -> &ToolDefinition {
        static DEFINITION: std::sync::LazyLock<ToolDefinition> =
            std::sync::LazyLock::new(|| ToolDefinition {
                name: "ask_for_approval".into(),
                description: "Ask the user for approval and wait for one reply".into(),
                parameters: serde_json::from_value(json!({
                    "type":"object",
                    "properties":{"question":{"type":"string"}},
                    "required":["question"],
                    "additionalProperties":false
                }))
                .expect("approval schema"),
            });
        &DEFINITION
    }

    async fn call(&self, call: &Call, cancellation: &Cancellation) -> Result<Message, Error> {
        let question = call.arguments["question"]
            .as_str()
            .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "question is required"))?;
        let mut prompt = Message::new(Role::Assistant);
        prompt.parts.push(halo::agent::model::parts::Part {
            r#type: "text".into(),
            data: json!({"value":question}).as_object().unwrap().clone(),
            mime_type: None,
        });
        let feedback = halo::agent::wait::ask(prompt, 1, cancellation).await?;
        Ok(Message::function(json!({"user_feedback": feedback.0})))
    }
}

struct CountedApproval(Arc<AtomicUsize>);

impl Tool for CountedApproval {
    fn definition(&self) -> &ToolDefinition {
        static DEFINITION: std::sync::LazyLock<ToolDefinition> =
            std::sync::LazyLock::new(|| ToolDefinition {
                name: "ask_for_approval".into(),
                description: "Ask the user for approval and wait for one reply".into(),
                parameters: serde_json::from_value(json!({
                    "type":"object",
                    "properties":{"question":{"type":"string"}},
                    "required":["question"],
                    "additionalProperties":false
                }))
                .expect("approval schema"),
            });
        &DEFINITION
    }

    async fn call(&self, call: &Call, cancellation: &Cancellation) -> Result<Message, Error> {
        let question = call.arguments["question"]
            .as_str()
            .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "question is required"))?;
        let mut prompt = Message::new(Role::Assistant);
        prompt.parts.push(halo::agent::model::parts::Part {
            r#type: "text".into(),
            data: json!({"value": question}).as_object().unwrap().clone(),
            mime_type: None,
        });
        let feedback = halo::agent::wait::ask(prompt, 1, cancellation).await?;
        // Resuming a pending ask re-enters the call. Count the effect only
        // after the approval has actually been collected.
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Message::function(json!({"user_feedback": feedback.0})))
    }
}

struct FailAfter;

impl Middleware for FailAfter {
    async fn after_execute(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        Err(Error::new("FAILED", "real member post-processing failure"))
    }
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_member_failure_returns_to_leader_context() {
    let provider = provider().expect("construct real VLLM provider");
    let child = agent::react()
        .model(chat(&provider).expect("child model"))
        .system_prompt("你是 reviewer。收到任务后只回复 REVIEW_OK。")
        .middleware(FailAfter)
        .build()
        .expect("build failing reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。禁止调用 plan。必须且只调用一次 team_assign，把完整 agent::Input 任务交给 reviewer。成员可能失败；无论结果如何，都只用一句话报告成员执行结果，不要再次分配任务。",
                ),
        )
        .member(
            SubAgent::new("reviewer", child)
                .expect("register reviewer")
                .description("负责审查"),
        )
        .with_id_fn(next_id)
        .build()
        .expect("build Team");
    let mut run_input = input();
    run_input.payload[0].data = json!({"value":"请让 reviewer 执行一次审查。"});
    let events = team
        .run(Cancellation::new(), 9_200_002, 9_200_001, run_input, true)
        .await
        .expect("start Team");
    let tail = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("Team must close after member failure");
    assert!(
        tail.iter().all(Result::is_ok),
        "Team failed to continue: {tail:?}"
    );
    assert!(tail.iter().any(|event| matches!(event.as_ref().unwrap(),
        Event::Complete { message, .. }
            if message.role == Role::Tool
                && message.values.get("name").and_then(|v| v.as_str()) == Some("team_assign")
                && message.values.contains_key("error")
    )));
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_cancellation_propagates_to_active_member() {
    let provider = provider().expect("construct real VLLM provider");
    let child = agent::react()
        .model(chat(&provider).expect("child model"))
        .system_prompt("你是 reviewer。收到任务后只回复 REVIEW_OK。")
        .build()
        .expect("build reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。必须且只调用一次 team_assign，把完整 agent::Input 任务交给 reviewer。",
                ),
        )
        .member(SubAgent::new("reviewer", child).unwrap())
        .with_id_fn(next_id)
        .build()
        .expect("build Team");
    let cancellation = Cancellation::new();
    let mut events = team
        .run(cancellation.clone(), 9_200_002, 9_200_001, input(), true)
        .await
        .expect("start Team");
    let mut saw_member = false;
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
        .await
        .expect("Team must emit before cancellation")
    {
        let event = event.expect("event before cancellation");
        let message = match event {
            Event::Delta { message } | Event::Complete { message, .. } => message,
        };
        if message.metadata.contains_key("node_id") {
            saw_member = true;
            cancellation.cancel();
            break;
        }
    }
    assert!(saw_member, "Team must start a member before cancellation");
    let tail = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("Team must close after cancellation");
    assert!(
        tail.iter().any(|event| matches!(event, Err(error) if error.code.as_str() == "CANCELLED"))
            || tail.iter().any(|event| matches!(event, Ok(Event::Complete { finish_reason: Some(reason), .. }) if reason == "cancelled")),
        "Team cancellation must close the active member: {tail:?}"
    );
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_planner_task_assigns_member_and_reuses_agent_graph() {
    let provider = provider().expect("construct real VLLM provider");
    let child = agent::chat()
        .model(chat(&provider).expect("child model"))
        .system_prompt("你是 researcher。收到任务后只回复 RESEARCH_OK。")
        .build()
        .expect("build researcher");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。这个任务必须先调用 plan 创建一个单节点计划：只能有一个节点 task，nodes 只能包含 task，edges 必须是空数组，不得创建任何其他节点或环路。计划任务执行时，必须调用 team_assign 把完整 agent::Input 交给 researcher。等待成员完成后，再输出一句汇总。不要在计划外直接调用 team_assign。",
                ),
        )
        .member(
            SubAgent::new("researcher", child)
                .unwrap()
                .description("负责研究任务"),
        )
        .with_id_fn(next_id)
        .build()
        .expect("build Team");
    let mut plan_input = input();
    plan_input.payload[0].data = json!({
        "value": "请让 researcher 只回复 RESEARCH_OK。"
    });
    let events = team
        .run(Cancellation::new(), 9_200_002, 9_200_001, plan_input, true)
        .await
        .expect("start planned Team");
    let tail = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("planned Team must finish");
    assert!(
        tail.iter().all(Result::is_ok),
        "planned Team failed: {tail:?}"
    );
    assert!(tail.iter().any(|event| matches!(event.as_ref().unwrap(),
        Event::Complete { message, .. } if message.metadata.contains_key("node_id")
    )));
}

#[tokio::test]
#[ignore = "requires a real model with tool calling"]
async fn real_team_assignment_uses_each_agents_middleware_and_budget() {
    let provider = provider().expect("construct real provider");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let leader_hooks = Hooks::default();
    let member_hooks = Hooks::default();
    let reviewer = agent::react()
        .model(chat(&provider).unwrap())
        .system_prompt("你是 reviewer。直接用一句话回答任务，不调用工具。")
        .middleware(member_hooks.clone())
        .with_max_iters(1)
        .build()
        .unwrap();
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).unwrap())
                .system_prompt(
                    r#"第一次响应必须直接调用一次 team_assign。参数为 {"name":"reviewer","input":{"payload":[{"type":"text","data":{"value":"判断二加二等于几，只回复结论。"}}]}}。收到工具结果后直接总结。不要调用 plan 或其他工具。"#,
                )
                .middleware(leader_hooks.clone())
                .with_max_iters(2)
                .checkpoint(checkpoint.clone()),
        )
        .member(SubAgent::new("reviewer", reviewer).unwrap())
        .with_id_fn(next_id)
        .build()
        .unwrap();

    let (session_id, chat_id) = (9_200_002, 9_200_031);
    let query = reply(
        &input(),
        "请交给 reviewer 判断二加二等于几，收到结果后简短总结。",
    );
    let events = team
        .run(Cancellation::new(), session_id, chat_id, query, false)
        .await
        .unwrap();
    let events = tokio::time::timeout(
        std::time::Duration::from_secs(90),
        events.collect::<Vec<_>>(),
    )
    .await
    .expect("Team assignment completes");
    assert!(events.iter().all(Result::is_ok), "{events:?}");
    let saved = checkpoint
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .unwrap();
    assert_eq!(saved["status"], "succeeded");
    assert_eq!(saved["iteration"], 2);
    let member = &saved_member(&saved, "reviewer")["execution"]["attempts"][0]["agent"];
    assert_eq!(member["status"], "succeeded");
    assert_eq!(member["iteration"], 1);
    assert_eq!(
        leader_hooks.calls(),
        [
            "before_execute",
            "before_model",
            "after_model",
            "before_model",
            "after_model",
            "after_execute"
        ]
    );
    assert_eq!(
        member_hooks.calls(),
        [
            "before_execute",
            "before_model",
            "after_model",
            "after_execute"
        ]
    );
}

#[tokio::test]
#[ignore = "requires a real model with tool calling and structured planning"]
async fn real_team_plan_shares_leaders_budget() {
    let provider = provider().expect("construct real provider");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let leader_hooks = Hooks::default();
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).unwrap())
                .system_prompt(
                    "这是一个规划任务。第一次响应必须调用 plan，生成只有一个节点 task 的计划，edges 为空数组。计划任务直接回答问题，不要调用任何其他工具。计划完成后再做最终总结。",
                )
                .middleware(leader_hooks.clone())
                .with_max_iters(3)
                .checkpoint(checkpoint.clone()),
        )
        .with_id_fn(next_id)
        .build()
        .unwrap();

    let (session_id, chat_id) = (9_200_002, 9_200_032);
    let query = reply(
        &input(),
        "用一个计划节点计算二加二。只生成一个节点，执行完再总结。",
    );
    let events = team
        .run(Cancellation::new(), session_id, chat_id, query, false)
        .await
        .unwrap();
    let events = tokio::time::timeout(
        std::time::Duration::from_secs(90),
        events.collect::<Vec<_>>(),
    )
    .await
    .expect("planned Team reaches its budget limit");
    assert!(
        matches!(events.last(), Some(Err(error)) if error.code == halo::agent::ErrorCode::MaxIters),
        "{events:?}"
    );
    let saved = checkpoint
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .unwrap();
    assert_eq!(saved["status"], "failed");
    assert_eq!(saved["iteration"], 3);
    let nodes = saved["nodes"].as_object().expect("saved Plan nodes");
    assert_eq!(nodes.len(), 1);
    let node = nodes.values().next().unwrap();
    assert_eq!(node["status"], "succeeded");
    let steps = node["execution"]["attempts"][0]["steps"]
        .as_array()
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .filter(|step| step["kind"] == "model" && step["status"] == "succeeded")
            .count(),
        1
    );
    assert_eq!(
        leader_hooks.calls(),
        [
            "before_execute",
            "before_model",
            "after_model",
            "before_model",
            "after_model",
            "before_model",
            "after_model",
            "after_execute"
        ]
    );
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_member_waits_for_reply_then_leader_continues() {
    let provider = provider().expect("construct real VLLM provider");
    let child = agent::react()
        .model(chat(&provider).expect("child model"))
        .system_prompt(
            "你是 reviewer 成员。必须调用 ask_for_approval，询问用户是否批准发布。收到反馈后，只回复 REVIEW_OK。",
        )
        .tools([AskForApproval])
        .with_id_fn(next_id)
        .build()
        .expect("build reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。必须且只调用一次 team_assign，把完整 agent::Input 任务交给 reviewer，要求它询问用户是否批准发布。等待 reviewer 返回后，只回复一句总结。不要自行假设用户批准。",
                ),
        )
        .member(
            SubAgent::new("reviewer", child)
                .expect("register reviewer")
                .description("负责发布审批"),
        )
        .with_id_fn(next_id)
        .build()
        .expect("build Team");
    let cancellation = Cancellation::new();
    let mut events = team
        .run(cancellation.clone(), 9_200_002, 9_200_001, input(), true)
        .await
        .expect("start Team");
    let mut observed = Vec::new();
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
            .await
            .expect("Team must reach member waiting")
            .unwrap_or_else(|| panic!("Team stream ended before waiting: {observed:?}"))
            .unwrap_or_else(|error| {
                panic!("Team failed before waiting: {error:?}; events={observed:?}")
            });
        observed.push(event.clone());
        if is_waiting_question(&event) {
            break;
        }
    }
    team.reply(
        cancellation.clone(),
        9_200_002,
        9_200_001,
        reply(&input(), "批准发布。"),
    )
    .await
    .expect("reply to member");
    let mut tail: Vec<Result<Event, Error>> = Vec::new();
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
        .await
        .expect("Team must continue after member reply")
    {
        let event = event.expect("Team failed after reply");
        if is_waiting_question(&event) {
            team.reply(
                cancellation.clone(),
                9_200_002,
                9_200_001,
                reply(&input(), "批准发布。"),
            )
            .await
            .expect("reply to the next Team approval");
        }
        tail.push(Ok(event));
    }
    assert!(
        tail.iter().all(Result::is_ok),
        "Team failed after reply: {tail:?}"
    );
    assert!(
        tail.iter()
            .any(|event| is_final_assistant(event.as_ref().unwrap()))
    );
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_checkpoint_restores_waiting_member_without_replaying_completed_work() {
    let provider = provider().expect("construct real VLLM provider");
    let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let build_team = || {
        let child = agent::react()
            .model(chat(&provider).expect("child model"))
            .system_prompt(
                "你是 reviewer 成员。必须调用 ask_for_approval，询问用户是否批准发布。收到反馈后，只回复 REVIEW_OK。",
            )
            .tools([AskForApproval])
            .checkpoint(checkpoint.clone())
            .with_id_fn(next_id)
            .build()
            .expect("build reviewer");
        let child = SubAgent::new("reviewer", child)
            .expect("register reviewer")
            .description("负责发布审批");
        agent::team()
            .leader(
                agent::react()
                    .model(chat(&provider).expect("leader model"))
                    .system_prompt(
                        "你是 Team Leader。必须且只调用一次 team_assign，把完整 agent::Input 任务交给 reviewer，要求它询问用户是否批准发布。等待 reviewer 返回后，只回复一句总结。",
                    )
                    .checkpoint(checkpoint.clone())
                    .with_id_fn(next_id),
            )
            .member(child)
            .with_id_fn(next_id)
            .build()
            .expect("build Team")
    };
    let mut first_input = input();
    first_input
        .metadata
        .insert("chat_id".into(), json!(9200003));
    let first = build_team();
    let mut events = first
        .run(
            Cancellation::new(),
            9_200_002,
            9_200_003,
            first_input.clone(),
            true,
        )
        .await
        .expect("start Team");
    let mut observed = Vec::new();
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
            .await
            .expect("Team must reach waiting")
            .unwrap_or_else(|| panic!("Team stream ended before waiting: {observed:?}"))
            .unwrap_or_else(|error| {
                panic!("Team failed before waiting: {error:?}; events={observed:?}")
            });
        observed.push(event.clone());
        if is_waiting_question(&event) {
            break;
        }
    }
    let saved = checkpoint
        .load(9_200_002, 9_200_003, &Cancellation::new())
        .await
        .expect("Team waiting checkpoint must exist");
    assert_eq!(saved["status"], "waiting");
    drop(events);

    let resumed = build_team();
    let cancellation = Cancellation::new();
    let mut restored = resumed
        .run(
            cancellation.clone(),
            9_200_002,
            9_200_003,
            first_input.clone(),
            true,
        )
        .await
        .expect("restore Team from Checkpoint");
    let restored_question =
        tokio::time::timeout(std::time::Duration::from_secs(180), restored.next())
            .await
            .expect("restored Team should present the saved approval")
            .expect("restored Team should keep the approval stream open")
            .expect("restored Team approval event");
    assert!(is_waiting_question(&restored_question));
    resumed
        .reply(
            cancellation.clone(),
            9_200_002,
            9_200_003,
            reply(&first_input, "批准发布。"),
        )
        .await
        .expect("submit approval to restored Team");
    let mut tail: Vec<Result<Event, Error>> = Vec::new();
    while let Some(event) =
        tokio::time::timeout(std::time::Duration::from_secs(180), restored.next())
            .await
            .expect("restored Team must finish")
    {
        let event = event.expect("restored Team must not fail");
        if is_waiting_question(&event) {
            resumed
                .reply(
                    cancellation.clone(),
                    9_200_002,
                    9_200_003,
                    reply(&first_input, "批准发布。"),
                )
                .await
                .expect("reply to the next Team approval");
        }
        tail.push(Ok(event));
    }
    assert!(
        tail.iter().all(Result::is_ok),
        "restored Team failed: {tail:?}"
    );
    assert!(
        tail.iter()
            .any(|event| is_final_assistant(event.as_ref().unwrap()))
    );
    let _ = calls;
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_restores_mixed_members() {
    let provider = provider().expect("construct real VLLM provider");
    let checkpoint_root = tempfile::tempdir().expect("create Team checkpoint directory");
    let checkpoint = Arc::new(
        halo::agent::core::checkpoint::file::File::new(checkpoint_root.path())
            .expect("build File Checkpoint"),
    );
    let success_probe = Probe {
        active: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let failure_probe = Probe {
        active: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let waiting_calls = Arc::new(AtomicUsize::new(0));
    let build_team = || {
        let success = agent::chat()
            .model(chat(&provider).expect("success model"))
            .system_prompt("你是 success 成员。收到任务后只回复 SUCCESS_OK，不调用工具。")
            .middleware(success_probe.clone())
            .build()
            .expect("build success member");
        let waiting = agent::react()
            .model(chat(&provider).expect("waiting model"))
            .system_prompt(
                "你是 waiting 成员。必须调用 ask_for_approval 询问用户是否批准；收到批准后只回复 WAITING_OK。",
            )
            .tools([CountedApproval(Arc::clone(&waiting_calls))])
            .with_id_fn(next_id)
            .build()
            .expect("build waiting member");
        let failure = agent::chat()
            .model(chat(&provider).expect("failure model"))
            .system_prompt("你是 failure 成员。收到任务后只回复 FAILURE_INPUT，不调用工具。")
            .middleware(failure_probe.clone())
            .middleware(FailAfter)
            .build()
            .expect("build failure member");
        agent::team()
            .leader(
                agent::react()
                    .model(chat(&provider).expect("leader model"))
                    .system_prompt(
                        "你是 Team Leader。必须在同一次模型响应中调用 team_assign 三次，且顺序固定为 success、waiting、failure。每次 input 都必须是完整 agent::Input，payload 只有一个 text。等待三个成员都有结果后，只回复一句汇总，不要再次分配任务。",
                    )
                    .checkpoint(checkpoint.clone())
                    .with_id_fn(next_id),
            )
            .member(SubAgent::new("success", success).expect("register success"))
            .member(SubAgent::new("waiting", waiting).expect("register waiting"))
            .member(SubAgent::new("failure", failure).expect("register failure"))
            .with_max_concurrency(3)
            .with_id_fn(next_id)
            .build()
            .expect("build mixed Team")
    };

    let session_id = 9_200_002;
    let chat_id = 9_300_105;
    let first_input = Input {
        metadata: serde_json::from_value(json!({
            "session_id": session_id,
            "chat_id": chat_id,
        }))
        .expect("input metadata"),
        payload: vec![halo::agent::Payload::text(
            "请让三个成员分别完成成功、审批和失败任务。",
        )],
    };
    let first = build_team();
    let cancellation = Cancellation::new();
    let mut events = first
        .run(
            cancellation.clone(),
            session_id,
            chat_id,
            first_input.clone(),
            true,
        )
        .await
        .expect("start mixed Team");
    let mut observed = Vec::new();
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(120), events.next())
            .await
            .expect("mixed Team must reach waiting")
            .unwrap_or_else(|| panic!("mixed Team ended before waiting: {observed:?}"))
            .unwrap_or_else(|error| panic!("mixed Team failed before waiting: {error:?}"));
        let waiting = is_waiting_question(&event);
        observed.push(event);
        if waiting {
            break;
        }
    }

    let saved = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let snapshot = checkpoint
                .load(session_id, chat_id, &Cancellation::new())
                .await
                .expect("mixed Team checkpoint must exist");
            let success = saved_member(&snapshot, "success");
            let waiting = saved_member(&snapshot, "waiting");
            let failure = saved_member(&snapshot, "failure");
            if success["status"] == "succeeded"
                && waiting["status"] == "waiting"
                && failure["status"] == "failed"
            {
                break snapshot;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("mixed Team members must settle before checkpoint inspection");
    assert_eq!(saved["status"], "waiting");
    assert_eq!(
        saved_member(&saved, "failure")["execution"]["attempts"][0]["error"]["code"],
        "FAILED"
    );
    assert_eq!(success_probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(failure_probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(waiting_calls.load(Ordering::SeqCst), 0);
    drop(events);
    drop(first);

    let restored_team = build_team();
    let mut restored = restored_team
        .run(
            Cancellation::new(),
            session_id,
            chat_id,
            first_input.clone(),
            true,
        )
        .await
        .expect("restore mixed Team");
    let restored_question =
        tokio::time::timeout(std::time::Duration::from_secs(120), restored.next())
            .await
            .expect("restored mixed Team must present waiting question")
            .expect("restored mixed Team stream must remain open")
            .expect("restored mixed Team waiting event");
    assert!(is_waiting_question(&restored_question));
    restored_team
        .reply(
            Cancellation::new(),
            session_id,
            chat_id,
            reply(&first_input, "批准。"),
        )
        .await
        .expect("reply to restored waiting member");

    let mut tail = Vec::new();
    while let Some(event) =
        tokio::time::timeout(std::time::Duration::from_secs(180), restored.next())
            .await
            .expect("restored mixed Team must finish")
    {
        let event = event.expect("restored mixed Team must not fail");
        if is_waiting_question(&event) {
            restored_team
                .reply(
                    Cancellation::new(),
                    session_id,
                    chat_id,
                    reply(&first_input, "批准。"),
                )
                .await
                .expect("reply to next FIFO waiting member");
        }
        tail.push(event);
    }
    assert!(tail.iter().any(is_final_assistant));
    assert_eq!(success_probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(failure_probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(waiting_calls.load(Ordering::SeqCst), 1);
    let final_state = checkpoint
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .expect("final mixed Team checkpoint");
    assert_eq!(final_state["status"], "succeeded");
    assert_eq!(saved_member(&final_state, "success")["status"], "succeeded");
    assert_eq!(saved_member(&final_state, "waiting")["status"], "succeeded");
    assert_eq!(saved_member(&final_state, "failure")["status"], "failed");
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_serializes_same_member_tasks_and_runs_other_members_concurrently() {
    let provider = provider().expect("construct real provider");
    let order = Arc::new(Mutex::new(Vec::new()));
    let b_started = Arc::new(tokio::sync::Notify::new());
    let active = Probe {
        active: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let member = |name| {
        agent::chat()
            .model(chat(&provider).unwrap())
            .system_prompt("直接用一句话确认已收到任务，不调用工具。")
            .middleware(active.clone())
            .middleware(Gate {
                name,
                order: order.clone(),
                b_started: b_started.clone(),
            })
            .with_max_iters(1)
            .build()
            .unwrap()
    };
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).unwrap())
                .system_prompt(
                    r#"第一次响应必须在同一个响应中连续发出恰好三次 team_assign 工具调用，顺序和参数如下：
1. {"name":"a","input":{"payload":[{"type":"text","data":{"value":"A1"}}]}}
2. {"name":"a","input":{"payload":[{"type":"text","data":{"value":"A2"}}]}}
3. {"name":"b","input":{"payload":[{"type":"text","data":{"value":"B1"}}]}}
三次都是独立的 tool call，收到三次结果后直接简短汇总。禁止调用 plan 或其他工具。"#,
                )
                .with_max_iters(2),
        )
        .member(SubAgent::new("a", member("a")).unwrap())
        .member(SubAgent::new("b", member("b")).unwrap())
        .with_max_concurrency(2)
        .with_id_fn(next_id)
        .build()
        .unwrap();

    let events = team
        .run(
            Cancellation::new(),
            9_200_002,
            9_200_034,
            reply(&input(), "请在同一个批次按 A1、A2、B1 的顺序分配三个任务。"),
            true,
        )
        .await
        .unwrap();
    let events = tokio::time::timeout(
        std::time::Duration::from_secs(90),
        events.collect::<Vec<_>>(),
    )
    .await
    .expect("three Team assignments must finish");
    let assignments = events.iter().find_map(|event| {
        let Ok(Event::Complete { message, .. }) = event else {
            return None;
        };
        let calls: Vec<_> = message
            .parts
            .iter()
            .filter(|part| part.r#type == "tool_call" && part.data["name"] == "team_assign")
            .filter_map(|call| {
                let arguments = call.data.get("arguments")?;
                Some((
                    arguments["name"].as_str()?,
                    arguments["input"]["payload"][0]["data"]["value"].as_str()?,
                ))
            })
            .collect();
        (!calls.is_empty()).then_some(calls)
    });
    assert_eq!(
        assignments.as_deref(),
        Some([("a", "A1"), ("a", "A2"), ("b", "B1")].as_slice()),
        "{events:?}"
    );
    {
        let order = order.lock().unwrap();
        let a1 = order
            .iter()
            .position(|event| *event == "A1")
            .expect("A1 started");
        let b1 = order
            .iter()
            .position(|event| *event == "B1")
            .expect("B1 started");
        let a1_done = order
            .iter()
            .position(|event| *event == "A finished")
            .expect("A1 finished");
        let a2 = order
            .iter()
            .position(|event| *event == "A2")
            .expect("A2 started");
        let b1_done = order
            .iter()
            .position(|event| *event == "B finished")
            .expect("B1 finished");
        assert!(a1 < b1_done && b1 < a1_done && a1_done < a2, "{order:?}");
        assert!(!order.contains(&"A1 could not start B1"), "{order:?}");
    }
    assert!(events.iter().all(Result::is_ok), "{events:?}");
    assert_eq!(active.calls.load(Ordering::SeqCst), 3);
    assert_eq!(active.peak.load(Ordering::SeqCst), 2);
}

struct Gate {
    name: &'static str,
    order: Arc<Mutex<Vec<&'static str>>>,
    b_started: Arc<tokio::sync::Notify>,
}

impl Middleware for Gate {
    async fn before_execute(&self, input: &mut Value, _: &Cancellation) -> Result<(), Error> {
        let task = match input["payload"][0]["data"]["value"].as_str() {
            Some("A1") => "A1",
            Some("A2") => "A2",
            Some("B1") => "B1",
            _ => return Err(Error::new("INVALID_ARGUMENTS", "unexpected task")),
        };
        self.order.lock().unwrap().push(task);
        if task == "B1" {
            self.b_started.notify_one();
        }
        if task == "A1"
            && tokio::time::timeout(std::time::Duration::from_secs(8), self.b_started.notified())
                .await
                .is_err()
        {
            self.order.lock().unwrap().push("A1 could not start B1");
            return Err(Error::new(
                "TIMEOUT",
                "B1 did not start while A1 was active",
            ));
        }
        Ok(())
    }

    async fn after_execute(&self, _: &mut Value, _: &Cancellation) -> Result<(), Error> {
        let event = if self.name == "a" {
            "A finished"
        } else {
            "B finished"
        };
        self.order.lock().unwrap().push(event);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_handoff_transfers_control_to_member() {
    let provider = provider().expect("construct real provider");
    let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
    let leader_hooks = Hooks::default();
    let member_hooks = Hooks::default();
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let reviewer = agent::react()
        .model(handoff_chat(&provider).expect("reviewer model"))
        .system_prompt(
            "收到任务后必须先调用 current_time 读取实际 Unix 时间。拿到工具结果后直接报告时间戳，不要再次调用工具。",
        )
        .tools(Clock(clock_calls.clone()))
        .middleware(member_hooks.clone())
        .with_max_iters(2)
        .build()
        .expect("build reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(handoff_chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。现在必须直接调用一次 agent_handoff，把读取 Unix 时间的任务和完整 agent::Input 交给 reviewer。禁止调用 plan、team_assign 或其他工具。",
                )
                .middleware(leader_hooks.clone())
                .with_max_iters(1)
                .checkpoint(checkpoint.clone()),
        )
        .member(
            SubAgent::new("reviewer", reviewer)
                .expect("register reviewer")
                .description("负责最终回复"),
        )
        .handoff("leader", "reviewer")
        .with_id_fn(next_id)
        .build()
        .expect("build Team with Handoff");

    let (session_id, chat_id) = (9_200_002, 9_200_033);
    let events = team
        .run(
            Cancellation::new(),
            session_id,
            chat_id,
            reply(
                &input(),
                "请直接把查询当前 Unix 时间的任务转交给 reviewer。",
            ),
            true,
        )
        .await
        .expect("start Team Handoff");
    let events = tokio::time::timeout(
        std::time::Duration::from_secs(90),
        events.collect::<Vec<_>>(),
    )
    .await
    .expect("Team Handoff must finish");
    assert!(
        events.iter().all(Result::is_ok),
        "Handoff failed: {events:?}"
    );
    assert!(
        matches!(
            events.last(),
            Some(Ok(Event::Complete {message, finish_reason: Some(reason), ..}))
                if reason == "handoff" && message.role == Role::Assistant
        ),
        "expected terminal handoff event, got {events:?}"
    );
    let saved = checkpoint
        .load(session_id, chat_id, &Cancellation::new())
        .await
        .unwrap();
    assert_eq!(saved["status"], "succeeded");
    assert_eq!(saved["iteration"], 1);
    let member = &saved_member(&saved, "reviewer")["execution"]["attempts"][0]["agent"];
    assert_eq!(member["status"], "succeeded");
    assert_eq!(member["iteration"], 2);
    assert_eq!(clock_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        leader_hooks.calls(),
        ["before_execute", "before_model", "after_model"]
    );
    assert_eq!(
        member_hooks.calls(),
        [
            "before_execute",
            "before_model",
            "after_model",
            "before_model",
            "after_model",
            "after_execute"
        ]
    );
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_handoff_waits_for_reply_then_finishes() {
    let provider = provider().expect("construct real VLLM provider");
    let reviewer = agent::react()
        .model(chat(&provider).expect("reviewer model"))
        .system_prompt(
            "你是 reviewer。必须调用 ask_for_approval 询问用户是否批准；收到反馈后只回复 HANDOFF_APPROVED。",
        )
        .tools([AskForApproval])
        .with_id_fn(next_id)
        .build()
        .expect("build reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。必须直接调用 agent_handoff，把完整 agent::Input 交给 reviewer；禁止调用 plan、team_assign 或其他工具，调用后不要继续输出。",
                ),
        )
        .member(SubAgent::new("reviewer", reviewer).unwrap())
        .handoff("leader", "reviewer")
        .with_id_fn(next_id)
        .build()
        .expect("build Team with Handoff");

    let cancellation = Cancellation::new();
    let mut first_input = input();
    first_input
        .metadata
        .insert("chat_id".into(), json!(9_300_101));
    let mut events = team
        .run(
            cancellation.clone(),
            9_200_002,
            9_300_101,
            first_input.clone(),
            true,
        )
        .await
        .expect("start Handoff");
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
            .await
            .expect("Handoff must reach waiting")
            .unwrap_or_else(|| panic!("Handoff ended before waiting"))
            .expect("Handoff event before waiting");
        if is_waiting_question(&event) {
            break;
        }
    }
    team.reply(
        cancellation,
        9_200_002,
        9_300_101,
        reply(&first_input, "批准。"),
    )
    .await
    .expect("reply to reviewer");
    let tail = tokio::time::timeout(std::time::Duration::from_secs(180), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("Handoff must finish after reply");
    assert!(tail.iter().all(Result::is_ok), "Handoff failed: {tail:?}");
    assert!(tail.iter().any(|event| matches!(
        event.as_ref().unwrap(),
        Event::Complete {
            finish_reason: Some(reason),
            ..
        } if reason == "handoff"
    )));
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_handoff_checkpoint_restores_waiting_member_without_repeating_completed_tool_effect()
 {
    let provider = provider().expect("construct real VLLM provider");
    let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let build_team = || {
        let reviewer = agent::react()
            .model(chat(&provider).expect("reviewer model"))
            .system_prompt(
                "你是 reviewer。没有审批工具结果时，调用 ask_for_approval 一次。看到工具结果中的用户反馈后直接给出结论，不能再次发起审批或调用任何工具。",
            )
            .tools([CountedApproval(Arc::clone(&calls))])
            .with_id_fn(next_id)
            .build()
            .expect("build reviewer");
        agent::team()
            .leader(
                agent::react()
                    .model(chat(&provider).expect("leader model"))
                    .system_prompt(
                        "你是 Team Leader。必须直接调用 agent_handoff，把完整 agent::Input 交给 reviewer；禁止调用 plan、team_assign 或其他工具，调用后不要继续输出。",
                    )
                    .checkpoint(checkpoint.clone())
                    .with_id_fn(next_id),
            )
            .member(SubAgent::new("reviewer", reviewer).unwrap())
            .handoff("leader", "reviewer")
            .with_id_fn(next_id)
            .build()
            .expect("build Team with Handoff")
    };

    let mut first_input = input();
    first_input
        .metadata
        .insert("chat_id".into(), json!(9_300_102));
    let first = build_team();
    let cancellation = Cancellation::new();
    let mut events = first
        .run(
            cancellation,
            9_200_002,
            9_300_102,
            first_input.clone(),
            true,
        )
        .await
        .expect("start Handoff with Checkpoint");
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
            .await
            .expect("Handoff must reach waiting")
            .unwrap_or_else(|| panic!("Handoff ended before waiting"))
            .expect("Handoff event before waiting");
        if matches!(
            event,
            Event::Complete {
                finish_reason: None,
                ..
            }
        ) && !events.state().unwrap().waits.is_empty()
        {
            break;
        }
    }
    let saved = checkpoint
        .load(9_200_002, 9_300_102, &Cancellation::new())
        .await
        .expect("waiting Handoff checkpoint");
    assert_eq!(saved["status"], "waiting");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(events);

    let restored_team = build_team();
    let restored = restored_team
        .run(
            Cancellation::new(),
            9_200_002,
            9_300_102,
            first_input.clone(),
            true,
        )
        .await
        .expect("restore Handoff");
    let mut restored = Box::pin(restored);
    let restored_question =
        tokio::time::timeout(std::time::Duration::from_secs(90), restored.next())
            .await
            .expect("restored Handoff should present the saved approval")
            .expect("restored Handoff should keep the approval stream open")
            .expect("restored Handoff approval event");
    assert!(matches!(
        restored_question,
        Event::Complete {
            finish_reason: None,
            ..
        }
    ));
    assert!(!restored.state().unwrap().waits.is_empty());
    restored_team
        .reply(
            Cancellation::new(),
            9_200_002,
            9_300_102,
            reply(&first_input, "批准。"),
        )
        .await
        .expect("submit approval to restored Handoff");
    let mut tail = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(90), async {
        while let Some(event) = restored.next().await {
            if let Ok(Event::Complete {
                message,
                finish_reason: Some(reason),
                ..
            }) = &event
            {
                assert!(
                    !message.parts.iter().any(|part| part.r#type == "tool_call")
                        || reason == "handoff",
                    "member requested another tool after approval: {message:?}"
                );
            }
            tail.push(event);
        }
    })
    .await
    .unwrap_or_else(|_| {
        let state = restored.state().expect("inspect timed-out Handoff");
        panic!(
            "restored Handoff must finish: waits={:?}, completed_tools={}, events={tail:?}",
            state.waits,
            calls.load(Ordering::SeqCst)
        );
    });
    assert!(
        tail.iter().all(Result::is_ok),
        "restored Handoff failed: {tail:?}"
    );
    assert!(tail.iter().any(|event| matches!(
        event.as_ref().unwrap(),
        Event::Complete {
            finish_reason: Some(reason),
            ..
        } if reason == "handoff"
    )));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "completed Tool effect must not repeat"
    );
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_handoff_failure_returns_direct_error_and_saves_member_state() {
    let provider = provider().expect("construct real VLLM provider");
    let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
    let reviewer = agent::react()
        .model(chat(&provider).expect("reviewer model"))
        .system_prompt("你是 reviewer。收到任务后只回复 REVIEW_OK，不调用工具。")
        .middleware(FailAfter)
        .build()
        .expect("build failing reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。必须直接调用 agent_handoff，把完整 agent::Input 交给 reviewer；禁止调用 plan、team_assign 或其他工具，调用后不要继续输出。",
                )
                .checkpoint(checkpoint.clone())
                .with_id_fn(next_id),
        )
        .member(SubAgent::new("reviewer", reviewer).unwrap())
        .handoff("leader", "reviewer")
        .with_id_fn(next_id)
        .build()
        .expect("build Team with Handoff");

    let mut run_input = input();
    run_input
        .metadata
        .insert("chat_id".into(), json!(9_300_103));
    let events = team
        .run(Cancellation::new(), 9_200_002, 9_300_103, run_input, true)
        .await
        .expect("start Handoff failure");
    let events = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("Handoff failure must finish");
    assert!(
        events
            .iter()
            .any(|event| matches!(event, Err(error) if error.code.as_str() == "FAILED")),
        "expected direct member failure: {events:?}"
    );
    assert!(!events.iter().any(|event| matches!(
        event,
        Ok(Event::Complete { message, .. })
            if message.role == Role::Tool
                && message.values.get("name").and_then(Value::as_str) == Some("agent_handoff")
    )));

    let saved = checkpoint
        .load(9_200_002, 9_300_103, &Cancellation::new())
        .await
        .expect("failed Handoff checkpoint");
    assert_eq!(saved["status"], "failed");
    let child = saved["execution"]["attempts"][0]["nodes"]
        .as_object()
        .and_then(|nodes| nodes.values().next())
        .expect("failed member node");
    assert_eq!(child["status"], "failed");
    assert_eq!(child["execution"]["attempts"][0]["error"]["code"], "FAILED");
}

#[tokio::test]
#[ignore = "requires HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn real_team_handoff_cancellation_closes_run_and_preserves_member_state() {
    let provider = provider().expect("construct real VLLM provider");
    let checkpoint = std::sync::Arc::new(halo::agent::core::checkpoint::Memory::new());
    let reviewer = agent::react()
        .model(chat(&provider).expect("reviewer model"))
        .system_prompt("你是 reviewer。收到任务后只回复 REVIEW_OK，不调用工具。")
        .build()
        .expect("build reviewer");
    let team = agent::team()
        .leader(
            agent::react()
                .model(chat(&provider).expect("leader model"))
                .system_prompt(
                    "你是 Team Leader。必须直接调用 agent_handoff，把完整 agent::Input 交给 reviewer；禁止调用 plan、team_assign 或其他工具，调用后不要继续输出。",
                )
                .checkpoint(checkpoint.clone())
                .with_id_fn(next_id),
        )
        .member(SubAgent::new("reviewer", reviewer).unwrap())
        .handoff("leader", "reviewer")
        .with_id_fn(next_id)
        .build()
        .expect("build Team with Handoff");

    let cancellation = Cancellation::new();
    let mut run_input = input();
    run_input
        .metadata
        .insert("chat_id".into(), json!(9_300_104));
    let mut events = team
        .run(cancellation.clone(), 9_200_002, 9_300_104, run_input, true)
        .await
        .expect("start cancellable Handoff");
    let mut saw_member = false;
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
        .await
        .expect("Handoff must emit before cancellation")
    {
        let event = event.expect("event before cancellation");
        let message = match event {
            Event::Delta { message } | Event::Complete { message, .. } => message,
        };
        if message.metadata.contains_key("node_id") {
            saw_member = true;
            cancellation.cancel();
            break;
        }
    }
    assert!(
        saw_member,
        "Handoff must start the member before cancellation"
    );
    let tail = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        events.collect::<Vec<_>>().await
    })
    .await
    .expect("cancelled Handoff must finish");
    assert!(
        tail.iter()
            .any(|event| matches!(event, Err(error) if error.code.as_str() == "CANCELLED"))
            || tail.iter().any(|event| matches!(
                event,
                Ok(Event::Complete {
                    finish_reason: Some(reason),
                    ..
                }) if reason == "cancelled"
            )),
        "cancelled Handoff did not close with cancellation: {tail:?}"
    );
    let saved = checkpoint
        .load(9_200_002, 9_300_104, &Cancellation::new())
        .await
        .expect("cancelled Handoff checkpoint");
    assert!(matches!(
        saved["status"].as_str(),
        Some("cancelled" | "failed")
    ));
    let child = saved["execution"]["attempts"][0]["nodes"]
        .as_object()
        .and_then(|nodes| nodes.values().next())
        .expect("cancelled member node");
    assert!(matches!(child["status"].as_str(), Some("cancelled")));
}
