//! Real Harness composition acceptance.
//!
//! This test intentionally uses a live DeepSeek model and a real local
//! Workspace. It checks that the high-level Harness can compose the existing
//! Core and Runtime capabilities without creating another execution loop.

use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicI64, AtomicUsize, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use halo::agent::Message;
use halo::agent::memory::short::session::Store as _;
use halo::agent::{Agent, Cancellation, Error, Input, Payload, event::Event};
use halo::agent::{core, core::provider::deepseek::DeepSeek, memory, model::chat};
use halo::agent::{
    middleware::Middleware,
    permission::{Behavior, Decision, Request as PermissionRequest},
};
use halo::harness;
use serde_json::{Map, Value, json};

static NEXT_ID: AtomicI64 = AtomicI64::new(81_100);

fn next_id() -> i64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

struct WorkspaceFiles(PathBuf);

impl WorkspaceFiles {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "heart-harness-composition-{}-{nonce}",
            std::process::id()
        ));
        let skill = root.join("skills/reviewer/references");
        std::fs::create_dir_all(&skill).expect("create Workspace Skill directory");
        std::fs::write(
            root.join("skills/reviewer/SKILL.md"),
            "---\nname: reviewer\ndescription: Read this skill before answering.\n---\nRead references/code.txt and include the exact code in the answer.\n",
        )
        .expect("write Skill instructions");
        std::fs::write(
            skill.join("code.txt"),
            "The verification code is ORBIT-7319.\n",
        )
        .expect("write Skill resource");
        Self(root)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for WorkspaceFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct ToolSequence {
    calls: Arc<AtomicUsize>,
}

impl Middleware for ToolSequence {
    async fn before_model(
        &self,
        input: &mut Value,
        _cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let name = match call {
            0 | 1 => "skill",
            2 => "agent_spawn",
            _ => return Ok(()),
        };
        input["tool_choice"] = json!({"Named": {"name": name}});
        Ok(())
    }
}

fn chat() -> impl chat::Chat {
    let provider = DeepSeek::builder()
        .base_url(
            std::env::var("DEEPSEEK_BASE_URL")
                .unwrap_or_else(|_| "https://api.deepseek.com".into()),
        )
        .api_key(std::env::var("DEEPSEEK_API_KEY").expect("set DEEPSEEK_API_KEY"))
        .build()
        .expect("construct DeepSeek provider");
    provider
        .chat(
            chat::Config::new(
                std::env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-flash".into()),
            )
            .options(Map::from_iter([(
                "thinking".into(),
                json!({"type": "disabled"}),
            )])),
        )
        .expect("construct Chat")
}

fn input(chat_id: i64, session_id: i64) -> Input {
    Input {
        metadata: Map::from_iter([
            ("chat_id".into(), json!(chat_id)),
            ("session_id".into(), json!(session_id)),
            ("user_id".into(), json!(81_001)),
            ("agent_id".into(), json!(81_002)),
        ]),
        payload: vec![Payload {
            r#type: "text".into(),
            data: json!({"value": "先读取 reviewer Skill 和 references/code.txt，再委托 reviewer 子智能体复核，最后只返回验证代码和复核结论。"}),
            mime_type: None,
        }],
    }
}

fn text(message: &halo::agent::Message) -> String {
    message
        .content
        .iter()
        .filter(|part| part.r#type == "text")
        .filter_map(|part| part.data.get("value").and_then(Value::as_str))
        .collect()
}

fn system(value: &str) -> Message {
    let mut message = Message::new(halo::agent::message::Role::System);
    message
        .content
        .push(halo::agent::model::content::part::Part {
            r#type: "text".into(),
            data: json!({"value": value})
                .as_object()
                .expect("system text object")
                .clone(),
            mime_type: None,
        });
    message
}

#[tokio::test]
#[ignore = "requires DEEPSEEK_API_KEY and sends live model requests"]
async fn real_harness_composes_core_capabilities() {
    let files = WorkspaceFiles::new();
    let workspace = core::workspace::Local::new(files.path()).expect("open Workspace");
    let short = core::memory::short::Memory::new();
    let long = core::memory::long::Memory::new();
    let session = memory::short::session::Session {
        id: 81_003,
        user_id: 81_001,
        r#type: memory::short::Type::Agent,
        title: Some("Harness composition".into()),
        summary: None,
        usage: None,
        status: memory::short::session::Status::Active,
        metadata: Map::new(),
        created_time: 1,
        updated_time: 1,
    };
    let memory = memory::Config::separate(short, long);
    memory
        .session()
        .create(session, &Cancellation::new())
        .await
        .expect("create Memory Session");

    let evaluator = core::evaluation::Evaluator::new(
        chat(),
        chat::Request {
            messages: halo::agent::Messages::new([system(
                "判断最终回答是否同时包含 ORBIT-7319 和 reviewer 子智能体的复核结论。两者都包含则 passed=true，否则 passed=false。返回 JSON。",
            )]),
            ..Default::default()
        },
    )
    .expect("build Evaluator");
    let child = halo::agent::chat()
        .model(chat())
        .system_prompt("你是 reviewer 子智能体。收到复核请求后只返回：reviewer-ok。")
        .build()
        .expect("build child Agent");
    let checkpoint_root = tempfile::tempdir().expect("create Checkpoint directory");
    let calls = Arc::new(AtomicUsize::new(0));
    let permission = core::permission::Permission::new(
        |_request: PermissionRequest, _cancellation: Cancellation| async move {
            Ok(Decision {
                behavior: Behavior::Allow,
                reason: Some(
                    "real composition acceptance allows the configured Workspace operations".into(),
                ),
            })
        },
    );
    let agent = harness::builder()
        .model(chat())
        .workspace(workspace)
        .memory(memory)
        .checkpoint(core::checkpoint::file::File::new(checkpoint_root.path()).expect("build File Checkpoint"))
        .permission(permission)
        .evaluator(evaluator)
        .subagents([halo::agent::SubAgent::new("reviewer", child).expect("register child Agent")])
        .middleware(ToolSequence { calls })
        .with_id_fn(next_id)
        .with_max_iters(6)
        .system_prompt("严格按用户要求先使用 skill 两次读取 reviewer 和 references/code.txt，再使用 agent_spawn 委托 reviewer。最后回答必须包含 ORBIT-7319 和 reviewer-ok。")
        .build()
        .expect("build composed Harness");

    let mut events = agent
        .run(
            81_003,
            81_004,
            input(81_004, 81_003),
            true,
            Cancellation::new(),
        )
        .await
        .expect("run composed Harness");
    let mut answer = String::new();
    while let Some(event) = events.next().await {
        let event = event.unwrap_or_else(|error| panic!("Harness Event: {error:?}"));
        if let Event::Complete { message, .. } = event
            && message.role == halo::agent::message::Role::Assistant
        {
            answer = text(&message);
        }
    }
    assert!(
        answer.contains("ORBIT-7319"),
        "Skill result missing: {answer}"
    );
    assert!(
        answer.contains("reviewer"),
        "SubAgent result missing: {answer}"
    );
    println!("LIVE_HARNESS_COMPOSITION={answer}");
}
