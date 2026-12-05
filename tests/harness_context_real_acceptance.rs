//! Real-model Harness Context acceptance.
//!
//! These tests use a live DeepSeek request. They are ignored unless the
//! application supplies `DEEPSEEK_API_KEY`.

use futures_util::StreamExt;
use halo::agent::{Agent, Cancellation, Error, Input, Message, Payload, event::Event, goal};
use halo::agent::{core::provider::deepseek::DeepSeek, message::Role, model::chat};
use halo::agent::{
    permission::{Behavior, Decision, Request as PermissionRequest},
    tool::{Call, Tool, ToolDefinition},
};
use halo::harness;
use serde_json::{Map, Value, json};
use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicUsize, Ordering},
};
use tempfile::tempdir;

fn chat() -> impl chat::Chat {
    let provider = DeepSeek::builder()
        .base_url(
            std::env::var("DEEPSEEK_BASE_URL")
                .unwrap_or_else(|_| "https://api.deepseek.com".into()),
        )
        .api_key(std::env::var("DEEPSEEK_API_KEY").expect("set DEEPSEEK_API_KEY"))
        .build()
        .expect("construct real DeepSeek provider");
    provider
        .chat(chat::Config::new(
            std::env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-flash".into()),
        ))
        .expect("construct real Chat")
}

fn input(chat_id: i64, session_id: i64, text: &str) -> Input {
    Input {
        metadata: Map::from_iter([
            ("chat_id".into(), json!(chat_id)),
            ("session_id".into(), json!(session_id)),
        ]),
        payload: vec![Payload {
            r#type: "text".into(),
            data: json!({"value": text}),
            mime_type: None,
        }],
    }
}

fn text(message: &Message) -> String {
    message
        .content
        .iter()
        .filter(|part| part.r#type == "text")
        .filter_map(|part| part.data.get("value").and_then(Value::as_str))
        .collect()
}

struct LiveTime {
    calls: Arc<AtomicUsize>,
}

impl Tool for LiveTime {
    fn definition(&self) -> &ToolDefinition {
        static DEFINITION: LazyLock<ToolDefinition> = LazyLock::new(|| ToolDefinition {
            name: "current_time".into(),
            description: "读取当前 Unix 时间戳".into(),
            parameters: serde_json::from_value(json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }))
            .expect("valid current_time schema"),
        });
        &DEFINITION
    }

    async fn call(&self, _call: &Call, _cancellation: &Cancellation) -> Result<Message, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let value = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| Error::new("INTERNAL", error.to_string()))?
            .as_secs();
        Ok(Message::function(json!({"unix_seconds": value})))
    }
}

async fn complete(agent: &impl Agent, input: Input) -> Result<String, Error> {
    let session_id = input
        .metadata
        .get("session_id")
        .and_then(Value::as_i64)
        .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "test input requires session_id"))?;
    let chat_id = input
        .metadata
        .get("chat_id")
        .and_then(Value::as_i64)
        .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "test input requires chat_id"))?;
    let events = agent
        .run(session_id, chat_id, input, false, Cancellation::new())
        .await?;
    futures_util::pin_mut!(events);
    let mut answer = None;
    while let Some(event) = events.next().await {
        if let Event::Complete { message, .. } = event?
            && message.role == Role::Assistant
        {
            answer = Some(text(&message));
        }
    }
    answer.ok_or_else(|| Error::new("INVALID_RESPONSE", "live Harness run returned no answer"))
}

#[tokio::test]
#[ignore = "requires DEEPSEEK_API_KEY and sends live model requests"]
async fn real_harness_refreshes_context_after_goal_update() {
    let directory = tempdir().expect("create local Harness Workspace");
    let store = halo::agent::core::goal::File::new(directory.path()).unwrap();
    let session_id = 77_001;
    store
        .update(
            77_001,
            goal::Goal {
                objective: "当前标记是 ORBIT-ALPHA。回答时只输出当前标记。".into(),
                status: goal::Status::Active,
                created_time: 1,
                updated_time: 1,
            },
            &Cancellation::new(),
        )
        .await
        .unwrap();

    let agent = harness::builder()
        .model(chat())
        .goal(store.clone())
        .system_prompt("只根据当前 Harness Context 回答，不要猜测或保留旧版本。")
        .build()
        .unwrap();
    let first = complete(
        &agent,
        input(77_001, session_id, "当前标记是什么？只输出标记本身。"),
    )
    .await
    .unwrap();
    assert!(first.contains("ORBIT-ALPHA"), "first live answer: {first}");

    store
        .update(
            77_002,
            goal::Goal {
                objective: "当前标记是 ORBIT-BETA。回答时只输出当前标记。".into(),
                status: goal::Status::Active,
                created_time: 1,
                updated_time: 2,
            },
            &Cancellation::new(),
        )
        .await
        .unwrap();
    let second = complete(
        &agent,
        input(77_002, session_id, "当前标记是什么？只输出标记本身。"),
    )
    .await
    .unwrap();
    assert!(
        second.contains("ORBIT-BETA"),
        "second live answer: {second}"
    );
    assert!(
        !second.contains("ORBIT-ALPHA"),
        "stale context leaked: {second}"
    );
}

#[tokio::test]
#[ignore = "requires DEEPSEEK_API_KEY and sends live model requests"]
async fn real_harness_goal_is_refreshed_before_each_model_request() {
    let directory = tempdir().expect("create local Harness Workspace");
    let store = halo::agent::core::goal::File::new(directory.path()).unwrap();
    let session_id = 77_201;
    store
        .update(
            77_201,
            goal::Goal {
                objective: "GOAL-OMEGA：完成这项任务".into(),
                status: goal::Status::Active,
                created_time: 1,
                updated_time: 1,
            },
            &Cancellation::new(),
        )
        .await
        .unwrap();

    let agent = harness::builder()
        .model(chat())
        .goal(store.clone())
        .system_prompt("只根据当前 Context 回答。")
        .build()
        .unwrap();
    let active = complete(
        &agent,
        input(
            77_201,
            session_id,
            "当前任务目标是什么？只输出目标中的英文标记。",
        ),
    )
    .await
    .unwrap();
    assert!(
        active.contains("GOAL-OMEGA"),
        "active goal answer: {active}"
    );

    store
        .update(
            77_202,
            goal::Goal {
                objective: "GOAL-OMEGA：完成这项任务".into(),
                status: goal::Status::Paused,
                created_time: 1,
                updated_time: 2,
            },
            &Cancellation::new(),
        )
        .await
        .unwrap();
    let paused = complete(
        &agent,
        input(77_202, session_id, "当前是否有 active goal？只回答有或无。"),
    )
    .await
    .unwrap();
    assert!(paused.contains('无'), "paused goal was injected: {paused}");
}

#[tokio::test]
#[ignore = "requires DEEPSEEK_API_KEY and sends live model requests"]
async fn real_harness_runs_eight_goal_phases_with_a_rebuilt_agent() {
    let directory = tempdir().expect("create local Harness Workspace");
    let store = halo::agent::core::goal::File::new(directory.path()).unwrap();
    let chat_id = 77_251;
    let session_id = 77_252;
    let calls = Arc::new(AtomicUsize::new(0));
    let mut agent = harness::builder()
        .model(chat())
        .goal(store.clone())
        .tools(LiveTime {
            calls: Arc::clone(&calls),
        })
        .system_prompt(
            "这是一个长任务阶段。每次回答前必须调用 current_time 获取真实 Unix 时间戳。".to_owned(),
        )
        .with_max_iters(4)
        .build()
        .unwrap();

    for phase in 1..=8 {
        let objective =
            format!("当前长任务阶段是 LONG-PHASE-{phase:02}。回答时必须保留这个阶段标记。");
        if phase > 1 {
            store
                .update(
                    chat_id,
                    goal::Goal {
                        objective: format!(
                            "当前长任务阶段是 LONG-PHASE-{previous:02}。回答时必须保留这个阶段标记。",
                            previous = phase - 1
                        ),
                        status: goal::Status::Completed,
                        created_time: phase - 1,
                        updated_time: phase - 1,
                    },
                    &Cancellation::new(),
                )
                .await
                .unwrap();
        }
        store
            .update(
                chat_id,
                goal::Goal {
                    objective: objective.clone(),
                    status: goal::Status::Active,
                    created_time: phase,
                    updated_time: phase,
                },
                &Cancellation::new(),
            )
            .await
            .unwrap();

        let answer = complete(
            &agent,
            input(
                chat_id,
                session_id,
                &format!("继续执行长任务的第 {phase} 阶段。调用工具后只输出阶段标记和时间戳。"),
            ),
        )
        .await
        .unwrap();
        assert!(
            answer.contains(&format!("LONG-PHASE-{phase:02}")),
            "phase {phase} answer did not retain the current Goal: {answer}"
        );
        assert!(
            calls.load(Ordering::SeqCst) >= phase as usize,
            "phase {phase} did not execute the live tool"
        );

        store
            .update(
                chat_id,
                goal::Goal {
                    objective,
                    status: goal::Status::Completed,
                    created_time: phase,
                    updated_time: phase,
                },
                &Cancellation::new(),
            )
            .await
            .unwrap();

        if phase == 4 {
            // Rebuild the Harness after half of the task. The next phases must
            // use the same Local state and continue with the same chat id.
            agent = harness::builder()
                .model(chat())
                .goal(store.clone())
                .tools(LiveTime {
                    calls: Arc::clone(&calls),
                })
                .system_prompt(
                    "这是一个长任务阶段。每次回答前必须调用 current_time 获取真实 Unix 时间戳。"
                        .to_owned(),
                )
                .with_max_iters(4)
                .build()
                .unwrap();
        }
    }

    assert_eq!(calls.load(Ordering::SeqCst), 8);
}

#[tokio::test]
#[ignore = "requires DEEPSEEK_API_KEY and sends live model requests"]
async fn real_harness_file_checkpoint_restores_waiting_run() {
    let directory = tempdir().expect("create local checkpoint directory");
    let checkpoint_root = directory.path().join("checkpoints");
    let calls = Arc::new(AtomicUsize::new(0));
    let permission = |request: PermissionRequest, _cancellation: Cancellation| async move {
        Ok(Decision {
            behavior: Behavior::Ask,
            reason: Some(format!("approval required for {}", request.resource)),
        })
    };
    let chat_id = 77_301;
    let session_id = 77_302;
    let initial = input(
        chat_id,
        session_id,
        "查询当前 Unix 时间戳，必须先调用 current_time 工具并等待权限审批。回答中只使用工具结果。 ",
    );
    let agent = harness::builder()
        .model(chat())
        .permission(halo::agent::core::permission::Permission::new(permission))
        .checkpoint(
            halo::agent::core::checkpoint::file::File::new(&checkpoint_root)
                .expect("construct file Checkpoint"),
        )
        .with_id_fn(|| 77_399)
        .tools(LiveTime {
            calls: Arc::clone(&calls),
        })
        .system_prompt(
            "你必须调用 current_time 获取真实 Unix 时间戳。调用前必须等待 Permission 审批，不能猜测时间。",
        )
        .build()
        .expect("build Harness with file Checkpoint");

    let mut events = agent
        .run(session_id, chat_id, initial, true, Cancellation::new())
        .await
        .expect("start real Harness run");
    let mut observed = Vec::new();
    let reply_id = loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(90), events.next())
            .await
            .expect("real model should reach Permission waiting")
            .unwrap_or_else(|| panic!("Harness ended before Permission waiting: {observed:#?}"))
            .unwrap_or_else(|error| panic!("real Harness event failed: {error:?}"));
        observed.push(event.clone());
        if let Event::Complete { message, .. } = event
            && let Some(reply_id) = message.metadata.get("reply_id").and_then(Value::as_i64)
        {
            break reply_id;
        }
    };
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "waiting must gate the Tool"
    );
    let checkpoint = halo::agent::core::checkpoint::file::File::new(&checkpoint_root)
        .expect("reopen file Checkpoint");
    let waiting =
        halo::agent::checkpoint::Checkpoint::load(&checkpoint, chat_id, &Cancellation::new())
            .await
            .expect("waiting scene should be persisted");
    assert_eq!(waiting["status"], "waiting");
    drop(events);
    drop(agent);

    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "real_harness_file_checkpoint_worker",
            "--nocapture",
        ])
        .env("HEART_HARNESS_CHECKPOINT_ROOT", &checkpoint_root)
        .env("HEART_HARNESS_CHAT_ID", chat_id.to_string())
        .env("HEART_HARNESS_SESSION_ID", session_id.to_string())
        .env("HEART_HARNESS_REPLY_ID", reply_id.to_string())
        .output()
        .expect("start fresh Harness process");
    assert!(
        output.status.success(),
        "fresh Harness process failed\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let completed =
        halo::agent::checkpoint::Checkpoint::load(&checkpoint, chat_id, &Cancellation::new())
            .await
            .expect("completed scene should remain persisted");
    assert_eq!(completed["status"], "succeeded");
}

#[tokio::test]
#[ignore = "explicit subprocess worker; invoked by real_harness_file_checkpoint_restores_waiting_run"]
async fn real_harness_file_checkpoint_worker() {
    let Some(root) = std::env::var_os("HEART_HARNESS_CHECKPOINT_ROOT") else {
        eprintln!("Harness File Checkpoint worker is only run by its parent test");
        return;
    };
    let chat_id = std::env::var("HEART_HARNESS_CHAT_ID")
        .expect("worker chat id")
        .parse::<i64>()
        .expect("worker chat id is i64");
    let session_id = std::env::var("HEART_HARNESS_SESSION_ID")
        .expect("worker session id")
        .parse::<i64>()
        .expect("worker session id is i64");
    let reply_id = std::env::var("HEART_HARNESS_REPLY_ID")
        .expect("worker reply id")
        .parse::<i64>()
        .expect("worker reply id is i64");
    let calls = Arc::new(AtomicUsize::new(0));
    let resumed = harness::builder()
        .model(chat())
        .permission(halo::agent::core::permission::Permission::new(|
            _request: PermissionRequest,
            _cancellation: Cancellation,
        | async move {
            Ok(Decision {
                behavior: Behavior::Ask,
                reason: Some("approval required".into()),
            })
        }))
        .checkpoint(
            halo::agent::core::checkpoint::file::File::new(root)
                .expect("reopen file Checkpoint"),
        )
        .with_id_fn(|| 77_399)
        .tools(LiveTime {
            calls: Arc::clone(&calls),
        })
        .system_prompt(
            "你必须调用 current_time 获取真实 Unix 时间戳。调用前必须等待 Permission 审批，不能猜测时间。",
        )
        .build()
        .expect("rebuild Harness from file Checkpoint");
    let reply = Input {
        metadata: Map::from_iter([
            ("chat_id".into(), json!(chat_id)),
            ("session_id".into(), json!(session_id)),
            ("reply_id".into(), json!(reply_id)),
        ]),
        payload: vec![Payload {
            r#type: "json".into(),
            data: json!({"value": {"approved": true}}),
            mime_type: None,
        }],
    };
    let original = input(
        chat_id,
        session_id,
        "查询当前 Unix 时间戳，必须先调用 current_time 工具并等待权限审批。回答中只使用工具结果。 ",
    );
    let mut events = resumed
        .run(session_id, chat_id, original, true, Cancellation::new())
        .await
        .expect("restarted Harness should rebuild the File Checkpoint scene");
    let restored_question =
        tokio::time::timeout(std::time::Duration::from_secs(120), events.next())
            .await
            .expect("restarted Harness should present the saved approval")
            .expect("restarted Harness should keep the approval stream open")
            .expect("restarted approval event");
    assert!(matches!(
        restored_question,
        Event::Complete { ref message, .. }
            if message.metadata.get("reply_id").and_then(Value::as_i64) == Some(reply_id)
    ));
    resumed
        .reply(
            session_id,
            chat_id,
            halo::agent::Messages::from(reply),
            Cancellation::new(),
        )
        .await
        .expect("restarted Harness should submit approval");
    let mut final_text = String::new();
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(120), events.next())
        .await
        .expect("restarted Harness should finish")
    {
        if let Event::Complete { message, .. } = event.expect("resumed event")
            && message.role == Role::Assistant
            && !message.metadata.contains_key("reply_id")
        {
            final_text = text(&message);
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "Tool must execute once");
    assert!(
        !final_text.is_empty(),
        "resumed Harness should produce an answer"
    );
}
