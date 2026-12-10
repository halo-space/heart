//! Agent memory initialization and the exact prompt sent to a real Provider.
use std::{
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::StreamExt;
use halo::agent::{Cancellation, Error, Message};
use halo::{
    agent::core::provider::vllm::{self, Vllm},
    agent::event::Event,
    agent::memory::{
        self,
        short::{self, chat, session},
    },
    agent::message::Role,
    agent::model::{
        chat::{self as model_chat, Chat, Request},
        parts::Part,
        token::Usage,
    },
    agent::tool::{Call, Tool, ToolDefinition},
    agent::{self, Agent, Input, Payload},
};
use serde_json::{Map, Value, json};

use memory::long::Store as _;
use session::Store as _;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    });
    RUNTIME.block_on(future)
}

#[derive(Clone, Default)]
struct State {
    calls: Arc<Mutex<Vec<String>>>,
    chats: Arc<Mutex<Vec<chat::Chat>>>,
    items: Arc<Mutex<Vec<memory::Item>>>,
    fail: Option<&'static str>,
    wait: Option<&'static str>,
    cancel: Option<&'static str>,
}

impl State {
    async fn stage(&self, name: &'static str, cancellation: &Cancellation) -> Result<(), Error> {
        self.calls.lock().unwrap().push(name.into());
        if self.fail == Some(name) {
            return Err(
                Error::new("BACKEND", "original backend error").with_details("original details")
            );
        }
        if self.wait == Some(name) {
            pending::<()>().await;
        }
        if self.cancel == Some(name) {
            cancellation.cancel();
        }
        Ok(())
    }
}

struct Sessions {
    value: session::Session,
    state: State,
}
impl session::Store for Sessions {
    async fn create(
        &self,
        _: session::Session,
        _: &Cancellation,
    ) -> Result<session::Session, Error> {
        panic!("initialization must not create Session")
    }
    async fn read(&self, id: i64, cancellation: &Cancellation) -> Result<session::Session, Error> {
        assert_eq!(id, 101);
        self.state.stage("session", cancellation).await?;
        Ok(self.value.clone())
    }
    async fn update(
        &self,
        _: session::Session,
        _: &Cancellation,
    ) -> Result<session::Session, Error> {
        panic!("initialization must not update Session")
    }
    async fn delete(&self, _: i64, _: &Cancellation) -> Result<(), Error> {
        panic!("initialization must not delete Session")
    }
}
struct Chats(State);
impl chat::Store for Chats {
    async fn create(
        &self,
        value: chat::Chat,
        cancellation: &Cancellation,
    ) -> Result<chat::Chat, Error> {
        assert!(!cancellation.is_cancelled());
        assert_eq!(value.status, chat::Status::Running);
        Ok(value)
    }
    async fn read(&self, _: i64, _: &Cancellation) -> Result<chat::Chat, Error> {
        panic!("use standard history list")
    }
    async fn update(
        &self,
        value: chat::Chat,
        cancellation: &Cancellation,
    ) -> Result<chat::Chat, Error> {
        assert!(!cancellation.is_cancelled());
        assert_ne!(value.status, chat::Status::Running);
        Ok(value)
    }
    async fn delete(&self, _: i64, _: &Cancellation) -> Result<(), Error> {
        panic!("history must be retained")
    }
    async fn list(
        &self,
        options: Map<String, Value>,
        cancellation: &Cancellation,
    ) -> Result<Vec<chat::Chat>, Error> {
        assert_eq!(
            Value::Object(options),
            json!({"filter":{"user_id":2,"agent_id":3,"session_id":101,"type":"agent"},"sort":{"field":"created_time","order":"asc"}})
        );
        self.0.stage("chat", cancellation).await?;
        Ok(self.0.chats.lock().unwrap().clone())
    }
}
struct Long {
    state: State,
    wrong: bool,
}
impl memory::long::Store for Long {
    async fn write(&self, _: memory::Request, _: &Cancellation) -> Result<memory::Item, Error> {
        panic!("do not copy chats into long Memory")
    }
    async fn update(
        &self,
        _: memory::Request,
        _: u64,
        _: &Cancellation,
    ) -> Result<memory::Item, Error> {
        panic!("no implicit extraction")
    }
    async fn delete(&self, _: i64, _: &Cancellation) -> Result<(), Error> {
        panic!("no implicit delete")
    }
    async fn get(
        &self,
        user: i64,
        agent: Option<i64>,
        session: Option<i64>,
        kind: memory::Type,
        cancellation: &Cancellation,
    ) -> Result<Option<memory::Item>, Error> {
        self.state.stage("long", cancellation).await?;
        // Memory futures are Send so the same backend can run on the server
        // executor and in detached background tasks.
        let local = std::sync::Arc::new(());
        futures_util::future::ready(()).await;
        assert_eq!(std::sync::Arc::strong_count(&local), 1);
        self.state
            .calls
            .lock()
            .unwrap()
            .push(format!("get:{user}:{agent:?}:{session:?}:{kind:?}"));
        let values = self.state.items.lock().unwrap();
        if self.wrong {
            return Ok(values.first().cloned());
        }
        Ok(values
            .iter()
            .find(|value| {
                value.user_id == user
                    && value.agent_id == agent
                    && value.session_id == session
                    && value.r#type == kind
            })
            .cloned())
    }
    async fn list(
        &self,
        _: i64,
        _: Option<i64>,
        _: Option<i64>,
        _: memory::Type,
        _: &Cancellation,
    ) -> Result<Vec<memory::Item>, Error> {
        panic!("initialization uses exact get")
    }
    async fn keyword(
        &self,
        _: memory::keyword::Request,
        _: &Cancellation,
    ) -> Result<Vec<memory::Item>, Error> {
        panic!("no implicit query or vector fallback")
    }
    async fn vector(
        &self,
        _: memory::vector::Request,
        _: &Cancellation,
    ) -> Result<Vec<memory::Item>, Error> {
        panic!("no implicit Embed")
    }
    async fn hybrid(
        &self,
        _: memory::hybrid::Request,
        _: &Cancellation,
    ) -> Result<Vec<memory::Item>, Error> {
        panic!("no implicit hybrid")
    }
}

fn session() -> session::Session {
    session::Session {
        id: 101,
        user_id: 2,
        r#type: short::Type::Agent,
        title: None,
        summary: None,
        usage: None,
        status: session::Status::Active,
        metadata: Map::new(),
        created_time: 1,
        updated_time: 1,
    }
}
fn config(value: session::Session, state: &State) -> memory::Config<impl memory::Memory + use<>> {
    memory::Config::separate(
        agent::core::memory::short::Pair::new(
            Sessions {
                value,
                state: state.clone(),
            },
            Chats(state.clone()),
        ),
        Long {
            state: state.clone(),
            wrong: false,
        },
    )
}
fn text(role: Role, value: &str) -> Message {
    let mut message = Message::new(role);
    message.parts.push(Part {
        r#type: "text".into(),
        data: json!({"value":value}).as_object().unwrap().clone(),
        mime_type: None,
    });
    message
}
fn history(id: i64, time: i64, question: &str, answer: &str) -> chat::Chat {
    chat::Chat {
        id,
        user_id: 2,
        agent_id: 3,
        session_id: 101,
        r#type: short::Type::Agent,
        status: chat::Status::Completed,
        input: Some(chat::Request {
            metadata: json!({"old":true}).as_object().unwrap().clone(),
            payload: vec![chat::Payload {
                r#type: "text".into(),
                data: json!({"value":question}),
                mime_type: None,
            }],
        }),
        message: Some(text(Role::Assistant, answer)),
        usage: None,
        graph: None,
        state: None,
        metadata: Map::new(),
        started_time: None,
        completed_time: None,
        created_time: time,
        updated_time: time,
    }
}
fn input() -> Input {
    Input {
        metadata: json!({"tenant_id":1,"user_id":2,"agent_id":3,"session_id":101,"chat_id":999})
            .as_object()
            .unwrap()
            .clone(),
        payload: vec![Payload {
            r#type: "text".into(),
            data: json!({"value":"camping?"}),
            mime_type: None,
        }],
    }
}
fn item(agent: Option<i64>, kind: memory::Type, content: &str) -> memory::Item {
    memory::Item {
        id: 401,
        r#type: kind,
        user_id: 2,
        agent_id: agent,
        session_id: None,
        from: 1,
        to: 2,
        content: content.into(),
        version: 1,
        created_time: 1,
        updated_time: 1,
        metadata: Some(json!({"private":"not prompt"}).as_object().unwrap().clone()),
    }
}

#[derive(Clone)]
struct Model {
    inner: vllm::chat::Chat,
    requests: Arc<Mutex<Vec<Request>>>,
}
impl Model {
    fn never_called() -> Self {
        let provider = Vllm::builder()
            .base_url("http://127.0.0.1:1/v1")
            .api_key("unused")
            .build()
            .unwrap();
        Self {
            inner: provider.chat(model_chat::Config::new("unused")).unwrap(),
            requests: Default::default(),
        }
    }

    fn live() -> Self {
        let provider = Vllm::new(vllm::Config {
            base_url: std::env::var("HEART_VLLM_BASE_URL").expect("set HEART_VLLM_BASE_URL"),
            api_key: std::env::var("HEART_VLLM_API_KEY").expect("set HEART_VLLM_API_KEY"),
            ..Default::default()
        })
        .unwrap();
        let model_name = std::env::var("HEART_VLLM_MODEL").expect("set HEART_VLLM_MODEL");
        Self {
            inner: provider
                .chat(
                    model_chat::Config::new(model_name).options(serde_json::Map::from_iter([(
                        "chat_template_kwargs".into(),
                        json!({"enable_thinking":false}),
                    )])),
                )
                .unwrap(),
            requests: Default::default(),
        }
    }
}
impl Default for Model {
    fn default() -> Self {
        Self::never_called()
    }
}
impl Chat for Model {
    type Stream = <vllm::chat::Chat as Chat>::Stream;
    async fn stream(&self, request: Request) -> Result<Self::Stream, Error> {
        self.requests.lock().unwrap().push(request.clone());
        self.inner.stream(request).await
    }
}
fn finish<S>(run: impl Future<Output = Result<S, Error>>) -> Result<(), Error>
where
    S: futures_core::Stream<Item = Result<Event, Error>> + Unpin,
{
    block_on(async {
        let mut events = run.await?;
        while let Some(event) = events.next().await {
            event?;
        }
        Ok(())
    })
}

fn values(model: &Model, index: usize) -> Vec<String> {
    model.requests.lock().unwrap()[index]
        .messages
        .as_slice()
        .iter()
        .flat_map(|message| {
            let clock = message.values.get("system_time").and_then(Value::as_str);
            message.parts.iter().filter_map(move |part| {
                let value = part.data.get("value")?.as_str()?;
                if message.role == Role::System
                    && value
                        .strip_prefix("Current time: ")
                        .is_some_and(|time| Some(time) == clock)
                {
                    return None;
                }
                Some(value.to_owned())
            })
        })
        .collect()
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn chat_initializes_ordered_history_before_current_input() {
    let state = State::default();
    *state.chats.lock().unwrap() = vec![
        history(202, 20, "second?", "second!"),
        history(201, 10, "first?", "first!"),
    ];
    let model = Model::live();
    let agent = agent::chat()
        .memory(config(session(), &state))
        .system_prompt("instruction")
        .model(model.clone())
        .build()
        .unwrap();
    let output = block_on(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    block_on(output.collect::<Vec<_>>());
    assert_eq!(
        values(&model, 0),
        [
            "instruction",
            "first?",
            "first!",
            "second?",
            "second!",
            "camping?"
        ]
    );
    assert_eq!(*state.calls.lock().unwrap(), ["session", "chat"]);
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn react_uses_the_same_initialization_contract() {
    let state = State::default();
    state
        .chats
        .lock()
        .unwrap()
        .push(history(201, 1, "weather?", "sunny"));
    let model = Model::live();
    let agent = agent::react()
        .memory(config(session(), &state))
        .model(model.clone())
        .build()
        .unwrap();
    let events = block_on(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert!(
        block_on(events.collect::<Vec<_>>())
            .iter()
            .all(Result::is_ok)
    );
    assert_eq!(
        values(&model, 0),
        [
            "You are a helpful assistant.",
            "weather?",
            "sunny",
            "camping?"
        ]
    );
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn summary_coverage_resolves_history_order_not_numeric_id_ranges() {
    let state = State::default();
    *state.chats.lock().unwrap() = vec![
        history(900, 1, "covered1", "a"),
        history(50, 2, "covered2", "b"),
        history(100, 3, "recent", "c"),
    ];
    let mut s = session();
    s.summary = Some("previous conversation".into());
    s.metadata = json!({"from":900,"to":50}).as_object().unwrap().clone();
    let model = Model::live();
    let agent = agent::chat()
        .model(model.clone())
        .memory(config(s, &state))
        .build()
        .unwrap();
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert_eq!(
        values(&model, 0),
        [
            "You are a helpful assistant.",
            "[Session summary]\nprevious conversation",
            "recent",
            "c",
            "camping?"
        ]
    );
    assert_eq!(state.chats.lock().unwrap().len(), 3);
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn recall_scopes_are_exact_and_only_affect_long_memory() {
    let state = State::default();
    state
        .chats
        .lock()
        .unwrap()
        .push(history(201, 1, "short", "answer"));
    *state.items.lock().unwrap() = vec![
        item(None, memory::Type::Preference, "user preference"),
        item(Some(3), memory::Type::Fact, "agent fact"),
        item(Some(4), memory::Type::Summary, "other agent"),
    ];
    let model = Model::live();
    let agent = agent::chat()
        .model(model.clone())
        .memory(config(session(), &state).with_scopes(["user", "agent"]))
        .build()
        .unwrap();
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert_eq!(
        values(&model, 0),
        [
            "You are a helpful assistant.",
            "short",
            "answer",
            "[Long-term memory]\nuser preference",
            "[Long-term memory]\nagent fact",
            "camping?"
        ]
    );
    let gets: Vec<_> = state
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call.starts_with("get:"))
        .cloned()
        .collect();
    assert_eq!(
        gets,
        [
            "get:2:None:None:Summary",
            "get:2:None:None:Fact",
            "get:2:None:None:Preference",
            "get:2:Some(3):None:Summary",
            "get:2:Some(3):None:Fact",
            "get:2:Some(3):None:Preference"
        ]
    );
    let requests = model.requests.lock().unwrap();
    let recalled = &requests[0].messages.as_slice()[4];
    assert_eq!(recalled.role, Role::User);
    assert_eq!(recalled.metadata["private"], "not prompt");
    assert!(recalled.values.is_empty());
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn no_configuration_keeps_agent_independent_of_memory_identity() {
    let model = Model::live();
    let agent = agent::chat().model(model.clone()).build().unwrap();
    let mut question = input();
    question.metadata.clear();
    finish(agent.run(Cancellation::new(), 101, 999, question, true)).unwrap();
    assert_eq!(
        values(&model, 0),
        ["You are a helpful assistant.", "camping?"]
    );
}

#[test]
fn invalid_scopes_fail_build_without_reading_backends() {
    for scopes in [
        vec!["unknown"],
        vec!["session"],
        vec!["user", "user"],
        vec![" USER"],
    ] {
        let state = State::default();
        let configured = config(session(), &state).with_scopes(scopes);
        let error = agent::chat()
            .model(Model::never_called())
            .memory(configured)
            .build()
            .err()
            .unwrap();
        assert_eq!(error.code.as_str(), "INVALID_ARGUMENTS");
        assert!(state.calls.lock().unwrap().is_empty());
    }
}

#[test]
fn configured_memory_requires_exact_i64_business_metadata_before_io() {
    for field in ["user_id", "agent_id"] {
        for invalid in [Value::Null, json!("123"), json!(0)] {
            let state = State::default();
            let model = Model::never_called();
            let agent = agent::chat()
                .model(model.clone())
                .memory(config(session(), &state))
                .build()
                .unwrap();
            let mut question = input();
            question.metadata.insert(field.into(), invalid);
            assert_eq!(
                finish(agent.run(Cancellation::new(), 101, 999, question, true))
                    .err()
                    .unwrap()
                    .code
                    .as_str(),
                "INVALID_ARGUMENTS"
            );
            assert!(state.calls.lock().unwrap().is_empty());
            assert!(model.requests.lock().unwrap().is_empty());
        }
    }
    for (session_id, chat_id) in [(0, 999), (101, 0), (-1, 999), (101, -1)] {
        let state = State::default();
        let model = Model::never_called();
        let agent = agent::chat()
            .model(model.clone())
            .memory(config(session(), &state))
            .build()
            .unwrap();
        assert_eq!(
            finish(agent.run(Cancellation::new(), session_id, chat_id, input(), true))
                .err()
                .unwrap()
                .code
                .as_str(),
            "INVALID_ARGUMENTS"
        );
        assert!(state.calls.lock().unwrap().is_empty());
        assert!(model.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn mismatched_session_identity_stops_before_history_and_model() {
    for index in 0..3 {
        let state = State::default();
        let mut s = session();
        match index {
            0 => s.id = 9,
            1 => s.user_id = 9,
            _ => s.r#type = short::Type::Workflow,
        }
        let model = Model::never_called();
        let agent = agent::chat()
            .model(model.clone())
            .memory(config(s, &state))
            .build()
            .unwrap();
        assert_eq!(
            finish(agent.run(Cancellation::new(), 101, 999, input(), true))
                .err()
                .unwrap()
                .code
                .as_str(),
            "INVALID_ARGUMENTS"
        );
        assert_eq!(*state.calls.lock().unwrap(), ["session"]);
        assert!(model.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn incorrect_backend_chat_filtering_is_not_trusted() {
    for index in 0..5 {
        let state = State::default();
        let mut wrong = history(201, 1, "secret", "answer");
        match index {
            0 => wrong.user_id = 9,
            1 => wrong.agent_id = 9,
            2 => wrong.session_id = 9,
            3 => wrong.r#type = short::Type::Workflow,
            _ => {}
        }
        state.chats.lock().unwrap().push(wrong.clone());
        if index == 4 {
            state.chats.lock().unwrap().push(wrong);
        }
        let model = Model::never_called();
        let agent = agent::react()
            .model(model.clone())
            .memory(config(session(), &state))
            .build()
            .unwrap();
        assert_eq!(
            finish(agent.run(Cancellation::new(), 101, 999, input(), true))
                .err()
                .unwrap()
                .code
                .as_str(),
            "INVALID_ARGUMENTS"
        );
        assert!(model.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn backend_errors_are_direct_without_retries_or_prompt_injection() {
    for stage in ["session", "chat", "long"] {
        let state = State {
            fail: Some(stage),
            ..Default::default()
        };
        let model = Model::never_called();
        let agent = agent::chat()
            .model(model.clone())
            .memory(config(session(), &state).with_scopes(["user"]))
            .build()
            .unwrap();
        let error = finish(agent.run(Cancellation::new(), 101, 999, input(), true))
            .err()
            .unwrap();
        assert_eq!(error.code.as_str(), "BACKEND");
        assert_eq!(error.message, "original backend error");
        assert_eq!(error.details.as_deref(), Some("original details"));
        assert_eq!(
            state
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.as_str() == stage)
                .count(),
            1
        );
        assert!(model.requests.lock().unwrap().is_empty());
    }
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn running_failed_stopped_incomplete_and_current_chats_are_not_replayed() {
    let state = State::default();
    let mut rows = vec![history(201, 1, "good", "answer")];
    for (index, status) in [
        chat::Status::Running,
        chat::Status::Failed,
        chat::Status::Cancelled,
    ]
    .into_iter()
    .enumerate()
    {
        let mut row = history(210 + index as i64, 2, "bad", "bad");
        row.status = status;
        rows.push(row);
    }
    let mut incomplete = history(220, 3, "incomplete", "answer");
    incomplete.message = None;
    rows.push(incomplete);
    rows.push(history(999, 4, "current saved copy", "duplicate"));
    *state.chats.lock().unwrap() = rows;
    let model = Model::live();
    let agent = agent::chat()
        .model(model.clone())
        .memory(config(session(), &state))
        .build()
        .unwrap();
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert_eq!(
        values(&model, 0),
        ["You are a helpful assistant.", "good", "answer", "camping?"]
    );
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn original_complete_assistant_fields_are_preserved() {
    let state = State::default();
    let mut row = history(201, 1, "caption", "answer");
    let message = row.message.as_mut().unwrap();
    message.values.insert("result".into(), json!({"x":1}));
    message.metadata.insert("original".into(), json!(true));
    message.usage = Some(Usage {
        total: Some(100),
        ..Default::default()
    });
    let original = message.clone();
    state.chats.lock().unwrap().push(row);
    let model = Model::live();
    let agent = agent::chat()
        .model(model.clone())
        .memory(config(session(), &state))
        .build()
        .unwrap();
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    let requests = model.requests.lock().unwrap();
    let messages = requests[0].messages.as_slice();
    assert_eq!(messages[2], original);
    let mut message_metadata = input().metadata;
    for key in ["chat_id", "node_id", "exec_id"] {
        message_metadata.remove(key);
    }
    assert_eq!(messages[3].metadata, message_metadata);
}

#[test]
fn malformed_or_unresolved_summary_coverage_is_not_silently_replayed() {
    for markers in [
        json!({}),
        json!({"from":201}),
        json!({"from":201,"to":404}),
        json!({"from":202,"to":201}),
        json!({"from":"201","to":202}),
        json!({"from":null,"to":202}),
    ] {
        let state = State::default();
        *state.chats.lock().unwrap() = vec![
            history(201, 1, "first", "a"),
            history(202, 2, "second", "b"),
        ];
        let mut s = session();
        s.summary = Some("summary".into());
        s.metadata = markers.as_object().unwrap().clone();
        let agent = agent::chat()
            .model(Model::never_called())
            .memory(config(s, &state))
            .build()
            .unwrap();
        assert_eq!(
            finish(agent.run(Cancellation::new(), 101, 999, input(), true))
                .err()
                .unwrap()
                .code
                .as_str(),
            "INVALID_ARGUMENTS"
        );
    }
    let state = State::default();
    let mut s = session();
    s.metadata.insert("from".into(), json!(201));
    let agent = agent::chat()
        .model(Model::never_called())
        .memory(config(s, &state))
        .build()
        .unwrap();
    assert!(finish(agent.run(Cancellation::new(), 101, 999, input(), true)).is_err());
}

#[test]
fn wrong_long_scope_or_type_never_reaches_the_model() {
    let state = State::default();
    state
        .items
        .lock()
        .unwrap()
        .push(item(Some(99), memory::Type::Summary, "other agent secret"));
    let configured = memory::Config::separate(
        agent::core::memory::short::Pair::new(
            Sessions {
                value: session(),
                state: state.clone(),
            },
            Chats(state.clone()),
        ),
        Long {
            state: state.clone(),
            wrong: true,
        },
    );
    let model = Model::never_called();
    let agent = agent::chat()
        .model(model.clone())
        .memory(configured.with_scopes(["user"]))
        .build()
        .unwrap();
    assert_eq!(
        finish(agent.run(Cancellation::new(), 101, 999, input(), true))
            .err()
            .unwrap()
            .code
            .as_str(),
        "INVALID_ARGUMENTS"
    );
    assert!(model.requests.lock().unwrap().is_empty());
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn config_clone_shares_stores_and_each_run_reads_a_fresh_snapshot() {
    let state = State::default();
    state
        .chats
        .lock()
        .unwrap()
        .push(history(201, 1, "first", "a"));
    let configured = config(session(), &state);
    let _retained = configured.clone();
    let model = Model::live();
    let agent = agent::chat()
        .memory(configured)
        .model(model.clone())
        .build()
        .unwrap();
    let output = block_on(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    block_on(output.collect::<Vec<_>>());
    state
        .chats
        .lock()
        .unwrap()
        .push(history(202, 2, "new", "b"));
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert_eq!(
        values(&model, 0),
        ["You are a helpful assistant.", "first", "a", "camping?"]
    );
    assert_eq!(
        values(&model, 1),
        [
            "You are a helpful assistant.",
            "first",
            "a",
            "new",
            "b",
            "camping?"
        ]
    );
    assert_eq!(
        *state.calls.lock().unwrap(),
        ["session", "chat", "session", "chat"]
    );
}

struct Search {
    definition: ToolDefinition,
    state: State,
}
impl Tool for Search {
    fn definition(&self) -> &ToolDefinition {
        &self.definition
    }
    async fn call(&self, _: &Call, _: &Cancellation) -> Result<Message, Error> {
        self.state.chats.lock().unwrap().push(history(
            202,
            2,
            "new concurrent history",
            "must not appear",
        ));
        Ok(Message::function(json!({"found":true})))
    }
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn react_model_iterations_reuse_one_initial_memory_snapshot() {
    let state = State::default();
    state
        .chats
        .lock()
        .unwrap()
        .push(history(201, 1, "first", "a"));
    let capabilities = vec![Search {
        definition: ToolDefinition {
            name: "search".into(),
            description: "search".into(),
            parameters: json!({"type":"object"}).as_object().unwrap().clone(),
        },
        state: state.clone(),
    }];
    let model = Model::live();
    let agent = agent::react()
        .model(model.clone())
        .system_prompt(
            "You must call the search tool exactly once. Do not answer before the tool returns. After receiving the tool result, make one final brief answer.",
        )
        .memory(config(session(), &state).with_scopes(["user"]))
        .tools(capabilities)
        .build()
        .unwrap();
    let output = block_on(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    let events = block_on(output.collect::<Vec<_>>());
    assert!(events.iter().all(Result::is_ok), "{events:?}");
    assert!(events.iter().any(|event| matches!(event, Ok(Event::Complete { message, .. }) if message.role == Role::Function)));
    let requests = model.requests.lock().unwrap();
    assert!(!requests.is_empty(), "the real model must be called");
    assert!(requests.iter().all(|request| {
        request
            .messages
            .as_slice()
            .iter()
            .flat_map(|message| &message.parts)
            .filter_map(|part| part.data.get("value").and_then(Value::as_str))
            .all(|value| value != "new concurrent history")
    }));
    assert_eq!(
        state
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.as_str() == "session")
            .count(),
        1
    );
    assert_eq!(
        state
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.as_str() == "chat")
            .count(),
        1
    );
    assert_eq!(
        state
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.as_str() == "long")
            .count(),
        3
    );
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn later_memory_configuration_replaces_earlier_components() {
    let first = State::default();
    let last = State::default();
    last.chats
        .lock()
        .unwrap()
        .push(history(201, 1, "last configured", "answer"));
    let model = Model::live();
    let agent = agent::chat()
        .memory(config(session(), &first))
        .model(model.clone())
        .memory(config(session(), &last))
        .build()
        .unwrap();
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert!(first.calls.lock().unwrap().is_empty());
    assert_eq!(
        values(&model, 0),
        [
            "You are a helpful assistant.",
            "last configured",
            "answer",
            "camping?"
        ]
    );
}

#[tokio::test]
async fn pending_memory_reads_are_cancellable_at_every_stage() {
    for stage in ["session", "chat", "long"] {
        let state = State {
            wait: Some(stage),
            ..Default::default()
        };
        let model = Model::never_called();
        let agent = agent::chat()
            .model(model.clone())
            .memory(config(session(), &state).with_scopes(["user"]))
            .build()
            .unwrap();
        let cancellation = Cancellation::new();
        let stop = cancellation.clone();
        let cancel = async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            stop.cancel();
        };
        let run = async {
            agent
                .run(cancellation, 101, 999, input(), true)
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await
        };
        let (events, ()) = tokio::time::timeout(
            Duration::from_secs(1),
            futures_util::future::join(run, cancel),
        )
        .await
        .unwrap();
        assert!(
            matches!(events.last(), Some(Ok(Event::Complete { usage: None, finish_reason: Some(reason), .. })) if reason == "cancelled")
        );
        assert!(state.calls.lock().unwrap().iter().any(|call| call == stage));
        assert!(model.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn synchronous_backend_cancellation_stops_later_reads_and_model() {
    for stage in ["session", "chat", "long"] {
        let state = State {
            cancel: Some(stage),
            ..Default::default()
        };
        let model = Model::never_called();
        let agent = agent::react()
            .model(model.clone())
            .memory(config(session(), &state).with_scopes(["user"]))
            .build()
            .unwrap();
        let events = block_on(async {
            agent
                .run(Cancellation::new(), 101, 999, input(), true)
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await
        });
        assert!(
            matches!(events.last(), Some(Ok(Event::Complete { usage: None, finish_reason: Some(reason), .. })) if reason == "cancelled")
        );
        assert_eq!(
            state
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.as_str() == stage)
                .count(),
            1
        );
        assert!(model.requests.lock().unwrap().is_empty());
    }
}

#[test]
#[ignore = "requires the configured real VLLM model; run through scripts/test-real.sh"]
fn in_memory_backends_remain_directly_usable_through_the_config() {
    let configured = memory::Config::separate(
        halo::agent::core::memory::short::Memory::new(),
        halo::agent::core::memory::long::Memory::new(),
    );
    block_on(configured.session().create(session(), &Cancellation::new())).unwrap();
    let model = Model::live();
    let agent = agent::chat()
        .model(model.clone())
        .memory(configured.clone().with_scopes(["agent"]))
        .build()
        .unwrap();
    finish(agent.run(Cancellation::new(), 101, 999, input(), true)).unwrap();
    assert_eq!(
        values(&model, 0),
        ["You are a helpful assistant.", "camping?"]
    );
    assert!(
        block_on(
            configured
                .long()
                .get(2, Some(3), None, memory::Type::Fact, &Cancellation::new())
        )
        .unwrap()
        .is_none()
    );
}
