//! Live-provider lifecycle ownership: actual per-execution state and native APIs.
use futures_util::StreamExt;
use halo::agent::{Cancellation, Error, Input, Message, Payload};
use halo::{
    agent::checkpoint::Checkpoint as _,
    agent::core::provider::vllm::{Config, Vllm, chat::Chat as VllmChat},
    agent::message::Role,
    agent::model::chat,
    agent::model::parts::Part,
    agent::node::{Node, Signal},
    agent::tool::{Call, Evaluation, Tool, ToolDefinition},
    agent::workflow::{
        Builder, Compile, with_compile,
        graph::{END, START},
        tool::Node as ToolNode,
    },
    agent::{self},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
};

type Counts = Arc<Mutex<[usize; 4]>>;
fn count(counts: &Counts, phase: usize) {
    counts.lock().unwrap()[phase] += 1;
}
struct Operation {
    definition: ToolDefinition,
    counts: Counts,
    pause: AtomicBool,
}
#[derive(Clone)]
struct SharedTool(Arc<Operation>);
impl Tool for SharedTool {
    fn definition(&self) -> &ToolDefinition {
        &self.0.definition
    }
    async fn before(&self, call: &mut Call, _: &Cancellation) -> Result<(), Error> {
        count(&self.0.counts, 0);
        assert_eq!(call.arguments["n"], 1);
        call.arguments.insert("n".into(), json!(2));
        Ok(())
    }
    async fn call(&self, call: &Call, _: &Cancellation) -> Result<Message, Error> {
        count(&self.0.counts, 1);
        assert_eq!(call.arguments["n"], 2);
        Ok(Message::function(
            json!({"owner":call.arguments["owner"],"n":2}),
        ))
    }
    async fn after(
        &self,
        call: &Call,
        message: &mut Message,
        _: &Cancellation,
    ) -> Result<(), Error> {
        let owner = call.arguments["owner"].as_str().unwrap();
        count(&self.0.counts, 2);
        assert_eq!(message.values["owner"], owner);
        assert_eq!(message.values["n"], 2);
        if owner == "A" && self.0.pause.load(Ordering::SeqCst) {
            return Err(Error::new("WAITING", "A after waits"));
        }
        message.values.insert("n".into(), json!(3));
        Ok(())
    }
    async fn eval(
        &self,
        _call: &Call,
        message: &Message,
        _: &Cancellation,
    ) -> Result<Evaluation, Error> {
        count(&self.0.counts, 3);
        assert_eq!(message.values["n"], 3);
        Ok(Evaluation::passed())
    }
}
fn shared() -> SharedTool {
    SharedTool(Arc::new(Operation {definition:ToolDefinition {name:"shared".into(),description:"shared actual instance".into(),parameters:json!({"type":"object","properties":{"owner":{"type":"string"},"n":{"type":"integer"}},"required":["owner","n"],"additionalProperties":false}).as_object().unwrap().clone()},counts:Default::default(),pause:AtomicBool::new(true)}))
}
fn graph(react: bool, tool: SharedTool, model: VllmChat) -> Compile {
    let mut builder = Builder::new("shared-lifecycle-owners");
    for (id, owner) in [("a", "A"), ("b", "B")] {
        let capabilities = tool.clone();
        if react {
            builder
                .add_agent_node(
                    id,
                    agent::react()
                        .model(model.clone())
                    .system_prompt(format!(
                        "You are workflow node {owner}. You must call the shared tool exactly once with owner set to the exact string {owner:?} and n set to 1. Do not answer before the tool call. After receiving the tool result, provide a brief answer that includes the owner."
                    ))
                        .tools(capabilities)
                        .build()
                        .unwrap(),
                )
                .unwrap();
        } else {
            builder
                .add_agent_node(
                    id,
                    agent::chat()
                        .model(model.clone())
                    .system_prompt(format!(
                        "You are workflow node {owner}. You must call the shared tool exactly once with owner set to the exact string {owner:?} and n set to 1. Do not answer before the tool call. After receiving the tool result, provide a brief answer that includes the owner."
                    ))
                        .tools(capabilities)
                        .build()
                        .unwrap(),
                )
                .unwrap();
        }
        builder.add_edge(START, id).unwrap();
    }
    builder.add_node("merge", halo::agent::node::Echo).unwrap();
    builder.add_join_edge(["a", "b"], "merge").unwrap();
    builder.add_edge("merge", END).unwrap();
    builder.compile().unwrap()
}
fn live_model() -> Result<VllmChat, Error> {
    let provider = Vllm::new(Config {
        base_url: std::env::var("HEART_VLLM_BASE_URL")
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "HEART_VLLM_BASE_URL is required"))?,
        api_key: std::env::var("HEART_VLLM_API_KEY")
            .map_err(|_| Error::new("AUTHENTICATION", "HEART_VLLM_API_KEY is required"))?,
        ..Config::default()
    })?;
    let model_name = std::env::var("HEART_VLLM_MODEL")
        .map_err(|_| Error::new("INVALID_ARGUMENTS", "HEART_VLLM_MODEL is required"))?;
    provider.chat(
        chat::Config::new(model_name).options(serde_json::Map::from_iter([(
            "chat_template_kwargs".into(),
            json!({ "enable_thinking": false }),
        )])),
    )
}
static IDS: AtomicI64 = AtomicI64::new(500_000);
fn next_id() -> i64 {
    IDS.fetch_add(1, Ordering::SeqCst)
}
fn input() -> Input {
    Input {
        metadata: json!({"agent_id":5001})
            .as_object()
            .unwrap()
            .clone(),
        payload: vec![Payload::text("original shared task")],
    }
}
fn scene<'a>(snapshot: &'a Value, node: &str) -> &'a Value {
    &snapshot["nodes"][node]["executions"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()["attempts"][0]["agent"]
}

#[tokio::test]
#[ignore = "requires real HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL"]
async fn shared_model_tool_and_call_id_keep_distinct_workflow_node_scenes() {
    let session_id = 31;
    let chat_id = 3001;
    for react in [false, true] {
        let tool = shared();
        let model = live_model().expect("construct live VLLM Chat");
        let checkpoint = Arc::new(halo::agent::core::checkpoint::Memory::new());
        let workflow = with_compile(graph(react, tool.clone(), model.clone()))
            .with_checkpoint(checkpoint.clone())
            .with_max_concurrency(2)
            .unwrap()
            .with_id_fn(next_id);
        let events = workflow
            .run(Cancellation::new(), session_id, chat_id, input(), true)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(
            matches!(events.last(),Some(Err(error)) if error.code.as_str() == "WAITING"),
            "{events:?}"
        );
        let saved = checkpoint
            .load(session_id, chat_id, &Cancellation::new())
            .await
            .unwrap();
        drop(workflow);
        assert_eq!(
            scene(&saved, "a")["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|step| step["kind"] == "tool")
                .expect("actual Tool Step")["stage"],
            "after"
        );
        assert_eq!(
            scene(&saved, "a")["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|step| step["kind"] == "tool")
                .expect("actual Tool Step")["message"]["values"]["owner"],
            "A"
        );
        assert_eq!(
            scene(&saved, "b")["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|step| step["kind"] == "tool")
                .expect("actual Tool Step")["stage"],
            "committed"
        );
        assert_eq!(
            scene(&saved, "b")["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|step| step["kind"] == "tool")
                .expect("actual Tool Step")["message"]["values"]["owner"],
            "B"
        );
        assert_eq!(*tool.0.counts.lock().unwrap(), [2, 2, 2, 1]);
        let b = saved["nodes"]["b"].clone();
        tool.0.pause.store(false, Ordering::SeqCst);
        let restored = with_compile(graph(react, tool.clone(), model))
            .with_checkpoint(checkpoint.clone())
            .with_id_fn(next_id);
        let events = restored
            .run(Cancellation::new(), session_id, chat_id, input(), true)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert!(events.iter().all(Result::is_ok), "{events:?}");
        let done = checkpoint
            .load(session_id, chat_id, &Cancellation::new())
            .await
            .unwrap();
        assert_eq!(done["status"], "succeeded");
        let done_b = &done["nodes"]["b"];
        let saved_execution = b["executions"]
            .as_object()
            .and_then(|executions| executions.values().next())
            .expect("saved B execution");
        let done_execution = done_b["executions"]
            .as_object()
            .and_then(|executions| executions.values().next())
            .expect("restored B execution");
        assert_eq!(done_b["status"], "succeeded");
        assert_eq!(done_execution["exec_id"], saved_execution["exec_id"]);
        assert_eq!(
            done_execution["attempts"].as_array().map(Vec::len),
            saved_execution["attempts"].as_array().map(Vec::len)
        );
        assert_eq!(done_execution["attempts"][0]["status"], "succeeded");
        let saved_tool = b["executions"]
            .as_object()
            .and_then(|executions| executions.values().next())
            .and_then(|execution| execution["attempts"][0]["agent"]["steps"].as_array())
            .and_then(|steps| steps.iter().find(|step| step["kind"] == "tool"))
            .expect("saved B tool step");
        let done_tool = done_execution["attempts"][0]["agent"]["steps"]
            .as_array()
            .and_then(|steps| steps.iter().find(|step| step["kind"] == "tool"))
            .expect("restored B tool step");
        assert_eq!(done_tool["status"], "succeeded");
        assert_eq!(done_tool["stage"], "committed");
        assert_eq!(done_tool["call"]["name"], saved_tool["call"]["name"]);
        assert_eq!(done_tool["call"]["arguments"]["owner"], "B");
        assert_eq!(done_tool["message"]["values"]["owner"], "B");
        assert_eq!(done_tool["message"]["values"]["n"], 3);
        assert_eq!(*tool.0.counts.lock().unwrap(), [2, 2, 3, 2]);
    }
}

#[derive(Clone)]
struct Plain {
    definition: ToolDefinition,
    calls: Arc<AtomicUsize>,
}
impl Tool for Plain {
    fn definition(&self) -> &ToolDefinition {
        &self.definition
    }
    async fn call(&self, call: &Call, _: &Cancellation) -> Result<Message, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Message::function(json!({"n":call.arguments["n"]})))
    }
}
#[tokio::test]
async fn absent_hooks_pass_through_direct_tool_mounted_capabilities_and_workflow() {
    let calls = Arc::new(AtomicUsize::new(0));
    let tool = Plain {
        definition: ToolDefinition {
            name: "plain".into(),
            description: "no custom lifecycle hooks".into(),
            parameters:
                json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]})
                    .as_object()
                    .unwrap()
                    .clone(),
        },
        calls: calls.clone(),
    };
    let call = Call {
        call_id: "plain_1".into(),
        name: "plain".into(),
        arguments: json!({"n":7}).as_object().unwrap().clone(),
    };
    let c = Cancellation::new();
    let (direct, eval) = halo::agent::tool::execute(&tool, call.clone(), &c)
        .await
        .unwrap();
    assert!(eval.passed);
    let (capabilities, eval) = halo::agent::tool::execute(&tool, call.clone(), &c)
        .await
        .unwrap();
    assert!(eval.passed);
    assert_eq!(direct, capabilities);
    let mut selection = Message::new(Role::Assistant);
    selection.parts.push(Part {
        r#type: "tool_call".into(),
        data: serde_json::to_value(&call)
            .unwrap()
            .as_object()
            .unwrap()
            .clone(),
        mime_type: None,
    });
    let Signal::Complete(messages) = ToolNode::new(tool)
        .call(selection, c.clone())
        .await
        .unwrap()
    else {
        panic!("default Middlewares cannot wait")
    };
    assert_eq!(messages.values, direct.values);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
