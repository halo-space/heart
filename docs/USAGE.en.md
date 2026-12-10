# Heart User Manual

Heart is a Rust library for Agent and Workflow execution. It provides contracts and implementations for models, tools, MCP, Skills, Workspace, Memory, Checkpoint, compression, permissions, documents, and protocol adapters. Applications can embed these capabilities in an existing product, while the optional Server layer provides HTTP access.

The current release is Alpha `0.1.x` and requires Rust `1.99.1` or newer. The Cargo package is `halo-agent`; the Rust library is imported as `halo`.

Runnable examples are in [`examples/`](../examples/). The Chinese manual is [`USAGE.zh-CN.md`](USAGE.zh-CN.md).

---

## Architecture and first run

Heart is one crate with this dependency direction:

```text
components -> public contracts and data
core       -> concrete component implementations
runtime    -> Agent/Workflow state and async execution
harness    -> higher-level composition
server     -> HTTP/A2A/JSON-RPC/SSE bindings
```

Use `halo::agent` for Agent and Workflow APIs. Harness is exposed through the separate `halo::harness` entry point:

```rust
use halo::agent::{self, Agent, Cancellation, Error, Input, Payload};
```

Use `halo::agent::*` for public contracts and configuration. Use
`halo::agent::core::*` for concrete implementations, such as
`halo::agent::core::provider::deepseek::DeepSeek`. The duplicate
`halo::agent::provider` entry is not exposed.

Do not depend on internal `core::agent` or `runtime` paths for ordinary application code. Cargo setup:

```toml
[dependencies]
halo-agent = "0.1"
futures-util = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The smallest real Chat Agent is:

```rust
let provider = halo::agent::core::provider::deepseek::DeepSeek::builder()
    .base_url(std::env::var("DEEPSEEK_BASE_URL").unwrap_or_else(|_| "https://api.deepseek.com".into()))
    .api_key(std::env::var("DEEPSEEK_API_KEY")?)
    .build()?;
let chat = provider.chat(halo::agent::model::chat::Config::new("deepseek-flash"))?;
let agent = halo::agent::chat().model(chat).build()?;
let input = Input {
    metadata: Default::default(),
    payload: vec![Payload::text("Introduce Heart in one sentence")],
};
let mut events = agent.run(Cancellation::new(), 2001, 1001, input, true).await?;
while let Some(event) = futures_util::StreamExt::next(&mut events).await {
    println!("{:?}", event?);
}
```

`session_id` scopes the conversation and `chat_id` identifies the run. The `stream` argument is fixed per invocation: `true` exposes `Delta` and `Complete`, while `false` exposes complete results only. A run is finite; a waiting run receives later user input through `reply`.

Real provider examples: [`provider_deepseek.rs`](../examples/provider_deepseek.rs) and [`provider_vllm.rs`](../examples/provider_vllm.rs).

`run(...).await` creates the run handle. For an Agent, polling the event stream starts checkpoint loading, middleware, and model requests. The stream reports Agent preparation and recovery errors. A Workflow loads its configured checkpoint during `run(...).await` and executes nodes as the stream is polled. SubAgents and Workflow Agent nodes call the same Agent `run`, and Heart attaches the parent Attempt before the first poll.

---

## Runtime and Agent

The application supplies both `session_id` and `chat_id` explicitly. `Cancellation` belongs to one run; create a fresh value for every independent run and clone it only for work in that run. `with_id_fn` accepts a thread-safe stateful closure when IDs need application context.

Agent and Workflow both expose reusable execution configuration. One configuration can serve multiple
`session_id`/`chat_id` runs, while every call creates an independent run scene. State, waiting, events,
and Checkpoint facts belong to that run and are never shared between chats. Workflow Runtime may keep
these isolated scenes in an internal process-local slot table keyed by `(session_id, chat_id)`. It is not a
public registry and never falls back to another chat's State. After a process restart, Checkpoint is the source
of recovery truth. `Compile` is immutable and can be reused safely. An Agent takes explicit run IDs in
`agent.reply`. A Workflow takes replies through the Run handle that already holds those IDs.
Use `run.state()` for current state, the Event Stream for execution output, and `Checkpoint::load` for persisted state.
A regular Workflow Node receives the complete `Message` and reads the fields it needs.

Application-defined Agents implement the same five-argument `run`. Use
`Run::new(cancellation, session_id, chat_id, input, stream, execute)` to supply the business stream.
The callback receives the cancellation signal, current `Input`, and completed messages from recovery. Runtime owns the shared Agent State exposed by `run.state()`.

```text
Event Stream -> external observation
Runtime State -> execution and recovery truth
Checkpoint -> persisted Runtime State
Memory -> conversation history and long-term records
OpenTelemetry Trace -> optional observability projection, not short memory
```

Chat Agent can use a model, tools, MCP, Skills, Permission, middleware, memory, checkpoint, and an evaluator:

```rust
let agent = halo::agent::chat()
    .model(chat)
    .system_prompt("You are a precise assistant")
    .tools(tools)
    .mcps(servers)
    .skills(skills)
    .permission(permission)
    .checkpoint(checkpoint)
    .memory(memory)
    .system_time(|| jiff::Zoned::now().to_string())
    .with_max_iters(20)
    .with_max_concurrency(100)
    .build()?;
```

Chat `max_iters` limits complete model-tool rounds for one run. A round contains one model decision and the following Tool batch. Tool lifecycle stages do not consume additional rounds, and the budget remains in the current run instead of being written to the Checkpoint.
`.system_time(...)` accepts a dynamic clock function. Heart calls it again immediately before every model request, including the request after a Tool batch. Without configuration, the default is `jiff::Zoned::now()`. The request's system message carries the value in `Message.values["system_time"]` and also includes readable system text. This ephemeral system message is not written to business messages, Memory, Events, or Checkpoints. A fixed function is suitable for tests, while production code should provide a current clock.

Configure the clock on each Agent builder, including SubAgents, Team members, and Agents mounted as Workflow nodes. Pass the same ID generator through `.with_id_fn(...)` when building Agents that create questions for a shared reply queue.
If the Provider returns `WAITING` before a complete `Complete` event, the current round pauses without consuming another budget unit. Waiting after a model `Complete`, including Tool or post-model stages, belongs to that completed round. Recovery continues the unfinished stage, while a new `run` starts a fresh in-memory budget.
`.middleware(...)` accepts application implementations of `halo::agent::middleware::Middleware`. `halo::agent::core::middleware::Retry` is an explicit caller-owned retry executor, not an Agent Middleware. It wraps only the operation selected by the caller and does not create runtime state or Attempts. Workflow node retries are controlled by the node `RetryPolicy` and Runtime.

### Waiting and reply

When an Agent asks for feedback, call `agent.reply(cancellation, session_id, chat_id, input)`. For a Workflow,
call `run.reply(cancellation, input)` on the current Run handle. Both methods take the shared `Input` type.
Response metadata carries application context. The run IDs come from the Agent reply arguments or the Workflow
Run handle. Runtime selects the first item in that chat's waiting queue and delivers the response to its owner.
Each `reply` call must contain one non-empty `Input`. The runtime projects it into one `user` Message.
Its `parts`, `values`, business `metadata`, and media parts are retained in the waiting fact and recovery path.
User replies must not fabricate model `usage`; that field is ignored. When one wait needs multiple
contributions, call `reply` once per message. Submitting multiple messages in one call returns
`INVALID_ARGUMENTS`, and contributions are consumed in waiting FIFO order.

Keep consuming the same run's Event Stream after submitting the reply. Do not start a parallel
run for the reply. After a process restart, call `run` with the same Agent, Checkpoint, and
original input first so the Runtime restores the saved scene by `session_id` and `chat_id`, then submit the reply.

The restored `run` may deliver the saved waiting question once again to establish a new
process-local Event Stream. It does not allocate a new business question or repeat completed
nodes or tools. After `reply` succeeds, keep consuming that restored stream. A duplicate reply
is accepted only when it still matches the current waiting fact. A terminal run has no waiting
question to consume and returns the corresponding error without executing the terminal result again.

```rust,no_run
use futures_util::StreamExt;
use halo::agent::{Agent, Cancellation, Input, Payload, event::Event};

let mut events = agent.run(Cancellation::new(), 2001, 1001, input, true).await?;
while let Some(event) = events.next().await {
    let Event::Complete { .. } = event? else {
        continue;
    };
    let response_input = Input {
        metadata: Default::default(),
        payload: vec![Payload::text("approved")],
    };
    agent.reply(Cancellation::new(), 2001, 1001, response_input).await?;
}
```

ReAct has the same entry style and additionally runs the model/tool loop and built-in Planner:

```rust
let agent = halo::agent::react()
    .model(chat)
    .tools(tools)
    .mcps(servers)
    .skills(skills)
    .permission(permission)
    .evaluator(evaluator)
    .with_max_iters(20)
    .with_max_concurrency(100)
    .build()?;
```

The model chooses configured tools and arguments. Heart's internal dispatch layer exposes configured Tool, MCP, and Skill descriptions and executes the selected capability. Tool `before`, `call`, `after`, and `eval` are one optional lifecycle. Tool errors are returned directly to the next model context; Heart does not invent an extra `tool_result(error)` envelope.
ReAct persists its iteration count in the Checkpoint and restores it on a rebuilt Agent. The Planner, plan tasks, and final aggregation model share the same budget, and successful Tools are not replayed when an exhausted run is restored.

SubAgents are already-built Agents passed through `.subagents(...)`. Team members are fixed at build time; dynamic member creation is outside the current scope. See [`agent_live_subagent.rs`](../examples/agent_live_subagent.rs) and [`agent_live_team.rs`](../examples/agent_live_team.rs).

---

## Input, Message, and Event

Business input is `agent::Input`, not model `Messages`:

```rust
let input = halo::agent::Input {
    metadata: serde_json::Map::from_iter([
        ("location".into(), "Beijing".into()),
        ("language".into(), "en-US".into()),
    ]),
    payload: vec![halo::agent::Payload::text("What is the weather?")],
};
```

`metadata` is optional request context such as language, location, channel, or tenant information. Runtime identity comes from the explicit `session_id` and `chat_id` arguments. `Payload.type` may be `text`, `image`, `audio`, `file`, or `json`; the corresponding value is in `data`, with an optional sibling `mime_type`. Model media uses `data.source.kind/value` without a nested MIME field; `base64` values contain raw Base64 and the Provider Adapter assembles the wire-specific Data URL or binary field. Runtime projects the envelope into model `Messages`.

`Input` represents one logical User turn for the current request. It may contain several ordered Payload items, but it is not the complete conversation history. Runtime loads history through the configured `Memory` or `Checkpoint` scope identified by `session_id` and `chat_id`, then adds the current input to the model context. Heart does not infer the current input from an arbitrary `Messages` collection or silently choose its last User message.

Media limits are checked by the caller and the selected Provider adapter. A `url` is passed through as a remote reference. Heart does not download, cache, or clean up media from `Message`, Runtime, or Checkpoint. A `base64` source contains raw Base64 and is shaped for the provider only at the adapter boundary. Size, format, and resource lifetime remain caller/provider concerns, with no global binary-stream or media-lifecycle field.

Each `Message` contains `role`, `parts`, `values`, `metadata`, and optional `usage`. The common roles are `system`, `developer`, `user`, `assistant`, `tool`, and `function`. Provider-specific reasoning is normalized to a `parts` item with `type = "think"`; normal output uses `type = "text"`.

All stream-capable layers use the shared event:

```rust
pub enum Event {
    Delta { message: Message },
    Complete {
        message: Message,
        usage: Option<model::token::Usage>,
        finish_reason: Option<String>,
    },
}
```

`Delta` is observation only. `Complete` is the complete delivery for one model or runtime call. Do not reconstruct a fake complete message from an interrupted delta stream.

A single Agent run may emit multiple `Complete` events. Each one closes one model call or
tool stage. The run is finished only when the event stream closes or the final terminal event
is delivered. Do not close the stream after the first `Complete`, or later model calls, tool
results, or waiting feedback can be lost.

---

## Checkpoint and recovery

Checkpoint stores the complete Runtime State as JSON. It is separate from Chat history and Memory; OpenTelemetry Trace is only an observability projection. The contract is asynchronous `save`, `load`, `delete`, and `validate_state`.

```rust
let checkpoint_root = std::env::var("HEART_CHECKPOINT_DIR")
    .unwrap_or_else(|_| "./heart-checkpoints".into());
let checkpoint = std::sync::Arc::new(
    halo::agent::core::checkpoint::file::File::new(checkpoint_root)?,
);
let workflow = halo::agent::workflow::with_compile(workflow_builder()?.compile()?)
    .with_checkpoint(checkpoint.clone())
    .with_id_fn(next_exec_id);
let mut events = workflow
    .run(Cancellation::new(), session_id, chat_id, Input::default(), true)
    .await?;
while let Some(event) = events.next().await {
    handle(event?);
}
drop(events);

// On a rebuilt Workflow, run loads the checkpoint for session_id and chat_id.
let restored = halo::agent::workflow::with_compile(workflow_builder()?.compile()?)
    .with_checkpoint(checkpoint)
    .with_id_fn(next_exec_id);
let resumed = restored
    .run(Cancellation::new(), session_id, chat_id, Input::default(), true)
    .await?;
```

Restore uses the same compiled definition and version, then loads the saved scene. Runtime reads saved facts instead of inferring success from a missing or present output. Waiting queues, attempts, failures, and completed nodes remain part of the State.

This Version validates only the current Workflow definition. Heart does not record a separate execution-code version for Rust Nodes, Providers, Tools, or Agents, and it does not promise that a Checkpoint from an older deployment can be resumed by a newer deployment. Applications use new runtime identities for new runs and decide whether historical conversations or old Checkpoints should be ignored, deleted, or retained. There is no cross-deployment compatibility layer.

The example uses the local File backend, so the current Runtime State remains available after a
process restart. No configured Checkpoint means no cross-process recovery. [`checkpoint.rs`](../examples/checkpoint.rs) is the complete example.

---

## Workflow graph and execution

Configure the Workflow clock before running with `.system_time(|| jiff::Zoned::now().to_string())`. A new run samples the clock once and stores `system_time` in the initial `Message.values`. Nodes can bind this field from `START`. The default clock uses `jiff::Zoned::now()`. The Workflow clock overrides a same-named field in the initial JSON. Checkpoint recovery uses the saved time. Node input and output schemas skip this field while nodes can still read it from the Message. Each embedded Agent uses its own configured clock when assembling model requests.

Ordinary async functions can be added directly as nodes. Every Node receives and returns a complete `Message`.

```rust
use halo::agent::workflow::graph::{START, END};
use halo::agent::{Cancellation, Error, Message};

let mut builder = halo::agent::workflow::builder::new("example");
builder.add_node("answer", |mut message: Message, _: Cancellation| async move {
    message.values.insert("answer".into(), "done".into());
    Ok::<_, Error>(message)
})?;
builder.add_edge(START, "answer")?;
builder.add_edge("answer", END)?;
let workflow = halo::agent::workflow::with_compile(builder.compile()?)
    .with_id_fn(next_exec_id);
```

Relations are explicit:

```rust
builder.add_edge(START, "a")?;
builder.add_join_edge(["b", "c"], "merge")?;
builder.add_conditional_edges(
    "route",
    |messages| async move { route(messages).await },
    ["b", "c"],
)?;
builder.add_fan_out_edges("split", "worker")?;
builder.add_loop_edge(
    "retry",
    "work",
    |messages| async move { should_retry(messages).await },
)?;
```

An ordinary edge activates after a successful source; a Join edge waits for all listed sources. `add_join_edge` only declares that relation between existing nodes; it does not create a Join node. Conditional routes must select a declared target. Fan-out branches can run concurrently. `START` and `END` are graph boundary endpoints. `add_agent_node` embeds a built Agent; `add_graph_node` embeds a compiled subgraph with an explicit boundary.

Condition and loop callbacks are asynchronous. Each callback receives the complete `Messages` produced by the source node and must return its decision without mutating Workflow State. The runtime awaits the callback before committing the selected edge.

Run and observe the shared event stream:

```rust
let input = halo::agent::Input {
    metadata: serde_json::Map::from_iter([("location".into(), serde_json::json!("Tianshui"))]),
    payload: vec![halo::agent::Payload::text("Continue planning the Tianshui trip")],
};
let stream = true;
let mut events = workflow
    .run(Cancellation::new(), 2001, 3002, input, stream)
    .await?;
while let Some(event) = futures_util::StreamExt::next(&mut events).await {
    println!("{:?}", event?);
}
```

`Workflow.run` returns an owned run handle that implements the Event Stream and exposes `run.state()` as a read-only copy of the current in-memory Workflow State. The stream does not borrow the reusable configuration, so it can be moved directly into an independent Tokio task. The stream and State are separate observation paths. Each chat owns its own State. `run.state()` is available while the Workflow runs or waits. Once it settles, inspect saved State through the configured `Checkpoint::load`. The Run releases State at closeout, even when the application still holds its handle.

When a regular Node returns `Signal::Wait`, inspect its wait through `run.state()` and submit feedback with
`run.reply(cancellation, input)`. The Workflow shares one FIFO across regular Nodes and embedded Agents.
The Node receives a complete `Message` and continues its original Attempt. Checkpoint recovery preserves the order and any saved reply.
If Checkpoint fails to save a reply, the Event Stream returns the storage error and preserves the waiting state and FIFO order.
Once storage is available, call `workflow.run` with the same session and chat IDs and submit through the new Run handle.
A closed handle returns `NOT_FOUND`.

Each emitted `Complete.message.values` carries that call's or node's structured data. Use `run.state()` to inspect the overall execution.

Workflow and Agent use the same public `Input` type. Workflow performs one internal initial projection: text and media payloads are appended to the `parts` of the current `Message` inside the initial `Messages`, while a `json` payload whose `data` is an object is merged into that `Message.values`. Ordinary Nodes read those fields through `attrs.input`, and Node results continue to live in each output message's `values`. No Workflow-specific input type is added, and `metadata` is not copied into Node business fields.

When configured, Checkpoint saves the Workflow's terminal State. If that write fails, the stream yields the storage error. In the same process, call `run` again with the same session and chat IDs to retry only the write. After a restart, recovery uses the actual saved Checkpoint.

A new `Workflow.run` uses the requested `stream` mode. Recovery uses the mode saved in Checkpoint. `true` delivers
`Delta` and `Complete`. `false` filters out `Delta`. Both modes deliver errors. Workflow State contains graph, node
status, executions, attempts, values, waiting items, and recovery data. The compiled graph is immutable;
each `run(cancellation, session_id, chat_id, ...)` owns one mutable State for exactly that identity.

---

## Framework comparison and DSL

Heart takes useful boundaries from LangGraph (`START/END`, conditional edges, subgraphs, checkpoint), Eino (component contracts and graph composition), and AgentScope (tool composition, Workspace, Permission, Plan, and Harness composition). Their DSLs are not copied into Runtime State.

An external Dify, Coze, or application DSL should be translated at the outer boundary:

```text
DSL JSON -> agent::workflow::from_dsl parse, validate, and normalize
         -> Core binds Core components
         -> Runtime binds Agent, Workflow, and Compile executors
         -> Builder::compile() -> Runtime
```

Applications provide static execution configuration during initialization; each request only supplies DSL and business input. Unknown functions, tools, Agents, or subgraphs must fail at binding/plan submission. Heart does not add a public registration table or dynamic runtime capability lookup. A2A/AG-UI/JSON-RPC/SSE adapters live at the protocol/HTTP layer and convert existing Events.

Native DSL relation arrays use explicit names: `edges` for ordinary edges and
`join_edges` for Join edges. A `join_edges` entry references existing source
and target nodes; it never declares a Join node.

Page-authored function nodes are created by Core from the DSL and then used like ordinary Nodes. Heart does not look up a local function by `name`, and the DSL does not contain a local path or closure:

```rust
use halo::agent::core::sandbox::{Config, Local};
use halo::agent::workflow::dsl::parse;
use serde_json::json;

let value = json!({
    "version": 2,
    "definition_id": "reload-flow",
    "nodes": {
        "reload": {
            "type": "function",
            "name": "reload",
            "config": {
                "language": "python",
                "entry": "reload",
                "source": "def reload(input): return {'value': input['value'] + 1}"
            },
            "schema": {
                "input": {"type": "object", "required": ["value"]},
                "output": {"type": "object", "required": ["value"]}
            }
        }
    },
    "edges": [
        {"from": "START", "to": "reload"},
        {"from": "reload", "to": "END"}
    ]
});
parse(&value)?;
let mut builder = halo::agent::workflow::from_dsl(value)?;
builder.bind_code("reload", halo::agent::core::sandbox::Local::new(
    halo::agent::core::sandbox::Config::default(),
)?)?;
let workflow = halo::agent::workflow::with_compile(builder.compile()?)
    .with_id_fn(next_exec_id);
```

`from_dsl` returns a Builder, preserving the DSL Schema in the Definition. Bind the concrete capability with `bind_node`, `bind_agent`, `bind_tool`, or `bind_code`.

Use `bind_node`, `bind_agent`, `bind_tool`, `bind_graph`, `bind_condition`, and `bind_loop` for Rust Nodes, Agents, tool Nodes, child Workflows, and application-owned route functions. The DSL describes the static graph; an unbound node, condition, or loop fails during `compile` instead of failing halfway through a run.

---

## Fixed usage rules

- Use `halo::agent` as the public entry; do not use compatibility `halo::core::agent`.
- Use `chat_id` for the top-level execution identity.
- Use `agent::Input` for business input and `model::chat::Request` for provider calls.
- Treat `Delta` as live observation and `Complete` as complete delivery.
- Normalize model reasoning to `think` items in `Message.parts`.
- Return tool errors directly to the next model context; do not add a second error envelope.
- Keep Tool hooks together; Runtime/middleware owns retry and execution state.
- Keep Checkpoint (recovery scene), Memory (history/long-term records), and Chat (external close) separate; OpenTelemetry Trace is observability only and does not add another short-memory record.
- Unconfigured capabilities are absent; Heart does not silently create a model, database, Sandbox, MCP, or Memory.
- Public async contracts use native Rust async functions.

---

## Current limits

The current Alpha does not promise a complete OCR/layout parser suite, provider TTS/multimodal extensions outside the current capability matrix, Daemon heartbeats/schedules and a full distributed task queue, an application DSL editor, or dynamic Team member creation. Server exposes unfinished-task discovery and Checkpoint recovery hooks; process supervision remains an application or upper-level Daemon responsibility. These are extension/application concerns and do not prevent custom implementations of the public contracts.

---

## Component reference

Provider initialization and model binding are separate:

```rust
let provider = halo::agent::core::provider::vllm::Vllm::builder()
    .base_url(std::env::var("HEART_VLLM_BASE_URL")?)
    .api_key(std::env::var("HEART_VLLM_API_KEY")?)
    .build()?;
let chat = provider.chat(halo::agent::model::chat::Config::new("model"))?;
```

The Builder is the application-facing Provider setup. It keeps the endpoint,
API key, and timeout together while Provider and model binding stay separate.
The lower-level `Config` and `new` constructor remain available for adapters
that deserialize configuration themselves.

Before dispatch, a Chat request must contain a leading `system` message and at least one non-empty `user` message. Later `assistant`, `tool`, and `function` messages may follow. Agents use a default system instruction when no custom prompt is configured. Direct Provider calls must supply both roles themselves.

Available provider implementations include DeepSeek, VLLM/OpenAI-compatible, OpenAI, Gemini, and Zhipu. Tool definitions must have an object-root parameter schema. `before` may validate or fill arguments; `after` may mutate the result Message; `eval` may return business feedback.

A Tool that succeeds with media still returns the shared `Message`. Tool media is limited to `image` and `audio`, using either an `http/https` URL or a raw Base64 `data.source` value. Direct binary streams, resource IDs, and `video` results are rejected. Tool execution failures remain direct `Error` values.

The DeepSeek Chat adapter converts Tool images into model-readable image content blocks. Whether Tool audio can enter model context remains Provider-specific and returns `UNSUPPORTED` when unavailable.

OpenAI-compatible providers also expose the first multimodal scope, with image input and text output. ASR uses the separate `model::asr` contract, while audio input and transcript output still use the shared `Part`, `Event`, and `Message` shapes. Gemini provides the first concrete ASR adapter through its audio-capable model endpoint:

```rust,no_run
use halo::agent::model::multimodal::{self, Multimodal as _};
use halo::agent::core::provider::openai::OpenAI;

let provider = OpenAI::builder()
    .base_url(std::env::var("HEART_MULTIMODAL_BASE_URL")?)
    .api_key(std::env::var("HEART_MULTIMODAL_API_KEY")?)
    .build()?;
let model = provider.multimodal(multimodal::Config::new(
    std::env::var("HEART_MULTIMODAL_MODEL")?,
))?;
let events = model
    .stream(multimodal::Request {
        messages,
        modalities: vec!["text".into()],
        stream: true,
        ..multimodal::Request::default()
    })
    .await?;
```

Images, audio, video, and files use the existing `Part` and `data.source` shape. Gemini accepts image/audio/video/document input and audio output in its multimodal adapter, and returns transcript text through `model::asr`. DeepSeek-V4.1-Flash accepts image and file input through its Chat adapter. Generic OpenAI-compatible adapters currently accept images and text output only. See [`provider_multimodal.rs`](../examples/provider_multimodal.rs), [`provider_gemini_asr.rs`](../examples/provider_gemini_asr.rs), and [`provider_deepseek_vision.rs`](../examples/provider_deepseek_vision.rs).

Provider boundaries are validated by each adapter. Applications do not configure a separate capability object:

| Provider | Input | Output | Other support |
| --- | --- | --- | --- |
| DeepSeek | text, image, file | text, think | Tool and structured output are adapter-validated |
| Gemini | text, image, audio, video, file | text, transcript text through ASR, audio | `turn_id` continuation and TTS |
| VLLM/OpenAI-compatible | text, image depending on the model | text | Tool and structured output |
| Zhipu | Embed input | vector | No Chat multimodal endpoint |

Requests outside an adapter's supported range return `UNSUPPORTED`. Heart does not silently convert them to text or fabricate success.

For a plain async Rust function, `#[halo::tool]` generates an adapter for the existing Tool contract:

```rust
use halo::agent::Cancellation;
use halo::agent::Error;

#[halo::tool(description = "Look up the weather for a city")]
async fn get_weather(
    location: String,
    cancellation: &Cancellation,
) -> Result<String, Error> {
    if cancellation.is_cancelled() {
        return Err(Error::new("CANCELLED", "weather request cancelled"));
    }
    Ok(format!("{location} is sunny at 26°C."))
}

let agent = halo::agent::chat()
    .model(chat)
    .tools(get_weather())
    .build()?;
```

The macro derives `ToolDefinition.parameters` from the function arguments, uses the function name as the default tool name, and requires an explicit `description`. A serializable return value is converted to the existing `Message::function(...)`; the function may also return `Message` directly. This does not expose ordinary `Function` values to the model and does not add `ToolContext`, `tool::Output`, or a `tool_result` envelope. Use an explicit `halo::agent::tool::Tool` implementation for stateful methods, closures, or custom `before/after/eval` hooks.

Workspace selects local or server data sources. Local uses local files; server uses the configured database/remote store. Skills can be discovered by the Workspace loader; MCP connections and discovery should complete before Agent construction.

Prompt templates render messages and named history variables. Memory has one configuration entry. A single backend can provide both short Session/Chat and long memory, or short and long can use different backends. For one backend:

```rust
let memory = halo::agent::memory::Config::new(
    halo::agent::core::memory::Memory::new(),
)
.with_scopes(["user", "agent"]);
```

For a Redis short-memory backend and an Elasticsearch long-memory backend, compose them once and pass the result to `.memory(...)`:

```rust
let memory = halo::agent::memory::Config::separate(short_store, long_store)
    .with_scopes(["user", "agent"])
    .with_compression(compressor)
    .with_extractor(extractor)
    .with_id_fn(next_id);
```

`short_store` implements `memory::short::Store` and `long_store` implements `memory::long::Store`. Recall means retrieving long-memory records by keyword, vector, or a combination of both. Vector and hybrid recall are capabilities of the long backend. A backend that does not provide them returns `UNSUPPORTED`. `model::embed::Embed` remains an independent component that creates vectors before the runtime writes them to long memory. Checkpoint, Sandbox, Document, Search, Embed, Permission, and Middleware are all independent contracts with optional concrete Core implementations. See [`component_contracts.rs`](../examples/component_contracts.rs).

`core::sandbox::Local` executes explicit argv commands on the host. It inherits the
application environment, working directory, permissions, and external side effects;
it is not a security boundary and is intended only for trusted work. Page-authored
code or other untrusted input must not be run with `Local`. When process, resource,
or network isolation is required, the application should configure
`core::sandbox::docker::Docker` or a server-side Workspace/Worker. Docker images must be
prepared by the application; Heart never pulls an image or falls back to host execution.

### AgentScope-style Harness console

This example follows the real structure of AgentScope's `examples/console/main.py`
using Heart's contracts: DeepSeek provides the model, `core::workspace::Local`
provides filesystem tools, and Harness composes Permission, short/long Memory,
concurrency, and iteration limits. Read/search operations are allowed while write,
delete, and execute operations produce a
real Permission `Ask`; the terminal answers `y` or `n`, then `agent.reply(...)`
continues the same run.

```bash
DEEPSEEK_API_KEY=... \\
DEEPSEEK_MODEL=deepseek-flash \\
HEART_WORKDIR=./.heart \\
cargo run --example console_harness
```

Enter `exit` or `quit` to leave. The example does not fake tool results or create a
second Harness execution loop. See [`console_harness.rs`](../examples/console_harness.rs).

### Durable Harness Goal

The Goal contract is optional and separate from Runtime Checkpoint and Memory.
Pass the same `.heart` root to the local Workspace and the Goal backend. The
Goal backend creates its own `workspace/goal` directory below that root:

```rust,no_run
let root = "./.heart";
std::fs::create_dir_all(root)?;
let workspace = halo::agent::core::workspace::Local::new(root)?;
let store = halo::agent::core::goal::File::new(root)?;
let goal = halo::agent::goal::Goal {
    objective: "finish the report".into(),
    status: halo::agent::goal::Status::Active,
    created_time: 1,
    updated_time: 1,
};
store
    .update(1001, goal, &halo::agent::Cancellation::new())
    .await?;
let agent = halo::harness::builder()
    .model(chat)
    .workspace(workspace)
    .goal(store)
    .build()?;
```

Each Goal update creates one new version and keeps the previous JSON snapshot
under `.heart/workspace/goal`. The state map has one current Goal per
`chat_id`. The model adapter reloads the latest Goal before each request, so a
later request sees the newest context without a second execution loop. The
history snapshots are the only Goal revision record. `halo::agent::goal::Store`
is the persistence contract. `core::goal::File` is the default file-backed
implementation, while `core::goal::Memory` is available for single-process
use and tests. A Redis or database backend can implement the same contract
without changing Harness or Runtime code. Harness does not expose a Goal
rollback operation. Correct a Goal through the configured Store; starting a
conversation from an earlier Chat message is a separate Chat-history
operation.

Runtime recovery is configured separately with the local File Checkpoint:

```rust,no_run
let checkpoint = halo::agent::core::checkpoint::file::File::new("./heart-checkpoints")?;
let agent = halo::harness::builder()
    .model(chat)
    .goal(halo::agent::core::goal::File::new("./.heart")?)
    .checkpoint(checkpoint)
    .build()?;
```

---

## Short/long memory and persistence

Short memory consists of Session and Chat. Session aggregates a stable conversation thread; Chat stores one external input and final Assistant Message. Full runtime State belongs to Checkpoint. `runtime::trace` is optional OpenTelemetry observability, not another short-memory record.

Long memory uses fixed types such as `summary`, `fact`, and `preference`, with `id`, owner IDs, `from/to`, `content`, version, timestamps, and optional metadata. The application calls `model::embed` first if it wants vectors; storage receives text and an optional vector and never owns an Embed instance.

Compression is enabled only by configuring a compressor. It is checked on a user-triggered request and runs in the background. The threshold uses Chat usage after the current summary coverage; the current summary is replaced, not accumulated as a second summary.

---

## Testing and publishing

```bash
cargo fmt --check
cargo check --all-targets
cargo test --lib --no-fail-fast
cargo clippy --lib --all-features -- -D warnings
```

Provider/MCP/ES/Sandbox acceptance tests read environment variables and should use real services. Deterministic local tests validate contracts and state transitions; they are not model acceptance tests. Before publishing, run `cargo package --allow-dirty` and `cargo publish --dry-run`.

The OpenAI-compatible multimodal acceptance additionally requires `HEART_MULTIMODAL_BASE_URL`,
`HEART_MULTIMODAL_API_KEY`, `HEART_MULTIMODAL_MODEL`, and a real image URL or Data URL. The
configured model must support vision input.

`bash scripts/test-real.sh` reads the Git-ignored `.env` and distinguishes three
outcomes: missing required variables exits non-zero, a failing real test keeps a
non-zero status, and an unconfigured optional backend is reported as `SKIP` and
included in the final summary. The script never prints secrets.

Real acceptance matrix:

| Capability | Required environment or resource | Covered tests |
| --- | --- | --- |
| DeepSeek | `DEEPSEEK_API_KEY`; optional `DEEPSEEK_BASE_URL`, `DEEPSEEK_MODEL` | Chat, Agent, Workflow, Memory, A2A |
| DeepSeek vision/files | `DEEPSEEK_API_KEY`, `DEEPSEEK_TEST_IMAGE_DATA_URL` | Real image and file input |
| VLLM/OpenAI-compatible | `HEART_VLLM_BASE_URL`, `HEART_VLLM_API_KEY`, `HEART_VLLM_MODEL` | Provider, Chat/ReAct, Team, Workflow |
| Zhipu Embedding | `HEART_EMBED_API_KEY`; optional `HEART_EMBED_BASE_URL`, `HEART_EMBED_MODEL` | Vector Memory, Semantic Chunker |
| OpenAI Embedding | `OPENAI_API_KEY`; optional `OPENAI_BASE_URL`, `OPENAI_MODEL` | OpenAI Embedding |
| Gemini TTS/multimodal/ASR | `GEMINI_API_KEY`; media acceptance additionally needs `GEMINI_TEST_IMAGE_DATA_URL`, `GEMINI_TEST_AUDIO_DATA_URL` or `GEMINI_TEST_VIDEO_DATA_URL` | TTS, image/audio/video/document input, audio output, transcription |
| Elasticsearch Workspace | `HEART_ES_URL`, an isolated `HEART_ES_TEST_INDEX`; optional `HEART_ES_API_KEY`, `HEART_ES_PIPELINE_TEST_INDEX` | Workspace/ES Harness |
| Docker Workspace | Existing `HEART_WORKSPACE_TEST_IMAGE` and an available Docker daemon | Container, mount, cancellation |
| MCP | The tests start real protocol-speaking service processes from the repository | HTTP MCP, stdio MCP |

`cargo test --all-targets` runs deterministic tests by default. Tests marked
`ignored` for real backends are not counted as passing; use the script above for
live acceptance.

---

## Compression and A2A

Compression creates the current Session summary without rewriting original Chats. It reads Chats after the covered range, uses their recorded input/output usage, and records the compression call usage for display. The active request is not replaced in the middle of a run; later requests use the new summary plus uncovered Chats.

Once background compression starts, it uses its own cancellation handle. Cancelling the foreground Agent request ends that request without cancelling compression already in progress. A compressor or compression Middleware failure leaves original Chats unchanged, and saved progress is retried on a later request. If the process exits, unsaved temporary work is discarded, while the next request rechecks the latest Session and resumes any saved progress.

A2A maps remote `context_id` to the application's `session_id`, converts Agent Events to JSON-RPC/SSE, and sends user replies back through `reply`. It is a protocol adapter, not another Runtime.

---

## Server and HTTP

The Axum binding exposes JSON-RPC methods such as `message/send`, `message/stream`, `tasks/get`, `tasks/cancel`, and `tasks/resubscribe`. SSE is a transport for the existing Event stream.

```rust
let service = std::sync::Arc::new(halo::agent::server::a2a::Service::with_store(agent, store));
let router = halo::agent::server::axum::router(service);
let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
axum::serve(listener, router).await?;
```

The external Task Store is a projection. Agent/Workflow Runtime remains the source of execution truth and the HTTP layer does not duplicate State or waiting logic.
For process reattachment, call `service.pending()` and then
`service.recover_pending()` from the application's upper-level process owner.
The recovery hook only recreates the Server driver; the Agent's configured
Checkpoint remains the source of Runtime State and waiting facts. The default
in-memory Task Store is process-local, so cross-process recovery requires a
persistent `server::task::Store` implementation.

## DingTalk channel

The DingTalk adapter uses Stream mode for inbound bot messages. The current version accepts ordinary DingTalk text messages only; images, rich text, audio, and files are rejected instead of being silently flattened into text. The adapter parses and deduplicates platform messages, then delegates the Heart `Input` to an application handler. The handler can bind an Agent, Workflow, or Harness.

```rust,no_run
use halo::agent::{Cancellation, Error};
use halo::agent::channels::dingtalk;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let channel = dingtalk::Channel::new(
        dingtalk::Config::new(
            std::env::var("DINGTALK_CLIENT_ID").unwrap(),
            std::env::var("DINGTALK_CLIENT_SECRET").unwrap(),
        ),
        |inbound: dingtalk::Inbound, reply: dingtalk::Reply| async move {
            let _ = inbound.input;
            reply.text("Message received").await
        },
    )?;
    channel.start().await
}
```

See [`channel_dingtalk.rs`](../examples/channel_dingtalk.rs) for a live DeepSeek Agent example. `Inbound::input` uses Heart's shared `agent::Input`, while `Reply::events` consumes the shared `Event` stream and sends visible Assistant text on `Complete`. The application supplies `chat_id` and `session_id`, then passes `chat_id` explicitly to `reply`. The channel does not duplicate Runtime State or Checkpoint data.

## Feishu channel

The Feishu adapter uses the application WebSocket connection and the `im.message.receive_v1` event. The current version accepts ordinary text messages only; images, rich text, audio, and files are ignored instead of being silently flattened into text. The channel handles event conversion, process-local deduplication, and replies, while the application handler binds the input to an Agent, Workflow, or Harness.

The first build of the Feishu SDK requires the Protocol Buffers compiler `protoc` on the host. On macOS, run `brew install protobuf`; CI should put `protoc` on `PATH` or set `PROTOC`.

```rust,no_run
use halo::agent::channels::feishu;
use halo::agent::Error;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let channel = feishu::Channel::new(
        feishu::Config::new(
            std::env::var("FEISHU_APP_ID").unwrap(),
            std::env::var("FEISHU_APP_SECRET").unwrap(),
        ),
        |inbound: feishu::Inbound, reply: feishu::Reply| async move {
            let _ = inbound.input;
            reply.text("Message received").await
        },
    )?;
    channel.start().await
}
```

See [`channel_feishu.rs`](../examples/channel_feishu.rs) for a live DeepSeek Agent example. `Inbound::input` uses Heart's shared `agent::Input`, while `Reply::events` consumes the shared `Event` stream and sends visible Assistant text on `Complete`. The application supplies `chat_id` and `session_id`, then passes `chat_id` explicitly to `reply`. The channel does not duplicate Runtime State or Checkpoint data.

---

## Team and multi-Agent

Team members are selected during construction. A Leader routes work to fixed members; members execute with their own Agent state and results return through the Team event stream. Dynamic member creation is not part of the current boundary.

```rust
let researcher = halo::agent::react()
    .model(research_chat)
    .tools(vec![search_tool])
    .build()?;
let writer = halo::agent::chat()
    .model(writer_chat)
    .build()?;
let team = halo::agent::team()
    .leader(halo::agent::react().model(leader_chat))
    .member(halo::agent::SubAgent::new("researcher", researcher)?)
    .member(halo::agent::SubAgent::new("writer", writer)?)
    .handoff("leader", "writer")
    .build()?;
```

See [`agent_live_team.rs`](../examples/agent_live_team.rs) and [`agent_live_three_subagents.rs`](../examples/agent_live_three_subagents.rs).

`team_assign` is delegation: the member result returns to the Leader, which continues reasoning. `handoff` transfers control: the Leader does not resume after handing the task to a declared member, and the member's final Assistant Message becomes the run's final `Complete` with `finish_reason = "handoff"`. Targets are fixed at build time and the model can choose only from the declared targets; a model response cannot mix Handoff with other calls. If the member enters `waiting`, the run waits and resumes through the existing `reply` and Checkpoint rules.

Checkpoint stores runtime facts rather than an arbitrary Rust Tool Future. A Tool with no committed business result may re-enter its method during recovery, while reusing the saved question and feedback; completed business results are not submitted twice, and external side effects should remain idempotent at the Tool boundary.

See [`agent_live_handoff.rs`](../examples/agent_live_handoff.rs) for a complete live VLLM example covering the Leader, fixed member, Handoff declaration, real model call, and terminal event.

## Example index

- [`agent_live_deepseek.rs`](../examples/agent_live_deepseek.rs): real DeepSeek Chat Completions.
- [`agent_live_tool.rs`](../examples/agent_live_tool.rs): real VLLM plus a real local tool.
- [`agent_memory.rs`](../examples/agent_memory.rs): Agent and Memory.
- [`agent_permission.rs`](../examples/agent_permission.rs): Permission.
- [`agent_live_handoff.rs`](../examples/agent_live_handoff.rs): live Team Handoff.
- [`workflow_events.rs`](../examples/workflow_events.rs): Workflow events and State.
- [`checkpoint.rs`](../examples/checkpoint.rs): save and restore.
- [`component_contracts.rs`](../examples/component_contracts.rs): low-level contracts.
- [`tool_macro.rs`](../examples/tool_macro.rs): `#[halo::tool]` functional Tool adapter.
- [`provider_deepseek.rs`](../examples/provider_deepseek.rs): DeepSeek provider.
- [`provider_deepseek_vision.rs`](../examples/provider_deepseek_vision.rs): DeepSeek-V4.1-Flash image input through the shared Chat contract.
- [`provider_vllm.rs`](../examples/provider_vllm.rs): VLLM provider.
- [`provider_multimodal.rs`](../examples/provider_multimodal.rs): OpenAI-compatible image input and text output.
- [`real_weather_agent.rs`](../examples/real_weather_agent.rs): a real DeepSeek + Open-Meteo weather agent.
- [`console_harness.rs`](../examples/console_harness.rs): an AgentScope-console-style live Harness session.
- [`channel_dingtalk.rs`](../examples/channel_dingtalk.rs): DingTalk Stream channel with a live DeepSeek Agent.
- [`channel_feishu.rs`](../examples/channel_feishu.rs): Feishu WebSocket channel with a live DeepSeek Agent.
