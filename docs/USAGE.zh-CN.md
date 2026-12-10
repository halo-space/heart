# Heart 使用手册

Heart 是一个 Rust Agent/Workflow 执行库。它提供模型、工具、MCP、Skill、Workspace、Memory、Checkpoint、压缩、权限、文档和协议适配能力；应用可以把这些能力嵌入自己的产品，运行时负责现场、状态、事件和恢复，Server 层负责按需提供 HTTP 接入。

当前版本是 Alpha `0.1.x`，要求 Rust `1.99.1` 或更高版本。Cargo 包名是 `halo-agent`，Rust 导入名是 `halo`。

完整可运行示例在 [`examples/`](../examples/)；本手册只展示最小代码，遇到参数细节应直接运行对应示例。

---

## 架构和安装

### 0.1 分层

Heart 的单 crate 分层固定为：

```text
components  -> 公共契约和数据结构
core        -> 组件的具体实现
runtime     -> Agent/Workflow 的状态、图和异步执行
harness     -> 高阶组合，如历史、压缩、权限和生命周期
server      -> HTTP、A2A、JSON-RPC、SSE 和 Webhook 外层绑定
```

Agent 和 Workflow 从 `halo::agent` 进入，Harness 使用独立的 `halo::harness` 入口：

```rust
use halo::agent::{self, Agent, Cancellation, Error, Input, Payload};
```

不要从 `halo::core::agent` 或内部 `runtime` 路径接入 Agent。`core` 是实现层，`runtime` 是执行层；应用通过 `halo::agent::chat()`、`halo::agent::react()` 和 `halo::agent::workflow` 使用它们。

公共契约和配置使用 `halo::agent::*`。具体实现统一使用
`halo::agent::core::*`，例如模型 Provider 使用
`halo::agent::core::provider::deepseek::DeepSeek`。不再提供重复的
`halo::agent::provider` 入口。

### 0.2 添加依赖

```toml
[dependencies]
halo-agent = "0.1"
futures-util = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

项目要求 Rust `1.99.1`：

```bash
rustup override set 1.99.1
cargo check
```

### 0.3 真实模型的环境变量

密钥只通过环境变量传入，不写入源码和 README：

```bash
export DEEPSEEK_API_KEY='...'
export DEEPSEEK_BASE_URL='https://api.deepseek.com'
export DEEPSEEK_MODEL='deepseek-flash'

# VLLM/OpenAI-compatible 服务
export HEART_VLLM_BASE_URL='http://127.0.0.1:8000/v1'
export HEART_VLLM_API_KEY='...'
export HEART_VLLM_MODEL='Qwen3.5-122B-A10B'
```

真实 Provider 示例：[`provider_deepseek.rs`](../examples/provider_deepseek.rs)、[`provider_vllm.rs`](../examples/provider_vllm.rs)。

---

## 第一次运行

一次最小的真实 Chat Agent 由四步组成：创建 Provider、绑定 Chat、构建 Agent、消费事件流。

```rust
use futures_util::StreamExt;
use halo::agent::{self, Agent, Cancellation, Error, Input, Payload};
use halo::agent::event::Event;
use halo::agent::model::chat;
use halo::agent::core::provider::deepseek::DeepSeek;
#[tokio::main]
async fn main() -> Result<(), Error> {
    let provider = DeepSeek::builder()
        .base_url(std::env::var("DEEPSEEK_BASE_URL").unwrap_or_else(|_| "https://api.deepseek.com".into()))
        .api_key(std::env::var("DEEPSEEK_API_KEY").map_err(|_| Error::new("AUTHENTICATION", "DEEPSEEK_API_KEY is required"))?)
        .build()?;
    let chat = provider.chat(chat::Config::new(
        std::env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-flash".into()),
    ))?;
    let agent = agent::chat().model(chat).build()?;
    let input = Input {
        metadata: Default::default(),
        payload: vec![Payload::text("用一句话介绍 Heart")],
    };
    let mut events = agent.run(Cancellation::new(), 2001, 1001, input, true).await?;
    while let Some(event) = events.next().await {
        match event? {
            Event::Delta { message } => println!("delta: {message:?}"),
            Event::Complete { message, usage, .. } => println!("complete: {message:?}, usage={usage:?}"),
        }
    }
    Ok(())
}
```

`run(cancellation, session_id, chat_id, input, stream)` 返回本次运行的拥有式句柄。句柄本身实现统一事件流，并通过 `run.state()` 提供当前运行中的只读 State；`stream = true` 让调用方看到 `Delta` 和 `Complete`，`stream = false` 只交付每次完整的 `Complete`。Agent 不是守护进程：一次 `run` 有明确开始和结束，等待人工反馈时通过 `reply` 恢复。

Workflow 的最小示例见 [第 06–08 章](#06-08-workflow图和执行关系) 和 [`workflow_events.rs`](../examples/workflow_events.rs)。

---

## Runtime：运行现场

### 2.1 身份

一次顶层执行显式接收应用提供的 `session_id` 和 `chat_id`。`session_id` 标识会话范围，`chat_id` 标识本次对话运行，二者由 Runtime 写入内部状态、Checkpoint 和事件关联字段；组件不会替应用生成业务 ID。需要生成新执行 ID 时，通过 Builder 的 `with_id_fn(|| i64)` 传入应用函数。该函数可以是带状态的线程安全闭包。

```rust
let agent = agent::react()
    .model(chat)
    .with_id_fn(|| next_id())
    .build()?;
```

`Cancellation` 是一次调用的取消范围。每次独立 `run` 创建新的实例；把 clone 传给同一执行的并发工作，不要在多个独立运行之间复用。

Agent 和 Workflow 都提供可复用的执行配置。一个配置可以服务多个
`session_id`/`chat_id`，但每次调用都会创建独立的运行现场。State、waiting、事件和 Checkpoint
事实都属于对应的 Run，不会在多个 Chat 之间共享。Workflow Runtime 只在进程内暂存这些独立现场，
按 `(session_id, chat_id)` 隔离，进程重启后以 Checkpoint 为准。这个内部槽位不是公开 Registry，
也不会让一个 Chat 读取另一个 Chat 的 State。`Compile` 是不可变定义，可以安全复用。
Agent 在 `agent.reply` 中显式接收 `session_id` 和 `chat_id`。Workflow 通过绑定这两个身份的 `run.reply` 接收反馈。
两者都通过 `run.state()` 读取当前现场，通过事件流接收执行输出，通过 `Checkpoint::load` 读取已保存的现场。
普通 Workflow Node 直接接收完整 `Message`，按需读取其中的数据。

自定义 Agent 也实现同一个五参数 `run`。通过
`Run::new(cancellation, session_id, chat_id, input, stream, execute)` 提供业务事件流。
`execute` 接收取消信号、当前 `Input` 和恢复时已完成的消息。Runtime 管理并通过 `run.state()` 提供统一的 Agent State。

`run(...).await` 创建运行句柄。Agent 在事件流开始轮询时加载 Checkpoint、执行中间件并发起模型请求，准备和恢复阶段的错误由事件流交付。
Workflow 在 `run(...).await` 期间加载已配置的 Checkpoint，事件流开始轮询后推进节点执行。
SubAgent 和 Workflow 的 Agent 节点调用同一个 `run`，由框架在首次轮询前接入父 Attempt 的状态。

### 2.2 State、Event 和持久化的关系

```text
Event Stream       -> 对外实时观察
Runtime State      -> 当前执行现场和恢复真相
Checkpoint         -> State 的外部持久化快照
短期/长期 Memory   -> 会话历史和记忆内容
OpenTelemetry Trace -> 可选的链路观察投影，不是短期记忆记录
```

事件不是 State 的替代物。`Delta` 只用于实时观察；完整消息由 `Complete` 交付。取消时，已经交付的内容保留在最终状态，未发生的步骤不会被伪造为成功。

### 2.3 取消、等待和回复

取消是执行控制信号，`waiting` 是业务状态。节点需要人工输入、审批或外部回调时，Runtime 保存等待事实并停止当前调用；用户随后用同一个对话身份调用 `reply`，Runtime 从等待队列中按先进先出匹配并继续。

```rust
// Agent 直接使用 session_id + chat_id；Workflow 的 run 句柄已经绑定这两个身份。
agent.reply(Cancellation::new(), session_id, chat_id, response_input.clone()).await?;
run.reply(Cancellation::new(), response_input).await?;
```

普通 Workflow Node 返回 `Signal::Wait` 后，可通过 `run.state()` 查看等待现场。用同一个
`run.reply(...)` 提交反馈，Runtime 按当前 Chat 的 FIFO 把一条完整 `Message` 交给该 Node 续接原 Attempt。
配置 Checkpoint 时，重新创建 Run 会恢复已保存的顺序和已提交的反馈。
如果等待回复的 Checkpoint 写入失败，原事件流返回存储错误，等待现场和 FIFO 顺序保留。存储恢复后，
用相同的 `session_id` 和 `chat_id` 再次调用 `workflow.run`，再通过新句柄提交回复。已关闭的句柄返回 `NOT_FOUND`。

`session_id` 和 `chat_id` 是回复定位所需的运行身份。Agent 的回复调用显式传这两个值，Workflow 沿用当前 Run 的身份。
`response_input` 使用统一的
`Input`，框架把 JSON Payload 写入 `Message.values`，把 text/image/audio/file Payload 按顺序写入
`Message.parts`，并保留业务 `metadata`。
Runtime 校验运行身份，并把它写入继续执行所需的内部输入。
每次 `reply` 必须提交一个非空 `Input`，它会被转换为一条 `User` Message。`values`、业务 `metadata`
和媒体 `parts` 会随等待事实保存并参与恢复。用户回复不应伪造模型 `usage`，该字段会被忽略。
一个等待需要多份反馈时，应用按需要调用多次 `reply`，每次提交一条消息；一次调用提交多条消息会返回
`INVALID_ARGUMENTS`。所有反馈仍按 waiting 队列 FIFO 消费。
框架不要求应用生成或回传额外的回复定位字段。Runtime 从该 `session_id + chat_id` 的 waiting 队列中按先进先出
选择下一项，并把回复交给保存的实际等待节点。

提交回复后继续消费同一个 `run` 返回的事件流，不要重新创建并行运行。进程已经退出时，
先用相同的 Agent、相同的 Checkpoint 和原始输入重新调用 `run`，让 Runtime 按 `session_id + chat_id`
加载现场，再提交同一条回复。

恢复后的 `run` 可能重新交付一次已保存的等待问题，用来建立新的进程内事件流；这不会重新生成业务问题，
也不会重复已经完成的节点或工具。`reply` 成功提交后继续消费这条恢复后的事件流。重复提交同一等待内容时，
Runtime 只接受与当前等待事实一致的输入；已收口的运行没有可提交的等待问题，会返回相应错误，不会重新执行终态结果。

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

运行已正常收口后，Checkpoint 可以标记完成；进程仍在运行但等待用户输入时，继续使用当前 Runtime 的等待状态，不要另建一套状态。

---

## Agent

### 3.1 Chat Agent

Chat Agent 负责普通模型对话，也可以配置 Tool、MCP、Skill、Permission、Middleware、Memory、Checkpoint 和 Evaluator。Chat 不拥有 Planner 循环；如果最终 Evaluator 拒绝结果，运行以错误收口。

```rust
let agent = agent::chat()
    .model(chat)
    .system_prompt("你是一个简洁、准确的助手")
    .tools(vec![weather_tool])
    .mcps(vec![connected_mcp])
    .skills(vec![research_skill])
    .permission(permission)
    .checkpoint(checkpoint)
    .memory(memory)
    .system_time(|| jiff::Zoned::now().to_string())
    .with_max_iters(20)
    .evaluator(evaluator)
    .with_max_concurrency(100)
    .build()?;
```

Chat 的 `max_iters` 限制一次运行的模型—工具完整轮次。一次轮次包含一次模型决策和随后整批工具执行，工具生命周期不会单独增加计数；预算只存在于当前运行内存，不写入 Checkpoint。
`.system_time(...)` 接收动态时间函数，每次真正发起模型请求前重新读取时间，工具批次之后的下一次模型请求也会重新读取。未配置时使用 `jiff::Zoned::now()`。本次请求的系统消息会带有 `Message.values["system_time"]`，同时保留可读的系统文本。这个临时系统消息不写入业务消息、Memory、Event 或 Checkpoint；固定时间函数适合测试，生产代码应提供当前时间来源。

给 SubAgent、Team 成员和 Workflow 中的 Agent 节点配置时间函数时，直接在各自的 Agent Builder 上调用 `.system_time(...)`。需要给同一回复队列创建问题的 Agent 应共用同一个 ID 生成器，在构建各 Agent 时传入 `.with_id_fn(...)`。
Provider 在产生完整 `Complete` 前返回 `WAITING` 时，当前轮次暂停且不消耗预算；模型已经产生 `Complete` 后，工具或后置阶段等待仍属于已完成的当前轮次。恢复只继续未完成阶段，新的 `run` 从新的内存预算开始。

`.middleware(...)` 只接收应用实现的 `halo::agent::middleware::Middleware`。`halo::agent::core::middleware::Retry` 是调用方显式使用的重试执行器，不是 Agent Middleware。它只包裹需要重试的操作，不创建新的运行状态或 Attempt；Workflow 的节点重试由节点上的 `RetryPolicy` 和 Runtime 执行。

Chat 使用 [`agent_live_tool.rs`](../examples/agent_live_tool.rs) 可验证真实工具调用。

### 3.2 ReAct Agent

ReAct 自带模型调用、工具循环和内置 Planner。模型决定是否调用 Tool、调用哪些 Tool 以及传递哪些参数；内部能力组装层负责把已配置的 Tool、MCP、Skill 描述提供给模型并执行实际调用。工具调用成功后结果作为下一轮模型上下文，工具直接错误也直接进入下一轮上下文；不额外包装成 `tool_result(error)`。

```rust
let agent = agent::react()
    .model(chat)
    .system_prompt("先查资料，再给出可核验的结论")
    .tools(vec![search_tool, calculator_tool])
    .mcps(mcp_servers)
    .skills(skills)
    .permission(permission)
    .evaluator(evaluator)
    .with_max_iters(20)
    .with_max_concurrency(100)
    .checkpoint(checkpoint)
    .build()?;
```

ReAct 运行由 `max_iters` 限制模型循环次数，工具批次由 `max_concurrency` 限制并发。工具自己的 `before / call / after / eval` 是同一契约的可选 Hook；重试和状态归 Runtime/中间件控制，Tool 不自行创建 Attempt。
ReAct 的计数写入 Checkpoint 并在恢复时继续使用，Planner、计划节点和最终汇总模型共享同一个预算；已成功的工具不会因为预算耗尽后的恢复而重复执行。

### 3.3 Agent 输入和返回

Agent 不把 `Messages` 当成业务 API 的输入类型。业务输入统一是 `agent::Input`；运行时再把 payload 组织为模型 `Messages`。

```rust
let input = Input {
    metadata: serde_json::Map::from_iter([
        ("location".into(), "北京".into()),
        ("language".into(), "zh-CN".into()),
    ]),
    payload: vec![Payload::text("北京天气怎么样？")],
};
```

图片、音频、文件使用同一个 Payload 结构，数据放在 `data`，可选 MIME 放在同级 `mime_type`。模型 `Part` 的媒体来源使用 `data.source.kind/value`，不在 `source` 内重复 MIME；`base64` 的 value 使用原始 Base64。未配置对应 Provider 或处理能力时，输入会被明确拒绝，不会静默转换。

媒体边界由调用方和 Provider 适配器共同校验。`url` 只作为远端资源引用透传，Heart 不在 Message、Runtime 或 Checkpoint 中负责下载、缓存或清理；`base64` 只保存原始 Base64，适配器按 Provider 要求组装请求。大小、格式和资源有效期由调用方或具体 Provider 限制，不新增全局媒体生命周期或二进制流字段。

### 3.4 SubAgent 和 Team

SubAgent 是一个已经构建好的 Agent 实例，通过 `.subagents(...)` 提供给父 Agent 的委派路径；它不是 Tool，也不是动态注册表。

Team 是静态成员组合：成员在 Builder 阶段确定，Leader 决定把任务交给哪个成员，成员并发执行后回到 Leader。当前版本不支持运行中动态创建成员。示例：[`agent_live_team.rs`](../examples/agent_live_team.rs)、[`agent_live_three_subagents.rs`](../examples/agent_live_three_subagents.rs)。

---

## 输入、消息和事件

### 4.1 Input

`Input` 只有两个公共字段：

```rust
pub struct Input {
    pub metadata: Map<String, Value>,
    pub payload: Vec<Payload>,
}

pub struct Payload {
    pub r#type: String,
    pub data: Value,
    pub mime_type: Option<String>,
}
```

`metadata` 是可选的请求上下文，例如语言、位置、渠道和租户信息；运行身份由 `run` 的 `session_id`、`chat_id` 参数提供。`payload` 表示用户实际提交的有序内容。`payload.type` 是数据类型，例如 `text`、`image`、`audio`、`file`、`json`；`data` 是该类型的数据。

`Input` 表示本次请求的一个逻辑 User turn。它可以包含多个 Payload，但不承载完整历史。历史消息由运行时根据 `session_id`、`chat_id` 和已配置的 Memory 或 Checkpoint 加载，再与当前输入一起组织为模型上下文。框架不会从完整 `Messages` 中猜测当前输入，也不会默认选择最后一条 User 消息。

### 4.2 Message

```rust
pub struct Message {
    pub role: Role,
    pub parts: Vec<model::parts::Part>,
    pub values: Map<String, Value>,
    pub metadata: Map<String, Value>,
    pub usage: Option<model::token::Usage>,
}
```

`parts` 保存模型可观察的内容片段；`values` 保存结构化业务结果；`metadata` 保存来源和关联信息；`usage` 保存本次模型调用的 Token 使用。模型思考统一使用 `parts` 中 `type = "think"` 的 Part，普通输出使用 `type = "text"`。

角色固定为 `system`、`developer`、`user`、`assistant`、`tool`、`function`。Tool 调用消息和工具返回消息都使用这个统一 Message 结构，不再额外发明一套工具结果包装。

Tool 成功返回媒体时，仍然返回 `Message`。媒体只允许 `image` 或 `audio`，来源可以是 `http/https URL` 或 `data.source.kind = "base64"` 的原始 Base64 数据。Tool 不接受直接二进制流、资源 ID 或 `video` 结果；工具执行错误仍直接返回 `Error`。

DeepSeek Chat 适配会把 Tool 图片转换为模型可读的图片内容块；Tool 音频是否能进入模型上下文取决于 Provider 能力，不支持时返回 `UNSUPPORTED`。

### 4.3 Event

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

事件是所有可流式组件、Agent 和 Workflow 的共同观察契约。Provider 的供应商字段在 Core Adapter 中转换为统一 `think`、`text`、`tool_call` 等 Part；上层不需要知道 DeepSeek、VLLM 或其他供应商的原始字段。

一个 Agent run 可能产生多个 `Complete`。每个 `Complete` 交付对应的调用或节点结果，应用可从 `Complete.message.values` 直接读取其中的结构化数据。持续消费原事件流以接收后续模型调用、工具结果和等待反馈。运行现场通过 `run.state()` 查询。

### 4.4 Chat Request

```rust
let request = model::chat::Request {
    messages,
    tools,
    tool_choice: Some(model::chat::ToolChoice::Auto),
    stream: true,
    temperature: Some(0.7),
    max_tokens: Some(1024),
    top_p: Some(0.8),
    stop: None,
    response_format: None,
    options: serde_json::Map::new(),
};
```

模型公共参数放在 Request；供应商差异参数放在 `model::chat::Config.options` 或 Request 的 `options`。Provider 初始化参数（地址、密钥、超时）与单次调用参数分开。

模型请求发送前必须包含首位 `system` 消息和至少一条有实际内容的 `user` 消息。后续可以继续包含 `assistant`、`tool` 和 `function` 消息。Agent 未配置系统提示词时会使用默认系统提示词，直接调用 Provider 时需要由调用方提供这两个角色。

---

## Checkpoint 和恢复

Checkpoint 保存一次 Runtime 的完整 JSON 现场，包含状态、图、节点执行事实、等待队列和恢复所需数据。它不是 Chat 历史，也不是 Trace；后端只实现 `save/load/delete/validate_state`。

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

// 重建 Workflow 后，run 按 session_id 和 chat_id 自动加载 Checkpoint。
let restored = halo::agent::workflow::with_compile(workflow_builder()?.compile()?)
    .with_checkpoint(checkpoint)
    .with_id_fn(next_exec_id);
let resumed = restored
    .run(Cancellation::new(), session_id, chat_id, Input::default(), true)
    .await?;
```

恢复使用同一个 Workflow Definition 和 Version，再把保存的现场加载到新的 Runtime。Runtime 只从 Checkpoint 读取已保存事实，不从“某个节点是否有输出”猜测成功；错误 Attempt、等待节点和已完成节点都以 State 中的事实为准。

这里的 Version 只用于校验当前 Workflow 定义。Heart 不额外记录 Rust Node、Provider、Tool 或 Agent 的执行代码版本，也不承诺旧部署的 Checkpoint 可以交给新部署继续执行。应用只处理新建的运行时身份；历史对话和旧 Checkpoint 由应用自行忽略、清理或保留，不增加跨部署兼容层。

示例使用本地 File 后端，所以进程重启后仍可读取当前 Runtime 现场。Checkpoint 后端也可以由应用实现为数据库或其他服务；没有配置 Checkpoint，就没有跨进程恢复能力；没有配置 Memory，也不会自动保存会话历史。

---

## Workflow 图和执行关系

在运行前通过 `.system_time(|| jiff::Zoned::now().to_string())` 配置 Workflow 的时钟，默认使用 `jiff::Zoned::now()`。每次新运行只取一次时间，写入初始 `Message.values["system_time"]`，节点可以从 `START` 绑定这个字段。Workflow 时钟覆盖初始 JSON 中的同名字段，Checkpoint 恢复沿用保存的时间。节点仍从 `Message.values` 读取该字段，输入和输出 Schema 校验会忽略它。嵌入的 Agent 在组装模型请求时使用自己配置的时钟。

### 6.1 构建节点

普通异步函数可以直接作为 Node。Node 的输入和输出都是完整的 `Message`，结构化业务字段放在 `Message.values`，媒体和文本放在 `Message.parts`。

```rust
use halo::agent::workflow::graph::{START, END};
use halo::agent::{Cancellation, Error, Message};

let mut builder = halo::agent::workflow::builder::new("weather");
builder.add_node("answer", |mut message: Message, _: Cancellation| async move {
    message.values.insert("answer".into(), "晴朗".into());
    Ok::<_, Error>(message)
})?;
builder.add_edge(START, "answer")?;
builder.add_edge("answer", END)?;
let workflow = builder.compile()?;
```

`add_node` 不要求用户先手工包装一个 Node 对象；组件如果要作为 Workflow 节点使用，可以实现 Node 契约，或者通过普通异步函数调用组件。`add_agent_node` 和 `add_graph_node` 用于明确嵌入 Agent 或已编译子图。

### 6.2 四类常用关系

```rust
builder.add_edge(START, "a")?;
builder.add_edge("a", "b")?;
builder.add_join_edge(["b", "c"], "merge")?;
builder.add_conditional_edges(
    "route",
    |messages| async move { route(messages).await },
    ["a", "b"],
)?;
builder.add_fan_out_edges("split", "worker")?;
builder.add_loop_edge(
    "retry",
    "work",
    |messages| async move { should_retry(messages).await },
)?;
```

- `add_edge` 是普通关系：任一成功来源满足激活条件即可；多个来源的结果仍保存在各自 Node State，目标节点按 `attrs.input` 取所需字段。
- `add_join_edge` 是显式等待关系：它只给已有节点声明一条 Join 边，不创建 Join 节点；列出的所有来源都成功后才能激活目标；一个来源最终失败，Join 边不会伪造成功。
- `add_conditional_edges` 先执行来源节点的路由函数，实际选择必须属于声明的目标集合。
- `add_fan_out_edges` 表示同一来源向多条执行分支分发，分支执行可并发；每个执行实例有自己的执行身份，结果回收遵循运行时状态。
- `add_loop_edge` 是受条件控制的循环关系；不能创建自环、重复边或非法图环路。

条件和循环回调统一使用异步闭包。每个闭包接收来源节点产生的完整 `Messages`，只返回路由或是否继续循环的判断，不直接修改 Workflow State；Runtime 等待判断完成后再提交选中的边。

节点和边都是编译期图定义。`START` 和 `END` 是边界端点，应用不把它们当普通 Node 保存。

### 6.3 属性绑定和失败关系

节点的输入通过 `NodeAttrs.input` 绑定上游 Node State 的字段；模型、函数和工具不需要知道 Workflow 的全局状态结构。失败关系用 `add_failure_edges` 声明，Runtime 负责记录失败 Attempt、应用重试策略和决定后续路径。

```rust
builder.add_failure_edges(["search"], ["fallback"], "node_failed")?;
builder.add_failure_edges(["a", "b"], ["recover"], "join_failed")?;
```

普通 Node 的重试次数、退避和取消由 Runtime 管理。Node 可以返回成功结果、等待信号或统一 Error。

### 6.4 Workflow Runtime

```rust
let workflow = halo::agent::workflow::with_compile(builder.compile()?)
    .with_max_concurrency(100)?
    .with_id_fn(next_exec_id);
let input = halo::agent::Input {
    metadata: serde_json::Map::from_iter([("location".into(), serde_json::json!("天水"))]),
    payload: vec![halo::agent::Payload::text("继续规划天水行程")],
};
let stream = true;
let mut events = workflow
    .run(Cancellation::new(), 2001, 3002, input, stream)
    .await?;
while let Some(event) = events.next().await {
    println!("{:?}", event?);
}
```

`Workflow.run` 返回的是拥有式事件流，不借用可复用配置，因此可以直接交给独立的 Tokio 任务消费。事件流拥有本次 Run 的执行现场。
同一个配置可以启动另一个 Chat，后者不会复用前一个 Chat 的 State。
运行或等待期间，通过 `run.state()` 读取只读 Workflow State。Run 收口后，即使还持有句柄，也要通过配置的 `Checkpoint::load` 查看已保存的终态。未配置 Checkpoint 的 Run 收口后直接释放 State。

Workflow 和 Agent 的公共运行入口都接收同一个 `Input` 类型。Workflow 只在内部做一次初始投影：非 JSON 的文本和媒体 payload 追加到初始 `Messages` 中当前 `Message` 的 `parts`，`type = "json"` 且 `data` 为对象的 payload 合并到这条 `Message.values`。节点可以通过 `attrs.input` 读取结构化业务字段，节点返回值也继续写入各自输出消息的 `values`。不会新增 Workflow 专用输入类型，也不会把 `metadata` 自动变成节点字段。

`Workflow.run` 显式接收 `session_id`、`chat_id` 和 `stream`。新 Chat 使用本次调用的 `stream`，恢复沿用 Checkpoint 保存的模式。`stream = true` 对外交付 `Delta` 和 `Complete`，`stream = false` 过滤 `Delta`。两种模式都交付错误。本次输入必须能明确对应一个当前 `Message`，不能在同一批输入中放入多个未标识的 User 消息让 Runtime 猜测。Runtime 会把这两个身份写入当前消息的 `metadata`，并将其余业务 metadata 保留到初始 State、Checkpoint、Memory 和嵌入的 Agent。应用不需要再通过输入消息重复传递运行身份。

配置 Checkpoint 后，Workflow 在终态收口时保存运行现场。如果最终保存失败，流返回存储错误。同一进程用相同的 `session_id` 和 `chat_id` 再次调用 `run`，只重试保存终态，节点执行次数保持不变。进程重启后从实际保存的 Checkpoint 恢复。

Workflow 一次按当前可执行前沿推进。一个 Step 内可以并发执行多个节点，但 Join 边必须等待全部来源完成；`State` 保存图、节点状态、执行实例、Attempt、结果和等待队列。每次 `run(cancellation, session_id, chat_id, ...)` 只为这一对身份拥有一份可变 State。子图通过 `add_graph_node` 作为一个明确的图边界嵌入父图，不会变成父图的普通节点集合。

### 6.5 Workflow 与 Agent 的关系

Workflow 可以通过 `add_agent_node` 调用一个已经构建好的 Agent；Agent 也可以把 Workflow 作为外部能力使用。两者共享 Message/Event/Checkpoint 语义，但各自保有自己的 Runtime State。不要把 Agent 的计划图当成 Workflow 编排图。

---

## 与其他框架的关系

Heart 借鉴 LangGraph 的 `START/END`、条件边、子图和 Checkpoint 现场；借鉴 Eino 的组件契约、Provider 适配和编排边界；借鉴 AgentScope 的工具组装、Workspace、Permission、Plan 和 Harness 组合方式。

这些框架的 DSL 不直接成为 Heart Runtime 的内部状态。应用可以把 Dify、Coze 或自定义 DSL 转成 Heart Native Definition，再交给 Core 解析和校验：

```text
外部 DSL JSON
    -> 转换为 Heart Native DSL
    -> agent::workflow::from_dsl 解析、校验和规范化
    -> Core 绑定 Core 组件
    -> Runtime 绑定 Agent、Workflow 和 Compile 执行器
    -> Builder::compile()
    -> Runtime
```

应用在初始化阶段提供静态执行配置，请求阶段只传入 DSL 和业务输入。DSL 只描述图和参数，不能绕过应用已配置的函数、工具、Agent 或子图；未知能力在构建或计划提交阶段失败。Heart 不增加公共注册表或动态能力查找。

Native DSL 的关系数组使用明确命名：普通关系使用 `edges`，Join 关系使用
`join_edges`。`join_edges` 只引用已有来源节点和目标节点，不声明或创建 Join 节点。

页面代码函数节点由 Core 根据 DSL 直接创建执行器，再像普通 Node 一样交给 Workflow Builder；不会按
`name` 查找本地函数，也不会把闭包或本地路径写进 DSL：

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

`from_dsl` 返回 Builder，DSL 的 Schema 会进入 Definition；应用再通过 `bind_node`、`bind_agent`、`bind_tool` 或 `bind_code` 绑定实际能力。

`bind_node`、`bind_agent`、`bind_tool`、`bind_graph`、`bind_condition` 和 `bind_loop` 分别绑定 Rust Node、Agent、工具 Node、子 Workflow 以及应用自己的路由函数。DSL 只描述静态图；未绑定的节点、条件或循环会在 `compile` 时失败，不会运行到中途才报错。

A2A、AG-UI、JSON-RPC、SSE 和 Webhook 是协议/传输层适配，不改变 Runtime 的 State 和 Event 契约。HTTP 层可以将已有 Event 转换成对外协议事件。

---

## 已经固定的使用规则

1. 公共入口统一从 `halo::agent` 开始；不使用 `halo::core::agent` 兼容路径。
2. 一次顶层执行用 `chat_id`；不要再引入第二套 `run_id` 业务身份。
3. Agent 业务输入是 `agent::Input`；模型输入是 `model::chat::Request` 和 `Messages`。
4. `Event::Delta` 是实时增量，`Event::Complete` 是一次完整交付；不要从 Delta 伪造 Complete。
5. 模型思考统一为 `Message.parts` 中 `type = "think"` 的 Part。
6. 工具执行错误直接返回统一 Error 并进入后续模型上下文；不额外包装 `tool_result(error)`。
7. Tool 的 `before / call / after / eval` 是同一 Tool 契约的可选阶段；重试由 Runtime/中间件控制。
8. Memory、Checkpoint 和 Chat 各有边界：Checkpoint 是恢复现场，Memory 是历史/长期记忆，Chat 是外部对话收口；OpenTelemetry Trace 只负责链路观察，不增加另一张短期记忆表。
9. Session 是短期会话聚合；长期记忆只使用 `summary`、`fact`、`preference` 等固定类型，是否向量化由应用提供 Embed 和后端决定。
10. 没有配置某项能力，就没有该能力；框架不会隐式创建模型、数据库、Sandbox、MCP 或 Memory。
11. 所有公开异步能力使用 Rust 原生 `async fn`，不要求 `async_trait`。
12. `core` 实现组件，`runtime` 管运行现场，`harness` 做组合；不在组件中复制运行循环。

---

## 当前限制和后续范围

以下内容属于后续版本或应用层职责，当前手册不把它们当作已完成能力：

- 更完整的 Document Parser/布局解析和 OCR 策略；当前保留 Parser、Chunker、RAPTOR、Graph 的契约和 LiteParse 适配入口。
- 未列入当前 Provider 能力矩阵的 TTS、多模态输入输出和供应商特有字段扩展。
- Daemon 常驻进程、Heartbeat、Schedule 和完整任务队列；Server 已提供未完成 Task 查询与 Checkpoint 恢复入口，具体进程监管由应用或上层 Daemon 负责。
- 业务应用的 DSL 编辑器、账号权限、数据库 schema、向量库/图数据库写入编排。
- 更复杂的 Team 动态成员管理；当前 Team 成员在构建时确定。

这些边界不会阻止应用实现自定义组件。应用可以实现契约并传入 Builder，不需要修改 Runtime。

---

## 组件使用索引

### 13.1 Model Provider

Provider 初始化客户端，`.chat(chat::Config)` 绑定模型；每次调用使用 `chat::Request`。

```rust
let provider = halo::agent::core::provider::vllm::Vllm::builder()
    .base_url(std::env::var("HEART_VLLM_BASE_URL")?)
    .api_key(std::env::var("HEART_VLLM_API_KEY")?)
    .build()?;
let chat = provider.chat(halo::agent::model::chat::Config::new("model-name"))?;
```

应用侧推荐使用 Builder 配置 Provider，把地址、密钥和超时集中在连接初始化中，
再单独绑定 Chat 模型。底层 `Config` 和 `new` 仍保留给需要自行反序列化配置的适配器，
不作为普通应用示例的首选入口。

当前实现包含 DeepSeek、VLLM/OpenAI-compatible、OpenAI、Gemini 和 Zhipu。真实调用示例：[`provider_deepseek.rs`](../examples/provider_deepseek.rs)、[`provider_vllm.rs`](../examples/provider_vllm.rs)。

OpenAI-compatible Provider 还提供首批多模态入口，支持图片输入和文本输出；ASR 使用独立的 `model::asr` 契约，输入仍是音频 `Part`，输出仍是统一 `Event`/`Message`。Gemini 已通过可接收音频的模型端点提供首个具体 ASR 适配：

```rust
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

图片、音频、视频和文件都使用现有的 `Part` 与 `data.source` 结构。Gemini 多模态适配支持图片/音频/视频/文档输入和音频输出，并通过 `model::asr` 返回转写文本。DeepSeek-V4.1-Flash 的 Chat 适配支持图片和文件输入；通用 OpenAI-compatible 适配当前只支持图片输入和文本输出。示例见 [`provider_multimodal.rs`](../examples/provider_multimodal.rs)、[`provider_gemini_asr.rs`](../examples/provider_gemini_asr.rs) 和 [`provider_deepseek_vision.rs`](../examples/provider_deepseek_vision.rs)。

Provider 的能力边界由各自的适配器校验，不需要额外配置能力对象。当前范围如下：

| Provider | 输入 | 输出 | 其他能力 |
| --- | --- | --- | --- |
| DeepSeek | text、image、file | text、think | Tool、结构化输出按适配器校验 |
| Gemini | text、image、audio、video、file | text、audio | `turn_id` 续接、TTS |
| VLLM/OpenAI-compatible | text、image（按模型） | text | Tool、结构化输出 |
| Zhipu | Embed 输入 | vector | 不提供 Chat 多模态 |

请求超出对应适配器的支持范围时返回 `UNSUPPORTED`，不会静默转成文本或伪造成功结果。

### 13.2 Tool、Function 和 Permission

Tool 必须提供稳定 `ToolDefinition` 和异步 `call`；参数 Schema 根必须是 object。`before` 可以校验/补齐参数，`after` 可以修改返回 Message，`eval` 可以反馈业务结果。

如果工具只是一个普通的异步 Rust 函数，可以使用 `#[halo::tool]` 生成现有 Tool 契约的包装器：

```rust
use halo::agent::Cancellation;
use halo::agent::Error;

#[halo::tool(description = "查询指定城市天气")]
async fn get_weather(
    location: String,
    cancellation: &Cancellation,
) -> Result<String, Error> {
    if cancellation.is_cancelled() {
        return Err(Error::new("CANCELLED", "weather request cancelled"));
    }
    Ok(format!("{location} 今天晴，26°C。"))
}

let agent = halo::agent::chat()
    .model(chat)
    .tools(get_weather())
    .build()?;
```

宏会根据函数参数生成 `ToolDefinition.parameters`，函数名默认作为工具名，`description` 必须显式提供；返回的可序列化值会转换为既有的 `Message::function(...)`，也可以直接返回 `Message`。该方式不会把普通 `Function` 自动暴露给模型，也不新增 `ToolContext`、`tool::Output` 或 `tool_result` 包装。复杂方法、闭包或需要自定义 `before/after/eval` 的工具继续直接实现 `halo::agent::tool::Tool`。

```rust
impl halo::agent::tool::Tool for Weather {
    fn definition(&self) -> &ToolDefinition { &DEFINITION }
    async fn call(&self, call: &Call, cancel: &Cancellation) -> Result<Message, Error> {
        // 访问真实服务，返回 Message::function(...)
    }
}
```

Permission 只在实际 Tool/MCP 调用前检查。内置策略可从 `halo::agent::core::permission` 使用：`default`、`explore`、`edit`、`bypass`；没有挂载 Permission 就不启用权限阶段。参考 [`agent_permission.rs`](../examples/agent_permission.rs)。

### 13.3 Workspace、MCP、Skill

Workspace 决定 local/server 数据源；local 操作本地文件，server 操作应用配置的数据库或远端存储。Workspace 自带基础文件工具，MCP 和 Skill 需要应用显式接入。

```rust
let agent = agent::react()
    .model(chat)
    .tools(local_tools)
    .mcps(connected_servers)
    .skills(discovered_skills)
    .build()?;
```

Skill 可以按 Workspace 的 loader 发现，应用负责在初始化阶段处理 hash、缓存和同步；运行过程中只使用已加载的技能描述和脚本。MCP 连接和工具发现应在 Agent 构建前完成，运行时只负责调用。

### 13.4 Prompt

Prompt Template 只负责模板渲染，不负责 Tool 调度：

```rust
let template = halo::agent::prompt::Template::new()
    .message(system_message("你是助手"))
    .messages("history")
    .message(user_message("问题：{question}"));
let variables = halo::agent::prompt::Variables::new()
    .value("question", serde_json::json!("北京天气怎么样"))
    .messages("history", history);
let messages = template.format(&variables)?;
```

### 13.5 Memory 和 Compression

Memory 只有一个配置入口。一个后端可以同时提供短期 Session/Chat 和长期 Memory，也可以把短期、长期分别接到不同后端。长期 Memory 使用统一 `memory::Request/Item`，支持 `summary`、`fact`、`preference`。使用同一个后端时：

```rust
let memory = halo::agent::memory::Config::new(
    halo::agent::core::memory::Memory::new(),
)
.with_scopes(["user", "agent"]);
```

需要短期 Redis、长期 Elasticsearch 等组合时，仍然只配置一次并传给 `.memory(...)`：

```rust
let memory = halo::agent::memory::Config::separate(short_store, long_store)
    .with_scopes(["user", "agent"])
    .with_compression(compressor)
    .with_extractor(extractor)
    .with_id_fn(next_id);
```

`short_store` 必须实现 `memory::short::Store`，`long_store` 必须实现
`memory::long::Store`。这里的“召回”指按关键词、向量或两者组合从长期 Memory 检索记录。
长期后端是否支持向量或混合召回由后端自身决定，不支持时返回
`UNSUPPORTED`。`model::embed::Embed` 仍是独立组件，负责生成向量，Runtime 只把生成的向量写入
长期 Memory。

没有 `with_compression` 就不启用自动压缩；压缩是用户触发请求时检查并后台执行，不阻塞当前主流程。压缩阈值使用摘要覆盖范围之后的 Chat Usage 累加；新摘要只保留当前一份，并记录用于展示的 Usage。

后台压缩一旦启动，就使用自己的取消句柄，前台 Agent 的取消只结束当前请求，不会中止已经启动的压缩。压缩组件或前后 Middleware 失败时，原始 Chat 不受影响，已保存的进度会在后续请求继续处理；进程退出时，未保存的临时工作会丢弃，后续请求会从最新 Session 重新检查并恢复可继续的进度。

### 13.6 Checkpoint、Sandbox、Document、Search 和 Embed

- `Checkpoint` 保存完整 Runtime State；实现 `save/load/delete/validate_state`。
- `Sandbox` 是执行能力契约；本地实现从 `halo::agent::core::sandbox::Local` 使用。
- `Document` 组件定义 Source/Document/Chunk/Parser/Chunker 等数据边界；解析策略可以由应用选择。
- `knowledge::Search` 的 keyword/vector/hybrid 请求各自有明确参数；具体索引后端由应用实现。
- `model::embed::Embed` 是模型组件；调用返回统一 Message，向量放在 `values`，模型和维度放在 `metadata`。

`Local` 只执行显式 argv 命令，继承宿主机的环境、工作目录、权限和外部副作用，
不是安全隔离边界，只适合可信任务。页面函数或其他不可信输入不能把 `Local` 当作
沙箱使用；需要进程、资源和网络隔离时，应由应用配置 `core::sandbox::docker::Docker` 或
服务端 Workspace/Worker。Docker 镜像必须由应用预先准备，框架不会自动拉取或回退到
宿主机执行。

综合组件示例见 [`component_contracts.rs`](../examples/component_contracts.rs)。

### 13.7 AgentScope Console 风格的 Harness 案例

这个案例参考 AgentScope 的 `examples/console/main.py`，但使用 Heart 的真实契约：
DeepSeek 负责模型推理，`core::workspace::Local` 提供本地文件工具，Harness 组合
Permission、短期/长期 Memory、并发和迭代限制。读取/搜索工具自动允许，写入、删除或执行操作会触发真实的
Permission `Ask`，终端输入 `y` 或 `n` 后通过 `agent.reply(...)` 继续同一运行。

```bash
DEEPSEEK_API_KEY=... \\
DEEPSEEK_MODEL=deepseek-flash \\
HEART_WORKDIR=./.heart \\
cargo run --example console_harness
```

输入 `exit` 或 `quit` 退出。这个示例不伪造工具结果，也不把 Workspace、Memory 或
Permission 复制成另一套 Harness 执行循环；完整代码见
[`console_harness.rs`](../examples/console_harness.rs)。

### 持久化 Harness Goal

Goal 契约是可选的，并且与 Runtime Checkpoint 和 Memory 分开。给本地 Workspace 和 Goal
后端传入同一个 `.heart` 根目录，Goal 后端会在这个根目录下自行创建固定的
`workspace/goal` 子目录：

```rust,no_run
let root = "./.heart";
std::fs::create_dir_all(root)?;
let workspace = halo::agent::core::workspace::Local::new(root)?;
let store = halo::agent::core::goal::File::new(root)?;
let goal = halo::agent::goal::Goal {
    objective: "完成报告".into(),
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

每次更新 Goal 都会生成一个新版本，旧 JSON 快照保留在 `.heart/workspace/goal` 中。状态按
`chat_id` 保存每个聊天当前的一个 Goal。模型适配器会在每次请求前读取对应聊天的最新 Goal，
因此后续请求自然使用最新上下文，不会再创建第二套执行循环。历史快照是 Goal 唯一的版本记录。
`halo::agent::goal::Store` 是持久化契约，`core::goal::File` 是默认的本地文件实现，
`core::goal::Memory` 用于单进程场景和测试。后续可以由 Redis 或数据库实现同一契约，
不需要修改 Harness 或 Runtime。Harness 不提供 Goal 回滚操作，目标有问题时通过已配置的
Store 更新；从较早 Chat 消息重新开始属于独立的 Chat 历史分支能力。

Runtime 现场恢复单独配置本地 File Checkpoint：

```rust,no_run
let checkpoint = halo::agent::core::checkpoint::file::File::new("./heart-checkpoints")?;
let agent = halo::harness::builder()
    .model(chat)
    .goal(halo::agent::core::goal::File::new("./.heart")?)
    .checkpoint(checkpoint)
    .build()?;
```

---

## 短期、长期记忆和持久化

### 14.1 短期记忆

短期记忆由 `session` 和 `chat` 组成：Session 聚合长期对话线程，Chat 保存一次外部输入和最终 Assistant Message。运行过程中的完整 State 属于 Checkpoint；`runtime::trace` 是可选的 OpenTelemetry 链路观察，不是另一种短期记忆记录。

### 14.2 长期记忆

长期记忆记录使用固定字段：`id`、`type`、`user_id`、`agent_id`、`session_id`、`from`、`to`、`content`、`version`、`created_time`、`updated_time`、`metadata`。`from/to` 表示它覆盖的短期记录范围；应用负责选择合适的用户、Agent 或 Session 归属。

长期后端不持有 Embed 实例。应用先调用 `model::embed`，再把文本和向量一起传给支持向量字段的后端；不支持向量的后端只保存文本和元数据。

### 14.3 读写边界

Memory 的最小契约是异步 CRUD 和按 Filter 查询；删除按 ID 物理删除，更新使用版本控制，写入/更新失败由后端返回统一 Error。Session 同时写入多个请求时由应用选择乐观锁或串行策略，框架不假设一个全局锁。

参考：[`short_memory.rs`](../examples/short_memory.rs)、[`agent_memory.rs`](../examples/agent_memory.rs)。

---

## 测试和发布

### 15.1 本地检查

```bash
cargo fmt --check
cargo check --all-targets
cargo test --lib --no-fail-fast
cargo clippy --lib --all-features -- -D warnings
```

### 15.2 真实服务验证

需要模型、MCP、ES 或 Sandbox 的测试只从环境变量读取配置；不要把 Mock 响应当作真实验收。
仓库中的真实模型示例会自动读取根目录下被 Git 忽略的 `.env`，也可以在启动前手动导出
同名变量。示例：

```bash
DEEPSEEK_API_KEY=... \
DEEPSEEK_MODEL=deepseek-flash \
cargo run --example provider_deepseek

HEART_VLLM_BASE_URL=... \
HEART_VLLM_API_KEY=... \
HEART_VLLM_MODEL=... \
cargo run --example agent_live_tool
```

没有外部服务的组件契约测试可以使用确定性的本地组件验证类型和状态转换；它们不应被描述成模型能力验收。

`bash scripts/test-real.sh` 会读取被 Git 忽略的 `.env`，并区分三种结果：必需变量缺失时立即以非零状态退出，真实测试失败时保留失败状态，可选后端未配置时输出 `SKIP` 并在最后汇总。脚本不会打印密钥。

真实验收环境矩阵：

| 能力 | 必需环境或资源 | 覆盖测试 |
| --- | --- | --- |
| DeepSeek | `DEEPSEEK_API_KEY`；可选 `DEEPSEEK_BASE_URL`、`DEEPSEEK_MODEL` | Chat、Agent、Workflow、Memory、A2A |
| DeepSeek 视觉/文件 | `DEEPSEEK_API_KEY`、`DEEPSEEK_TEST_IMAGE_DATA_URL` | 真实图片和文件输入 |
| VLLM/OpenAI-compatible | 独立 VLLM 示例使用 `HEART_VLLM_BASE_URL`、`HEART_VLLM_API_KEY`、`HEART_VLLM_MODEL`；统一真实验收使用 DeepSeek 配置 | Provider、Chat/ReAct、Team、Workflow |
| OpenAI-compatible 多模态 | `HEART_MULTIMODAL_BASE_URL`、`HEART_MULTIMODAL_API_KEY`、`HEART_MULTIMODAL_MODEL`；另需真实图片 URL 或 Data URL | 图片输入、文本输出 |
| Zhipu Embedding | `HEART_EMBED_API_KEY`；可选 `HEART_EMBED_BASE_URL`、`HEART_EMBED_MODEL` | 向量 Memory、Semantic Chunker |
| OpenAI Embedding | `OPENAI_API_KEY`；可选 `OPENAI_BASE_URL`、`OPENAI_MODEL` | OpenAI Embedding |
| Gemini TTS/多模态/ASR | `GEMINI_API_KEY`；媒体验收另需真实 `GEMINI_TEST_IMAGE_DATA_URL`、`GEMINI_TEST_AUDIO_DATA_URL` 或 `GEMINI_TEST_VIDEO_DATA_URL` | TTS、图片/音频/视频/文档输入、音频输出、音频转写 |
| Elasticsearch Workspace | `HEART_ES_URL`、隔离的 `HEART_ES_TEST_INDEX`；可选 `HEART_ES_API_KEY`、`HEART_ES_PIPELINE_TEST_INDEX` | Workspace/ES Harness |
| Docker Workspace | 已存在的 `HEART_WORKSPACE_TEST_IMAGE` 和可用 Docker daemon | 容器、挂载、取消 |
| MCP | 测试会启动仓库内真实协议服务进程 | HTTP MCP、stdio MCP |

`cargo test --all-targets` 默认只运行确定性测试，标记为 `ignored` 的真实验收不会被伪装成通过；需要真实后端时使用上面的脚本。

### 15.3 版本和发布

```bash
cargo package --allow-dirty
cargo publish --dry-run
```

当前 Alpha 版本不承诺 API 稳定性。发布前应同时检查 README 链接、中文/英文手册、examples 编译和环境变量说明。

---

## 压缩与 A2A

### 16.1 压缩

压缩组件只生成新的 Session 摘要，不改写原始 Chat。触发时读取摘要覆盖范围之后的 Chat，按每条 Chat 已记录的输入/输出 Usage 累加；压缩模型本次调用的 Usage 写到 Session 当前摘要信息中用于展示，不重复计入下一轮阈值。

摘要提交后，后续请求使用“当前摘要 + 尚未覆盖的 Chat”；正在执行的请求不会中途替换成新摘要。压缩失败不影响原始 Chat，下一次用户主动请求可以再次检查并启动后台压缩。

### 16.2 A2A

A2A 是协议层，不是新的 Runtime。Server 将 `chat_id` 映射为远端任务的 `context_id`，把 Agent Event 转换成 JSON-RPC/SSE 事件，用户回复仍回到 Agent 的 `reply`。协议转换放在 HTTP 层，核心 Agent 和 Workflow 不需要开启“AG-UI/A2A 模式”。

---

## Server 和 HTTP

Server 由 Axum 提供外层绑定，Runtime 继续管理事件和运行状态。当前 JSON-RPC 方法包括 `message/send`、`message/stream`、`tasks/get`、`tasks/cancel` 和 `tasks/resubscribe`；SSE 只是事件传输形式。

```rust
let service = std::sync::Arc::new(halo::agent::server::a2a::Service::with_store(agent, store));
let router = halo::agent::server::axum::router(service);
let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
axum::serve(listener, router).await?;
```

Server 的 Task Store 保存外部任务投影；Agent/Workflow Runtime 仍是实际执行真相。Server 不复制 State、事件排序或等待恢复逻辑。Webhook、客户端和 SSE 适配可从 `halo::agent::server` 访问。
上层进程可以调用 `service.pending()` 查询未完成任务，再调用 `service.recover_pending()` 重新挂接
Server 驱动。这个入口只恢复 Server 驱动；Runtime State 和 waiting 事实仍从 Agent 配置的
Checkpoint 恢复。默认 `server::task::memory::Memory` 只在当前进程有效，跨进程恢复需要应用提供持久化
的 `server::task::Store` 实现。

## 钉钉渠道

钉钉渠道使用 Stream 长连接接收机器人消息。当前版本只接收钉钉普通文本消息；图片、富文本、语音和文件不会被静默转换成文本。渠道只负责平台消息解析、消息去重和发送，应用回调负责把 `Input` 交给 Agent、Workflow 或 Harness。

```rust,no_run
use halo::agent::Error;
use halo::agent::channels::dingtalk;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let channel = dingtalk::Channel::new(
        dingtalk::Config::new(
            std::env::var("DINGTALK_CLIENT_ID").unwrap(),
            std::env::var("DINGTALK_CLIENT_SECRET").unwrap(),
        ),
        |inbound: dingtalk::Inbound, reply: dingtalk::Reply| async move {
            // 在这里绑定 agent、workflow 或 harness。
            let _ = inbound.input;
            reply.text("已收到消息").await
        },
    )?;
    channel.start().await
}
```

完整的真实 DeepSeek Agent 示例见 [`channel_dingtalk.rs`](../examples/channel_dingtalk.rs)。`Inbound::input` 使用 Heart 的 `agent::Input`，`Reply::events` 消费统一 `Event` 流并在 `Complete` 时发送可见文本。`chat_id` 和 `session_id` 由应用回调结合自己的会话路由补充，回复调用显式传入 `chat_id`，渠道不复制 Runtime State 或 Checkpoint。

## 飞书渠道

飞书渠道使用应用长连接接收 `im.message.receive_v1` 事件。当前版本只接收普通文本消息；图片、富文本、语音和文件会被明确忽略，不会静默转换成文本。渠道负责事件解析、进程内去重和消息回复，应用回调负责把 `Input` 交给 Agent、Workflow 或 Harness。

首次编译飞书渠道依赖的 SDK 时需要系统安装 Protocol Buffers 编译器 `protoc`；macOS 可执行 `brew install protobuf`，CI 环境应把 `protoc` 放入 `PATH` 或设置 `PROTOC`。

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
            reply.text("已收到消息").await
        },
    )?;
    channel.start().await
}
```

完整的真实 DeepSeek Agent 示例见 [`channel_feishu.rs`](../examples/channel_feishu.rs)。`Inbound::input` 使用 Heart 的 `agent::Input`，`Reply::events` 消费统一 `Event` 流并在 `Complete` 时发送可见文本。`chat_id` 和 `session_id` 由应用回调结合自己的会话路由补充，回复调用显式传入 `chat_id`，渠道不复制 Runtime State 或 Checkpoint。

---

## Team 和多 Agent

Team 是静态组合，不是运行中动态创建 Agent。构建阶段确定成员，Leader 负责把任务路由给成员，成员使用各自的 Agent Runtime 执行，结果回到 Team 的事件流。

```rust
let researcher = agent::react()
    .model(research_chat)
    .tools(vec![search_tool])
    .build()?;
let writer = agent::chat()
    .model(writer_chat)
    .build()?;

let team = agent::team()
    .leader(agent::react().model(leader_chat))
    .member(agent::SubAgent::new("researcher", researcher)?)
    .member(agent::SubAgent::new("writer", writer)?)
    .handoff("leader", "writer")
    .build()?;
```

团队成员共享外部 `chat_id/session_id` 关联，但保留各自执行状态。成员失败时由 Team/Agent Runtime 根据错误和计划决定重试、反馈或重规划；不要在成员内部偷偷创建第二个 Team 调度器。

`team_assign` 是委派：成员完成后结果回到 Leader，Leader 继续推理。`handoff` 是控制权转交：Leader 把任务交给声明的成员后不再恢复，成员的最终 Assistant Message 就是本次运行的最终 `Complete`，其 `finish_reason` 为 `handoff`。目标只能是构建阶段已经注册的成员，模型只能从声明目标中选择；一次模型响应不能同时发起 Handoff 和其他调用。成员如果进入 `waiting`，运行仍按现有 `reply`/Checkpoint 规则等待和恢复。

Checkpoint 保存的是运行现场，不是任意 Rust Tool Future。尚未提交业务结果的 Tool 恢复时会重新进入方法，但会复用已保存的问题和反馈；已完成的业务结果不会重复提交，外部副作用仍应由工具实现保持幂等。

完整的真实 VLLM 示例见 [`agent_live_handoff.rs`](../examples/agent_live_handoff.rs)。它展示了 Leader、固定成员、`handoff` 声明、真实模型调用和最终事件收口。

---

## 附录 A：示例索引

| 示例 | 说明 |
| --- | --- |
| [`agent_live_deepseek.rs`](../examples/agent_live_deepseek.rs) | DeepSeek Chat Completions、think/text 映射 |
| [`agent_live_tool.rs`](../examples/agent_live_tool.rs) | 真实 VLLM + 真实本地工具调用 |
| [`agent_live_subagent.rs`](../examples/agent_live_subagent.rs) | SubAgent 委派 |
| [`agent_live_team.rs`](../examples/agent_live_team.rs) | Team Leader 和成员 |
| [`agent_live_handoff.rs`](../examples/agent_live_handoff.rs) | Team Leader Handoff，真实 VLLM |
| [`agent_live_three_subagents.rs`](../examples/agent_live_three_subagents.rs) | 多个静态 SubAgent |
| [`agent_memory.rs`](../examples/agent_memory.rs) | Agent 与短/长期 Memory |
| [`agent_middleware.rs`](../examples/agent_middleware.rs) | Middleware 生命周期 |
| [`agent_permission.rs`](../examples/agent_permission.rs) | Permission 策略 |
| [`workflow_events.rs`](../examples/workflow_events.rs) | Workflow Event Stream 和 State |
| [`checkpoint.rs`](../examples/checkpoint.rs) | Checkpoint 保存与恢复 |
| [`component_contracts.rs`](../examples/component_contracts.rs) | 基础组件契约 |
| [`planning_evaluation.rs`](../examples/planning_evaluation.rs) | Planner、Evaluator |
| [`tool_macro.rs`](../examples/tool_macro.rs) | `#[halo::tool]` 函数式 Tool |
| [`compress.rs`](../examples/compress.rs) | Prompt 与压缩 |
| [`short_memory.rs`](../examples/short_memory.rs) | Session/Chat/Long Memory CRUD |
| [`provider_deepseek.rs`](../examples/provider_deepseek.rs) | DeepSeek Provider |
| [`provider_deepseek_vision.rs`](../examples/provider_deepseek_vision.rs) | DeepSeek-V4.1-Flash 图片输入 |
| [`provider_vllm.rs`](../examples/provider_vllm.rs) | VLLM Provider |
| [`provider_multimodal.rs`](../examples/provider_multimodal.rs) | OpenAI-compatible 图片输入与文本输出 |
| [`real_weather_agent.rs`](../examples/real_weather_agent.rs) | DeepSeek + Open-Meteo 真实天气问答 |
| [`console_harness.rs`](../examples/console_harness.rs) | AgentScope Console 风格的真实 Harness 终端交互 |
| [`channel_dingtalk.rs`](../examples/channel_dingtalk.rs) | 钉钉 Stream 渠道和真实 DeepSeek Agent |
| [`channel_feishu.rs`](../examples/channel_feishu.rs) | 飞书 WebSocket 渠道和真实 DeepSeek Agent |

## 附录 B：排错顺序

1. 确认 Rust 版本和 `cargo check --all-targets`。
2. 确认 Provider 的 `base_url`、`api_key`、`model_name`。
3. 确认 Request 的 `messages`、Tool Schema 和 `stream`。
4. 如果 Agent 没有调用工具，检查工具描述、模型能力、系统提示和服务日志。
5. 如果出现 `WAITING`，通过 `reply` 提交对应输入，不要重新创建一个运行。
6. 如果恢复失败，确认使用同一个 Definition/Version 和完整 Checkpoint JSON。
7. 如果 Memory 没有数据，确认 Agent 挂载了 Memory，输入 metadata 含有应用所需的身份字段。
8. 如果 HTTP 返回错误，先查看 Heart `Error { code, message, details }`，再查看 JSON-RPC 映射。

## 附录 C：英文手册

English version: [`USAGE.en.md`](USAGE.en.md)。
