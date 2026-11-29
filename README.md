# Heart

Heart 是一个用 Rust 构建的 Agent 与 Workflow 开发框架，用于把模型、工具、MCP、Skill、Workspace、Memory、Checkpoint 和事件流组合成可运行的智能体与工作流。它从公共组件契约、具体实现到异步运行时提供完整的分层，重点处理执行状态、并发、等待恢复、可观测和扩展。

Heart 可以作为库嵌入现有产品，也可以通过 Server、A2A 和 HTTP 接入外部应用。应用根据自己的场景选择模型、存储和外部服务，再通过统一的 `halo::agent` 入口组合能力。

> **版本状态：Alpha（0.1.x 开发阶段）**
>
> 当前版本是早期 Alpha 版本，不承诺 API 稳定性。公共契约、组件实现和运行时行为仍可能在后续版本中调整。

## 架构分层

- `components`：公共契约，例如 Agent、Model、Message、Event、Tool、Memory、Checkpoint 和 Workspace。
- `core`：可替换的具体组件实现，例如 Provider、Workspace、Sandbox、Memory、压缩和权限后端。
- `runtime`：Agent 与 Workflow 的状态、图关系、执行和恢复。
- `harness`：面向长任务 Agent 的高阶组合能力，例如 Memory、压缩、权限和生命周期编排。

公开入口统一从 `halo::agent` 开始：

```rust
use halo::agent::{self, Cancellation, Input};
```

Agent、Workflow 和公共运行类型都通过这个入口使用；具体实现分别从 `halo::agent::core` 与 `halo::agent::workflow` 访问。Cargo 包名是 `halo-agent`，Rust 库名是 `halo`，当前要求 Rust 1.99.1 或更新版本。

## 安装和快速开始

```bash
cargo add halo-agent
```

完整示例位于 `examples/`，可以先在仓库根目录验证编译：

```bash
cargo check --offline --examples
cargo run --offline --example workflow_events
```

`workflow_events` 是不需要外部服务的契约示例。需要真实模型的 Agent 示例会自动读取仓库根目录
被 Git 忽略的 `.env`，例如：

```dotenv
DEEPSEEK_BASE_URL=https://api.deepseek.com
DEEPSEEK_API_KEY=...
DEEPSEEK_MODEL=deepseek-flash
```

```bash
cargo run --example agent_middleware
cargo run --example agent_permission
cargo run --example agent_memory
cargo run --example planning_evaluation
```

其他模型或外部服务的示例同样只从环境变量读取地址和密钥，不把 Secret 写入源码。VLLM 示例使用 OpenAI-compatible `/v1/chat/completions` 接口：

```bash
HEART_VLLM_BASE_URL=https://example.invalid/v1 \
HEART_VLLM_API_KEY=... \
HEART_VLLM_MODEL=... \
cargo run --example provider_vllm
```

## 使用手册

中文详细手册是项目的主入口，包含 Agent、Workflow、模型 Provider、Tool、MCP、Skill、Workspace、Memory、Checkpoint、事件流、等待恢复、Server、A2A、Team、测试和可运行配方：

- [中文详细使用手册](docs/USAGE.zh-CN.md)
- [English User Manual](docs/USAGE.en.md)

手册中的示例与仓库 `examples/` 一一对应；新增能力应同时补充中文说明、英文说明和可运行示例。

## 示例索引

| 主题 | 示例 |
| --- | --- |
| Chat Agent、Memory | [`examples/agent_memory.rs`](examples/agent_memory.rs) |
| ReAct、Tool、Permission | [`examples/agent_permission.rs`](examples/agent_permission.rs) |
| Team Handoff | [`examples/agent_live_handoff.rs`](examples/agent_live_handoff.rs) |
| SubAgent 委派与子工具 | [`examples/agent_live_subagent.rs`](examples/agent_live_subagent.rs) |
| 多个静态 SubAgent | [`examples/agent_live_three_subagents.rs`](examples/agent_live_three_subagents.rs) |
| Middleware | [`examples/agent_middleware.rs`](examples/agent_middleware.rs) |
| Workflow 事件流 | [`examples/workflow_events.rs`](examples/workflow_events.rs) |
| Checkpoint 保存与恢复 | [`examples/checkpoint.rs`](examples/checkpoint.rs) |
| 基础组件契约（Function、Prompt、Search、Embed、Sandbox、Event） | [`examples/component_contracts.rs`](examples/component_contracts.rs) |
| Planner、Evaluator | [`examples/planning_evaluation.rs`](examples/planning_evaluation.rs) |
| Rust 函数式 Tool 宏 | [`examples/tool_macro.rs`](examples/tool_macro.rs) |
| Prompt 与压缩 | [`examples/compress.rs`](examples/compress.rs) |
| Session/Memory CRUD | [`examples/short_memory.rs`](examples/short_memory.rs) |
| OpenAI-compatible Chat | [`examples/provider_chat.rs`](examples/provider_chat.rs) |
| DeepSeek Chat Completions | [`examples/provider_deepseek.rs`](examples/provider_deepseek.rs) |
| DeepSeek-V4.1-Flash 视觉与文件输入 | [`examples/provider_deepseek_vision.rs`](examples/provider_deepseek_vision.rs) |
| VLLM Chat Completions | [`examples/provider_vllm.rs`](examples/provider_vllm.rs) |
| OpenAI-compatible 多模态图片输入 | [`examples/provider_multimodal.rs`](examples/provider_multimodal.rs) |
| Gemini 音频转写（ASR） | [`examples/provider_gemini_asr.rs`](examples/provider_gemini_asr.rs) |
| 真实天气问答（DeepSeek + Open-Meteo） | [`examples/real_weather_agent.rs`](examples/real_weather_agent.rs) |
| AgentScope Console 风格 Harness | [`examples/console_harness.rs`](examples/console_harness.rs) |

更多示例命令、依赖说明和故障排查见[中文详细使用手册](docs/USAGE.zh-CN.md)。

## 许可证

MIT License。

## 鸣谢

感谢 [Jancd](https://github.com/Jancd) 对项目提出的建议、审阅代码并帮助改进设计与实现。
