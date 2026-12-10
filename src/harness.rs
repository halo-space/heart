//! Opinionated high-level Agent assembly built from Core components.
//!
//! Harness supplies long-task defaults and uses a configured Workspace. It
//! delegates execution to the Runtime ReAct Agent and Core components; it does
//! not introduce a second execution loop or a Workflow lifecycle.
//!
//! The directory modules keep Harness policy and context defaults separate
//! from the assembly builder. Context compression, result offloading and
//! external task control belong here as they are added; their execution still
//! delegates to existing Runtime and Core contracts.

pub(crate) mod context;
pub mod observe;
pub mod policy;

use crate::Cancellation;
use crate::components::agent::{Error, Input};
use crate::components::evaluation::Evaluator;
use crate::components::goal;
use crate::components::model::chat::Chat;
use crate::components::workspace::Workspace;
use crate::core::dispatch::Dispatch;
use crate::runtime::agent::{react, subagent::SubAgent};
use futures_core::Stream;
use std::pin::Pin;
use std::sync::Arc;

pub use context::DEFAULT_SYSTEM_PROMPT;

/// Start building the long-task Harness preset.
pub fn builder() -> Builder {
    let goal = Arc::new(std::sync::Mutex::new(None));
    Builder {
        inner: react::builder().system_prompt(context::system_prompt(None)),
        model: None,
        workspace: None,
        policy: policy::Policy::default(),
        goal,
    }
}

/// High-level assembly builder. Core Agent tools remain individually
/// configurable; the Harness only adds its long-task defaults and composition.
pub struct Builder {
    inner: react::Builder,
    model: Option<context::ContextChat>,
    workspace: Option<Dispatch>,
    policy: policy::Policy,
    goal: Arc<std::sync::Mutex<Option<Arc<dyn goal::Store>>>>,
}

impl Builder {
    pub fn model<N>(mut self, model: N) -> Self
    where
        N: Chat + 'static,
    {
        self.model = Some(context::ContextChat::new(model, Arc::clone(&self.goal)));
        self
    }

    /// Replace the Harness long-task prompt with an application prompt.
    pub fn system_prompt(mut self, prompt: impl Into<String>) -> Self {
        let prompt = prompt.into();
        self.inner = self
            .inner
            .system_prompt(context::system_prompt(Some(&prompt)));
        self
    }

    /// Use a Workspace with its configured tools and backend-specific tools.
    /// Local file adapters and Server database tools keep their own schemas;
    /// Harness does not require file methods or construct a second dispatcher.
    #[allow(private_bounds)]
    pub fn workspace<W>(mut self, workspace: W) -> Self
    where
        W: Workspace + 'static,
    {
        self.workspace = Some(Dispatch::workspace(workspace));
        self
    }

    /// Register application Tools on the wrapped Agent.
    ///
    /// Workspace-backed tools stay available through `workspace`; this method
    /// is for ordinary application tools that are not owned by a Workspace.
    pub fn tools<I>(mut self, tools: I) -> Self
    where
        I: crate::core::dispatch::ToolInputs,
    {
        self.inner = self.inner.tools(tools);
        self
    }

    pub fn subagents(mut self, subagents: impl IntoIterator<Item = SubAgent>) -> Self {
        self.inner = self.inner.subagents(subagents);
        self
    }

    /// Register Agent middleware on the wrapped Agent.
    ///
    /// Workflow Nodes and Tools keep their own execution contracts.
    pub fn middleware<H: crate::middleware::Middleware + 'static>(mut self, middleware: H) -> Self {
        self.inner = self.inner.middleware(middleware);
        self
    }

    pub fn permission<P: crate::permission::Permission + 'static>(mut self, permission: P) -> Self {
        self.inner = self.inner.permission(permission);
        self
    }

    pub fn evaluator<E: Evaluator + 'static>(mut self, evaluator: E) -> Self {
        self.inner = self.inner.evaluator(evaluator);
        self
    }

    pub fn checkpoint<C: crate::checkpoint::Checkpoint + 'static>(mut self, checkpoint: C) -> Self {
        self.inner = self.inner.checkpoint(checkpoint);
        self
    }

    pub fn memory<N>(mut self, config: crate::runtime::memory::Config<N>) -> Self
    where
        N: crate::memory::Memory + 'static,
    {
        self.inner = self.inner.memory(config);
        self
    }

    pub fn with_max_iters(mut self, max_iters: usize) -> Self {
        self.policy.max_iters = max_iters;
        self.inner = self.inner.with_max_iters(max_iters);
        self
    }

    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.policy.max_concurrency = max_concurrency;
        self.inner = self.inner.with_max_concurrency(max_concurrency);
        self
    }

    pub fn with_id_fn<F>(mut self, id_fn: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        self.inner = self.inner.with_id_fn(id_fn);
        self
    }

    /// Attach the durable Goal backend. Runtime Checkpoints and Memory remain
    /// separate stores with their existing responsibilities.
    pub fn goal<S>(self, store: S) -> Self
    where
        S: goal::Store + 'static,
    {
        *self
            .goal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(store));
        self
    }
}

impl Builder {
    /// Finish the long-task preset. This only assembles the configured Core
    /// components and the existing ReAct runtime; it does not start a run.
    /// The returned Agent keeps `run` and `reply` semantics identical to the
    /// direct `agent::react()` builder.
    pub fn build(self) -> Result<Agent, Error> {
        self.policy.validate()?;
        let requires_chat_id = self
            .goal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some();
        let dispatch = Dispatch::new().merge(self.workspace.unwrap_or_default())?;
        let model = self
            .model
            .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "harness requires a model"))?;
        let inner = self.inner.model(model).with_dispatch(dispatch).build()?;
        Ok(Agent {
            inner,
            requires_chat_id,
        })
    }
}

/// Long-task Harness Agent. All execution semantics remain those of the
/// wrapped Runtime ReAct Agent and its configured Core components.
pub struct Agent {
    inner: react::Agent<context::ContextChat>,
    requires_chat_id: bool,
}

impl crate::agent::Agent for Agent {
    type State = crate::agent::State;
    type Reply = crate::agent::reply::Handle;
    type Stream = Pin<Box<dyn Stream<Item = Result<crate::event::Event, Error>> + Send + 'static>>;

    async fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<crate::agent::Run<Self::Stream>, Error> {
        if self.requires_chat_id && chat_id <= 0 {
            return Err(Error::new("INVALID_ARGUMENTS", "chat_id must be positive"));
        }
        let events = self
            .inner
            .run(cancellation, session_id, chat_id, input, stream)
            .await?;
        Ok(events.map(move |stream| {
            Box::pin(context::Stream::new(stream, Some(chat_id))) as Self::Stream
        }))
    }

    async fn reply(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
    ) -> Result<(), Error> {
        if self.requires_chat_id && chat_id <= 0 {
            return Err(Error::new("INVALID_ARGUMENTS", "chat_id must be positive"));
        }
        self.inner
            .reply(cancellation, session_id, chat_id, input)
            .await
    }
}
