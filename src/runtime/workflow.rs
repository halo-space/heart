//! Static Workflow definition and compilation.
//!
//! Static Workflow definitions and their executable Pregel runtime. The
//! builder records an immutable graph definition and the runtime owns the
//! single mutable graph state for one `session_id` and `chat_id`.

mod admission;
mod events;
pub mod graph;
pub mod node;
pub mod tool;
pub mod wait;

use serde_json::Value;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;

use crate::Error;
use crate::components::agent::{Input, Payload};
use crate::components::message::{Messages, Role};
use crate::components::node::{Signal, View};
use crate::runtime::memory::Memory;
use crate::runtime::workflow::node::ExecutionRef;

pub use graph::{
    Builder, Compile, Conditional, Definition, Edge, Endpoint, FailureRelation, FanOut,
    FieldSource, GraphDefinition, GraphError, GraphReference, InputBinding, JoinEdge, Loop,
    NodeAttrs, NodeDefinition, RetryPolicy, Schema, State, Status, Wait,
};

/// Create a Workflow Builder from a loaded Native DSL value.
///
/// Parsing and static validation happen here. Applications do not construct
/// or receive an intermediate parsed graph value.
pub fn from_dsl(value: Value) -> Result<Builder, GraphError> {
    let parsed = crate::core::workflow::dsl::parse_value(value)?;
    Builder::from_parsed(parsed)
}

/// Unified public construction entry for Workflow definitions.
pub mod builder {
    pub use super::graph::Builder;

    pub fn new(definition_id: impl Into<String>) -> Builder {
        Builder::new(definition_id)
    }
}

/// Static Native DSL parsing exposed beside the Workflow builder. The parser
/// implementation remains in Core and does not acquire Runtime dependencies.
pub mod dsl {
    pub use crate::core::workflow::dsl::*;
}

pub(crate) use crate::core::workflow::code::Code;

type CheckpointSave = Arc<
    dyn Fn(
            i64,
            Value,
            crate::Cancellation,
        ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'static>>
        + Send
        + Sync,
>;

type CheckpointLoad = Arc<
    dyn Fn(
            i64,
            crate::Cancellation,
        ) -> Pin<Box<dyn Future<Output = Result<Value, Error>> + Send + 'static>>
        + Send
        + Sync,
>;

/// State-owning Workflow runtime façade.
///
/// Scheduling policy and actual async Node invocation remain outside this
/// façade; every mutation is delegated to the single graph State so callers
/// cannot accidentally maintain a second execution model.
pub struct Runtime {
    workflow: Compile,
    engine: Arc<Mutex<Option<Slot>>>,
    replies: crate::runtime::agent::reply::Hub,
    next_exec_id: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    max_concurrency: usize,
    memory: Memory,
    checkpoint_load: Option<CheckpointLoad>,
    checkpoint_save: Option<CheckpointSave>,
}

struct Slot {
    session_id: i64,
    chat_id: i64,
    engine: Option<Engine>,
    active: bool,
}

#[derive(Clone)]
pub(crate) struct RecoveryReply {
    pub response: Messages,
    pub input: Input,
    pub path: Vec<graph::ReplyExecution>,
}

/// Moves the one execution into its original stream and returns it on drop.
/// No mutex guard crosses await, no cloned live State or public handle exists.
struct ExecutionOwner {
    engine: Option<Engine>,
    session_id: i64,
    chat_id: i64,
    home: Arc<Mutex<Option<Slot>>>,
}
impl std::ops::Deref for ExecutionOwner {
    type Target = Engine;
    fn deref(&self) -> &Engine {
        self.engine.as_ref().expect("owned Workflow execution")
    }
}
impl std::ops::DerefMut for ExecutionOwner {
    fn deref_mut(&mut self) -> &mut Engine {
        self.engine.as_mut().expect("owned Workflow execution")
    }
}
impl Drop for ExecutionOwner {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.as_mut()
            && !matches!(
                engine.state.status,
                Status::Succeeded | Status::Failed | Status::Cancelled
            )
            && engine.state.mark_waiting()
        {
            // Dropping a live stream is an explicit loss of the consumer, not
            // a second cancellation state. Keep the resumable execution and
            // expose it as the existing paused/waiting state so the next
            // checkpoint or reply can continue from the same State without
            // re-running completed work.
            engine.state.status = Status::Paused;
        }
        let mut slot = self.home.lock().expect("Workflow execution lock poisoned");
        *slot = Some(Slot {
            session_id: self.session_id,
            chat_id: self.chat_id,
            engine: self.engine.take(),
            active: false,
        });
    }
}

#[allow(dead_code)]
impl Runtime {
    /// Execute one workflow while supplying deterministic execution IDs.
    ///
    /// This is hidden from the stable application API and exists for
    /// integration-level runtime verification outside the library crate.
    pub(crate) async fn execute(
        &mut self,
        initial: Messages,
        ids: Arc<dyn Fn() -> i64 + Send + Sync>,
        cancellation: crate::Cancellation,
    ) -> Result<Messages, Error> {
        self.engine_mut().execute(initial, ids, cancellation).await
    }
    /// Construct a Runtime from an already compiled Workflow definition.
    ///
    /// `Compile` is immutable and can be cloned cheaply for multiple Chat
    /// runtimes. Each Runtime owns one mutable State, while `run` and `reply`
    /// continue to receive the explicit `session_id` and `chat_id`.
    pub fn with_compile(workflow: Compile) -> Self {
        Self {
            workflow,
            engine: Arc::new(Mutex::new(None)),
            replies: Default::default(),
            next_exec_id: None,
            max_concurrency: 100,
            memory: Memory::default(),
            checkpoint_load: None,
            checkpoint_save: None,
        }
    }

    /// Internal snapshot constructor retained for embedded recovery tests.
    ///
    /// Application recovery uses [`Runtime::with_compile`] with the same Compile and
    /// Checkpoint. The runtime loads the current snapshot when `run` or
    /// `reply` receives its `chat_id`.
    #[doc(hidden)]
    pub fn from_snapshot(chat_id: i64, workflow: Compile, snapshot: Value) -> Result<Self, Error> {
        let engine = Engine::from_snapshot(chat_id, chat_id, workflow.clone(), snapshot)?;
        let runtime = Self {
            workflow,
            engine: Arc::new(Mutex::new(Some(Slot {
                session_id: chat_id,
                chat_id,
                engine: Some(engine),
                active: false,
            }))),
            replies: Default::default(),
            next_exec_id: None,
            max_concurrency: 100,
            memory: Memory::default(),
            checkpoint_load: None,
            checkpoint_save: None,
        };
        Ok(runtime)
    }
    /// Set the application-owned execution ID generator used by this runtime.
    ///
    /// Heart deliberately does not invent business IDs. Applications can
    /// provide their Snowflake or other `i64` generator once when creating or
    /// restoring a runtime, then call `run` without carrying that dependency
    /// through every execution call.
    pub fn with_id_fn<F>(mut self, id_fn: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        self.next_exec_id = Some(Arc::new(id_fn));
        self
    }
    fn engine_mut(&mut self) -> &mut Engine {
        Arc::get_mut(&mut self.engine)
            .expect("workflow execution is owned by an active stream")
            .get_mut()
            .expect("workflow execution lock poisoned")
            .as_mut()
            .and_then(|slot| slot.engine.as_mut())
            .expect("drop the Workflow run stream before mutating State")
    }
    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Result<Self, Error> {
        if max_concurrency == 0 || max_concurrency > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "max_concurrency must be positive and within the supported permit limit",
            ));
        }
        self.max_concurrency = max_concurrency;
        let slot = Arc::get_mut(&mut self.engine)
            .expect("workflow configuration is owned by an active stream")
            .get_mut()
            .expect("workflow execution lock poisoned");
        if let Some(engine) = slot.as_mut().and_then(|slot| slot.engine.as_mut()) {
            engine.max_concurrency = max_concurrency;
        }
        Ok(self)
    }
    pub fn memory<M>(mut self, config: crate::runtime::memory::Config<M>) -> Result<Self, Error>
    where
        M: crate::memory::Memory + 'static,
    {
        config.validate()?;
        let mut memory = Memory::default();
        memory.set(config);
        self.memory = memory.clone();
        let slot = Arc::get_mut(&mut self.engine)
            .expect("workflow configuration is owned by an active stream")
            .get_mut()
            .expect("workflow execution lock poisoned");
        if let Some(engine) = slot.as_mut().and_then(|slot| slot.engine.as_mut()) {
            engine.memory = Some(memory.clone());
        }
        Ok(self)
    }
    pub fn with_checkpoint<C: crate::checkpoint::Checkpoint + 'static>(
        mut self,
        checkpoint: C,
    ) -> Self {
        let checkpoint = Arc::new(checkpoint);
        let load_checkpoint = checkpoint.clone();
        let load: CheckpointLoad = Arc::new(move |id, cancellation| {
            let checkpoint = load_checkpoint.clone();
            Box::pin(async move { checkpoint.load(id, &cancellation).await })
        });
        let save: CheckpointSave = Arc::new(move |id, state, cancellation| {
            let checkpoint = checkpoint.clone();
            Box::pin(async move {
                checkpoint.validate_state(&state)?;
                checkpoint.save(id, state, &cancellation).await
            })
        });
        self.checkpoint_load = Some(load);
        self.checkpoint_save = Some(save.clone());
        let slot = Arc::get_mut(&mut self.engine)
            .expect("workflow configuration is owned by an active stream")
            .get_mut()
            .expect("workflow execution lock poisoned");
        if let Some(engine) = slot.as_mut().and_then(|slot| slot.engine.as_mut()) {
            engine.checkpoint = Some(save.clone());
        }
        self
    }
    pub fn definition(&self) -> &Definition {
        self.workflow.definition()
    }
    #[doc(hidden)]
    pub fn chat_id(&self) -> Option<i64> {
        self.engine
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|slot| slot.chat_id))
    }
    /// Borrow the sole State after dropping/finishing the execution stream.
    /// Live feedback uses reply and never locks or copies this State.
    pub fn state(&mut self) -> &State {
        &self.engine_mut().state
    }
    /// Low-level mutable access for in-crate orchestration and recovery tests.
    pub(crate) fn state_mut(&mut self) -> &mut State {
        &mut self.engine_mut().state
    }
    pub(crate) fn ready_nodes(&mut self) -> Vec<String> {
        self.engine_mut().ready_nodes()
    }
    pub(crate) fn start_batch(
        &mut self,
        executions: Vec<(String, i64, Vec<ExecutionRef>)>,
    ) -> Result<(), Error> {
        self.engine_mut().start_batch(executions)
    }
    pub(crate) fn complete(
        &mut self,
        node_id: &str,
        exec_id: i64,
        messages: Messages,
        to: Vec<String>,
    ) -> Result<(), Error> {
        self.engine_mut().complete(node_id, exec_id, messages, to)
    }
    /// Internal state transition used by the runtime after a `reply`.
    ///
    /// Applications submit external feedback through [`Runtime::reply`].
    pub(crate) fn resume(&mut self, node_id: &str, response: Messages) -> Result<(), Error> {
        self.engine_mut().resume(node_id, response)
    }
    pub(crate) fn advance_step(&mut self) -> bool {
        self.engine_mut().advance_step()
    }
    pub fn snapshot(&self) -> Result<Value, Error> {
        let guard = self
            .engine
            .try_lock()
            .map_err(|_| Error::new("CONFLICT", "Workflow State is owned by its active stream"))?;
        let slot = guard
            .as_ref()
            .ok_or_else(|| Error::new("CONFLICT", "Workflow has not been run yet"))?;
        slot.engine
            .as_ref()
            .ok_or_else(|| Error::new("CONFLICT", "Workflow State is owned by its active stream"))?
            .snapshot()
    }
    pub fn snapshot_for(&self, chat_id: i64) -> Result<Value, Error> {
        let guard = self
            .engine
            .try_lock()
            .map_err(|_| Error::new("CONFLICT", "Workflow State is owned by its active stream"))?;
        let slot = guard
            .as_ref()
            .ok_or_else(|| Error::new("NOT_FOUND", "Workflow chat state not found"))?;
        if slot.chat_id != chat_id {
            return Err(Error::new("NOT_FOUND", "Workflow chat state not found"));
        }
        slot.engine
            .as_ref()
            .ok_or_else(|| Error::new("CONFLICT", "Workflow State is owned by its active stream"))?
            .snapshot()
    }
    pub async fn save_checkpoint<C: crate::checkpoint::Checkpoint + ?Sized>(
        &self,
        checkpoint: &C,
        cancellation: &crate::Cancellation,
    ) -> Result<(), Error> {
        let state = self.snapshot()?;
        // The current local State identity is established by the first
        // `run` or `reply` call. Reading it back from the serialized snapshot
        // could turn malformed state into a public panic.
        let id = self
            .chat_id()
            .ok_or_else(|| Error::new("CONFLICT", "Workflow has not been run yet"))?;
        checkpoint.validate_state(&state)?;
        checkpoint.save(id, state, cancellation).await
    }

    fn configure(&self, engine: &mut Engine) {
        engine.max_concurrency = self.max_concurrency;
        engine.memory = Some(self.memory.clone());
        engine.checkpoint = self.checkpoint_save.clone();
    }

    async fn ensure_engine(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &crate::Cancellation,
    ) -> Result<(), Error> {
        if chat_id <= 0 {
            return Err(Error::new("INVALID_ARGUMENTS", "chat_id must be positive"));
        }
        {
            let slot = self
                .engine
                .lock()
                .map_err(|_| Error::new("CONFLICT", "Workflow execution lock poisoned"))?;
            if let Some(slot) = slot.as_ref() {
                if slot.session_id == session_id && slot.chat_id == chat_id {
                    return Ok(());
                }
                return Err(Error::new(
                    "CONFLICT",
                    "Workflow Runtime is already bound to another session/chat; create a new Runtime",
                ));
            }
        }

        let mut engine = match &self.checkpoint_load {
            Some(load) => match load(chat_id, cancellation.clone()).await {
                Ok(snapshot) => {
                    Engine::from_snapshot(session_id, chat_id, self.workflow.clone(), snapshot)?
                }
                Err(error) if error.code == "NOT_FOUND" => {
                    Engine::new(session_id, chat_id, self.workflow.clone())?
                }
                Err(error) => return Err(error),
            },
            None => Engine::new(session_id, chat_id, self.workflow.clone())?,
        };
        self.configure(&mut engine);

        let mut slot = self
            .engine
            .lock()
            .map_err(|_| Error::new("CONFLICT", "Workflow execution lock poisoned"))?;
        if let Some(current) = slot.as_ref() {
            if current.session_id == session_id && current.chat_id == chat_id {
                return Ok(());
            }
            return Err(Error::new(
                "CONFLICT",
                "Workflow Runtime is already bound to another session/chat; create a new Runtime",
            ));
        }
        *slot = Some(Slot {
            session_id,
            chat_id,
            engine: Some(engine),
            active: false,
        });
        Ok(())
    }

    fn input_with_identity(mut messages: Messages, session_id: i64, chat_id: i64) -> Messages {
        let index = messages
            .0
            .iter()
            .rposition(|message| message.role == Role::User)
            .or_else(|| messages.0.len().checked_sub(1));
        if let Some(index) = index {
            let message = &mut messages.0[index];
            message
                .metadata
                .insert("session_id".into(), session_id.into());
            message.metadata.insert("chat_id".into(), chat_id.into());
        }
        messages
    }
    /// Submit to the actual feedback Step. Outputs stay on the original run stream.
    /// This value scopes the reply submission; it does not cancel other Workflow or Agent runs.
    pub async fn reply(
        &self,
        session_id: i64,
        chat_id: i64,
        response: Messages,
        cancellation: crate::Cancellation,
    ) -> Result<(), Error> {
        if response.as_slice().len() != 1 {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "one feedback submission must identify one question Message",
            ));
        }
        self.ensure_engine(session_id, chat_id, &cancellation)
            .await?;
        let response = Self::input_with_identity(response, session_id, chat_id);
        let input = messages_to_agent_input(&response);
        match self.replies.submit(input.clone(), &cancellation) {
            Ok(()) => Ok(()),
            Err(error) if error.code == "NOT_FOUND" => {
                let Ok(mut slot) = self.engine.try_lock() else {
                    return Err(error);
                };
                let Some(slot) = slot.as_mut() else {
                    return Err(error);
                };
                if slot.session_id != session_id || slot.chat_id != chat_id {
                    return Err(error);
                };
                if slot.active {
                    return Err(Error::new(
                        "CONFLICT",
                        "Workflow already has an active run stream",
                    ));
                }
                let Some(engine) = slot.engine.as_mut() else {
                    return Err(error);
                };
                engine.reply_saved(response, input, &cancellation)
            }
            Err(error) => Err(error),
        }
    }
    /// Start one Workflow run with its own cancellation scope.
    ///
    /// Create a fresh [`crate::Cancellation`] for each independent run. Clones
    /// may be shared with work spawned by this run, but should not be reused
    /// across independent Agent, Workflow, or Harness executions.
    pub async fn run(
        &self,
        session_id: i64,
        chat_id: i64,
        initial_messages: Messages,
        stream: bool,
        cancellation: crate::Cancellation,
    ) -> Result<
        Pin<
            Box<
                dyn futures_core::Stream<Item = Result<crate::event::Event, Error>>
                    + Send
                    + 'static,
            >,
        >,
        Error,
    > {
        let next_exec_id = self.next_exec_id.clone().ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENTS",
                "workflow requires an execution ID function",
            )
        })?;
        self.ensure_engine(session_id, chat_id, &cancellation)
            .await?;
        let initial_messages = Self::input_with_identity(initial_messages, session_id, chat_id);
        let mut engine = {
            let mut home = self
                .engine
                .try_lock()
                .map_err(|_| Error::new("CONFLICT", "Workflow already has an active run stream"))?;
            let slot = home
                .as_mut()
                .filter(|slot| slot.session_id == session_id && slot.chat_id == chat_id)
                .ok_or_else(|| Error::new("NOT_FOUND", "Workflow chat state not found"))?;
            if slot.active {
                return Err(Error::new(
                    "CONFLICT",
                    "Workflow already has an active run stream",
                ));
            }
            let engine = slot.engine.as_mut().ok_or_else(|| {
                Error::new("CONFLICT", "Workflow already has an active run stream")
            })?;
            if engine.state.initial.is_none() {
                engine.state.stream = stream;
            }
            engine.validate_run_input(&initial_messages)?;
            slot.active = true;
            ExecutionOwner {
                engine: slot.engine.take(),
                session_id,
                chat_id,
                home: Arc::clone(&self.engine),
            }
        };
        let mut metadata = messages_to_agent_input(&initial_messages).metadata;
        metadata.insert("session_id".into(), session_id.into());
        metadata.insert("chat_id".into(), chat_id.into());
        let interaction = self.replies.start(metadata)?;
        if engine.accepts_saved_replies {
            interaction.restore_order(wait::ids(&engine.state)?);
        }
        let owner = interaction.owner();
        let limit = engine.max_concurrency;
        let output = events::stream(events::Output::default(), chat_id, async move {
            let _owner = owner;
            admission::run(
                limit,
                events::with_interaction(
                    interaction,
                    engine.execute(initial_messages, next_exec_id, cancellation),
                ),
            )
            .await
        });
        if stream {
            Ok(Box::pin(output))
        } else {
            Ok(Box::pin(output.filter_map(|event| async move {
                match event {
                    Ok(crate::event::Event::Delta { .. }) => None,
                    other => Some(other),
                }
            })))
        }
    }
}

pub(crate) mod execution;
use execution::Engine;
#[allow(unused_imports)]
pub(crate) use execution::{Outcome, Target, invoke_with_retry};
pub(super) use execution::{attempt_question, messages_to_agent_input};
