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
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures_core::Stream;
use futures_util::StreamExt;
use std::task::{Context, Poll};

use crate::Error;
use crate::components::agent::Input;
use crate::components::message::Messages;
use crate::components::node::Signal;
use crate::core::workflow::SYSTEM_TIME;
use crate::runtime::{memory::Memory, system_time};

pub use graph::{
    Builder, Compile, Conditional, Definition, Edge, Endpoint, FailureRelation, FanOut,
    FieldSource, GraphDefinition, GraphError, GraphReference, InputBinding, JoinEdge, Loop,
    NodeAttrs, NodeDefinition, RetryPolicy, Schema, State, Status, Wait,
};

/// Reusable Workflow definition and execution configuration.
///
/// A `Workflow` does not represent one session or chat. Each call to `run`
/// returns its own `Run` handle for the supplied identity. Configuration
/// changes apply to subsequent runs; existing executions retain their configuration.
pub struct Workflow {
    runtime: Runtime,
}

/// One running Workflow and its event stream.
///
/// The handle owns the stream and the identity used to route replies. It is
/// independent from other handles created from the same `Workflow` value.
pub struct Run {
    stream: Pin<Box<dyn Stream<Item = Result<crate::event::Event, Error>> + Send + 'static>>,
    contexts: Arc<Mutex<BTreeMap<Key, Option<Engine>>>>,
    replies: crate::runtime::reply::Hub,
    session_id: i64,
    chat_id: i64,
    state: Arc<Mutex<Option<State>>>,
}

impl Unpin for Run {}

impl Stream for Run {
    type Item = Result<crate::event::Event, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.stream.as_mut().poll_next(cx)
    }
}

impl Run {
    /// Read in-memory State while this Workflow is running or waiting.
    pub fn state(&self) -> Result<State, Error> {
        self.state
            .lock()
            .map_err(|_| Error::new("INVALID_STATE", "Workflow State lock poisoned"))?
            .clone()
            .ok_or_else(|| Error::new("NOT_FOUND", "Workflow run has ended"))
    }

    /// Submit feedback to this run's waiting step.
    pub async fn reply(
        &self,
        cancellation: crate::Cancellation,
        input: Input,
    ) -> Result<(), Error> {
        let message = crate::runtime::reply::message(input, self.session_id, self.chat_id)?;
        if self
            .state
            .lock()
            .map_err(|_| Error::new("INVALID_STATE", "Workflow State lock poisoned"))?
            .is_none()
        {
            return Err(Error::new("NOT_FOUND", "Workflow run has ended"));
        }
        let response = Messages::new([message.clone()]);
        let input = crate::components::payload::from_message(&message);
        match self.replies.submit(message.clone(), &cancellation) {
            Ok(()) => Ok(()),
            Err(error) if error.code == crate::ErrorCode::NotFound => {
                let mut contexts = self
                    .contexts
                    .lock()
                    .map_err(|_| Error::new("INVALID_STATE", "Workflow execution lock poisoned"))?;
                let Some(slot) = contexts.get_mut(&(self.session_id, self.chat_id)) else {
                    return Err(error);
                };
                let Some(engine) = slot.as_mut() else {
                    return Err(error);
                };
                engine.reply_saved(response, input, message, &cancellation)
            }
            Err(error) => Err(error),
        }
    }
}

/// Create a reusable Workflow from an immutable compiled definition.
pub fn with_compile(workflow: Compile) -> Workflow {
    Workflow {
        runtime: Runtime::with_compile(workflow),
    }
}

impl Workflow {
    pub fn with_checkpoint<C: crate::checkpoint::Checkpoint + 'static>(
        self,
        checkpoint: C,
    ) -> Self {
        Self {
            runtime: self.runtime.with_checkpoint(checkpoint),
        }
    }

    pub fn with_id_fn<F>(self, id_fn: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        Self {
            runtime: self.runtime.with_id_fn(id_fn),
        }
    }

    /// Set the clock sampled once when a new Workflow run is initialized.
    /// The value is saved in the initial Message and reused on recovery.
    pub fn system_time<F>(mut self, system_time: F) -> Self
    where
        F: Fn() -> String + Send + Sync + 'static,
    {
        self.runtime.system_time = Arc::new(system_time);
        self
    }

    pub fn with_max_concurrency(self, max_concurrency: usize) -> Result<Self, Error> {
        Ok(Self {
            runtime: self.runtime.with_max_concurrency(max_concurrency)?,
        })
    }

    pub async fn run(
        &self,
        cancellation: crate::Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<Run, Error> {
        let (events, state) = self
            .runtime
            .run_with_state(cancellation, session_id, chat_id, input, stream)
            .await?;
        Ok(Run {
            stream: events,
            contexts: Arc::clone(&self.runtime.contexts),
            replies: self.runtime.replies.clone(),
            session_id,
            chat_id,
            state,
        })
    }
}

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
            i64,
            crate::Cancellation,
        ) -> Pin<Box<dyn Future<Output = Result<Value, Error>> + Send + 'static>>
        + Send
        + Sync,
>;

/// Reusable Workflow runtime configuration.
///
/// `Compile` and the execution options are reusable across chats. The runtime
/// creates an isolated internal slot lazily for each `(session_id, chat_id)`
/// pair. A slot owns that run's mutable graph state and is never used as a
/// fallback for another chat. The slot table is an internal lifecycle detail,
/// not a public registry or a second State model.
struct Runtime {
    workflow: Compile,
    contexts: Arc<Mutex<BTreeMap<Key, Option<Engine>>>>,
    replies: crate::runtime::reply::Hub,
    next_exec_id: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    max_concurrency: usize,
    memory: Memory,
    checkpoint_load: Option<CheckpointLoad>,
    checkpoint_save: Option<CheckpointSave>,
    system_time: system_time::Source,
}

type Key = (i64, i64);

#[derive(Clone)]
pub(crate) struct RecoveryReply {
    pub response: Messages,
    pub input: Input,
    pub path: Vec<graph::ReplyExecution>,
}

/// Reserves one Chat while loading or driving its engine. Drop returns
/// unfinished work to its own slot and removes settled runs.
struct ExecutionOwner {
    engine: Option<Engine>,
    key: Key,
    home: Arc<Mutex<BTreeMap<Key, Option<Engine>>>>,
    reply_owner: Option<crate::runtime::reply::Owner>,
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
        drop(self.reply_owner.take());
        let mut engine = self.engine.take();
        if let Some(current) = &mut engine {
            if current.terminal() {
                // The handle observes live work only, even if this terminal
                // state must be retained for a failed Checkpoint submission.
                if let Some(state) = &current.state_observer
                    && let Ok(mut state) = state.lock()
                {
                    *state = None;
                }
                if current.pending_result.is_none() {
                    engine = None;
                }
            } else {
                if current.state.mark_waiting() {
                    current.state.status = Status::Paused;
                }
                current.observe_state();
            }
        }
        let mut contexts = self.home.lock().expect("Workflow execution lock poisoned");
        match engine {
            Some(mut engine) => {
                engine.state_observer = None;
                contexts.insert(self.key, Some(engine));
            }
            None => {
                contexts.remove(&self.key);
            }
        }
    }
}

impl Runtime {
    /// Configure execution for an already compiled Workflow definition.
    ///
    /// `Compile` is immutable and can be cloned cheaply. Each `(session_id,
    /// chat_id)` run receives its own mutable State, while `run` and `reply`
    /// use the explicit identities or those bound to the run handle.
    fn with_compile(workflow: Compile) -> Self {
        Self {
            workflow,
            contexts: Arc::new(Mutex::new(BTreeMap::new())),
            replies: Default::default(),
            next_exec_id: None,
            max_concurrency: 100,
            memory: Memory::default(),
            checkpoint_load: None,
            checkpoint_save: None,
            system_time: system_time::default(),
        }
    }

    /// Set the application-owned execution ID generator used by this runtime.
    ///
    /// Heart deliberately does not invent business IDs. Applications can
    /// provide their Snowflake or other `i64` generator once when creating or
    /// restoring a runtime, then call `run` without carrying that dependency
    /// through every execution call.
    fn with_id_fn<F>(mut self, id_fn: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        self.next_exec_id = Some(Arc::new(id_fn));
        self
    }

    fn with_max_concurrency(mut self, max_concurrency: usize) -> Result<Self, Error> {
        if max_concurrency == 0 || max_concurrency > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "max_concurrency must be positive and within the supported permit limit",
            ));
        }
        self.max_concurrency = max_concurrency;

        Ok(self)
    }
    #[allow(dead_code)]
    fn memory<M>(mut self, config: crate::runtime::memory::Config<M>) -> Result<Self, Error>
    where
        M: crate::memory::Memory + 'static,
    {
        config.validate()?;
        let mut memory = Memory::default();
        memory.set(config);
        self.memory = memory.clone();

        Ok(self)
    }
    fn with_checkpoint<C: crate::checkpoint::Checkpoint + 'static>(
        mut self,
        checkpoint: C,
    ) -> Self {
        let checkpoint = Arc::new(checkpoint);
        let load_checkpoint = checkpoint.clone();
        let load: CheckpointLoad = Arc::new(move |session_id, chat_id, cancellation| {
            let checkpoint = load_checkpoint.clone();
            Box::pin(async move { checkpoint.load(session_id, chat_id, &cancellation).await })
        });
        let save: CheckpointSave = Arc::new(move |session_id, chat_id, state, cancellation| {
            let checkpoint = checkpoint.clone();
            Box::pin(async move {
                checkpoint.validate_state(&state)?;
                checkpoint
                    .save(session_id, chat_id, state, &cancellation)
                    .await
            })
        });
        self.checkpoint_load = Some(load);
        self.checkpoint_save = Some(save);

        self
    }
    fn configure(&self, engine: &mut Engine) {
        engine.max_concurrency = self.max_concurrency;
        engine.memory = Some(self.memory.clone());
        engine.checkpoint = self.checkpoint_save.clone();
    }

    async fn engine(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &crate::Cancellation,
    ) -> Result<ExecutionOwner, Error> {
        if session_id <= 0 || chat_id <= 0 {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "session_id and chat_id must be positive",
            ));
        }
        let key = (session_id, chat_id);
        // Reserve before loading. Other Chats can use the Workflow during I/O,
        // and the same Chat cannot load a second copy of an active execution.
        let engine = {
            let mut contexts = self
                .contexts
                .lock()
                .map_err(|_| Error::new("INVALID_STATE", "Workflow execution lock poisoned"))?;
            match contexts.entry(key) {
                Entry::Occupied(mut slot) => Some(slot.get_mut().take().ok_or_else(|| {
                    Error::new("CONFLICT", "Workflow already has an active run stream")
                })?),
                Entry::Vacant(slot) => {
                    slot.insert(None);
                    None
                }
            }
        };
        let mut owner = ExecutionOwner {
            engine,
            key,
            home: Arc::clone(&self.contexts),
            reply_owner: None,
        };
        if owner.engine.is_none() {
            let mut engine = match &self.checkpoint_load {
                Some(load) => match load(session_id, chat_id, cancellation.clone()).await {
                    Ok(snapshot) => {
                        Engine::load(session_id, chat_id, self.workflow.clone(), snapshot)?
                    }
                    Err(error) if error.code == crate::ErrorCode::NotFound => {
                        Engine::new(session_id, chat_id, self.workflow.clone())?
                    }
                    Err(error) => return Err(error),
                },
                None => Engine::new(session_id, chat_id, self.workflow.clone())?,
            };
            self.configure(&mut engine);
            owner.engine = Some(engine);
        }
        Ok(owner)
    }

    fn input_with_identity(
        mut messages: Messages,
        session_id: i64,
        chat_id: i64,
    ) -> Result<Messages, Error> {
        let index = execution::current_message_index(&messages)?;
        if let Some(index) = index {
            let message = &mut messages.0[index];
            message
                .metadata
                .insert("session_id".into(), session_id.into());
            message.metadata.insert("chat_id".into(), chat_id.into());
        }
        Ok(messages)
    }

    /// Project one public `Input` into the initial Workflow message.
    ///
    /// Structured JSON fields belong to `Message.values` so Nodes can read
    /// them through `attrs.input`. Non-JSON payloads remain ordered Message
    /// parts and keep the same shape used by Agent input.
    fn input_messages(input: Input, session_id: i64, chat_id: i64) -> Result<Messages, Error> {
        // An empty envelope means that the caller is starting or restoring a
        // workflow whose initial message history is already represented by
        // the Runtime/Checkpoint. Do not invent an empty User message, since
        // that would make a restored empty history look like a new input.
        if input.payload.is_empty() && input.metadata.is_empty() {
            return Ok(Messages::default());
        }
        let mut message =
            crate::components::payload::message_with_reserved(input, Some(SYSTEM_TIME))?;
        if message.values.remove(SYSTEM_TIME).is_some()
            && message.values.is_empty()
            && message.parts.is_empty()
            && message.metadata.is_empty()
        {
            return Ok(Messages::default());
        }
        // Workflow routing identity is authoritative at the public method
        // boundary and cannot be overwritten by business metadata.
        message
            .metadata
            .insert("session_id".into(), session_id.into());
        message.metadata.insert("chat_id".into(), chat_id.into());
        let messages = Messages::new([message]);
        Self::input_with_identity(messages, session_id, chat_id)
    }
    async fn run_with_state(
        &self,
        cancellation: crate::Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> Result<
        (
            Pin<
                Box<
                    dyn futures_core::Stream<Item = Result<crate::event::Event, Error>>
                        + Send
                        + 'static,
                >,
            >,
            Arc<Mutex<Option<State>>>,
        ),
        Error,
    > {
        let next_exec_id = self.next_exec_id.clone().ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENTS",
                "workflow requires an execution ID function",
            )
        })?;
        let mut initial_messages = Self::input_messages(input, session_id, chat_id)?;
        let mut engine = self.engine(session_id, chat_id, &cancellation).await?;
        if let Some(saved) = &engine.state.initial {
            if initial_messages.is_empty() {
                initial_messages = saved.clone();
            } else if let Some(time) = execution::current_message(saved)?
                .and_then(|message| message.values.get(SYSTEM_TIME))
            {
                // Compare business input using the saved runtime-owned time.
                initial_messages.0[0]
                    .values
                    .insert(SYSTEM_TIME.into(), time.clone());
            }
        } else if initial_messages.is_empty() {
            initial_messages =
                Messages::new([crate::Message::new(crate::components::message::Role::User)]);
        }
        engine.validate_run_input(&initial_messages)?;
        let mut metadata = execution::current_message(&initial_messages)?
            .map(crate::components::payload::from_message)
            .unwrap_or_default()
            .metadata;
        metadata.insert("session_id".into(), session_id.into());
        metadata.insert("chat_id".into(), chat_id.into());
        let interaction = self.replies.start(metadata)?;
        if engine.accepts_saved_replies {
            interaction.load_order(wait::ids(&engine.state)?);
        }
        if engine.state.initial.is_none() {
            // The run owns this slot before calling the application clock.
            // Keep the sampled time even if the handle is dropped before polling.
            initial_messages.0[0]
                .values
                .insert(SYSTEM_TIME.into(), (self.system_time)().into());
            engine.state.initial = Some(initial_messages.clone());
            engine.state.stream = stream;
        }
        let stream = engine.state.stream;
        let state = Arc::new(Mutex::new(
            (!engine.terminal()).then(|| engine.state.clone()),
        ));
        engine.state_observer = Some(state.clone());
        engine.reply_owner = Some(interaction.owner());
        let limit = engine.max_concurrency;
        let output = events::stream(events::Output::default(), chat_id, async move {
            let result = admission::run(
                limit,
                events::with_interaction(
                    interaction,
                    engine.execute(initial_messages, next_exec_id, cancellation),
                ),
            )
            .await;
            drop(engine);
            result
        });
        if stream {
            Ok((Box::pin(output), state))
        } else {
            Ok((
                Box::pin(output.filter_map(|event| async move {
                    match event {
                        Ok(crate::event::Event::Delta { .. }) => None,
                        other => Some(other),
                    }
                })),
                state,
            ))
        }
    }
}

pub(crate) mod execution;
use execution::Engine;
#[allow(unused_imports)]
pub(crate) use execution::{Outcome, Target, invoke_with_retry};
