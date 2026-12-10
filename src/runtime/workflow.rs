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
use std::collections::{BTreeMap, BTreeSet};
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
/// returns its own `Run` handle for the supplied identity.
pub struct Workflow {
    runtime: Arc<Runtime>,
}

/// One running Workflow and its event stream.
///
/// The handle owns the stream and the identity used to route replies. It is
/// independent from other handles created from the same `Workflow` value.
pub struct Run {
    stream: Pin<Box<dyn Stream<Item = Result<crate::event::Event, Error>> + Send + 'static>>,
    workflow: Arc<Runtime>,
    session_id: i64,
    chat_id: i64,
    state: Arc<Mutex<State>>,
}

impl Unpin for Run {}

impl Stream for Run {
    type Item = Result<crate::event::Event, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.stream.as_mut().poll_next(cx)
    }
}

impl Run {
    /// Read the latest in-memory state for this running Workflow.
    pub fn state(&self) -> Result<State, Error> {
        self.state
            .lock()
            .map(|state| state.clone())
            .map_err(|_| Error::new("CONFLICT", "Workflow State lock poisoned"))
    }

    /// Submit feedback to this run's waiting step.
    pub async fn reply(
        &self,
        cancellation: crate::Cancellation,
        input: Input,
    ) -> Result<(), Error> {
        self.workflow
            .reply(cancellation, self.session_id, self.chat_id, input)
            .await
    }
}

/// Create a reusable Workflow from an immutable compiled definition.
pub fn with_compile(workflow: Compile) -> Workflow {
    Workflow {
        runtime: Arc::new(Runtime::with_compile(workflow)),
    }
}

impl Workflow {
    fn map_runtime(self, update: impl FnOnce(Runtime) -> Runtime) -> Self {
        let runtime = match Arc::try_unwrap(self.runtime) {
            Ok(runtime) => runtime,
            Err(_) => panic!("Workflow configuration cannot be changed after run"),
        };
        Self {
            runtime: Arc::new(update(runtime)),
        }
    }

    pub fn with_checkpoint<C: crate::checkpoint::Checkpoint + 'static>(
        self,
        checkpoint: C,
    ) -> Self {
        self.map_runtime(|runtime| runtime.with_checkpoint(checkpoint))
    }

    pub fn with_id_fn<F>(self, id_fn: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        self.map_runtime(|runtime| runtime.with_id_fn(id_fn))
    }

    /// Set the clock sampled once when a new Workflow run is initialized.
    /// The value is saved in the initial Message and reused on recovery.
    pub fn system_time<F>(self, system_time: F) -> Self
    where
        F: Fn() -> String + Send + Sync + 'static,
    {
        self.map_runtime(|mut runtime| {
            runtime.system_time = Arc::new(system_time);
            runtime
        })
    }

    pub fn with_max_concurrency(self, max_concurrency: usize) -> Result<Self, Error> {
        let runtime = match Arc::try_unwrap(self.runtime) {
            Ok(runtime) => runtime,
            Err(_) => return Err(Error::new("CONFLICT", "Workflow is already running")),
        };
        Ok(Self {
            runtime: Arc::new(runtime.with_max_concurrency(max_concurrency)?),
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
            workflow: Arc::clone(&self.runtime),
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
    contexts: Arc<Mutex<BTreeMap<Key, Slot>>>,
    replies: crate::runtime::reply::Hub,
    next_exec_id: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    max_concurrency: usize,
    memory: Memory,
    checkpoint_load: Option<CheckpointLoad>,
    checkpoint_save: Option<CheckpointSave>,
    system_time: system_time::Source,
}

type Key = (i64, i64);

struct Slot {
    engine: Option<Engine>,
    active: bool,
}

#[derive(Clone)]
pub(crate) struct RecoveryReply {
    pub response: Messages,
    pub input: Input,
    pub path: Vec<graph::ReplyExecution>,
}

/// Moves one chat execution into its original stream and returns it on drop.
/// No mutex guard crosses await, no cloned live State or public handle exists.
struct ExecutionOwner {
    engine: Option<Engine>,
    key: Key,
    home: Arc<Mutex<BTreeMap<Key, Slot>>>,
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
            // Dropping a live stream is an explicit loss of the stream handle, not
            // a second cancellation state. Keep the resumable execution and
            // expose it as the existing paused/waiting state so the next
            // checkpoint or reply can continue from the same State without
            // re-running completed work.
            engine.state.status = Status::Paused;
        }
        if let Some(engine) = self.engine.as_ref() {
            engine.observe_state();
        }
        let mut contexts = self.home.lock().expect("Workflow execution lock poisoned");
        contexts.insert(
            self.key,
            Slot {
                engine: self.engine.take(),
                active: false,
            },
        );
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
        if let Ok(mut contexts) = self.contexts.lock() {
            for slot in contexts.values_mut() {
                if let Some(engine) = slot.engine.as_mut() {
                    engine.max_concurrency = max_concurrency;
                }
            }
        }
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
        if let Ok(mut contexts) = self.contexts.lock() {
            for slot in contexts.values_mut() {
                if let Some(engine) = slot.engine.as_mut() {
                    engine.memory = Some(memory.clone());
                }
            }
        }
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
        self.checkpoint_save = Some(save.clone());
        if let Ok(mut contexts) = self.contexts.lock() {
            for slot in contexts.values_mut() {
                if let Some(engine) = slot.engine.as_mut() {
                    engine.checkpoint = Some(save.clone());
                }
            }
        }
        self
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
        let key = (session_id, chat_id);
        {
            let contexts = self
                .contexts
                .lock()
                .map_err(|_| Error::new("CONFLICT", "Workflow execution lock poisoned"))?;
            if contexts.contains_key(&key) {
                return Ok(());
            }
        }

        let mut engine = match &self.checkpoint_load {
            Some(load) => match load(session_id, chat_id, cancellation.clone()).await {
                Ok(snapshot) => Engine::load(session_id, chat_id, self.workflow.clone(), snapshot)?,
                Err(error) if error.code == crate::ErrorCode::NotFound => {
                    Engine::new(session_id, chat_id, self.workflow.clone())?
                }
                Err(error) => return Err(error),
            },
            None => Engine::new(session_id, chat_id, self.workflow.clone())?,
        };
        self.configure(&mut engine);

        let mut contexts = self
            .contexts
            .lock()
            .map_err(|_| Error::new("CONFLICT", "Workflow execution lock poisoned"))?;
        contexts.entry(key).or_insert(Slot {
            engine: Some(engine),
            active: false,
        });
        Ok(())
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
    /// Submit to the actual feedback Step. Outputs stay on the original run stream.
    /// This value scopes the reply submission; it does not cancel other Workflow or Agent runs.
    async fn reply(
        &self,
        cancellation: crate::Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
    ) -> Result<(), Error> {
        let message = crate::runtime::reply::message(input, session_id, chat_id)?;
        self.ensure_engine(session_id, chat_id, &cancellation)
            .await?;
        let response = Messages::new([message.clone()]);
        let input = crate::components::payload::from_message(&message);
        match self.replies.submit(message.clone(), &cancellation) {
            Ok(()) => Ok(()),
            Err(error) if error.code == crate::ErrorCode::NotFound => {
                let Ok(mut contexts) = self.contexts.try_lock() else {
                    return Err(error);
                };
                let Some(slot) = contexts.get_mut(&(session_id, chat_id)) else {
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
                engine.reply_saved(response, input, message, &cancellation)
            }
            Err(error) => Err(error),
        }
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
            Arc<Mutex<State>>,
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
        self.ensure_engine(session_id, chat_id, &cancellation)
            .await?;
        let mut engine = {
            let mut home = self
                .contexts
                .try_lock()
                .map_err(|_| Error::new("CONFLICT", "Workflow already has an active run stream"))?;
            let slot = home
                .get_mut(&(session_id, chat_id))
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
            if let Some(saved) = &engine.state.initial {
                if initial_messages.is_empty() {
                    initial_messages = saved.clone();
                } else if let Some(time) = execution::current_message(saved)?
                    .and_then(|message| message.values.get(SYSTEM_TIME))
                {
                    // Compare the supplied business input with the original
                    // message using the same runtime-owned field.
                    initial_messages.0[0]
                        .values
                        .insert(SYSTEM_TIME.into(), time.clone());
                }
            } else if initial_messages.is_empty() {
                initial_messages =
                    Messages::new([crate::Message::new(crate::components::message::Role::User)]);
            }
            engine.validate_run_input(&initial_messages)?;
            slot.active = true;
            ExecutionOwner {
                engine: slot.engine.take(),
                key: (session_id, chat_id),
                home: Arc::clone(&self.contexts),
            }
        };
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
        let state = Arc::new(Mutex::new(engine.state.clone()));
        engine.state_observer = Some(state.clone());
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
