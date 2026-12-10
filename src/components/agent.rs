//! Shared Agent contract and input types.
//!
//! Runtime-owned execution graphs and node state live under `runtime::agent`.

use std::{
    marker::PhantomData,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use futures_core::Stream;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::Cancellation;

pub type Error = crate::Error;
pub use crate::components::error::ErrorCode;

/// Public business input shared by ChatAgent and ReActAgent.
///
/// Request metadata is kept separate from the user payload. Runtime identity
/// is supplied by the explicit `run` arguments and is projected into the
/// internal execution state only at the runtime boundary. Other metadata is
/// retained while the ordered payload becomes model input.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Input {
    #[serde(default)]
    pub metadata: Map<String, Value>,
    #[serde(default)]
    pub payload: Vec<Payload>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Payload {
    #[serde(rename = "type")]
    pub r#type: String,
    pub data: Value,
    pub mime_type: Option<String>,
}

impl Payload {
    /// Build a text input payload using the canonical `{ "value": ... }`
    /// data shape shared by Agent and model inputs.
    pub fn text(value: impl Into<String>) -> Self {
        Self {
            r#type: "text".into(),
            data: Value::Object(Map::from_iter([(
                "value".into(),
                Value::String(value.into()),
            )])),
            mime_type: None,
        }
    }
}

pub(crate) type LiveState = Arc<Mutex<Option<Arc<Value>>>>;

type Load<S, R> = Box<dyn FnOnce(bool, Option<Value>, Option<R>) -> S + Send>;

/// A running Agent and its live, read-only State.
pub struct Run<S, T, R> {
    stream: Option<Pin<Box<S>>>,
    load: Option<Load<S, R>>,
    state: LiveState,
    state_type: PhantomData<fn() -> T>,
}

impl<S, T, R> std::fmt::Debug for Run<S, T, R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Run").finish_non_exhaustive()
    }
}

impl<S, T, R> Run<S, T, R> {
    /// Bind an event stream to the state published by this invocation.
    pub fn new(stream: S, state: Arc<Mutex<Option<Arc<Value>>>>) -> Self {
        Self {
            stream: Some(Box::pin(stream)),
            load: None,
            state,
            state_type: PhantomData,
        }
    }

    /// Construct the stream after the owner has selected its recovery data.
    /// The closure receives whether the run is nested, followed by the saved
    /// state and reply handle. The returned
    /// stream performs asynchronous work when first polled.
    pub fn defer(
        state: Arc<Mutex<Option<Arc<Value>>>>,
        load: impl FnOnce(bool, Option<Value>, Option<R>) -> S + Send + 'static,
    ) -> Self {
        Self {
            stream: None,
            load: Some(Box::new(load)),
            state,
            state_type: PhantomData,
        }
    }

    pub(crate) fn load(&mut self, previous: Option<Value>, reply: Option<R>) -> Result<(), Error> {
        if let Some(load) = self.load.take() {
            self.stream = Some(Box::pin(load(true, previous, reply)));
        } else if previous.is_some() {
            return Err(Error::new(
                "UNSUPPORTED",
                "Agent run cannot load a saved Attempt",
            ));
        }
        Ok(())
    }

    pub(crate) fn live_state(&self) -> LiveState {
        Arc::clone(&self.state)
    }

    pub(crate) fn map<U, V>(
        self,
        map: impl FnOnce(Pin<Box<S>>) -> U + Send + 'static,
    ) -> Run<U, V, R>
    where
        S: 'static,
        R: 'static,
    {
        match (self.stream, self.load) {
            (Some(stream), _) => Run::new(map(stream), self.state),
            (_, Some(load)) => Run::defer(self.state, |nested, previous, reply| {
                map(Box::pin(load(nested, previous, reply)))
            }),
            (None, None) => unreachable!("Run must have a stream or initializer"),
        }
    }

    /// Read the latest in-memory State for this run.
    pub fn state(&self) -> Result<T, Error>
    where
        T: serde::de::DeserializeOwned,
    {
        let snapshot = self
            .state
            .lock()
            .map_err(|_| Error::new("CONFLICT", "Agent State lock poisoned"))?
            .clone()
            .ok_or_else(|| Error::new("CONFLICT", "Agent State is not available yet"))?;
        serde_json::from_value((*snapshot).clone())
            .map_err(|error| Error::new("INVALID_STATE", error.to_string()))
    }
}

impl<S, T, R> Stream for Run<S, T, R>
where
    S: Stream<Item = Result<crate::event::Event, Error>>,
{
    type Item = Result<crate::event::Event, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(load) = self.load.take() {
            self.stream = Some(Box::pin(load(false, None, None)));
        }
        self.stream
            .as_mut()
            .expect("Agent stream")
            .as_mut()
            .poll_next(cx)
    }
}

type RunResult<S, T, R> = Result<Run<S, T, R>, Error>;

/// Execution contract shared by native and application-defined Agents.
pub trait Agent: Send + Sync {
    /// Read-only state type returned by this Agent's `Run::state`.
    type State: serde::de::DeserializeOwned;

    /// Reply delivery handle. Agents registered with Heart's SubAgent or
    /// Workflow use `halo::agent::reply::Handle`.
    type Reply: Send + Sync;

    type Stream: Stream<Item = Result<crate::event::Event, Error>> + Send + 'static;

    /// Create the run. Model, middleware and recovery work begin when the
    /// returned run is polled.
    ///
    /// Fix outward delivery for this invocation: true delivers Delta and
    /// Complete, false delivers Complete only. Errors and per-call Complete
    /// results are retained in both modes; the stream type never changes.
    ///
    /// `cancellation` is this invocation's cancellation scope. Create a fresh
    /// value for each independent run; clones are for work belonging to this
    /// run and share its cancellation state.
    fn run(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
    ) -> impl Future<Output = RunResult<Self::Stream, Self::State, Self::Reply>> + Send;

    /// Submit feedback to a live question. Business events stay on run's stream.
    /// The cancellation value scopes this reply submission, not other runs.
    fn reply(
        &self,
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}
