//! Shared Agent contract and input types.
//!
//! Runtime-owned execution graphs and node state live under `runtime::agent`.

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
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

pub(crate) type Initialize<S, R> =
    Box<dyn FnOnce(bool, Option<Value>, Option<R>, LiveState) -> S + Send>;

pub(crate) struct Load<R> {
    pub(crate) previous: Option<Value>,
    pub(crate) reply: Option<R>,
}

/// A running Agent and its live, read-only State.
pub struct Run<S, R> {
    pub(crate) stream: Option<Pin<Box<S>>>,
    pub(crate) initialize: Option<Initialize<S, R>>,
    pub(crate) load: Option<Box<Load<R>>>,
    pub(crate) state: LiveState,
    pub(crate) cancellation: Option<Cancellation>,
    pub(crate) cancellation_waiter: Option<crate::cancellation::Registration>,
    pub(crate) result: Option<crate::event::Event>,
    pub(crate) finished: bool,
}

impl<S, R> std::fmt::Debug for Run<S, R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Run").finish_non_exhaustive()
    }
}

type RunResult<S, R> = Result<Run<S, R>, Error>;

/// Execution contract shared by native and application-defined Agents.
pub trait Agent: Send + Sync {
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
    ) -> impl Future<Output = RunResult<Self::Stream, Self::Reply>> + Send;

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
