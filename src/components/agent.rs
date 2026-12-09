//! Shared Agent contract and input types.
//!
//! Runtime-owned execution graphs and node state live under `runtime::agent`.

use futures_core::Stream;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::Cancellation;
use crate::components::event::Event;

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

pub trait Agent: Send + Sync {
    type Stream: Stream<Item = Result<Event, Error>> + Send + 'static;

    /// Fix outward delivery for this invocation: true delivers Delta and
    /// Complete, false delivers Complete only. Errors and per-call Complete
    /// results are retained in both modes; the stream type never changes.
    ///
    /// `cancellation` is this invocation's cancellation scope. Create a fresh
    /// value for each independent run; clones are for work belonging to this
    /// run and share its cancellation state.
    fn run(
        &self,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
        cancellation: Cancellation,
    ) -> impl Future<Output = Result<Self::Stream, Error>> + Send;

    /// Submit feedback to a live question. Business events stay on run's stream.
    /// The cancellation value scopes this reply submission, not other runs.
    fn reply(
        &self,
        session_id: i64,
        chat_id: i64,
        response: Input,
        cancellation: Cancellation,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}
