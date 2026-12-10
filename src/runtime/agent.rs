//! Agent execution support: mutable run graphs, node state and execution history.
//!
//! Chat/ReAct definitions, builders and the public run contract live in
//! [`crate::agent`]. This module owns the Agent execution loop, mutable
//! state, waiting and recovery; applications do not construct a separate
//! Runtime to call an Agent.

pub(crate) mod access;
pub mod chat;
pub(crate) mod identity;
pub(crate) mod lifecycle;
pub mod memory;
pub mod react;
pub(crate) mod subagent;
pub mod team;

pub(crate) mod checkpoint;
pub mod completion;
pub(crate) mod graph;
pub(crate) mod model_steps;
pub mod node;
pub mod permission;
pub mod preparation;
pub mod status;
pub(crate) mod step;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Error;
use crate::components::message::{Message, Messages};
use crate::components::model::token::Usage;

/// Canonical serialized state for one independent Agent run.
///
/// Checkpoint and the running `Run::state()` handle expose independent copies
/// of this state. The type does not own persistence; `Run::state()` is a live
/// observation result, not a recovery source.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct State {
    pub chat_id: Option<i64>,
    #[serde(rename = "type")]
    pub r#type: String,
    pub status: status::Status,
    /// Outward delivery mode fixed for this run and restored from Checkpoint.
    pub stream: bool,
    pub usage: Option<Usage>,
    /// Preparation of this actual Agent invocation (not any shared model).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparation: Option<preparation::State>,
    /// Agent's own after_execute result, not the internal model's after phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<completion::State>,
    /// Root Agent execution, created when it first delegates a child. Root
    /// messages/steps remain above the Attempt instead of being duplicated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<node::Execution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph: Option<graph::State>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub nodes: BTreeMap<String, node::State>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<graph::History>,
    #[serde(default)]
    pub messages: Messages,
    /// Internal steps of a graphless/root Agent. Planned task steps belong
    /// exclusively to their node's current Attempt instead.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<node::Step>,
    /// Ordered unresolved human-feedback positions; questions remain in Steps.
    #[serde(default)]
    pub waits: Vec<crate::runtime::wait::Wait>,
    pub error: Option<Error>,
    pub final_message: Option<Message>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

pub(crate) use crate::components::agent::LiveState;
pub type Run<S, T = State, R = crate::runtime::reply::Handle> =
    crate::components::agent::Run<S, T, R>;
