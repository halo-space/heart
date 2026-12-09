//! Mutable, serializable Workflow execution State.
//!
//! This module stores node executions, waits, replies and aggregate usage. It
//! does not compile definitions or execute nodes.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Error;
use crate::components::message::Messages;
use crate::components::model::token::Usage;

use super::definition::{Definition, Endpoint};

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    #[default]
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Paused,
}

pub use crate::runtime::workflow::wait::Wait;

/// Derived lookup for an ordinary Node pause. The actual record remains in
/// Execution.waits; this is never a parallel persisted index.
#[derive(Clone)]
#[doc(hidden)]
pub struct Pause {
    pub node_id: String,
    pub exec_id: i64,
    pub wait_id: String,
}

/// Serializable Workflow Runtime state for one session/chat run.
///
/// Node execution data remains nested under `nodes[node_id]`; `waits` is a
/// ordered human-feedback locator list. Ordinary Node pause facts remain in
/// their owning Execution.waits. This type intentionally does not run a
/// scheduler or persist an external Checkpoint.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[doc(hidden)]
pub struct State {
    #[serde(default)]
    pub session_id: i64,
    pub chat_id: i64,
    #[serde(rename = "type")]
    pub r#type: String,
    pub definition_id: String,
    pub version: String,
    pub step: u64,
    pub status: Status,
    /// Outward delivery mode fixed when this run starts and restored later.
    #[serde(default = "default_stream")]
    pub stream: bool,
    /// Recomputed aggregate of all model calls committed in this graph state.
    /// It is a query field; routing and retry decisions never depend on it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial: Option<Messages>,
    #[serde(default)]
    pub waits: Vec<Wait>,
    pub nodes: BTreeMap<String, crate::runtime::workflow::node::State>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub struct ReplyExecution {
    pub node_id: String,
    pub exec_id: i64,
    pub idx: u32,
}

mod identity;
mod schedule;
mod transition;

fn default_stream() -> bool {
    true
}
