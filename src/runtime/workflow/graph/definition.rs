//! Immutable Workflow definitions and compiled executable graphs.
//!
//! This module contains graph data and the read-only compiled boundary. It does
//! not build a graph or mutate execution State.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Error;
use crate::components::message::Messages;
use crate::components::middleware::RetryPolicy;

use super::adapters::{ErasedAgent, ErasedNode};
use super::{END, START};

pub(super) type RouteFn =
    Arc<dyn Fn(&Messages) -> Result<Vec<String>, Error> + Send + Sync + 'static>;
pub(super) type LoopFn = Arc<dyn Fn(&Messages) -> bool + Send + Sync + 'static>;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Schema {
    pub input: Value,
    pub output: Value,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FieldSource {
    pub node_id: String,
    pub field: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InputBinding {
    pub from: FieldSource,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct NodeAttrs {
    #[serde(default)]
    pub input: BTreeMap<String, InputBinding>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct NodeDefinition {
    pub node_id: String,
    pub node_name: Option<String>,
    pub schema: Schema,
    pub attrs: NodeAttrs,
    pub retry: RetryPolicy,
    #[serde(default)]
    pub workflow: Option<GraphReference>,
    #[serde(default)]
    pub agent: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphReference {
    pub definition_id: String,
    pub version: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Endpoint {
    Node(String),
    Start,
    End,
}

impl Endpoint {
    pub(crate) fn node(&self) -> Option<&str> {
        match self {
            Self::Node(id) => Some(id),
            Self::Start | Self::End => None,
        }
    }
}

impl From<&str> for Endpoint {
    fn from(value: &str) -> Self {
        match value {
            START => Self::Start,
            END => Self::End,
            node_id => Self::Node(node_id.into()),
        }
    }
}

impl From<String> for Endpoint {
    fn from(value: String) -> Self {
        Self::from(value.as_str())
    }
}

impl Serialize for Endpoint {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(match self {
            Self::Node(id) => id,
            Self::Start => START,
            Self::End => END,
        })
    }
}

impl<'de> Deserialize<'de> for Endpoint {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Ok(Self::from(value))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Edge {
    pub from: Endpoint,
    pub to: Endpoint,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
/// A relation that activates an existing target only after every source has
/// succeeded. This is an edge declaration, not an executable node.
pub struct JoinEdge {
    pub from: Vec<String>,
    pub to: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Conditional {
    pub from: String,
    pub to: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FanOut {
    pub from: String,
    pub to: String,
    pub mode: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Loop {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct FailureRelation {
    pub from: Vec<String>,
    pub to: Vec<String>,
    pub on: String,
    #[serde(default)]
    pub codes: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphDefinition {
    pub ordinary_edges: Vec<Edge>,
    pub join_edges: Vec<JoinEdge>,
    #[serde(default)]
    pub conditional_edges: Vec<Conditional>,
    #[serde(default)]
    pub fan_out_definitions: Vec<FanOut>,
    #[serde(default)]
    pub loop_definitions: Vec<Loop>,
    #[serde(default)]
    pub failure_relations: Vec<FailureRelation>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Definition {
    pub definition_id: String,
    pub version: String,
    pub nodes: BTreeMap<String, NodeDefinition>,
    pub graph: GraphDefinition,
}

/// Lifecycle of one persisted Workflow graph state.
///
/// This is state data, not a scheduler.  A Runtime may advance it while it
/// executes a compiled definition, but the state itself only describes the
/// current step, waits, and each logical node's execution facts.
#[derive(Clone)]
pub struct Compile {
    pub(super) inner: Arc<CompileInner>,
}

pub(super) struct CompileInner {
    pub(super) definition: Definition,
    #[allow(dead_code)]
    pub(super) executors: BTreeMap<String, Arc<dyn ErasedNode>>,
    pub(super) graph_nodes: BTreeMap<String, Arc<Compile>>,
    pub(super) agents: BTreeMap<String, Arc<dyn ErasedAgent>>,
    pub(super) codecs: BTreeMap<String, (bool, bool)>,
    pub(super) routes: BTreeMap<String, RouteFn>,
    pub(super) loops: BTreeMap<String, LoopFn>,
}

impl std::fmt::Debug for Compile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Compile")
            .field("definition", &self.inner.definition)
            .finish()
    }
}

impl Compile {
    pub fn definition(&self) -> &Definition {
        &self.inner.definition
    }

    pub fn graph_node(&self, node_id: &str) -> Option<&Compile> {
        self.inner.graph_nodes.get(node_id).map(Arc::as_ref)
    }

    pub(crate) fn agent(&self, node_id: &str) -> Option<Arc<dyn ErasedAgent>> {
        self.inner.agents.get(node_id).cloned()
    }

    pub(super) fn contains_definition(&self, definition_id: &str) -> bool {
        self.inner.definition.definition_id == definition_id
            || self
                .inner
                .graph_nodes
                .values()
                .any(|workflow| workflow.contains_definition(definition_id))
    }

    #[doc(hidden)]
    pub fn executor(&self, node_id: &str) -> Option<Arc<dyn ErasedNode>> {
        self.inner.executors.get(node_id).cloned()
    }

    pub(crate) fn input_is_messages(&self, node_id: &str) -> bool {
        self.inner.codecs.get(node_id).is_some_and(|codec| codec.0)
    }

    pub(crate) fn output_is_messages(&self, node_id: &str) -> bool {
        self.inner.codecs.get(node_id).is_some_and(|codec| codec.1)
    }

    pub(crate) fn route(&self, node_id: &str, messages: &Messages) -> Result<Vec<String>, Error> {
        self.inner
            .routes
            .get(node_id)
            .map(|route| route(messages))
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    pub(crate) fn loop_enabled(&self, node_id: &str, messages: &Messages) -> bool {
        self.inner
            .loops
            .get(node_id)
            .is_some_and(|condition| condition(messages))
    }
}
