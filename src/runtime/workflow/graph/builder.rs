//! Workflow Builder state and node registration.

use std::{any::Any, collections::BTreeMap, sync::Arc};

use schemars::schema_for;
use serde_json::{Value, json};

use crate::{
    Error,
    agent::Agent,
    components::{agent, message::Messages, middleware::RetryPolicy, node::Node},
};

use super::{
    END, GraphError, START,
    adapters::{self, ErasedAgent, ErasedNode},
    definition::{
        Compile, GraphDefinition, GraphReference, LoopFn, NodeAttrs, NodeDefinition, RouteFn,
        Schema,
    },
};

mod compile;
mod dsl;
mod edges;

pub struct Builder {
    definition_id: String,
    max_nodes: usize,
    dsl_nodes: BTreeMap<String, crate::runtime::workflow::dsl::Node>,
    nodes: BTreeMap<String, NodeDefinition>,
    executors: BTreeMap<String, Arc<dyn ErasedNode>>,
    graph_nodes: BTreeMap<String, Arc<Compile>>,
    agents: BTreeMap<String, Arc<dyn ErasedAgent>>,
    graph: GraphDefinition,
    routes: BTreeMap<String, RouteFn>,
    loops: BTreeMap<String, LoopFn>,
}

impl Builder {
    pub fn new(definition_id: impl Into<String>) -> Self {
        Self {
            definition_id: definition_id.into(),
            max_nodes: 100,
            dsl_nodes: BTreeMap::new(),
            nodes: BTreeMap::new(),
            executors: BTreeMap::new(),
            graph_nodes: BTreeMap::new(),
            agents: BTreeMap::new(),
            graph: GraphDefinition::default(),
            routes: BTreeMap::new(),
            loops: BTreeMap::new(),
        }
    }

    pub fn with_max_nodes(mut self, max_nodes: usize) -> Self {
        self.max_nodes = max_nodes;
        self
    }

    pub fn add_node<E, N>(
        &mut self,
        node_id: impl Into<String>,
        node: N,
    ) -> Result<&mut Self, GraphError>
    where
        N: Node<E> + Any,
        E: Into<Error> + Send + 'static,
    {
        let input = json!({"type": "object"});
        let output = json!({"type": "object"});
        self.add_node_with_schemas(node_id, node, input, output)
    }

    /// Adds an ordinary Message Node while preserving an explicitly supplied
    /// Definition input/output Schema. The schema validates `Message.values`
    /// at the runtime boundary. Node implementations do not perform an
    /// implicit Rust I/O decode/encode step.
    pub fn add_node_with_schema<E, N>(
        &mut self,
        node_id: impl Into<String>,
        node: N,
        schema: Schema,
    ) -> Result<&mut Self, GraphError>
    where
        N: Node<E> + Any,
        E: Into<Error> + Send + 'static,
    {
        self.add_node_with_schemas(node_id, node, schema.input, schema.output)
    }

    fn add_node_with_schemas<E, N>(
        &mut self,
        node_id: impl Into<String>,
        node: N,
        input: Value,
        output: Value,
    ) -> Result<&mut Self, GraphError>
    where
        N: Node<E> + Any,
        E: Into<Error> + Send + 'static,
    {
        let node_id = node_id.into();
        validate_node_id(&node_id)?;
        let already_declared = self.nodes.contains_key(&node_id);
        let already_bound = self.executors.contains_key(&node_id)
            || self.agents.contains_key(&node_id)
            || self.graph_nodes.contains_key(&node_id);
        if already_bound {
            return Err(GraphError::new(
                "DUPLICATE_NODE",
                format!("duplicate node: {node_id}"),
            ));
        }
        if !already_declared && self.nodes.len() >= self.max_nodes {
            return Err(GraphError::new("MAX_NODES", "workflow node limit exceeded"));
        }
        // Both validators must compile before changing the Builder. The
        // immutable schema JSON still participates in the definition version;
        // executable validators never enter State or Checkpoint.
        let input_schema = crate::components::node::schema::compile(&input).map_err(|error| {
            let mut graph_error = GraphError::new(&error.code, error.message);
            graph_error.details = error.details;
            graph_error
        })?;
        let output_schema = crate::components::node::schema::compile(&output).map_err(|error| {
            let mut graph_error = GraphError::new(&error.code, error.message);
            graph_error.details = error.details;
            graph_error
        })?;

        if let Some(declaration) = self.nodes.get(&node_id)
            && (declaration.schema.input != input || declaration.schema.output != output)
        {
            return Err(GraphError::new(
                "INVALID_SCHEMA",
                format!("bound Node schema does not match DSL node: {node_id}"),
            ));
        }
        if !already_declared {
            self.nodes.insert(
                node_id.clone(),
                NodeDefinition {
                    node_id: node_id.clone(),
                    node_name: None,
                    schema: Schema { input, output },
                    attrs: NodeAttrs::default(),
                    retry: RetryPolicy::default(),
                    workflow: None,
                    agent: false,
                },
            );
        }
        self.executors.insert(
            node_id,
            Arc::new(adapters::Node::<N, E> {
                node: Arc::new(node),
                input_schema,
                output_schema,
                marker: std::marker::PhantomData,
            }),
        );
        Ok(self)
    }

    /// Registers a framework Agent without making it implement ordinary Node.
    pub fn add_agent_node<A: Agent<Reply = crate::agent::reply::Handle> + 'static>(
        &mut self,
        node_id: impl Into<String>,
        agent: A,
    ) -> Result<&mut Self, GraphError> {
        let node_id = node_id.into();
        let input = serde_json::to_value(schema_for!(agent::Input))
            .map_err(|error| GraphError::new("SCHEMA_ERROR", error.to_string()))?;
        let output = serde_json::to_value(schema_for!(Messages))
            .map_err(|error| GraphError::new("SCHEMA_ERROR", error.to_string()))?;
        validate_node_id(&node_id)?;
        let already_declared = self.nodes.contains_key(&node_id);
        if self.agents.contains_key(&node_id)
            || self.executors.contains_key(&node_id)
            || self.graph_nodes.contains_key(&node_id)
        {
            return Err(GraphError::new(
                "DUPLICATE_NODE",
                format!("duplicate node: {node_id}"),
            ));
        }
        if !already_declared && self.nodes.len() >= self.max_nodes {
            return Err(GraphError::new("MAX_NODES", "workflow node limit exceeded"));
        }
        if let Some(declaration) = self.nodes.get(&node_id)
            && (declaration.schema.input != input || declaration.schema.output != output)
        {
            return Err(GraphError::new(
                "INVALID_SCHEMA",
                format!("bound Agent schema does not match DSL node: {node_id}"),
            ));
        }
        if !already_declared {
            self.nodes.insert(
                node_id.clone(),
                NodeDefinition {
                    node_id: node_id.clone(),
                    node_name: None,
                    schema: Schema { input, output },
                    attrs: NodeAttrs::default(),
                    retry: RetryPolicy::default(),
                    workflow: None,
                    agent: true,
                },
            );
        }
        self.agents.insert(
            node_id,
            Arc::new(adapters::Agent {
                agent: Arc::new(agent),
            }),
        );
        Ok(self)
    }

    /// Adds an already compiled Workflow as one explicit parent-graph node.
    /// The child definition remains a distinct graph boundary and is not
    /// erased into the ordinary Node executor map.
    pub fn add_graph_node(
        &mut self,
        node_id: impl Into<String>,
        workflow: &Compile,
    ) -> Result<&mut Self, GraphError> {
        let node_id = node_id.into();
        validate_node_id(&node_id)?;
        let already_declared = self.nodes.contains_key(&node_id);
        if self.graph_nodes.contains_key(&node_id)
            || self.executors.contains_key(&node_id)
            || self.agents.contains_key(&node_id)
        {
            return Err(GraphError::new(
                "DUPLICATE_NODE",
                format!("duplicate node: {node_id}"),
            ));
        }
        if !already_declared && self.nodes.len() >= self.max_nodes {
            return Err(GraphError::new("MAX_NODES", "workflow node limit exceeded"));
        }
        if workflow.contains_definition(&self.definition_id) {
            return Err(GraphError::new(
                "RECURSIVE_GRAPH",
                "a Workflow cannot contain itself directly or indirectly",
            ));
        }

        let (input, output) = if let Some(declaration) = self.nodes.get(&node_id) {
            (
                declaration.schema.input.clone(),
                declaration.schema.output.clone(),
            )
        } else {
            let input = serde_json::to_value(schema_for!(Messages))
                .map_err(|error| GraphError::new("SCHEMA_ERROR", error.to_string()))?;
            (input.clone(), input)
        };
        let definition = GraphReference {
            definition_id: workflow.definition().definition_id.clone(),
            version: workflow.definition().version.clone(),
        };
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.workflow = Some(definition);
            node.agent = false;
        } else {
            self.nodes.insert(
                node_id.clone(),
                NodeDefinition {
                    node_id: node_id.clone(),
                    node_name: None,
                    schema: Schema { input, output },
                    attrs: NodeAttrs::default(),
                    retry: RetryPolicy::default(),
                    workflow: Some(definition),
                    agent: false,
                },
            );
        }
        self.graph_nodes.insert(node_id, Arc::new(workflow.clone()));
        Ok(self)
    }

    pub fn set_attrs(&mut self, node_id: &str, attrs: NodeAttrs) -> Result<&mut Self, GraphError> {
        self.node_mut(node_id)?.attrs = attrs;
        Ok(self)
    }

    pub fn set_retry(
        &mut self,
        node_id: &str,
        retry: RetryPolicy,
    ) -> Result<&mut Self, GraphError> {
        if retry.min_delay_ms > retry.max_delay_ms {
            return Err(GraphError::new(
                "INVALID_RETRY",
                "min_delay_ms exceeds max_delay_ms",
            ));
        }
        self.node_mut(node_id)?.retry = retry;
        Ok(self)
    }

    fn node_mut(&mut self, node_id: &str) -> Result<&mut NodeDefinition, GraphError> {
        self.nodes
            .get_mut(node_id)
            .ok_or_else(|| GraphError::new("UNKNOWN_NODE", format!("unknown node: {node_id}")))
    }
}

fn validate_node_id(node_id: &str) -> Result<(), GraphError> {
    if node_id.trim().is_empty() || node_id == START || node_id == END {
        Err(GraphError::new(
            "INVALID_NODE_ID",
            "node_id must be non-empty and cannot be START/END",
        ))
    } else {
        Ok(())
    }
}
