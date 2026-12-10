//! Workflow Builder and graph compilation.
//!
//! Builder owns mutable graph declarations and explicit executable bindings.
//! Compilation validates the complete graph and produces the immutable
//! `Compile` used by the runtime.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::Arc;

use schemars::schema_for;
use serde_json::Value;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::Error;
use crate::agent::Agent;
use crate::components::agent;
use crate::components::message::Messages;
use crate::components::middleware::RetryPolicy;
use crate::components::node::Node;
use crate::runtime::workflow::graph::adapters::{self, ErasedAgent, ErasedNode};

use super::definition::{
    Compile, CompileInner, Conditional, Definition, Edge, Endpoint, FailureRelation, FanOut,
    FieldSource, GraphDefinition, GraphReference, InputBinding, JoinEdge, Loop, LoopFn, NodeAttrs,
    NodeDefinition, RouteFn, Schema,
};
use super::{END, GraphError, START};

mod compile;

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

    /// Start a builder from parsed Native DSL fields.
    ///
    /// The parsed fields supply only static graph facts. Executable functions,
    /// Agents, Tools and child Workflows are bound explicitly through the
    /// `bind_*` methods below; no name lookup table or dynamic registry is
    /// created.
    pub(crate) fn from_parsed(
        parsed: crate::core::workflow::dsl::Parsed,
    ) -> Result<Self, GraphError> {
        let mut builder = Self::new(parsed.definition_id.clone());
        if parsed.nodes.len() > builder.max_nodes {
            return Err(GraphError::new("MAX_NODES", "workflow node limit exceeded"));
        }
        for (node_id, node) in parsed.nodes {
            builder.dsl_nodes.insert(node_id.clone(), node.clone());
            let attrs = NodeAttrs {
                input: node
                    .attrs
                    .input
                    .into_iter()
                    .map(|(field, binding)| {
                        (
                            field,
                            InputBinding {
                                from: FieldSource {
                                    node_id: binding.from.node_id,
                                    field: binding.from.field,
                                },
                            },
                        )
                    })
                    .collect(),
            };
            let retry = RetryPolicy {
                max_retries: node.retry.max_retries,
                min_delay_ms: node.retry.min_delay_ms,
                max_delay_ms: node.retry.max_delay_ms,
            };
            builder.nodes.insert(
                node_id.clone(),
                NodeDefinition {
                    node_id,
                    node_name: Some(node.name),
                    schema: Schema {
                        input: node.schema.input,
                        output: node.schema.output,
                    },
                    attrs,
                    retry,
                    workflow: None,
                    agent: node.node_type == "agent",
                },
            );
        }
        builder.graph.ordinary_edges = parsed
            .edges
            .into_iter()
            .map(|edge| Edge {
                from: edge.from.into(),
                to: edge.to.into(),
            })
            .collect();
        builder.graph.join_edges = parsed
            .join_edges
            .into_iter()
            .map(|join| JoinEdge {
                from: join.from,
                to: join.to,
            })
            .collect();
        builder.graph.conditional_edges = parsed
            .conditions
            .into_iter()
            .map(|condition| Conditional {
                from: condition.from,
                to: condition.to,
            })
            .collect();
        builder.graph.fan_out_definitions = parsed
            .fan_outs
            .into_iter()
            .map(|fan_out| FanOut {
                from: fan_out.from,
                to: fan_out.to,
                mode: fan_out.mode,
            })
            .collect();
        builder.graph.loop_definitions = parsed
            .loops
            .into_iter()
            .map(|loop_edge| Loop {
                from: loop_edge.from,
                to: loop_edge.to,
            })
            .collect();
        builder.graph.failure_relations = parsed
            .failures
            .into_iter()
            .map(|failure| FailureRelation {
                from: failure.from,
                to: failure.to,
                on: failure.on,
                codes: failure.codes,
            })
            .collect();
        Ok(builder)
    }

    /// Bind an ordinary Message Node to a function node declared by the DSL.
    pub fn bind_node<E, N>(
        &mut self,
        node_id: impl Into<String>,
        node: N,
    ) -> Result<&mut Self, GraphError>
    where
        N: Node<E> + Any,
        E: Into<Error> + Send + 'static,
    {
        let node_id = node_id.into();
        self.require_dsl_type(&node_id, "function")?;
        let schema = self.dsl_schema(&node_id)?;
        self.add_node_with_schemas(node_id, node, schema.input, schema.output)
    }

    /// Bind a page-authored Python function node to the DSL declaration.
    pub fn bind_code<S: crate::sandbox::Sandbox + 'static>(
        &mut self,
        node_id: impl Into<String>,
        sandbox: S,
    ) -> Result<&mut Self, GraphError> {
        let node_id = node_id.into();
        self.require_dsl_type(&node_id, "function")?;
        let declaration = self.dsl_node(&node_id)?;
        let code = crate::runtime::workflow::Code::from_dsl(sandbox, declaration)
            .map_err(|error| GraphError::new(&error.code, error.message))?;
        self.add_node_with_schema(
            node_id,
            code,
            Schema {
                input: declaration.schema.input.clone(),
                output: declaration.schema.output.clone(),
            },
        )
    }

    /// Bind an Agent node declared by the DSL.
    pub fn bind_agent<A: Agent<Reply = crate::agent::reply::Handle> + 'static>(
        &mut self,
        node_id: impl Into<String>,
        agent: A,
    ) -> Result<&mut Self, GraphError> {
        let node_id = node_id.into();
        self.require_dsl_type(&node_id, "agent")?;
        self.add_agent_node_with_schema(node_id, agent)
    }

    /// Bind a Message Node declared as a
    /// `tool` node in the DSL.
    pub fn bind_tool<N>(
        &mut self,
        node_id: impl Into<String>,
        node: N,
    ) -> Result<&mut Self, GraphError>
    where
        N: Node<Error> + Any,
    {
        let node_id = node_id.into();
        self.require_dsl_type(&node_id, "tool")?;
        let schema = self.dsl_schema(&node_id)?;
        self.add_node_with_schemas(node_id, node, schema.input, schema.output)
    }

    /// Bind a compiled child Workflow declared as a `graph` node.
    pub fn bind_graph(
        &mut self,
        node_id: impl Into<String>,
        workflow: &Compile,
    ) -> Result<&mut Self, GraphError> {
        let node_id = node_id.into();
        self.require_dsl_type(&node_id, "graph")?;
        self.add_graph_node(node_id, workflow)
    }

    /// Bind the application-owned route function for one DSL condition.
    pub fn bind_condition<F, Fut>(
        &mut self,
        from: impl Into<String>,
        route: F,
    ) -> Result<&mut Self, GraphError>
    where
        F: Fn(Messages) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<String>, Error>> + Send + 'static,
    {
        let from = from.into();
        if !self
            .graph
            .conditional_edges
            .iter()
            .any(|condition| condition.from == from)
        {
            return Err(GraphError::new(
                "UNKNOWN_CONDITION",
                "condition is not declared",
            ));
        }
        if self
            .routes
            .insert(from, Arc::new(move |messages| Box::pin(route(messages))))
            .is_some()
        {
            return Err(GraphError::new(
                "DUPLICATE_CONDITION",
                "condition is already bound",
            ));
        }
        Ok(self)
    }

    /// Bind the application-owned loop predicate for one DSL loop.
    pub fn bind_loop<F, Fut>(
        &mut self,
        from: impl Into<String>,
        condition: F,
    ) -> Result<&mut Self, GraphError>
    where
        F: Fn(Messages) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        let from = from.into();
        if !self
            .graph
            .loop_definitions
            .iter()
            .any(|loop_edge| loop_edge.from == from)
        {
            return Err(GraphError::new("UNKNOWN_LOOP", "loop is not declared"));
        }
        if self
            .loops
            .insert(
                from,
                Arc::new(move |messages| Box::pin(condition(messages))),
            )
            .is_some()
        {
            return Err(GraphError::new("DUPLICATE_LOOP", "loop is already bound"));
        }
        Ok(self)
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
        self.add_agent_node_with_schema_and_values(node_id, agent, input, output)
    }

    fn add_agent_node_with_schema<A: Agent<Reply = crate::agent::reply::Handle> + 'static>(
        &mut self,
        node_id: String,
        agent: A,
    ) -> Result<&mut Self, GraphError> {
        let input = serde_json::to_value(schema_for!(agent::Input))
            .map_err(|error| GraphError::new("SCHEMA_ERROR", error.to_string()))?;
        let output = serde_json::to_value(schema_for!(Messages))
            .map_err(|error| GraphError::new("SCHEMA_ERROR", error.to_string()))?;
        self.add_agent_node_with_schema_and_values(node_id, agent, input, output)
    }

    fn add_agent_node_with_schema_and_values<
        A: Agent<Reply = crate::agent::reply::Handle> + 'static,
    >(
        &mut self,
        node_id: String,
        agent: A,
        input: Value,
        output: Value,
    ) -> Result<&mut Self, GraphError> {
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

    pub fn add_edge(
        &mut self,
        from: impl Into<Endpoint>,
        to: impl Into<Endpoint>,
    ) -> Result<&mut Self, GraphError> {
        let edge = Edge {
            from: from.into(),
            to: to.into(),
        };
        self.validate_edge(&edge)?;
        if edge.from.node() == edge.to.node() && edge.from.node().is_some() {
            return Err(GraphError::new(
                "INVALID_EDGE",
                "ordinary edge cannot be a self-loop",
            ));
        }
        if self.graph.ordinary_edges.contains(&edge) {
            return Err(GraphError::new("DUPLICATE_EDGE", "duplicate ordinary edge"));
        }
        if self
            .graph
            .join_edges
            .iter()
            .any(|join| edge.to.node() == Some(&join.to))
        {
            return Err(GraphError::new(
                "CONFLICTING_ACTIVATION",
                "Join edge target cannot have an ordinary incoming edge",
            ));
        }
        self.graph.ordinary_edges.push(edge);
        Ok(self)
    }

    /// Add a Join edge between existing source nodes and an existing target.
    /// This does not create a node or an execution record for the relation.
    pub fn add_join_edge(
        &mut self,
        from: impl IntoIterator<Item = impl Into<String>>,
        to: impl Into<String>,
    ) -> Result<&mut Self, GraphError> {
        let join = JoinEdge {
            from: from.into_iter().map(Into::into).collect(),
            to: to.into(),
        };
        if join.from.len() < 2 || join.from.iter().collect::<BTreeSet<_>>().len() != join.from.len()
        {
            return Err(GraphError::new(
                "INVALID_JOIN",
                "Join edge requires at least two distinct sources",
            ));
        }
        self.require_node(&join.to)?;
        for source in &join.from {
            self.require_node(source)?;
        }
        if join.from.iter().any(|source| source == &join.to) {
            return Err(GraphError::new(
                "INVALID_JOIN",
                "Join edge cannot include its target as a source",
            ));
        }
        if self
            .graph
            .join_edges
            .iter()
            .any(|existing| existing.to == join.to)
        {
            return Err(GraphError::new(
                "DUPLICATE_JOIN",
                "target already has a Join edge",
            ));
        }
        if self
            .graph
            .ordinary_edges
            .iter()
            .any(|edge| edge.to.node() == Some(&join.to))
        {
            return Err(GraphError::new(
                "CONFLICTING_ACTIVATION",
                "Join edge target cannot have an ordinary incoming edge",
            ));
        }
        self.graph.join_edges.push(join);
        Ok(self)
    }

    /// Declares the statically allowed targets of a conditional relation.
    /// The actual selected targets are still committed in NodeExecution.to.
    pub fn add_conditional_edges<F, Fut>(
        &mut self,
        from: impl Into<String>,
        route: F,
        to: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<&mut Self, GraphError>
    where
        F: Fn(Messages) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<String>, Error>> + Send + 'static,
    {
        let source = from.into();
        let relation = Conditional {
            from: source.clone(),
            to: to.into_iter().map(Into::into).collect(),
        };
        self.require_node(&relation.from)?;
        if relation.to.is_empty()
            || relation.to.iter().collect::<BTreeSet<_>>().len() != relation.to.len()
        {
            return Err(GraphError::new(
                "INVALID_CONDITION",
                "conditional relation requires distinct targets",
            ));
        }
        for target in &relation.to {
            self.require_node(target)?;
        }
        if relation.to.iter().any(|target| target == &relation.from) {
            return Err(GraphError::new(
                "INVALID_CONDITION",
                "conditional relation cannot target its source",
            ));
        }
        if self
            .graph
            .conditional_edges
            .iter()
            .any(|existing| existing.from == relation.from)
        {
            return Err(GraphError::new(
                "DUPLICATE_CONDITION",
                "a node can have only one conditional route",
            ));
        }
        if self
            .graph
            .conditional_edges
            .iter()
            .any(|existing| existing.from == relation.from && existing.to == relation.to)
        {
            return Err(GraphError::new(
                "DUPLICATE_EDGE",
                "duplicate conditional edge",
            ));
        }
        self.graph.conditional_edges.push(relation);
        self.routes
            .insert(source, Arc::new(move |messages| Box::pin(route(messages))));
        Ok(self)
    }

    pub fn add_fan_out_edges(
        &mut self,
        from: impl Into<String>,
        to: impl Into<String>,
    ) -> Result<&mut Self, GraphError> {
        let relation = FanOut {
            from: from.into(),
            to: to.into(),
            mode: "multi".into(),
        };
        self.require_node(&relation.from)?;
        self.require_node(&relation.to)?;
        if relation.from == relation.to {
            return Err(GraphError::new(
                "INVALID_FAN_OUT",
                "fan-out cannot be a self-loop",
            ));
        }
        if self.graph.fan_out_definitions.contains(&relation) {
            return Err(GraphError::new("DUPLICATE_EDGE", "duplicate fan-out edge"));
        }
        self.graph.fan_out_definitions.push(relation);
        Ok(self)
    }

    pub fn add_loop_edge<F, Fut>(
        &mut self,
        from: impl Into<String>,
        to: impl Into<String>,
        condition: F,
    ) -> Result<&mut Self, GraphError>
    where
        F: Fn(Messages) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        let source = from.into();
        let relation = Loop {
            from: source.clone(),
            to: to.into(),
        };
        self.require_node(&relation.from)?;
        self.require_node(&relation.to)?;
        if relation.from == relation.to {
            return Err(GraphError::new("INVALID_LOOP", "self-loop is not allowed"));
        }
        if self
            .graph
            .loop_definitions
            .iter()
            .any(|existing| existing.from == relation.from)
        {
            return Err(GraphError::new(
                "DUPLICATE_LOOP",
                "a node can have only one loop condition",
            ));
        }
        if self.graph.loop_definitions.contains(&relation) {
            return Err(GraphError::new("DUPLICATE_EDGE", "duplicate loop edge"));
        }
        self.graph.loop_definitions.push(relation);
        self.loops.insert(
            source,
            Arc::new(move |messages| Box::pin(condition(messages))),
        );
        Ok(self)
    }

    pub fn add_failure_edges(
        &mut self,
        from: impl IntoIterator<Item = impl Into<String>>,
        to: impl IntoIterator<Item = impl Into<String>>,
        on: impl Into<String>,
    ) -> Result<&mut Self, GraphError> {
        let relation = FailureRelation {
            from: from.into_iter().map(Into::into).collect(),
            to: to.into_iter().map(Into::into).collect(),
            on: on.into(),
            codes: Vec::new(),
        };
        if relation.from.is_empty() || relation.to.is_empty() {
            return Err(GraphError::new(
                "INVALID_FAILURE_RELATION",
                "failure relation requires from and to",
            ));
        }
        if relation.on != "node_failed" && relation.on != "join_failed" {
            return Err(GraphError::new(
                "INVALID_FAILURE_RELATION",
                "failure relation on must be node_failed or join_failed",
            ));
        }
        if relation.on == "node_failed" && relation.from.len() != 1 {
            return Err(GraphError::new(
                "INVALID_FAILURE_RELATION",
                "node_failed relation requires exactly one source",
            ));
        }
        if relation.from.iter().collect::<BTreeSet<_>>().len() != relation.from.len()
            || relation.to.iter().collect::<BTreeSet<_>>().len() != relation.to.len()
        {
            return Err(GraphError::new(
                "INVALID_FAILURE_RELATION",
                "failure relation sources and targets must be distinct",
            ));
        }
        if relation
            .from
            .iter()
            .any(|source| relation.to.iter().any(|target| source == target))
        {
            return Err(GraphError::new(
                "INVALID_FAILURE_RELATION",
                "failure relation cannot be a self-loop",
            ));
        }
        for node_id in relation.from.iter().chain(relation.to.iter()) {
            self.require_node(node_id)?;
        }
        if relation.on == "join_failed" {
            let sources: BTreeSet<&str> = relation.from.iter().map(String::as_str).collect();
            let matching_joins = self
                .graph
                .join_edges
                .iter()
                .filter(|join| {
                    join.from.len() == sources.len()
                        && join
                            .from
                            .iter()
                            .map(String::as_str)
                            .collect::<BTreeSet<_>>()
                            == sources
                })
                .count();
            if matching_joins != 1 {
                return Err(GraphError::new(
                    "INVALID_FAILURE_RELATION",
                    "join_failed relation must match exactly one Join edge source set",
                ));
            }
        }
        if self.graph.failure_relations.contains(&relation) {
            return Err(GraphError::new(
                "DUPLICATE_FAILURE_RELATION",
                "duplicate failure relation",
            ));
        }
        self.graph.failure_relations.push(relation);
        Ok(self)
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

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let sorted: BTreeMap<_, _> = object.into_iter().collect();
            Value::Object(
                sorted
                    .into_iter()
                    .map(|(key, value)| (key, canonicalize(value)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize).collect()),
        value => value,
    }
}
