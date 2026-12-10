//! Native DSL declarations and their explicit runtime bindings.

use std::{any::Any, future::Future, sync::Arc};

use crate::{
    Error,
    agent::Agent,
    components::{message::Messages, middleware::RetryPolicy, node::Node},
};

use super::super::{
    GraphError,
    definition::{
        Compile, Conditional, Edge, FailureRelation, FanOut, FieldSource, InputBinding, JoinEdge,
        Loop, NodeAttrs, NodeDefinition, Schema,
    },
};
use super::Builder;

impl Builder {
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
        self.add_agent_node(node_id, agent)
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
        if self.routes.contains_key(&from) {
            return Err(GraphError::new(
                "DUPLICATE_CONDITION",
                "condition is already bound",
            ));
        }
        self.routes
            .insert(from, Arc::new(move |messages| Box::pin(route(messages))));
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
        if self.loops.contains_key(&from) {
            return Err(GraphError::new("DUPLICATE_LOOP", "loop is already bound"));
        }
        self.loops.insert(
            from,
            Arc::new(move |messages| Box::pin(condition(messages))),
        );
        Ok(self)
    }

    fn dsl_node(&self, node_id: &str) -> Result<&crate::runtime::workflow::dsl::Node, GraphError> {
        self.dsl_nodes.get(node_id).ok_or_else(|| {
            GraphError::new(
                "UNKNOWN_NODE",
                format!("node is not declared by the DSL: {node_id}"),
            )
        })
    }

    fn dsl_schema(&self, node_id: &str) -> Result<Schema, GraphError> {
        let node = self.dsl_node(node_id)?;
        Ok(Schema {
            input: node.schema.input.clone(),
            output: node.schema.output.clone(),
        })
    }

    fn require_dsl_type(&self, node_id: &str, expected: &str) -> Result<(), GraphError> {
        let node = self.dsl_node(node_id)?;
        if node.node_type != expected {
            return Err(GraphError::new(
                "INVALID_NODE_TYPE",
                format!("node {node_id} is not a {expected} node"),
            ));
        }
        Ok(())
    }
}
