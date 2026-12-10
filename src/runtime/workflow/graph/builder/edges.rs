//! Graph relations and validation at insertion time.

use std::{collections::BTreeSet, future::Future, sync::Arc};

use crate::{Error, components::message::Messages};

use super::super::{
    GraphError,
    definition::{Conditional, Edge, Endpoint, FailureRelation, FanOut, JoinEdge, Loop},
};
use super::Builder;

impl Builder {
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

    fn require_node(&self, node_id: &str) -> Result<(), GraphError> {
        if self.nodes.contains_key(node_id) {
            Ok(())
        } else {
            Err(GraphError::new(
                "UNKNOWN_NODE",
                format!("unknown node: {node_id}"),
            ))
        }
    }

    fn validate_edge(&self, edge: &Edge) -> Result<(), GraphError> {
        if matches!(edge.from, Endpoint::End)
            || matches!(edge.to, Endpoint::Start)
            || matches!((&edge.from, &edge.to), (Endpoint::Start, Endpoint::End))
        {
            return Err(GraphError::new(
                "INVALID_ENDPOINT",
                "invalid START/END connection",
            ));
        }
        if let Some(node_id) = edge.from.node() {
            self.require_node(node_id)?;
        }
        if let Some(node_id) = edge.to.node() {
            self.require_node(node_id)?;
        }
        Ok(())
    }
}
