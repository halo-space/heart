use super::*;

impl Builder {
    pub fn compile(self) -> Result<Compile, GraphError> {
        if self.definition_id.trim().is_empty() {
            return Err(GraphError::new(
                "INVALID_DEFINITION_ID",
                "definition_id must be non-empty",
            ));
        }
        if self.nodes.is_empty() {
            return Err(GraphError::new(
                "EMPTY_GRAPH",
                "workflow must contain a node",
            ));
        }
        self.validate_bindings_present()?;
        self.validate_graph()?;
        let version = self.version()?;
        let definition = Definition {
            definition_id: self.definition_id,
            version,
            nodes: self.nodes,
            graph: self.graph,
        };
        Ok(Compile {
            inner: Arc::new(CompileInner {
                definition,
                executors: self.executors,
                graph_nodes: self.graph_nodes,
                agents: self.agents,
                routes: self.routes,
                loops: self.loops,
            }),
        })
    }

    pub(super) fn node_mut(&mut self, node_id: &str) -> Result<&mut NodeDefinition, GraphError> {
        self.nodes
            .get_mut(node_id)
            .ok_or_else(|| GraphError::new("UNKNOWN_NODE", format!("unknown node: {node_id}")))
    }

    pub(super) fn dsl_node(
        &self,
        node_id: &str,
    ) -> Result<&crate::runtime::workflow::dsl::Node, GraphError> {
        self.dsl_nodes.get(node_id).ok_or_else(|| {
            GraphError::new(
                "UNKNOWN_NODE",
                format!("node is not declared by the DSL: {node_id}"),
            )
        })
    }

    pub(super) fn dsl_schema(&self, node_id: &str) -> Result<Schema, GraphError> {
        let node = self.dsl_node(node_id)?;
        Ok(Schema {
            input: node.schema.input.clone(),
            output: node.schema.output.clone(),
        })
    }

    pub(super) fn require_dsl_type(&self, node_id: &str, expected: &str) -> Result<(), GraphError> {
        let node = self.dsl_node(node_id)?;
        if node.node_type != expected {
            return Err(GraphError::new(
                "INVALID_NODE_TYPE",
                format!("node {node_id} is not a {expected} node"),
            ));
        }
        Ok(())
    }

    pub(super) fn validate_bindings_present(&self) -> Result<(), GraphError> {
        for node_id in self.nodes.keys() {
            let bound = self.executors.contains_key(node_id)
                || self.agents.contains_key(node_id)
                || self.graph_nodes.contains_key(node_id);
            if !bound {
                return Err(GraphError::new(
                    "UNBOUND_NODE",
                    format!("workflow node has no executable binding: {node_id}"),
                ));
            }
        }
        for condition in &self.graph.conditional_edges {
            if !self.routes.contains_key(&condition.from) {
                return Err(GraphError::new(
                    "UNBOUND_CONDITION",
                    format!("condition has no route binding: {}", condition.from),
                ));
            }
        }
        for loop_edge in &self.graph.loop_definitions {
            if !self.loops.contains_key(&loop_edge.from) {
                return Err(GraphError::new(
                    "UNBOUND_LOOP",
                    format!("loop has no predicate binding: {}", loop_edge.from),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn require_node(&self, node_id: &str) -> Result<(), GraphError> {
        if self.nodes.contains_key(node_id) {
            Ok(())
        } else {
            Err(GraphError::new(
                "UNKNOWN_NODE",
                format!("unknown node: {node_id}"),
            ))
        }
    }

    pub(super) fn validate_edge(&self, edge: &Edge) -> Result<(), GraphError> {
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

    pub(super) fn validate_graph(&self) -> Result<(), GraphError> {
        let mut entries = Vec::new();
        let mut exits = BTreeSet::new();
        let mut adjacency: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        let mut dag_adjacency: BTreeMap<&str, BTreeSet<&str>> = self
            .nodes
            .keys()
            .map(|node_id| (node_id.as_str(), BTreeSet::new()))
            .collect();
        for edge in &self.graph.ordinary_edges {
            match (&edge.from, &edge.to) {
                (Endpoint::Start, Endpoint::Node(target)) => entries.push(target.as_str()),
                (Endpoint::Node(source), Endpoint::End) => {
                    exits.insert(source.as_str());
                }
                (Endpoint::Node(source), Endpoint::Node(target)) => {
                    adjacency.entry(source).or_default().push(target);
                    dag_adjacency.entry(source).or_default().insert(target);
                }
                _ => return Err(GraphError::new("INVALID_ENDPOINT", "invalid ordinary edge")),
            }
        }
        if entries.is_empty() || exits.is_empty() {
            return Err(GraphError::new(
                "MISSING_BOUNDARY",
                "workflow requires START and END connections",
            ));
        }
        for join in &self.graph.join_edges {
            for source in &join.from {
                adjacency.entry(source).or_default().push(&join.to);
                dag_adjacency.entry(source).or_default().insert(&join.to);
            }
        }
        for relation in &self.graph.conditional_edges {
            for target in &relation.to {
                adjacency
                    .entry(relation.from.as_str())
                    .or_default()
                    .push(target.as_str());
                dag_adjacency
                    .entry(relation.from.as_str())
                    .or_default()
                    .insert(target.as_str());
            }
        }
        for relation in &self.graph.fan_out_definitions {
            adjacency
                .entry(relation.from.as_str())
                .or_default()
                .push(relation.to.as_str());
            dag_adjacency
                .entry(relation.from.as_str())
                .or_default()
                .insert(relation.to.as_str());
        }
        for relation in &self.graph.loop_definitions {
            adjacency
                .entry(relation.from.as_str())
                .or_default()
                .push(relation.to.as_str());
        }
        for relation in &self.graph.failure_relations {
            for source in &relation.from {
                for target in &relation.to {
                    adjacency
                        .entry(source.as_str())
                        .or_default()
                        .push(target.as_str());
                    dag_adjacency
                        .entry(source.as_str())
                        .or_default()
                        .insert(target.as_str());
                }
            }
        }
        let mut incoming = self
            .nodes
            .keys()
            .map(|node_id| (node_id.as_str(), 0_usize))
            .collect::<BTreeMap<_, _>>();
        for targets in dag_adjacency.values() {
            for target in targets {
                *incoming
                    .get_mut(target)
                    .expect("validated graph target must exist") += 1;
            }
        }
        let mut ready = incoming
            .iter()
            .filter_map(|(node_id, count)| (*count == 0).then_some(*node_id))
            .collect::<VecDeque<_>>();
        let mut visited = 0_usize;
        while let Some(node_id) = ready.pop_front() {
            visited += 1;
            for target in dag_adjacency.get(node_id).into_iter().flatten() {
                let count = incoming
                    .get_mut(target)
                    .expect("validated graph target must exist");
                *count -= 1;
                if *count == 0 {
                    ready.push_back(target);
                }
            }
        }
        if visited != self.nodes.len() {
            return Err(GraphError::new(
                "GRAPH_CYCLE",
                "workflow contains a cycle outside an explicit loop relation",
            ));
        }
        let mut reachable = BTreeSet::new();
        let mut queue: VecDeque<&str> = entries.into();
        while let Some(node) = queue.pop_front() {
            if reachable.insert(node) {
                queue.extend(adjacency.get(node).into_iter().flatten().copied());
            }
        }
        if self
            .nodes
            .keys()
            .any(|node| !reachable.contains(node.as_str()))
        {
            return Err(GraphError::new(
                "UNREACHABLE_NODE",
                "every Node must be reachable from START",
            ));
        }
        if !exits.iter().any(|exit| reachable.contains(exit)) {
            return Err(GraphError::new(
                "UNREACHABLE_END",
                "END is not reachable from START",
            ));
        }
        self.validate_bindings()
    }

    pub(super) fn validate_bindings(&self) -> Result<(), GraphError> {
        for (target_id, target) in &self.nodes {
            let incoming: BTreeSet<&str> = self
                .graph
                .ordinary_edges
                .iter()
                .filter(|edge| edge.to.node() == Some(target_id))
                .filter_map(|edge| edge.from.node())
                .chain(
                    self.graph
                        .join_edges
                        .iter()
                        .filter(|join| &join.to == target_id)
                        .flat_map(|join| join.from.iter().map(String::as_str)),
                )
                .chain(
                    self.graph
                        .conditional_edges
                        .iter()
                        .filter(|relation| relation.to.iter().any(|target| target == target_id))
                        .map(|relation| relation.from.as_str()),
                )
                .chain(
                    self.graph
                        .fan_out_definitions
                        .iter()
                        .filter(|relation| relation.to == *target_id)
                        .map(|relation| relation.from.as_str()),
                )
                .chain(
                    self.graph
                        .loop_definitions
                        .iter()
                        .filter(|relation| relation.to == *target_id)
                        .map(|relation| relation.from.as_str()),
                )
                .collect();
            let entry = self.graph.ordinary_edges.iter().any(|edge| {
                matches!(edge.from, Endpoint::Start) && edge.to.node() == Some(target_id)
            });
            for binding in target.attrs.input.values() {
                let source_id = binding.from.node_id.as_str();
                if source_id == START {
                    if !entry {
                        return Err(GraphError::new(
                            "INVALID_BINDING",
                            format!("START is not an incoming source of {target_id}"),
                        ));
                    }
                    // START values come from the Workflow's initial Messages,
                    // so they have no compiled predecessor output schema.
                    continue;
                }
                if !incoming.contains(source_id) {
                    return Err(GraphError::new(
                        "INVALID_BINDING",
                        format!("{source_id} is not an incoming source of {target_id}"),
                    ));
                }
            }
            // With no explicit field mapping, a structured node receives the
            // values produced by its active predecessor relation. This also
            // covers a loop target whose first execution starts at START and
            // later executions arrive through the back edge. Explicit
            // mappings still need every required field to be declared.
        }
        Ok(())
    }

    pub(super) fn version(&self) -> Result<String, GraphError> {
        let value = serde_json::json!({
            "definition_id": self.definition_id,
            "dsl_nodes": &self.dsl_nodes,
            "nodes": self.nodes,
            "graph": self.graph,
        });
        let canonical = canonicalize(value);
        let bytes = serde_json::to_vec(&canonical)
            .map_err(|error| GraphError::new("SERIALIZATION", error.to_string()))?;
        Ok(format!("sha256:{:x}", Sha256::digest(bytes)))
    }
}
