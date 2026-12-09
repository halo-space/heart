use super::*;

impl State {
    /// Returns nodes that can be activated in the current step. The actual
    /// source executions and committed `to` decisions, not aggregate node
    /// status, determine readiness.
    pub fn ready_nodes(&self, definition: &Definition) -> Vec<String> {
        if self.status != Status::Running {
            return Vec::new();
        }
        if self.nodes.values().any(|node| {
            node.executions.values().any(|execution| {
                execution.idx == self.step
                    && matches!(
                        execution.status,
                        crate::runtime::workflow::node::status::execution::Status::Pending
                            | crate::runtime::workflow::node::status::execution::Status::Running
                            | crate::runtime::workflow::node::status::execution::Status::Waiting
                    )
            })
        }) {
            return Vec::new();
        }
        definition
            .nodes
            .keys()
            .filter(|node_id| self.activation_sources(definition, node_id).is_some())
            .cloned()
            .collect()
    }

    /// The full committed source set for one activation. `None` means the
    /// target must not be scheduled in this step; `Some([])` is START.
    pub fn activation_sources(
        &self,
        definition: &Definition,
        node_id: &str,
    ) -> Option<Vec<crate::runtime::workflow::node::ExecutionRef>> {
        let target = self.nodes.get(node_id)?;
        if target
            .executions
            .values()
            .any(|execution| execution.idx == self.step)
        {
            return None;
        }
        if self.step == 0 {
            return definition
                .graph
                .ordinary_edges
                .iter()
                .any(|edge| matches!(edge.from, Endpoint::Start) && edge.to.node() == Some(node_id))
                .then(Vec::new);
        }

        // A join-failure relation fires only after every declared source has
        // reached a terminal execution in an earlier step and at least one
        // source failed. The handler receives the complete source execution
        // set so the failure remains auditable without synthesising a
        // business message.
        if let Some(relation) = definition.graph.failure_relations.iter().find(|relation| {
            relation.on == "join_failed" && relation.to.iter().any(|target| target == node_id)
        }) {
            let common_step = self.common_terminal_step(&relation.from)?;
            let mut refs = Vec::with_capacity(relation.from.len());
            let mut any_failed = false;
            for source in &relation.from {
                let execution = self.nodes.get(source).and_then(|state| {
                    state
                        .executions
                        .values()
                        .filter(|execution| {
                            execution.idx == common_step
                                && matches!(
                                    execution.status,
                                    crate::runtime::workflow::node::status::execution::Status::Succeeded
                                        | crate::runtime::workflow::node::status::execution::Status::Failed
                                        | crate::runtime::workflow::node::status::execution::Status::Cancelled
                                )
                        })
                        .max_by_key(|execution| (execution.idx, execution.exec_id))
                })?;
                any_failed |= execution.status
                    == crate::runtime::workflow::node::status::execution::Status::Failed
                    && (relation.codes.is_empty()
                        || execution.error.as_ref().is_some_and(|error| {
                            relation
                                .codes
                                .iter()
                                .any(|code| code == error.code.as_str())
                        }));
                refs.push(crate::runtime::workflow::node::ExecutionRef {
                    node_id: source.clone(),
                    exec_id: execution.exec_id,
                });
            }
            if !any_failed {
                return None;
            }
            if target
                .executions
                .values()
                .any(|execution| execution.from == refs)
            {
                return None;
            }
            return Some(refs);
        }

        let join = definition
            .graph
            .join_edges
            .iter()
            .find(|join| join.to == node_id);
        let join_step = join.and_then(|join| self.common_terminal_step(&join.from));
        if join.is_some() && join_step.is_none() {
            return None;
        }
        let mut sources = Vec::new();
        if let Some(join) = join {
            sources.extend(join.from.iter().map(String::as_str));
        } else {
            for edge in &definition.graph.ordinary_edges {
                if edge.to.node() == Some(node_id)
                    && let Some(source) = edge.from.node()
                {
                    sources.push(source);
                }
            }
            for relation in &definition.graph.conditional_edges {
                if relation.to.iter().any(|target| target == node_id) {
                    sources.push(&relation.from);
                }
            }
            for relation in &definition.graph.fan_out_definitions {
                if relation.to == node_id {
                    sources.push(&relation.from);
                }
            }
            for relation in &definition.graph.loop_definitions {
                if relation.to == node_id {
                    sources.push(&relation.from);
                }
            }
            for relation in &definition.graph.failure_relations {
                if relation.on == "node_failed"
                    && relation.to.iter().any(|target| target == node_id)
                {
                    sources.extend(relation.from.iter().map(String::as_str));
                }
            }
        }
        let mut seen = BTreeSet::new();
        sources.retain(|source| seen.insert(*source));
        let mut from = Vec::new();
        for source in &sources {
            let matched = self.nodes.get(*source).and_then(|state| {
                state
                    .executions
                    .values()
                    .filter(|execution| {
                        let normal = execution.status
                            == crate::runtime::workflow::node::status::execution::Status::Succeeded
                            && execution.to.iter().any(|target| target == node_id);
                        let failure = execution.status
                            == crate::runtime::workflow::node::status::execution::Status::Failed
                            && execution.error.is_some()
                            && definition.graph.failure_relations.iter().any(|relation| {
                                relation.on == "node_failed"
                                    && relation.from.len() == 1
                                    && relation.from[0] == *source
                                    && relation.to.iter().any(|target| target == node_id)
                                    && (relation.codes.is_empty()
                                        || execution.error.as_ref().is_some_and(|error| {
                                            relation
                                                .codes
                                                .iter()
                                                .any(|code| code == error.code.as_str())
                                        }))
                            });
                        (normal || failure)
                            && (if join.is_some() {
                                Some(execution.idx) == join_step
                            } else {
                                execution.idx == self.step - 1
                            })
                    })
                    .max_by_key(|execution| (execution.idx, execution.exec_id))
            });
            if let Some(execution) = matched {
                from.push(crate::runtime::workflow::node::ExecutionRef {
                    node_id: (*source).to_owned(),
                    exec_id: execution.exec_id,
                });
            } else if join.is_some() {
                return None;
            }
        }
        if from.is_empty() {
            return None;
        }
        if join.is_some()
            && target
                .executions
                .values()
                .any(|execution| execution.from == from)
        {
            return None;
        }
        Some(from)
    }

    #[doc(hidden)]
    #[allow(dead_code)]
    pub(crate) fn start_execution(
        &mut self,
        definition: &Definition,
        node_id: &str,
        exec_id: i64,
        from: Vec<crate::runtime::workflow::node::ExecutionRef>,
    ) -> Result<(), Error> {
        if self
            .nodes
            .values()
            .any(|state| state.executions.contains_key(&exec_id))
        {
            return Err(Error::new("CONFLICT", "exec_id already exists in workflow"));
        }
        self.start_execution_inner(definition, node_id, exec_id, from, true)
    }

    #[doc(hidden)]
    pub(crate) fn start_batch(
        &mut self,
        definition: &Definition,
        executions: Vec<(
            String,
            i64,
            Vec<crate::runtime::workflow::node::ExecutionRef>,
        )>,
    ) -> Result<(), Error> {
        let mut ids = BTreeSet::new();
        if executions.iter().any(|(_, exec_id, _)| {
            !ids.insert(*exec_id)
                || self
                    .nodes
                    .values()
                    .any(|state| state.executions.contains_key(exec_id))
        }) {
            return Err(Error::new("CONFLICT", "exec_id already exists in workflow"));
        }
        let ready: BTreeSet<String> = self.ready_nodes(definition).into_iter().collect();
        let mut seen = BTreeSet::new();
        if executions
            .iter()
            .any(|(node_id, _, _)| !ready.contains(node_id) || !seen.insert(node_id.clone()))
        {
            return Err(Error::new(
                "INVALID_STATE",
                "every batch execution must target a distinct ready node",
            ));
        }
        let mut candidate = self.clone();
        for (node_id, exec_id, from) in executions {
            candidate.start_execution_inner(definition, &node_id, exec_id, from, false)?;
        }
        *self = candidate;
        Ok(())
    }

    fn start_execution_inner(
        &mut self,
        definition: &Definition,
        node_id: &str,
        exec_id: i64,
        from: Vec<crate::runtime::workflow::node::ExecutionRef>,
        require_ready: bool,
    ) -> Result<(), Error> {
        if exec_id <= 0 {
            return Err(Error::new("INVALID_ARGUMENTS", "exec_id must be positive"));
        }
        if require_ready && !self.ready_nodes(definition).iter().any(|id| id == node_id) {
            return Err(Error::new("INVALID_STATE", "workflow node is not ready"));
        }
        let expected = self
            .activation_sources(definition, node_id)
            .ok_or_else(|| {
                Error::new("INVALID_STATE", "workflow node is not ready in this step")
            })?;
        if from != expected {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "source executions do not match committed graph relations",
            ));
        }
        let step = self.step;
        let node = self.node_mut(node_id)?;
        node.status = crate::runtime::workflow::node::status::Status::Active;
        node.insert(crate::runtime::workflow::node::Execution {
            exec_id,
            idx: step,
            status: crate::runtime::workflow::node::status::execution::Status::Running,
            from,
            ..Default::default()
        })?;
        node.append_attempt(
            exec_id,
            crate::runtime::workflow::node::Attempt {
                idx: 0,
                status: crate::runtime::workflow::node::status::attempt::Status::Running,
                ..Default::default()
            },
        )
    }

    #[doc(hidden)]
    pub(crate) fn complete_execution(
        &mut self,
        node_id: &str,
        exec_id: i64,
        messages: Messages,
        to: Vec<String>,
    ) -> Result<(), Error> {
        let node = self.node_mut(node_id)?;
        let execution = node.execution_mut(exec_id)?;
        if !matches!(
            execution.status,
            crate::runtime::workflow::node::status::execution::Status::Running
                | crate::runtime::workflow::node::status::execution::Status::Waiting
        ) {
            return Err(Error::new("INVALID_STATE", "execution is not active"));
        }
        execution.status = crate::runtime::workflow::node::status::execution::Status::Succeeded;
        if let Some(attempt) = execution.attempts.last_mut() {
            attempt.status = crate::runtime::workflow::node::status::attempt::Status::Succeeded;
        }
        execution.messages = messages;
        execution.to = to;
        node.status = crate::runtime::workflow::node::status::Status::Succeeded;
        self.forget_wait_locations(node_id, exec_id);
        Ok(())
    }

    #[doc(hidden)]
    pub(crate) fn wait_execution(
        &mut self,
        node_id: &str,
        exec_id: i64,
        wait_id: String,
    ) -> Result<(), Error> {
        if self.pause(node_id)?.is_some() {
            return Err(Error::new("CONFLICT", "workflow node already has a wait"));
        }
        let node = self.node_mut(node_id)?;
        let execution = node.execution_mut(exec_id)?;
        // Native Agent/child progress can mark this execution waiting before
        // its final Wait signal registers the ordinary wait record. The pause
        // check above still rejects registering that record twice.
        if !matches!(
            execution.status,
            crate::runtime::workflow::node::status::execution::Status::Running
                | crate::runtime::workflow::node::status::execution::Status::Waiting
        ) {
            return Err(Error::new("INVALID_STATE", "execution is not active"));
        }
        if execution.waits.contains_key(&wait_id) {
            return Err(Error::new("CONFLICT", "execution wait already exists"));
        }
        execution.status = crate::runtime::workflow::node::status::execution::Status::Waiting;
        if let Some(attempt) = execution.attempts.last_mut() {
            attempt.status = crate::runtime::workflow::node::status::attempt::Status::Waiting;
        }
        execution.waits.insert(
            wait_id.clone(),
            crate::runtime::workflow::node::Wait {
                kind: "external".into(),
                status: crate::runtime::workflow::node::status::wait::Status::Waiting,
                created_time: 0,
                resolved_time: None,
                response: None,
            },
        );
        Ok(())
    }

    #[doc(hidden)]
    pub(crate) fn fail_execution(
        &mut self,
        node_id: &str,
        exec_id: i64,
        error: Error,
    ) -> Result<(), Error> {
        let node = self.node_mut(node_id)?;
        let execution = node.execution_mut(exec_id)?;
        if !matches!(
            execution.status,
            crate::runtime::workflow::node::status::execution::Status::Pending
                | crate::runtime::workflow::node::status::execution::Status::Running
                | crate::runtime::workflow::node::status::execution::Status::Waiting
        ) {
            return Err(Error::new("INVALID_STATE", "execution is not active"));
        }
        execution.status = crate::runtime::workflow::node::status::execution::Status::Failed;
        if let Some(attempt) = execution.attempts.last_mut()
            && matches!(
                attempt.status,
                crate::runtime::workflow::node::status::attempt::Status::Running
                    | crate::runtime::workflow::node::status::attempt::Status::Waiting
            )
        {
            attempt.status = crate::runtime::workflow::node::status::attempt::Status::Failed;
            attempt.error = Some(error.clone());
        }
        execution.error = Some(error);
        node.status = crate::runtime::workflow::node::status::Status::Failed;
        self.forget_wait_locations(node_id, exec_id);
        Ok(())
    }

    #[doc(hidden)]
    pub(crate) fn cancel_execution(&mut self, node_id: &str, exec_id: i64) -> Result<(), Error> {
        let node = self.node_mut(node_id)?;
        let execution = node.execution_mut(exec_id)?;
        if !matches!(
            execution.status,
            crate::runtime::workflow::node::status::execution::Status::Pending
                | crate::runtime::workflow::node::status::execution::Status::Running
                | crate::runtime::workflow::node::status::execution::Status::Waiting
        ) {
            return Err(Error::new("INVALID_STATE", "execution is not active"));
        }
        execution.status = crate::runtime::workflow::node::status::execution::Status::Cancelled;
        if let Some(attempt) = execution.attempts.last_mut()
            && matches!(
                attempt.status,
                crate::runtime::workflow::node::status::attempt::Status::Running
                    | crate::runtime::workflow::node::status::attempt::Status::Waiting
            )
        {
            attempt.status = crate::runtime::workflow::node::status::attempt::Status::Cancelled;
        }
        node.status = crate::runtime::workflow::node::status::Status::Cancelled;
        self.forget_wait_locations(node_id, exec_id);
        Ok(())
    }

    fn forget_wait_locations(&mut self, node_id: &str, exec_id: i64) {
        self.waits.retain(|wait| {
            !wait
                .nodes
                .first()
                .is_some_and(|owner| owner.node_id == node_id && owner.exec_id == exec_id)
        });
    }

    /// Completes the current barrier and advances the graph step. A waiting,
    /// running, or pending execution keeps the current step unchanged.
    #[doc(hidden)]
    pub(crate) fn advance_step(&mut self) -> bool {
        let blocked = self.nodes.values().any(|node| {
            node.executions.values().any(|execution| {
                execution.idx == self.step
                    && matches!(
                        execution.status,
                        crate::runtime::workflow::node::status::execution::Status::Pending
                            | crate::runtime::workflow::node::status::execution::Status::Running
                            | crate::runtime::workflow::node::status::execution::Status::Waiting
                    )
            })
        });
        if blocked {
            return false;
        }
        self.step = self.step.saturating_add(1);
        true
    }
}
