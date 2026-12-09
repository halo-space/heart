use super::*;

impl State {
    pub(crate) fn new(session_id: i64, chat_id: i64, definition: &Definition) -> Self {
        let nodes = definition
            .nodes
            .keys()
            .map(|node_id| {
                (
                    node_id.clone(),
                    crate::runtime::workflow::node::State::new(
                        crate::runtime::workflow::node::status::Status::Idle,
                    ),
                )
            })
            .collect();

        Self {
            session_id,
            chat_id,
            r#type: "workflow".into(),
            definition_id: definition.definition_id.clone(),
            version: definition.version.clone(),
            step: 0,
            status: Status::Running,
            stream: true,
            usage: None,
            initial: None,
            waits: Vec::new(),
            nodes,
        }
    }

    /// Child graphs share the outer run identity. Check this before any
    /// restored execution is mutated or any component is invoked.
    pub(crate) fn check_identity(&self, session_id: i64, chat_id: i64) -> Result<(), Error> {
        if self.session_id != session_id || self.chat_id != chat_id || self.r#type != "workflow" {
            return Err(Error::new(
                "CONFLICT",
                "checkpoint identity does not match this Workflow run",
            ));
        }
        for node in self.nodes.values() {
            for execution in node.executions.values() {
                for attempt in &execution.attempts {
                    if let Some(child) = &attempt.graph {
                        child.check_identity(session_id, chat_id)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Embedded Agent scenes share the Workflow's top-level run identity.
    /// Normalize that existing identity before publishing or checkpointing
    /// progress, including scenes nested in child Graph attempts.
    pub(crate) fn bind_agent_identity(
        &mut self,
        session_id: i64,
        chat_id: i64,
    ) -> Result<(), Error> {
        for node in self.nodes.values_mut() {
            for execution in node.executions.values_mut() {
                for attempt in &mut execution.attempts {
                    if let Some(scene) = attempt.agent.as_mut()
                        && let Some(scene) = scene.as_object_mut()
                    {
                        if scene
                            .get("session_id")
                            .and_then(Value::as_i64)
                            .is_some_and(|saved| saved != session_id)
                            || scene
                                .get("chat_id")
                                .and_then(Value::as_i64)
                                .is_some_and(|saved| saved != chat_id)
                        {
                            return Err(Error::new(
                                "CONFLICT",
                                "embedded Agent Checkpoint has a different session/chat identity",
                            ));
                        }
                        scene.insert("session_id".into(), session_id.into());
                        scene.insert("chat_id".into(), chat_id.into());
                    }
                    if let Some(child) = attempt.graph.as_deref_mut() {
                        child.bind_agent_identity(session_id, chat_id)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Marks unfinished Attempts from a persisted snapshot as waiting.
    /// A queued execution stays Pending until actual admission; normalization
    /// does not claim it ran or consume a retry.
    /// The logical execution remains active so Runtime can reuse its exec_id;
    /// only a later call may continue the same execution. Explicit external
    /// waits are intentionally left untouched.
    pub(crate) fn mark_waiting(&mut self) -> bool {
        let mut changed = false;
        for node in self.nodes.values_mut() {
            for execution in node.executions.values_mut() {
                if !matches!(
                    execution.status,
                    crate::runtime::workflow::node::status::execution::Status::Pending
                        | crate::runtime::workflow::node::status::execution::Status::Running
                ) {
                    continue;
                }
                if let Some(attempt) = execution.attempts.last_mut()
                    && attempt.status
                        == crate::runtime::workflow::node::status::attempt::Status::Running
                {
                    attempt.status =
                        crate::runtime::workflow::node::status::attempt::Status::Waiting;
                    changed = true;
                }
                if let Some(attempt) = execution.attempts.last_mut()
                    && let Some(child) = attempt.graph.as_mut()
                {
                    changed |= child.mark_waiting();
                }
            }
        }
        changed
    }

    /// Locate saved feedback only through active Workflow executions and
    /// their actual embedded Agent/Graph scenes.
    pub(crate) fn waiting_paths(&self) -> Result<Vec<Vec<ReplyExecution>>, Error> {
        let mut paths = Vec::new();
        for (node_id, node) in &self.nodes {
            for execution in node.executions.values().filter(|execution| {
                execution.idx == self.step
                    && matches!(
                        execution.status,
                        crate::runtime::workflow::node::status::execution::Status::Running
                            | crate::runtime::workflow::node::status::execution::Status::Waiting
                    )
            }) {
                let Some(attempt) = execution.attempts.last() else {
                    continue;
                };
                if !matches!(
                    attempt.status,
                    crate::runtime::workflow::node::status::attempt::Status::Running
                        | crate::runtime::workflow::node::status::attempt::Status::Waiting
                ) {
                    continue;
                }
                let current = ReplyExecution {
                    node_id: node_id.clone(),
                    exec_id: execution.exec_id,
                    idx: attempt.idx,
                };
                if let Some(scene) = &attempt.agent
                    && crate::runtime::wait::question(scene)?
                {
                    paths.push(vec![current.clone()]);
                }
                if let Some(child) = &attempt.graph {
                    for mut path in child.waiting_paths()? {
                        path.insert(0, current.clone());
                        paths.push(path);
                    }
                }
            }
        }
        Ok(paths)
    }

    /// Rebuilds the graph-level usage from committed node Attempt details.
    /// This is deliberately idempotent and safe to call after restore.
    #[doc(hidden)]
    #[doc(hidden)]
    pub(crate) fn recompute_usage(&mut self) {
        let mut usage = None;
        for state in self.nodes.values_mut() {
            for execution in state.executions.values_mut() {
                let mut execution_usage = None;
                // Inherited child successes can appear in multiple outer
                // Attempt scenes. They are one settled call, not new usage.
                let mut child_calls = BTreeSet::new();
                for attempt in &mut execution.attempts {
                    // A Graph Node's Attempt is a query projection of the
                    // child's calls, not an extra model call of its own.
                    if let Some(child) = &mut attempt.graph {
                        child.recompute_usage();
                        attempt.usage = child.unseen_call_usage(&mut child_calls);
                    }
                    execution_usage = crate::components::model::token::merge(
                        execution_usage,
                        attempt.usage.clone(),
                    );
                }
                execution.usage = execution_usage;
                usage = crate::components::model::token::merge(usage, execution.usage.clone());
            }
        }
        self.usage = usage;
    }

    fn unseen_call_usage(&self, seen: &mut BTreeSet<(i64, u32)>) -> Option<Usage> {
        let mut usage = None;
        for node in self.nodes.values() {
            for execution in node.executions.values() {
                for attempt in &execution.attempts {
                    let settled = if let Some(child) = &attempt.graph {
                        child.unseen_call_usage(seen)
                    } else if seen.insert((execution.exec_id, attempt.idx)) {
                        attempt.usage.clone()
                    } else {
                        None
                    };
                    usage = crate::components::model::token::merge(usage, settled);
                }
            }
        }
        usage
    }
}
