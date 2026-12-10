use super::*;

impl State {
    pub fn node(&self, node_id: &str) -> Result<&crate::runtime::workflow::node::State, Error> {
        self.nodes
            .get(node_id)
            .ok_or_else(|| Error::new("NOT_FOUND", "workflow node state was not found"))
    }

    #[doc(hidden)]
    pub(crate) fn node_mut(
        &mut self,
        node_id: &str,
    ) -> Result<&mut crate::runtime::workflow::node::State, Error> {
        self.nodes
            .get_mut(node_id)
            .ok_or_else(|| Error::new("NOT_FOUND", "workflow node state was not found"))
    }

    pub(crate) fn pauses(&self) -> Vec<Pause> {
        self.nodes
            .iter()
            .flat_map(|(node_id, node)| {
                node.executions
                    .values()
                    .filter(move |execution| {
                        execution.idx == self.step
                            && execution.status
                                == crate::runtime::workflow::node::status::execution::Status::Waiting
                    })
                    .flat_map(move |execution| {
                        execution
                            .waits
                            .iter()
                            .filter(|(_, record)| {
                                record.status == crate::runtime::workflow::node::status::wait::Status::Waiting
                            })
                            .map(move |(wait_id, _)| Pause {
                                node_id: node_id.clone(),
                                exec_id: execution.exec_id,
                                wait_id: wait_id.clone(),
                            })
                    })
            })
            .collect()
    }

    #[doc(hidden)]
    pub fn pause(&self, node_id: &str) -> Result<Option<Pause>, Error> {
        let mut matches = self
            .nodes
            .get(node_id)
            .into_iter()
            .flat_map(|node| node.executions.values())
            .filter(|execution| {
                execution.idx == self.step
                    && execution.status
                        == crate::runtime::workflow::node::status::execution::Status::Waiting
            })
            .flat_map(|execution| {
                execution
                    .waits
                    .iter()
                    .filter(|(_, record)| {
                        record.status
                            == crate::runtime::workflow::node::status::wait::Status::Waiting
                    })
                    .map(move |(wait_id, _)| Pause {
                        node_id: node_id.into(),
                        exec_id: execution.exec_id,
                        wait_id: wait_id.clone(),
                    })
            });
        let first = matches.next();
        if matches.next().is_some() {
            return Err(Error::new(
                "INVALID_STATE",
                "workflow node has ambiguous active pauses",
            ));
        }
        Ok(first)
    }

    pub(super) fn common_terminal_step(&self, sources: &[String]) -> Option<u64> {
        let mut common: Option<BTreeSet<u64>> = None;
        for source in sources {
            let steps = self
                .nodes
                .get(source)?
                .executions
                .values()
                .filter(|execution| {
                    execution.idx < self.step
                        && matches!(
                            execution.status,
                            crate::runtime::workflow::node::status::execution::Status::Succeeded
                                | crate::runtime::workflow::node::status::execution::Status::Failed
                                | crate::runtime::workflow::node::status::execution::Status::Cancelled
                        )
                })
                .map(|execution| execution.idx)
                .collect::<BTreeSet<_>>();
            common = Some(match common {
                Some(current) => current.intersection(&steps).copied().collect(),
                None => steps,
            });
        }
        common.and_then(|steps| steps.into_iter().max())
    }

    /// Applies the external response to the single active wait for a node.
    /// The response is kept in execution facts so a restored runtime can
    /// resume without a second mailbox or scheduler record.
    #[doc(hidden)]
    #[doc(hidden)]
    pub(crate) fn resolve(&mut self, node_id: &str, response: Messages) -> Result<(), Error> {
        let wait = match self.pause(node_id)? {
            Some(wait) => wait,
            None => {
                let already_resolved = self.nodes.get(node_id).and_then(|node| {
                    node.executions.values().find_map(|execution| {
                        execution.waits.values().find_map(|wait| {
                            (wait.status
                                == crate::runtime::workflow::node::status::wait::Status::Resolved)
                                .then(|| wait.response.clone())
                        })
                    })
                });
                return match already_resolved {
                    Some(Some(previous)) if previous == response => Ok(()),
                    Some(Some(_)) => Err(Error::new(
                        "CONFLICT",
                        "wait was already resolved differently",
                    )),
                    _ => Err(Error::new("NOT_FOUND", "workflow node has no active wait")),
                };
            }
        };
        // Stage only this execution; child and parent validation must both
        // succeed before any live waiting state is changed.
        let mut execution = self
            .node(node_id)?
            .executions
            .get(&wait.exec_id)
            .ok_or_else(|| Error::new("NOT_FOUND", "execution not found"))?
            .clone();
        // Only the current Attempt owns the active wait. Historical Attempts
        // remain immutable execution facts and must never be resumed or have
        // their nested graph state changed.
        if let Some(attempt) = execution.attempts.last_mut()
            && let Some(child) = attempt.graph.as_mut()
        {
            let child_waits = child.pauses();
            let child_node_id = if let Some(wait) = child_waits.first() {
                wait.node_id.clone()
            } else if child_waits.is_empty() {
                String::new()
            } else {
                unreachable!("child_waits.first handles the FIFO head")
            };
            if !child_node_id.is_empty() {
                child.resolve(&child_node_id, response.clone())?;
            }
        }
        let record = execution
            .waits
            .get_mut(&wait.wait_id)
            .ok_or_else(|| Error::new("INVALID_STATE", "active wait is missing from execution"))?;
        if record.status == crate::runtime::workflow::node::status::wait::Status::Resolved {
            if record.response.as_ref() == Some(&response) {
                return Ok(());
            }
            return Err(Error::new(
                "CONFLICT",
                "wait was already resolved differently",
            ));
        }
        if record.status != crate::runtime::workflow::node::status::wait::Status::Waiting
            || execution.status
                != crate::runtime::workflow::node::status::execution::Status::Waiting
        {
            return Err(Error::new("INVALID_STATE", "execution is not waiting"));
        }
        record.status = crate::runtime::workflow::node::status::wait::Status::Resolved;
        record.resolved_time = Some(0);
        record.response = Some(response);
        execution.status = crate::runtime::workflow::node::status::execution::Status::Running;
        if let Some(attempt) = execution.attempts.last_mut() {
            attempt.status = crate::runtime::workflow::node::status::attempt::Status::Running;
        }
        let node = self.node_mut(node_id)?;
        node.executions.insert(wait.exec_id, execution);
        node.status = crate::runtime::workflow::node::status::Status::Active;
        self.status = Status::Running;
        Ok(())
    }

    /// Returns one resolved wait that must be resumed by the runtime.
    pub(crate) fn resolved_wait(&self) -> Option<(String, i64, String, Messages)> {
        self.nodes.iter().find_map(|(node_id, node)| {
            node.executions.values().find_map(|execution| {
                if execution.status
                    != crate::runtime::workflow::node::status::execution::Status::Running
                {
                    return None;
                }
                execution.waits.iter().find_map(|(wait_id, wait)| {
                    (wait.status == crate::runtime::workflow::node::status::wait::Status::Resolved)
                        .then(|| {
                            (
                                node_id.clone(),
                                execution.exec_id,
                                wait_id.clone(),
                                wait.response.clone().unwrap_or_default(),
                            )
                        })
                })
            })
        })
    }
}
