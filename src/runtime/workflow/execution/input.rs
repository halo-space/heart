//! Workflow input binding and route projection.
//!
//! These helpers read the current graph State and construct the complete
//! Message passed to one node. They do not execute nodes or persist a second
//! state representation.

use super::*;
use crate::runtime::workflow::node::ExecutionRef;

impl Engine {
    pub(super) fn graph_input_for(
        &self,
        node_id: &str,
        from: &[ExecutionRef],
    ) -> Result<Value, Error> {
        let value = self.input_for(node_id, from)?;
        let message: crate::Message = serde_json::from_value(value)
            .map_err(|error| Error::new("INVALID_ARGUMENTS", error.to_string()))?;
        serde_json::to_value(Messages::new([message]))
            .map_err(|error| Error::new("SERIALIZATION", error.to_string()))
    }

    pub(super) fn reached_end(&self) -> bool {
        self.state.nodes.values().any(|state| {
            state.executions.values().any(|execution| {
                execution.status == node::status::execution::Status::Succeeded
                    && execution.to.iter().any(|target| target == graph::END)
            })
        })
    }

    pub(super) fn end_messages(&self) -> Messages {
        let mut messages = Messages::default();
        for node_id in self.definition().nodes.keys() {
            if let Some(state) = self.state.nodes.get(node_id) {
                for execution in state.executions.values() {
                    if execution.status == node::status::execution::Status::Succeeded
                        && execution.to.iter().any(|target| target == graph::END)
                    {
                        messages.0.extend(execution.messages.0.clone());
                    }
                }
            }
        }
        messages
    }

    pub(super) async fn outgoing(
        &self,
        node_id: &str,
        messages: &Messages,
    ) -> Result<Vec<String>, Error> {
        let mut targets = outgoing(self.definition(), node_id);
        let allowed: BTreeSet<String> = self
            .definition()
            .graph
            .conditional_edges
            .iter()
            .filter(|relation| relation.from == node_id)
            .flat_map(|relation| relation.to.iter().cloned())
            .collect();
        if !allowed.is_empty() {
            let selected = self.workflow.route(node_id, messages).await?;
            if selected.is_empty() {
                return Err(Error::new(
                    "INVALID_ROUTE",
                    "conditional route selected no target",
                ));
            }
            if selected.iter().any(|target| !allowed.contains(target)) {
                return Err(Error::new(
                    "INVALID_ROUTE",
                    "conditional route selected an undeclared target",
                ));
            }
            targets.retain(|target| !allowed.contains(target));
            targets.extend(selected);
        }
        let loop_enabled = self.workflow.loop_enabled(node_id, messages).await;
        if loop_enabled {
            targets.extend(
                self.definition()
                    .graph
                    .loop_definitions
                    .iter()
                    .filter(|relation| relation.from == node_id)
                    .map(|relation| relation.to.clone()),
            );
        }
        targets.sort();
        targets.dedup();
        Ok(targets)
    }

    pub(super) fn first_failure(&self) -> Option<Error> {
        self.state
            .nodes
            .values()
            .flat_map(|state| state.executions.values())
            .find_map(|execution| execution.error.clone())
    }

    pub(super) fn cancel_active(&mut self) {
        let active: Vec<(String, i64)> = self
            .state
            .nodes
            .iter()
            .flat_map(|(node_id, state)| {
                state
                    .executions
                    .values()
                    .filter(|execution| {
                        matches!(
                            execution.status,
                            node::status::execution::Status::Pending
                                | node::status::execution::Status::Running
                                | node::status::execution::Status::Waiting
                        )
                    })
                    .map(|execution| (node_id.clone(), execution.exec_id))
            })
            .collect();
        for (node_id, exec_id) in active {
            let _ = self.state.cancel_execution(&node_id, exec_id);
        }
    }

    pub(super) fn source_executions(&self, node_id: &str) -> Result<Vec<ExecutionRef>, Error> {
        self.state
            .activation_sources(self.definition(), node_id)
            .ok_or_else(|| Error::new("INVALID_STATE", "node has no committed activation"))
    }

    pub(super) fn input_for(&self, node_id: &str, from: &[ExecutionRef]) -> Result<Value, Error> {
        if self.is_failure_activation(node_id, from) {
            return serde_json::to_value(crate::Message::function(serde_json::json!({})))
                .map_err(|error| Error::new("SERIALIZATION", error.to_string()));
        }
        if self.definition().nodes[node_id].agent {
            return serde_json::to_value(self.agent_input_for(node_id, from)?)
                .map_err(|error| Error::new("SERIALIZATION", error.to_string()));
        }
        let message = if !self.definition().nodes[node_id].attrs.input.is_empty() {
            crate::Message::function(Value::Object(self.bound_values(node_id, from)?))
        } else if from.is_empty() {
            self.state
                .initial
                .as_ref()
                .and_then(|messages| messages.as_slice().last().cloned())
                .ok_or_else(|| {
                    Error::new("INVALID_STATE", "workflow initial Messages are missing")
                })?
        } else {
            let mut messages = Messages::default();
            for source in from {
                let execution = self.state.nodes[&source.node_id]
                    .executions
                    .get(&source.exec_id)
                    .ok_or_else(|| Error::new("NOT_FOUND", "source execution missing"))?;
                messages.0.extend(execution.messages.0.clone());
            }
            messages.as_slice().last().cloned().ok_or_else(|| {
                Error::new("INVALID_STATE", "workflow source Messages are missing")
            })?
        };
        serde_json::to_value(message)
            .map_err(|error| Error::new("SERIALIZATION", error.to_string()))
    }

    pub(super) fn agent_input_for(
        &self,
        node_id: &str,
        from: &[ExecutionRef],
    ) -> Result<Input, Error> {
        let attrs = &self.definition().nodes[node_id].attrs.input;
        if !attrs.is_empty() {
            let values = self.bound_values(node_id, from)?;
            return serde_json::from_value(Value::Object(values))
                .map_err(|error| Error::new("INVALID_ARGUMENTS", error.to_string()));
        }
        let messages = if from.is_empty() {
            self.state.initial.clone().unwrap_or_default()
        } else {
            let mut messages = Messages::default();
            for source in from {
                if let Some(execution) = self.state.nodes[&source.node_id]
                    .executions
                    .get(&source.exec_id)
                {
                    messages.0.extend(execution.messages.0.clone());
                }
            }
            messages
        };
        Ok(current_message(&messages)?
            .map(crate::components::payload::from_message)
            .unwrap_or_default())
    }

    // Only field adaptation is shared with Agent execution. Graph activation,
    // execution selection, state types and Pregel behavior remain separate.
    pub(super) fn bound_values(
        &self,
        node_id: &str,
        from: &[ExecutionRef],
    ) -> Result<serde_json::Map<String, Value>, Error> {
        let bindings =
            self.definition().nodes[node_id]
                .attrs
                .input
                .iter()
                .map(|(field, binding)| {
                    (
                        field.as_str(),
                        binding.from.node_id.as_str(),
                        binding.from.field.as_str(),
                    )
                });
        crate::components::node::binding::fields(bindings, |source_id| {
            if source_id == graph::START {
                return self.state.initial.as_ref().ok_or_else(|| {
                    Error::new("INVALID_STATE", "workflow initial Messages are missing")
                });
            }
            let source = from
                .iter()
                .find(|source| source.node_id == source_id)
                .ok_or_else(|| {
                    Error::new("INVALID_ARGUMENTS", format!("missing source {source_id}"))
                })?;
            let execution = self
                .state
                .nodes
                .get(source_id)
                .and_then(|state| state.executions.get(&source.exec_id))
                .ok_or_else(|| Error::new("NOT_FOUND", "source execution missing"))?;
            if execution.status != node::status::execution::Status::Succeeded {
                return Err(Error::new(
                    "INVALID_STATE",
                    "input source execution has not succeeded",
                ));
            }
            Ok(&execution.messages)
        })
    }

    pub(super) fn is_failure_activation(&self, node_id: &str, from: &[ExecutionRef]) -> bool {
        self.definition()
            .graph
            .failure_relations
            .iter()
            .any(|relation| {
                relation.to.iter().any(|target| target == node_id)
                    && relation.from.len() == from.len()
                    && relation
                        .from
                        .iter()
                        .all(|source| from.iter().any(|item| &item.node_id == source))
                    && from.iter().any(|source| {
                        self.state
                            .nodes
                            .get(&source.node_id)
                            .and_then(|state| state.executions.get(&source.exec_id))
                            .is_some_and(|execution| {
                                execution.status == node::status::execution::Status::Failed
                                    && (relation.codes.is_empty()
                                        || execution.error.as_ref().is_some_and(|error| {
                                            relation
                                                .codes
                                                .iter()
                                                .any(|code| code == error.code.as_str())
                                        }))
                            })
                    })
                    && (relation.on == "node_failed" || relation.on == "join_failed")
            })
    }

    pub(super) fn output_messages(&self, node_id: &str, value: Value) -> Result<Messages, Error> {
        if self.definition().nodes[node_id].agent
            || self.definition().nodes[node_id].workflow.is_some()
            || value.is_array()
        {
            return serde_json::from_value(value)
                .map_err(|error| Error::new("INVALID_OUTPUT", error.to_string()));
        }
        let message: crate::Message = serde_json::from_value(value)
            .map_err(|error| Error::new("INVALID_OUTPUT", error.to_string()))?;
        Ok(Messages::new([message]))
    }
}
