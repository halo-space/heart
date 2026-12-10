//! Ordered locators for waits owned by Workflow executions or Agent Steps.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{
    Error, Message,
    runtime::{
        reply::Key,
        workflow::{graph::State, node},
    },
};

/// Existing containing execution coordinates, outermost first.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Node {
    pub node_id: String,
    pub exec_id: i64,
    /// Current Attempt index, not the Workflow scheduling step.
    pub idx: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Target {
    Step { step: String },
    Signal { wait_id: String },
}

/// The question or response remains on the execution that owns it.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Wait {
    pub nodes: Vec<Node>,
    #[serde(flatten)]
    pub target: Target,
}

pub(super) struct Signal {
    pub id: String,
    pub response: Option<Box<Message>>,
}

fn invalid(message: &str) -> Error {
    Error::new("INVALID_STATE", message)
}

fn active(scene: &State) -> impl Iterator<Item = (Node, &node::Execution, &node::Attempt)> {
    scene.nodes.iter().flat_map(move |(node_id, state)| {
        state.executions.values().filter_map(move |execution| {
            let attempt = execution.attempts.last()?;
            (execution.idx == scene.step
                && matches!(
                    execution.status,
                    node::status::execution::Status::Running
                        | node::status::execution::Status::Waiting
                )
                && matches!(
                    attempt.status,
                    node::status::attempt::Status::Running | node::status::attempt::Status::Waiting
                ))
            .then(|| {
                (
                    Node {
                        node_id: node_id.clone(),
                        exec_id: execution.exec_id,
                        idx: attempt.idx as usize,
                    },
                    execution,
                    attempt,
                )
            })
        })
    })
}

/// A resolved signal stays associated with its Attempt until the resumed
/// call commits. That locator identifies which response to replay on recovery.
fn direct_id<'a>(
    state: &'a State,
    owner: &Node,
    execution: &'a node::Execution,
) -> Option<&'a str> {
    execution
        .waits
        .iter()
        .find(|(_, wait)| wait.status == node::status::wait::Status::Waiting)
        .map(|(id, _)| id.as_str())
        .or_else(|| {
            state
                .waits
                .iter()
                .find_map(|position| match &position.target {
                    Target::Signal { wait_id }
                        if position.nodes.as_slice() == std::slice::from_ref(owner)
                            && execution.waits.get(wait_id).is_some_and(|wait| {
                                wait.status == node::status::wait::Status::Resolved
                            }) =>
                    {
                        Some(wait_id.as_str())
                    }
                    _ => None,
                })
        })
}

pub(super) fn signal(state: &State, node_id: &str, exec_id: i64) -> Option<Signal> {
    let (owner, execution, _) =
        active(state).find(|(owner, _, _)| owner.node_id == node_id && owner.exec_id == exec_id)?;
    let id = direct_id(state, &owner, execution)?;
    let response = execution.waits[id]
        .response
        .as_ref()
        .and_then(|messages| messages.as_slice().first())
        .cloned()
        .map(Box::new);
    Some(Signal {
        id: id.into(),
        response,
    })
}

fn local(
    state: &State,
    owner: &Node,
    execution: &node::Execution,
    attempt: &node::Attempt,
) -> Result<Vec<Wait>, Error> {
    if owner.idx + 1 != execution.attempts.len()
        || attempt.agent.is_some() && attempt.graph.is_some()
    {
        return Err(invalid("Workflow wait has an invalid Attempt owner"));
    }
    let mut waits = if let Some(scene) = &attempt.agent {
        crate::runtime::wait::validate(scene)?;
        let waits: Vec<crate::runtime::wait::Wait> = scene
            .get("waits")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|_| invalid("invalid native Agent wait locators"))?
            .unwrap_or_default();
        waits
            .into_iter()
            .map(|wait| Wait {
                nodes: wait
                    .nodes
                    .into_iter()
                    .map(|node| Node {
                        node_id: node.node_id,
                        exec_id: node.exec_id,
                        idx: node.idx,
                    })
                    .collect(),
                target: Target::Step { step: wait.step },
            })
            .collect()
    } else if let Some(child) = &attempt.graph {
        child.waits.clone()
    } else if let Some(id) = direct_id(state, owner, execution) {
        vec![Wait {
            nodes: Vec::new(),
            target: Target::Signal { wait_id: id.into() },
        }]
    } else {
        Vec::new()
    };
    for wait in &mut waits {
        wait.nodes.insert(0, owner.clone());
    }
    Ok(waits)
}

fn key(state: &State, nodes: &[Node], target: &Target) -> Result<Option<Key>, Error> {
    let (head, rest) = nodes
        .split_first()
        .ok_or_else(|| invalid("Workflow wait has no owner"))?;
    let (_, execution, attempt) = active(state)
        .find(|(owner, _, _)| owner == head)
        .ok_or_else(|| invalid("Workflow wait references an inactive Attempt"))?;
    if let Some(child) = &attempt.graph {
        return key(child, rest, target);
    }
    match target {
        Target::Step { step } => {
            let scene = attempt
                .agent
                .as_ref()
                .ok_or_else(|| invalid("Workflow wait has no Agent Step"))?;
            let nodes = rest
                .iter()
                .map(|node| crate::runtime::wait::Node {
                    node_id: node.node_id.clone(),
                    exec_id: node.exec_id,
                    idx: node.idx,
                })
                .collect::<Vec<_>>();
            let step = crate::runtime::wait::scene_step(scene, &nodes, step)?;
            Ok(Some(Key::Agent(crate::runtime::wait::id(
                step,
                state.chat_id,
            )?)))
        }
        Target::Signal { wait_id } if rest.is_empty() && attempt.agent.is_none() => {
            let record = execution
                .waits
                .get(wait_id)
                .ok_or_else(|| invalid("Workflow wait has no Node signal"))?;
            match record.status {
                node::status::wait::Status::Waiting => {
                    Ok(Some(Key::Node(head.exec_id, wait_id.clone())))
                }
                node::status::wait::Status::Resolved
                    if record
                        .response
                        .as_ref()
                        .is_some_and(|messages| messages.as_slice().len() == 1) =>
                {
                    Ok(None)
                }
                _ => Err(invalid("Workflow signal has an invalid response")),
            }
        }
        Target::Signal { .. } => Err(invalid("Workflow signal has an invalid owner")),
    }
}

pub(crate) fn keys(state: &State) -> Result<Vec<Key>, Error> {
    let mut expected = BTreeSet::new();
    for (owner, execution, attempt) in active(state) {
        if let Some(child) = &attempt.graph {
            validate(child)?;
        }
        let local = local(state, &owner, execution, attempt)?;
        let actual = state
            .waits
            .iter()
            .filter(|wait| wait.nodes.first() == Some(&owner));
        if !actual.eq(local.iter()) {
            return Err(invalid(
                "Workflow waiting order disagrees with its active Attempts",
            ));
        }
        expected.extend(local);
    }
    if state.waits.len() != expected.len() {
        return Err(invalid("Workflow wait locators are missing or duplicated"));
    }
    let mut seen = BTreeSet::new();
    let mut keys = Vec::new();
    for wait in &state.waits {
        if let Some(key) = key(state, &wait.nodes, &wait.target)? {
            if !seen.insert(key.clone()) {
                return Err(invalid("duplicate Workflow waiting identity"));
            }
            keys.push(key);
        }
    }
    Ok(keys)
}

/// A nested owner's progress may reach the parent after a sibling registered
/// its wait. Persist the same relative order used by live reply routing.
pub(super) fn order(state: &mut State, queue: &[Key]) -> Result<(), Error> {
    if state.waits.len() < 2 {
        return Ok(());
    }
    let mut positions = Vec::new();
    let mut pending = Vec::new();
    for (index, wait) in state.waits.iter().enumerate() {
        if let Some(key) = key(state, &wait.nodes, &wait.target)?
            && let Some(rank) = queue.iter().position(|queued| queued == &key)
        {
            positions.push(index);
            pending.push((rank, wait.clone()));
        }
    }
    pending.sort_by_key(|(rank, _)| *rank);
    for (index, (_, wait)) in positions.into_iter().zip(pending) {
        state.waits[index] = wait;
    }
    Ok(())
}

pub(crate) fn validate(state: &State) -> Result<(), Error> {
    keys(state).map(|_| ())
}

/// Keep the order of surviving entries and append only this owner's new waits.
pub(crate) fn update(state: &mut State, node_id: &str, exec_id: i64) -> Result<(), Error> {
    let mut expected = BTreeSet::new();
    let mut added = Vec::new();
    for (owner, execution, attempt) in active(state) {
        let local = local(state, &owner, execution, attempt)?;
        if owner.node_id == node_id && owner.exec_id == exec_id {
            added.clone_from(&local);
        }
        expected.extend(local);
    }
    state.waits.retain(|wait| expected.contains(wait));
    for wait in added {
        if !state.waits.contains(&wait) {
            state.waits.push(wait);
        }
    }
    Ok(())
}
