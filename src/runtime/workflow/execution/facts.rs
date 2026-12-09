//! Recovery facts shared by the Workflow execution loop.
//!
//! These helpers only inspect or combine already committed execution facts.
//! They do not advance the graph and do not create a second state owner.

use super::{Error, Messages, Value, graph, node};
use std::collections::BTreeMap;

/// Locate the current input message without guessing from message order.
///
/// Runtime adds `session_id` and `chat_id` to the explicitly selected input
/// message before execution. Direct internal callers may provide one message
/// or one unambiguous User message. Multiple possible current messages must
/// be mapped by the Workflow node instead of silently choosing the last one.
pub(crate) fn current_message_index(messages: &Messages) -> Result<Option<usize>, Error> {
    if messages.is_empty() {
        return Ok(None);
    }

    let identified = messages
        .as_slice()
        .iter()
        .enumerate()
        .filter(|(_, message)| {
            message.metadata.contains_key("session_id") && message.metadata.contains_key("chat_id")
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if identified.len() == 1 {
        return Ok(identified.into_iter().next());
    }
    if identified.len() > 1 {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "Messages contain multiple identified current inputs",
        ));
    }
    if messages.as_slice().len() == 1 {
        return Ok(Some(0));
    }

    let users = messages
        .as_slice()
        .iter()
        .enumerate()
        .filter(|(_, message)| message.role == crate::components::message::Role::User)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    match users.as_slice() {
        [index] => Ok(Some(*index)),
        // Structured Workflow nodes may intentionally carry only function,
        // tool, or assistant messages. They do not provide an Agent input
        // message, so the Agent projection remains the empty Input instead
        // of selecting one of those messages by position.
        [] => Ok(None),
        _ => Err(Error::new(
            "INVALID_ARGUMENTS",
            "Messages contain multiple User messages; map the current input explicitly",
        )),
    }
}

pub(crate) fn current_message(messages: &Messages) -> Result<Option<&crate::Message>, Error> {
    current_message_index(messages).map(|index| index.map(|index| &messages.as_slice()[index]))
}

pub(super) fn attempt_waiting(attempt: &node::Attempt) -> bool {
    attempt
        .steps
        .iter()
        .any(|step| step.stage.is_some() && step.status == node::status::step::Status::Waiting)
        || attempt
            .agent
            .as_ref()
            .and_then(|scene| scene["waits"].as_array())
            .is_some_and(|waits| !waits.is_empty())
        || attempt.graph.as_ref().is_some_and(|state| {
            !state.waits.is_empty()
                || !state.pauses().is_empty()
                || state
                    .nodes
                    .values()
                    .flat_map(|node| node.executions.values())
                    .any(|execution| execution.attempts.last().is_some_and(attempt_waiting))
        })
}

pub(super) fn attempt_feedback(attempt: &node::Attempt) -> BTreeMap<String, usize> {
    let mut progress = attempt
        .agent
        .as_ref()
        .map(crate::runtime::wait::input_progress)
        .unwrap_or_default();
    if let Some(graph) = &attempt.graph {
        for execution in graph
            .nodes
            .values()
            .flat_map(|node| node.executions.values())
        {
            if execution.idx == graph.step
                && let Some(attempt) = execution.attempts.last()
            {
                progress.extend(attempt_feedback(attempt));
            }
        }
    }
    progress
}

pub(super) fn commit_feedback(
    attempt: &node::Attempt,
    run: &crate::runtime::reply::Handle,
) -> Result<(), Error> {
    if let Some(scene) = &attempt.agent {
        run.commit_scene_feedback(scene)?;
    }
    if let Some(graph) = &attempt.graph {
        for execution in graph
            .nodes
            .values()
            .flat_map(|node| node.executions.values())
        {
            if execution.idx == graph.step
                && let Some(attempt) = execution.attempts.last()
            {
                commit_feedback(attempt, run)?;
            }
        }
    }
    Ok(())
}

pub(super) fn prepend_agent_observations(attempt: &mut node::Attempt, base: &node::Attempt) {
    let mut messages = base.messages.clone();
    messages.0.append(&mut attempt.messages.0);
    attempt.messages = messages;
    let mut steps = base.steps.clone();
    for (index, step) in attempt.steps.iter_mut().enumerate() {
        step.id = format!("complete_{}", base.steps.len() + index + 1);
    }
    steps.append(&mut attempt.steps);
    attempt.steps = steps;
}

pub(super) fn agent_scene_for_reply_path<'a>(
    state: &'a graph::State,
    path: &[graph::ReplyExecution],
) -> Result<&'a Value, Error> {
    let Some((first, rest)) = path.split_first() else {
        return Err(Error::new("INVALID_STATE", "saved reply path is empty"));
    };
    let execution = state
        .nodes
        .get(&first.node_id)
        .and_then(|node| node.executions.get(&first.exec_id))
        .filter(|execution| execution.idx == state.step)
        .ok_or_else(|| Error::new("INVALID_STATE", "saved reply execution is stale"))?;
    let attempt = execution
        .attempts
        .last()
        .filter(|attempt| attempt.idx == first.idx)
        .ok_or_else(|| Error::new("INVALID_STATE", "saved reply Attempt is stale"))?;
    if rest.is_empty() {
        return attempt
            .agent
            .as_ref()
            .ok_or_else(|| Error::new("INVALID_STATE", "saved reply has no Agent scene"));
    }
    agent_scene_for_reply_path(
        attempt
            .graph
            .as_deref()
            .ok_or_else(|| Error::new("INVALID_STATE", "saved reply Graph scene is missing"))?,
        rest,
    )
}

pub(crate) fn attempt_question(attempt: &node::Attempt) -> Result<bool, Error> {
    if let Some(scene) = &attempt.agent
        && scene["waits"]
            .as_array()
            .is_some_and(|waits| !waits.is_empty())
        && crate::runtime::wait::question(scene)?
    {
        return Ok(true);
    }
    if let Some(state) = &attempt.graph {
        for execution in state
            .nodes
            .values()
            .flat_map(|node| node.executions.values())
        {
            if matches!(
                execution.status,
                node::status::execution::Status::Running | node::status::execution::Status::Waiting
            ) && let Some(attempt) = execution.attempts.last()
                && attempt_question(attempt)?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
