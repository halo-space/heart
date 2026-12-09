//! ReAct model and tool progress loop.
//!
//! The parent runner owns per-call state and preparation helpers; this module
//! owns event production and terminal progress handling.

use super::*;

mod cancel;
mod machine;

pub(crate) use cancel::cancelled_event;
pub(crate) use machine::next_react_event_inner;

#[doc(hidden)]
pub(crate) async fn next_react_event<M: Chat + 'static>(
    mut state: ReActState<M>,
) -> Option<(Result<Event, Error>, ReActState<M>)> {
    loop {
        let (event, next) = next_react_progress(state).await?;
        state = next;
        if let Some(event) = event {
            return Some((event, state));
        }
    }
}

// Private state handoff: None carries native task progress, never an Event.
#[doc(hidden)]
pub(crate) fn next_react_progress<M: Chat + 'static>(state: ReActState<M>) -> ProgressFuture<M> {
    Box::pin(async move {
        // Keep the complete invocation machine out of each forwarding/task frame.
        // Deeply nested native scenes still use the same executor and state owner.
        let (result, state) = Box::pin(next_react_event_inner(Box::new(state))).await?;
        let mut state = *state;
        let Some(result) = result else {
            return Some((None, state));
        };
        // Persist every completed model/tool transition while the run is
        // still active. Delta fragments remain observation-only, but a full
        // Complete event contains a recoverable Runtime scene if the process
        // disappears before terminal closeout.
        if !state.done
            && matches!(&result, Ok(Event::Complete { .. }))
            && state.checkpoint.is_some()
            && let Err(error) = save_checkpoint(
                &state,
                if execution::waiting_on_feedback(&state) {
                    waiting_snapshot(&state)
                } else {
                    checkpoint_snapshot(&state, &result)
                },
            )
            .await
        {
            state.done = true;
            return Some((Some(Err(error)), state));
        }
        if result.is_err() && state.model_pending && !state.model_settled {
            let usage = lifecycle::model_unfinished(&mut state.steps, &state.partial);
            if let Err(error) = &result {
                crate::runtime::agent::model_steps::stopped(&mut state.steps, error);
            }
            state.run.settle(usage);
            state.model_settled = true;
        }
        let result = if state.done {
            if result
                .as_ref()
                .is_err_and(|error| error.code != crate::ErrorCode::Waiting)
                && !state.waits.is_empty()
            {
                state.waits.clear();
                crate::runtime::agent::step::cancel_pending(&mut state.steps);
                execution::cancel_active(&mut state);
            }
            if let Some(run) = &state.interaction {
                run.close();
            }
            // Serialize the actual terminal scene once for Checkpoint and Chat.state.
            // An I/O failure is not an execution failure and must not produce a
            // second, rewritten runtime scene.
            let snapshot = checkpoint_snapshot(&state, &result);
            let saved = save_checkpoint(&state, snapshot.clone()).await;
            let graph = state
                .graph
                .as_ref()
                .and_then(|graph| serde_json::to_value(&graph.plan).ok());
            // Drop all pending futures even if the caller retains the terminal
            // stream. Local resources are released; external effects are not undone.
            state.active_tools.clear();
            state.tool_progress.clear();
            state.active_tasks.clear();
            state.pending_calls.clear();
            state.pending_plans.clear();
            state.pending_replan = None;
            state.provider = None;
            match saved {
                Err(error) => Err(error),
                Ok(()) => {
                    state
                        .run
                        .close_with_state(result, graph, Some(snapshot))
                        .await
                }
            }
        } else {
            result
        };
        if !state.done
            && !state.is_plan_task
            && matches!(&result, Ok(Event::Complete { .. }))
            && crate::runtime::agent::scope::active()
        {
            crate::runtime::agent::scope::capture(if execution::waiting_on_feedback(&state) {
                waiting_snapshot(&state)
            } else {
                running_snapshot(&state)
            });
        }
        Some((Some(result), state))
    })
}

pub(crate) fn emitted<T>(
    (event, state): (Result<Event, Error>, T),
) -> Option<(Option<Result<Event, Error>>, T)> {
    Some((Some(event), state))
}

pub(crate) fn result_status(
    result: &Result<Event, Error>,
) -> crate::runtime::agent::status::Status {
    match result {
        Ok(Event::Complete {
            finish_reason: Some(reason),
            ..
        }) if reason == "cancelled" => crate::runtime::agent::status::Status::Cancelled,
        Ok(Event::Complete { .. }) => crate::runtime::agent::status::Status::Succeeded,
        Err(error) if error.code == crate::ErrorCode::Cancelled => {
            crate::runtime::agent::status::Status::Cancelled
        }
        Err(error) if error.code == crate::ErrorCode::Waiting => {
            crate::runtime::agent::status::Status::Waiting
        }
        Err(_) => crate::runtime::agent::status::Status::Failed,
        Ok(Event::Delta { .. }) => crate::runtime::agent::status::Status::Running,
    }
}
