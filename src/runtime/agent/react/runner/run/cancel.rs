//! ReAct cancellation closeout.
//!
//! Cancellation produces the final observable event and settles the current
//! model step without replaying completed work.

use super::*;

pub(crate) fn cancelled_event<M: Chat>(state: &mut ReActState<M>) -> Event {
    crate::runtime::agent::model_steps::stopped(
        &mut state.steps,
        &Error::new("CANCELLED", "Agent cancelled"),
    );
    if state.model_pending
        && state.model_settled
        && let Some(message) = completion::partial(state.completion.as_ref(), &state.steps)
    {
        state.partial = message;
    }
    state.waits.clear();
    crate::runtime::agent::step::cancel_pending(&mut state.steps);
    if !state.model_pending {
        // The prior Complete was already settled. Cancellation while executing
        // a Tool/eval/hook must not bill that completed model call a second time.
        let mut message = state.partial.clone();
        message.usage = None;
        return Event::Complete {
            message,
            usage: None,
            finish_reason: Some("cancelled".into()),
        };
    }
    let output = chat::estimate_output_tokens(&state.partial);
    let mut usage = state.partial.usage.clone().unwrap_or_default();
    usage.input.get_or_insert(state.input_tokens);
    usage.output.get_or_insert(output);
    usage.total.get_or_insert(
        usage
            .input
            .unwrap_or(0)
            .saturating_add(usage.output.unwrap_or(0)),
    );
    let mut message = state.partial.clone();
    message.usage = Some(usage.clone());
    if state.replayed_completion && state.model_settled {
        state.run.refine_saved(state.partial.usage.as_ref(), &usage);
    } else if state.model_settled {
        state.run.refine_last(Some(usage.clone()));
    } else {
        state.run.settle(Some(usage.clone()));
        crate::runtime::agent::model_steps::unfinished(&mut state.steps, &message, &usage);
    }
    if state.model_settled {
        crate::runtime::agent::model_steps::refine(&mut state.steps, &usage);
        if let Some(completion) = &mut state.completion {
            completion.message.usage = Some(usage.clone());
        }
    }
    state.model_pending = false;
    Event::Complete {
        message,
        usage: Some(usage),
        finish_reason: Some("cancelled".into()),
    }
}
