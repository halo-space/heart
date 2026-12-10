//! ReAct execution cycle.
//!
//! This module owns the mutable model/tool/planning state machine. The parent
//! `run` module exposes the stream-facing wrapper and terminal status helpers.

use super::*;

/// Serialize the canonical Agent Runtime scene. Checkpoint and Chat.state
/// store independent copies; neither a graph nor configured storage is required.
pub(crate) async fn next<M: Chat + 'static>(
    // A planned parent may poll a delegated ReAct's own planned tasks. Heap
    // ownership avoids moving full run state through each nested poll frame.
    mut state: Box<ReActState<M>>,
) -> Option<(Option<Result<Event, Error>>, Box<ReActState<M>>)> {
    loop {
        if state.done {
            return None;
        }

        if let Some(event) = state.child_events.pop_front() {
            return emitted((event, state));
        }

        if state.cancellation.is_cancelled() && state.active_tasks.is_empty() {
            let events = match poll_fn(|cx| Poll::Ready(cancel_children(&mut state, cx))).await {
                Ok(events) => events,
                Err(error) => {
                    state.done = true;
                    return emitted((Err(error), state));
                }
            };
            state.child_events.extend(events.into_iter().map(Ok));
            if let Some(event) = state.child_events.pop_front() {
                return emitted((event, state));
            }
            state.done = true;
            return emitted((Ok(cancelled_event(&mut state)), state));
        }

        if let Some(error) = state.planning_error.take() {
            state.done = true;
            return emitted((Err(error), state));
        }

        if let Some(message) = state.plan_result.take() {
            return emitted((
                Ok(Event::Complete {
                    message,
                    usage: None,
                    finish_reason: Some("tool".into()),
                }),
                state,
            ));
        }

        // Root feedback waits can release capacity in the normal Tool
        // dispatch window. Planned tasks use their task-level suspension.
        loop {
            let active = state.active_tools.len().saturating_sub(
                state
                    .steps
                    .iter()
                    .filter(|step| {
                        !state.is_plan_task
                            && step.status
                                == crate::runtime::agent::node::status::step::Status::Waiting
                            && step.waits.values().any(|wait| {
                                wait.kind == "input"
                                && wait.status
                                    == crate::runtime::agent::node::status::wait::Status::Waiting
                            })
                            && step.call_id.as_ref().is_some_and(|id| {
                                !state
                                    .pending_calls
                                    .iter()
                                    .any(|(_, call)| &call.call_id == id)
                            })
                    })
                    .count()
                    + if state.is_plan_task {
                        0
                    } else {
                        state.root.feedback_waiters()
                    },
            );
            let next = if active < state.max_concurrency {
                state.pending_calls.pop_front()
            } else if state.team_mode {
                // The shared semaphore bounds executing members. Queue
                // assignments even when a sibling is awaiting its member.
                state
                    .pending_calls
                    .iter()
                    .position(|(_, call)| call.name == "team_assign")
                    .and_then(|position| state.pending_calls.remove(position))
            } else {
                None
            };
            let Some((index, call)) = next else {
                break;
            };
            if call.name == "plan" && !state.is_plan_task {
                if let Err(error) = validate_call(&plan_definition(), &call) {
                    let message = tool_error_message(&call, error);
                    state.tool_results.insert(index, message.clone());
                    return emitted((
                        Ok(Event::Complete {
                            message,
                            usage: None,
                            finish_reason: Some("tool".into()),
                        }),
                        state,
                    ));
                }
                state.pending_plans.push_back((index, call));
                continue;
            }
            let delegation_call = (state.team_mode && call.name == "team_assign")
                || (!state.team_mode && call.name == "agent_spawn")
                || (state.team_mode
                    && call.name == "agent_handoff"
                    && !state.handoff_targets.is_empty());
            if delegation_call && !state.subagents.is_empty() {
                let cached = if state.is_plan_task {
                    crate::runtime::agent::subagent::message(
                        &state.child_nodes,
                        &state.steps,
                        &call,
                    )
                } else {
                    state.root.message(&state.steps, &call)
                };
                if let Some(message) = cached {
                    state.pending_subagents.remove(&call.call_id);
                    state.tool_results.insert(index, message.clone());
                    return emitted((
                        Ok(Event::Complete {
                            message,
                            usage: None,
                            finish_reason: Some("agent".into()),
                        }),
                        state,
                    ));
                }
                let prepared = if state.is_plan_task {
                    crate::runtime::agent::subagent::prepare(
                        &mut state.child_nodes,
                        &mut state.steps,
                        &call,
                        state.id_fn.clone(),
                    )
                } else {
                    state
                        .root
                        .prepare(&mut state.steps, &call, state.id_fn.clone())
                };
                let restore = match prepared {
                    Ok(restore) => restore,
                    Err(error) => {
                        state.done = true;
                        return emitted((Err(error), state));
                    }
                };
                state.child_nodes_dirty |= state.is_plan_task;
                state
                    .pending_subagents
                    .entry(call.call_id.clone())
                    .or_insert_with(|| PendingSubAgent {
                        index,
                        call: call.clone(),
                    });
                // Persist the hand-off before the child starts.  If the
                // process disappears after this point, restoration can
                // resubmit this exact child Call without replaying the parent
                // model.  No new public resume API or child ID is introduced.
                if let Err(error) = save_checkpoint(&state, waiting_snapshot(&state)).await {
                    state.done = true;
                    return emitted((Err(error), state));
                }
                let slots = state.tool_slots.clone();
                let source = if state.is_plan_task {
                    crate::runtime::agent::subagent::source(&state.child_nodes, &state.steps, &call)
                } else {
                    state.root.source(&state.steps, &call)
                };
                let source = match source {
                    Ok(source) => source,
                    Err(error) => {
                        state.done = true;
                        return emitted((Err(error), state));
                    }
                };
                let observer = state.child_relay.observer(
                    state.metadata.get("chat_id").and_then(Value::as_i64),
                    source.clone(),
                );
                let admission =
                    crate::runtime::reply::Slot::waiting(slots, state.task_ready.clone());
                let interaction = state
                    .interaction
                    .as_ref()
                    .map(|run| run.branch(admission.clone()));
                if let (Some(parent), Some(child)) = (&state.interaction, &interaction) {
                    parent.attach(&source, child);
                }
                let observer = observer
                    .with_interaction(interaction)
                    .suppress_terminal(call.name == "agent_handoff");
                let subagents = state.subagents.clone();
                let handoff_targets = state.handoff_targets.clone();
                let parent = state.metadata.clone();
                let cancellation = state.cancellation.clone();
                state.active_tools.push(Box::pin(async move {
                    let result = match select_subagent(&subagents, &handoff_targets, &call, &parent)
                    {
                        Ok((subagent, input)) => {
                            crate::runtime::agent::subagent::run(
                                subagent,
                                input,
                                &call,
                                restore,
                                cancellation,
                                Some(observer),
                                Some(&admission),
                            )
                            .await
                        }
                        Err(error) => Err(error),
                    };
                    admission.release();
                    ToolProgress::SubAgent(index, call, Box::new(result), None)
                }));
                continue;
            }
            match tools::continue_step(&mut state, index, &call) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    state.done = true;
                    return emitted((Err(error), state));
                }
            }
            let execution = ToolExecution {
                interaction: state.interaction.clone(),
                id_fn: state.id_fn.clone(),
                dispatch: state.dispatch.clone(),
                hooks: state.hooks.clone(),
                access: state.access.clone(),
                metadata: state.metadata.clone(),
                cancellation: state.cancellation.clone(),
                trace: state.trace.clone(),
            };
            let saved = crate::runtime::agent::step::current(&mut state.steps, &call.call_id)
                .expect("selected Tool Step")
                .clone();
            let slots = state.tool_slots.clone();
            state.active_tools.push(Box::pin(async move {
                // Human permission waits must not retain Tool execution slots.
                let effective = match prepare_tool(&execution, &call, &saved).await {
                    Ok(effective) => effective,
                    Err(error) => {
                        return ToolProgress::Called(index, call, Box::new(Err(error)), None);
                    }
                };
                if let Some(run) = &execution.interaction
                    && let Err(error) = run.continue_execution(&execution.cancellation).await
                {
                    return ToolProgress::Called(
                        index,
                        call,
                        Box::new(Err(Failure::Middleware(error))),
                        None,
                    );
                }
                let permit = match cancellable(
                    async {
                        slots
                            .clone()
                            .acquire_owned()
                            .await
                            .map_err(|_| Error::new("CANCELLED", "tool capacity closed"))
                    },
                    &execution.cancellation,
                )
                .await
                {
                    Ok(permit) => permit,
                    Err(error) => {
                        return ToolProgress::Called(
                            index,
                            call,
                            Box::new(Err(Failure::Middleware(error))),
                            None,
                        );
                    }
                };
                let permit =
                    crate::runtime::reply::Slot::with_permit(slots, Default::default(), permit);
                let tool_span = execution.trace.child("agent.tool");
                tool_span.property("tool", effective.name.clone());
                tool_span.property_json("tool.call", &effective);
                let tool_execution = execution.clone();
                let result = crate::runtime::reply::feedback::with_slot(
                    permit.clone(),
                    tool_span.in_span("agent.tool.call", async move {
                        execute_prepared_tool(&tool_execution, effective, saved).await
                    }),
                )
                .await
                .map_err(Failure::Tool);
                ToolProgress::Called(index, call, Box::new(result), Some(permit))
            }));
        }

        if !state.active_tools.is_empty() || !state.tool_progress.is_empty() {
            let progress = poll_fn(|context| {
                register_cancellation(
                    &mut state.cancellation_waiter,
                    &state.cancellation,
                    context.waker(),
                );
                if state.cancellation.is_cancelled() {
                    return Poll::Ready(None);
                }
                if state.tool_progress.is_empty()
                    && let Poll::Ready(Some(progress)) = state.active_tools.poll_next_unpin(context)
                {
                    state.tool_progress.push_back(progress);
                }
                if let Some(run) = &state.interaction
                    && let Poll::Ready(change) = run.poll_change(context)
                {
                    return Poll::Ready(Some(ToolProgress::Interaction(Box::new(change))));
                }
                // Successful observations already produced by a sibling must
                // be delivered/applied before a waiting/error closes the run.
                if let Poll::Ready(observation) = state.child_relay.poll_event(context) {
                    return Poll::Ready(Some(ToolProgress::Observation(Box::new(observation))));
                }
                if let Some(progress) = state.tool_progress.pop_front() {
                    Poll::Ready(Some(progress))
                } else {
                    if execution::waiting_on_feedback(&state)
                        && let Some(run) = &state.interaction
                    {
                        run.suspend();
                    }
                    Poll::Pending
                }
            })
            .await;
            if state.cancellation.is_cancelled() {
                // This await may have started before cancellation (notably
                // when non-stream delivery hides the child's Delta). Rejoin
                // the same owner closeout rather than dropping active children.
                continue;
            }
            match progress.expect("nonempty Tool futures remain until polled") {
                ToolProgress::Interaction(change) => {
                    let lifecycle = matches!(
                        &*change,
                        crate::runtime::reply::Change::ToolStage { .. }
                            | crate::runtime::reply::Change::PermissionStage { .. }
                    );
                    let feedback =
                        matches!(&*change, crate::runtime::reply::Change::Feedback { .. });
                    let run = state.interaction.clone().expect("interaction owner");
                    match crate::runtime::reply::apply(
                        *change,
                        &mut state.steps,
                        &mut state.waits,
                        &run,
                    ) {
                        Ok(Some(question)) => {
                            let snapshot = checkpoint_snapshot(
                                &state,
                                &Err(Error::new("WAITING", "Agent is waiting for feedback")),
                            );
                            if let Err(error) = save_checkpoint(&state, snapshot).await {
                                state.done = true;
                                return emitted((Err(error), state));
                            }
                            if state.cancellation.is_cancelled() {
                                continue;
                            }
                            return emitted((Ok(question), state));
                        }
                        Ok(None) => {
                            if (feedback || lifecycle) && state.is_plan_task {
                                state.phase_progress = lifecycle;
                                // Yield the actual task state to its owner so
                                // partial collection can reach the outer scene
                                // without manufacturing an observation Event.
                                return Some((None, state));
                            }
                            if lifecycle {
                                *state.live_state.lock().expect("Agent State lock poisoned") =
                                    Some(Arc::new(running_snapshot(&state)));
                            }
                            if feedback
                                && let Err(error) = save_checkpoint(
                                    &state,
                                    if execution::waiting_on_feedback(&state) {
                                        waiting_snapshot(&state)
                                    } else {
                                        running_snapshot(&state)
                                    },
                                )
                                .await
                            {
                                state.done = true;
                                return emitted((Err(error), state));
                            }
                            continue;
                        }
                        Err(error) => {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                    }
                }
                ToolProgress::Observation(observation) => {
                    let question = match observation.question() {
                        Ok(question) => question,
                        Err(error) => {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                    };
                    state.child_nodes_dirty |= state.is_plan_task && observation.has_facts();
                    state.feedback_dirty |= state.is_plan_task && observation.feedback;
                    let result = if state.is_plan_task {
                        crate::runtime::agent::subagent::observe(
                            &mut state.child_nodes,
                            &observation,
                        )
                        .and_then(|_| {
                            crate::runtime::agent::subagent::sync_waits(
                                &state.child_nodes,
                                &mut state.waits,
                                &observation,
                            )
                        })
                    } else {
                        state
                            .root
                            .observe(&observation)
                            .and_then(|_| state.root.sync_waits(&mut state.waits, &observation))
                    };
                    if let Err(error) = result.and_then(|_| {
                        if state.is_plan_task {
                            Ok(())
                        } else {
                            observation.commit_feedback(state.interaction.as_ref())
                        }
                    }) {
                        state.done = true;
                        return emitted((Err(error), state));
                    }
                    state.run.settle_child(observation.usage);
                    if state.is_plan_task && observation.event.is_none() {
                        return Some((None, state));
                    }
                    if question || observation.event.is_none() || observation.feedback {
                        if let Err(error) = save_checkpoint(
                            &state,
                            if execution::waiting_on_feedback(&state) {
                                waiting_snapshot(&state)
                            } else {
                                running_snapshot(&state)
                            },
                        )
                        .await
                        {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                        if state.cancellation.is_cancelled() {
                            continue;
                        }
                    }
                    if let Some(event) = observation.event {
                        return emitted((Ok(event), state));
                    }
                    continue;
                }
                ToolProgress::Evaluated(call_id, Ok(evaluation)) => {
                    tools::evaluated(&mut state.steps, &call_id, &evaluation);
                    // Business feedback is not a technical model repair error.
                    state.evaluations.insert(call_id, evaluation);
                    continue;
                }
                ToolProgress::Evaluated(call_id, Err(error)) => {
                    tools::stopped(&mut state.steps, &call_id, &error);
                    // Default zero retries: never repeat a successful call to
                    // recover its eval. The emitted result remains unchanged.
                    state.done = true;
                    return emitted((Err(error), state));
                }
                ToolProgress::Called(index, call, result, permit) => {
                    let message = match *result {
                        Ok((effective_call, business)) => {
                            tools::called(&mut state.steps, &effective_call, &business);
                            let dispatch = state.dispatch.clone();
                            let cancellation = state.cancellation.clone();
                            let evaluation_message = business.clone();
                            // Keep this lifecycle's slot occupied through eval,
                            // but publish the real call/after result first.
                            state.active_tools.push(Box::pin(async move {
                                let result = dispatch
                                    .evaluate(&effective_call, &evaluation_message, &cancellation)
                                    .await;
                                drop(permit);
                                ToolProgress::Evaluated(effective_call.call_id, result)
                            }));
                            tool_success_message(&call, business)
                        }
                        Err(Failure::Policy(error, effective)) => {
                            if let Some(step) = crate::runtime::agent::step::current(
                                &mut state.steps,
                                &call.call_id,
                            ) {
                                step.call = Some(*effective);
                            }
                            tools::stopped(&mut state.steps, &call.call_id, &error);
                            if error.code == crate::ErrorCode::Waiting {
                                state.done = true;
                                return emitted((Err(error), state));
                            }
                            let message = tool_error_message(&call, error);
                            tools::failed_message(&mut state.steps, &call.call_id, &message);
                            message
                        }
                        Err(Failure::Tool(error)) => {
                            tools::stopped(&mut state.steps, &call.call_id, &error);
                            if error.code == crate::ErrorCode::Waiting {
                                state.done = true;
                                return emitted((Err(error), state));
                            }
                            let message = tool_error_message(&call, error);
                            tools::failed_message(&mut state.steps, &call.call_id, &message);
                            message
                        }
                        Err(Failure::Middleware(error)) => {
                            tools::stopped(&mut state.steps, &call.call_id, &error);
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                    };
                    state.tool_results.insert(index, message.clone());
                    return emitted((
                        Ok(Event::Complete {
                            message,
                            usage: None,
                            finish_reason: Some("tool".into()),
                        }),
                        state,
                    ));
                }
                ToolProgress::SubAgent(index, call, result, permit) => {
                    drop(permit);
                    let handoff = call.name == "agent_handoff";
                    let message = match &*result {
                        Ok(progress) => Some(progress.message.clone()),
                        Err(failure) if failure.error.code == crate::ErrorCode::Waiting => None,
                        Err(failure) => Some(subagent_error_message(&call, &failure.error)),
                    };
                    let completed = if state.is_plan_task {
                        state.child_nodes_dirty = true;
                        crate::runtime::agent::subagent::complete(
                            &mut state.child_nodes,
                            &mut state.steps,
                            &call,
                            &result,
                            message,
                        )
                    } else {
                        state
                            .root
                            .complete(&mut state.steps, &call, &result, message)
                    };
                    if let Err(error) = completed {
                        state.done = true;
                        return emitted((Err(error), state));
                    }
                    state.run.settle_child(match &*result {
                        Ok(progress) => progress.usage.clone(),
                        Err(failure) => failure.usage.clone(),
                    });
                    if let Err(failure) = &*result
                        && failure.error.code == crate::ErrorCode::Waiting
                    {
                        if let Err(error) = save_checkpoint(&state, waiting_snapshot(&state)).await
                        {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                        state.done = true;
                        return emitted((Err(failure.error.clone()), state));
                    }
                    if handoff {
                        state.pending_subagents.remove(&call.call_id);
                        match *result {
                            Ok(progress) => {
                                state.done = true;
                                return emitted((
                                    Ok(Event::Complete {
                                        message: progress.final_message,
                                        usage: progress.usage,
                                        finish_reason: Some("handoff".into()),
                                    }),
                                    state,
                                ));
                            }
                            Err(failure) => {
                                state.done = true;
                                return emitted((Err(failure.error), state));
                            }
                        }
                    }
                    state.pending_subagents.remove(&call.call_id);
                    let message = match *result {
                        Ok(progress) => progress.message,
                        Err(failure) => subagent_error_message(&call, &failure.error),
                    };
                    state.tool_results.insert(index, message.clone());
                    if let Err(error) = save_checkpoint(&state, running_snapshot(&state)).await {
                        state.done = true;
                        return emitted((Err(error), state));
                    }
                    state.child_events.push_back(Ok(Event::Complete {
                        message,
                        usage: None,
                        finish_reason: Some("agent".into()),
                    }));
                    if let Some(event) = state.child_events.pop_front() {
                        return emitted((event, state));
                    }
                }
            }
        }

        // Events may arrive in completion order. Model context stays in the
        // original Call order, and no next inference sees an incomplete batch.
        if state.pending_plans.is_empty() && state.planning.is_none() {
            for (_, message) in std::mem::take(&mut state.tool_results) {
                let call_id = message
                    .metadata
                    .get("call_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                state.messages.push(message);
                if let Some(call_id) = call_id
                    && let Some(evaluation) = state.evaluations.remove(&call_id)
                    && state.is_plan_task
                    && !evaluation.passed
                    && let Some(feedback) = evaluation.feedback
                {
                    // Business evaluation feedback is part of the current
                    // Agent node's next model input. It follows the actual
                    // Tool Message, remains ordinary Messages, and never
                    // becomes a technical error or a tool_result envelope.
                    state.messages.0.extend(feedback.0);
                }
            }
            tools::committed(&mut state.steps);
        }

        if state.provider.is_some() || state.restored_output.is_some() {
            let restoring = state.restored_output.is_some();
            let resuming_completion = restoring
                && state
                    .completion
                    .as_ref()
                    .is_some_and(crate::runtime::agent::completion::State::pending);
            let item = if let Some(event) = state.restored_output.take() {
                Some(Ok(event))
            } else {
                let provider = state.provider.as_mut().expect("active provider");
                poll_fn(|context| {
                    register_cancellation(
                        &mut state.cancellation_waiter,
                        &state.cancellation,
                        context.waker(),
                    );
                    if state.cancellation.is_cancelled() {
                        return Poll::Ready(None);
                    }
                    provider.as_mut().poll_next(context)
                })
                .await
            };
            if state.cancellation.is_cancelled() {
                state.model_span = None;
                state.done = true;
                return emitted((Ok(cancelled_event(&mut state)), state));
            }
            let Some(item) = item else {
                state.model_span = None;
                state.done = true;
                return emitted((
                    Err(Error::new(
                        "INVALID_RESPONSE",
                        "model did not return Complete",
                    )),
                    state,
                ));
            };
            match item {
                Err(error) => {
                    state.model_span = None;
                    crate::runtime::agent::model_steps::stopped(&mut state.steps, &error);
                    state.done = true;
                    return emitted((
                        Err(Error::new(error.code, error.message)
                            .with_optional_details(error.details)),
                        state,
                    ));
                }
                Ok(Event::Delta { mut message }) => {
                    crate::runtime::observation::clear_source(&mut message);
                    collect_delta(&mut state.partial, &message);
                    return emitted((Ok(Event::Delta { message }), state));
                }
                Ok(Event::Complete {
                    mut message,
                    usage,
                    finish_reason,
                }) => {
                    if let Some(model_span) = state.model_span.as_ref() {
                        model_span.property_json("model.output", &message);
                        model_span.property_json("model.usage", &usage);
                    }
                    state.provider = None;
                    state.model_span = None;
                    crate::runtime::observation::clear_source(&mut message);
                    let usage = usage.or_else(|| message.usage.clone());
                    if !restoring {
                        state.run.settle(usage.clone());
                        state.replayed_completion = false;
                    }
                    state.model_settled = true;
                    message.usage = usage.clone();
                    state.partial = message.clone();
                    if !restoring {
                        crate::runtime::agent::model_steps::returned(
                            &mut state.steps,
                            state.request.take(),
                            message.clone(),
                            usage.clone(),
                            finish_reason.clone(),
                        );
                    }
                    let model_after =
                        crate::runtime::agent::model_steps::pending(&state.steps).cloned();
                    let after_result = if let Some(saved) = model_after {
                        let hooks = state.hooks.clone();
                        let cancellation = state.cancellation.clone();
                        Box::pin(completion::model(
                            &hooks,
                            saved,
                            |saved| {
                                let step = state
                                    .steps
                                    .iter_mut()
                                    .find(|step| step.id == saved.id)
                                    .expect("actual Model Step");
                                *step = saved;
                                Ok(())
                            },
                            &cancellation,
                        ))
                        .await
                    } else {
                        Ok(Event::Complete {
                            message,
                            usage: usage.clone(),
                            finish_reason: finish_reason.clone(),
                        })
                    };
                    message = match after_result {
                        Ok(Event::Complete { message, .. }) => message,
                        Ok(Event::Delta { .. }) => unreachable!(),
                        Err(error) => {
                            state.done = true;
                            return emitted((
                                if state.cancellation.is_cancelled() {
                                    Ok(cancelled_event(&mut state))
                                } else {
                                    Err(error)
                                },
                                state,
                            ));
                        }
                    };
                    if let Some(planning) = state.planning.take() {
                        if finish_reason.as_deref() == Some("cancelled") {
                            state.done = true;
                            return emitted((Ok(cancelled_event(&mut state)), state));
                        }
                        let updated = crate::core::plan::decode_plan(&message).and_then(|plan| {
                            if let Some(graph) = &mut state.graph {
                                graph.update(plan)
                            } else {
                                state.graph = Some(Graph::from_plan(plan)?);
                                Ok(())
                            }
                        });
                        if let Err(error) = updated {
                            // Forward the actual Complete even when its Plan
                            // is invalid; fail next, without acknowledging it.
                            state.planning_error = Some(error);
                            state.model_pending = false;
                            return emitted((
                                Ok(Event::Complete {
                                    message,
                                    usage,
                                    finish_reason,
                                }),
                                state,
                            ));
                        }
                        if state.id_fn.is_some() {
                            state.plan_execution = true;
                            state.plan_finalizing = false;
                            state.task_error = None;
                            state.dispatch_failed = false;
                        }
                        match planning {
                            Planning::Selected(index, call) => {
                                let plan =
                                    &state.graph.as_ref().expect("validated plan accepted").plan;
                                let result = tool_success_message(
                                    &call,
                                    Message::function(json!({"plan": plan})),
                                );
                                state.tool_results.insert(index, result.clone());
                                state.plan_result = Some(result);
                            }
                            Planning::Evaluation => {
                                // Old results remain graph history, not live model context.
                                // The new plan is executed from the original run input.
                                state.messages = state.task_base.clone();
                            }
                        }
                        state.model_pending = false;
                        return emitted((
                            Ok(Event::Complete {
                                message,
                                usage,
                                finish_reason,
                            }),
                            state,
                        ));
                    }
                    if !resuming_completion {
                        state.messages.push(message.clone());
                    }
                    let calls = match message
                        .parts
                        .iter()
                        .filter(|part| part.r#type == "tool_call")
                        .map(decode_call)
                        .collect::<Result<Vec<_>, _>>()
                    {
                        Ok(calls) => calls,
                        Err(error) => {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                    };
                    if calls.is_empty() {
                        if !resuming_completion {
                            state.completion = Some(crate::runtime::agent::completion::State::new(
                                message,
                                finish_reason.clone(),
                            ));
                        }
                        let saved = state.completion.clone().expect("actual Agent result");
                        let hooks = state.hooks.clone();
                        let cancellation = state.cancellation.clone();
                        message = match Box::pin(completion::agent(
                            &hooks,
                            saved,
                            |saved| {
                                state.completion = Some(saved);
                                Ok(())
                            },
                            &cancellation,
                        ))
                        .await
                        {
                            Ok(Event::Complete { message, .. }) => message,
                            Ok(Event::Delta { .. }) => unreachable!(),
                            Err(error) => {
                                state.done = true;
                                return emitted((
                                    if state.cancellation.is_cancelled() {
                                        Ok(cancelled_event(&mut state))
                                    } else {
                                        Err(error)
                                    },
                                    state,
                                ));
                            }
                        };
                        if let Some(evaluator) = state.evaluator.clone() {
                            let evaluation = cancellable(
                                evaluator(
                                    state.query.clone(),
                                    Messages::new([message.clone()]),
                                    state.cancellation.clone(),
                                ),
                                &state.cancellation,
                            )
                            .await;
                            match evaluation {
                                Err(error) => {
                                    state.done = true;
                                    return emitted((
                                        if state.cancellation.is_cancelled() {
                                            Ok(cancelled_event(&mut state))
                                        } else {
                                            Err(error)
                                        },
                                        state,
                                    ));
                                }
                                Ok(Evaluation {
                                    passed: true,
                                    feedback: _,
                                }) => state.done = true,
                                Ok(evaluation) if state.plan_execution && state.graph.is_some() => {
                                    // Only the final answer is evaluated; task children have no
                                    // Agent Evaluator. All graph work is terminal at this point.
                                    state.pending_replan = Some(evaluation);
                                    state.done = false;
                                }
                                Ok(Evaluation {
                                    passed: false,
                                    feedback: Some(feedback),
                                }) => {
                                    for feedback_message in feedback.as_slice() {
                                        state.messages.push(feedback_message.clone());
                                    }
                                    // The rejected final response has already
                                    // been emitted as this model call's
                                    // Complete. A later model call can now
                                    // repair it using the ordinary feedback
                                    // Messages; no Tool error envelope is made.
                                    state.done = false;
                                }
                                Ok(Evaluation {
                                    passed: false,
                                    feedback: None,
                                }) => state.done = true,
                            }
                        } else {
                            state.done = true;
                        }
                        state.completion.as_mut().expect("Agent result").stage = "committed".into();
                    } else {
                        let handoffs = calls
                            .iter()
                            .filter(|call| call.name == "agent_handoff")
                            .count();
                        if handoffs > 0 && calls.len() != 1 {
                            state.done = true;
                            return emitted((
                                Err(Error::new(
                                    "INVALID_ARGUMENTS",
                                    "agent_handoff must be the only call in a model response",
                                )),
                                state,
                            ));
                        }
                        if let Err(error) = tools::selected(&mut state.steps, &calls) {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                        state.pending_calls = calls.into_iter().enumerate().collect();
                    }
                    state.model_pending = false;
                    return emitted((
                        Ok(Event::Complete {
                            message,
                            usage,
                            finish_reason,
                        }),
                        state,
                    ));
                }
            }
        }

        if state.plan_execution
            && !state.plan_finalizing
            && state.pending_plans.is_empty()
            && state.planning.is_none()
            && state.pending_replan.is_none()
        {
            if let Err(error) = execution::fill_ready(&mut state) {
                // Preserve running siblings and settle their actual calls
                // before reporting a dispatch error.
                state.task_error.get_or_insert(error);
                state.dispatch_failed = true;
            }
            if !state.active_tasks.is_empty() {
                let progress = poll_fn(|cx| {
                    state.task_ready.register(cx.waker());
                    match state.active_tasks.poll_next_unpin(cx) {
                        Poll::Ready(progress) => Poll::Ready(progress),
                        Poll::Pending
                            if state.task_slots.available_permits() > 0
                                && (!state.resume_nodes.is_empty()
                                    || state
                                        .graph
                                        .as_ref()
                                        .is_some_and(|graph| !graph.ready_nodes().is_empty())) =>
                        {
                            Poll::Ready(None)
                        }
                        Poll::Pending => {
                            if state.task_runs.values().all(|active| !active.slot_held())
                                && let Some(run) = &state.interaction
                            {
                                run.suspend();
                            }
                            Poll::Pending
                        }
                    }
                })
                .await;
                let Some(progress) = progress else { continue };
                match execution::commit(&mut state, progress) {
                    Ok((event, save)) => {
                        if !save && event.is_none() {
                            *state.live_state.lock().expect("Agent State lock poisoned") =
                                Some(Arc::new(running_snapshot(&state)));
                        }
                        let question = event.as_ref().is_some_and(|event| {
                            matches!(
                                event,
                                Event::Complete {
                                    finish_reason: None,
                                    ..
                                }
                            ) && execution::waiting_on_feedback(&state)
                        });
                        if save
                            && let Err(error) = save_checkpoint(
                                &state,
                                if execution::waiting_on_feedback(&state) {
                                    waiting_snapshot(&state)
                                } else {
                                    running_snapshot(&state)
                                },
                            )
                            .await
                        {
                            state.done = true;
                            return emitted((Err(error), state));
                        }
                        if question && state.cancellation.is_cancelled() {
                            // Never present an actionable question after its
                            // owner was cancelled during Checkpoint saving.
                            continue;
                        }
                        if let Some(event) = event {
                            return emitted((Ok(event), state));
                        }
                        continue;
                    }
                    Err(error) => {
                        state.done = true;
                        return emitted((Err(error), state));
                    }
                }
            }
            if let Some(error) = state.task_error.take() {
                state.done = true;
                return emitted((Err(error), state));
            }
            if let Err(error) = execution::finalize(&mut state) {
                state.done = true;
                return emitted((Err(error), state));
            }
        }

        // A delegated plan may have released its enclosing admission while
        // all of its tasks awaited feedback. Its own final inference is work
        // too, and must not bypass capacity after the last task completes.
        if let Some(run) = &state.interaction
            && let Err(error) = run.continue_execution(&state.cancellation).await
        {
            state.done = true;
            return emitted((
                if state.cancellation.is_cancelled() {
                    Ok(cancelled_event(&mut state))
                } else {
                    Err(error)
                },
                state,
            ));
        }
        if (crate::runtime::agent::model_steps::pending_input(&state.steps).is_none()
            || crate::runtime::agent::model_steps::external_wait(&state.steps))
            && state
                .iteration
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    (used < state.max_iters).then_some(used + 1)
                })
                .is_err()
        {
            state.done = true;
            return emitted((
                Err(Error::new(
                    "MAX_ITERS",
                    "react agent reached max_iters before a final assistant response",
                )),
                state,
            ));
        }

        let request = if let Some(saved) =
            crate::runtime::agent::model_steps::pending_input(&state.steps)
            && !crate::runtime::agent::model_steps::external_wait(&state.steps)
        {
            saved
                .request
                .as_deref()
                .expect("validated Model input")
                .clone()
        } else if let Some(evaluation) = state.pending_replan.take() {
            let request = match crate::core::plan::stream_request(
                &state.query,
                state.graph.as_ref().map(|graph| &graph.plan),
                evaluation.feedback.as_ref(),
                state.stream,
            ) {
                Ok(request) => request,
                Err(error) => {
                    state.done = true;
                    return emitted((Err(error), state));
                }
            };
            state.planning = Some(Planning::Evaluation);
            request
        } else if let Some((index, call)) = state.pending_plans.pop_front() {
            let request = match crate::core::plan::stream_request(
                &state.query,
                state.graph.as_ref().map(|graph| &graph.plan),
                None,
                state.stream,
            ) {
                Ok(request) => request,
                Err(error) => {
                    state.done = true;
                    return emitted((Err(error), state));
                }
            };
            state.planning = Some(Planning::Selected(index, call));
            request
        } else {
            let mut tools = if state.is_plan_task {
                state.dispatch.tool_list()
            } else {
                let mut tools = state.dispatch.tool_list();
                tools.push(plan_definition());
                if !state.subagents.is_empty() {
                    tools.push(if state.team_mode {
                        SubAgent::definition_named(&state.subagents, "team_assign", "Assign a task")
                    } else {
                        SubAgent::definition(&state.subagents)
                    });
                    if state.team_mode && !state.handoff_targets.is_empty() {
                        tools.push(SubAgent::definition_for_names(
                            &state.subagents,
                            "agent_handoff",
                            "Transfer control",
                            &state.handoff_targets,
                        ));
                    }
                }
                tools
            };
            if state.is_plan_task && !state.subagents.is_empty() {
                tools.push(if state.team_mode {
                    SubAgent::definition_named(&state.subagents, "team_assign", "Assign a task")
                } else {
                    SubAgent::definition(&state.subagents)
                });
            }
            if state.plan_finalizing {
                tools.clear();
            }
            Request {
                messages: state.messages.clone(),
                tool_choice: (!tools.is_empty()).then_some(ToolChoice::Auto),
                tools,
                stream: state.stream,
                ..Request::default()
            }
        };
        state.completion = None;
        state.partial = Message::new(Role::Assistant);
        let saved = crate::runtime::agent::model_steps::input(&mut state.steps, request);
        let hooks = state.hooks.clone();
        let cancellation = state.cancellation.clone();
        let request = match Box::pin(lifecycle::model_prepare(
            &hooks,
            saved,
            |saved| {
                let owner = state
                    .steps
                    .iter_mut()
                    .find(|step| step.id == saved.id)
                    .expect("actual Model input owner");
                *owner = saved;
                Ok(())
            },
            &cancellation,
        ))
        .await
        {
            Ok(request) => request,
            Err(error) => {
                state.done = true;
                return emitted((
                    if state.cancellation.is_cancelled() {
                        Ok(cancelled_event(&mut state))
                    } else {
                        Err(error)
                    },
                    state,
                ));
            }
        };
        let request =
            match crate::runtime::agent::chat::fit_request(request, state.model.context_limit()) {
                Ok(request) => request,
                Err(error) => {
                    state.done = true;
                    return emitted((
                        if state.cancellation.is_cancelled() {
                            Ok(cancelled_event(&mut state))
                        } else {
                            Err(error)
                        },
                        state,
                    ));
                }
            };
        let mut request = request;
        crate::runtime::system_time::apply(&mut request, &state.system_time);
        state.input_tokens = crate::runtime::agent::chat::estimate_input_tokens(&request);
        state.completion = None;
        state.request = Some(Box::new(request.clone()));
        crate::runtime::agent::model_steps::calling(&mut state.steps);
        state.model_pending = true;
        state.model_settled = false;
        state.partial = Message::new(Role::Assistant);
        let request_for_trace = request.clone();
        match cancellable(state.model.stream(request), &state.cancellation).await {
            Ok(provider) => {
                state.provider = Some(Box::pin(provider));
                state.model_span = Some(state.trace.child("agent.model"));
                if let Some(model_span) = state.model_span.as_ref() {
                    model_span.property_json("model.input", &request_for_trace);
                }
                state.partial = Message::new(Role::Assistant);
            }
            Err(error) => {
                crate::runtime::agent::model_steps::stopped(&mut state.steps, &error);
                state.done = true;
                if state.cancellation.is_cancelled() {
                    return emitted((Ok(cancelled_event(&mut state)), state));
                }
                return emitted((
                    Err(Error::new(error.code, error.message).with_optional_details(error.details)),
                    state,
                ));
            }
        }
    }
}
