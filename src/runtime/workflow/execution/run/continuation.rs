use super::*;

impl Engine {
    pub(super) async fn resume_waiting(
        &mut self,
        next_exec_id: &Arc<dyn Fn() -> i64 + Send + Sync>,
        cancellation: &crate::Cancellation,
    ) -> Result<bool, Error> {
        let session_id = self.state.session_id;
        let mut recovery_reply = self.recovery_reply.take();
        if let Some(reply) = &recovery_reply {
            let current = reply
                .path
                .first()
                .ok_or_else(|| Error::new("INVALID_STATE", "saved reply path is empty"))?;
            let execution = self
                .state
                .nodes
                .get(&current.node_id)
                .and_then(|node| node.executions.get(&current.exec_id))
                .filter(|execution| {
                    execution.idx == self.state.step
                        && execution.waits.is_empty()
                        && matches!(
                            execution.status,
                            node::status::execution::Status::Running
                                | node::status::execution::Status::Waiting
                        )
                })
                .filter(|execution| {
                    execution
                        .attempts
                        .last()
                        .is_some_and(|attempt| attempt.idx == current.idx)
                })
                .ok_or_else(|| Error::new("INVALID_STATE", "saved reply target is not active"))?;
            let _ = execution;
        }
        let targets = self
            .state
            .nodes
            .iter()
            .flat_map(|(node_id, node)| {
                node.executions
                    .values()
                    .filter(|execution| {
                        execution.idx == self.state.step
                            && execution.waits.is_empty()
                            && matches!(
                                execution.status,
                                node::status::execution::Status::Pending
                                    | node::status::execution::Status::Running
                                    | node::status::execution::Status::Waiting
                            )
                            && execution.attempts.last().is_some_and(|attempt| {
                                attempt.status == node::status::attempt::Status::Waiting
                            })
                    })
                    .map(move |execution| (node_id.clone(), execution.exec_id))
            })
            .collect::<Vec<_>>();
        if targets.is_empty() {
            return Ok(false);
        }
        let mut specs = Vec::new();
        let mut bases = std::collections::BTreeMap::new();
        for (node_id, exec_id) in targets {
            let execution = self.state.nodes[&node_id].executions[&exec_id].clone();
            let previous_idx = execution
                .attempts
                .last()
                .map(|attempt| attempt.idx)
                .ok_or_else(|| Error::new("INVALID_STATE", "waiting execution has no attempt"))?;
            let retry = self.definition().nodes[&node_id].retry.clone();
            let target = self.target_for(&node_id, exec_id)?;
            let mut input = if matches!(&target, Target::Graph { .. }) {
                self.graph_input_for(&node_id, &execution.from)?
            } else {
                self.input_for(&node_id, &execution.from)?
            };
            let mut nested_reply = None;
            if recovery_reply.as_ref().is_some_and(|reply| {
                reply
                    .path
                    .first()
                    .is_some_and(|target| target.node_id == node_id && target.exec_id == exec_id)
            }) {
                let mut reply = recovery_reply.take().expect("matched recovery reply");
                let target = reply.path.remove(0);
                if target.node_id != node_id || target.exec_id != exec_id {
                    return Err(Error::new("INVALID_STATE", "saved reply target changed"));
                }
                match self.target_for(&node_id, exec_id)? {
                    Target::Agent(_, _) if reply.path.is_empty() => {
                        let mut agent_input: Input = serde_json::from_value(input)
                            .map_err(|error| Error::new("INVALID_STATE", error.to_string()))?;
                        agent_input.payload = reply.input.payload;
                        agent_input.metadata.extend(reply.input.metadata);
                        input = serde_json::to_value(agent_input)
                            .map_err(|error| Error::new("SERIALIZATION", error.to_string()))?;
                    }
                    Target::Graph { .. } if !reply.path.is_empty() => {
                        nested_reply = Some(reply);
                    }
                    _ => {
                        return Err(Error::new(
                            "INVALID_STATE",
                            "saved reply path does not match its Workflow Node",
                        ));
                    }
                }
            }
            let base = execution
                .attempts
                .last()
                .expect("validated current Attempt")
                .clone();
            bases.insert((node_id.clone(), exec_id), base);
            specs.push((
                node_id,
                exec_id,
                target,
                input,
                retry,
                previous_idx,
                committed_tool_facts(&execution),
                nested_reply,
            ));
        }
        if recovery_reply.is_some() {
            return Err(Error::new(
                "INVALID_STATE",
                "saved reply has no active continuation",
            ));
        }
        // Rebuild all current handles concurrently under the same admission
        // limit. Awaiting one Agent to completion first can strand a FIFO head
        // whose owner is another saved branch.
        let relay = events::Relay::default();
        let slots = admission::slots();
        let changed = Arc::new(futures_util::task::AtomicWaker::new());
        let interaction = events::interaction();
        let chat_id = self.state.chat_id;
        let mut active = Vec::new();
        let mut results = specs
            .into_iter()
            .map(
                |(node_id, exec_id, target, input, retry, idx, messages, reply)| {
                    let cancellation = cancellation.clone();
                    let next_exec_id = Arc::clone(next_exec_id);
                    let relay = relay.clone();
                    let slot = (!matches!(&target, Target::Graph { .. })).then(|| {
                        crate::runtime::reply::Slot::waiting(slots.clone(), changed.clone())
                    });
                    let run = interaction.as_ref().map(|run| match &slot {
                        Some(slot) => run.branch(slot.clone()),
                        None => run.child(),
                    });
                    active.push((node_id.clone(), exec_id, run.clone(), slot.clone()));
                    async move {
                        let owner = run.as_ref().map(|run| run.owner());
                        let entering = match &run {
                            Some(run) => run.continue_execution(&cancellation).await,
                            None => match &slot {
                                Some(slot) => slot.acquire(&cancellation).await,
                                None => Ok(()),
                            },
                        };
                        let invocation = match entering {
                            Ok(()) => {
                                events::with_optional_interaction(
                                    run,
                                    events::with_relay(
                                        relay,
                                        events::with_source(
                                            chat_id,
                                            &node_id,
                                            exec_id,
                                            invoke_with_retry(
                                                target,
                                                input,
                                                cancellation,
                                                retry,
                                                next_exec_id,
                                                session_id,
                                                chat_id,
                                                idx,
                                                messages,
                                                reply,
                                            ),
                                        ),
                                    ),
                                )
                                .await
                            }
                            Err(error) => Invocation {
                                attempts: Vec::new(),
                                outcome: if error.code == crate::ErrorCode::Cancelled {
                                    Outcome::Cancelled
                                } else {
                                    Outcome::Failed(error)
                                },
                                graph: None,
                            },
                        };
                        drop(owner);
                        if let Some(slot) = slot {
                            slot.release();
                        }
                        (node_id, exec_id, invocation)
                    }
                },
            )
            .collect::<futures_util::stream::FuturesUnordered<_>>();
        enum Next<T> {
            Facts(Box<events::Progress>),
            Finished(Box<T>),
        }
        loop {
            let next = std::future::poll_fn(|cx| {
                changed.register(cx.waker());
                match results.poll_next_unpin(cx) {
                    std::task::Poll::Ready(Some(result)) => {
                        return std::task::Poll::Ready(Some(Next::Finished(Box::new(result))));
                    }
                    std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                    std::task::Poll::Pending => {}
                }
                if let std::task::Poll::Ready(facts) = relay.poll(cx) {
                    return std::task::Poll::Ready(Some(Next::Facts(Box::new(facts))));
                }
                for (node_id, exec_id, run, _) in &active {
                    if self.state.nodes[node_id].executions[exec_id]
                        .attempts
                        .last()
                        .is_some_and(|attempt| {
                            attempt.status == node::status::attempt::Status::Waiting
                        })
                        && let Some(run) = run
                        && run.children_blocked()
                    {
                        run.suspend();
                    }
                }
                if active
                    .iter()
                    .all(|(_, _, _, slot)| slot.as_ref().is_none_or(|slot| !slot.held()))
                    && let Some(run) = &interaction
                {
                    run.suspend();
                }
                std::task::Poll::Pending
            })
            .await;
            let Some(next) = next else { break };
            let (node_id, exec_id, invocation) = match next {
                Next::Facts(progress) => {
                    let events::Progress {
                        node_id,
                        exec_id,
                        attempt,
                        event,
                        entered,
                        ack,
                    } = *progress;
                    let result = Box::pin(self.accept_progress(
                        &node_id,
                        exec_id,
                        attempt,
                        event,
                        entered,
                        cancellation,
                        bases.get(&(node_id.clone(), exec_id)),
                    ))
                    .await;
                    let _ = ack.send(result.clone());
                    result?;
                    continue;
                }
                Next::Finished(result) => *result,
            };
            let base = bases
                .get(&(node_id.clone(), exec_id))
                .expect("saved continuation baseline");
            // Admission can be cancelled before invoking any component. Keep
            // the entire original scene; there is no replacement Attempt.
            if invocation.attempts.is_empty() {
                match invocation.outcome {
                    Outcome::Cancelled => self.state.cancel_execution(&node_id, exec_id)?,
                    Outcome::Failed(error) => {
                        self.state.fail_execution(&node_id, exec_id, error)?
                    }
                    _ => return Err(Error::new("INVALID_STATE", "continuation has no Attempt")),
                }
                self.state.recompute_usage();
                self.observe_commit(&node_id, exec_id).await?;
                continue;
            }
            let invocation_graph = invocation.graph;
            self.replace_resumed_attempts(&node_id, exec_id, invocation.attempts, base)?;
            if let Some(graph) = invocation_graph {
                self.attach_graph(&node_id, exec_id, graph)?;
            }
            match invocation.outcome {
                Outcome::Complete(value) => {
                    let messages = self.output_messages(&node_id, value)?;
                    let to = self.outgoing(&node_id, &messages).await?;
                    self.state
                        .complete_execution(&node_id, exec_id, messages, to)?;
                }
                Outcome::Wait(wait_id) => self.state.wait_execution(&node_id, exec_id, wait_id)?,
                Outcome::Waiting => self.wait_call(&node_id, exec_id)?,
                Outcome::Cancelled => self.state.cancel_execution(&node_id, exec_id)?,
                Outcome::Failed(error) => self.state.fail_execution(&node_id, exec_id, error)?,
            }
            self.state.recompute_usage();
            self.observe_commit(&node_id, exec_id).await?;
        }
        Ok(true)
    }

    /// Restored invocations need the same backpressured native handoff as
    /// fresh work. This is private execution plumbing, not a second run API.
    pub(super) async fn continue_invocation<F: Future<Output = Invocation>>(
        &mut self,
        node_id: &str,
        invocation: F,
        cancellation: &crate::Cancellation,
        base: &node::Attempt,
    ) -> Result<Invocation, Error> {
        let relay = events::Relay::default();
        let changed = Arc::new(futures_util::task::AtomicWaker::new());
        let slot = self
            .workflow
            .graph_node(node_id)
            .is_none()
            .then(|| crate::runtime::reply::Slot::waiting(admission::slots(), changed.clone()));
        let run = events::interaction().map(|run| match &slot {
            Some(slot) => run.branch(slot.clone()),
            None => run.child(),
        });
        let _owner = run.as_ref().map(|run| run.owner());
        match &run {
            Some(run) => run.continue_execution(cancellation).await?,
            None => {
                if let Some(slot) = &slot {
                    slot.acquire(cancellation).await?;
                }
            }
        }
        let mut invocation = Box::pin(events::with_optional_interaction(
            run.clone(),
            events::with_relay(relay.clone(), invocation),
        ));
        loop {
            enum Next {
                Facts(Box<events::Progress>),
                Finished(Box<Invocation>),
            }
            let next = std::future::poll_fn(|cx| {
                changed.register(cx.waker());
                if let std::task::Poll::Ready(result) = invocation.as_mut().poll(cx) {
                    return std::task::Poll::Ready(Next::Finished(Box::new(result)));
                }
                if let std::task::Poll::Ready(facts) = relay.poll(cx) {
                    return std::task::Poll::Ready(Next::Facts(Box::new(facts)));
                }
                if self.state.nodes[node_id]
                    .executions
                    .values()
                    .any(|execution| {
                        execution.attempts.last().is_some_and(|attempt| {
                            attempt.status == node::status::attempt::Status::Waiting
                        })
                    })
                    && let Some(run) = &run
                    && run.children_blocked()
                {
                    run.suspend();
                }
                std::task::Poll::Pending
            })
            .await;
            match next {
                Next::Finished(result) => {
                    if let Some(slot) = &slot {
                        slot.release();
                    }
                    return Ok(*result);
                }
                Next::Facts(facts) => {
                    let events::Progress {
                        node_id,
                        exec_id,
                        attempt,
                        event,
                        entered,
                        ack,
                    } = *facts;
                    let result = Box::pin(self.accept_progress(
                        &node_id,
                        exec_id,
                        attempt,
                        event,
                        entered,
                        cancellation,
                        Some(base),
                    ))
                    .await;
                    let _ = ack.send(result.clone());
                    result?;
                }
            }
        }
    }
}
