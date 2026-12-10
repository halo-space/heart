//! Chat stream state and provider/tool event polling.
//!
//! This module owns the mutable event stream lifecycle. Construction helpers,
//! checkpoint serialization, and tool batch execution remain in sibling
//! modules or the parent runner facade.

use super::*;

/// The concrete stream returned by this Chat Agent. Its items remain the
/// shared Event contract; this type only owns cancellation and partial state.
pub struct Events<S> {
    pub(in crate::runtime::agent::chat) live_state: Arc<Mutex<Option<Arc<Value>>>>,
    pub(in crate::runtime::agent::chat) completion:
        Arc<Mutex<Option<crate::runtime::agent::completion::State>>>,
    pub(in crate::runtime::agent::chat) preparation:
        Option<crate::runtime::agent::preparation::State>,
    pub(in crate::runtime::agent::chat) _interaction_owner: Option<crate::runtime::reply::Owner>,
    pub(in crate::runtime::agent::chat) interaction: Option<crate::runtime::reply::Handle>,
    pub(in crate::runtime::agent::chat) waits: Vec<crate::runtime::wait::Wait>,
    pub(in crate::runtime::agent::chat) questions: VecDeque<Event>,
    pub(in crate::runtime::agent::chat) stream: bool,
    pub(in crate::runtime::agent::chat) steps: Arc<Mutex<Vec<Step>>>,
    pub(in crate::runtime::agent::chat) root: Root,
    pub(in crate::runtime::agent::chat) provider: Option<Pin<Box<S>>>,
    pub(in crate::runtime::agent::chat) provider_factory: Option<ProviderFactory<S>>,
    pub(in crate::runtime::agent::chat) cancellation: Cancellation,
    pub(in crate::runtime::agent::chat) cancellation_waiter:
        Option<crate::cancellation::Registration>,
    pub(in crate::runtime::agent::chat) partial: Message,
    pub(in crate::runtime::agent::chat) input_tokens: u64,
    pub(in crate::runtime::agent::chat) pending_input_tokens: Arc<AtomicU64>,
    pub(in crate::runtime::agent::chat) request: Arc<Mutex<Option<Box<Request>>>>,
    pub(in crate::runtime::agent::chat) replayed_completion: bool,
    pub(in crate::runtime::agent::chat) finished: bool,
    pub(in crate::runtime::agent::chat) hooks: Middlewares,
    pub(in crate::runtime::agent::chat) dispatch: Option<Arc<Dispatch>>,
    pub(in crate::runtime::agent::chat) subagents: Vec<SubAgent>,
    pub(in crate::runtime::agent::chat) access: Access,
    pub(in crate::runtime::agent::chat) evaluator: Option<EvaluatorHandle>,
    pub(in crate::runtime::agent::chat) checkpoint: Option<CheckpointSave>,
    pub(in crate::runtime::agent::chat) input: Option<Input>,
    pub(in crate::runtime::agent::chat) checkpoint_id: Option<(i64, i64)>,
    pub(in crate::runtime::agent::chat) metadata: Map<String, Value>,
    pub(in crate::runtime::agent::chat) messages: Messages,
    pub(in crate::runtime::agent::chat) max_concurrency: usize,
    pub(in crate::runtime::agent::chat) id_fn: Option<crate::runtime::agent::identity::IdFn>,
    pub(in crate::runtime::agent::chat) pending_tools: Option<ToolBatchFuture>,
    pub(in crate::runtime::agent::chat) pending_provider: Option<ProviderFuture<S>>,
    pub(in crate::runtime::agent::chat) tool_results: VecDeque<Message>,
    pub(in crate::runtime::agent::chat) child_events: crate::runtime::agent::subagent::Relay,
    pub(in crate::runtime::agent::chat) pending_subagents:
        std::collections::BTreeMap<String, PendingSubAgent>,
    pub(in crate::runtime::agent::chat) pending_checkpoint: Option<CheckpointFuture>,
    pub(in crate::runtime::agent::chat) pending: Option<CompletionFuture>,
    pub(in crate::runtime::agent::chat) run: Execute,
    pub(in crate::runtime::agent::chat) trace: TraceRoot,
    pub(in crate::runtime::agent::chat) model_span: Option<SpanScope>,
    pub(in crate::runtime::agent::chat) polling: bool,
    pub(in crate::runtime::agent::chat) settled: bool,
    pub(in crate::runtime::agent::chat) closing: bool,
    pub(in crate::runtime::agent::chat) rounds: Arc<AtomicUsize>,
    pub(in crate::runtime::agent::chat) max_iters: usize,
}

impl<S> std::fmt::Debug for Events<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Events")
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl<S> Events<S> {
    #[doc(hidden)]
    pub fn new(
        provider: S,
        cancellation: Cancellation,
        input_tokens: u64,
        hooks: Middlewares,
    ) -> Self {
        Self::new_with_trace(
            provider,
            cancellation,
            input_tokens,
            hooks,
            TraceRoot::start("agent.chat"),
        )
    }

    pub(in crate::runtime::agent::chat) fn new_with_trace(
        provider: S,
        cancellation: Cancellation,
        input_tokens: u64,
        hooks: Middlewares,
        trace: TraceRoot,
    ) -> Self {
        let mut events = Self::empty_with_trace(cancellation, hooks, trace);
        events.provider = Some(Box::pin(provider));
        events.input_tokens = input_tokens;
        events
    }

    pub(in crate::runtime::agent::chat) fn empty(
        cancellation: Cancellation,
        hooks: Middlewares,
    ) -> Self {
        Self::empty_with_trace(cancellation, hooks, TraceRoot::noop())
    }

    pub(in crate::runtime::agent::chat) fn empty_with_trace(
        cancellation: Cancellation,
        hooks: Middlewares,
        trace: TraceRoot,
    ) -> Self {
        Self {
            live_state: Default::default(),
            completion: Default::default(),
            preparation: None,
            _interaction_owner: None,
            interaction: None,
            waits: Vec::new(),
            questions: VecDeque::new(),
            stream: true,
            steps: Default::default(),
            root: Root::default(),
            provider: None,
            provider_factory: None,
            cancellation,
            cancellation_waiter: None,
            partial: Message::new(Role::Assistant),
            input_tokens: 0,
            pending_input_tokens: Arc::new(AtomicU64::new(0)),
            request: Default::default(),
            replayed_completion: false,
            finished: false,
            hooks,
            dispatch: None,
            subagents: Vec::new(),
            access: Access::default(),
            evaluator: None,
            checkpoint: None,
            input: None,
            checkpoint_id: None,
            metadata: Map::new(),
            messages: Messages::default(),
            max_concurrency: 100,
            id_fn: None,
            pending_tools: None,
            pending_provider: None,
            tool_results: VecDeque::new(),
            child_events: crate::runtime::agent::subagent::Relay::default(),
            pending_subagents: std::collections::BTreeMap::new(),
            pending_checkpoint: None,
            pending: None,
            run: Execute::default(),
            trace,
            model_span: None,
            polling: false,
            settled: false,
            closing: false,
            rounds: Arc::new(AtomicUsize::new(0)),
            max_iters: 20,
        }
    }

    pub(in crate::runtime::agent::chat) fn configure_tools(
        mut self,
        config: EventsConfig<S>,
    ) -> Self {
        self.completion = Arc::new(Mutex::new(config.completion));
        self._interaction_owner = config
            .interaction
            .as_ref()
            .map(crate::runtime::reply::Handle::owner);
        self.interaction = config.interaction;
        self.steps = config.steps;
        self.provider_factory = Some(config.provider_factory);
        self.dispatch = config.dispatch.map(Arc::new);
        self.subagents = config.subagents;
        self.access = config.access;
        self.evaluator = config.evaluator;
        self.checkpoint = config.checkpoint;
        self.input = Some(config.input);
        self.checkpoint_id = config.checkpoint_id;
        self.trace = config.trace;
        self.model_span = self
            .provider
            .as_ref()
            .map(|_| self.trace.child("agent.model"));
        self.metadata = config.metadata;
        if let Some(chat_id) = self.metadata.get("chat_id").and_then(Value::as_i64) {
            self.trace.property("chat_id", chat_id.to_string());
        }
        self.messages = config.messages;
        self.max_concurrency = config.max_concurrency;
        self.id_fn = config.id_fn;
        self.pending_subagents = config.pending_subagents;
        self.root = config.root;
        self.rounds = config.rounds;
        self.max_iters = config.max_iters;
        self
    }

    pub(in crate::runtime::agent::chat) fn cancelled(&mut self) -> Event {
        if self.settled
            && let Some(message) = crate::runtime::agent::completion::partial(
                self.completion.lock().expect("completion lock").as_ref(),
                &self.steps.lock().expect("Agent steps lock"),
            )
        {
            self.partial = message;
        }
        let message = std::mem::replace(&mut self.partial, Message::new(Role::Assistant));
        if self
            .preparation
            .as_ref()
            .is_some_and(|state| state.stage != crate::runtime::agent::preparation::Stage::Complete)
            || crate::runtime::agent::model_steps::pending_input(
                &self.steps.lock().expect("Model steps lock"),
            )
            .is_some_and(|step| step.stage.as_deref() == Some("before"))
        {
            // No Model request exists yet: preserve stopped output without
            // inventing token consumption for a cancelled preparation Hook.
            return Event::Complete {
                message,
                usage: None,
                finish_reason: Some("cancelled".into()),
            };
        }
        let usage = {
            let output = estimate_output_tokens(&message);
            let mut usage = message.usage.clone().unwrap_or_default();
            usage
                .input
                .get_or_insert(if self.pending_provider.is_some() {
                    self.pending_input_tokens.load(Ordering::Relaxed)
                } else {
                    self.input_tokens
                });
            usage.output.get_or_insert(output);
            usage.total.get_or_insert(
                usage
                    .input
                    .unwrap_or(0)
                    .saturating_add(usage.output.unwrap_or(0)),
            );
            if self.replayed_completion && self.settled {
                self.run.refine_saved(message.usage.as_ref(), &usage);
            } else if self.settled {
                self.run.refine_last(Some(usage.clone()));
            } else {
                self.run.settle(Some(usage.clone()));
                crate::runtime::agent::model_steps::unfinished(
                    &mut self.steps.lock().expect("Model steps lock"),
                    &message,
                    &usage,
                );
            }
            if self.settled
                && let Ok(mut steps) = self.steps.lock()
            {
                crate::runtime::agent::model_steps::refine(&mut steps, &usage);
                if let Some(completion) = self.completion.lock().expect("completion lock").as_mut()
                {
                    completion.message.usage = Some(usage.clone());
                }
            }
            self.settled = true;
            Some(usage)
        };
        let mut message = message;
        message.usage = usage.clone();
        Event::Complete {
            message,
            usage,
            finish_reason: Some("cancelled".into()),
        }
    }

    pub(in crate::runtime::agent::chat) fn close(&mut self, result: Result<Event, Error>) {
        if let Err(error) = &result {
            crate::runtime::agent::model_steps::stopped(
                &mut self.steps.lock().expect("Model steps lock"),
                error,
            );
        } else if matches!(&result, Ok(Event::Complete { finish_reason:Some(reason), .. }) if reason == "cancelled")
        {
            crate::runtime::agent::model_steps::stopped(
                &mut self.steps.lock().expect("Model steps lock"),
                &Error::new("CANCELLED", "Agent cancelled"),
            );
        }
        if let Some(run) = &self.interaction {
            run.close();
        }
        // Stop opaque in-flight work before capturing the final consistent
        // scene; do not let a pending Provider future block closeout polling.
        self.pending_provider = None;
        self.pending_tools = None;
        self.questions.clear();
        self.provider = None;
        if matches!(&result, Ok(Event::Complete { finish_reason:Some(reason), .. }) if reason=="cancelled")
            || matches!(&result, Err(error) if error.code != crate::ErrorCode::Waiting)
        {
            self.waits.clear();
            step::cancel_pending(&mut self.steps.lock().expect("Tool steps lock poisoned"));
        }
        if result.is_err() && !self.settled {
            let usage = crate::runtime::agent::lifecycle::model_unfinished(
                &mut self.steps.lock().expect("Model steps lock"),
                &self.partial,
            );
            self.run.settle(usage);
            self.settled = true;
        }
        let run = self.run.clone();
        let checkpoint = self.checkpoint.clone();
        let checkpoint_id = self.checkpoint_id;
        let mut state = checkpoint_state(
            &self.messages,
            self.run.usage(),
            (
                self.input.as_ref(),
                self.preparation.as_ref(),
                self.completion.lock().expect("completion lock").as_ref(),
            ),
            &result,
            &self.root,
            &self.steps.lock().expect("Tool steps lock poisoned"),
            self.stream,
        );
        state["waits"] = serde_json::to_value(&self.waits).expect("waits serialization");
        self.closing = true;
        *self.live_state.lock().expect("Agent State lock poisoned") = Some(Arc::new(state.clone()));
        self.pending = Some(Box::pin(async move {
            if let (Some(checkpoint), Some((session_id, chat_id))) = (checkpoint, checkpoint_id) {
                checkpoint
                    .save(session_id, chat_id, state.clone(), Cancellation::new())
                    .await?;
            }
            // Chat.state is written only at terminal closeout and is never
            // read for restoration.
            run.close_with_state(result, None, Some(state)).await
        }));
    }
}

impl<S: Stream<Item = Result<Event, Error>> + 'static> Events<S> {
    pub(in crate::runtime::agent::chat) fn postprocess(
        &self,
        model: Option<Step>,
    ) -> CompletionFuture {
        let hooks = self.hooks.clone();
        let steps = self.steps.clone();
        let completion = self.completion.clone();
        let cancellation = self.cancellation.clone();
        let evaluator = self.evaluator.clone();
        let input = self.input.clone();
        Box::pin(async move {
            let event = if let Some(saved) = model {
                Box::pin(crate::runtime::agent::completion::model(
                    &hooks,
                    saved,
                    |saved| {
                        let mut steps = steps.lock().expect("model steps lock");
                        let step = steps
                            .iter_mut()
                            .find(|step| step.id == saved.id)
                            .ok_or_else(|| {
                                Error::new("INVALID_STATE", "Model Step owner is missing")
                            })?;
                        *step = saved;
                        Ok(())
                    },
                    &cancellation,
                ))
                .await?
            } else {
                let saved = completion
                    .lock()
                    .expect("completion lock")
                    .clone()
                    .ok_or_else(|| Error::new("INVALID_STATE", "Agent result is missing"))?;
                Event::Complete {
                    usage: saved.message.usage.clone(),
                    message: saved.message,
                    finish_reason: saved.finish_reason,
                }
            };
            let Event::Complete {
                message,
                finish_reason,
                ..
            } = event
            else {
                unreachable!()
            };
            if crate::runtime::agent::completion::has_calls(&message) {
                return Ok(Event::Complete {
                    usage: message.usage.clone(),
                    message,
                    finish_reason,
                });
            }
            let saved = {
                let mut owner = completion.lock().expect("completion lock");
                if owner.as_ref().is_none_or(|state| !state.pending()) {
                    *owner = Some(crate::runtime::agent::completion::State::new(
                        message,
                        finish_reason,
                    ));
                }
                owner.clone().expect("actual Agent result")
            };
            let result = Box::pin(crate::runtime::agent::completion::agent(
                &hooks,
                saved,
                |saved| {
                    *completion.lock().expect("completion lock") = Some(saved);
                    Ok(())
                },
                &cancellation,
            ))
            .await?;
            if let (Some(evaluator), Some(input), Event::Complete { message, .. }) =
                (evaluator, input, &result)
            {
                let evaluation =
                    evaluator(input, Messages::new([message.clone()]), cancellation).await?;
                if !evaluation.passed {
                    let details = evaluation
                        .feedback
                        .and_then(|feedback| serde_json::to_string(&feedback).ok())
                        .unwrap_or_else(|| "final result was rejected".into());
                    return Err(
                        Error::new("EVALUATION_FAILED", "agent final result was rejected")
                            .with_details(details),
                    );
                }
            }
            Ok(result)
        })
    }
}

mod poll;
