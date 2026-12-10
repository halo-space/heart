//! Shared Agent run handle, state ownership and first-poll recovery.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures_core::Stream;
use serde_json::{Value, json};

use super::{State, checkpoint, identity, status::Status};
use crate::components::agent::{Initialize, Input, LiveState, Load, Run};
use crate::event::Event;
use crate::message::{Messages, Role};
use crate::{Cancellation, Error, ErrorCode};

impl<S, R> Run<S, R> {
    /// Build a run from a business stream. The callback begins on the first
    /// poll and receives the current input and previously completed messages.
    /// Runtime owns the State and records each completed message before delivery.
    pub fn new(
        cancellation: Cancellation,
        session_id: i64,
        chat_id: i64,
        input: Input,
        stream: bool,
        execute: impl FnOnce(Cancellation, Input, Messages) -> S + Send + 'static,
    ) -> Self {
        let input = identity::input(input, session_id, chat_id);
        let state = State {
            chat_id: Some(chat_id),
            r#type: "agent".into(),
            stream,
            metadata: input.metadata.clone().into_iter().collect(),
            ..Default::default()
        };
        let business_cancellation = cancellation.clone();
        let mut run = Self::initialize(state, move |_, _, _, state| {
            let messages = state
                .lock()
                .expect("Agent State lock poisoned")
                .as_ref()
                .map(|state| serde_json::from_value(state["messages"].clone()))
                .transpose()
                .expect("validated Agent messages")
                .unwrap_or_default();
            execute(business_cancellation, input, messages)
        });
        run.cancellation = Some(cancellation);
        run
    }

    /// The built-in runners publish their intermediate steps to this same
    /// State slot as the model and tool lifecycles advance.
    pub(super) fn initialize(
        state: State,
        initialize: impl FnOnce(bool, Option<Value>, Option<R>, LiveState) -> S + Send + 'static,
    ) -> Self {
        let state = serde_json::to_value(state).expect("Agent State serialization");
        Self {
            stream: None,
            initialize: Some(Box::new(initialize)),
            load: None,
            state: Arc::new(Mutex::new(Some(Arc::new(state)))),
            cancellation: None,
            cancellation_waiter: None,
            result: None,
            finished: false,
        }
    }

    pub(crate) fn load(&mut self, previous: Option<Value>, reply: Option<R>) -> Result<(), Error> {
        if self.initialize.is_none() || self.load.is_some() {
            return Err(Error::new(
                "CONFLICT",
                "Agent run must be loaded once before polling",
            ));
        }
        self.load = Some(Box::new(Load { previous, reply }));
        Ok(())
    }

    pub(crate) fn live_state(&self) -> LiveState {
        Arc::clone(&self.state)
    }

    /// Read the latest Runtime State owned by this run.
    pub fn state(&self) -> Result<State, Error> {
        let snapshot = self
            .state
            .lock()
            .map_err(|_| Error::new("CONFLICT", "Agent State lock poisoned"))?
            .clone()
            .ok_or_else(|| Error::new("CONFLICT", "Agent State is not available yet"))?;
        serde_json::from_value((*snapshot).clone())
            .map_err(|error| Error::new("INVALID_STATE", error.to_string()))
    }

    pub(crate) fn map<U>(self, map: impl FnOnce(Pin<Box<S>>) -> U + Send + 'static) -> Run<U, R>
    where
        S: 'static,
        R: 'static,
    {
        let (stream, initialize) = match (self.stream, self.initialize) {
            (Some(stream), _) => (Some(Box::pin(map(stream))), None),
            (_, Some(initialize)) => {
                let initialize: Initialize<U, R> =
                    Box::new(move |nested, previous, reply, state| {
                        map(Box::pin(initialize(nested, previous, reply, state)))
                    });
                (None, Some(initialize))
            }
            (None, None) => (None, None),
        };
        Run {
            stream,
            initialize,
            load: self.load,
            state: self.state,
            cancellation: self.cancellation,
            cancellation_waiter: self.cancellation_waiter,
            result: self.result,
            finished: self.finished,
        }
    }

    fn restore(&self, previous: Value) -> Result<Option<Result<Event, Error>>, Error> {
        let current = self.state()?;
        let metadata = current.metadata.into_iter().collect();
        if !checkpoint::identity_matches(&previous, &metadata) {
            return Err(Error::new(
                "CONFLICT",
                "checkpoint belongs to a different Agent identity",
            ));
        }
        serde_json::from_value::<State>(previous.clone())
            .map_err(|error| Error::new("INVALID_STATE", error.to_string()))?;
        let terminal = if previous["status"] == "cancelled" && previous["error"].is_object() {
            let error = serde_json::from_value(previous["error"].clone())
                .map_err(|error| Error::new("INVALID_STATE", error.to_string()))?;
            Some(Err(error))
        } else {
            checkpoint::terminal(&previous)?
        };
        let mut previous = previous;
        if terminal.is_none() {
            previous["status"] = json!(Status::Running);
        }
        *self.state.lock().expect("Agent State lock poisoned") = Some(Arc::new(previous));
        Ok(terminal)
    }

    /// Record business output before forwarding it. Model-backed runners
    /// already commit their individual model and tool stages in Runtime.
    fn record(&mut self, event: Option<&Result<Event, Error>>) {
        if matches!(event, Some(Ok(Event::Delta { .. }))) {
            return;
        }
        let mut state = self.state.lock().expect("Agent State lock poisoned");
        let state = Arc::make_mut(state.as_mut().expect("Agent State initialized"));
        match event {
            Some(Ok(Event::Complete {
                message,
                usage,
                finish_reason,
            })) => {
                let complete = crate::runtime::observation::original_message(message);
                state["messages"]
                    .as_array_mut()
                    .expect("Agent messages are a sequence")
                    .push(json!(complete));
                let call_usage = usage.as_ref().or_else(|| {
                    if message.role == Role::Assistant {
                        message.usage.as_ref()
                    } else {
                        None
                    }
                });
                if let Some(call_usage) = call_usage {
                    let previous = serde_json::from_value(state["usage"].clone())
                        .expect("validated Agent usage");
                    state["usage"] = json!(crate::model::token::merge(
                        previous,
                        Some(call_usage.clone())
                    ));
                }
                let result = || Event::Complete {
                    message: complete,
                    usage: call_usage.cloned(),
                    finish_reason: finish_reason.clone(),
                };
                if finish_reason.as_deref() == Some("cancelled") {
                    state["status"] = json!(Status::Cancelled);
                    checkpoint::record_result(state, &Ok(result()));
                } else if message.role == Role::Assistant || self.result.is_none() {
                    self.result = Some(result());
                }
            }
            Some(Err(error)) => {
                let status = match error.code {
                    ErrorCode::Waiting => Status::Waiting,
                    ErrorCode::Cancelled => Status::Cancelled,
                    _ => Status::Failed,
                };
                state["status"] = json!(status);
                if status != Status::Waiting {
                    state["error"] = json!(error);
                }
            }
            None => {
                if state["status"] == "running" {
                    state["status"] = json!(Status::Succeeded);
                    if let Some(result) = self.result.take() {
                        checkpoint::record_result(state, &Ok(result));
                    }
                }
            }
            Some(Ok(Event::Delta { .. })) => {}
        }
    }

    fn finish(&mut self) {
        self.finished = true;
        self.stream = None;
        self.initialize = None;
        self.load = None;
        self.cancellation_waiter = None;
        self.result = None;
    }
}

impl<S, R> Stream for Run<S, R>
where
    S: Stream<Item = Result<Event, Error>>,
{
    type Item = Result<Event, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        if let Some(cancellation) = &self.cancellation {
            if let Some(waiter) = &self.cancellation_waiter {
                waiter.update(cx.waker());
            } else {
                self.cancellation_waiter = Some(cancellation.register(cx.waker()));
            }
        }
        if let Some(cancellation) = &self.cancellation
            && let Err(error) = crate::cancellation::check(cancellation)
        {
            let event = Err(error);
            self.record(Some(&event));
            self.finish();
            return Poll::Ready(Some(event));
        }
        if let Some(initialize) = self.initialize.take() {
            let mut load = self.load.take();
            if self.cancellation.is_some()
                && let Some(previous) = load.as_mut().and_then(|load| load.previous.take())
            {
                match self.restore(previous) {
                    Ok(Some(event)) => {
                        self.finish();
                        return Poll::Ready(Some(event));
                    }
                    Err(error) => {
                        let event = Err(error);
                        self.record(Some(&event));
                        self.finish();
                        return Poll::Ready(Some(event));
                    }
                    Ok(None) => {}
                }
            }
            let stream = match load {
                Some(load) => initialize(true, load.previous, load.reply, self.live_state()),
                None => initialize(false, None, None, self.live_state()),
            };
            self.stream = Some(Box::pin(stream));
        }
        let event = self
            .stream
            .as_mut()
            .expect("Agent stream")
            .as_mut()
            .poll_next(cx);
        if self.cancellation.is_some()
            && let Poll::Ready(event) = &event
        {
            self.record(event.as_ref());
            if event.as_ref().is_none_or(Result::is_err)
                || matches!(
                    event,
                    Some(Ok(Event::Complete { finish_reason: Some(reason), .. }))
                        if reason == "cancelled"
                )
            {
                self.finish();
            }
            if matches!(event, Some(Ok(Event::Delta { .. })))
                && self
                    .state
                    .lock()
                    .expect("Agent State lock poisoned")
                    .as_ref()
                    .is_some_and(|state| state["stream"] == false)
            {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
        }
        event
    }
}
