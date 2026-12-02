//! Harness context defaults and the per-request model adapter.
//!
//! Context construction stays separate from Runtime State. This module only
//! defines the default long-task instruction and the explicit override rule.

pub const DEFAULT_SYSTEM_PROMPT: &str = "You are a capable agent for multi-step tasks. Break substantial work into clear steps, use the available tools to gather evidence and make changes, verify important results, and report what is complete and what remains. Do not claim that an action succeeded unless its result confirms it.";

pub fn system_prompt(custom: Option<&str>) -> String {
    custom
        .filter(|prompt| !prompt.trim().is_empty())
        .unwrap_or(DEFAULT_SYSTEM_PROMPT)
        .to_owned()
}

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};

use crate::components::goal::Store;
use crate::components::message::{Message, Messages, Role};
use crate::components::model::Error;
use crate::components::model::chat::{Chat, Request};
use crate::components::model::content::part::{Part, object};
use futures_core::Stream as EventStream;
use serde_json::{Map, Value};

tokio::task_local! {
    static CHAT_ID: Option<i64>;
}

/// Run one Harness request with its chat identity available to the model
/// adapter. The identity remains in the public Input envelope and is not
/// copied into provider-facing Message metadata.
pub(crate) async fn with_chat_id<F, T>(chat_id: Option<i64>, future: F) -> T
where
    F: std::future::Future<Output = T>,
{
    CHAT_ID.scope(chat_id, future).await
}

/// Read the Harness routing identity without silently discarding malformed
/// metadata. A missing identity remains valid for an ordinary Harness run,
/// while a configured Goal requires a chat id because it is the lookup key for
/// the per-chat durable context.
pub(crate) fn chat_id(metadata: &Map<String, Value>, required: bool) -> Result<Option<i64>, Error> {
    match metadata.get("chat_id") {
        None if required => Err(Error::new(
            "INVALID_ARGUMENTS",
            "Harness Goal requires chat_id",
        )),
        None => Ok(None),
        Some(value) => value
            .as_i64()
            .filter(|id| *id > 0)
            .map(Some)
            .ok_or_else(|| {
                Error::new(
                    "INVALID_ARGUMENTS",
                    "Harness chat_id must be a positive i64",
                )
            }),
    }
}

/// Keeps the Harness chat identity available while the returned Agent stream
/// is being polled. Agent `run` returns before the first model request is
/// necessarily polled, so scoping only the `run` future would lose the id.
#[doc(hidden)]
pub struct Stream<S> {
    inner: Pin<Box<S>>,
    chat_id: Option<i64>,
}

impl<S> Stream<S> {
    pub(crate) fn new(inner: S, chat_id: Option<i64>) -> Self {
        Self {
            inner: Box::pin(inner),
            chat_id,
        }
    }
}

impl<S> EventStream for Stream<S>
where
    S: EventStream,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = unsafe { self.get_unchecked_mut() };
        let mut inner = this.inner.as_mut();
        let chat_id = this.chat_id;
        let mut scoped = Box::pin(CHAT_ID.scope(
            chat_id,
            futures_util::future::poll_fn(|cx| inner.as_mut().poll_next(cx)),
        ));
        std::future::Future::poll(scoped.as_mut(), cx)
    }
}

/// Chat adapter that refreshes Harness context immediately before each model
/// request. Runtime continues to use only the ordinary `Chat` contract.
#[doc(hidden)]
pub struct ContextChat<M> {
    model: M,
    goal: Arc<Mutex<Option<Arc<dyn Store>>>>,
}

impl<M> ContextChat<M> {
    pub(crate) fn new(model: M, goal: Arc<Mutex<Option<Arc<dyn Store>>>>) -> Self {
        Self { model, goal }
    }
}

impl<M> Chat for ContextChat<M>
where
    M: Chat,
{
    type Stream = M::Stream;

    fn context_limit(&self) -> Option<u64> {
        self.model.context_limit()
    }

    async fn stream(&self, mut request: Request) -> Result<Self::Stream, Error> {
        let goal = self
            .goal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let cancellation = crate::cancellation::current().unwrap_or_default();
        if let Some(goal) = goal
            && let Some(state) = goal.load(&cancellation).await?
        {
            let chat_id = CHAT_ID.try_with(|value| *value).ok().flatten();
            if let Some(chat_id) = chat_id
                && let Some(context) = state.context(chat_id)?
            {
                let mut context_message = Message::new(Role::System);
                context_message.content.push(Part {
                    r#type: "text".into(),
                    data: object(serde_json::json!({"value": context})),
                    mime_type: None,
                });
                insert_context(&mut request.messages, context_message);
            }
        }
        self.model.stream(request).await
    }
}

/// Keep fixed system/developer instructions first, then place the latest
/// Harness context before history and user input. This prevents durable state
/// from accidentally becoming the highest-priority instruction.
fn insert_context(messages: &mut Messages, context: Message) {
    let index = messages
        .0
        .iter()
        .take_while(|message| matches!(message.role, Role::System | Role::Developer))
        .count();
    messages.0.insert(index, context);
}

#[cfg(test)]
#[path = "../../tests/unit/embedded/src_harness_context_tests.rs"]
mod tests;
