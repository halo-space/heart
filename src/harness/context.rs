//! Harness context defaults and the per-request model adapter.
//!
//! The adapter is intentionally crate-private. Harness exposes the ordinary
//! Agent contract while keeping goal loading and task-local chat identity
//! inside the preset implementation.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};

use crate::components::event::Event;
use crate::components::goal::Store;
use crate::components::message::{Message, Messages, Role};
use crate::components::model::Error;
use crate::components::model::chat::{Chat as ChatModel, Request};
use crate::components::model::parts::{Part, object};
use futures_core::Stream as EventStream;

pub const DEFAULT_SYSTEM_PROMPT: &str = "You are a capable agent for multi-step tasks. Break substantial work into clear steps, use the available tools to gather evidence and make changes, verify important results, and report what is complete and what remains. Do not claim that an action succeeded unless its result confirms it.";

pub fn system_prompt(custom: Option<&str>) -> String {
    custom
        .filter(|prompt| !prompt.trim().is_empty())
        .unwrap_or(DEFAULT_SYSTEM_PROMPT)
        .to_owned()
}

tokio::task_local! {
    static CHAT_ID: Option<i64>;
}

#[allow(dead_code)]
pub(crate) async fn with_chat_id<F, T>(chat_id: Option<i64>, future: F) -> T
where
    F: Future<Output = T>,
{
    CHAT_ID.scope(chat_id, future).await
}

type BoxStream = Pin<Box<dyn EventStream<Item = Result<Event, Error>> + Send + 'static>>;
type StreamFuture = Pin<Box<dyn Future<Output = Result<BoxStream, Error>> + Send + 'static>>;

/// Keeps the Harness chat identity available while the returned Agent stream
/// is being polled. Agent `run` returns before the first model request is
/// necessarily polled, so scoping only the `run` future would lose the id.
pub(crate) struct Stream {
    inner: BoxStream,
    chat_id: Option<i64>,
}

impl Stream {
    pub(crate) fn new(inner: BoxStream, chat_id: Option<i64>) -> Self {
        Self { inner, chat_id }
    }
}

impl EventStream for Stream {
    type Item = Result<Event, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let chat_id = self.chat_id;
        let mut scoped = Box::pin(CHAT_ID.scope(
            chat_id,
            futures_util::future::poll_fn(|cx| self.inner.as_mut().poll_next(cx)),
        ));
        Future::poll(scoped.as_mut(), cx)
    }
}

/// Chat adapter that refreshes Harness context immediately before each model
/// request. The concrete provider stays behind this erased Chat contract.
pub(crate) struct ContextChat {
    stream: Arc<dyn Fn(Request) -> StreamFuture + Send + Sync>,
    context_limit: Option<u64>,
    goal: Arc<Mutex<Option<Arc<dyn Store>>>>,
}

impl ContextChat {
    pub(crate) fn new<M>(model: M, goal: Arc<Mutex<Option<Arc<dyn Store>>>>) -> Self
    where
        M: ChatModel + 'static,
    {
        let context_limit = model.context_limit();
        let model = Arc::new(model);
        let stream = Arc::new(move |request: Request| {
            let model = Arc::clone(&model);
            Box::pin(async move {
                let stream = model.stream(request).await?;
                Ok(Box::pin(stream) as BoxStream)
            }) as StreamFuture
        });
        Self {
            stream,
            context_limit,
            goal,
        }
    }
}

impl ChatModel for ContextChat {
    type Stream = Stream;

    fn context_limit(&self) -> Option<u64> {
        self.context_limit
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
                context_message.parts.push(Part {
                    r#type: "text".into(),
                    data: object(serde_json::json!({"value": context})),
                    mime_type: None,
                });
                insert_context(&mut request.messages, context_message);
            }
        }
        let chat_id = CHAT_ID.try_with(|value| *value).ok().flatten();
        let stream = (self.stream)(request).await?;
        Ok(Stream::new(stream, chat_id))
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
