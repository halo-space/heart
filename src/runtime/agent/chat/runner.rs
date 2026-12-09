//! Chat Agent stream execution and tool lifecycle.
//!
//! The parent module owns public construction and the Agent contract. This
//! module owns polling, model/provider transitions, tool batches, checkpoint
//! snapshots, and event closeout so those runtime concerns do not leak into
//! the public builder.

use super::*;

mod checkpoint;
mod events;
mod tools;

pub use events::Events;

use checkpoint::{checkpoint_future, checkpoint_state, waiting_checkpoint_state};
pub(crate) use checkpoint::{
    checkpoint_identity_matches, checkpoint_messages, checkpoint_pending_subagents,
    checkpoint_query, checkpoint_steps, is_waiting_snapshot,
};
use tools::decode_call;
#[doc(hidden)]
#[allow(unused_imports)]
pub(crate) use tools::execute_subagent;
pub(crate) use tools::execute_tool_batch;

pub(crate) type CompletionFuture =
    Pin<Box<dyn Future<Output = Result<Event, Error>> + Send + 'static>>;
pub(crate) type CheckpointFuture =
    Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'static>>;
pub(crate) type ProviderFuture<S> =
    Pin<Box<dyn Future<Output = Result<S, Error>> + Send + 'static>>;
pub(crate) type ToolBatch = (Vec<Message>, Option<crate::model::token::Usage>);
pub(crate) type ToolBatchFuture =
    Pin<Box<dyn Future<Output = Result<ToolBatch, Box<ToolBatchFailure>>> + Send + 'static>>;
pub(crate) type ProviderFactory<S> = Arc<
    dyn Fn(Messages, Cancellation, Arc<AtomicU64>, Arc<Mutex<Vec<Step>>>) -> ProviderFuture<S>
        + Send
        + Sync,
>;
pub(crate) type EvaluatorHandle =
    Arc<dyn Fn(Input, Messages, Cancellation) -> EvaluationFuture + Send + Sync>;
pub(crate) type EvaluationFuture =
    Pin<Box<dyn Future<Output = Result<Evaluation, Error>> + Send + 'static>>;
pub(crate) type CheckpointSave = Backend;

#[doc(hidden)]
pub struct ToolBatchConfig {
    pub interaction: Option<crate::runtime::reply::Handle>,
    pub relay: Option<crate::runtime::agent::subagent::Relay>,
    pub steps: Arc<Mutex<Vec<Step>>>,
    pub dispatch: Arc<Dispatch>,
    pub subagents: Vec<SubAgent>,
    pub access: Access,
    pub hooks: Middlewares,
    pub metadata: Map<String, Value>,
    pub cancellation: Cancellation,
    pub max_concurrency: usize,
    pub root: Root,
    pub id_fn: Option<crate::runtime::agent::identity::IdFn>,
    pub trace: TraceRoot,
}

// Private per-call dependencies; not a public Tool context or saved state.
struct ToolExecution {
    dispatch: Arc<Dispatch>,
    access: Access,
    hooks: Middlewares,
    metadata: Map<String, Value>,
    cancellation: Cancellation,
    steps: Arc<Mutex<Vec<Step>>>,
    interaction: Option<crate::runtime::reply::Handle>,
    id_fn: Option<crate::runtime::agent::identity::IdFn>,
    trace: TraceRoot,
}

pub(crate) struct EventsConfig<S> {
    pub(super) completion: Option<crate::runtime::agent::completion::State>,
    pub(super) interaction: Option<crate::runtime::reply::Handle>,
    pub(super) steps: Arc<Mutex<Vec<Step>>>,
    pub(super) provider_factory: ProviderFactory<S>,
    pub(super) dispatch: Option<Dispatch>,
    pub(super) subagents: Vec<SubAgent>,
    pub(super) access: Access,
    pub(super) evaluator: Option<EvaluatorHandle>,
    pub(super) checkpoint: Option<CheckpointSave>,
    pub(super) input: Input,
    pub(super) checkpoint_id: Option<(i64, i64)>,
    pub(super) metadata: Map<String, Value>,
    pub(super) messages: Messages,
    pub(super) max_concurrency: usize,
    pub(super) pending_subagents: std::collections::BTreeMap<String, PendingSubAgent>,
    pub(super) root: Root,
    pub(super) id_fn: Option<crate::runtime::agent::identity::IdFn>,
    pub(super) trace: TraceRoot,
    pub(super) rounds: Arc<AtomicUsize>,
    pub(super) max_iters: usize,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct PendingSubAgent {
    pub(super) index: usize,
    pub(super) call: Call,
}

#[derive(Debug)]
#[doc(hidden)]
pub struct ToolBatchFailure {
    pub error: Error,
    pub usage: Option<crate::model::token::Usage>,
}

pub(crate) async fn prepare_model(
    hooks: &Middlewares,
    steps: &Arc<Mutex<Vec<Step>>>,
    request: Request,
    cancellation: &Cancellation,
) -> Result<Request, Error> {
    let saved = crate::runtime::agent::model_steps::input(
        &mut steps.lock().expect("Model steps lock"),
        request,
    );
    Box::pin(crate::runtime::agent::lifecycle::model_prepare(
        hooks,
        saved,
        |saved| {
            let mut steps = steps.lock().expect("Model steps lock");
            let owner = steps
                .iter_mut()
                .find(|step| step.id == saved.id)
                .expect("actual Model input owner");
            *owner = saved;
            Ok(())
        },
        cancellation,
    ))
    .await
}

pub(crate) fn checkpoint_id(metadata: &Map<String, Value>) -> Result<(i64, i64), Error> {
    let session_id = metadata
        .get("session_id")
        .and_then(Value::as_i64)
        .filter(|value| *value > 0)
        .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "checkpoint requires session_id"))?;
    let chat_id = metadata
        .get("chat_id")
        .and_then(Value::as_i64)
        .filter(|value| *value > 0)
        .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "checkpoint requires chat_id"))?;
    Ok((session_id, chat_id))
}

#[doc(hidden)]
pub fn initial_messages(
    input: Input,
    system_prompt: Option<&str>,
    history: Vec<Message>,
) -> Messages {
    let mut messages = Vec::new();
    // Every model request starts with a system instruction. A builder may
    // omit a custom prompt, but the provider-facing Chat contract still
    // requires a system/user pair.
    let prompt = system_prompt
        .filter(|prompt| !prompt.trim().is_empty())
        .unwrap_or("You are a helpful assistant.");
    let mut message = Message::new(Role::System);
    message.parts.push(Part {
        r#type: "text".into(),
        data: part_data(serde_json::json!({ "value": prompt })),
        mime_type: None,
    });
    messages.push(message);
    messages.extend(history);
    messages.push(user_message(input));
    Messages::new(messages)
}

fn collect_delta(partial: &mut Message, delta: &Message) {
    if delta.usage.is_some() {
        partial.usage = delta.usage.clone();
    }
    for part in &delta.parts {
        let last = partial.parts.last_mut();
        if matches!(part.r#type.as_str(), "text" | "think")
            && let Some(last) = last
            && last.r#type == part.r#type
            && let (Some(left), Some(right)) = (
                last.data.get("value").and_then(serde_json::Value::as_str),
                part.data.get("value").and_then(serde_json::Value::as_str),
            )
        {
            let joined = format!("{left}{right}");
            last.data["value"] = serde_json::Value::String(joined);
        } else {
            partial.parts.push(part.clone());
        }
    }
    partial.values.extend(delta.values.clone());
    partial.metadata.extend(delta.metadata.clone());
}

pub(crate) fn estimate_output_tokens(message: &Message) -> u64 {
    crate::components::model::chat::estimate_tokens(
        message
            .parts
            .iter()
            .map(crate::components::model::chat::part_bytes)
            .sum(),
    )
}
