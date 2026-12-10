use std::sync::Arc;

use crate::components::message::{Message, Messages, Role};
use crate::components::model::chat::Request;
use crate::components::model::parts::{Part, object};

/// Application-provided clock used while assembling a model request.
pub(crate) type Source = Arc<dyn Fn() -> String + Send + Sync>;

pub(crate) fn default() -> Source {
    Arc::new(|| jiff::Zoned::now().to_string())
}

/// Add the current time to the initial system Message of one model request
/// without changing persisted state. The value is available to adapters and
/// model-facing instructions through `Message.values["system_time"]`.
pub(crate) fn apply(request: &mut Request, source: &Source) {
    let value = source();
    let part = Part {
        r#type: "text".into(),
        data: object(serde_json::json!({
            "value": format!("Current time: {value}"),
        })),
        mime_type: None,
    };
    if let Some(message) = request
        .messages
        .0
        .first_mut()
        .filter(|message| message.role == Role::System)
    {
        message.values.insert("system_time".into(), value.into());
        message.parts.push(part);
        return;
    }

    let mut message = Message::new(Role::System);
    message.values.insert("system_time".into(), value.into());
    message.parts.push(part);
    let mut messages = Vec::with_capacity(request.messages.0.len() + 1);
    messages.push(message);
    messages.extend(std::mem::take(&mut request.messages.0));
    request.messages = Messages::new(messages);
}
