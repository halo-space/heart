//! Shared projection from the Agent input envelope into a user Message.

use serde_json::{Map, Value};

use crate::{
    agent::{Input, Payload},
    components::message::{Message, Role},
    components::model::parts::Part,
};

/// Project one public Input envelope into one user Message.
///
/// JSON payloads are merged into `Message.values`, while all other payloads
/// remain ordered in `Message.parts`. This is the only runtime projection
/// used by Agent and Workflow public input boundaries.
pub(crate) fn message(input: Input) -> Result<Message, crate::Error> {
    message_with_reserved(input, None)
}

/// Project an envelope whose reserved field will be set by its runtime.
pub(crate) fn message_with_reserved(
    input: Input,
    reserved: Option<&str>,
) -> Result<Message, crate::Error> {
    if input.payload.is_empty() {
        return Err(crate::Error::new(
            "INVALID_ARGUMENTS",
            "input requires at least one payload",
        ));
    }
    // A tool-call payload is a provider-produced assistant turn. Workflow
    // Tool nodes can therefore be resumed through the same public Input
    // envelope without inventing a second message type. Ordinary payloads
    // remain user content.
    let role = if input
        .payload
        .iter()
        .any(|payload| payload.r#type == "tool_call")
    {
        Role::Assistant
    } else {
        Role::User
    };
    let mut parts = Vec::new();
    let mut values = Map::new();
    for payload in input.payload {
        if payload.r#type == "json" {
            let value = payload
                .data
                .get("value")
                .filter(|value| value.is_object())
                .cloned()
                .unwrap_or(payload.data);
            let object = value.as_object().ok_or_else(|| {
                crate::Error::new("INVALID_ARGUMENTS", "json payload must contain an object")
            })?;
            for (key, value) in object {
                if values.insert(key.clone(), value.clone()).is_some()
                    && reserved != Some(key.as_str())
                {
                    return Err(crate::Error::new(
                        "INVALID_ARGUMENTS",
                        format!("duplicate input field {key}"),
                    ));
                }
            }
            continue;
        }
        let data = match payload.data {
            Value::Object(object) => object,
            value => Map::from_iter([(String::from("value"), value)]),
        };
        parts.push(Part {
            r#type: payload.r#type,
            data,
            mime_type: payload.mime_type,
        });
    }
    if parts.is_empty() && values.is_empty() {
        return Err(crate::Error::new(
            "INVALID_ARGUMENTS",
            "input requires a non-empty payload",
        ));
    }
    Ok(Message {
        role,
        parts,
        values,
        metadata: input.metadata,
        usage: None,
    })
}

/// Convert one explicitly selected Message into the Agent input envelope.
///
/// This is intentionally a single-message projection. A complete `Messages`
/// context can contain history, tool results, and several user turns, so the
/// adapter never guesses which item should become the current Agent input.
pub(crate) fn from_message(message: &Message) -> Input {
    let mut payload: Vec<Payload> = message
        .parts
        .iter()
        .map(|part| Payload {
            r#type: part.r#type.clone(),
            data: serde_json::Value::Object(part.data.clone()),
            mime_type: part.mime_type.clone(),
        })
        .collect();
    if !message.values.is_empty() {
        payload.push(Payload {
            r#type: "json".into(),
            data: Value::Object(Map::from_iter([(
                "value".into(),
                Value::Object(message.values.clone()),
            )])),
            mime_type: None,
        });
    }
    Input {
        metadata: message.metadata.clone(),
        payload,
    }
}

pub(crate) fn user_message(input: Input) -> Message {
    let mut message = message(input).expect("validated user input");
    for key in ["chat_id", "node_id", "exec_id"] {
        message.metadata.remove(key);
    }
    message
}
