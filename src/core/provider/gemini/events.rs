use std::pin::Pin;
use std::task::{Context, Poll};

use eventsource_stream::{EventStreamError, Eventsource};
use futures_core::Stream;
use futures_util::{StreamExt, stream};
use serde_json::{Map, Value, json};

use crate::event::Event;
use crate::message::{Message, Role};
use crate::model::{content::part::Part, token::Usage};

use super::{Error, transport_error};

#[derive(Clone, Copy)]
pub(crate) enum OutputKind {
    Tts,
    Chat,
    Multimodal,
    Asr,
}

pub struct Events {
    inner: Pin<Box<dyn Stream<Item = Result<Event, Error>> + Send>>,
}

impl Stream for Events {
    type Item = Result<Event, Error>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().inner.as_mut().poll_next(context)
    }
}

pub(crate) fn complete_events(
    value: Value,
    mut metadata: Map<String, Value>,
    kind: OutputKind,
) -> Result<Events, Error> {
    let (message, usage) = output_message(&value, kind)?;
    if let Some(turn_id) = value.get("id").and_then(Value::as_str) {
        metadata.insert("turn_id".into(), Value::String(turn_id.into()));
    }
    let finish_reason = value
        .get("status")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let mut complete = message;
    complete.metadata.extend(metadata);
    Ok(Events {
        inner: Box::pin(stream::iter([Ok(Event::Complete {
            message: complete,
            usage,
            finish_reason,
        })])),
    })
}

struct StreamState {
    wire: Pin<Box<dyn Stream<Item = Result<String, Error>> + Send>>,
    message: Message,
    metadata: Map<String, Value>,
    kind: OutputKind,
    completed: bool,
}

pub(crate) fn streamed_events(
    response: reqwest::Response,
    metadata: Map<String, Value>,
    kind: OutputKind,
) -> Events {
    let wire = response.bytes_stream().eventsource().map(|event| {
        event.map(|event| event.data).map_err(|error| match error {
            EventStreamError::Transport(error) => transport_error(error),
            _ => Error::new("INVALID_RESPONSE", "invalid Gemini SSE framing"),
        })
    });
    let state = StreamState {
        wire: Box::pin(wire),
        message: Message::new(Role::Assistant),
        metadata,
        kind,
        completed: false,
    };
    Events {
        inner: Box::pin(stream::unfold(state, next_stream_event).fuse()),
    }
}

async fn next_stream_event(mut state: StreamState) -> Option<(Result<Event, Error>, StreamState)> {
    while let Some(item) = state.wire.next().await {
        let data = match item {
            Ok(data) if data.trim().is_empty() => continue,
            Ok(data) => data,
            Err(error) => return Some((Err(error), state)),
        };
        let value: Value = match serde_json::from_str(&data) {
            Ok(value) => value,
            Err(_) => {
                return Some((
                    Err(Error::new("INVALID_RESPONSE", "invalid Gemini SSE JSON")),
                    state,
                ));
            }
        };
        let event_type = value
            .get("event_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        if event_type == "step.delta" {
            match delta_part(value.get("delta"), state.kind) {
                Ok(Some(part)) => {
                    state.message.content.push(part.clone());
                    let mut delta = Message::new(Role::Assistant);
                    delta.content.push(part);
                    return Some((Ok(Event::Delta { message: delta }), state));
                }
                Ok(None) => {}
                Err(error) => return Some((Err(error), state)),
            }
            continue;
        }
        if event_type == "interaction.completed" {
            state.completed = true;
            if let Some(turn_id) = value
                .get("interaction")
                .and_then(|interaction| interaction.get("id"))
                .and_then(Value::as_str)
                .or_else(|| value.get("id").and_then(Value::as_str))
            {
                state
                    .metadata
                    .insert("turn_id".into(), Value::String(turn_id.into()));
            }
            let usage = value.get("interaction").and_then(parse_usage);
            state.message.metadata.extend(state.metadata.clone());
            return Some((
                Ok(Event::Complete {
                    message: state.message.clone(),
                    usage,
                    finish_reason: Some("completed".into()),
                }),
                state,
            ));
        }
    }
    if !state.completed {
        state.message.metadata.extend(state.metadata.clone());
        state.completed = true;
        return Some((
            Ok(Event::Complete {
                message: state.message.clone(),
                usage: None,
                finish_reason: Some("stop".into()),
            }),
            state,
        ));
    }
    None
}

fn output_message(value: &Value, kind: OutputKind) -> Result<(Message, Option<Usage>), Error> {
    let mut message = Message::new(Role::Assistant);
    let steps = value
        .get("steps")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::new("INVALID_RESPONSE", "Gemini response has no steps"))?;
    for step in steps {
        if let Some(content) = step.get("content").and_then(Value::as_array) {
            for item in content {
                if let Some(part) = output_part(item, kind)? {
                    message.content.push(part);
                }
            }
        }
    }
    if message.content.is_empty() {
        return Err(Error::new(
            "INVALID_RESPONSE",
            "Gemini response has no output",
        ));
    }
    Ok((message, value.get("usage").and_then(parse_usage)))
}

pub(crate) fn output_part(value: &Value, output_kind: OutputKind) -> Result<Option<Part>, Error> {
    let Some(part_kind) = value.get("type").and_then(Value::as_str) else {
        return Ok(None);
    };
    match part_kind {
        "text"
            if matches!(
                output_kind,
                OutputKind::Chat | OutputKind::Multimodal | OutputKind::Asr
            ) =>
        {
            Ok(Some(Part {
                r#type: "text".into(),
                data: object(json!({
                    "value": value.get("text").ok_or_else(|| {
                        Error::new("INVALID_RESPONSE", "Gemini text output has no text")
                    })?
                })),
                mime_type: None,
            }))
        }
        "audio" => {
            let data = value
                .get("data")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::new("INVALID_RESPONSE", "Gemini audio output has no data"))?;
            let mime = value
                .get("mime_type")
                .and_then(Value::as_str)
                .unwrap_or("audio/wav");
            Ok(Some(media_part(part_kind, data, mime)))
        }
        "image" | "video" | "file" => Err(Error::new(
            "UNSUPPORTED",
            "Gemini output media type is outside the current V3 scope",
        )),
        _ => Ok(None),
    }
}

fn delta_part(value: Option<&Value>, kind: OutputKind) -> Result<Option<Part>, Error> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(part_kind) = value.get("type").and_then(Value::as_str) else {
        return Ok(None);
    };
    match part_kind {
        "text"
            if matches!(
                kind,
                OutputKind::Chat | OutputKind::Multimodal | OutputKind::Asr
            ) =>
        {
            Ok(Some(Part {
                r#type: "text".into(),
                data: object(json!({
                    "value": value.get("text").ok_or_else(|| {
                        Error::new("INVALID_RESPONSE", "Gemini text output has no text")
                    })?
                })),
                mime_type: None,
            }))
        }
        "audio" => {
            let data = value
                .get("data")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::new("INVALID_RESPONSE", "Gemini audio output has no data"))?;
            let mime = value
                .get("mime_type")
                .and_then(Value::as_str)
                .unwrap_or("audio/wav");
            Ok(Some(media_part(part_kind, data, mime)))
        }
        "image" | "video" | "file" => Err(Error::new(
            "UNSUPPORTED",
            "Gemini output media type is outside the current V3 scope",
        )),
        _ => Ok(None),
    }
}

fn media_part(kind: &str, data: &str, mime: &str) -> Part {
    Part {
        r#type: kind.into(),
        data: object(json!({
            "source": {
                "kind": "base64",
                "value": data,
            },
        })),
        mime_type: Some(mime.to_owned()),
    }
}

fn parse_usage(value: &Value) -> Option<Usage> {
    let usage = value.get("usage")?;
    Some(Usage {
        input: usage
            .get("total_input_tokens")
            .or_else(|| usage.get("prompt_token_count"))
            .and_then(Value::as_u64),
        output: usage
            .get("total_output_tokens")
            .or_else(|| usage.get("candidates_token_count"))
            .and_then(Value::as_u64),
        total: usage.get("total_tokens").and_then(Value::as_u64),
        input_details: None,
        output_details: None,
        details: Map::new(),
    })
}

pub(crate) fn object(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

pub(crate) fn merge_options(
    config: &Map<String, Value>,
    request: &Map<String, Value>,
) -> Map<String, Value> {
    let mut merged = config.clone();
    merged.extend(request.clone());
    merged
}
