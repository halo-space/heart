use super::*;

pub(crate) fn text_part(part: &Part) -> Result<String, Error> {
    part.data
        .get("value")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "text part value is required"))
}

pub(crate) fn messages_to_input(messages: &Messages) -> Result<Value, Error> {
    if messages.is_empty() {
        return Err(Error::new("INVALID_ARGUMENTS", "model messages are empty"));
    }
    let mut input = Vec::new();
    for message in messages.as_slice() {
        let call_id = message
            .metadata
            .get("call_id")
            .or_else(|| message.values.get("call_id"))
            .and_then(Value::as_str);
        let name = message
            .metadata
            .get("name")
            .or_else(|| message.values.get("name"))
            .and_then(Value::as_str);
        if matches!(message.role, Role::Tool)
            || (message.role == Role::Function && call_id.is_some())
        {
            let call_id = call_id
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| {
                    Error::new("INVALID_ARGUMENTS", "function result call_id is missing")
                })?;
            let name = name
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| {
                    Error::new("INVALID_ARGUMENTS", "function result name is missing")
                })?;
            let result = message
                .content
                .iter()
                .map(part_to_input)
                .collect::<Result<Vec<_>, _>>()?;
            input.push(json!({
                "type": "function_result",
                "name": name,
                "call_id": call_id,
                "result": result
            }));
            continue;
        }
        for part in &message.content {
            if part.r#type == "tool_call" && message.role == Role::Assistant {
                let call_id = part
                    .data
                    .get("call_id")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new("INVALID_ARGUMENTS", "function call_id is missing")
                    })?;
                let name = part
                    .data
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "function name is missing"))?;
                let arguments = part
                    .data
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                input.push(json!({
                    "type": "function_call",
                    "name": name,
                    "call_id": call_id,
                    "arguments": arguments
                }));
            } else {
                input.push(part_to_input(part)?);
            }
        }
    }
    if input.is_empty() {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "model messages have no content",
        ));
    }
    Ok(Value::Array(input))
}

pub(crate) fn last_turn_id(messages: &Messages) -> Option<&str> {
    messages.as_slice().iter().rev().find_map(|message| {
        message
            .metadata
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
    })
}

pub(crate) fn part_to_input(part: &Part) -> Result<Value, Error> {
    match part.r#type.as_str() {
        "text" => Ok(json!({"type":"text", "text": text_part(part)?})),
        "image" | "audio" | "video" | "file" => {
            let source = part
                .data
                .get("source")
                .and_then(Value::as_object)
                .ok_or_else(|| Error::new("INVALID_ARGUMENTS", "media source is required"))?;
            let kind = source.get("kind").and_then(Value::as_str).unwrap_or("");
            let value = source.get("value").and_then(Value::as_str).unwrap_or("");
            let mime = part.mime_type.as_deref().ok_or_else(|| {
                Error::new(
                    "INVALID_ARGUMENTS",
                    format!("{} part requires mime_type", part.r#type),
                )
            })?;
            if value.trim().is_empty() {
                return Err(Error::new(
                    "INVALID_ARGUMENTS",
                    "media source value is empty",
                ));
            }
            let wire_type = if part.r#type == "file" {
                "document"
            } else {
                part.r#type.as_str()
            };
            match kind {
                "url" => Ok(json!({"type":wire_type,"uri":value,"mime_type":mime})),
                "base64" => Ok(json!({"type":wire_type,"data":value,"mime_type":mime})),
                "id" => Err(Error::new(
                    "UNSUPPORTED",
                    "Gemini media id sources require application resolution",
                )),
                _ => Err(Error::new(
                    "INVALID_ARGUMENTS",
                    "media source kind is invalid",
                )),
            }
        }
        _ => Err(Error::new(
            "UNSUPPORTED",
            "Gemini does not support this content part",
        )),
    }
}

pub(crate) fn multimodal_body(
    config: &model::multimodal::Config,
    request: &model::multimodal::Request,
) -> Result<Value, Error> {
    request.validate()?;
    validate_modalities(&request.modalities)?;
    let options = merge_options(&config.options, &request.options);
    let mut body = Value::Object(options);
    body["model"] = Value::String(config.model_name.clone());
    body["input"] = messages_to_input(&request.messages)?;
    body["stream"] = Value::Bool(request.stream);
    if let Some(turn_id) = last_turn_id(&request.messages) {
        body["previous_interaction_id"] = Value::String(turn_id.into());
    }
    if !request.modalities.is_empty() {
        body["modalities"] = Value::Array(
            request
                .modalities
                .iter()
                .cloned()
                .map(Value::String)
                .collect(),
        );
    }
    if let Some(format) = &request.response_format {
        body["response_format"] = match format {
            model::multimodal::ResponseFormat::JsonObject => {
                json!({"type":"text","mime_type":"application/json"})
            }
            model::multimodal::ResponseFormat::JsonSchema { schema, .. } => json!({
                "type":"text",
                "mime_type":"application/json",
                "schema":schema
            }),
        };
    }
    if !request.tools.is_empty() {
        body["tools"] = Value::Array(
            request
                .tools
                .iter()
                .map(|tool| {
                    json!({
                        "type":"function",
                        "name":tool.name,
                        "description":tool.description,
                        "parameters":tool.parameters
                    })
                })
                .collect(),
        );
    }
    Ok(body)
}

fn validate_modalities(modalities: &[String]) -> Result<(), Error> {
    if let Some(value) = modalities
        .iter()
        .find(|value| !matches!(value.as_str(), "text" | "audio"))
    {
        return Err(Error::new(
            "UNSUPPORTED",
            format!("Gemini output modality is not supported in the current V3 scope: {value}"),
        ));
    }
    Ok(())
}

pub struct Multimodal {
    pub(super) connection: Connection,
    pub(super) config: model::multimodal::Config,
}

impl model::multimodal::Multimodal for Multimodal {
    type Stream = Events;

    async fn stream(&self, request: model::multimodal::Request) -> Result<Self::Stream, Error> {
        let stream = request.stream;
        let response = self
            .connection
            .post(multimodal_body(&self.config, &request)?, stream)
            .await?;
        let metadata = self.connection.metadata(&self.config.model_name);
        if stream {
            Ok(streamed_events(response, metadata, OutputKind::Multimodal))
        } else {
            complete_events(
                response.json().await.map_err(transport_error)?,
                metadata,
                OutputKind::Multimodal,
            )
        }
    }
}
