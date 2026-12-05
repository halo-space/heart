use super::*;

pub(crate) fn chat_body(
    config: &model::chat::Config,
    request: &model::chat::Request,
) -> Result<Value, Error> {
    request.validate()?;
    if matches!(
        request.tool_choice,
        Some(model::chat::ToolChoice::Required | model::chat::ToolChoice::Named { .. })
    ) {
        return Err(Error::new(
            "UNSUPPORTED",
            "Gemini Chat does not support required or named tool choice in this adapter",
        ));
    }
    let multimodal = model::multimodal::Request {
        messages: request.messages.clone(),
        tools: request.tools.clone(),
        tool_choice: request.tool_choice.clone().map(|choice| match choice {
            model::chat::ToolChoice::None => model::multimodal::ToolChoice::None,
            model::chat::ToolChoice::Auto => model::multimodal::ToolChoice::Auto,
            model::chat::ToolChoice::Required => model::multimodal::ToolChoice::Required,
            model::chat::ToolChoice::Named { name } => {
                model::multimodal::ToolChoice::Named { name }
            }
        }),
        stream: request.stream,
        temperature: request.temperature,
        max_tokens: request.max_tokens,
        top_p: request.top_p,
        stop: request.stop.clone(),
        modalities: Vec::new(),
        response_format: request.response_format.clone().map(|format| match format {
            model::chat::ResponseFormat::JsonObject => {
                model::multimodal::ResponseFormat::JsonObject
            }
            model::chat::ResponseFormat::JsonSchema {
                name,
                schema,
                strict,
            } => model::multimodal::ResponseFormat::JsonSchema {
                name,
                schema,
                strict,
            },
        }),
        options: request.options.clone(),
    };
    let mut body = multimodal_body(
        &model::multimodal::Config {
            model_name: config.model_name.clone(),
            context_limit: config.context_limit,
            options: config.options.clone(),
        },
        &multimodal,
    )?;
    if request.temperature.is_some()
        || request.max_tokens.is_some()
        || request.top_p.is_some()
        || request.stop.is_some()
    {
        let generation = body
            .as_object_mut()
            .expect("Gemini request body is an object")
            .entry("generation_config")
            .or_insert_with(|| json!({}));
        let generation = generation.as_object_mut().ok_or_else(|| {
            Error::new("INVALID_ARGUMENTS", "generation_config must be an object")
        })?;
        if let Some(value) = request.temperature {
            generation.insert("temperature".into(), json!(value));
        }
        if let Some(value) = request.max_tokens {
            generation.insert("max_output_tokens".into(), json!(value));
        }
        if let Some(value) = request.top_p {
            generation.insert("top_p".into(), json!(value));
        }
        if let Some(value) = &request.stop {
            generation.insert("stop_sequences".into(), json!(value));
        }
    }
    Ok(body)
}

pub struct Chat {
    pub(super) connection: Connection,
    pub(super) config: model::chat::Config,
}

impl model::chat::Chat for Chat {
    type Stream = Events;

    fn context_limit(&self) -> Option<u64> {
        self.config.context_limit.filter(|limit| *limit > 0)
    }

    async fn stream(&self, request: model::chat::Request) -> Result<Self::Stream, Error> {
        let stream = request.stream;
        let response = self
            .connection
            .post(chat_body(&self.config, &request)?, stream)
            .await?;
        let metadata = self.connection.metadata(&self.config.model_name);
        if stream {
            Ok(streamed_events(response, metadata, OutputKind::Chat))
        } else {
            complete_events(
                response.json().await.map_err(transport_error)?,
                metadata,
                OutputKind::Chat,
            )
        }
    }
}
