use super::*;

pub(crate) fn tts_body(
    config: &model::tts::Config,
    request: &model::tts::Request,
) -> Result<Value, Error> {
    request.validate()?;
    let mut text = String::new();
    for message in request.messages.as_slice() {
        for part in &message.content {
            if part.r#type == "text" {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(&text_part(part)?);
            }
        }
    }
    if text.trim().is_empty() {
        return Err(Error::new("INVALID_ARGUMENTS", "tts text is empty"));
    }
    let options = merge_options(&config.options, &request.options);
    let mut body = Value::Object(options);
    body["model"] = Value::String(config.model_name.clone());
    body["input"] = json!([{"type":"user_input","content":[{"type":"text","text":text}]}]);
    body["response_format"] = json!({
        "type": "audio",
        "mime_type": request.format.as_deref().unwrap_or("audio/wav")
    });
    body["generation_config"] = json!({
        "speech_config": [{"voice": request.voice.as_deref().unwrap_or("Kore")}]
    });
    // The Interactions API defaults to unary responses. Only send `stream`
    // when the caller explicitly requests SSE, matching the documented REST
    // shape and avoiding an unnecessary false-valued field for TTS.
    if request.stream {
        body["stream"] = Value::Bool(true);
    }
    Ok(body)
}

pub struct Tts {
    pub(super) connection: Connection,
    pub(super) config: model::tts::Config,
}

impl model::tts::Tts for Tts {
    type Stream = Events;

    async fn stream(&self, request: model::tts::Request) -> Result<Self::Stream, Error> {
        let stream = request.stream;
        let response = self
            .connection
            .post(tts_body(&self.config, &request)?, stream)
            .await?;
        let metadata = self.connection.metadata(&self.config.model_name);
        if stream {
            Ok(streamed_events(response, metadata, OutputKind::Tts))
        } else {
            complete_events(
                response.json().await.map_err(transport_error)?,
                metadata,
                OutputKind::Tts,
            )
        }
    }
}
