use super::*;

pub(crate) fn asr_body(
    config: &model::asr::Config,
    request: &model::asr::Request,
) -> Result<Value, Error> {
    request.validate()?;
    multimodal_body(
        &model::multimodal::Config::new(config.model_name.clone()).options(config.options.clone()),
        &model::multimodal::Request {
            messages: request.messages.clone(),
            stream: request.stream,
            options: request.options.clone(),
            ..model::multimodal::Request::default()
        },
    )
}

pub struct Asr {
    pub(super) connection: Connection,
    pub(super) config: model::asr::Config,
}

impl model::asr::Asr for Asr {
    type Stream = Events;

    async fn stream(&self, request: model::asr::Request) -> Result<Self::Stream, Error> {
        let stream = request.stream;
        let response = self
            .connection
            .post(asr_body(&self.config, &request)?, stream)
            .await?;
        let metadata = self.connection.metadata(&self.config.model_name);
        if stream {
            Ok(streamed_events(response, metadata, OutputKind::Asr))
        } else {
            complete_events(
                response.json().await.map_err(transport_error)?,
                metadata,
                OutputKind::Asr,
            )
        }
    }
}
