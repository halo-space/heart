//! Gemini provider implementations for the shared model contracts.
//!
//! HTTP setup remains in this module. Capability-specific request encoding and
//! model adapters live in the child modules so each provider surface has one
//! responsibility while preserving the original public paths.

use std::fmt;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;
#[allow(unused_imports)]
use serde_json::{Map, Value, json};

#[allow(unused_imports)]
pub(crate) use crate::event::Event;
#[allow(unused_imports)]
pub(crate) use crate::message::{Message, Messages, Role};
#[allow(unused_imports)]
pub(crate) use crate::model::{self, content::part::Part, token::Usage};

type Error = model::Error;

#[derive(Clone, Deserialize)]
pub struct Config {
    pub provider_id: i64,
    pub provider_name: String,
    pub base_url: String,
    pub api_key: String,
    /// Total HTTP request timeout, in seconds.
    pub timeout: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            provider_id: 0,
            provider_name: "gemini".into(),
            base_url: "https://generativelanguage.googleapis.com/v1beta".into(),
            api_key: String::new(),
            timeout: 120,
        }
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("provider_id", &self.provider_id)
            .field("provider_name", &self.provider_name)
            .field("api_key", &"[redacted]")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Gemini {
    connection: Connection,
}

impl Gemini {
    pub fn builder() -> Builder {
        Builder {
            config: Config::default(),
        }
    }

    pub fn new(config: Config) -> Result<Self, Error> {
        Ok(Self {
            connection: Connection::new(config)?,
        })
    }

    pub fn tts(&self, config: model::tts::Config) -> Result<tts::Tts, Error> {
        validate_model(&config.model_name)?;
        Ok(tts::Tts {
            connection: self.connection.clone(),
            config,
        })
    }

    /// Build an ASR adapter backed by Gemini's audio-capable model input.
    pub fn asr(&self, config: model::asr::Config) -> Result<asr::Asr, Error> {
        validate_model(&config.model_name)?;
        Ok(asr::Asr {
            connection: self.connection.clone(),
            config,
        })
    }

    pub fn chat(&self, config: model::chat::Config) -> Result<chat::Chat, Error> {
        validate_model(&config.model_name)?;
        Ok(chat::Chat {
            connection: self.connection.clone(),
            config,
        })
    }

    pub fn multimodal(
        &self,
        config: model::multimodal::Config,
    ) -> Result<multimodal::Multimodal, Error> {
        validate_model(&config.model_name)?;
        Ok(multimodal::Multimodal {
            connection: self.connection.clone(),
            config,
        })
    }
}

pub struct Builder {
    config: Config,
}

impl Builder {
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.config.base_url = base_url.into();
        self
    }

    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.config.api_key = api_key.into();
        self
    }

    pub fn timeout(mut self, timeout: u64) -> Self {
        self.config.timeout = timeout;
        self
    }

    pub fn build(self) -> Result<Gemini, Error> {
        Gemini::new(self.config)
    }
}

#[derive(Clone)]
struct Connection {
    client: reqwest::Client,
    base_url: String,
    provider_id: i64,
}

impl Connection {
    fn new(config: Config) -> Result<Self, Error> {
        if config.provider_name != "gemini" || config.timeout == 0 {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "provider name or timeout is invalid",
            ));
        }
        let url = reqwest::Url::parse(&config.base_url)
            .map_err(|_| Error::new("INVALID_ARGUMENTS", "invalid provider base URL"))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::new(
                "INVALID_ARGUMENTS",
                "provider URL must be HTTP(S) without credentials, query or fragment",
            ));
        }
        if config.api_key.trim().is_empty() {
            return Err(Error::new("AUTHENTICATION", "provider API key is required"));
        }

        let mut key = HeaderValue::from_str(&config.api_key)
            .map_err(|_| Error::new("AUTHENTICATION", "provider API key is invalid"))?;
        key.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(HeaderName::from_static("x-goog-api-key"), key);
        headers.insert(
            HeaderName::from_static("api-revision"),
            HeaderValue::from_static("2026-05-20"),
        );
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(config.timeout))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::new("TRANSPORT", "provider HTTP client initialization failed"))?;

        Ok(Self {
            client,
            base_url: url.as_str().trim_end_matches('/').into(),
            provider_id: config.provider_id,
        })
    }

    async fn post(&self, body: Value, stream: bool) -> Result<reqwest::Response, Error> {
        let endpoint = if stream {
            "/interactions?alt=sse"
        } else {
            "/interactions"
        };
        let request = self
            .client
            .post(format!("{}{endpoint}", self.base_url))
            .json(&body);
        let response = request.send().await.map_err(transport_error)?;
        if response.status().is_success() {
            Ok(response)
        } else {
            let status = response.status().as_u16();
            let value = response.json::<Value>().await.unwrap_or(Value::Null);
            Err(api_error(status, &value))
        }
    }

    fn metadata(&self, model_name: &str) -> Map<String, Value> {
        Map::from_iter([
            ("provider_id".into(), self.provider_id.into()),
            ("provider_name".into(), "gemini".into()),
            ("model_name".into(), model_name.into()),
        ])
    }
}

fn validate_model(model_name: &str) -> Result<(), Error> {
    if model_name.trim().is_empty() {
        Err(Error::new("INVALID_ARGUMENTS", "model name is empty"))
    } else {
        Ok(())
    }
}

pub(crate) fn transport_error(error: reqwest::Error) -> Error {
    if error.is_timeout() {
        Error::new("TIMEOUT", "provider request timed out")
    } else if error.is_decode() {
        Error::new("INVALID_RESPONSE", "provider response cannot be decoded")
    } else {
        Error::new("TRANSPORT", "provider HTTP transport failed")
    }
}

fn api_error(status: u16, body: &Value) -> Error {
    let provider_status = body
        .pointer("/error/status")
        .and_then(Value::as_str)
        .unwrap_or("");
    let code = match provider_status {
        "UNAUTHENTICATED" => "AUTHENTICATION",
        "PERMISSION_DENIED" => "PERMISSION_DENIED",
        "RESOURCE_EXHAUSTED" => "RATE_LIMITED",
        "INVALID_ARGUMENT" => "INVALID_ARGUMENTS",
        _ => match status {
            400 | 422 => "INVALID_ARGUMENTS",
            401 => "AUTHENTICATION",
            403 => "PERMISSION_DENIED",
            408 => "TIMEOUT",
            429 => "RATE_LIMITED",
            500..=599 => "UNAVAILABLE",
            _ => "PROVIDER",
        },
    };
    let details = if provider_status.is_empty() {
        format!("http_status={status}")
    } else {
        format!("http_status={status}; provider_status={provider_status}")
    };
    Error::new(code, "provider request failed").with_details(details)
}

pub mod asr;
pub mod chat;
mod events;
pub mod multimodal;
pub mod tts;

#[allow(unused_imports)]
pub(crate) use asr::asr_body;
#[allow(unused_imports)]
pub(crate) use chat::chat_body;
pub use events::Events;
#[allow(unused_imports)]
pub(crate) use events::{
    OutputKind, complete_events, merge_options, object, output_part, streamed_events,
};
#[allow(unused_imports)]
pub(crate) use multimodal::{
    last_turn_id, messages_to_input, multimodal_body, part_to_input, text_part,
};
#[allow(unused_imports)]
pub(crate) use tts::tts_body;
