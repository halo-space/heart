use super::{DEFAULT_SYSTEM_PROMPT, insert_context, system_prompt};
use crate::components::event::Event;
use crate::components::goal::{Goal, Status};
use crate::components::message::{Message, Messages, Role};
use crate::components::model::Error;
use crate::components::model::chat::{Chat, Request};
use crate::{Cancellation, core::goal::File};
use futures_util::stream;
use serde_json::{Map, json};
use std::sync::{Arc, Mutex};
use tempfile::tempdir;

#[test]
fn keeps_default_prompt_and_accepts_explicit_override() {
    assert_eq!(system_prompt(None), DEFAULT_SYSTEM_PROMPT);
    assert_eq!(system_prompt(Some("custom")), "custom");
    assert_eq!(system_prompt(Some("  ")), DEFAULT_SYSTEM_PROMPT);
}

#[test]
fn inserts_context_after_fixed_instructions() {
    let mut messages = Messages::new([
        Message::new(Role::System),
        Message::new(Role::Developer),
        Message::new(Role::User),
    ]);
    insert_context(&mut messages, Message::new(Role::System));
    assert!(matches!(messages.0[0].role, Role::System));
    assert!(matches!(messages.0[1].role, Role::Developer));
    assert!(matches!(messages.0[2].role, Role::System));
    assert!(matches!(messages.0[3].role, Role::User));
}

#[test]
fn chat_id_validation_rejects_malformed_goal_identity() {
    assert_eq!(super::chat_id(&Map::new(), false).unwrap(), None);
    assert_eq!(
        super::chat_id(&Map::new(), true).unwrap_err().code,
        "INVALID_ARGUMENTS"
    );
    assert_eq!(
        super::chat_id(&Map::from_iter([("chat_id".into(), json!("101"))]), false)
            .unwrap_err()
            .message,
        "Harness chat_id must be a positive i64"
    );
    assert_eq!(
        super::chat_id(&Map::from_iter([("chat_id".into(), json!(0))]), false)
            .unwrap_err()
            .message,
        "Harness chat_id must be a positive i64"
    );
}

struct Capture {
    request: Arc<Mutex<Option<Request>>>,
}

impl Chat for Capture {
    type Stream = stream::Empty<Result<Event, Error>>;

    async fn stream(&self, request: Request) -> Result<Self::Stream, Error> {
        *self.request.lock().unwrap() = Some(request);
        Ok(stream::empty())
    }
}

#[tokio::test]
async fn context_chat_uses_the_chat_id_while_polling_model_requests() {
    let directory = tempdir().unwrap();
    let store = File::new(directory.path()).unwrap();
    store
        .update(
            101,
            Goal {
                objective: "finish the report".into(),
                status: Status::Active,
                created_time: 1,
                updated_time: 1,
            },
            &Cancellation::new(),
        )
        .await
        .unwrap();
    let request = Arc::new(Mutex::new(None));
    let model = super::ContextChat::new(
        Capture {
            request: Arc::clone(&request),
        },
        Arc::new(Mutex::new(Some(Arc::new(store)))),
    );
    let input = Request {
        messages: Messages::new([Message::new(Role::System), Message::new(Role::User)]),
        ..Request::default()
    };
    let _ = super::with_chat_id(Some(101), model.stream(input))
        .await
        .unwrap();
    let captured = request.lock().unwrap().take().unwrap();
    assert_eq!(captured.messages.0.len(), 3);
    assert_eq!(
        captured.messages.0[1]
            .content
            .first()
            .and_then(|part| part.data.get("value"))
            .and_then(|value| value.as_str()),
        Some("Current Goal: finish the report")
    );
    assert!(captured.messages.0[1].metadata.is_empty());
}
