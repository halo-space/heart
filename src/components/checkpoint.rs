use serde_json::Value;
use std::sync::Arc;

use crate::Cancellation;

pub type Error = crate::Error;

/// Storage contract for the one current checkpoint of a session/chat pair.
/// The JSON value is the Runtime state as-is; the component does not define a
/// second field hierarchy or interpret node/execution fields.
pub trait Checkpoint: Send + Sync {
    fn save(
        &self,
        session_id: i64,
        chat_id: i64,
        state: Value,
        cancellation: &Cancellation,
    ) -> impl std::future::Future<Output = Result<(), Error>> + Send;

    fn load(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> impl std::future::Future<Output = Result<Value, Error>> + Send;

    fn delete(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> impl std::future::Future<Output = Result<(), Error>> + Send;

    /// Validates the serialized Runtime state before it is persisted.
    /// Backends may override this when their storage contract adds stricter
    /// requirements, while the default contract only accepts JSON objects.
    fn validate_state(&self, state: &Value) -> Result<(), Error> {
        if state.is_object() {
            Ok(())
        } else {
            Err(Error::new(
                "INVALID_ARGUMENTS",
                "checkpoint state must be a JSON object",
            ))
        }
    }
}

/// Shared ownership convenience for configured Runtime backends. This keeps
/// the native async trait contract while allowing one backend handle to be
/// retained by the caller and the Runtime at the same time.
impl<T: Checkpoint + ?Sized> Checkpoint for Arc<T> {
    async fn save(
        &self,
        session_id: i64,
        chat_id: i64,
        state: Value,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.as_ref()
            .save(session_id, chat_id, state, cancellation)
            .await
    }

    async fn load(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<Value, Error> {
        self.as_ref().load(session_id, chat_id, cancellation).await
    }

    async fn delete(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.as_ref()
            .delete(session_id, chat_id, cancellation)
            .await
    }

    fn validate_state(&self, state: &Value) -> Result<(), Error> {
        self.as_ref().validate_state(state)
    }
}
