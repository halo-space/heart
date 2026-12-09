use std::collections::BTreeMap;
use tokio::sync::RwLock;

use serde_json::Value;

use crate::components::checkpoint::{Checkpoint, Error};
use crate::{Cancellation, cancellation::check};

/// Local file implementation of the current Runtime checkpoint.
pub mod file;

/// Zero-configuration checkpoint implementation. Each session/chat pair has one
/// current state and a later save atomically replaces that state.
#[derive(Default)]
pub struct Memory {
    states: RwLock<BTreeMap<(i64, i64), Value>>,
}

impl Memory {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Checkpoint for Memory {
    async fn save(
        &self,
        session_id: i64,
        chat_id: i64,
        state: Value,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        check(cancellation)?;
        self.validate_state(&state)?;
        self.states
            .write()
            .await
            .insert((session_id, chat_id), state);
        Ok(())
    }

    async fn load(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<Value, Error> {
        check(cancellation)?;
        self.states
            .read()
            .await
            .get(&(session_id, chat_id))
            .cloned()
            .ok_or_else(|| Error::new("NOT_FOUND", "checkpoint not found"))
    }

    async fn delete(
        &self,
        session_id: i64,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        check(cancellation)?;
        if self
            .states
            .write()
            .await
            .remove(&(session_id, chat_id))
            .is_none()
        {
            return Err(Error::new("NOT_FOUND", "checkpoint not found"));
        }
        Ok(())
    }
}
