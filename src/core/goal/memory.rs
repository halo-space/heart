//! In-memory Goal persistence for tests and local single-process use.

use std::collections::BTreeMap;

use tokio::sync::RwLock;

use crate::components::goal::{Goal, State, Store};
use crate::{Cancellation, Error};

/// Zero-configuration Goal store.
#[derive(Default)]
pub struct Memory {
    current: RwLock<Option<State>>,
    history: RwLock<BTreeMap<u64, State>>,
}

impl Memory {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn load(&self, cancellation: &Cancellation) -> Result<Option<State>, Error> {
        crate::cancellation::check(cancellation)?;
        Ok(self.current.read().await.clone())
    }

    pub async fn save(&self, state: &State, cancellation: &Cancellation) -> Result<(), Error> {
        crate::cancellation::check(cancellation)?;
        state.validate()?;
        let mut current = self.current.write().await;
        if let Some(existing) = current.as_ref() {
            if state.version < existing.version {
                return Err(Error::new(
                    "CONFLICT",
                    "Goal state version is older than the current version",
                ));
            }
            if state.version == existing.version {
                if state == existing {
                    return Ok(());
                }
                return Err(Error::new(
                    "CONFLICT",
                    "Goal state version was already written with different content",
                ));
            }
        }
        self.history
            .write()
            .await
            .insert(state.version, state.clone());
        *current = Some(state.clone());
        Ok(())
    }

    pub async fn update(
        &self,
        chat_id: i64,
        goal: Goal,
        cancellation: &Cancellation,
    ) -> Result<State, Error> {
        let mut state = self.load(cancellation).await?.unwrap_or_default();
        state.update(chat_id, goal)?;
        self.save(&state, cancellation).await?;
        Ok(state)
    }

    /// Return the latest Goal for one chat without exposing the history map.
    pub async fn goal(
        &self,
        chat_id: i64,
        cancellation: &Cancellation,
    ) -> Result<Option<Goal>, Error> {
        Ok(self
            .load(cancellation)
            .await?
            .and_then(|state| state.goal(chat_id).cloned()))
    }
}

impl Store for Memory {
    fn load<'a>(
        &'a self,
        cancellation: &'a Cancellation,
    ) -> crate::components::goal::LoadFuture<'a> {
        Box::pin(Memory::load(self, cancellation))
    }

    fn save<'a>(
        &'a self,
        state: &'a State,
        cancellation: &'a Cancellation,
    ) -> crate::components::goal::SaveFuture<'a> {
        Box::pin(Memory::save(self, state, cancellation))
    }

    fn update<'a>(
        &'a self,
        chat_id: i64,
        goal: Goal,
        cancellation: &'a Cancellation,
    ) -> crate::components::goal::UpdateFuture<'a> {
        Box::pin(Memory::update(self, chat_id, goal, cancellation))
    }
}
