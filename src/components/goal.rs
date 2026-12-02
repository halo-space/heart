//! Goal data and persistence contract.
//!
//! A Goal is Harness-owned durable context for one chat. It is separate from
//! conversation Memory and from Runtime Checkpoint state. Core supplies
//! concrete backends, while Harness only composes this contract.

use std::{collections::BTreeMap, future::Future, pin::Pin};

use serde::{Deserialize, Serialize};

use crate::{Cancellation, Error};

/// Lifecycle of the current Goal for one chat.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Active,
    Paused,
    Completed,
}

/// Durable objective associated with one chat.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Goal {
    pub objective: String,
    pub status: Status,
    pub created_time: i64,
    pub updated_time: i64,
}

/// Current Goal state for all chats in one Harness instance.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct State {
    pub version: u64,
    #[serde(default)]
    pub goals: BTreeMap<i64, Goal>,
}

impl State {
    /// Create an empty Goal state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the current Goal for a chat.
    pub fn goal(&self, chat_id: i64) -> Option<&Goal> {
        self.goals.get(&chat_id)
    }

    /// Build the durable context for one chat.
    pub fn context(&self, chat_id: i64) -> Result<Option<String>, Error> {
        validate_chat_id(chat_id)?;
        Ok(self
            .goal(chat_id)
            .filter(|goal| goal.status == Status::Active)
            .map(|goal| format!("Current Goal: {}", goal.objective)))
    }

    /// Replace the current Goal for a chat and advance the state revision.
    pub fn update(&mut self, chat_id: i64, goal: Goal) -> Result<(), Error> {
        validate_chat_id(chat_id)?;
        validate_goal(&goal)?;
        if let Some(current) = self.goals.get(&chat_id)
            && current.status != Status::Completed
            && current.objective != goal.objective
        {
            return Err(Error::new(
                "CONFLICT",
                "the current chat Goal must complete before a new objective starts",
            ));
        }
        self.version = self.version.saturating_add(1);
        self.goals.insert(chat_id, goal);
        Ok(())
    }

    /// Validate the state before persistence.
    pub fn validate(&self) -> Result<(), Error> {
        for (chat_id, goal) in &self.goals {
            validate_chat_id(*chat_id)?;
            validate_goal(goal)?;
        }
        Ok(())
    }
}

fn validate_chat_id(chat_id: i64) -> Result<(), Error> {
    if chat_id <= 0 {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "Goal requires a positive chat_id",
        ));
    }
    Ok(())
}

fn validate_goal(goal: &Goal) -> Result<(), Error> {
    if goal.objective.trim().is_empty() {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "Goal objective must not be empty",
        ));
    }
    Ok(())
}

pub type LoadFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<State>, Error>> + Send + 'a>>;
pub type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
pub type UpdateFuture<'a> = Pin<Box<dyn Future<Output = Result<State, Error>> + Send + 'a>>;

/// Persistence contract for current Goal state.
pub trait Store: Send + Sync {
    fn load<'a>(&'a self, cancellation: &'a Cancellation) -> LoadFuture<'a>;
    fn save<'a>(&'a self, state: &'a State, cancellation: &'a Cancellation) -> SaveFuture<'a>;
    fn update<'a>(
        &'a self,
        chat_id: i64,
        goal: Goal,
        cancellation: &'a Cancellation,
    ) -> UpdateFuture<'a>;
}

impl<T: Store + ?Sized> Store for std::sync::Arc<T> {
    fn load<'a>(&'a self, cancellation: &'a Cancellation) -> LoadFuture<'a> {
        self.as_ref().load(cancellation)
    }

    fn save<'a>(&'a self, state: &'a State, cancellation: &'a Cancellation) -> SaveFuture<'a> {
        self.as_ref().save(state, cancellation)
    }

    fn update<'a>(
        &'a self,
        chat_id: i64,
        goal: Goal,
        cancellation: &'a Cancellation,
    ) -> UpdateFuture<'a> {
        self.as_ref().update(chat_id, goal, cancellation)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/embedded/src_components_goal_tests.rs"]
mod tests;
