//! Durable Harness state.
//!
//! Harness state contains only the current long-task Goal for each chat. The
//! immutable files under `harness/history` provide the revision history, so
//! the current state does not duplicate an audit log or reusable item store.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::Error;

/// Status of the current Goal for one chat.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalStatus {
    Active,
    Paused,
    Completed,
}

/// The durable Goal currently associated with one `chat_id`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Goal {
    pub objective: String,
    pub status: GoalStatus,
    pub created_time: i64,
    pub updated_time: i64,
}

/// Current durable Harness state.
///
/// A chat has at most one current Goal. The map key is the public chat id and
/// makes that invariant explicit. Revision history is persisted separately by
/// `harness::store::Store` as immutable state snapshots.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct State {
    pub version: u64,
    #[serde(default)]
    pub goals: BTreeMap<i64, Goal>,
}

impl State {
    /// Create an empty Harness state.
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
            .filter(|goal| goal.status == GoalStatus::Active)
            .map(|goal| format!("Current Goal: {}", goal.objective)))
    }

    /// Replace the current Goal for a chat and advance the state revision.
    pub fn update_goal(&mut self, chat_id: i64, goal: Goal) -> Result<(), Error> {
        validate_chat_id(chat_id)?;
        validate_goal(&goal)?;
        if let Some(current) = self.goals.get(&chat_id)
            && current.status != GoalStatus::Completed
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

    /// Validate the state before it is persisted.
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
            "Harness Goal requires a positive chat_id",
        ));
    }
    Ok(())
}

fn validate_goal(goal: &Goal) -> Result<(), Error> {
    if goal.objective.trim().is_empty() {
        return Err(Error::new(
            "INVALID_ARGUMENTS",
            "Harness Goal objective must not be empty",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/embedded/src_harness_state_tests.rs"]
mod tests;
