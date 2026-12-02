//! Durable Harness state storage.
//!
//! `Store` is the backend contract. The default `Local` implementation uses
//! the local Workspace file API, while another backend can implement the same
//! contract without changing Harness or Runtime code.

use std::future::Future;
use std::pin::Pin;

use crate::harness::state::{Goal, State};
use crate::{Cancellation, Error};

pub type LoadFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<State>, Error>> + Send + 'a>>;
pub type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
pub type UpdateGoalFuture<'a> = Pin<Box<dyn Future<Output = Result<State, Error>> + Send + 'a>>;

/// Persistence contract for the current Harness state.
pub trait Store: Send + Sync {
    fn load<'a>(&'a self, cancellation: &'a Cancellation) -> LoadFuture<'a>;
    fn save<'a>(&'a self, state: &'a State, cancellation: &'a Cancellation) -> SaveFuture<'a>;
    fn update_goal<'a>(
        &'a self,
        chat_id: i64,
        goal: Goal,
        cancellation: &'a Cancellation,
    ) -> UpdateGoalFuture<'a>;
}

pub mod local;

pub use local::Local;
