//! Workflow graph facade.
//!
//! Static definitions and compiled graphs live in `definition`, mutable graph
//! construction and validation live in `builder`, and execution State and
//! erased adapters remain in their dedicated modules. The re-exports below
//! preserve the established `workflow::graph::*` API.

pub const START: &str = "START";
pub const END: &str = "END";

mod adapters;
mod builder;
mod definition;
mod state;

pub(crate) use adapters::{ErasedAgent, ErasedNode};
pub use builder::Builder;
pub use definition::*;
pub(crate) use state::ReplyExecution;
pub use state::{State, Status, Wait};

/// Workflow APIs use the same public `code/message/details` error contract as
/// every other component. This alias keeps the workflow namespace readable
/// without introducing a second error representation.
pub type GraphError = crate::Error;

pub use crate::components::middleware::RetryPolicy;
