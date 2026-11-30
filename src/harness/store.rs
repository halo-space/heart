//! Harness persistence operations.
//!
//! `harness::state` contains the durable data model. This module contains
//! storage backends and the operations that read, write, and recover it.

mod state;

pub use state::Store;
