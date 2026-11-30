//! Agent-facing re-exports for the shared Runtime memory composition.
//!
//! The implementation is shared with Workflow through `runtime::memory`;
//! this module keeps Agent call sites and the public `halo::agent::memory`
//! namespace stable without owning a second lifecycle.

pub use crate::runtime::memory::Config;
