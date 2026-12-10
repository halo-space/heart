//! Internal identity projection for Agent execution.
//!
//! Public callers pass session and chat identities as method arguments. The
//! existing execution and checkpoint machinery still stores those identities
//! in its internal input metadata, so this module performs that one-way
//! projection at the runtime boundary.

use serde_json::Value;
use std::sync::Arc;

use crate::components::agent::Input;

/// Application-owned execution/question identity generator.
///
/// The handle is shared across the Agent's nested async executions. Keeping
/// the closure behind `Arc` lets applications provide a tenant-aware or
/// stateful generator without requiring a global function pointer.
pub(crate) type IdFn = Arc<dyn Fn() -> i64 + Send + Sync>;

pub(crate) fn input(mut input: Input, session_id: i64, chat_id: i64) -> Input {
    input
        .metadata
        .insert("session_id".into(), Value::from(session_id));
    input
        .metadata
        .insert("chat_id".into(), Value::from(chat_id));
    input
}
