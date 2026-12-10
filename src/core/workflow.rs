//! Workflow definition helpers that do not own Runtime state.
//!
//! The DSL parser is deliberately kept in Core. It accepts only the
//! serializable Heart Native DSL; executable Rust functions, Agents and
//! compiled subgraphs are bound later by the appropriate layer.

pub mod code;
pub mod dsl;

use serde_json::{Map, Value};

pub(crate) const SYSTEM_TIME: &str = "system_time";

/// Validate only business values, keeping the reserved Workflow clock
/// available in the Message passed to the node.
pub(crate) fn validate_values(
    validator: &jsonschema::Validator,
    values: &Map<String, Value>,
    code: &str,
    message: &str,
) -> Result<(), crate::Error> {
    let mut values = values.clone();
    values.remove(SYSTEM_TIME);
    crate::components::node::schema::validate(validator, &Value::Object(values), code, message)
}
