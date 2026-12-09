use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Stable framework and application error codes.
///
/// The wire representation remains the existing uppercase string. Known
/// framework codes are typed, while `Custom` keeps provider, tool, and
/// application errors extensible without introducing a second code field.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ErrorCode {
    A2aError,
    A2aInvalidPart,
    Authentication,
    Backend,
    Business,
    Cancelled,
    ComponentFailure,
    ConcurrencyLimit,
    Conflict,
    ConflictingActivation,
    ContextLengthExceeded,
    ContentFiltered,
    CustomError,
    Denied,
    DuplicateCondition,
    DuplicateEdge,
    DuplicateFailureRelation,
    DuplicateJoin,
    DuplicateLoop,
    DuplicateNode,
    EmptyGraph,
    EvaluationFailed,
    ExecutionFailed,
    Failed,
    GraphCycle,
    HookFailed,
    Internal,
    InvalidArguments,
    InvalidBinding,
    InvalidCondition,
    InvalidDefinitionId,
    InvalidEdge,
    InvalidEndpoint,
    InvalidFailureRelation,
    InvalidFanOut,
    InvalidJoin,
    InvalidLoop,
    InvalidNodeId,
    InvalidNodeType,
    InvalidOutput,
    InvalidResponse,
    InvalidRetry,
    InvalidRoute,
    InvalidSchema,
    InvalidState,
    Io,
    IoError,
    MaxIters,
    MaxNodes,
    McpError,
    MethodNotFound,
    MissingBoundary,
    MissingInput,
    ModelError,
    Network,
    NotFound,
    NotImplemented,
    OutputLimit,
    ParseError,
    PermissionDenied,
    Provider,
    RateLimited,
    RecursiveGraph,
    ResourceExhausted,
    RuntimeError,
    SchemaError,
    Serialization,
    SkillReadFailed,
    Temporary,
    Timeout,
    ToolCallsFailed,
    ToolError,
    Transport,
    Unavailable,
    UnboundCondition,
    UnboundLoop,
    UnboundNode,
    UnknownCondition,
    UnknownLoop,
    UnknownNode,
    UnreachableEnd,
    UnreachableNode,
    Unsupported,
    Waiting,
    Custom(String),
}

impl ErrorCode {
    pub fn as_str(&self) -> &str {
        match self {
            Self::A2aError => "A2A_ERROR",
            Self::A2aInvalidPart => "A2A_INVALID_PART",
            Self::Authentication => "AUTHENTICATION",
            Self::Backend => "BACKEND",
            Self::Business => "BUSINESS",
            Self::Cancelled => "CANCELLED",
            Self::ComponentFailure => "COMPONENT_FAILURE",
            Self::ConcurrencyLimit => "CONCURRENCY_LIMIT",
            Self::Conflict => "CONFLICT",
            Self::ConflictingActivation => "CONFLICTING_ACTIVATION",
            Self::ContextLengthExceeded => "CONTEXT_LENGTH_EXCEEDED",
            Self::ContentFiltered => "CONTENT_FILTERED",
            Self::CustomError => "CUSTOM_ERROR",
            Self::Denied => "DENIED",
            Self::DuplicateCondition => "DUPLICATE_CONDITION",
            Self::DuplicateEdge => "DUPLICATE_EDGE",
            Self::DuplicateFailureRelation => "DUPLICATE_FAILURE_RELATION",
            Self::DuplicateJoin => "DUPLICATE_JOIN",
            Self::DuplicateLoop => "DUPLICATE_LOOP",
            Self::DuplicateNode => "DUPLICATE_NODE",
            Self::EmptyGraph => "EMPTY_GRAPH",
            Self::EvaluationFailed => "EVALUATION_FAILED",
            Self::ExecutionFailed => "EXECUTION_FAILED",
            Self::Failed => "FAILED",
            Self::GraphCycle => "GRAPH_CYCLE",
            Self::HookFailed => "HOOK_FAILED",
            Self::Internal => "INTERNAL",
            Self::InvalidArguments => "INVALID_ARGUMENTS",
            Self::InvalidBinding => "INVALID_BINDING",
            Self::InvalidCondition => "INVALID_CONDITION",
            Self::InvalidDefinitionId => "INVALID_DEFINITION_ID",
            Self::InvalidEdge => "INVALID_EDGE",
            Self::InvalidEndpoint => "INVALID_ENDPOINT",
            Self::InvalidFailureRelation => "INVALID_FAILURE_RELATION",
            Self::InvalidFanOut => "INVALID_FAN_OUT",
            Self::InvalidJoin => "INVALID_JOIN",
            Self::InvalidLoop => "INVALID_LOOP",
            Self::InvalidNodeId => "INVALID_NODE_ID",
            Self::InvalidNodeType => "INVALID_NODE_TYPE",
            Self::InvalidOutput => "INVALID_OUTPUT",
            Self::InvalidResponse => "INVALID_RESPONSE",
            Self::InvalidRetry => "INVALID_RETRY",
            Self::InvalidRoute => "INVALID_ROUTE",
            Self::InvalidSchema => "INVALID_SCHEMA",
            Self::InvalidState => "INVALID_STATE",
            Self::Io => "IO",
            Self::IoError => "IO_ERROR",
            Self::MaxIters => "MAX_ITERS",
            Self::MaxNodes => "MAX_NODES",
            Self::McpError => "MCP_ERROR",
            Self::MethodNotFound => "METHOD_NOT_FOUND",
            Self::MissingBoundary => "MISSING_BOUNDARY",
            Self::MissingInput => "MISSING_INPUT",
            Self::ModelError => "MODEL_ERROR",
            Self::Network => "NETWORK",
            Self::NotFound => "NOT_FOUND",
            Self::NotImplemented => "NOT_IMPLEMENTED",
            Self::OutputLimit => "OUTPUT_LIMIT",
            Self::ParseError => "PARSE_ERROR",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::Provider => "PROVIDER",
            Self::RateLimited => "RATE_LIMITED",
            Self::RecursiveGraph => "RECURSIVE_GRAPH",
            Self::ResourceExhausted => "RESOURCE_EXHAUSTED",
            Self::RuntimeError => "RUNTIME_ERROR",
            Self::SchemaError => "SCHEMA_ERROR",
            Self::Serialization => "SERIALIZATION",
            Self::SkillReadFailed => "SKILL_READ_FAILED",
            Self::Temporary => "TEMPORARY",
            Self::Timeout => "TIMEOUT",
            Self::ToolCallsFailed => "TOOL_CALLS_FAILED",
            Self::ToolError => "TOOL_ERROR",
            Self::Transport => "TRANSPORT",
            Self::Unavailable => "UNAVAILABLE",
            Self::UnboundCondition => "UNBOUND_CONDITION",
            Self::UnboundLoop => "UNBOUND_LOOP",
            Self::UnboundNode => "UNBOUND_NODE",
            Self::UnknownCondition => "UNKNOWN_CONDITION",
            Self::UnknownLoop => "UNKNOWN_LOOP",
            Self::UnknownNode => "UNKNOWN_NODE",
            Self::UnreachableEnd => "UNREACHABLE_END",
            Self::UnreachableNode => "UNREACHABLE_NODE",
            Self::Unsupported => "UNSUPPORTED",
            Self::Waiting => "WAITING",
            Self::Custom(value) => value,
        }
    }
}

impl From<&str> for ErrorCode {
    fn from(value: &str) -> Self {
        Self::from(value.to_owned())
    }
}

impl From<String> for ErrorCode {
    fn from(value: String) -> Self {
        match value.as_str() {
            "A2A_ERROR" => Self::A2aError,
            "A2A_INVALID_PART" => Self::A2aInvalidPart,
            "AUTHENTICATION" => Self::Authentication,
            "BACKEND" => Self::Backend,
            "BUSINESS" => Self::Business,
            "CANCELLED" => Self::Cancelled,
            "COMPONENT_FAILURE" => Self::ComponentFailure,
            "CONCURRENCY_LIMIT" => Self::ConcurrencyLimit,
            "CONFLICT" => Self::Conflict,
            "CONFLICTING_ACTIVATION" => Self::ConflictingActivation,
            "CONTEXT_LENGTH_EXCEEDED" => Self::ContextLengthExceeded,
            "CONTENT_FILTERED" => Self::ContentFiltered,
            "CUSTOM_ERROR" => Self::CustomError,
            "DENIED" => Self::Denied,
            "DUPLICATE_CONDITION" => Self::DuplicateCondition,
            "DUPLICATE_EDGE" => Self::DuplicateEdge,
            "DUPLICATE_FAILURE_RELATION" => Self::DuplicateFailureRelation,
            "DUPLICATE_JOIN" => Self::DuplicateJoin,
            "DUPLICATE_LOOP" => Self::DuplicateLoop,
            "DUPLICATE_NODE" => Self::DuplicateNode,
            "EMPTY_GRAPH" => Self::EmptyGraph,
            "EVALUATION_FAILED" => Self::EvaluationFailed,
            "EXECUTION_FAILED" => Self::ExecutionFailed,
            "FAILED" => Self::Failed,
            "GRAPH_CYCLE" => Self::GraphCycle,
            "HOOK_FAILED" => Self::HookFailed,
            "INTERNAL" => Self::Internal,
            "INVALID_ARGUMENTS" => Self::InvalidArguments,
            "INVALID_BINDING" => Self::InvalidBinding,
            "INVALID_CONDITION" => Self::InvalidCondition,
            "INVALID_DEFINITION_ID" => Self::InvalidDefinitionId,
            "INVALID_EDGE" => Self::InvalidEdge,
            "INVALID_ENDPOINT" => Self::InvalidEndpoint,
            "INVALID_FAILURE_RELATION" => Self::InvalidFailureRelation,
            "INVALID_FAN_OUT" => Self::InvalidFanOut,
            "INVALID_JOIN" => Self::InvalidJoin,
            "INVALID_LOOP" => Self::InvalidLoop,
            "INVALID_NODE_ID" => Self::InvalidNodeId,
            "INVALID_NODE_TYPE" => Self::InvalidNodeType,
            "INVALID_OUTPUT" => Self::InvalidOutput,
            "INVALID_RESPONSE" => Self::InvalidResponse,
            "INVALID_RETRY" => Self::InvalidRetry,
            "INVALID_ROUTE" => Self::InvalidRoute,
            "INVALID_SCHEMA" => Self::InvalidSchema,
            "INVALID_STATE" => Self::InvalidState,
            "IO" => Self::Io,
            "IO_ERROR" => Self::IoError,
            "MAX_ITERS" => Self::MaxIters,
            "MAX_NODES" => Self::MaxNodes,
            "MCP_ERROR" => Self::McpError,
            "METHOD_NOT_FOUND" => Self::MethodNotFound,
            "MISSING_BOUNDARY" => Self::MissingBoundary,
            "MISSING_INPUT" => Self::MissingInput,
            "MODEL_ERROR" => Self::ModelError,
            "NETWORK" => Self::Network,
            "NOT_FOUND" => Self::NotFound,
            "NOT_IMPLEMENTED" => Self::NotImplemented,
            "OUTPUT_LIMIT" => Self::OutputLimit,
            "PARSE_ERROR" => Self::ParseError,
            "PERMISSION_DENIED" => Self::PermissionDenied,
            "PROVIDER" => Self::Provider,
            "RATE_LIMITED" => Self::RateLimited,
            "RECURSIVE_GRAPH" => Self::RecursiveGraph,
            "RESOURCE_EXHAUSTED" => Self::ResourceExhausted,
            "RUNTIME_ERROR" => Self::RuntimeError,
            "SCHEMA_ERROR" => Self::SchemaError,
            "SERIALIZATION" => Self::Serialization,
            "SKILL_READ_FAILED" => Self::SkillReadFailed,
            "TEMPORARY" => Self::Temporary,
            "TIMEOUT" => Self::Timeout,
            "TOOL_CALLS_FAILED" => Self::ToolCallsFailed,
            "TOOL_ERROR" => Self::ToolError,
            "TRANSPORT" => Self::Transport,
            "UNAVAILABLE" => Self::Unavailable,
            "UNBOUND_CONDITION" => Self::UnboundCondition,
            "UNBOUND_LOOP" => Self::UnboundLoop,
            "UNBOUND_NODE" => Self::UnboundNode,
            "UNKNOWN_CONDITION" => Self::UnknownCondition,
            "UNKNOWN_LOOP" => Self::UnknownLoop,
            "UNKNOWN_NODE" => Self::UnknownNode,
            "UNREACHABLE_END" => Self::UnreachableEnd,
            "UNREACHABLE_NODE" => Self::UnreachableNode,
            "UNSUPPORTED" => Self::Unsupported,
            "WAITING" => Self::Waiting,
            _ => Self::Custom(value),
        }
    }
}

impl From<&ErrorCode> for ErrorCode {
    fn from(value: &ErrorCode) -> Self {
        value.clone()
    }
}

impl From<ErrorCode> for String {
    fn from(value: ErrorCode) -> Self {
        value.as_str().to_owned()
    }
}

impl Serialize for ErrorCode {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ErrorCode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Self::from(String::deserialize(deserializer)?))
    }
}

impl std::fmt::Display for ErrorCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Shared error shape. Domain modules may wrap it with their own error type,
/// but the serialized fields remain stable.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    pub details: Option<String>,
}

impl Error {
    pub fn new(code: impl Into<ErrorCode>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: impl Into<String>) -> Self {
        self.details = Some(details.into());
        self
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}
