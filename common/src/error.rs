use thiserror::Error;

/// Shared error types used across the Matrix system.
#[derive(Debug, Error)]
pub enum MatrixError {
    /// Failed to parse or validate configuration.
    #[error("configuration error: {0}")]
    Config(String),

    /// Authentication or authorization failure.
    #[error("authentication failed: {0}")]
    Auth(String),

    /// Workflow parsing or validation error.
    #[error("workflow error: {0}")]
    Workflow(String),

    /// Step execution failure.
    #[error("step execution failed: {0}")]
    StepExecution(String),

    /// S3/R2 storage operation failure.
    #[error("storage error: {0}")]
    Storage(String),

    /// HTTP request or response error.
    #[error("http error: {0}")]
    Http(String),

    /// Serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
