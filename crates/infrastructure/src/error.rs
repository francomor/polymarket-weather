use thiserror::Error;

#[derive(Debug, Error)]
pub enum InfraError {
    #[error("config error: {0}")]
    Config(String),

    #[error("http error: {0}")]
    Http(String),

    #[error("parse error: {0}")]
    Parse(String),

    #[error("redis error: {0}")]
    Redis(String),

    #[error("websocket error: {0}")]
    WebSocket(String),

    #[error("signer error: {0}")]
    Signer(String),

    #[error("not found: {0}")]
    NotFound(String),
}

pub type InfraResult<T> = Result<T, InfraError>;

impl From<reqwest::Error> for InfraError {
    fn from(e: reqwest::Error) -> Self {
        InfraError::Http(e.to_string())
    }
}

impl From<redis::RedisError> for InfraError {
    fn from(e: redis::RedisError) -> Self {
        InfraError::Redis(e.to_string())
    }
}

impl From<serde_json::Error> for InfraError {
    fn from(e: serde_json::Error) -> Self {
        InfraError::Parse(e.to_string())
    }
}
