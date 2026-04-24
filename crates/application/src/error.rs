use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("infrastructure error: {0}")]
    Infra(#[from] infrastructure::InfraError),

    #[error("{0}")]
    Other(String),
}

pub type AppResult<T> = Result<T, AppError>;
