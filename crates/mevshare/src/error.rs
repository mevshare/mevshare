#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("SSE stream error: {0}")]
    Stream(String),

    #[error("Deserialize error: {0}")]
    Deserialize(#[from] serde_json::Error),
}
