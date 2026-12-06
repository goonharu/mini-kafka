//! The broker's error type.

/// Anything that stops the broker from starting or running.
#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    /// A setting is missing or invalid.
    #[error("invalid config: {0}")]
    Config(String),
    /// `data_dir/broker.id` belongs to another broker or cannot be read.
    #[error("broker id file: {0}")]
    BrokerIdFile(String),
    /// A file-system error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Result with [`BrokerError`].
pub type Result<T> = std::result::Result<T, BrokerError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(
            BrokerError::Config("x".into()).to_string(),
            "invalid config: x"
        );
        let io: BrokerError = std::io::Error::other("disk").into();
        assert_eq!(io.to_string(), "I/O error: disk");
    }
}
