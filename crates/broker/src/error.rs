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
    /// Another live registration holds `/mk/brokers/<id>` (D12): a second
    /// broker with the same id, or an old lease that did not expire in time.
    #[error("broker id {0} is already registered in etcd")]
    AlreadyRegistered(i32),
    /// An etcd request failed.
    #[error("etcd: {0}")]
    Etcd(#[from] etcd_client::Error),
    /// An etcd request did not answer in time.
    #[error("etcd: {0} timed out")]
    Timeout(String),
    /// A file-system error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Opening the partition logs in `data_dir` failed, e.g. it already
    /// holds partition logs (reopening them is not built yet).
    #[error("storage: {0}")]
    Storage(#[from] mk_storage::StorageError),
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
