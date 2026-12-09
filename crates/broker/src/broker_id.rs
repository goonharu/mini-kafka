//! `data_dir/broker.id`: ties a data directory to one broker id (PLAN, Mon 7).
//!
//! Logs in a data directory are only valid for the broker id that wrote
//! them, because etcd placement says which broker owns which partition. A
//! broker started with the wrong id on an existing directory would serve
//! another broker's partitions, so it refuses to start instead.

use std::fs;
use std::io::{ErrorKind, Write};
use std::path::Path;

use crate::error::{BrokerError, Result};

/// File name of the id file inside `data_dir`.
pub const BROKER_ID_FILE: &str = "broker.id";

/// Creates `data_dir` if needed, then checks or writes `data_dir/broker.id`.
///
/// - No file: writes `<id>\n` durably (temp file, fsync, rename, fsync of
///   the directory, as D8 does for new files).
/// - File with the same id: Ok.
/// - File with another id, or unreadable content: `BrokerIdFile` error.
pub fn check_or_write_broker_id(data_dir: &Path, broker_id: i32) -> Result<()> {
    fs::create_dir_all(data_dir)?;
    let path = data_dir.join(BROKER_ID_FILE);
    match fs::read_to_string(&path) {
        Ok(text) => {
            let stored: i32 = text.trim().parse().map_err(|_| {
                BrokerError::BrokerIdFile(format!(
                    "{} does not hold a broker id: {:?}",
                    path.display(),
                    text.trim()
                ))
            })?;
            if stored == broker_id {
                Ok(())
            } else {
                Err(BrokerError::BrokerIdFile(format!(
                    "{} belongs to broker {stored}, but this broker is configured as {broker_id}; \
                     use the matching id or another data dir",
                    data_dir.display()
                )))
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => write_durably(data_dir, broker_id),
        Err(e) => Err(e.into()),
    }
}

fn write_durably(data_dir: &Path, broker_id: i32) -> Result<()> {
    let tmp = data_dir.join(format!("{BROKER_ID_FILE}.tmp"));
    {
        let mut file = fs::File::create(&tmp)?;
        writeln!(file, "{broker_id}")?;
        file.sync_all()?;
    }
    fs::rename(&tmp, data_dir.join(BROKER_ID_FILE))?;
    fs::File::open(data_dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_then_accepts_same_id() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("b1");
        check_or_write_broker_id(&dir, 1).unwrap();
        assert_eq!(fs::read_to_string(dir.join(BROKER_ID_FILE)).unwrap(), "1\n");
        assert!(!dir.join("broker.id.tmp").exists());
        check_or_write_broker_id(&dir, 1).unwrap();
    }

    #[test]
    fn refuses_other_id() {
        let tmp = tempfile::tempdir().unwrap();
        check_or_write_broker_id(tmp.path(), 1).unwrap();
        let err = check_or_write_broker_id(tmp.path(), 2).unwrap_err();
        assert!(matches!(err, BrokerError::BrokerIdFile(_)), "{err}");
        assert_eq!(
            fs::read_to_string(tmp.path().join(BROKER_ID_FILE)).unwrap(),
            "1\n"
        );
    }

    #[test]
    fn refuses_garbage() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join(BROKER_ID_FILE), "one").unwrap();
        let err = check_or_write_broker_id(tmp.path(), 1).unwrap_err();
        assert!(matches!(err, BrokerError::BrokerIdFile(_)), "{err}");
    }

    #[test]
    fn accepts_hand_written_file_without_newline() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join(BROKER_ID_FILE), " 7 ").unwrap();
        check_or_write_broker_id(tmp.path(), 7).unwrap();
    }
}
