//! Runs the `mk-broker` binary on start-up paths that stop before any network
//! use, to check env-var fallback, flag precedence and the broker.id check.

use std::fs;
use std::process::{Command, Output};

fn broker() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_mk-broker"));
    for var in [
        "MK_BROKER_ID",
        "MK_BIND_ADDR",
        "MK_ADVERTISED_ADDR",
        "MK_ETCD_ENDPOINTS",
        "MK_DATA_DIR",
    ] {
        cmd.env_remove(var);
    }
    cmd.env("NO_COLOR", "1");
    cmd
}

fn stderr_and_stdout(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

#[test]
fn env_vars_are_read_and_flags_win() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(tmp.path().join("broker.id"), "1\n").unwrap();

    // Env only: MK_BROKER_ID=3 is used, and the data dir belongs to broker 1.
    let out = broker()
        .env("MK_BROKER_ID", "3")
        .env("MK_DATA_DIR", tmp.path())
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        stderr_and_stdout(&out).contains("configured as 3"),
        "{}",
        stderr_and_stdout(&out)
    );

    // Flag and env: the flag (2) wins over MK_BROKER_ID=1.
    let out = broker()
        .env("MK_BROKER_ID", "1")
        .env("MK_DATA_DIR", tmp.path())
        .args(["--broker-id", "2"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        stderr_and_stdout(&out).contains("configured as 2"),
        "{}",
        stderr_and_stdout(&out)
    );
}

#[test]
fn wildcard_bind_without_advertised_addr_fails_before_touching_data_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("b0");
    let out = broker()
        .env("MK_BIND_ADDR", "0.0.0.0:9092")
        .args(["--broker-id", "0", "--data-dir"])
        .arg(&data_dir)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(stderr_and_stdout(&out).contains("MK_ADVERTISED_ADDR"));
    assert!(!data_dir.exists());
}
