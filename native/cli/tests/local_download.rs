#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::process::Command;

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("CLI test directory cleanup failed: {error}");
        }
    }
}

#[tokio::test]
async fn unregistered_local_add_cannot_create_a_library_even_without_a_working_directory() {
    let root = TestDir(std::env::temp_dir().join(format!(
        "fluxdown-cli-no-cwd-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    )));
    let cwd = root.0.join("cwd");
    let destination = root.0.join("destination");
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir(&destination).unwrap();
    std::fs::create_dir(root.0.join("data")).unwrap();
    std::fs::write(destination.join("untracked.bin"), b"abc").unwrap();

    // The successful registered transfer runs under the same cwd condition in local::tests.
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        Command::new("/bin/sh")
            .current_dir(&cwd)
            .kill_on_drop(true)
            .env("FLUXDOWN_DATA_DIR", root.0.join("data"))
            .env("NO_PROXY", "127.0.0.1")
            .env("no_proxy", "127.0.0.1")
            .args(["-c", r#"rmdir "$1" || exit; shift; exec "$@""#, "sh"])
            .arg(&cwd)
            .arg(env!("CARGO_BIN_EXE_fluxdown"))
            .args(["add", "--local", "-d"])
            .arg(&destination)
            .args([
                "-o",
                "download.bin",
                "-s",
                "1",
                "--checksum",
                "sha256=ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                "http://127.0.0.1/download.bin",
            ])
            .output(),
    )
    .await
    .expect("CLI timed out")
    .expect("could not start CLI");
    assert!(!output.status.success());
    let reason = String::from_utf8_lossy(&output.stderr);
    assert!(
        reason.contains("storage registry") || reason.contains("role not registered"),
        "{reason}"
    );
    assert!(
        std::fs::read_dir(root.0.join("data"))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(!destination.join("download.bin").exists());
    assert_eq!(
        std::fs::read(destination.join("untracked.bin")).unwrap(),
        b"abc"
    );
}
