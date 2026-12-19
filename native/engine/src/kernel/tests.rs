use super::{Kernel, Phase, server::Origin};
use crate::db::{Db, DbError};
use anyhow::{Result, ensure};
use std::{fs, path::Path, time::Duration};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .timeout(Duration::from_secs(8))
        .build()?)
}

async fn crash_after_resume(root: &Path, id: &str) -> Result<()> {
    let mut kernel = Kernel::mount(root, client()?).await?;
    let paused = kernel.recover(id).await?;
    ensure!(
        paused.phase == Phase::Paused && paused.offset > 0,
        "missing paused task"
    );
    kernel
        .run(id, &CancellationToken::new(), |offset| {
            if offset > paused.offset {
                // No destructors, pool shutdown, or graceful pause at this boundary.
                std::process::exit(73);
            }
        })
        .await?;
    anyhow::bail!("resumed worker did not reach checkpoint")
}

#[tokio::test]
async fn http_lifecycle_across_process_exit() -> Result<()> {
    if let Some(root) = std::env::var_os("FLUXDOWN_KERNEL_CRASH_ROOT") {
        let id = std::env::var("FLUXDOWN_KERNEL_CRASH_ID")?;
        ensure!(Path::new(&root).join(format!("probe-{id}")).is_file());
        return crash_after_resume(Path::new(&root), &id).await;
    }
    let work = tempfile::tempdir()?;
    let root = work.path();
    let data: Vec<_> = (0..524288).map(|i| (i % 251) as u8).collect();
    let origin = Origin::start(data.clone(), false).await?;
    let mut kernel = Kernel::mount(root, client()?).await?;
    assert!(matches!(
        Db::open_exclusive(root).await,
        Err(DbError::WriterLeaseHeld(_))
    ));
    let op = Uuid::new_v4();
    let first = kernel.create(op, &origin.url(), "download").await?;
    let id = &first.id;
    assert_eq!(
        kernel.create(op, &origin.url(), "download").await?.revision,
        first.revision
    );
    assert!(kernel.create(op, &origin.url(), "other").await.is_err());
    let pause = CancellationToken::new();
    let paused = kernel.run(id, &pause, |_| pause.cancel()).await?;
    assert_eq!(paused.phase, Phase::Paused);
    assert!((1..data.len() as u64).contains(&paused.offset));
    assert!(!root.join("products/download").exists());
    kernel.store.close().await;
    fs::write(root.join(format!("probe-{id}")), b"isolated")?;
    let mut cmd = tokio::process::Command::new(std::env::current_exe()?);
    crate::proc::no_console_window(&mut cmd);
    let output = cmd
        .args([
            "--exact",
            "kernel::tests::http_lifecycle_across_process_exit",
            "--nocapture",
        ])
        .env("FLUXDOWN_KERNEL_CRASH_ROOT", root)
        .env("FLUXDOWN_KERNEL_CRASH_ID", id)
        .kill_on_drop(true)
        .output()
        .await?;
    assert_eq!(
        output.status.code(),
        Some(73),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let mut kernel = Kernel::mount(root, client()?).await?;
    let recovered = kernel.recover(id).await?;
    assert_eq!(recovered.phase, Phase::Paused);
    assert!(recovered.offset > paused.offset && recovered.offset < data.len() as u64);
    let complete = kernel.run(id, &CancellationToken::new(), |_| {}).await?;
    assert_eq!(complete.phase, Phase::Complete);
    assert_eq!(complete.offset, data.len() as u64);
    assert_eq!(complete.generation, 3);
    assert_eq!(fs::read(root.join("products/download"))?, data);
    assert_eq!(
        kernel
            .run(id, &CancellationToken::new(), |_| {})
            .await?
            .revision,
        complete.revision
    );
    assert_eq!(origin.offsets(), [0, paused.offset, recovered.offset]);
    let deleted = kernel.delete(id).await?;
    assert_eq!(deleted.phase, Phase::Deleted);
    assert_eq!(kernel.delete(id).await?.revision, deleted.revision);
    assert!(!root.join("products/download").try_exists()?);
    kernel.store.close().await;
    origin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn interrupted_body_resumes_without_double_counting_or_deleting_replacement() -> Result<()> {
    let root = tempfile::tempdir()?;
    let data = vec![17; 262144];
    let origin = Origin::start(data.clone(), true).await?;
    let mut kernel = Kernel::mount(root.path(), client()?).await?;
    let record = kernel
        .create(Uuid::new_v4(), &origin.url(), "result")
        .await?;
    let mut samples = Vec::new();
    let done = kernel
        .run(&record.id, &CancellationToken::new(), |n| samples.push(n))
        .await?;
    assert_eq!(origin.offsets(), [0, 131072]);
    assert!(samples.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(done.offset, 262144);
    let product = root.path().join("products/result");
    assert_eq!(fs::read(&product)?, data);
    fs::rename(&product, root.path().join("saved"))?;
    fs::write(&product, &data)?;
    assert!(kernel.delete(&record.id).await.is_err());
    assert!(kernel.recover(&record.id).await.is_err());
    assert_eq!(fs::read(&product)?, data);
    kernel.store.close().await;
    origin.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn old_library_survives_exclusive_handoff_and_stale_write() -> Result<()> {
    let root = tempfile::tempdir()?;
    let op = Uuid::new_v4();
    let id = op.to_string();
    let (old, lease) = Db::open_exclusive(root.path()).await?;
    old.insert_task(
        &id,
        "https://example.org/legacy",
        "legacy",
        root.path().to_str().unwrap(),
        1,
        57,
        "",
        "",
        "",
        1,
    )
    .await?;
    assert!(Kernel::mount(root.path(), client()?).await.is_err());
    old.close().await;
    drop((old, lease));
    let mut kernel = Kernel::mount(root.path(), client()?).await?;
    assert!(
        kernel
            .create(op, "https://example.org/new", "legacy")
            .await
            .is_err()
    );
    let mut task = kernel
        .create(Uuid::new_v4(), "https://example.org/new", "new")
        .await?;
    let mut stale = task.clone();
    task.begin()?;
    kernel.store.save(&mut task).await?;
    assert!(kernel.store.save(&mut stale).await.is_err());
    assert_eq!(kernel.recover(&task.id).await?.phase, Phase::Paused);
    kernel.store.close().await;
    let (old, _lease) = Db::open_exclusive(root.path()).await?;
    let preserved = old.load_task_by_id(&id).await?.unwrap();
    assert_eq!(preserved.file_name, "legacy");
    assert_eq!(preserved.total_bytes, 57);
    old.close().await;
    Ok(())
}
