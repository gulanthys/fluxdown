use super::drain::RootClaim;
use super::{FluxError, LocalHost, LocalHostConfig, Phase};
use crate::error::ErrorCodeDto;
use tokio::sync::oneshot;

fn empty_config() -> LocalHostConfig {
    LocalHostConfig {
        data_dir: String::new(),
        data_device: 0,
        data_object: 0,
        external_log_dir: None,
        external_log_device: None,
        external_log_object: None,
        save_dir: String::new(),
        platform: "test".to_owned(),
        device_name: None,
    }
}

#[tokio::test(start_paused = true)]
async fn timed_out_shutdown_keeps_the_root_and_refuses_even_a_different_config() {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&path).unwrap();
    let root = RootClaim::acquire(&path).expect("reserve first host");
    let (release, pending) = oneshot::channel();
    let mut host = LocalHost {
        phase: Phase::Draining(tokio::spawn(async move {
            pending.await.expect("release pending shutdown");
            drop(root);
            Ok(())
        })),
    };

    for _ in 0..2 {
        assert!(matches!(
            host.shutdown().await,
            Err(FluxError::Transport { .. })
        ));
        assert!(matches!(
            host.open(&empty_config()).await,
            Err(FluxError::Transport { .. })
        ));
        assert!(RootClaim::acquire(&path).is_err());
    }
    release
        .send(())
        .expect("exit waiter was detached or aborted");
    host.shutdown().await.expect("join the original retirement");
    drop(RootClaim::acquire(&path).expect("second core may take over after exit"));
    std::fs::remove_dir(path).unwrap();
    assert!(matches!(
        host.open(&empty_config()).await,
        Err(FluxError::Rpc {
            code: ErrorCodeDto::InvalidArgument,
            ..
        })
    ));
}

#[cfg(unix)]
#[test]
fn draining_root_excludes_alias_descendant_and_renamed_directory() -> std::io::Result<()> {
    let base = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let root = base.join("private/data");
    let alias = base.join("alias");
    let renamed = base.join("moved");
    std::fs::create_dir_all(root.join("agent"))?;
    std::os::unix::fs::symlink(base.join("private"), &alias)?;
    let held = RootClaim::acquire(&root).unwrap();
    assert!(RootClaim::acquire(&alias.join("data")).is_err());
    assert!(RootClaim::acquire(&root.join("agent")).is_err());
    assert!(RootClaim::acquire(&base).is_err());
    assert!(RootClaim::acquire(&alias).is_err());
    std::fs::rename(&root, &renamed)?;
    assert!(RootClaim::acquire(&renamed).is_err());
    drop(held);
    drop(RootClaim::acquire(&renamed).unwrap());
    std::fs::remove_dir_all(base)
}

#[tokio::test]
async fn replaced_root_or_incomplete_log_authority_never_starts_a_writer() -> std::io::Result<()> {
    let base = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let data = base.join("data");
    std::fs::create_dir_all(&data)?;
    let pinned = fluxdown_storage_guard::open_directory(&data)?;
    let (data_device, data_object) = fluxdown_storage_guard::identity(&pinned)?;
    let mut config = LocalHostConfig {
        data_dir: data.display().to_string(),
        data_device,
        data_object,
        external_log_dir: Some(base.join("logs").display().to_string()),
        ..empty_config()
    };
    let mut host = LocalHost::default();
    assert!(host.open(&config).await.is_err());
    assert!(!base.join("logs").exists());
    assert!(data.read_dir()?.next().is_none());
    config.external_log_dir = None;
    #[cfg(unix)]
    {
        let outside = base.join("outside");
        std::fs::create_dir(&outside)?;
        std::os::unix::fs::symlink(&outside, data.join("agent"))?;
        assert!(host.open(&config).await.is_err());
        assert!(outside.read_dir()?.next().is_none());
        std::fs::remove_file(data.join("agent"))?;
    }
    std::fs::rename(&data, base.join("original"))?;
    std::fs::create_dir(&data)?;
    assert!(host.open(&config).await.is_err());
    assert!(data.read_dir()?.next().is_none());
    assert!(base.join("original").read_dir()?.next().is_none());
    drop(pinned);
    std::fs::remove_dir_all(base)
}

#[tokio::test]
async fn cancelled_retirement_cannot_be_mistaken_for_idle() {
    let task = tokio::spawn(std::future::pending::<Result<(), FluxError>>());
    task.abort();
    let mut host = LocalHost {
        phase: Phase::Draining(task),
    };
    assert!(host.shutdown().await.is_err());
    assert!(matches!(
        host.open(&empty_config()).await,
        Err(FluxError::Closed)
    ));
}
