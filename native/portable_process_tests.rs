use super::{DATA_DIR, INTENT, RUNNING, admit_with, running_lease};
use crate::storage_fixture as fixture;
use fluxdown_storage_guard::Role;
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::Path;

fn with_layout(label: &str, test: impl FnOnce(&Path) -> io::Result<()>) -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("fluxdown-gate-{label}-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let result = File::create_new(dir.join("portable")).and_then(|_| test(&dir));
    let cleanup = fs::remove_dir_all(dir);
    result.and(cleanup)
}

#[test]
fn portable_update_closes_admission_before_draining_running_processes() -> io::Result<()> {
    with_layout("drain", |dir| {
        let exe = dir.join("fluxdown-agent.exe");
        let data = dir.join(DATA_DIR);
        fs::create_dir(&data)?;
        let registry = fixture::provision(
            &dir.join("control"),
            &[(&data, &["engine", "portableProcess"])],
        )?;
        let register = |path: &Path| registry.acquire(path, Role::PortableProcess);
        let start = || admit_with(&exe, register, |scope| running_lease(scope.unwrap()));
        let old = start()?.unwrap();
        let second = start()?.unwrap();
        let engine = registry.acquire(&data, Role::Engine)?;
        assert!(engine.open_portable_gate(INTENT).is_err());
        let updater = register(&data)?;
        assert!(updater.open_portable_gate("engine.lock").is_err());
        assert!(!data.join("engine.lock").exists());
        let intent = updater.open_portable_gate(INTENT)?;
        let probe = |blocked: bool| -> io::Result<()> {
            let output = std::process::Command::new(std::env::current_exe()?)
                .args(["--ignored", "portable_gate_child_probe"])
                .env("TEST_PORTABLE_GATE_ROOT", dir)
                .env(
                    "TEST_PORTABLE_GATE_BLOCKED",
                    if blocked { "yes" } else { "no" },
                )
                .output()?;
            assert!(output.status.success(), "{output:?}");
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            Ok(())
        };
        probe(false)?;
        intent.try_lock().map_err(io::Error::from)?;
        probe(true)?;
        let worker = updater.open_portable_gate(RUNNING)?;
        assert!(matches!(worker.try_lock(), Err(TryLockError::WouldBlock)));
        assert!(start()?.is_none());
        drop(old);
        assert!(matches!(worker.try_lock(), Err(TryLockError::WouldBlock)));
        drop(second);
        worker.try_lock().map_err(io::Error::from)?;
        updater.verify_portable_gate(INTENT, &intent)?;
        updater.verify_portable_gate(RUNNING, &worker)?;
        drop((worker, intent));
        assert!(start()?.is_some());
        Ok(())
    })
}

#[test]
#[ignore = "isolated child of the portable update drain test"]
fn portable_gate_child_probe() -> io::Result<()> {
    let dir = std::path::PathBuf::from(std::env::var_os("TEST_PORTABLE_GATE_ROOT").unwrap());
    let control = dir.join("control").canonicalize()?;
    let pin = fluxdown_storage_guard::identity(&File::open(control.join("scopes.json"))?)?;
    let registry = fluxdown_storage_guard::Registry::open(&control, pin)?;
    let result = admit_with(
        &dir.join("fluxdown-desktop.exe"),
        |path| registry.acquire(path, Role::PortableProcess),
        |scope| running_lease(scope.unwrap()),
    )?;
    assert_eq!(
        result.is_none(),
        std::env::var("TEST_PORTABLE_GATE_BLOCKED").unwrap() == "yes"
    );
    Ok(())
}

#[test]
fn missing_registration_never_creates_gate_or_admits_a_process() -> io::Result<()> {
    with_layout("missing", |dir| {
        let exe = dir.join("fluxdown-agent.exe");
        let data = dir.join(DATA_DIR);
        let deny = |_: &Path| Err(io::Error::from(io::ErrorKind::PermissionDenied));
        assert!(admit_with(&exe, deny, |_| Ok(())).is_err());
        assert!(!data.exists());
        fs::create_dir(&data)?;
        let registry = fixture::provision(&dir.join("control"), &[(&data, &["engine"])])?;
        let register = |path: &Path| registry.acquire(path, Role::PortableProcess);
        assert!(admit_with(&exe, register, |_| Ok(())).is_err());
        assert!(data.read_dir()?.next().is_none());
        fs::remove_file(dir.join("portable"))?;
        assert_eq!(
            admit_with(&exe, register, |scope| Ok(scope.is_none()))?,
            Some(true)
        );
        Ok(())
    })
}

#[test]
fn redirected_or_replaced_gates_cannot_authorize_an_update() -> io::Result<()> {
    with_layout("changed", |dir| {
        let data = dir.join(DATA_DIR);
        fs::create_dir(&data)?;
        let registry = fixture::provision(&dir.join("control"), &[(&data, &["portableProcess"])])?;
        let scope = registry.acquire(&data, Role::PortableProcess)?;
        let unrelated = dir.join("unrelated");
        fs::write(&unrelated, b"preserve")?;
        fs::hard_link(&unrelated, data.join(INTENT))?;
        assert!(scope.open_portable_gate(INTENT).is_err());
        assert_eq!(fs::read(unrelated)?, b"preserve");
        let owner = scope.open_portable_gate(RUNNING)?;
        owner.try_lock().map_err(io::Error::from)?;
        #[cfg(unix)]
        {
            fs::rename(data.join(RUNNING), data.join("old"))?;
            assert!(scope.verify_portable_gate(RUNNING, &owner).is_err());
            assert!(!data.join(RUNNING).exists());
            File::create_new(data.join(RUNNING))?;
            assert!(scope.verify_portable_gate(RUNNING, &owner).is_err());
        }
        #[cfg(windows)]
        assert!(fs::rename(data.join(RUNNING), data.join("old")).is_err());
        Ok(())
    })
}
