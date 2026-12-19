//! Explicit offline operation. Never inferred from an absent machine pin.
use fluxdown_engine::db::Db;
use fluxdown_storage_guard::{Registry, open_regular, verify_lock};
use std::path::{Path, PathBuf};
use uuid::Uuid;

type Error = Box<dyn std::error::Error + Send + Sync>;
const USAGE: &str = "fluxdownd --provision-storage CONTROL DATA AGENT PRODUCT fresh|UUID --isolated [--portable] (cold database, protected control, old writers excluded, shared visibility); or --verify-storage DATA AGENT PRODUCT [--portable]";

fn portable_layout(data: &Path) -> Result<(), Error> {
    let root = data
        .parent()
        .filter(|_| data.ends_with("portable_data"))
        .ok_or(USAGE)?;
    open_regular(&root.join("portable"))?;
    for path in [
        "flux_down.db",
        "flux_down.db-shm",
        "flux_down.db-wal",
        "flux_down.db-journal",
        ".db_migration_pending",
        ".fluxdown-portable-v1",
        "settings.json",
        "logs",
        "icons",
        "bt_session",
        "plugins",
        "plugins-work",
        "bin",
    ]
    .into_iter()
    .map(|name| root.join(name))
    .chain([data.join(".db_migration_pending")])
    {
        match path.symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => {
                return Err(
                    "resolve the legacy portable layout offline before registration".into(),
                );
            }
        }
    }
    Ok(())
}

pub(super) async fn run(stage: bool) -> Result<(), Error> {
    let mut args = std::env::args_os().skip(2);
    let mut directory = || -> Result<PathBuf, Error> {
        let path = PathBuf::from(args.next().ok_or(USAGE)?);
        if !path.is_absolute() {
            return Err(USAGE.into());
        }
        fluxdown_storage_guard::open_directory(&path)?;
        Ok(path.canonicalize()?)
    };
    let control = stage.then(&mut directory).transpose()?;
    let data = directory()?;
    let agent = directory()?;
    let product = directory()?;
    let expected = if stage {
        let id = args.next().ok_or(USAGE)?;
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--isolated")) {
            return Err(USAGE.into());
        }
        if id == "fresh" {
            None
        } else {
            Some(*Uuid::parse_str(id.to_str().ok_or(USAGE)?)?.as_bytes())
        }
    } else {
        None
    };
    let portable = match args.next() {
        Some(flag) if flag == "--portable" && args.next().is_none() => true,
        None => false,
        _ => return Err(USAGE.into()),
    };
    if portable != data.ends_with("portable_data") {
        return Err(USAGE.into());
    }
    if portable {
        portable_layout(&data)?;
    }
    let path = data.join("flux_down.db");
    let member = open_regular(&path)?;
    let actual = Db::deployment_identity(&path).await?;
    verify_lock(&member, &path)?;
    if let Some(control) = control {
        if expected != actual {
            return Err("unexpected existing SQLite identity".into());
        }
        let id = actual.unwrap_or_else(|| *Uuid::new_v4().as_bytes());
        Registry::stage_deployment(&control, &data, &agent, &product, actual, id, portable)?;
    } else {
        Registry::managed()?.verify_deployment(&data, &agent, &product, actual, portable)?;
    }
    verify_lock(&member, &path)?;
    Ok(())
}
