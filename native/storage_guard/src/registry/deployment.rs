//! The system administrator pins a single, immutable deployment revision.
//! The pin is independent of data roots, the user profile and the process environment.
use super::{Id, Registry, deny};
use serde::Deserialize;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

const MAX_DECLARATION: usize = 16 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Deployment {
    version: u32,
    control: PathBuf,
    index: Id,
    revision: u64,
    // Assertions by the administrator, not facts discoverable by examining a candidate.
    protected_namespace: bool,
    legacy_writers_excluded: bool,
    shared_visibility: bool,
}

fn from_declaration(bytes: &[u8]) -> io::Result<Arc<Registry>> {
    if bytes.len() > MAX_DECLARATION {
        return Err(deny("oversized storage declaration"));
    }
    let deployment: Deployment = serde_json::from_slice(bytes)?;
    if deployment.version != 1
        || !deployment.control.is_absolute()
        || !deployment.protected_namespace
        || !deployment.legacy_writers_excluded
        || !deployment.shared_visibility
    {
        return Err(deny("storage deployment does not guarantee isolation"));
    }
    let registry = Registry::open(&deployment.control, deployment.index)?;
    if registry.index.revision != deployment.revision {
        return Err(deny("storage deployment revision changed"));
    }
    Ok(registry)
}

#[cfg(all(unix, not(any(target_os = "android", target_os = "ios"))))]
fn system_registry() -> io::Result<Arc<Registry>> {
    use std::io::Read as _;
    use std::os::unix::fs::MetadataExt as _;
    use std::path::Path;

    // /etc is a symlink on macOS. Start at the protected physical location.
    let path = if cfg!(target_os = "macos") {
        Path::new("/private/etc/fluxdown/storage.json")
    } else {
        Path::new("/etc/fluxdown/storage.json")
    };
    let mut parent = PathBuf::new();
    for part in path
        .parent()
        .ok_or_else(|| deny("no declaration directory"))?
        .components()
    {
        parent.push(part);
        let meta = crate::open_directory(&parent)?.metadata()?;
        if meta.uid() != 0 || meta.mode() & 0o022 != 0 {
            return Err(deny("unprotected storage declaration directory"));
        }
    }
    let file = crate::open_regular(path)?;
    let meta = file.metadata()?;
    if meta.uid() != 0 || meta.mode() & 0o022 != 0 {
        return Err(deny("unprotected storage declaration"));
    }
    let mut bytes = Vec::new();
    (&file)
        .take(MAX_DECLARATION as u64 + 1)
        .read_to_end(&mut bytes)?;
    let registry = from_declaration(&bytes)?;
    crate::verify_lock(&file, path)?;
    Ok(registry)
}

#[cfg(windows)]
fn system_registry() -> io::Result<Arc<Registry>> {
    use winreg::RegKey;
    use winreg::enums::{HKEY_LOCAL_MACHINE, KEY_READ, KEY_WOW64_64KEY, REG_SZ};
    use winreg::types::FromRegValue as _;

    let key = RegKey::predef(HKEY_LOCAL_MACHINE)
        .open_subkey_with_flags(r"SOFTWARE\FluxDown", KEY_READ | KEY_WOW64_64KEY)?;
    let value = key.get_raw_value("StorageDeployment")?;
    if value.vtype != REG_SZ || value.bytes.len() > 2 * (MAX_DECLARATION + 1) {
        return Err(deny("invalid machine storage declaration"));
    }
    from_declaration(String::from_reg_value(&value)?.as_bytes())
}

impl Registry {
    /// Resolve the system-wide deployment, never a caller-selected file.
    /// The administrator must protect the control directory, fence names and
    /// machine declaration, and exclude non-participating writers before activation.
    ///
    /// ```no_run
    /// let registry = fluxdown_storage_guard::Registry::managed()?;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    #[cfg(any(windows, all(unix, not(any(target_os = "android", target_os = "ios")))))]
    pub fn managed() -> io::Result<Arc<Self>> {
        system_registry().map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("cannot open managed storage registry: {error}"),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::from_declaration;
    use crate::Role;
    use serde_json::json;
    use std::{fs, io};

    #[test]
    fn deployment_requires_matching_pin_revision_and_isolation() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let root = base.join("root");
        fs::create_dir(&control)?;
        fs::create_dir(&root)?;
        let pin = super::super::tests::provision(&control, &[&root])?;
        let declaration = json!({
            "version": 1, "control": control, "index": pin, "revision": 1,
            "protectedNamespace": true, "legacyWritersExcluded": true, "sharedVisibility": true
        });
        for (field, bad) in [
            ("version", json!(2)),
            ("revision", json!(2)),
            ("index", json!([pin.0, pin.1 ^ 1])),
            ("protectedNamespace", json!(false)),
            ("legacyWritersExcluded", json!(false)),
            ("sharedVisibility", json!(false)),
            ("control", json!(".")),
        ] {
            let mut invalid = declaration.clone();
            invalid[field] = bad;
            assert!(
                from_declaration(&serde_json::to_vec(&invalid)?).is_err(),
                "{field}"
            );
        }
        let registry = from_declaration(&serde_json::to_vec(&declaration)?)?;
        registry.acquire(&root, Role::Agent)?.verify()?;
        Ok(())
    }
}
