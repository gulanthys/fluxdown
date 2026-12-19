//! Offline only. The administrator excludes writers and protects the control
//! namespace before preparing it. This code cannot activate a machine pin.
use super::{Index, Registry, Role, deny, directory_chain, library};
use crate::{identity, open_regular};
use serde_json::{Value, json};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

fn create(path: &Path, value: &Value) -> io::Result<(u64, u64)> {
    let mut file = File::create_new(path)?;
    serde_json::to_writer(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    identity(&file)
}

fn scope(control: &Path, root: &Path, roles: &[Value]) -> io::Result<Value> {
    let chain = directory_chain(root)?;
    let mut grants = Vec::new();
    for role in roles {
        let path = control.join("pending.lock");
        let file = File::create_new(&path)?;
        let (volume, object) = identity(&file)?;
        file.sync_all()?;
        drop(file);
        let target = control.join(format!("{volume:x}-{object:x}.lock"));
        // The directory was empty except for the ledger and is exclusively
        // controlled by the administrator. Do not replace an existing entry.
        if target.try_exists()? {
            return Err(deny("unexpected deployment fence"));
        }
        fs::rename(path, target)?;
        grants.push(json!({"role":role,"fence":[volume,object]}));
    }
    Ok(json!({"root":root,"chain":chain,"grants":grants}))
}

impl Registry {
    /// Stage a single cold SQLite deployment without changing machine trust.
    /// `actual` is the independently inspected library identity, not a path hint.
    /// The caller must protect the namespace and exclude all other writers.
    ///
    /// ```no_run
    /// # fn stage(c: &std::path::Path, d: &std::path::Path, a: &std::path::Path, p: &std::path::Path, id: [u8;16]) -> std::io::Result<()> {
    /// fluxdown_storage_guard::Registry::stage_deployment(c, d, a, p, None, id, false)
    /// # }
    /// ```
    pub fn stage_deployment(
        control: &Path,
        data: &Path,
        agent: &Path,
        product: &Path,
        actual: Option<[u8; 16]>,
        library: [u8; 16],
        portable: bool,
    ) -> io::Result<()> {
        let control_chain = directory_chain(control)?;
        let root = directory_chain(data)?[0];
        for path in [data, agent, product] {
            let chain = directory_chain(path)?;
            if chain.contains(&control_chain[0]) || control_chain.contains(&chain[0]) {
                return Err(deny("control must be independent of managed roots"));
            }
        }
        let ledger = control.join("libraries");
        let ledger_id = identity(&open_regular(&ledger)?)?;
        for entry in fs::read_dir(control)? {
            if entry?.path() != ledger {
                return Err(deny("refusing to rebuild an existing deployment"));
            }
        }
        let object = identity(&open_regular(&data.join("flux_down.db"))?)?;
        let mut roles = vec![
            json!("engine"),
            json!("daemon"),
            json!("logSettings"),
            json!("cliConfig"),
        ];
        let mut scopes = Vec::new();
        if portable {
            let parent = data
                .parent()
                .filter(|_| data.ends_with("portable_data"))
                .ok_or_else(|| deny("not a portable layout"))?;
            roles.push(json!("portableProcess"));
            scopes.push(scope(control, parent, &[json!("legacyEngine")])?);
        }
        let mut workspace = scope(control, data, &roles)?;
        workspace["database"] =
            json!({"name":"flux_down.db","object":object,"library":actual,"prepared":library});
        scopes.push(workspace);
        scopes.push(scope(
            control,
            agent,
            &[
                json!("agent"),
                json!("desktopInstance"),
                json!("desktopLog"),
            ],
        )?);
        scopes.push(scope(
            control,
            product,
            &[json!({"product":{"library":library}})],
        )?);
        let doc = json!({"version":1,"revision":1,"scopes":scopes,"libraries":ledger_id});
        serde_json::from_value::<Index>(doc.clone())?.validate(control, None)?;
        if library::prepare_member(control, root, object, library)? != ledger_id {
            return Err(deny("deployment ledger changed"));
        }
        let index = create(&control.join("scopes.json"), &doc)?;
        let registry = Self::open(control, index)?;
        registry.verify_deployment(data, agent, product, actual, portable)?;
        create(
            &control.join("storage.json"),
            &json!({"version":1,"revision":1,"index":index,
            "control":control,"protectedNamespace":true,"legacyWritersExcluded":true,"sharedVisibility":true}),
        )?;
        #[cfg(unix)]
        crate::open_directory(control)?.sync_all()?;
        Ok(())
    }

    /// Verify the installed deployment as the runtime user, without creating a
    /// missing reservation or handing out a product capability before commit.
    ///
    /// ```no_run
    /// # fn verify(d: &std::path::Path, a: &std::path::Path, p: &std::path::Path) -> std::io::Result<()> {
    /// fluxdown_storage_guard::Registry::managed()?.verify_deployment(d, a, p, None, false)
    /// # }
    /// ```
    pub fn verify_deployment(
        self: &Arc<Self>,
        data: &Path,
        agent: &Path,
        product: &Path,
        actual: Option<[u8; 16]>,
        portable: bool,
    ) -> io::Result<()> {
        let engine = self.acquire(data, Role::Engine)?;
        let library = engine.verify_reservation(actual)?;
        for role in [Role::Daemon, Role::LogSettings, Role::CliConfig] {
            self.acquire(data, role)?.verify()?;
        }
        for role in [Role::Agent, Role::DesktopInstance, Role::DesktopLog] {
            self.acquire(agent, role)?.verify()?;
        }
        if portable {
            self.acquire(data, Role::PortableProcess)?.verify()?;
            self.acquire(
                data.parent().ok_or_else(|| deny("no legacy parent"))?,
                Role::LegacyEngine,
            )?
            .verify()?;
        }
        self.acquire_registered(product, Role::Product { library })?
            .verify()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staged_deployment_never_recreates_lost_reservation() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let data = root.join("data");
        let agent = data.join("agent");
        let product = root.join("downloads");
        let control = root.join("control");
        for dir in [&data, &agent, &product, &control] {
            fs::create_dir(dir)?;
        }
        let ledger = control.join("libraries");
        let member = data.join("flux_down.db");
        File::create_new(&member)?;
        fs::write(&ledger, b"FluxDown-Libraries:1\n")?;
        let stage =
            || Registry::stage_deployment(&control, &data, &agent, &product, None, [3; 16], false);
        stage()?;
        assert!(stage().is_err());
        let registry = Registry::open(
            &control,
            identity(&open_regular(&control.join("scopes.json"))?)?,
        )?;
        let reserve = || {
            registry
                .acquire(&data, Role::Engine)?
                .reserve_library(&member, [4; 16])
        };
        let mut binding = reserve()?;
        assert_eq!(binding.library(), [3; 16]);
        assert!(binding.bind([4; 16]).is_err());
        binding.bind([3; 16])?;
        assert!(binding.acquire_product(&product).is_err());
        binding.confirm()?;
        binding.acquire_product(&product)?.verify()?;
        drop(binding);
        assert!(
            registry
                .verify_deployment(&data, &agent, &product, None, false)
                .is_err()
        );
        registry.verify_deployment(&data, &agent, &product, Some([3; 16]), false)?;
        fs::write(&ledger, b"FluxDown-Libraries:1\n")?;
        assert!(reserve().is_err());
        Ok(())
    }
}
