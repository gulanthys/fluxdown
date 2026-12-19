//! Read side of the deployment-owned scope index. The provisioner owns the
//! namespace, excludes old writers and takes the index exclusively for updates.
//! Never reconstruct a missing control file from an application's data directory.
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Deserialize;

use crate::{exclusive, identity, open_leaf, verify_lock};

#[cfg(any(
    test,
    windows,
    all(unix, not(any(target_os = "android", target_os = "ios")))
))]
mod deployment;
mod library;
mod product;
#[cfg(any(
    test,
    windows,
    all(unix, not(any(target_os = "android", target_os = "ios")))
))]
mod provision;
pub use library::{LibraryBinding, PostgresTarget};

type Id = (u64, u64);
const MAX_INDEX_BYTES: u64 = 4 * 1024 * 1024;

/// Independently fenced writers. Private roles may share one explicitly
/// provisioned layout; a product root must have a single library owner.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    Agent,
    Daemon,
    Engine,
    LegacyEngine,
    PortableProcess,
    DesktopInstance,
    DesktopLog,
    AgentEndpoint,
    DaemonEndpoint,
    SetupCopy,
    CliConfig,
    LogSettings,
    Product { library: [u8; 16] },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    role: Role,
    fence: Id,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    root: PathBuf,
    // Leaf first. A moved directory remains the same object but not the same scope.
    chain: Vec<Id>,
    grants: Vec<Grant>,
    database: Option<library::Database>,
    postgres: Option<PostgresTarget>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    version: u32,
    revision: u64,
    scopes: Vec<Scope>,
    libraries: Option<Id>,
}

/// A pinned, shared snapshot of a protected index. Provisioning and directory
/// isolation are deployment obligations, not properties inferred from filenames.
pub struct Registry {
    index: Index,
    file: File,
    path: PathBuf,
}

/// Holds both the exclusive fence and the index version until the last worker exits.
pub struct ScopeLease {
    // Release children before their authority. Only an engine scope fills this map.
    products: std::sync::Mutex<HashMap<usize, ScopeLease>>,
    fence: File,
    registry: Arc<Registry>,
    scope: usize,
    fence_path: PathBuf,
    requested: PathBuf,
    role: Role,
}

fn deny(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, reason)
}

fn directory_chain(root: &Path) -> io::Result<Vec<Id>> {
    if !root.is_absolute() || root.canonicalize()?.as_os_str() != root.as_os_str() {
        return Err(deny("scope must use the canonical absolute directory"));
    }
    let mut chain = Vec::new();
    for path in root.ancestors() {
        chain.push(identity(&crate::open_directory(path)?)?);
    }
    Ok(chain)
}

impl Scope {
    fn product(&self) -> Option<[u8; 16]> {
        match self.grants.as_slice() {
            [
                Grant {
                    role: Role::Product { library },
                    ..
                },
            ] => Some(*library),
            _ => None,
        }
    }

    fn workspace(&self) -> bool {
        self.grants.iter().any(|grant| grant.role == Role::Engine)
    }

    fn compatible_grants(&self) -> bool {
        let grants = &self.grants;
        if grants.len() <= 1 {
            return !grants.is_empty();
        }
        grants.iter().all(|g| {
            matches!(
                g.role,
                Role::Daemon
                    | Role::Engine
                    | Role::LogSettings
                    | Role::CliConfig
                    | Role::PortableProcess
            )
        }) || grants.iter().all(|g| {
            matches!(
                g.role,
                Role::Agent | Role::DesktopInstance | Role::DesktopLog
            )
        }) || grants
            .iter()
            .all(|g| matches!(g.role, Role::AgentEndpoint | Role::DesktopInstance))
    }

    fn accepts_child(&self, child: &Self) -> bool {
        // Both names and the complete identity suffix must agree. A bind alias
        // or a missing intermediate registration is not a layout edge.
        if child.root.parent() != Some(&self.root) || child.chain.get(1..) != Some(&self.chain) {
            return false;
        }
        (self.workspace()
            && child.root.ends_with("agent")
            && child.grants.iter().any(|g| g.role == Role::Agent))
            || (self.grants[0].role == Role::LegacyEngine
                && child.root.ends_with("portable_data")
                && child.workspace())
    }
}

impl Index {
    fn validate(&self, control: &Path, requested_volume: Option<u64>) -> io::Result<()> {
        if self.version != 1 || self.revision == 0 || self.scopes.is_empty() {
            return Err(deny("invalid storage index or revision"));
        }
        let control_chain = directory_chain(control)?;
        let mut roots = HashMap::new();
        let mut locations = HashMap::new();
        let mut live_volumes = HashSet::from([control_chain[0].0]);
        live_volumes.extend(requested_volume);
        let mut fences = HashSet::new();
        let mut libraries = HashSet::new();
        let mut targets = HashSet::new();
        for scope in &self.scopes {
            let root = scope
                .chain
                .first()
                .ok_or_else(|| deny("missing root identity"))?;
            if !scope.root.is_absolute()
                || scope.root.ancestors().count() != scope.chain.len()
                || scope
                    .root
                    .components()
                    .any(|c| c == std::path::Component::ParentDir)
                || control.starts_with(&scope.root)
                || scope.root.starts_with(control)
                || control_chain.contains(root)
                || scope.chain.contains(&control_chain[0])
                || locations.insert(scope.root.as_path(), scope).is_some()
                || roots.insert(*root, scope).is_some()
            {
                return Err(deny("overlapping storage scopes"));
            }
            match scope.product() {
                Some(library) if library == [0; 16] || self.libraries.is_none() => {
                    return Err(deny("product scope without library authority"));
                }
                Some(_) => {}
                None => {
                    live_volumes.insert(root.0);
                }
            }
            if let Some(database) = &scope.database {
                database.validate(scope, self.libraries)?;
                if database
                    .assignment()
                    .is_some_and(|id| !libraries.insert(id))
                {
                    return Err(deny("duplicate library assignment"));
                }
            }
            if let Some(pg) = &scope.postgres
                && (!scope.workspace()
                    || scope.database.is_some()
                    || self.libraries.is_none()
                    || !pg.valid(self.revision)
                    || !libraries.insert(pg.library)
                    || !targets.insert((pg.system, pg.database, pg.namespace)))
            {
                return Err(deny("ambiguous PostgreSQL assignment"));
            }
            let grants = &scope.grants;
            let mut roles = HashSet::new();
            if !scope.compatible_grants()
                || grants
                    .iter()
                    .any(|grant| !roles.insert(grant.role) || !fences.insert(grant.fence))
            {
                return Err(deny("ambiguous storage grants"));
            }
        }
        if self.libraries.is_some_and(|id| fences.contains(&id)) {
            return Err(deny("library ledger aliases a fence"));
        }
        for scope in &self.scopes {
            // An offline product volume is not a prerequisite for bringing up
            // unrelated private writers. Its pinned names AND identities remain
            // reserved. Never waive live checks on the volume being claimed.
            if live_volumes.contains(&scope.chain[0].0)
                && directory_chain(&scope.root)? != scope.chain
            {
                return Err(deny("registered directory or ancestor changed"));
            }
            if let Some(parent) = scope
                .root
                .ancestors()
                .skip(1)
                .find_map(|p| locations.get(p))
                && !parent.accepts_child(scope)
            {
                return Err(deny("overlapping registered paths"));
            }
            // Checking the nearest registered ancestor of every scope checks
            // each edge once, independently of the order in the index.
            if let Some(parent) = scope.chain.iter().skip(1).find_map(|id| roots.get(id))
                && !parent.accepts_child(scope)
            {
                return Err(deny("overlapping storage scopes"));
            }
        }
        Ok(())
    }
}

impl Registry {
    /// Open an administrator-pinned or isolated sandbox registry. `expected` must
    /// come from trusted provisioning, never by inspecting the candidate itself.
    ///
    /// ```no_run
    /// let index = fluxdown_storage_guard::Registry::open(std::path::Path::new("/control"), (1, 42))?;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub fn open(control: &Path, expected: (u64, u64)) -> io::Result<Arc<Self>> {
        let path = control.join("scopes.json");
        let file = open_leaf(&path, false)?;
        if identity(&file)? != expected {
            return Err(deny("untrusted storage index"));
        }
        file.try_lock_shared().map_err(io::Error::from)?;
        verify_lock(&file, &path)?;
        let mut bytes = Vec::new();
        if (&file).take(MAX_INDEX_BYTES + 1).read_to_end(&mut bytes)? as u64 > MAX_INDEX_BYTES {
            return Err(deny("oversized storage index"));
        }
        let index: Index = serde_json::from_slice(&bytes)?;
        index.validate(control, None)?;
        Ok(Arc::new(Self { index, file, path }))
    }

    /// Acquire an exact, pre-registered role. No parent expansion, path alias,
    /// missing entry or fallback to a second index is accepted.
    ///
    /// ```no_run
    /// # use fluxdown_storage_guard::{Registry, Role};
    /// # fn start(index: std::sync::Arc<Registry>, root: &std::path::Path) -> std::io::Result<()> {
    /// let lease = index.acquire(root, Role::Agent)?;
    /// lease.verify()?;
    /// # Ok(()) }
    /// ```
    pub fn acquire(self: &Arc<Self>, root: &Path, role: Role) -> io::Result<ScopeLease> {
        if matches!(role, Role::Product { .. }) {
            return Err(deny("product scope requires a bound library"));
        }
        self.acquire_registered(root, role)
    }

    fn acquire_registered(self: &Arc<Self>, root: &Path, role: Role) -> io::Result<ScopeLease> {
        if !root.is_absolute() {
            return Err(deny("storage root must be absolute"));
        }
        let requested = crate::open_directory(root)?;
        let requested_id = identity(&requested)?;
        let canonical = root.canonicalize()?;
        if matches!(role, Role::Product { .. }) && root.as_os_str() != canonical.as_os_str() {
            return Err(deny("product scope requires its pinned location"));
        }
        self.index.validate(
            self.path
                .parent()
                .ok_or_else(|| deny("missing control directory"))?,
            Some(requested_id.0),
        )?;
        let (scope, grant) = self
            .index
            .scopes
            .iter()
            .enumerate()
            .find_map(|(i, entry)| {
                if entry.root != canonical {
                    return None;
                }
                entry
                    .grants
                    .iter()
                    .find(|grant| grant.role == role)
                    .map(|grant| (i, grant))
            })
            .ok_or_else(|| deny("role not registered for this scope"))?;
        if self.index.scopes[scope].chain.first() != Some(&requested_id) {
            return Err(deny("requested directory changed"));
        }
        let (volume, object) = grant.fence;
        let fence_path = self
            .path
            .with_file_name(format!("{volume:x}-{object:x}.lock"));
        let fence = open_leaf(&fence_path, false)?;
        if identity(&fence)? != grant.fence || grant.fence == identity(&self.file)? {
            return Err(deny("storage fence changed"));
        }
        if role == Role::PortableProcess {
            if !canonical.ends_with("portable_data") {
                return Err(deny("portable gate outside the registered layout"));
            }
            // Only the namespace pin is shared. Admission and draining are
            // serialized by the two gate files, never by the engine fence.
            fence.try_lock_shared().map_err(io::Error::from)?;
        } else if !exclusive(&fence)? {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let lease = ScopeLease {
            products: Default::default(),
            fence,
            registry: self.clone(),
            scope,
            fence_path,
            requested: root.to_owned(),
            role,
        };
        lease.verify()?;
        Ok(lease)
    }
}

impl ScopeLease {
    /// Pin the caller's log directory and restrict checks to its current and rotated files.
    /// The writer must check the live scope and its process lock on every call as well.
    ///
    /// ```no_run
    /// # fn start(scope: &fluxdown_storage_guard::ScopeLease, dir: &std::path::Path) -> std::io::Result<()> {
    /// let check = scope.pin_logs()?;
    /// scope.verify()?;
    /// check(&dir.join("logs/desktop.log"), None)
    /// # }
    /// ```
    pub fn pin_logs(
        &self,
    ) -> io::Result<impl Fn(&Path, Option<&File>) -> io::Result<()> + Send + Sync + 'static + use<>>
    {
        let (active, rotated) = match self.role {
            Role::DesktopLog => ("desktop.log", "desktop.log.1"),
            Role::Agent => ("agent.log", "agent.log.1"),
            _ => return Err(deny("not a diagnostic writer")),
        };
        self.verify()?;
        let dir = self.requested.join("logs");
        match std::fs::create_dir(&dir) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let pinned = crate::open_directory(&dir)?;
        self.verify()?;
        Ok(move |path: &Path, file: Option<&File>| {
            if path.parent() != Some(dir.as_path())
                || !(path.ends_with(active) || path.ends_with(rotated))
                || identity(&pinned)? != identity(&crate::open_directory(&dir)?)?
            {
                return Err(deny("unregistered or replaced log member"));
            }
            if let Some(file) = file {
                return verify_lock(file, path);
            }
            match open_leaf(path, false) {
                Ok(_) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            }
        })
    }

    fn gate_path(&self, name: &str) -> io::Result<PathBuf> {
        if self.role != Role::PortableProcess
            || !matches!(name, ".update-intent.lock" | ".update-process.lock")
        {
            return Err(deny("not a portable process gate"));
        }
        self.verify()?;
        Ok(self.requested.join(name))
    }

    /// Open only the two shared portable process gates without following redirects.
    ///
    /// ```no_run
    /// # fn open(scope: &fluxdown_storage_guard::ScopeLease) -> std::io::Result<()> {
    /// let file = scope.open_portable_gate(".update-intent.lock")?;
    /// scope.verify_portable_gate(".update-intent.lock", &file)
    /// # }
    /// ```
    pub fn open_portable_gate(&self, name: &str) -> io::Result<File> {
        let path = self.gate_path(name)?;
        let file = open_leaf(&path, true)?;
        verify_lock(&file, &path)?;
        Ok(file)
    }

    /// Recheck both the original registration and the locked object after waiting.
    ///
    /// ```no_run
    /// # fn check(scope: &fluxdown_storage_guard::ScopeLease, file: &std::fs::File) -> std::io::Result<()> {
    /// scope.verify_portable_gate(".update-process.lock", file)
    /// # }
    /// ```
    pub fn verify_portable_gate(&self, name: &str, file: &File) -> io::Result<()> {
        verify_lock(file, &self.gate_path(name)?)
    }

    /// A database grant cannot authorize creating an engine lock in another directory.
    ///
    /// ```no_run
    /// # fn check(scope: &fluxdown_storage_guard::ScopeLease, dir: &std::path::Path) -> std::io::Result<()> {
    /// scope.check_workspace(dir)
    /// # }
    /// ```
    pub fn check_workspace(&self, dir: &Path) -> io::Result<()> {
        self.verify()?;
        let scope = &self.registry.index.scopes[self.scope];
        if self.role != Role::Engine
            || dir.canonicalize()? != scope.root
            || identity(&crate::open_directory(dir)?)? != scope.chain[0]
        {
            return Err(deny("unregistered engine workspace"));
        }
        Ok(())
    }

    /// Require distinct workspace and external database grants from one pinned index.
    ///
    /// ```no_run
    /// # fn check(work: &fluxdown_storage_guard::ScopeLease, db: &fluxdown_storage_guard::ScopeLease, dir: &std::path::Path) -> std::io::Result<()> {
    /// work.check_external_workspace(dir, db)
    /// # }
    /// ```
    pub fn check_external_workspace(&self, dir: &Path, member: &Self) -> io::Result<()> {
        self.check_workspace(dir)?;
        if !Arc::ptr_eq(&self.registry, &member.registry)
            || self.scope == member.scope
            || member.role != Role::Engine
        {
            return Err(deny(
                "external database requires a distinct grant in the same index",
            ));
        }
        member.verify()
    }

    /// Revalidate the held fence and complete directory binding before an effect.
    ///
    /// ```no_run
    /// # fn write(lease: &fluxdown_storage_guard::ScopeLease) -> std::io::Result<()> {
    /// lease.verify()?;
    /// # Ok(()) }
    /// ```
    pub fn verify(&self) -> io::Result<()> {
        verify_lock(&self.registry.file, &self.registry.path)?;
        verify_lock(&self.fence, &self.fence_path)?;
        let scope = &self.registry.index.scopes[self.scope];
        if self.requested.canonicalize()? != scope.root
            || Some(&identity(&crate::open_directory(&self.requested)?)?) != scope.chain.first()
            || directory_chain(&scope.root)? != scope.chain
        {
            return Err(deny("storage root changed"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Registry, Role, directory_chain, identity};
    use serde_json::json;
    use std::fs::{self, File};
    use std::io;
    use std::path::Path;

    pub(super) fn provision(control: &Path, roots: &[&Path]) -> io::Result<(u64, u64)> {
        let mut scopes = Vec::new();
        for root in roots {
            let temp = control.join("new-fence");
            let id = identity(&File::create_new(&temp)?)?;
            fs::rename(&temp, control.join(format!("{:x}-{:x}.lock", id.0, id.1)))?;
            scopes.push(json!({
                "root": root, "chain": directory_chain(root)?,
                "grants": [{"role": "agent", "fence": id}]
            }));
        }
        let path = control.join("scopes.json");
        fs::write(
            &path,
            json!({"version":1, "revision":1, "scopes":scopes}).to_string(),
        )?;
        identity(&File::open(path)?)
    }

    #[test]
    fn offline_product_retains_both_path_and_identity_reservations() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let data = base.join("data");
        let output = base.join("output");
        for dir in [&control, &data, &output] {
            fs::create_dir(dir)?;
        }
        let pin = provision(&control, &[&data, &output])?;
        let index = control.join("scopes.json");
        let ledger = control.join("libraries");
        fs::write(&ledger, b"FluxDown-Libraries:1\n")?;
        let mut doc: serde_json::Value = serde_json::from_slice(&fs::read(&index)?)?;
        doc["libraries"] = json!(identity(&File::open(&ledger)?)?);
        doc["scopes"][1]["grants"][0]["role"] = json!({"product":{"library":([1u8;16])}});
        fs::remove_dir(&output)?;
        let open = |doc: &serde_json::Value| {
            fs::write(&index, serde_json::to_vec(doc)?)?;
            Registry::open(&control, pin)
        };
        // Same volume: a rename into the private tree cannot be ruled out.
        assert!(open(&doc).is_err());
        // A pinned identity on a distinct, currently unavailable volume.
        let private = directory_chain(&data)?[0];
        doc["scopes"][1]["chain"][0] = json!([private.0 ^ 1, 7]);
        open(&doc)?.acquire(&data, Role::Agent)?.verify()?;
        assert!(!output.try_exists()?);
        let mut nested = doc.clone();
        nested["scopes"][1]["root"] = json!(data.join("offline"));
        nested["scopes"][1]["chain"]
            .as_array_mut()
            .unwrap()
            .insert(1, json!([private.0 ^ 1, 8]));
        assert!(open(&nested).is_err());
        doc["scopes"][1]["chain"][1] = json!(private);
        assert!(open(&doc).is_err());
        Ok(())
    }

    #[test]
    fn postgres_transfer_requires_a_unique_fenced_assignment() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let first = base.join("first");
        let second = base.join("second");
        for dir in [&control, &first, &second] {
            fs::create_dir(dir)?;
        }
        let output = base.join("output");
        fs::create_dir(&output)?;
        let pin = provision(&control, &[&first, &second, &output])?;
        let path = control.join("scopes.json");
        let mut index: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        let ledger = control.join("libraries");
        fs::write(&ledger, b"FluxDown-Libraries:1\n")?;
        index["libraries"] = json!(identity(&File::open(&ledger)?)?);
        index["scopes"][2]["grants"][0]["role"] = json!({"product":{"library":([1u8;16])}});
        let target = json!({"library": ([1u8; 16]), "system": 7, "database": 8,
            "namespace": 9, "node":"primary-a", "revision":1,
            "former_primary_fenced":true, "history_verified":true});
        for i in 0..2 {
            index["scopes"][i]["grants"][0]["role"] = json!("engine");
            index["scopes"][i]["postgres"] = target.clone();
        }
        let open = |value: &serde_json::Value| {
            fs::write(&path, value.to_string())?;
            Registry::open(&control, pin)
        };
        assert!(open(&index).is_err());
        index["scopes"][1]["postgres"] = json!(null);
        let registry = open(&index)?;
        let held = registry.acquire(&first, Role::Engine)?;
        assert_eq!(held.postgres_target()?.node, "primary-a");
        held.acquire_postgres_product(&output)?.verify()?;
        assert!(
            registry
                .acquire(&second, Role::Engine)?
                .acquire_postgres_product(&output)
                .is_err()
        );
        assert!(registry.acquire(&first, Role::Engine).is_err());
        assert!(
            registry
                .acquire(&second, Role::Engine)?
                .postgres_target()
                .is_err()
        );
        drop(held);
        drop(registry);
        index["revision"] = json!(2);
        assert!(open(&index).is_err());
        index["scopes"][0]["postgres"]["revision"] = json!(2);
        index["scopes"][0]["postgres"]["node"] = json!("primary-b");
        for field in ["former_primary_fenced", "history_verified"] {
            index["scopes"][0]["postgres"][field] = json!(false);
            assert!(open(&index).is_err());
            index["scopes"][0]["postgres"][field] = json!(true);
        }
        let held = open(&index)?.acquire(&first, Role::Engine)?;
        assert_eq!(held.postgres_target()?.node, "primary-b");
        fs::write(ledger, b"torn")?;
        assert!(held.postgres_target().is_err());
        assert!(held.acquire_postgres_product(&output).is_err());
        Ok(())
    }

    #[test]
    fn only_pinned_roles_can_hold_a_scope_and_unrelated_scopes_remain_available() -> io::Result<()>
    {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let first = base.join("first");
        let second = base.join("second");
        for dir in [&control, &first, &second] {
            fs::create_dir(dir)?;
        }
        assert!(Registry::open(&control, (0, 0)).is_err());
        assert!(!control.join("scopes.json").try_exists()?);
        let pin = provision(&control, &[&first, &second])?;
        assert!(Registry::open(&control, (pin.0, pin.1 ^ 1)).is_err());
        let registry = Registry::open(&control, pin)?;
        let other = Registry::open(&control, pin)?;
        let lease = registry.acquire(&first, Role::Agent)?;
        assert!(
            matches!(other.acquire(&first, Role::Agent), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
        );
        assert!(other.acquire(&first, Role::Engine).is_err());
        assert!(
            other
                .acquire(&first, Role::Product { library: [1; 16] })
                .is_err()
        );
        other.acquire(&second, Role::Agent)?.verify()?;
        drop(lease);
        other.acquire(&first, Role::Agent)?.verify()?;
        Ok(())
    }

    #[test]
    fn log_scope_rejects_cross_writer_files_links_and_replaced_directories() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let data = base.join("agent");
        fs::create_dir(&control)?;
        fs::create_dir(&data)?;
        let registry = Registry::open(&control, provision(&control, &[&data])?)?;
        let owner = registry.acquire(&data, Role::Agent)?;
        let check = owner.pin_logs()?;
        let logs = data.join("logs");
        let active = logs.join("agent.log");
        let file = File::create_new(&active)?;
        check(&active, Some(&file))?;
        assert!(check(&logs.join("desktop.log"), None).is_err());
        assert!(check(&data.join("agent.log"), None).is_err());
        let backup = logs.join("agent.log.1");
        fs::hard_link(&active, &backup)?;
        assert!(check(&active, Some(&file)).is_err());
        assert!(check(&backup, None).is_err());
        fs::remove_file(backup)?;
        #[cfg(unix)]
        {
            fs::rename(&logs, data.join("old"))?;
            fs::create_dir(&logs)?;
            assert!(check(&active, None).is_err());
            assert!(!active.try_exists()?);
        }
        Ok(())
    }

    #[test]
    fn overlap_in_either_order_and_control_tree_are_rejected() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let outer = base.join("outer");
        let inner = outer.join("inner");
        fs::create_dir(&control)?;
        fs::create_dir_all(&inner)?;
        for roots in [
            [&outer, &inner],
            [&inner, &outer],
            [&outer, &outer],
            [&base, &outer],
        ] {
            let pin = provision(&control, &[roots[0], roots[1]])?;
            assert!(Registry::open(&control, pin).is_err());
        }
        Ok(())
    }

    #[test]
    fn private_layout_requires_each_exact_edge_and_separate_fences() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let legacy = base.join("legacy");
        let data = legacy.join("portable_data");
        let agent = data.join("agent");
        let other = data.join("other");
        fs::create_dir(&control)?;
        fs::create_dir_all(&agent)?;
        fs::create_dir(&other)?;
        let path = control.join("scopes.json");
        let pin = provision(&control, &[&agent, &data, &legacy])?;
        let mut index: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        index["scopes"][1]["grants"][0]["role"] = json!("engine");
        index["scopes"][2]["grants"][0]["role"] = json!("legacyEngine");
        for reverse in [false, true] {
            if reverse {
                index["scopes"].as_array_mut().unwrap().reverse();
            }
            fs::write(&path, serde_json::to_vec(&index)?)?;
            let registry = Registry::open(&control, pin)?;
            let engine = registry.acquire(&data, Role::Engine)?;
            let state = registry.acquire(&agent, Role::Agent)?;
            let old = registry.acquire(&legacy, Role::LegacyEngine)?;
            assert!(registry.acquire(&agent, Role::Engine).is_err());
            assert!(registry.acquire(&data, Role::Agent).is_err());
            assert!(registry.acquire(&agent, Role::Agent).is_err());
            engine.verify()?;
            state.verify()?;
            old.verify()?;
        }
        for bad in [0, 1, 2] {
            let mut invalid = index.clone();
            invalid["scopes"][bad]["grants"][0]["role"] = json!({"product":{"library":([1u8;16])}});
            fs::write(&path, serde_json::to_vec(&invalid)?)?;
            assert!(Registry::open(&control, pin).is_err());
        }
        let mut wrong_child = index.clone();
        wrong_child["scopes"][2]["root"] = json!(other);
        wrong_child["scopes"][2]["chain"] = json!(directory_chain(&other)?);
        fs::write(&path, serde_json::to_vec(&wrong_child)?)?;
        assert!(Registry::open(&control, pin).is_err());
        index["scopes"].as_array_mut().unwrap().remove(1);
        fs::write(&path, serde_json::to_vec(&index)?)?;
        assert!(Registry::open(&control, pin).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn changed_input_ancestor_revokes_a_still_valid_canonical_name() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let root = base.join("original/data");
        fs::create_dir(&control)?;
        fs::create_dir_all(&root)?;
        fs::create_dir_all(base.join("other/data"))?;
        let alias = base.join("alias");
        symlink(base.join("original"), &alias)?;
        let registry = Registry::open(&control, provision(&control, &[&root])?)?;
        let held = registry.acquire(&alias.join("data"), Role::Agent)?;
        fs::remove_file(&alias)?;
        symlink(base.join("other"), &alias)?;
        assert!(held.verify().is_err());
        assert!(registry.acquire(&alias.join("data"), Role::Agent).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rename_or_malformed_history_never_enables_reinitialization() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let root = base.join("root");
        fs::create_dir(&control)?;
        fs::create_dir(&root)?;
        let pin = provision(&control, &[&root])?;
        let registry = Registry::open(&control, pin)?;
        let lease = registry.acquire(&root, Role::Agent)?;
        fs::rename(&root, base.join("old"))?;
        fs::create_dir(&root)?;
        assert!(lease.verify().is_err());
        assert!(Registry::open(&control, pin).is_err());
        drop(lease);
        drop(registry);
        let index = control.join("scopes.json");
        fs::write(&index, b"{")?;
        assert!(Registry::open(&control, pin).is_err());
        assert_eq!(fs::read(index)?, b"{");
        Ok(())
    }
}
