//! The deployment supplies one pinned, append-only ledger for the entire index.
//! An engine fence serializes one root. The ledger lock serializes first claims
//! across roots and is released before the normal database workload starts.
use super::{Id, MAX_INDEX_BYTES, Role, Scope, ScopeLease, deny};
use crate::{exclusive, identity, open_regular, verify_lock};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const HEADER: &[u8] = b"FluxDown-Libraries:1\n";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Database {
    name: String,
    object: Option<Id>,
    pub(super) library: Option<[u8; 16]>,
    // A managed installation must never regenerate a lost pre-commit reservation.
    prepared: Option<[u8; 16]>,
}

/// Administrator assignment in the shared index, never learned from a candidate.
/// `node` is a unique PostgreSQL cluster_name provisioned outside the replicated
/// data directory. Changing it requires fencing the former primary, confirming
/// durable history and exclusively publishing a new pinned index revision.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresTarget {
    pub library: [u8; 16],
    pub system: u64,
    pub database: u32,
    pub namespace: u32,
    pub node: String,
    /// Only grant this on a separately commissioned, empty database.
    #[serde(default)]
    pub initialize: bool,
    revision: u64,
    former_primary_fenced: bool,
    history_verified: bool,
}

impl PostgresTarget {
    pub(super) fn valid(&self, revision: u64) -> bool {
        self.revision == revision
            && self.history_verified
            && self.former_primary_fenced
            && self.library != [0; 16]
            && self.system != 0
            && self.database != 0
            && self.namespace != 0
            && !self.node.trim().is_empty()
            && self.node.len() <= 63
    }
}

impl Database {
    pub(super) fn assignment(&self) -> Option<[u8; 16]> {
        self.library.or(self.prepared)
    }

    pub(super) fn validate(&self, scope: &Scope, ledger: Option<Id>) -> io::Result<()> {
        let name = Path::new(&self.name);
        if !scope.workspace()
            || ledger.is_none()
            || self.prepared.is_some_and(|id| {
                id == [0; 16] || self.object.is_none() || self.library.is_some_and(|old| old != id)
            })
            || self
                .library
                .is_some_and(|id| id == [0; 16] || self.object.is_none())
            || name.file_name() != Some(name.as_os_str())
            || self.name.contains([':', '\\', '\0'])
            || self.name.ends_with([' ', '.'])
            || self.name.to_ascii_lowercase().ends_with(".lock")
        {
            return Err(deny("invalid database member declaration"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Claim {
    root: Id,
    name: String,
    object: Id,
    library: [u8; 16],
    revision: u64,
    confirmed: bool,
}

struct MemberClaims<'a> {
    ledger: File,
    claims: Vec<Claim>,
    prior: Option<usize>,
    db: &'a Database,
    expected: Option<Id>,
}

/// A pinned SQLite member. Keep it with the writer through pool shutdown.
pub struct LibraryBinding {
    scope: ScopeLease,
    path: PathBuf,
    file: File,
    claim: Claim,
    bound: bool,
    ledger: Option<File>,
    pending: Option<Vec<Claim>>,
}

impl ScopeLease {
    /// Check the deployment assignment against the independent SQLite history.
    /// Keep the scope alive until every writer and pool connection has retired.
    ///
    /// ```no_run
    /// # fn check(scope: &fluxdown_storage_guard::ScopeLease) -> std::io::Result<()> {
    /// let target = scope.postgres_target()?;
    /// # Ok(()) }
    /// ```
    pub fn postgres_target(&self) -> io::Result<&PostgresTarget> {
        self.verify()?;
        let index = &self.registry.index;
        let scope = &index.scopes[self.scope];
        let target = scope
            .postgres
            .as_ref()
            .filter(|_| self.role == Role::Engine)
            .ok_or_else(|| deny("unregistered PostgreSQL target"))?;
        let path = self.registry.path.with_file_name("libraries");
        let mut ledger = crate::identity::open_existing_lock(&path)?;
        if Some(identity(&ledger)?) != index.libraries || !exclusive(&ledger)? {
            return Err(deny("library ledger changed or busy"));
        }
        verify_lock(&ledger, &path)?;
        if read_claims(&mut ledger, index.revision)?
            .iter()
            .any(|claim| claim.library == target.library || claim.root == scope.chain[0])
        {
            return Err(deny("PostgreSQL assignment conflicts with SQLite history"));
        }
        verify_lock(&ledger, &path)?;
        Ok(target)
    }

    /// Hold a product fence from this deployment's PostgreSQL assignment.
    /// The engine must separately retain and verify its live database lease.
    ///
    /// ```no_run
    /// # fn reserve(scope: &fluxdown_storage_guard::ScopeLease, root: &std::path::Path) -> std::io::Result<()> {
    /// let product = scope.acquire_postgres_product(root)?;
    /// product.verify()
    /// # }
    /// ```
    pub fn acquire_postgres_product(&self, root: &Path) -> io::Result<ScopeLease> {
        let library = self.postgres_target()?.library;
        self.registry
            .acquire_registered(root, Role::Product { library })
    }

    /// Check the exact member before creating even a sidecar lock.
    ///
    /// ```no_run
    /// # fn check(scope: &fluxdown_storage_guard::ScopeLease, path: &std::path::Path) -> std::io::Result<()> {
    /// scope.check_member(path)
    /// # }
    /// ```
    pub fn check_member(&self, path: &Path) -> io::Result<()> {
        self.verify()?;
        let scope = &self.registry.index.scopes[self.scope];
        if self.role != Role::Engine
            || !scope
                .database
                .as_ref()
                .is_some_and(|db| path.file_name() == Some(db.name.as_ref()))
            || path
                .parent()
                .ok_or_else(|| deny("missing database parent"))?
                .canonicalize()?
                != scope.root
        {
            return Err(deny("unregistered database member"));
        }
        Ok(())
    }

    /// Run the engine's snapshot selection under both registered fences. The
    /// selector returns the live file guards and the object ID from its durable
    /// selection receipt, never an ID learned by looking up the destination.
    ///
    /// ```no_run
    /// # fn check(scope: fluxdown_storage_guard::ScopeLease, path: &std::path::Path) -> std::io::Result<()> {
    /// let (_, binding) = scope.reserve_portable(path, [1; 16], |_root| {
    ///     Err::<((), Option<(u64, u64)>), _>(std::io::Error::other("no selection"))
    /// })?;
    /// binding.verify()
    /// # }
    /// ```
    pub fn reserve_portable<T, E: From<io::Error>>(
        self,
        path: &Path,
        fresh: [u8; 16],
        select: impl FnOnce(&Path) -> Result<(T, Option<Id>), E>,
    ) -> Result<(T, LibraryBinding), E> {
        self.check_member(path)?;
        let scope = &self.registry.index.scopes[self.scope];
        let root = scope
            .root
            .parent()
            .ok_or_else(|| deny("missing legacy root"))?;
        if !scope.root.ends_with("portable_data") || !path.ends_with("flux_down.db") {
            return Err(deny("not a portable database").into());
        }
        let legacy = self.registry.acquire(root, Role::LegacyEngine)?;
        // Never retire a source over a missing previously claimed destination.
        // Release the global ledger during recovery; the two root fences stay held.
        if let Some(expected) = self.member_claims()?.expected
            && identity(&open_regular(path)?)? != expected
        {
            return Err(deny("registered destination changed").into());
        }
        let (guards, selected) = select(root)?;
        legacy.verify()?;
        let binding = self.reserve(path, fresh, selected)?;
        Ok((guards, binding))
    }

    fn member_claims(&self) -> io::Result<MemberClaims<'_>> {
        let scope = &self.registry.index.scopes[self.scope];
        let db = scope
            .database
            .as_ref()
            .ok_or_else(|| deny("no registered database"))?;
        let ledger_path = self.registry.path.with_file_name("libraries");
        let mut ledger = crate::identity::open_existing_lock(&ledger_path)?;
        if Some(identity(&ledger)?) != self.registry.index.libraries || !exclusive(&ledger)? {
            return Err(deny("library ledger changed or busy"));
        }
        verify_lock(&ledger, &ledger_path)?;
        let claims = read_claims(&mut ledger, self.registry.index.revision)?;
        let prior = claims.iter().position(|claim| claim.root == scope.chain[0]);
        let existing = prior.and_then(|i| claims.get(i));
        if db.prepared.is_some() && existing.is_none() {
            return Err(deny("missing managed library reservation"));
        }
        if existing.is_some_and(|claim| {
            claim.name != db.name
                || db.object.is_some_and(|id| claim.object != id)
                || db.assignment().is_some_and(|id| claim.library != id)
        }) {
            return Err(deny("registered library layout changed"));
        }
        let expected = existing.map(|claim| claim.object).or(db.object);
        Ok(MemberClaims {
            ledger,
            claims,
            prior,
            db,
            expected,
        })
    }

    #[cfg(any(
        test,
        windows,
        all(unix, not(any(target_os = "android", target_os = "ios")))
    ))]
    pub(super) fn verify_reservation(&self, actual: Option<[u8; 16]>) -> io::Result<[u8; 16]> {
        let state = self.member_claims()?;
        let claim = state
            .prior
            .and_then(|i| state.claims.get(i))
            .ok_or_else(|| deny("missing library claim"))?;
        let scope = &self.registry.index.scopes[self.scope];
        if state.db.prepared != Some(claim.library)
            || actual.is_some_and(|id| id != claim.library)
            || (actual.is_none() && (claim.confirmed || state.db.library.is_some()))
            || identity(&open_regular(&scope.root.join(&state.db.name))?)? != claim.object
        {
            return Err(deny("managed library does not match its reservation"));
        }
        Ok(claim.library)
    }

    /// Reserve a declared member under the shared ledger before SQLite opens it.
    /// `fresh` is used only when the database has no previous claim or identity.
    ///
    /// ```no_run
    /// # fn start(scope: fluxdown_storage_guard::ScopeLease, path: &std::path::Path, fresh: [u8;16]) -> std::io::Result<()> {
    /// let binding = scope.reserve_library(path, fresh)?;
    /// binding.verify()?;
    /// # Ok(()) }
    /// ```
    pub fn reserve_library(self, path: &Path, fresh: [u8; 16]) -> io::Result<LibraryBinding> {
        self.reserve(path, fresh, None)
    }

    fn reserve(
        self,
        path: &Path,
        fresh: [u8; 16],
        selected: Option<Id>,
    ) -> io::Result<LibraryBinding> {
        self.check_member(path)?;
        let MemberClaims {
            ledger,
            claims,
            prior,
            db,
            expected,
        } = self.member_claims()?;
        let root = self.registry.index.scopes[self.scope].chain[0];
        let prior = prior.and_then(|i| claims.get(i));
        if expected.zip(selected).is_some_and(|(a, b)| a != b) {
            return Err(deny("selection conflicts with registered database"));
        }
        let file = match expected.or(selected) {
            Some(expected) => {
                let file = open_regular(path)?;
                if identity(&file)? != expected {
                    return Err(deny("database object replaced"));
                }
                file
            }
            None => {
                let mut options = File::options();
                options.read(true).write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt as _;
                    options.mode(0o600);
                }
                let file = options.open(path)?;
                file.sync_all()?;
                #[cfg(unix)]
                crate::open_directory(&self.registry.index.scopes[self.scope].root)?.sync_all()?;
                file
            }
        };
        let object = identity(&file)?;
        let claim = Claim {
            root,
            name: db.name.clone(),
            object,
            library: prior.map_or(db.library.unwrap_or(fresh), |c| c.library),
            revision: prior.map_or(self.registry.index.revision, |c| c.revision),
            confirmed: prior.is_some_and(|c| c.confirmed),
        };
        let binding = LibraryBinding {
            scope: self,
            path: path.to_owned(),
            file,
            ledger: (!claim.confirmed).then_some(ledger),
            claim,
            bound: false,
            pending: prior.is_none().then_some(claims),
        };
        binding.verify()?;
        Ok(binding)
    }
}

impl LibraryBinding {
    /// Proposed identity for a first schema transaction, stable across lost replies.
    ///
    /// ```no_run
    /// # fn id(binding: &fluxdown_storage_guard::LibraryBinding) {
    /// let id = binding.library();
    /// # }
    /// ```
    pub fn library(&self) -> [u8; 16] {
        self.claim.library
    }

    /// Check the original directory and member without following a new alias.
    ///
    /// ```no_run
    /// # fn check(binding: &fluxdown_storage_guard::LibraryBinding) -> std::io::Result<()> {
    /// binding.verify()
    /// # }
    /// ```
    pub fn verify(&self) -> io::Result<()> {
        self.scope.verify()?;
        // Closing any additional descriptor for SQLite's inode drops all POSIX
        // record locks owned by this process, including the active transaction.
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let meta = self.path.symlink_metadata()?;
            if !meta.is_file()
                || meta.nlink() != 1
                || (meta.dev(), meta.ino()) != crate::identity::single_identity(&self.file)?
            {
                return Err(deny("database member changed"));
            }
            Ok(())
        }
        #[cfg(not(unix))]
        verify_lock(&self.file, &self.path)
    }

    /// Record the transaction's actual identity before commit. A failed commit
    /// leaves a reservation for this same object, never permission to reassign it.
    ///
    /// ```no_run
    /// # fn bind(binding: &mut fluxdown_storage_guard::LibraryBinding, actual: [u8;16]) -> std::io::Result<()> {
    /// binding.bind(actual)
    /// # }
    /// ```
    pub fn bind(&mut self, actual: [u8; 16]) -> io::Result<()> {
        self.bound = false;
        self.verify()?;
        if actual == [0; 16] {
            return Err(deny("invalid library identity"));
        }
        let index = &self.scope.registry.index;
        if index.scopes.iter().enumerate().any(|(i, scope)| {
            scope
                .database
                .as_ref()
                .and_then(Database::assignment)
                .or_else(|| scope.postgres.as_ref().map(|pg| pg.library))
                .is_some_and(|expected| (i == self.scope.scope) != (expected == actual))
        }) {
            return Err(deny("library conflicts with deployment assignment"));
        }
        let Some(claims) = self.pending.as_ref() else {
            return if actual == self.claim.library {
                self.bound = true;
                Ok(())
            } else {
                Err(deny("library identity changed"))
            };
        };
        if claims.iter().any(|c| {
            c.library == actual || c.object == self.claim.object || c.root == self.claim.root
        }) {
            return Err(deny("duplicate library ownership"));
        }
        self.claim.library = actual;
        self.append(false)?;
        self.pending = None;
        self.bound = true;
        Ok(())
    }

    /// Acquire one preassigned output root after the live SQLite identity
    /// matches its confirmed history. This does not grant ownership of files.
    ///
    /// ```no_run
    /// # fn reserve(binding: &fluxdown_storage_guard::LibraryBinding, root: &std::path::Path) -> std::io::Result<()> {
    /// let product = binding.acquire_product(root)?;
    /// product.verify()
    /// # }
    /// ```
    pub fn acquire_product(&self, root: &Path) -> io::Result<ScopeLease> {
        if !self.bound || !self.claim.confirmed {
            return Err(deny("unconfirmed library cannot occupy a product root"));
        }
        self.verify()?;
        self.scope.registry.acquire_registered(
            root,
            Role::Product {
                library: self.claim.library,
            },
        )
    }

    /// Retain the registered roots of these destinations until this binding retires.
    /// Does not authorize any individual file operation.
    ///
    /// ```no_run
    /// # fn check(binding: &fluxdown_storage_guard::LibraryBinding, dir: &std::path::Path) -> std::io::Result<()> {
    /// binding.hold_destinations(&[dir.to_owned()])
    /// # }
    /// ```
    pub fn hold_destinations(&self, dirs: &[PathBuf]) -> io::Result<()> {
        if !self.bound || !self.claim.confirmed {
            return Err(deny("unconfirmed library cannot occupy a product root"));
        }
        self.verify()?;
        self.scope.hold_products(self.claim.library, dirs)
    }

    /// A previously confirmed database must not bootstrap a missing identity.
    ///
    /// ```no_run
    /// # fn check(binding: &fluxdown_storage_guard::LibraryBinding) {
    /// let required = binding.requires_identity();
    /// # }
    /// ```
    pub fn requires_identity(&self) -> bool {
        self.claim.confirmed
            || self.scope.registry.index.scopes[self.scope.scope]
                .database
                .as_ref()
                .is_some_and(|db| db.library.is_some())
    }

    /// Confirm only after the database commit succeeds. Lost acknowledgments can
    /// repeat this transition with the same library and object.
    ///
    /// ```no_run
    /// # fn finish(binding: &mut fluxdown_storage_guard::LibraryBinding) -> std::io::Result<()> {
    /// binding.confirm()
    /// # }
    /// ```
    pub fn confirm(&mut self) -> io::Result<()> {
        self.verify()?;
        if self.pending.is_some() {
            return Err(deny("missing library reservation"));
        }
        if !self.claim.confirmed {
            self.claim.confirmed = true;
            if let Err(error) = self.append(true) {
                self.claim.confirmed = false;
                return Err(error);
            }
            self.ledger = None;
        }
        Ok(())
    }

    fn append(&mut self, confirmed: bool) -> io::Result<()> {
        use std::io::Seek as _;
        let ledger = self
            .ledger
            .as_mut()
            .ok_or_else(|| deny("missing ledger lock"))?;
        let mut bytes = serde_json::to_vec(&self.claim)?;
        bytes.push(b'\n');
        let required = if confirmed {
            bytes.len()
        } else {
            2 * bytes.len()
        };
        if ledger.stream_position()? + required as u64 > MAX_INDEX_BYTES {
            return Err(deny("library ledger full"));
        }
        let path = self.scope.registry.path.with_file_name("libraries");
        verify_lock(ledger, &path)?;
        ledger.write_all(&bytes)?;
        ledger.sync_all()?;
        verify_lock(ledger, &path)?;
        Ok(())
    }
}

#[cfg(any(
    test,
    windows,
    all(unix, not(any(target_os = "android", target_os = "ios")))
))]
pub(super) fn prepare_member(
    control: &Path,
    root: Id,
    object: Id,
    library: [u8; 16],
) -> io::Result<Id> {
    let path = control.join("libraries");
    let mut file = crate::identity::open_existing_lock(&path)?;
    if !exclusive(&file)? || !read_claims(&mut file, 1)?.is_empty() || library == [0; 16] {
        return Err(deny("need a fresh, exclusively writable library ledger"));
    }
    let claim = Claim {
        root,
        name: "flux_down.db".into(),
        object,
        library,
        revision: 1,
        confirmed: false,
    };
    verify_lock(&file, &path)?;
    serde_json::to_writer(&mut file, &claim)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    verify_lock(&file, &path)?;
    identity(&file)
}

fn read_claims(file: &mut File, revision: u64) -> io::Result<Vec<Claim>> {
    let mut bytes = Vec::new();
    if file.take(MAX_INDEX_BYTES + 1).read_to_end(&mut bytes)? as u64 > MAX_INDEX_BYTES {
        return Err(deny("oversized library ledger"));
    }
    let rows = bytes
        .strip_prefix(HEADER)
        .filter(|_| bytes.ends_with(b"\n"))
        .ok_or_else(|| deny("missing or torn library ledger"))?;
    let mut roots = std::collections::HashMap::<Id, Claim>::new();
    let mut objects = HashSet::new();
    let mut libraries = HashSet::new();
    for row in std::str::from_utf8(rows)
        .map_err(|_| deny("invalid library ledger"))?
        .lines()
    {
        let claim: Claim = serde_json::from_str(row)?;
        if claim.confirmed {
            let prepared = roots
                .get_mut(&claim.root)
                .ok_or_else(|| deny("unprepared library"))?;
            if prepared.confirmed {
                return Err(deny("duplicate library confirmation"));
            }
            prepared.confirmed = true;
            if prepared != &claim {
                return Err(deny("unmatched library confirmation"));
            }
        } else if claim.revision == 0
            || claim.revision > revision
            || claim.library == [0; 16]
            || !objects.insert(claim.object)
            || !libraries.insert(claim.library)
            || roots.insert(claim.root, claim).is_some()
        {
            return Err(deny("conflicting library history"));
        }
    }
    Ok(roots.into_values().collect())
}

#[cfg(test)]
mod tests {
    use super::{File, HEADER, Path, Role, Write, identity, io};
    use crate::registry::{Registry, tests::provision};
    use serde_json::json;
    use std::fs;

    #[test]
    fn product_requires_confirmed_live_library_and_original_root() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let control = base.join("control");
        let db = base.join("data");
        let output = base.join("output");
        let other = base.join("other");
        for dir in [&control, &db, &output, &other] {
            fs::create_dir(dir)?;
        }
        let pin = provision(&control, &[&db, &output, &other])?;
        let ledger = control.join("libraries");
        fs::write(&ledger, HEADER)?;
        let path = control.join("scopes.json");
        let mut doc: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        doc["libraries"] = json!(identity(&File::open(&ledger)?)?);
        doc["scopes"][0]["grants"][0]["role"] = json!("engine");
        doc["scopes"][0]["database"] = json!({"name":"flux_down.db"});
        for i in [1, 2] {
            doc["scopes"][i]["grants"][0]["role"] = json!({"product":{"library":([i as u8;16])}});
        }
        fs::write(&path, serde_json::to_vec(&doc)?)?;
        let index = Registry::open(&control, pin)?;
        let member = db.join("flux_down.db");
        let reserve = || {
            index
                .acquire(&db, Role::Engine)?
                .reserve_library(&member, [1; 16])
        };
        assert!(
            index
                .acquire(&output, Role::Product { library: [1; 16] })
                .is_err()
        );
        let mut binding = reserve()?;
        binding.bind([1; 16])?;
        assert!(binding.acquire_product(&output).is_err());
        binding.confirm()?;
        assert!(binding.acquire_product(&other).is_err());
        assert!(binding.acquire_product(&db).is_err());
        let held = binding.acquire_product(&output)?;
        assert!(
            matches!(binding.acquire_product(&output), Err(e) if e.kind()==io::ErrorKind::WouldBlock)
        );
        drop(held);
        drop(binding);
        let mut reopened = reserve()?;
        assert!(reopened.acquire_product(&output).is_err());
        reopened.bind([1; 16])?;
        assert!(reopened.bind([2; 16]).is_err());
        assert!(reopened.acquire_product(&output).is_err());
        reopened.bind([1; 16])?;
        #[cfg(unix)]
        {
            let alias = base.join("alias");
            std::os::unix::fs::symlink(&base, &alias)?;
            assert!(reopened.acquire_product(&alias.join("output")).is_err());
        }
        let held = reopened.acquire_product(&output)?;
        held.verify()?;
        #[cfg(unix)]
        {
            fs::rename(&output, base.join("original"))?;
            fs::create_dir(&output)?;
            assert!(held.verify().is_err());
            drop(held);
            assert!(reopened.acquire_product(&output).is_err());
        }
        Ok(())
    }

    #[test]
    fn copied_library_cannot_claim_another_registered_root() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let control = root.join("control");
        let a = root.join("a");
        let b = root.join("b");
        for dir in [&control, &a, &b] {
            fs::create_dir(dir)?;
        }
        let first = a.join("flux_down.db");
        let copy = b.join("flux_down.db");
        fs::write(&first, b"existing")?;
        fs::copy(&first, &copy)?;
        let pin = provision(&control, &[&a, &b])?;
        let ledger = control.join("libraries");
        fs::write(&ledger, HEADER)?;
        let index = control.join("scopes.json");
        let mut doc: serde_json::Value = serde_json::from_slice(&fs::read(&index)?)?;
        doc["libraries"] = json!(identity(&File::open(&ledger)?)?);
        for (i, path) in [&first, &copy].iter().enumerate() {
            doc["scopes"][i]["grants"][0]["role"] = json!("engine");
            doc["scopes"][i]["database"] =
                json!({"name":"flux_down.db","object":identity(&File::open(path)?)?});
        }
        doc["scopes"][0]["database"]["library"] = serde_json::to_value([2u8; 16])?;
        fs::write(&index, serde_json::to_vec(&doc)?)?;
        let reserve = |dir: &Path, path: &Path| {
            Registry::open(&control, pin)?
                .acquire(dir, Role::Engine)?
                .reserve_library(path, [1; 16])
        };
        assert!(reserve(&b, &copy)?.bind([2; 16]).is_err());
        assert_eq!(fs::read(&ledger)?, HEADER);
        doc["scopes"][0]["database"]["library"] = serde_json::Value::Null;
        fs::write(&index, serde_json::to_vec(&doc)?)?;
        assert!(reserve(&a, &a.join("other.db")).is_err());
        let mut owner = reserve(&a, &first)?;
        assert!(reserve(&b, &copy).is_err());
        owner.bind([2; 16])?;
        drop(owner);
        let mut recovered = reserve(&a, &first)?;
        assert!(!recovered.requires_identity());
        assert_eq!(recovered.library(), [2; 16]);
        recovered.bind([2; 16])?;
        recovered.confirm()?;
        drop(recovered);
        assert!(reserve(&a, &first)?.requires_identity());
        let before = fs::read(&ledger)?;
        assert!(reserve(&b, &copy)?.bind([2; 16]).is_err());
        assert!(reserve(&a, &first)?.bind([3; 16]).is_err());
        for _ in 0..2 {
            reserve(&a, &first)?.bind([2; 16])?;
        }
        assert_eq!(before, fs::read(&ledger)?);
        fs::rename(&first, a.join("original"))?;
        fs::copy(&copy, &first)?;
        assert!(reserve(&a, &first).is_err());
        File::options()
            .append(true)
            .open(&ledger)?
            .write_all(b"{")?;
        assert!(reserve(&b, &copy).is_err());
        fs::remove_file(&ledger)?;
        assert!(reserve(&b, &copy).is_err());
        assert!(!ledger.exists());
        Ok(())
    }
}
