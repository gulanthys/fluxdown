//! Occupy existing, deployment-owned roots. This is not a file capability.
use super::{Role, Scope, ScopeLease, deny};
use crate::destination::existing_directory;
use std::collections::BTreeMap;
use std::io;
use std::path::{Component, Path, PathBuf};

impl ScopeLease {
    /// Retain product fences on behalf of the assigned primary. The caller
    /// must independently retain the live PostgreSQL writer lease.
    ///
    /// ```no_run
    /// # fn check(scope: &fluxdown_storage_guard::ScopeLease, dir: &std::path::Path) -> std::io::Result<()> {
    /// scope.hold_postgres_destinations(&[dir.to_owned()])
    /// # }
    /// ```
    pub fn hold_postgres_destinations(&self, dirs: &[PathBuf]) -> io::Result<()> {
        self.hold_products(self.postgres_target()?.library, dirs)
    }

    pub(super) fn hold_products(&self, library: [u8; 16], dirs: &[PathBuf]) -> io::Result<()> {
        let scopes = &self.registry.index.scopes;
        let mut required = BTreeMap::<usize, Vec<&Path>>::new();
        for dir in dirs {
            // Product scopes cannot overlap. Never search for a broader grant
            // if the pinned location or a component fails validation.
            let (index, suffix) = scopes
                .iter()
                .enumerate()
                .filter(|(_, s)| s.product() == Some(library))
                .find_map(|(i, s)| relative_to_root(dir, &s.root).map(|suffix| (i, suffix)))
                .ok_or_else(|| deny("destination outside registered product roots"))?;
            required.entry(index).or_default().push(suffix);
        }
        let mut held = self
            .products
            .lock()
            .map_err(|_| deny("product ownership unavailable"))?;
        let mut acquired = Vec::new();
        for (index, suffixes) in required {
            if let Some(lease) = held.get(&index) {
                lease.verify()?;
            } else {
                let lease = self
                    .registry
                    .acquire_registered(&scopes[index].root, Role::Product { library })?;
                acquired.push((index, lease));
            }
            for suffix in suffixes {
                check_suffix(&scopes[index], suffix)?;
            }
        }
        // A failed acquisition drops only this call's new fences, not an
        // earlier worker's. No SQL transaction is open while taking locks.
        self.verify()?;
        held.extend(acquired);
        Ok(())
    }
}

fn relative_to_root<'a>(dir: &'a Path, root: &Path) -> Option<&'a Path> {
    // Windows canonicalizes a local drive to a verbatim prefix, while the
    // engine accepts only ordinary drive paths. Convert the pinned side only.
    #[cfg(windows)]
    let root = match root.components().next() {
        Some(Component::Prefix(p)) if matches!(p.kind(), std::path::Prefix::VerbatimDisk(_)) => {
            Path::new(root.to_str()?.strip_prefix(r"\\?\")?)
        }
        _ => root,
    };
    dir.strip_prefix(root).ok()
}

fn check_suffix(scope: &Scope, suffix: &Path) -> io::Result<()> {
    let mut path = scope.root.clone();
    let mut missing = false;
    for component in suffix.components() {
        let Component::Normal(name) = component else {
            return Err(deny("invalid product directory component"));
        };
        if missing {
            continue;
        }
        path.push(name);
        match existing_directory(&path)? {
            Some((volume, _)) => {
                if volume != scope.chain[0].0
                    || path.canonicalize()?.as_os_str() != path.as_os_str()
                {
                    return Err(deny(
                        "product directory redirected or on a different volume",
                    ));
                }
            }
            None => missing = true,
        }
    }
    Ok(())
}
