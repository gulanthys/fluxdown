//! Test-only provisioner. The caller owns and removes the entire isolated layout.
use fluxdown_storage_guard::{Registry, identity, open_directory};
use serde_json::json;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::sync::Arc;

pub(crate) fn provision(control: &Path, entries: &[(&Path, &[&str])]) -> io::Result<Arc<Registry>> {
    fs::create_dir(control)?;
    let control = control.canonicalize()?;
    let mut scopes = Vec::new();
    for (root, roles) in entries {
        let root = root.canonicalize()?;
        let chain = root
            .ancestors()
            .map(|path| identity(&open_directory(path)?))
            .collect::<io::Result<Vec<_>>>()?;
        let mut grants = Vec::new();
        for role in *roles {
            let temp = control.join("new");
            let fence = identity(&File::create_new(&temp)?)?;
            fs::rename(
                temp,
                control.join(format!("{:x}-{:x}.lock", fence.0, fence.1)),
            )?;
            grants.push(json!({"role":role, "fence":fence}));
        }
        let mut scope = json!({"root":root,"chain":chain,"grants":grants});
        if roles.contains(&"engine") {
            let path = root.join("flux_down.db");
            let object = if path.try_exists()? {
                Some(identity(&File::open(path)?)?)
            } else {
                None
            };
            scope["database"] = json!({"name":"flux_down.db","object":object});
        }
        scopes.push(scope);
    }
    let ledger = control.join("libraries");
    fs::write(&ledger, b"FluxDown-Libraries:1\n")?;
    let libraries = identity(&File::open(ledger)?)?;
    publish(
        &control,
        json!({"version":1,"revision":1,"scopes":scopes,"libraries":libraries}),
        &[],
    )
}

// Only for an isolated fixture, after the previous registry and all its
// leases have closed. Product owners are explicit, never read from a path.
pub(crate) fn publish(
    control: &Path,
    mut document: serde_json::Value,
    products: &[(&Path, [u8; 16])],
) -> io::Result<Arc<Registry>> {
    let scopes = document["scopes"]
        .as_array_mut()
        .ok_or_else(|| io::Error::other("missing test scopes"))?;
    for (root, library) in products {
        let root = root.canonicalize()?;
        let chain = root
            .ancestors()
            .map(|path| identity(&open_directory(path)?))
            .collect::<io::Result<Vec<_>>>()?;
        let temp = control.join("product");
        let fence = identity(&File::create_new(&temp)?)?;
        fs::rename(
            temp,
            control.join(format!("{:x}-{:x}.lock", fence.0, fence.1)),
        )?;
        scopes.push(json!({"root":root,"chain":chain,
            "grants":[{"role":{"product":{"library":library}},"fence":fence}]}));
    }
    let index = control.join("scopes.json");
    fs::write(&index, serde_json::to_vec(&document)?)?;
    Registry::open(control, identity(&File::open(index)?)?)
}
