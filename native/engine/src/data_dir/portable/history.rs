//! Each receipt is a one-shot publication. The plan binds the original group;
//! the verified receipt binds a standalone snapshot to that exact plan. Its
//! no-replace rename to `selected` is the only authority switch.

use super::{DB, Entry, ITEMS, JOURNAL, MEMBERS, SHM, WAL, check_entry, conflict};
use crate::file_hash::{FileIdentity, handle_file_identity};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read as _, Seek as _, Write as _};
use std::path::Path;

pub(super) const PLAN: &str = "plan.json";
pub(super) const VERIFIED: &str = "verified";
pub(super) const SELECTED: &str = "selected";

pub(super) fn pin(path: &Path) -> io::Result<File> {
    if !check_entry(path, true)? {
        return Err(conflict("missing migration directory"));
    }
    #[cfg(windows)]
    return crate::bt_durability::pin_stage_parent(path);
    #[cfg(not(windows))]
    File::open(path)
}

#[derive(Serialize, Deserialize, PartialEq)]
pub(super) struct Evidence {
    pub identity: FileIdentity,
    digest: Option<[u8; 32]>,
}

impl Evidence {
    pub fn capture(mut file: &File) -> io::Result<Self> {
        let identity = handle_file_identity(file)?;
        let digest = if file.metadata()?.is_dir() {
            None
        } else {
            let mut hash = Sha256::new();
            io::copy(&mut file, &mut hash)?;
            file.rewind()?;
            Some(hash.finalize().into())
        };
        Ok(Self { identity, digest })
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Plan {
    operation: String,
    parents: [FileIdentity; 3],
    pub members: BTreeMap<String, Evidence>,
}

fn parents(root: &Path, control: &File, target: &Path) -> io::Result<[FileIdentity; 3]> {
    Ok([
        handle_file_identity(&pin(root)?)?,
        handle_file_identity(control)?,
        handle_file_identity(&pin(target)?)?,
    ])
}

impl Plan {
    pub fn freeze(
        root: &Path,
        control: &File,
        target: &Path,
        sources: &[Entry<'static>],
        items: &[Entry<'static>],
    ) -> io::Result<Self> {
        let members = sources
            .iter()
            .chain(items)
            .map(|entry| Ok((entry.name.to_owned(), Evidence::capture(&entry.file)?)))
            .collect::<io::Result<_>>()?;
        Ok(Self {
            operation: uuid::Uuid::new_v4().to_string(),
            parents: parents(root, control, target)?,
            members,
        })
    }

    pub fn validate(&self, root: &Path, control: &File, target: &Path) -> io::Result<()> {
        let members = &self.members;
        if uuid::Uuid::parse_str(&self.operation).is_err()
            || self.parents != parents(root, control, target)?
            || !members.contains_key(DB)
            || (members.contains_key(JOURNAL)
                && (members.contains_key(WAL) || members.contains_key(SHM)))
            || members
                .keys()
                .any(|key| !MEMBERS.contains(&key.as_str()) && !ITEMS.contains(&key.as_str()))
        {
            return Err(conflict("migration plan or directory binding changed"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Selection {
    pub plan_hash: [u8; 32],
    pub attempt: String,
    pub parent: FileIdentity,
    pub snapshot: Evidence,
}

pub(super) struct Receipt<T> {
    pub entry: Entry<'static>,
    pub hash: [u8; 32],
    pub value: T,
}

impl<T: DeserializeOwned> Receipt<T> {
    pub fn read(control: &Path, name: &'static str) -> io::Result<Self> {
        let entry = Entry::open(control, name, false)?;
        let mut data = Vec::new();
        (&entry.file).take(8193).read_to_end(&mut data)?;
        let (checksum, payload) = data
            .split_at_checked(32)
            .ok_or_else(|| conflict("truncated migration receipt"))?;
        let hash: [u8; 32] = Sha256::digest(payload).into();
        if data.len() > 8192 || checksum != hash {
            return Err(conflict("damaged migration receipt"));
        }
        let value = serde_json::from_slice(payload).map_err(io::Error::other)?;
        Ok(Self { entry, hash, value })
    }
}

impl<T: Serialize + DeserializeOwned> Receipt<T> {
    pub fn publish(control: &Path, name: &'static str, value: &T) -> io::Result<Self> {
        let payload = serde_json::to_vec(value).map_err(io::Error::other)?;
        let hash: [u8; 32] = Sha256::digest(&payload).into();
        // A crash can strand an uncommitted temporary file. Never truncate,
        // reuse, or delete it by name on the next attempt.
        let writing = format!("writing-{}", uuid::Uuid::new_v4());
        let mut file = File::create_new(control.join(&writing))?;
        file.write_all(&hash)?;
        file.write_all(&payload)?;
        file.sync_all()?;
        let identity = handle_file_identity(&file)?;
        drop(file);
        let staged = Entry::open(control, &writing, false)?;
        if handle_file_identity(&staged.file)? != identity {
            return Err(conflict("staged receipt replaced"));
        }
        staged.publish(&control.join(name))?;
        drop(staged);
        let receipt = Self::read(control, name)?;
        if receipt.hash != hash || handle_file_identity(&receipt.entry.file)? != identity {
            return Err(conflict("published receipt replaced"));
        }
        Ok(receipt)
    }
}
