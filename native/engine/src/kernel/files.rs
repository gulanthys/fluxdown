use super::state::Record;
use crate::file_hash::PersistentFileVersion as Version;
use crate::temp_file_guard::{TempFileGuard, WriteMode};
use anyhow::{Result, ensure};
use fluxdown_storage_guard::{identity, open_directory, open_regular, single_identity};
use std::{
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub(super) struct Files {
    dir: PathBuf,
    anchor: File,
}

impl Files {
    pub fn open(dir: PathBuf) -> Result<Self> {
        let anchor = open_directory(&dir)?;
        Ok(Self { dir, anchor })
    }

    pub fn root(&self) -> Result<(u64, u64)> {
        let root = identity(&self.anchor)?;
        ensure!(
            identity(&open_directory(&self.dir)?)? == root,
            "output root changed"
        );
        Ok(root)
    }

    pub(super) fn paths(&self, record: &Record) -> Result<(PathBuf, PathBuf)> {
        ensure!(self.root()? == record.root, "different product root");
        uuid::Uuid::parse_str(&record.id)?;
        ensure!(
            Path::new(&record.name).file_name().and_then(|s| s.to_str()) == Some(&record.name)
                && !record.name.starts_with('.')
                && !record.name.contains([':', '\\']),
            "invalid product name"
        );
        Ok((
            self.dir.join(format!(".{}.part", record.id)),
            self.dir.join(&record.name),
        ))
    }

    pub async fn writer(&self, record: &Record) -> Result<Writer> {
        let (path, dest) = self.paths(record)?;
        ensure!(!dest.try_exists()?, "product occupied");
        let lease = TempFileGuard::acquire(&path, &record.id).await?;
        let mode = if record.version.is_some() {
            WriteMode::Existing
        } else {
            WriteMode::Create
        };
        let mut file = lease.open_blocking(&path, mode, true)?;
        single_identity(&file)?;
        if let Some(expected) = &record.version {
            ensure!(
                Version::of(&file)? == *expected && expected.len() == record.offset,
                "partial changed"
            );
        } else {
            ensure!(record.offset == 0, "missing partial receipt");
            self.anchor.sync_all()?;
        }
        file.seek(SeekFrom::Start(record.offset))?;
        Ok(Writer { file, lease, path })
    }

    pub fn publish(&self, record: &Record) -> Result<Version> {
        let (src, dst) = self.paths(record)?;
        let expected = record
            .version
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("no delivery proof"))?;
        ensure!(
            record
                .representation
                .as_ref()
                .is_some_and(|(_, n)| *n == expected.len() && *n == record.offset),
            "incomplete transfer"
        );
        Ok(super::delivery::land(
            &src,
            &dst,
            [record.root; 2],
            expected,
        )?)
    }

    pub fn remove(&self, record: &Record) -> Result<()> {
        let (_, dst) = self.paths(record)?;
        match fs::symlink_metadata(&dst) {
            Ok(_) => {
                ensure!(
                    Some(&stamp(&dst)?) == record.version.as_ref(),
                    "not the delivered product"
                );
                fs::remove_file(dst)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.anchor.sync_all()?;
        Ok(())
    }
}

fn stamp(path: &Path) -> Result<Version> {
    let file = open_regular(path)?;
    single_identity(&file)?;
    Ok(Version::of(&file)?)
}

pub(super) struct Writer {
    file: File,
    lease: TempFileGuard,
    path: PathBuf,
}

impl Writer {
    pub async fn append(mut self, mut bytes: Vec<u8>) -> Result<(Self, Version, Vec<u8>)> {
        tokio::task::spawn_blocking(move || {
            self.lease.verify_file(&self.path, &self.file)?;
            single_identity(&self.file)?;
            self.file.write_all(&bytes)?;
            self.file.sync_all()?;
            self.lease.verify_file(&self.path, &self.file)?;
            let version = Version::of(&self.file)?;
            bytes.clear();
            Ok((self, version, bytes))
        })
        .await?
    }
}
