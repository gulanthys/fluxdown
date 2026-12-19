use crate::file_hash::PersistentFileVersion;
use serde::{Deserialize, Serialize};
use std::io;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) enum Phase {
    Queued,
    Running,
    Paused,
    Publishing,
    Complete,
    Deleting,
    Deleted,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Record {
    pub id: String,
    pub revision: i64,
    pub root: (u64, u64),
    pub url: String,
    pub name: String,
    pub phase: Phase,
    pub generation: u64,
    pub offset: u64,
    pub representation: Option<(String, u64)>,
    pub version: Option<PersistentFileVersion>,
}

impl Record {
    pub fn begin(&mut self) -> io::Result<u64> {
        if !matches!(self.phase, Phase::Queued | Phase::Paused) {
            return Err(io::Error::other("transfer is not eligible"));
        }
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(io::ErrorKind::InvalidData)?;
        self.phase = Phase::Running;
        Ok(self.generation)
    }

    pub fn checkpoint(
        &mut self,
        generation: u64,
        version: PersistentFileVersion,
    ) -> io::Result<()> {
        let total = self
            .representation
            .as_ref()
            .ok_or(io::ErrorKind::InvalidData)?
            .1;
        if self.phase != Phase::Running
            || self.generation != generation
            || !(self.offset..=total).contains(&version.len())
        {
            return Err(io::Error::other("stale or invalid transfer checkpoint"));
        }
        self.offset = version.len();
        self.version = Some(version);
        Ok(())
    }
}
