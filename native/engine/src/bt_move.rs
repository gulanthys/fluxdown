//! BT 任务数据的搬移（`daemon.task.moveStorage`）：落盘动作与中断恢复日志。
//!
//! 成员搬移按清单发布并保留源文件，直到新绑定提交。平铺搬移只处理有回执的顶层文件，
//! 不接管 staging 目录，也不能用源覆盖未经确认的目标。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use fluxdown_storage_guard::{identity, open_directory, open_regular, single_identity};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::bt_downloader::FlatCompletionPaths;
use crate::bt_durability::sync_dir;
use crate::file_hash::PersistentFileVersion;
use crate::kernel::delivery;

/// 搬移日志在 config 表里的键前缀，后接任务 ID。
pub use crate::db::BT_MOVE_JOURNAL_PREFIX as JOURNAL_PREFIX;

/// 任务的搬移日志键。
#[must_use]
pub fn journal_key(task_id: &str) -> String {
    format!("{JOURNAL_PREFIX}{task_id}")
}

/// 一次搬移的意图：新位置落库之前一直留在 config 表里。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveJournal {
    /// 旧保存目录。
    pub from: String,
    /// 新保存目录。
    pub to: String,
    /// 要挪的顶层条目名（两个目录下同名）。
    pub names: Vec<String>,
    /// 搬移开始时任务在做种（或排队做种）：搬完后重新挂载做种。
    #[serde(default)]
    pub reseed: bool,
    /// Ownership protection chosen before the worker can move any file.
    /// `None` denotes a journal created before this policy was recorded.
    #[serde(default)]
    pub track_flat: Option<bool>,
}

impl MoveJournal {
    /// 解析落库的日志；不是合法日志返回 `None`。
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    /// 落库文本。
    #[must_use]
    pub fn encode(&self) -> String {
        // 字段只有字符串、字符串列表与布尔值，序列化不会失败。
        serde_json::to_string(self).unwrap_or_default()
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct CompletionBatch {
    #[serde(flatten)]
    journal: MoveJournal,
    task: String,
    pub run: String,
    pub revision: i64,
    batch: [u8; 16],
    pub decided: bool,
    entries: Vec<CompletionEntry>,
}

#[derive(Serialize, Deserialize)]
struct CompletionEntry {
    index: usize,
    source: PathBuf,
    destination: PathBuf,
    parents: [(u64, u64); 2],
    staged: PersistentFileVersion,
    previous: Option<PersistentFileVersion>,
}

impl CompletionBatch {
    pub(crate) fn recognizes(text: &str) -> bool {
        serde_json::from_str::<serde_json::Value>(text).is_ok_and(|v| v.get("batch").is_some())
    }

    pub(crate) async fn settle(
        db: &crate::db::Db,
        task: &str,
        directory: &str,
        raw: &str,
    ) -> Result<(), crate::db::DbError> {
        let plan: Self = serde_json::from_str(raw).map_err(io::Error::other)?;
        let committed = plan.decided;
        let run = plan.run.clone();
        db.require_torrent_batch(task, directory, raw, committed, &run)
            .await?;
        let guard = db.replacement_guard().await?;
        let id = task.to_owned();
        let root = PathBuf::from(directory);
        tokio::task::spawn_blocking(move || plan.apply(&id, &root, true, Some(&guard)))
            .await
            .map_err(io::Error::other)??;
        db.retire_torrent_batch(task, raw, committed, &run).await
    }

    pub(crate) fn prepare<'a>(
        task: &str,
        root: &Path,
        run: String,
        revision: i64,
        items: impl Iterator<Item = (usize, &'a Path, &'a Path, u64, bool)>,
    ) -> io::Result<Self> {
        let dir = root.to_str().ok_or(io::ErrorKind::InvalidData)?;
        let stage = crate::bt_downloader::bt_stage_dir(dir, task);
        let mut names = BTreeSet::new();
        let mut entries = Vec::new();
        let mut destinations = HashSet::new();
        let mut indices = HashSet::new();
        let mut sources = HashSet::new();
        let batch = uuid::Uuid::new_v4();
        for (index, src, dst, len, replace) in items {
            let source = src.strip_prefix(&stage).map_err(io::Error::other)?;
            let destination = dst.strip_prefix(root).map_err(io::Error::other)?;
            if dst.starts_with(&stage)
                || !destinations.insert(destination)
                || !indices.insert(index)
            {
                return Err(member_changed());
            }
            for path in [src, dst] {
                let relative = path.strip_prefix(root).map_err(io::Error::other)?;
                crate::bt_task_files::staged_parent(
                    root,
                    relative.to_str().ok_or(io::ErrorKind::InvalidData)?,
                    false,
                )?;
                let top = relative
                    .iter()
                    .next()
                    .and_then(|s| s.to_str())
                    .ok_or(io::ErrorKind::InvalidData)?;
                names.insert(top.to_owned());
            }
            let file = open_regular(src)?;
            let staged = member_version(&file)?;
            if staged.len() != len || !sources.insert(single_identity(&file)?) {
                return Err(member_changed());
            }
            let previous = delivery::inspect(dst)?;
            if previous.is_some() != replace {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            let entry = CompletionEntry {
                index,
                source: source.to_owned(),
                destination: destination.to_owned(),
                parents: delivery::parents(src, dst)?,
                staged,
                previous,
            };
            if replace {
                let backup = entry.backup(dst, batch);
                require_absent(&backup)?;
                if dst.parent() == Some(root) {
                    names.insert(
                        backup
                            .file_name()
                            .and_then(|n| n.to_str())
                            .ok_or(io::ErrorKind::InvalidData)?
                            .to_owned(),
                    );
                }
            }
            entries.push(entry);
        }
        if entries.is_empty() {
            return Err(member_changed());
        }
        Ok(Self {
            journal: MoveJournal {
                from: dir.into(),
                to: dir.into(),
                names: names.into_iter().collect(),
                reseed: false,
                track_flat: Some(false),
            },
            task: task.to_owned(),
            run,
            revision,
            batch: batch.into_bytes(),
            decided: false,
            entries,
        })
    }

    pub(crate) fn has_predecessor(&self) -> bool {
        self.entries.iter().any(|e| e.previous.is_some())
    }

    pub(crate) fn apply(
        &self,
        task: &str,
        root: &Path,
        recovering: bool,
        guard: Option<&crate::db::EngineWriteGuard>,
    ) -> io::Result<()> {
        if self.task != task
            || root != Path::new(&self.journal.from)
            || self.journal.from != self.journal.to
            || self.entries.is_empty()
            || !recovering && self.decided
        {
            return Err(member_changed());
        }
        let stage = crate::bt_downloader::bt_stage_dir(&self.journal.from, task);
        let backup_id = uuid::Uuid::from_bytes(self.batch);
        let action = |entry: &CompletionEntry| -> io::Result<()> {
            let src = stage.join(&entry.source);
            let dst = root.join(&entry.destination);
            for (base, path) in [(&stage as &Path, &entry.source), (root, &entry.destination)] {
                crate::bt_task_files::staged_parent(
                    base,
                    path.to_str().ok_or(io::ErrorKind::InvalidData)?,
                    false,
                )?;
            }
            if dst.starts_with(&stage) {
                return Err(member_changed());
            }
            if entry.previous.is_some() || recovering && !self.decided {
                guard
                    .ok_or(io::ErrorKind::PermissionDenied)?
                    .check_replacement(&src, &dst)?;
            }
            delivery::install(
                &src,
                &dst,
                &entry.backup(&dst, backup_id),
                entry.parents,
                &entry.staged,
                entry.previous.as_ref(),
                recovering.then_some(self.decided),
            )
        };
        if recovering && !self.decided {
            self.entries.iter().rev().try_for_each(action)?;
        } else {
            if recovering {
                for entry in &self.entries {
                    delivery::moved_version(&root.join(&entry.destination), &entry.staged)?;
                }
            }
            self.entries.iter().try_for_each(action)?;
        }
        Ok(())
    }

    pub(crate) fn installed(&self) -> io::Result<Vec<(usize, PathBuf, PersistentFileVersion)>> {
        let mut receipts = self
            .entries
            .iter()
            .map(|entry| {
                let path = Path::new(&self.journal.to).join(&entry.destination);
                let version = delivery::moved_version(&path, &entry.staged)?;
                Ok((entry.index, entry.destination.clone(), version))
            })
            .collect::<io::Result<Vec<_>>>()?;
        receipts.sort_unstable_by_key(|e| e.0);
        Ok(receipts)
    }
}

impl CompletionEntry {
    fn backup(&self, dst: &Path, batch: uuid::Uuid) -> PathBuf {
        dst.with_file_name(format!(".fxbt-{batch}-{}", self.index))
    }
}

// Same reservation envelope as a move, but never interpreted as a tree transfer.
#[derive(Serialize, Deserialize)]
pub(crate) struct RenameIntent {
    #[serde(flatten)]
    journal: MoveJournal,
    pub fence: crate::db::BtMoveFence,
    rename: [u8; 16],
    pub index: u32,
    pub from_member: String,
    pub to_member: String,
    pub next_table: String,
    parents: BTreeMap<PathBuf, DirectoryBinding>,
    source: Option<(PersistentFileVersion, [u8; 32])>,
}

impl RenameIntent {
    pub(crate) fn prepare(
        fence: crate::db::BtMoveFence,
        index: u32,
        from_member: String,
        to_member: String,
        next_table: String,
        unstarted: bool,
    ) -> io::Result<Self> {
        let stage = crate::bt_downloader::bt_stage_dir(&fence.directory, &fence.task);
        let name = stage
            .strip_prefix(&fence.directory)
            .map_err(io::Error::other)?;
        if name.components().count() != 1 || fence.completed || from_member == to_member {
            return Err(member_changed());
        }
        let journal = MoveJournal {
            from: fence.directory.clone(),
            to: fence.directory.clone(),
            names: vec![name.to_str().ok_or(io::ErrorKind::InvalidData)?.to_owned()],
            reseed: false,
            track_flat: Some(false),
        };
        let mut intent = Self {
            journal,
            fence,
            rename: uuid::Uuid::new_v4().into_bytes(),
            index,
            from_member,
            to_member,
            next_table,
            parents: BTreeMap::new(),
            source: None,
        };
        if missing_ok(open_directory(&stage))?.is_none() && unstarted {
            return Ok(intent);
        }
        crate::bt_task_files::staged_parent(&stage, &intent.from_member, false)?;
        let mut original = open_regular(&stage.join(&intent.from_member))?;
        let version = member_version(&original)?;
        let digest = member_digest(&mut original, &mut io::sink())?;
        if version != member_version(&original)? {
            return Err(member_changed());
        }
        intent.source = Some((version, digest));
        crate::bt_task_files::staged_parent(&stage, &intent.to_member, true)?;
        for path in [&intent.from_member, &intent.to_member] {
            for parent in Path::new(path).ancestors().skip(1) {
                intent
                    .parents
                    .insert(parent.to_owned(), DirectoryBinding::read(&stage, parent)?);
            }
        }
        let target = stage.join(&intent.to_member);
        if missing_ok(target.symlink_metadata())?.is_some()
            && single_identity(&open_regular(&target)?)? != single_identity(&original)?
        {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        Ok(intent)
    }

    // Resume only the recorded object. An unresolved journal keeps the entire
    // staging root reserved, even when neither endpoint still exists.
    pub(crate) fn install(&self) -> io::Result<()> {
        let stage = crate::bt_downloader::bt_stage_dir(&self.fence.directory, &self.fence.task);
        let Some((version, digest)) = &self.source else {
            return require_absent(&stage);
        };
        for path in [&self.from_member, &self.to_member] {
            crate::bt_task_files::staged_parent(&stage, path, false)?;
            for parent in Path::new(path).ancestors().skip(1) {
                if self.parents.get(parent) != Some(&DirectoryBinding::read(&stage, parent)?) {
                    return Err(member_changed());
                }
            }
        }
        let src = stage.join(&self.from_member);
        let dst = stage.join(&self.to_member);
        let parked =
            src.with_file_name(format!(".fxrename-{}", uuid::Uuid::from_bytes(self.rename)));
        let verify = |path: &Path| -> io::Result<()> {
            let mut file = open_regular(path)?;
            let observed = member_version(&file)?;
            if !version.same_after_rename(&observed)
                || member_digest(&mut file, &mut io::sink())? != *digest
                || member_version(&file)? != observed
            {
                return Err(member_changed());
            }
            Ok(())
        };
        if missing_ok(parked.symlink_metadata())?.is_some() {
            require_absent(&src)?;
            require_absent(&dst)?;
            verify(&parked)?;
            crate::rename::exclusive(&parked, &dst)?;
        } else if missing_ok(src.symlink_metadata())?.is_some() {
            verify(&src)?;
            crate::bt_task_files::rename_bound_member(
                &stage,
                &self.from_member,
                &self.to_member,
                &parked,
            )?;
        }
        verify(&dst)?;
        crate::rename::sync_parent(&src)?;
        crate::rename::sync_parent(&dst)
    }
}

/// A member move retains *every* original until the caller commits the new
/// bindings. The caller holds both root grants throughout each blocking call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MemberMove {
    from: PathBuf,
    to: PathBuf,
    // The empty key binds the roots. Other keys are exactly the parents of
    // whitelisted files, never entries discovered by walking the filesystem.
    directories: BTreeMap<PathBuf, MemberDirectory>,
    members: Vec<MoveMember>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct MemberDirectory {
    source: DirectoryBinding,
    destination: Option<DirectoryBinding>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct DirectoryBinding {
    identity: (u64, u64),
    created: Option<std::time::SystemTime>,
}

impl DirectoryBinding {
    fn read(root: &Path, relative: &Path) -> io::Result<Self> {
        // Joining "" adds a trailing slash, which can cause O_NOFOLLOW to
        // follow a symlink in the final component of the root.
        let directory = if relative.as_os_str().is_empty() {
            open_directory(root.components().as_path())?
        } else {
            open_directory(&root.join(relative))?
        };
        let identity = identity(&directory)?;
        if identity.1 == 0 {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let created = match directory.metadata()?.created() {
            Ok(time) => Some(time),
            Err(error) if error.kind() == io::ErrorKind::Unsupported => None,
            Err(error) => return Err(error),
        };
        Ok(Self { identity, created })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct MoveMember {
    relative: PathBuf,
    source: PersistentFileVersion,
    publication: MemberPublication,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum MemberPublication {
    Pending,
    // Saved after the private copy and its directory are durable, before
    // no-clobber publication. Rename can change ctime, but not the object.
    Ready {
        private_name: String,
        version: PersistentFileVersion,
        sha256: [u8; 32],
    },
    Installed(PersistentFileVersion),
}

fn member_changed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "BT move binding changed")
}

fn missing_ok<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn require_absent(path: &Path) -> io::Result<()> {
    if missing_ok(path.symlink_metadata())?.is_some() {
        return Err(io::ErrorKind::AlreadyExists.into());
    }
    Ok(())
}

fn member_layout<'a>(paths: impl Iterator<Item = &'a Path>) -> io::Result<BTreeSet<&'a Path>> {
    let mut parents = BTreeSet::new();
    let mut names = HashSet::new();
    for path in paths {
        let name = path.to_str().ok_or(io::ErrorKind::InvalidInput)?;
        if !path.is_relative()
            || name
                .split(std::path::is_separator)
                .enumerate()
                .any(|(index, part)| {
                    let component = if index == 0 {
                        part.strip_prefix(crate::bt_downloader::BT_STAGE_PREFIX)
                            .unwrap_or(part)
                    } else {
                        part
                    };
                    !crate::naming::is_safe_filename_component(component)
                })
            || !names.insert(path)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        parents.extend(path.ancestors().skip(1));
    }
    if !parents.contains(Path::new("")) || parents.iter().any(|path| names.contains(*path)) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(parents)
}

fn member_version(file: &File) -> io::Result<PersistentFileVersion> {
    if single_identity(file)?.1 == 0 {
        return Err(io::ErrorKind::Unsupported.into());
    }
    PersistentFileVersion::of(file)
}

fn open_member(path: &Path, version: &PersistentFileVersion) -> io::Result<File> {
    let file = open_regular(path)?;
    if member_version(&file)? != *version {
        return Err(member_changed());
    }
    Ok(file)
}

const MEMBER_TEMP_PREFIX: &str = ".fluxdown-bt-move-";

impl MoveMember {
    fn copy_to(&self, from: &Path, parent: &Path) -> io::Result<MemberPublication> {
        let source = from.join(&self.relative);
        let input = open_member(&source, &self.source)?;
        let mut remaining = (&input).take(self.source.len());
        let mut scratch = tempfile::Builder::new()
            .prefix(MEMBER_TEMP_PREFIX)
            .tempfile_in(parent)?;
        let sha256 = member_digest(&mut remaining, &mut scratch)?;
        scratch.as_file().sync_all()?;
        if member_version(&input)? != self.source {
            return Err(member_changed());
        }
        // Close the writer before sampling the final mtime (notably on Windows).
        let created = single_identity(scratch.as_file())?;
        let mut private = scratch.into_temp_path();
        let copy = open_regular(&private)?;
        let version = member_version(&copy)?;
        if single_identity(&copy)? != created || version.len() != self.source.len() {
            return Err(member_changed());
        }
        let private_name = private
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(io::ErrorKind::InvalidData)?
            .to_owned();
        sync_dir(parent)?;
        // From here on, only the journal may authorize resuming this name.
        private.disable_cleanup(true);
        Ok(MemberPublication::Ready {
            private_name,
            version,
            sha256,
        })
    }

    fn publish(&self, target: &Path) -> io::Result<PersistentFileVersion> {
        let MemberPublication::Ready {
            private_name,
            version,
            sha256,
        } = &self.publication
        else {
            return Err(member_changed());
        };
        if !private_name
            .strip_prefix(MEMBER_TEMP_PREFIX)
            .is_some_and(|suffix| {
                !suffix.is_empty() && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
            })
            || version.len() != self.source.len()
        {
            return Err(member_changed());
        }
        let private = target.with_file_name(private_name);
        if missing_ok(private.symlink_metadata())?.is_some() {
            require_absent(target)?;
            let mut copy = open_member(&private, version)?;
            if member_digest(&mut copy, &mut io::sink())? != *sha256
                || member_version(&copy)? != *version
            {
                return Err(member_changed());
            }
            drop(copy);
            let mut staged = tempfile::TempPath::try_from_path(&private)?;
            staged.disable_cleanup(true);
            staged.persist_noclobber(target).map_err(|err| err.error)?;
        } else {
            // Crash after publication but before the Installed checkpoint.
            // Even byte-for-byte identical foreign files are not our copy.
            let mut published = open_regular(target)?;
            let observed = member_version(&published)?;
            if !version.same_after_rename(&observed)
                || member_digest(&mut published, &mut io::sink())? != *sha256
                || member_version(&published)? != observed
            {
                return Err(member_changed());
            }
        }
        sync_dir(target.parent().ok_or(io::ErrorKind::InvalidData)?)?;
        let installed = member_version(&open_regular(target)?)?;
        if !version.same_after_rename(&installed) {
            return Err(member_changed());
        }
        Ok(installed)
    }

    fn installed(&self) -> io::Result<&PersistentFileVersion> {
        match &self.publication {
            MemberPublication::Installed(version)
                if version.len() == self.source.len()
                    && !version.same_after_rename(&self.source) =>
            {
                Ok(version)
            }
            _ => Err(member_changed()),
        }
    }
}

fn member_digest(input: &mut impl Read, output: &mut impl Write) -> io::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            return Ok(digest.finalize().into());
        }
        output.write_all(&buffer[..n])?;
        digest.update(&buffer[..n]);
    }
}

impl MemberMove {
    pub(crate) fn prepare(from: &Path, to: &Path, relative: Vec<PathBuf>) -> io::Result<Self> {
        if !from.is_absolute()
            || !to.is_absolute()
            || from.to_str().is_none()
            || to.to_str().is_none()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut directories = BTreeMap::new();
        for parent in member_layout(relative.iter().map(PathBuf::as_path))? {
            let source = DirectoryBinding::read(from, parent)?;
            let destination = missing_ok(DirectoryBinding::read(to, parent))?;
            directories.insert(
                parent.to_owned(),
                MemberDirectory {
                    source,
                    destination,
                },
            );
        }
        let mut members = Vec::with_capacity(relative.len());
        let mut identities = HashSet::with_capacity(relative.len());
        for relative in relative {
            require_absent(&to.join(&relative))?;
            let file = open_regular(&from.join(&relative))?;
            if !identities.insert(single_identity(&file)?) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            members.push(MoveMember {
                relative,
                source: member_version(&file)?,
                publication: MemberPublication::Pending,
            });
        }
        let plan = Self {
            from: from.to_owned(),
            to: to.to_owned(),
            directories,
            members,
        };
        plan.check_group(false, false)?;
        Ok(plan)
    }

    // Before the first durable installation a former publication may have
    // been replaced by an unrelated file. Never prune a staged member.
    pub(crate) fn retain_publications(&mut self, owned: &[String]) -> io::Result<()> {
        if self
            .members
            .iter()
            .all(|m| matches!(m.publication, MemberPublication::Pending))
        {
            self.members.retain(|member| {
                member.relative.parent() != Some(Path::new(""))
                    || owned.iter().any(|name| member.relative == Path::new(name))
            });
            self.check_group(false, false)?;
        }
        Ok(())
    }

    pub(crate) fn roots(&self) -> (&Path, &Path) {
        (&self.from, &self.to)
    }

    pub(crate) fn sources(&self) -> impl Iterator<Item = (&Path, &PersistentFileVersion)> {
        self.members
            .iter()
            .map(|m| (m.relative.as_path(), &m.source))
    }

    pub(crate) fn destinations(&self) -> io::Result<Vec<(PathBuf, PersistentFileVersion)>> {
        self.check_directories(true, true)?;
        self.members
            .iter()
            .map(|member| {
                let version = member.installed()?;
                open_member(&self.to.join(&member.relative), version)?;
                Ok((member.relative.clone(), version.clone()))
            })
            .collect()
    }

    fn check_directory(&self, path: &Path, retiring: bool, installed: bool) -> io::Result<()> {
        let expected = self.directories.get(path).ok_or_else(member_changed)?;
        let root = path.as_os_str().is_empty();
        let source = missing_ok(DirectoryBinding::read(&self.from, path))?;
        if source.as_ref() != Some(&expected.source) && (root || !retiring || source.is_some()) {
            return Err(member_changed());
        }
        if (root || installed) && expected.destination.is_none()
            || expected
                .destination
                .as_ref()
                .is_some_and(|dir| dir.identity == expected.source.identity)
            || missing_ok(DirectoryBinding::read(&self.to, path))? != expected.destination
        {
            return Err(member_changed());
        }
        Ok(())
    }

    fn check_directories(&self, retiring: bool, installed: bool) -> io::Result<()> {
        let layout = member_layout(self.members.iter().map(|m| m.relative.as_path()))?;
        if !self.from.is_absolute()
            || !self.to.is_absolute()
            || !layout
                .iter()
                .copied()
                .eq(self.directories.keys().map(PathBuf::as_path))
        {
            return Err(member_changed());
        }
        for parent in layout {
            self.check_directory(parent, retiring, installed)?;
        }
        Ok(())
    }

    fn check_parents(&self, relative: &Path, retiring: bool) -> io::Result<()> {
        let parents: Vec<_> = relative.ancestors().skip(1).collect();
        for path in parents.into_iter().rev() {
            self.check_directory(path, retiring, true)?;
        }
        Ok(())
    }

    fn check_group(&self, retiring: bool, installed: bool) -> io::Result<()> {
        self.check_directories(retiring, installed)?;
        for member in &self.members {
            let target = self.to.join(&member.relative);
            let source = self.from.join(&member.relative);
            if retiring {
                missing_ok(open_member(&source, &member.source))?;
            } else {
                open_member(&source, &member.source)?;
            }
            match &member.publication {
                MemberPublication::Pending if !installed => require_absent(&target)?,
                MemberPublication::Ready { .. } if !installed => {}
                _ => {
                    open_member(&target, member.installed()?)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn install(
        &mut self,
        save: &mut dyn FnMut(&Self) -> io::Result<()>,
    ) -> io::Result<()> {
        self.check_group(false, false)?;
        for (path, directory) in &mut self.directories {
            if directory.destination.is_none() {
                let target = self.to.join(path);
                std::fs::create_dir(&target)?;
                directory.destination = Some(DirectoryBinding::read(&self.to, path)?);
                sync_dir(target.parent().ok_or(io::ErrorKind::InvalidData)?)?;
            }
        }
        for index in 0..self.members.len() {
            let member = &self.members[index];
            if matches!(member.publication, MemberPublication::Installed(_)) {
                continue;
            }
            let target = self.to.join(&member.relative);
            if matches!(member.publication, MemberPublication::Pending) {
                self.check_parents(&member.relative, false)?;
                require_absent(&target)?;
                let parent = target.parent().ok_or(io::ErrorKind::InvalidData)?;
                self.members[index].publication = member.copy_to(&self.from, parent)?;
            }
            // Reassert Ready even on retry: a failed save can leave the
            // in-memory copy ahead of the last durable journal.
            save(self)?;
            let member = &self.members[index];
            self.check_parents(&member.relative, false)?;
            open_member(&self.from.join(&member.relative), &member.source)?;
            let version = member.publish(&target)?;
            self.check_parents(&member.relative, false)?;
            let ready = std::mem::replace(
                &mut self.members[index].publication,
                MemberPublication::Installed(version),
            );
            if let Err(error) = save(self) {
                self.members[index].publication = ready;
                return Err(error);
            }
        }
        self.verify()
    }

    pub(crate) fn verify(&self) -> io::Result<()> {
        self.check_group(false, true)
    }

    /// Called only after the caller has committed the destination bindings.
    /// Preflight the whole group before deleting even the first original.
    pub(crate) fn retire(&self) -> io::Result<()> {
        self.check_group(true, true)?;
        for member in &self.members {
            self.check_parents(&member.relative, true)?;
            open_member(&self.to.join(&member.relative), member.installed()?)?;
            let source = self.from.join(&member.relative);
            if let Some(file) = missing_ok(open_member(&source, &member.source))? {
                unlink_member(file, &source, &member.source)?;
            }
        }
        // Children first: a single barrier per surviving directory covers
        // both its files and the empty child directories removed below it.
        // Replay also flushes parents whose children are already absent.
        for path in self.directories.keys().rev() {
            self.check_parents(path, true)?;
            self.check_directory(path, true, true)?;
            if path.as_os_str().is_empty() {
                sync_dir(&self.from)?;
                continue;
            }
            let directory = self.from.join(path);
            if missing_ok(open_directory(&directory))?.is_none() {
                continue;
            }
            sync_dir(&directory)?;
            if let Err(error) = std::fs::remove_dir(&directory)
                && error.kind() != io::ErrorKind::DirectoryNotEmpty
            {
                return Err(error);
            }
        }
        Ok(())
    }
}

#[cfg(not(windows))]
fn unlink_member(file: File, path: &Path, _: &PersistentFileVersion) -> io::Result<()> {
    fluxdown_storage_guard::verify_lock(&file, path)?;
    std::fs::remove_file(path)
}

#[cfg(windows)]
fn unlink_member(file: File, path: &Path, version: &PersistentFileVersion) -> io::Result<()> {
    drop(file);
    let file = crate::bt_durability::open_rename_file(path)?;
    if member_version(&file)? != *version {
        return Err(member_changed());
    }
    crate::bt_durability::delete_open_file(file)
}

/// 搬移失败的结果。
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MoveError {
    /// 目标目录里已有同名条目，什么都没动。
    #[error("'{0}' already exists in the destination folder")]
    Conflict(String),
    /// 搬移失败，已挪过去的条目都挪回了原处。
    #[error("{0}")]
    RolledBack(String),
    /// 搬移失败且没能全部挪回：数据分散在新旧两个目录，日志须保留以便下次继续。
    #[error("{0}")]
    Split(String),
}

/// 目标目录里第一个已存在的同名条目（没有返回 `None`）。阻塞调用。
#[must_use]
pub fn find_conflict(to: &Path, names: &[String]) -> Option<String> {
    names
        .iter()
        .find(|name| std::fs::symlink_metadata(to.join(name)).is_ok())
        .cloned()
}

pub(crate) struct FlatMove<'a> {
    pub paths: &'a mut FlatCompletionPaths,
    pub stage: &'a Path,
    pub save: &'a dyn Fn(&FlatCompletionPaths) -> std::io::Result<()>,
    #[cfg(test)]
    pub force_copy: bool,
}

fn validate_flat_batch(from: &Path, names: &[String], stage: &Path) -> Result<(), MoveError> {
    let staging_name = stage.strip_prefix(from).ok();
    for name in names {
        let path = Path::new(name);
        if path.file_name() != Some(path.as_os_str()) || Some(path) == staging_name {
            return Err(MoveError::Split(format!("invalid flat move entry: {name}")));
        }
    }
    Ok(())
}

pub(crate) fn move_entries_with_flat_journal(
    from: &Path,
    to: &Path,
    names: &[String],
    resume: bool,
    mut flat: FlatMove<'_>,
) -> Result<usize, MoveError> {
    // Recovery itself can publish or retire a file, so validate the entire batch first.
    validate_flat_batch(from, names, flat.stage)?;
    flat.paths
        .recover_relocation(from, to, flat.save)
        .map_err(|error| MoveError::Split(format!("recover flat file relocation: {error}")))?;
    flat.paths
        .prepare_move_batch(from, to, names, flat.stage, resume, flat.save)
        .map_err(|error| MoveError::Split(format!("prepare flat move: {error}")))?;

    let mut moved = Vec::new();
    for name in names {
        let result = flat
            .paths
            .relocate(
                name,
                from,
                to,
                false,
                flat.save,
                #[cfg(test)]
                flat.force_copy,
            )
            .and_then(|moved| {
                if resume && !moved {
                    flat.paths.check_relocated_destination(name, to)?;
                }
                Ok(moved)
            });
        match result {
            Ok(true) => moved.push(name),
            Ok(false) => {}
            Err(error) => {
                let reason = format!(
                    "failed to move '{}' to '{}': {error}",
                    from.join(name).display(),
                    to.join(name).display()
                );
                if resume || flat.paths.relocation_pending() {
                    return Err(MoveError::Split(reason));
                }
                return Err(roll_back(from, to, &moved, reason, &mut flat));
            }
        }
    }
    Ok(moved.len())
}

fn roll_back(
    from: &Path,
    to: &Path,
    moved: &[&String],
    reason: String,
    flat: &mut FlatMove<'_>,
) -> MoveError {
    let mut stuck = Vec::new();
    for name in moved.iter().rev() {
        if flat.paths.relocation_pending() {
            return MoveError::Split(format!("{reason}; could not finish flat file rollback"));
        }
        match flat.paths.relocate(
            name,
            from,
            to,
            true,
            flat.save,
            #[cfg(test)]
            flat.force_copy,
        ) {
            Ok(true) => {}
            Ok(false) => stuck.push((*name).clone()),
            Err(error) => stuck.push(format!("{name}: {error}")),
        }
    }
    if stuck.is_empty() {
        MoveError::RolledBack(reason)
    } else {
        MoveError::Split(format!(
            "{reason}; could not move back: {} (still in '{}')",
            stuck.join(", "),
            to.display()
        ))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[tokio::test]
    async fn completion_batch_replays_both_directions_and_preserves_foreign_files()
    -> anyhow::Result<()> {
        for commit in [false, true] {
            let (_root, db, root) = crate::db::Db::isolated_output().await;
            let task = "bt-batch";
            let directory = root.to_str().unwrap();
            db.insert_task(
                task,
                "torrent-file://fixture",
                "old",
                directory,
                1,
                0,
                "",
                "",
                "",
                0,
            )
            .await?;
            db.save_bt_selected_files(task, &[0, 2], false).await?;
            let stage = crate::bt_downloader::bt_stage_dir(directory, task);
            std::fs::create_dir(&stage)?;
            let sources = [stage.join("a"), stage.join("b")];
            let targets = [root.join("a"), root.join("b")];
            std::fs::write(&sources[0], b"new")?;
            std::fs::write(&sources[1], b"sub")?;
            std::fs::write(&targets[0], b"old")?;
            std::fs::write(stage.join("foreign"), b"keep")?;
            let revision = db.bt_priority_revision(task).await?;
            let mut plan = CompletionBatch::prepare(
                task,
                &root,
                db.torrent_writer(task)?,
                revision,
                [
                    (0, sources[0].as_path(), targets[0].as_path(), 3, true),
                    (2, sources[1].as_path(), targets[1].as_path(), 3, false),
                ]
                .into_iter(),
            )?;
            let raw = serde_json::to_string(&plan)?;
            db.prepare_torrent_batch(task, directory, revision, &raw)
                .await?;
            let guard = db.replacement_guard().await?;
            if commit {
                plan.apply(task, &root, false, Some(&guard))?;
                let members = plan.installed()?;
                assert_eq!(members.iter().map(|m| m.0).collect::<Vec<_>>(), [0, 2]);
                plan.decided = true;
                db.complete_torrent(
                    task,
                    crate::bt_downloader::TorrentCompletion {
                        directory,
                        name: "a",
                        info_hash: "fixture".into(),
                        total: 6,
                        uploaded: 0,
                        revision,
                        artifacts: vec!["b".into()],
                        members,
                        batch: Some((raw, Some(serde_json::to_string(&plan)?))),
                    },
                )
                .await?;
            } else {
                std::fs::write(&targets[1], b"foreign")?;
                assert!(plan.apply(task, &root, false, Some(&guard)).is_err());
            }
            for _ in 0..2 {
                if let Some(text) = db.get_config(&journal_key(task)).await? {
                    CompletionBatch::settle(&db, task, directory, &text).await?;
                }
                assert_eq!(db.get_config(&journal_key(task)).await?, None);
                assert_eq!(std::fs::read(stage.join("foreign"))?, b"keep");
                if commit {
                    assert_eq!(std::fs::read(&targets[0])?, b"new");
                    assert_eq!(std::fs::read(&targets[1])?, b"sub");
                    assert!(!sources[0].exists());
                } else {
                    assert_eq!(std::fs::read(&targets[0])?, b"old");
                    assert_eq!(std::fs::read(&targets[1])?, b"foreign");
                    assert_eq!(std::fs::read(&sources[0])?, b"new");
                    assert_eq!(std::fs::read(&sources[1])?, b"sub");
                }
            }
        }
        Ok(())
    }

    struct Dirs {
        root: PathBuf,
        from: PathBuf,
        to: PathBuf,
    }

    impl Drop for Dirs {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.root) {
                eprintln!("test dir cleanup failed: {error}");
            }
        }
    }

    fn dirs(tag: &str) -> Dirs {
        let root =
            std::env::temp_dir().join(format!("fluxdown-bt-move-{tag}-{}", uuid::Uuid::new_v4()));
        let from = root.join("from");
        let to = root.join("to");
        std::fs::create_dir_all(&from).expect("from");
        std::fs::create_dir_all(&to).expect("to");
        Dirs { root, from, to }
    }

    fn put(base: &Path, rel: &str, content: &[u8]) {
        let path = base.join(rel);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("parents");
        std::fs::write(path, content).expect("write");
    }

    fn tree(root: &Path) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).expect("read dir") {
                let path = entry.expect("entry").path();
                let rel = path
                    .strip_prefix(root)
                    .expect("inside root")
                    .to_string_lossy()
                    .replace('\\', "/");
                if path.is_dir() {
                    out.push(format!("{rel}/"));
                    walk(root, &path, out);
                } else {
                    let content = std::fs::read(&path).expect("read");
                    out.push(format!("{rel}={}", String::from_utf8_lossy(&content)));
                }
            }
        }
        let mut out = Vec::new();
        walk(root, root, &mut out);
        out.sort();
        out
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn member_move_commits_in_input_order_then_only_retires_listed_files() {
        let d = dirs("members");
        put(&d.from, "Pack/Z/movie", b"movie");
        put(&d.from, "Pack/a", b"");
        put(&d.from, "Pack/other", b"unrelated");
        put(&d.to, "Pack/extra", b"untouched");
        let paths = vec![PathBuf::from("Pack/Z/movie"), PathBuf::from("Pack/a")];
        let mut plan = MemberMove::prepare(&d.from, &d.to, paths.clone()).unwrap();
        assert_eq!(plan.roots(), (d.from.as_path(), d.to.as_path()));
        assert_eq!(tree(&d.to), ["Pack/", "Pack/extra=untouched"]);
        assert!(plan.destinations().is_err());
        assert!(plan.retire().is_err());
        plan.install(&mut |_| Ok(())).unwrap();
        plan.verify().unwrap();
        let installed = plan.destinations().unwrap();
        for ((relative, version), (old_path, old_version)) in installed.iter().zip(plan.sources()) {
            assert_eq!(relative, old_path);
            let new = open_regular(&d.to.join(relative)).unwrap();
            let old = open_regular(&d.from.join(relative)).unwrap();
            assert_eq!(*version, member_version(&new).unwrap());
            assert_eq!(*old_version, member_version(&old).unwrap());
        }
        assert_eq!(
            installed.into_iter().map(|(p, _)| p).collect::<Vec<_>>(),
            paths
        );
        // Simulate a crash after retiring only a prefix of the source tree.
        std::fs::remove_file(d.from.join("Pack/Z/movie")).unwrap();
        assert!(plan.verify().is_err());
        plan.retire().unwrap();
        plan.retire().unwrap();
        assert_eq!(tree(&d.from), ["Pack/", "Pack/other=unrelated"]);
        assert_eq!(
            tree(&d.to),
            [
                "Pack/",
                "Pack/Z/",
                "Pack/Z/movie=movie",
                "Pack/a=",
                "Pack/extra=untouched"
            ]
        );
    }

    #[test]
    fn member_replay_requires_the_recorded_object_even_for_identical_bytes() {
        for replace in [false, true] {
            let d = dirs("member-replay");
            put(&d.from, "one", b"same");
            let mut plan = MemberMove::prepare(&d.from, &d.to, vec!["one".into()]).unwrap();
            let mut durable = Vec::new();
            let target = d.to.join("one");
            let result = plan.install(&mut |checkpoint| {
                if target.try_exists()? {
                    return Err(io::Error::other("interrupted after publication"));
                }
                durable = serde_json::to_vec(checkpoint)?;
                Ok(())
            });
            assert!(result.is_err());
            assert_eq!(std::fs::read(&target).unwrap(), b"same");
            let mut replay: MemberMove = serde_json::from_slice(&durable).unwrap();
            if replace {
                std::fs::rename(&target, d.to.join("parked")).unwrap();
                put(&d.to, "one", b"same");
                assert!(replay.install(&mut |_| Ok(())).is_err());
                assert!(replay.retire().is_err());
                assert_eq!(std::fs::read(&target).unwrap(), b"same");
            } else {
                replay.install(&mut |_| Ok(())).unwrap();
                replay.verify().unwrap();
            }
            assert_eq!(std::fs::read(d.from.join("one")).unwrap(), b"same");
        }
    }

    #[test]
    fn member_move_rejects_unlisted_aliases_conflicts_and_invalid_paths() {
        let d = dirs("member-prepare");
        put(&d.from, "one", b"data");
        for paths in [
            vec![],
            vec!["one".into(), "one".into()],
            vec!["../from/one".into()],
            vec![d.from.join("one")],
            vec![PathBuf::new()],
        ] {
            assert!(MemberMove::prepare(&d.from, &d.to, paths).is_err());
        }
        std::fs::hard_link(d.from.join("one"), d.from.join("alias")).unwrap();
        assert!(MemberMove::prepare(&d.from, &d.to, vec!["one".into()]).is_err());
        std::fs::remove_file(d.from.join("alias")).unwrap();
        let mut plan = MemberMove::prepare(&d.from, &d.to, vec!["one".into()]).unwrap();
        put(&d.to, "one", b"keep");
        assert!(MemberMove::prepare(&d.from, &d.to, vec!["one".into()]).is_err());
        assert!(plan.install(&mut |_| Ok(())).is_err());
        assert_eq!(std::fs::read(d.to.join("one")).unwrap(), b"keep");
        assert_eq!(std::fs::read(d.from.join("one")).unwrap(), b"data");
    }

    #[test]
    fn member_publication_never_overwrites_a_winner_of_the_checkpoint_race() {
        let d = dirs("member-race");
        put(&d.from, "one", b"data");
        let mut plan = MemberMove::prepare(&d.from, &d.to, vec!["one".into()]).unwrap();
        let result = plan.install(&mut |_| std::fs::write(d.to.join("one"), b"keep"));
        assert!(result.is_err());
        assert!(plan.install(&mut |_| Ok(())).is_err());
        assert_eq!(std::fs::read(d.to.join("one")).unwrap(), b"keep");
        assert_eq!(std::fs::read(d.from.join("one")).unwrap(), b"data");
    }

    #[test]
    fn member_replay_checks_the_digest_even_if_the_staged_version_matches() {
        let d = dirs("member-digest");
        put(&d.from, "one", b"data");
        let mut plan = MemberMove::prepare(&d.from, &d.to, vec!["one".into()]).unwrap();
        let mut durable = Vec::new();
        let result = plan.install(&mut |checkpoint| {
            durable = serde_json::to_vec(checkpoint)?;
            Err(io::Error::other("interrupted before publication"))
        });
        assert!(result.is_err());
        let mut replay: MemberMove = serde_json::from_slice(&durable).unwrap();
        let MemberPublication::Ready { sha256, .. } = &mut replay.members[0].publication else {
            panic!("expected durable staged copy");
        };
        sha256[0] ^= 1;
        assert!(replay.install(&mut |_| Ok(())).is_err());
        assert!(!d.to.join("one").try_exists().unwrap());
        assert_eq!(std::fs::read(d.from.join("one")).unwrap(), b"data");
    }

    #[test]
    fn member_retirement_checks_the_entire_group_before_unlinking() {
        for replace_source in [true, false] {
            let d = dirs("member-retire");
            put(&d.from, "first", b"one");
            put(&d.from, "nested/last", b"two");
            let mut plan =
                MemberMove::prepare(&d.from, &d.to, vec!["first".into(), "nested/last".into()])
                    .unwrap();
            plan.install(&mut |_| Ok(())).unwrap();
            let base = if replace_source { &d.from } else { &d.to };
            std::fs::rename(base.join("nested/last"), base.join("parked")).unwrap();
            put(base, "nested/last", b"two");
            assert!(plan.verify().is_err());
            assert!(plan.retire().is_err());
            assert_eq!(std::fs::read(d.from.join("first")).unwrap(), b"one");
            assert_eq!(std::fs::read(base.join("nested/last")).unwrap(), b"two");
        }
    }

    #[test]
    fn member_publication_rechecks_bound_parents_after_checkpoint() {
        let d = dirs("member-rebind");
        put(&d.from, "nested/one", b"data");
        let mut plan = MemberMove::prepare(&d.from, &d.to, vec!["nested/one".into()]).unwrap();
        let result = plan.install(&mut |_| {
            std::fs::rename(d.to.join("nested"), d.to.join("displaced"))?;
            std::fs::create_dir(d.to.join("nested"))
        });
        assert!(result.is_err());
        assert!(tree(&d.to.join("nested")).is_empty());
        assert_eq!(std::fs::read(d.from.join("nested/one")).unwrap(), b"data");
    }

    #[cfg(unix)]
    #[test]
    fn member_move_refuses_redirected_ancestors_on_either_side() {
        use std::os::unix::fs::symlink;

        let d = dirs("member-links");
        put(&d.from, "real/one", b"data");
        symlink(d.from.join("real"), d.from.join("link")).unwrap();
        assert!(MemberMove::prepare(&d.from, &d.to, vec!["link/one".into()]).is_err());
        std::fs::create_dir(d.to.join("outside")).unwrap();
        symlink(d.to.join("outside"), d.to.join("real")).unwrap();
        assert!(MemberMove::prepare(&d.from, &d.to, vec!["real/one".into()]).is_err());
        symlink(&d.from, d.root.join("source-link")).unwrap();
        assert!(
            MemberMove::prepare(
                &d.root.join("source-link"),
                &d.to.join("outside"),
                vec!["real/one".into()]
            )
            .is_err()
        );
    }

    #[test]
    fn journal_roundtrips_and_tolerates_old_or_broken_text() {
        let journal = MoveJournal {
            from: "/data/旧".to_owned(),
            to: "D:\\new dir".to_owned(),
            names: names(&["Show", "extra.srt"]),
            reseed: true,
            track_flat: Some(true),
        };
        assert_eq!(MoveJournal::parse(&journal.encode()), Some(journal));
        // `reseed` 缺省为 false。
        assert_eq!(
            MoveJournal::parse(r#"{"from":"a","to":"b","names":[]}"#),
            Some(MoveJournal {
                from: "a".to_owned(),
                to: "b".to_owned(),
                names: Vec::new(),
                reseed: false,
                track_flat: None,
            })
        );
        assert_eq!(MoveJournal::parse(""), None);
        assert_eq!(MoveJournal::parse("{\"from\":1}"), None);
        assert_eq!(journal_key("t1"), "bt_move_t1");
    }

    #[test]
    fn flat_batch_rejects_staging_and_non_leaf_entries_even_after_valid_files() {
        let from = Path::new("from");
        let stage = from.join(".stage");
        for invalid in [".stage", ".stage/part", "../other", "./file", "", ".", ".."] {
            assert!(matches!(
                validate_flat_batch(from, &names(&["movie", invalid]), &stage),
                Err(MoveError::Split(_))
            ));
        }
        assert_eq!(
            validate_flat_batch(from, &names(&["movie", ".stage.srt"]), &stage),
            Ok(())
        );
    }

    #[test]
    fn conflict_is_reported_by_name_for_files_and_folders() {
        let d = dirs("conflict");
        put(&d.to, "Show/other.txt", b"x");
        put(&d.to, "b.bin", b"x");
        assert_eq!(
            find_conflict(&d.to, &names(&["a.bin", "Show"])),
            Some("Show".to_owned())
        );
        assert_eq!(
            find_conflict(&d.to, &names(&["b.bin", "Show"])),
            Some("b.bin".to_owned())
        );
        assert_eq!(find_conflict(&d.to, &names(&["a.bin"])), None);
    }
}
