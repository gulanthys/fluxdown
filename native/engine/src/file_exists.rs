//! 文件冲突决策与逐件覆盖凭据。预订只筛选候选名，实际替换还要复验所问对象。

use crate::download_manager::FileExistsBehavior;
use crate::selection::FileExistsChoice;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const BOUND_OVERWRITE: &str = "overwrite:v1:";

/// One observed directory entry. A task cannot construct a grant from a name alone.
#[derive(Debug, PartialEq, Eq)]
pub struct OverwriteTarget(ObservedTarget);

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ObservedTarget {
    path: PathBuf,
    parent: (u64, u64),
    version: crate::file_hash::PersistentFileVersion,
}

impl OverwriteTarget {
    fn observe(path: &Path) -> io::Result<(Self, std::fs::Metadata)> {
        let dir = path
            .parent()
            .filter(|p| p.is_absolute())
            .ok_or(io::ErrorKind::InvalidInput)?;
        let parent = fluxdown_storage_guard::open_directory(dir)?;
        let file = crate::file_hash::VerifiedFile::capture(path).map_err(io::Error::other)?;
        fluxdown_storage_guard::single_identity(file.handle())?;
        let version = file
            .persistent_version()
            .ok_or(io::ErrorKind::Unsupported)?;
        let metadata = file.handle().metadata()?;
        if !crate::file_hash::same_file(&parent, &fluxdown_storage_guard::open_directory(dir)?)? {
            return Err(io::Error::other("overwrite directory changed"));
        }
        file.recheck_stage(path)?;
        Ok((
            Self(ObservedTarget {
                path: path.to_owned(),
                parent: fluxdown_storage_guard::identity(&parent)?,
                version,
            }),
            metadata,
        ))
    }

    pub(crate) async fn capture(path: &Path) -> io::Result<(Self, std::fs::Metadata)> {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || Self::observe(&path)).await?
    }

    pub(crate) fn encode(&self) -> io::Result<String> {
        let value = serde_json::to_string(&self.0).map_err(io::Error::other)?;
        Ok(format!("{BOUND_OVERWRITE}{value}"))
    }

    pub(crate) fn recheck(&self, path: &Path) -> io::Result<()> {
        if self.0.path != path || *self != Self::observe(path)?.0 {
            return Err(io::Error::other("overwrite target changed"));
        }
        Ok(())
    }
}

/// 覆盖旧文件的授权范围。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum OverwritePolicy {
    /// 不覆盖：同名最终文件按编号改名避让。
    #[default]
    Never,
    /// 全局 overwrite：任何落盘名都可替换同名旧文件。
    Any,
    /// 只允许替换询问时的那个目录项和对象版本。
    Only(Arc<OverwriteTarget>),
}

impl OverwritePolicy {
    pub(crate) fn from_record(value: &str) -> Self {
        let Some(data) = value.strip_prefix(BOUND_OVERWRITE) else {
            // A legacy decision without an observed object is not a grant.
            return Self::Never;
        };
        match serde_json::from_str(data) {
            Ok(record) => Self::Only(Arc::new(OverwriteTarget(record))),
            Err(error) => {
                crate::logger::report_warning("file-exists", "decode overwrite target", &error);
                Self::Never
            }
        }
    }

    // Name selection is speculative; a granted name is never sufficient for publication.
    pub(crate) fn candidate(&self, dir: &Path, name: &str) -> bool {
        match self {
            Self::Never => false,
            Self::Any => true,
            Self::Only(target) => {
                target.0.path.parent() == Some(dir)
                    && target.0.path.file_name() == Some(name.as_ref())
            }
        }
    }

    pub(crate) async fn bind(&self, path: &Path) -> io::Result<Arc<OverwriteTarget>> {
        match self {
            Self::Any => Ok(Arc::new(OverwriteTarget::capture(path).await?.0)),
            Self::Only(target) if target.0.path == path => Ok(Arc::clone(target)),
            _ => Err(io::ErrorKind::PermissionDenied.into()),
        }
    }
}

/// 持久化的逐任务决定（`tasks.exists_decision`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistsDecision {
    None,
    Rename,
    Overwrite,
    Skip,
    Reuse,
}

impl ExistsDecision {
    pub fn from_db(value: &str) -> Self {
        match value {
            "rename" => Self::Rename,
            "overwrite" => Self::Overwrite,
            value if value.starts_with("overwrite:") => Self::Overwrite,
            "skip" => Self::Skip,
            "sha256-reuse" => Self::Reuse,
            _ => Self::None,
        }
    }

    pub fn as_db(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Rename => "rename",
            Self::Overwrite => "overwrite",
            Self::Skip => "skip",
            Self::Reuse => "sha256-reuse",
        }
    }

    pub(crate) fn has_unowned_path(self) -> bool {
        matches!(self, Self::Skip | Self::Reuse)
    }

    /// 询问答复对应的持久化决定；`Cancel` 不持久化。
    pub fn from_choice(choice: FileExistsChoice) -> Option<Self> {
        match choice {
            FileExistsChoice::Rename => Some(Self::Rename),
            FileExistsChoice::Overwrite => Some(Self::Overwrite),
            FileExistsChoice::Skip => Some(Self::Skip),
            FileExistsChoice::Cancel => None,
        }
    }
}

/// 协议对「询问」的支持程度。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskSupport {
    /// 不可询问（HLS、BT、DASH 轨对）。
    None,
    /// 可询问且可跳过（HTTP/HTTPS/FTP）。
    WithSkip,
    /// 可询问但不可跳过（ED2K、DASH `.mpd`）。
    NoSkip,
}

/// 序幕探测到的事实。
#[derive(Debug, Clone, Copy)]
pub struct ExistsFacts {
    /// 目标路径上存在普通最终文件。
    pub final_file_exists: bool,
    /// `.fdownloading` 已在磁盘上或被兄弟任务预订。
    pub temp_conflict: bool,
    pub decision: ExistsDecision,
    pub global: FileExistsBehavior,
    pub support: AskSupport,
    pub unattended: bool,
    pub can_prompt: bool,
}

/// 序幕动作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistsAction {
    /// 走常规 dedup（冲突则编号改名）。
    Dedup,
    /// 保留原名，完成认领时替换旧文件。
    Overwrite,
    /// 不下载，采纳已有文件。
    Skip,
    /// 让出并发槽并询问。
    Ask { allow_skip: bool },
}

/// 优先级：无冲突 → 跳过（逐任务决定或全局 skip）→ 硬冲突 → 逐任务决定 → 全局策略 →
/// 询问的各降级条件 → 询问。
///
/// 跳过只看最终文件是否存在：`.fdownloading` / 兄弟预订不影响「已有成品、不再下载」的
/// 判定（与引入询问前的全局 skip 行为一致）；覆盖与询问遇到硬冲突一律编号改名。
pub fn decide(facts: &ExistsFacts) -> ExistsAction {
    if !facts.final_file_exists {
        return ExistsAction::Dedup;
    }
    let skip_ok = facts.support == AskSupport::WithSkip;
    let wants_skip = match facts.decision {
        ExistsDecision::Skip | ExistsDecision::Reuse => true,
        ExistsDecision::None => facts.global == FileExistsBehavior::Skip && skip_ok,
        ExistsDecision::Rename | ExistsDecision::Overwrite => false,
    };
    if wants_skip {
        return ExistsAction::Skip;
    }
    if facts.temp_conflict {
        return ExistsAction::Dedup;
    }
    match facts.decision {
        ExistsDecision::Rename => return ExistsAction::Dedup,
        ExistsDecision::Overwrite => return ExistsAction::Overwrite,
        ExistsDecision::Skip | ExistsDecision::Reuse | ExistsDecision::None => {}
    }
    match facts.global {
        FileExistsBehavior::Rename => ExistsAction::Dedup,
        FileExistsBehavior::Overwrite => ExistsAction::Overwrite,
        FileExistsBehavior::Skip => {
            if skip_ok {
                ExistsAction::Skip
            } else {
                ExistsAction::Dedup
            }
        }
        FileExistsBehavior::Ask => {
            if facts.support == AskSupport::None || facts.unattended || !facts.can_prompt {
                ExistsAction::Dedup
            } else {
                ExistsAction::Ask {
                    allow_skip: skip_ok,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> ExistsFacts {
        ExistsFacts {
            final_file_exists: true,
            temp_conflict: false,
            decision: ExistsDecision::None,
            global: FileExistsBehavior::Ask,
            support: AskSupport::WithSkip,
            unattended: false,
            can_prompt: true,
        }
    }

    #[test]
    fn precedence_table() {
        let ask = ExistsAction::Ask { allow_skip: true };
        assert_eq!(decide(&base()), ask);
        let mut f = base();
        f.final_file_exists = false;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        let mut f = base();
        f.temp_conflict = true;
        f.global = FileExistsBehavior::Overwrite;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        let mut f = base();
        f.decision = ExistsDecision::Overwrite;
        f.global = FileExistsBehavior::Rename;
        assert_eq!(decide(&f), ExistsAction::Overwrite);
        f.decision = ExistsDecision::Skip;
        assert_eq!(decide(&f), ExistsAction::Skip);
        f.decision = ExistsDecision::Rename;
        f.global = FileExistsBehavior::Overwrite;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        let mut f = base();
        f.global = FileExistsBehavior::Skip;
        assert_eq!(decide(&f), ExistsAction::Skip);
        f.support = AskSupport::NoSkip;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        f.global = FileExistsBehavior::Overwrite;
        assert_eq!(decide(&f), ExistsAction::Overwrite);
    }

    #[test]
    fn ask_degrades_to_dedup() {
        let mut f = base();
        f.support = AskSupport::None;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        let mut f = base();
        f.unattended = true;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        let mut f = base();
        f.can_prompt = false;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        let mut f = base();
        f.support = AskSupport::NoSkip;
        assert_eq!(decide(&f), ExistsAction::Ask { allow_skip: false });
    }

    #[test]
    fn skip_ignores_temp_conflicts_but_overwrite_and_ask_do_not() {
        let mut f = base();
        f.temp_conflict = true;
        f.global = FileExistsBehavior::Skip;
        assert_eq!(decide(&f), ExistsAction::Skip);
        f.global = FileExistsBehavior::Ask;
        assert_eq!(decide(&f), ExistsAction::Dedup);
        f.decision = ExistsDecision::Skip;
        assert_eq!(decide(&f), ExistsAction::Skip);
        f.decision = ExistsDecision::Overwrite;
        assert_eq!(decide(&f), ExistsAction::Dedup);
    }

    #[test]
    fn unversioned_or_damaged_overwrite_does_not_grant_replacement() {
        for value in ["overwrite", "overwrite:v1:{}", "overwrite:v2:"] {
            assert_eq!(OverwritePolicy::from_record(value), OverwritePolicy::Never);
        }
    }
}
