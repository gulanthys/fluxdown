//! 任务组的目录事实：组根目录的推导，以及删除成员（带文件）后清理组留下的空目录。
//!
//! 组名只用于显示，不建目录。组根 = 基础保存目录 + 全体成员相对路径的最长公共目录
//! （[`common_member_dir`]）：分享里只有一个文件夹时，组根就是这个文件夹，组内不再重复一层；
//! 成员相对路径去掉这段前缀（[`strip_member_dir`]）后落在组根下，磁盘布局与清单路径一致。
//!
//! 删账前固定组成员目录，删账后只回收没有其他使用者的原空层。基础目录不删；旧组缺少
//! 基准时保留组根，组名不是目录所有权证据。任意文件（包括系统元数据）都会阻止裁剪。

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

use super::DownloadManager;
use super::cleanup_permit::{EmptyDirectory, Window};
use super::content_reuse::{canonicalize_lenient, protection::comparison_key};

// Reverse path order visits children before their own parents.
#[derive(Default)]
pub(super) struct GroupDirs {
    tickets: BTreeMap<PathBuf, (Arc<str>, EmptyDirectory)>,
    bases: HashSet<PathBuf>,
}

/// 成员相对路径（`/` 分隔）的一个目录段；空段与 `.` 不算，`..` / 含 `\` 的段不参与折叠。
fn member_segments(path: &str) -> impl Iterator<Item = &str> {
    path.split('/')
        .filter(|segment| !segment.is_empty() && *segment != ".")
}

fn collapsible(segment: &str) -> bool {
    segment != ".." && !segment.contains('\\')
}

/// 全体成员相对路径的最长公共目录段；没有成员、任一成员位于根或任一路径含不可折叠的段
/// （`..`、反斜杠）时为空。
pub(super) fn common_member_dir<'a, I>(paths: I) -> Vec<&'a str>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut paths = paths.into_iter();
    let Some(first) = paths.next() else {
        return Vec::new();
    };
    if !member_segments(first).all(collapsible) {
        return Vec::new();
    }
    let mut common: Vec<&str> = member_segments(first).collect();
    for path in paths {
        if common.is_empty() || !member_segments(path).all(collapsible) {
            return Vec::new();
        }
        let shared = common
            .iter()
            .zip(member_segments(path))
            .take_while(|(left, right)| *left == right)
            .count();
        common.truncate(shared);
    }
    common
}

/// 去掉公共目录的前 `depth` 段后的成员相对路径（`/` 分隔，空 = 组根）。
pub(super) fn strip_member_dir(path: &str, depth: usize) -> String {
    member_segments(path)
        .skip(depth)
        .collect::<Vec<_>>()
        .join("/")
}

/// `base` 拼上公共目录段（空 = `base` 原样）。
pub(super) fn join_member_dir(base: &str, segments: &[&str]) -> String {
    if segments.is_empty() {
        return base.to_owned();
    }
    let mut path = PathBuf::from(base);
    path.extend(segments);
    path.to_string_lossy().into_owned()
}

impl GroupDirs {
    fn capture(
        members: Vec<(String, PathBuf, PathBuf)>,
        bases: HashSet<PathBuf>,
        window: &Window,
    ) -> io::Result<Self> {
        let mut tickets = BTreeMap::new();
        for (id, dir, base) in members {
            let id = Arc::<str>::from(id);
            for path in dir.ancestors().take_while(|p| *p != base.as_path()) {
                if tickets.contains_key(path) {
                    continue;
                }
                match EmptyDirectory::capture(path, window) {
                    Ok(ticket) => {
                        tickets.insert(path.to_owned(), (Arc::clone(&id), ticket));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(Self { tickets, bases })
    }
}

impl DownloadManager {
    pub(super) async fn group_dir_targets(&self, ids: &[String], window: &Window) -> GroupDirs {
        let result = window
            .until(async {
                let tasks = self
                    .db
                    .load_tasks_by_ids(ids)
                    .await
                    .map_err(io::Error::other)?;
                if tasks.iter().all(|task| task.group_id.is_empty()) {
                    return Ok(GroupDirs::default());
                }
                let groups: HashMap<_, _> = self
                    .db
                    .load_group_dir_facts()
                    .await
                    .map_err(io::Error::other)?
                    .into_iter()
                    .map(|g| (g.group_id, (g.save_dir, g.base_dir)))
                    .collect();
                let mut members = Vec::new();
                for task in tasks {
                    let Some((root, base)) = groups.get(&task.group_id) else {
                        continue;
                    };
                    let base = if base.is_empty() { root } else { base };
                    if crate::category_route::validate_directory(&task.save_dir).is_err()
                        || !Path::new(root).is_absolute()
                        || !Path::new(&task.save_dir).starts_with(root)
                        || !Path::new(root).starts_with(base)
                    {
                        continue;
                    }
                    if Path::new(&task.save_dir) != Path::new(base) {
                        members.push((
                            task.task_id,
                            PathBuf::from(task.save_dir),
                            PathBuf::from(base),
                        ));
                    }
                }
                if members.is_empty() {
                    return Ok(GroupDirs::default());
                }
                // Another group's base may be nested under this group's root.
                let bases = groups
                    .into_values()
                    .map(|(root, base)| PathBuf::from(if base.is_empty() { root } else { base }))
                    .collect();
                let window = window.clone();
                tokio::task::spawn_blocking(move || GroupDirs::capture(members, bases, &window))
                    .await
                    .map_err(io::Error::other)?
            })
            .await
            .and_then(|result| result);
        result.unwrap_or_else(|error| {
            tracing::warn!(%error, "cannot bind group directories; retaining them");
            GroupDirs::default()
        })
    }

    // The task transaction has already committed. Any uncertainty here keeps
    // the directory; it cannot downgrade that decision or start another window.
    pub(super) async fn prune_group_dirs(
        &self,
        mut targets: GroupDirs,
        deleted: &[String],
        window: &Window,
    ) {
        if targets.tickets.is_empty() {
            return;
        }
        let committed: HashSet<_> = deleted.iter().map(String::as_str).collect();
        targets
            .tickets
            .retain(|_, (id, _)| committed.contains(id.as_ref()));
        if targets.tickets.is_empty() {
            return;
        }
        let result = window.until(self.retire_group_dirs(targets, window)).await;
        if let Err(error) = result.and_then(|result| result) {
            tracing::warn!(%error, "could not retire empty group directories");
        }
    }

    async fn retire_group_dirs(&self, targets: GroupDirs, window: &Window) -> io::Result<()> {
        let owner = self.db.replacement_guard().await?;
        let GroupDirs { tickets, mut bases } = targets;
        self.db
            .ensure_no_path_edits(tickets.keys().map(PathBuf::as_path))
            .await
            .map_err(io::Error::other)?;
        // A rejected batch member, a pending task without a file, or a
        // different group can still require a now empty directory.
        bases.extend(self.reserved_temp_paths.snapshot());
        self.db
            .extend_task_directories(&mut bases)
            .await
            .map_err(io::Error::other)?;
        for path in tickets.keys() {
            if self.db.is_bt_move_path(path).await
                || self.db.intermediate_outputs.overlaps(path).await
            {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            #[cfg(feature = "plugins")]
            if self.db.completion_hook_outputs.overlaps(path).await {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        let window = window.clone();
        tokio::task::spawn_blocking(move || {
            let mut protected = HashSet::new();
            for dir in bases {
                window.check()?;
                if !dir.is_absolute() {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
                let resolved = canonicalize_lenient(&dir)?;
                protected.extend(resolved.ancestors().map(|p| comparison_key(p.to_owned())));
            }
            for (path, (_, ticket)) in tickets.into_iter().rev() {
                window.check()?;
                if protected.contains(&comparison_key(path.canonicalize()?)) {
                    continue;
                }
                ticket.retire(&path, &owner, &window)?;
            }
            Ok(())
        })
        .await
        .map_err(io::Error::other)?
    }
}

#[cfg(test)]
mod tests {
    use super::{common_member_dir, join_member_dir, strip_member_dir};
    use std::path::Path;

    #[test]
    fn common_member_dir_collapses_only_shared_safe_prefixes() {
        assert_eq!(
            common_member_dir(["下载工具箱", "下载工具箱/sub", "下载工具箱/"]),
            ["下载工具箱"]
        );
        assert_eq!(common_member_dir(["a/b/c", "a/b/d"]), ["a", "b"]);
        assert!(
            common_member_dir(["a", ""]).is_empty(),
            "a root member stops collapsing"
        );
        assert!(common_member_dir(["a", "b"]).is_empty());
        assert!(common_member_dir(["../x", "../x"]).is_empty());
        assert!(common_member_dir(["a/../x", "a/../x"]).is_empty());
        assert!(common_member_dir(["a/b", "a/../b"]).is_empty());
        assert!(common_member_dir::<[&str; 0]>([]).is_empty());
    }

    #[test]
    fn members_keep_their_disk_location_after_collapsing() {
        let common = common_member_dir(["show/s1", "show"]);
        assert_eq!(common, ["show"]);
        let root = join_member_dir("/d", &common);
        assert_eq!(Path::new(&root), Path::new("/d/show"));
        assert_eq!(strip_member_dir("show/s1", common.len()), "s1");
        assert_eq!(strip_member_dir("show", common.len()), "");
        assert_eq!(join_member_dir("/d", &[]), "/d");
    }
}
