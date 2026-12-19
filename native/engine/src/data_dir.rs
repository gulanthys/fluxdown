//! Application data directory resolution.
//!
//! Determines where FluxDown stores persistent data (database, logs, NMH manifests).
//!
//! ## Strategy
//!
//! | Platform        | Mode      | Directory                                      |
//! |-----------------|-----------|-------------------------------------------------|
//! | Windows         | 便携版     | `<exe_dir>/portable_data/`                      |
//! | Windows         | 安装版     | `%LOCALAPPDATA%\FluxDown\`                      |
//! | Linux           | —          | `$XDG_DATA_HOME/fluxdown/`                      |
//! | macOS           | —          | `~/Library/Application Support/fluxdown/`        |
//! | Android         | —          | `/data/data/<package>/files/fluxdown/`           |
//!
//! ### 便携模式检测（仅 Windows）
//!
//! exe 同目录下存在 `portable` 标记文件即视为便携模式。
//! 与 agent `runtime.rs::portable_data_dir` 及更新器 `update/install/detect.rs` 的判定保持一致。
//!
//! ### 便携数据迁移（≤ v0.2.x → v0.3+）
//!
//! v0.3 以前，便携数据直接散落在 `<exe_dir>/` 根层（与 exe/DLL 混在一起）。
//! 普通目录解析不迁移。只有独占打开本地 SQLite 的引擎在取得旧、新两侧写锁后
//! 才能裁定布局；有竞争或权威不明时直接中止打开，不能创建空库遮住旧数据。

use std::path::{Path, PathBuf};

#[cfg(any(windows, test))]
mod portable;

/// Marker file name — a zero-byte file placed next to the exe by the portable
/// ZIP distribution.  Matches the agent's `portable` checks
/// (`runtime.rs::portable_data_dir`, `update/install/detect.rs`).
#[cfg(any(windows, test))]
const PORTABLE_MARKER: &str = "portable";

/// Errors that can occur while resolving the application data directory.
#[derive(Debug, thiserror::Error)]
pub enum DataDirError {
    /// Failed to create the resolved directory (or one of its ancestors).
    #[error("failed to create data directory {path}: {source}")]
    CreateDir {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

/// Locate the configured root without creating it, opening a database or migrating data.
/// A candidate path does not confer permission to write there.
///
/// ```
/// use fluxdown_engine::data_dir::data_dir_candidate;
/// let path = std::path::Path::new("custom-data");
/// assert_eq!(data_dir_candidate(Some(path)), path);
/// ```
#[must_use]
pub fn data_dir_candidate(explicit: Option<&Path>) -> PathBuf {
    explicit.map_or_else(resolve_data_dir_inner, Path::to_path_buf)
}

/// Resolve the application data directory (for DB, logs, NMH manifests, etc.).
///
/// `explicit` overrides auto-detection when set (e.g. a CLI `--data-dir` flag
/// or a Server per-tenant directory); pass `None` to fall back to the
/// platform-specific auto-detection below (portable marker / `LOCALAPPDATA` /
/// XDG / macOS Application Support).
///
/// The returned path is guaranteed to exist (created if necessary).
///
/// # Examples
///
/// ```
/// use fluxdown_engine::data_dir::resolve_data_dir;
///
/// // Auto-detect the platform data directory.
/// let dir = resolve_data_dir(None).expect("data dir should be creatable");
/// assert!(dir.is_absolute() || dir.as_os_str() == ".");
/// ```
pub fn resolve_data_dir(explicit: Option<&Path>) -> Result<PathBuf, DataDirError> {
    let dir = data_dir_candidate(explicit);
    std::fs::create_dir_all(&dir).map_err(|source| DataDirError::CreateDir {
        path: dir.clone(),
        source,
    })?;
    Ok(dir)
}

/// Windows 便携版（exe 旁有 `portable` 标记文件）的数据目录 `<exe 目录>/portable_data`；
/// 安装版与其他平台返回 `None`。宿主据此对便携数据沿用所在文件夹的权限，不收紧 ACL。
///
/// # Examples
///
/// ```
/// use fluxdown_engine::data_dir::portable_data_dir;
///
/// if let Some(dir) = portable_data_dir() {
///     assert!(dir.ends_with("portable_data"));
/// }
/// ```
#[must_use]
pub fn portable_data_dir() -> Option<PathBuf> {
    #[cfg(target_os = "windows")]
    {
        let exe = std::env::current_exe().ok()?;
        let root = exe.parent()?;
        root.join(PORTABLE_MARKER)
            .exists()
            .then(|| root.join(PORTABLE_DATA_DIR))
    }
    #[cfg(not(target_os = "windows"))]
    {
        None
    }
}

fn resolve_data_dir_inner() -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        let base = std::env::var("XDG_DATA_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
                PathBuf::from(home).join(".local").join("share")
            });
        base.join("fluxdown")
    }

    #[cfg(target_os = "macos")]
    {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        PathBuf::from(home)
            .join("Library")
            .join("Application Support")
            .join("fluxdown")
    }

    #[cfg(target_os = "windows")]
    {
        if let Some(dir) = portable_data_dir() {
            return dir;
        }
        // Installed mode: use %LOCALAPPDATA%\FluxDown (always user-writable).
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local).join("FluxDown");
        }
        // Fallback: %APPDATA%\FluxDown
        if let Some(appdata) = std::env::var_os("APPDATA") {
            return PathBuf::from(appdata).join("FluxDown");
        }
        // Last resort: exe directory (may fail on write, but better than ".").
        exe_dir()
    }

    // Android: 应用内部存储 `/data/data/<package>/files/fluxdown`。
    // 包名 = 进程名（`/proc/self/cmdline` 首个 NUL 之前的内容）。
    // 该目录无需任何存储权限即可读写，原生 Android 宿主同样使用 `filesDir/fluxdown`。
    #[cfg(target_os = "android")]
    {
        match android_package_name() {
            Some(pkg) => PathBuf::from(format!("/data/data/{pkg}/files/fluxdown")),
            None => exe_dir(),
        }
    }

    // Catch-all for other platforms (e.g. iOS stubs) — should never
    // be reached in practice.
    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "windows",
        target_os = "android"
    )))]
    {
        exe_dir()
    }
}

/// Android：从 `/proc/self/cmdline` 读取当前进程名（= 应用包名）。
/// 进程名可能带 `:subprocess` 后缀，取冒号前部分。
///
/// 供原生移动端宿主拼接应用专属外部目录等 Android 路径使用。
///
/// # Examples
///
/// ```ignore
/// // 仅在 Android 目标上可用
/// if let Some(pkg) = fluxdown_engine::data_dir::android_package_name() {
///     let dir = format!("/storage/emulated/0/Android/data/{pkg}/files/Download");
/// }
/// ```
#[cfg(target_os = "android")]
pub fn android_package_name() -> Option<String> {
    let raw = std::fs::read("/proc/self/cmdline").ok()?;
    let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    let name = std::str::from_utf8(&raw[..end]).ok()?;
    let name = name.split(':').next().unwrap_or(name).trim();
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// 便携数据子目录名，位于 exe 所在目录内。
#[cfg(any(windows, test))]
const PORTABLE_DATA_DIR: &str = "portable_data";

/// Discovery is read-only, including for the unregistered exclusive entry points.
#[cfg(any(windows, test))]
pub(crate) fn portable_destination(dir: &Path) -> std::io::Result<bool> {
    #[cfg(windows)]
    {
        let exe = std::env::current_exe()?;
        let root = exe
            .parent()
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
        // An explicit path must not bypass a pending or retired layout just
        // because the distribution marker disappeared during an update.
        if (root.join(PORTABLE_MARKER).try_exists()? || portable::has_history(root)?)
            && portable::is_destination(root, dir)?
        {
            return Ok(true);
        }
    }
    // A different executable may open this installation via an explicit URL.
    let resolved = match dir.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if resolved.join(PORTABLE_MARKER).try_exists()?
        || resolved.join(portable::CONTROL).try_exists()?
        || resolved.ends_with(portable::CONTROL)
    {
        return Err(std::io::Error::other("retired portable database location"));
    }
    if resolved.ends_with(PORTABLE_DATA_DIR)
        && let Some(root) = resolved.parent()
    {
        return Ok(root.join(PORTABLE_MARKER).try_exists()? || portable::has_history(root)?);
    }
    Ok(false)
}

#[cfg(any(windows, test))]
pub(crate) fn prepare_portable_database(
    scope: fluxdown_storage_guard::ScopeLease,
    path: &Path,
    fresh: [u8; 16],
) -> Result<
    (
        crate::db::EngineWriteGuard,
        fluxdown_storage_guard::LibraryBinding,
    ),
    crate::db::DbError,
> {
    let dir = path
        .parent()
        .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    let ((destination, _legacy), binding) = scope.reserve_portable(path, fresh, |root| {
        let held = portable::prepare(root, dir)?.ok_or_else(|| {
            crate::db::DbError::InvalidConfig("portable destination changed".into())
        })?;
        held.legacy.verify_files()?;
        held.destination.verify_files()?;
        Ok::<_, crate::db::DbError>(((held.destination, held.legacy), held.selected))
    })?;
    Ok((destination, binding))
}

/// Returns the exe's parent directory, falling back to CWD or ".".
#[allow(dead_code)]
fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(PathBuf::from))
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
}
