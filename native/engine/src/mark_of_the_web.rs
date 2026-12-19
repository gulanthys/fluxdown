//! 下载来源标记（Mark-of-the-Web）。
//!
//! 网络下载完成的文件需要带上「来自互联网」的系统标记，否则 SmartScreen、
//! Office 受保护视图、Gatekeeper 都把它当作本地可信文件：
//! - Windows：NTFS 备用数据流 `<file>:Zone.Identifier`（`ZoneId=3`）；
//! - macOS：`com.apple.quarantine` 扩展属性；
//! - 其它平台没有对应机制，空操作。
//!
//! Windows 遵循附件管理器策略「不保留附件中的区域信息」
//! （`Policies\Attachments\SaveZoneInformation=1`，HKLM 优先于 HKCU）：命中时
//! 不写 `Zone.Identifier`，与浏览器 / 资源管理器行为一致。策略在每次标记时读取，
//! 改组策略后无需重启。
//!
//! 标记不改变文件内容，对 BT 做种 / 续传无影响。所有失败（FAT/exFAT 不支持
//! ADS、只读介质、扩展属性不可用）会报告给调用方，不撤销已完成的任务。
//!
//! NTFS 时间戳属于文件而非流。交付时已选定服务器时间或本地时间，两者都是
//! 交付版本的一部分。写 ADS 后须在同一流句柄上恢复它，不能把写流时间登记为
//! 新版本。macOS 扩展属性只改 ctime。

use crate::file_hash::PersistentFileVersion;
#[cfg(any(windows, target_os = "macos"))]
use crate::logger::log_info;
use std::path::PathBuf;

#[cfg(feature = "bt")]
pub(crate) fn mark_torrent(
    files: Vec<Candidate>,
    host_url: &str,
    referrer: &str,
) -> std::io::Result<Vec<(PathBuf, PersistentFileVersion)>> {
    #[cfg(not(any(windows, target_os = "macos")))]
    {
        let _ = (files, host_url, referrer);
        Ok(Vec::new())
    }
    #[cfg(any(windows, target_os = "macos"))]
    mark_files(files, host_url, referrer, |path, version| (path, version))
}

pub(crate) fn spawn_mark_downloaded(
    files: Vec<Candidate>,
    host_url: String,
    referrer: String,
    _keep_mtime: bool,
    reservations: Vec<crate::temp_file_guard::TempFileGuard>,
) -> Option<tokio::task::JoinHandle<std::io::Result<Vec<PersistentFileVersion>>>> {
    #[cfg(not(any(windows, target_os = "macos")))]
    {
        let _ = (files, host_url, referrer, reservations);
        None
    }
    #[cfg(any(windows, target_os = "macos"))]
    Some(tokio::task::spawn_blocking(move || {
        // Dropping the async waiter cannot stop an already-running OS write.
        let _reservations = reservations;
        mark_files(files, &host_url, &referrer, |_, version| version)
    }))
}

// Return only a complete, ordered receipt. Independent siblings still get their
// mark if another member has gone stale, but a partial set cannot refresh a proof.
#[cfg(any(windows, target_os = "macos"))]
fn mark_files<T>(
    files: Vec<Candidate>,
    host_url: &str,
    referrer: &str,
    receipt: impl Fn(PathBuf, PersistentFileVersion) -> T,
) -> std::io::Result<Vec<T>> {
    if !platform::policy_allows_marking() {
        return Ok(Vec::new());
    }
    #[cfg(windows)]
    let value = zone_identifier_content(host_url, referrer);
    #[cfg(target_os = "macos")]
    let value = {
        let _ = (host_url, referrer);
        quarantine_value(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(std::io::Error::other)?
                .as_secs(),
        )
    };
    let mut marked = Vec::with_capacity(files.len());
    let mut first_error = None;
    for candidate in files {
        #[cfg(windows)]
        let result = candidate
            .mark_with(|file| platform::write_zone_identifier(file, &candidate.path, &value));
        #[cfg(target_os = "macos")]
        let result = candidate.mark_with(|file| platform::mark(file, &value));
        match result {
            Ok(version) => marked.push(receipt(candidate.path, version)),
            Err(error) => {
                log_info!(
                    "[motw] marking {} failed: {error}",
                    candidate.path.display()
                );
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(marked),
    }
}

// Keep snapshots, not thousands of open handles. A deferred metadata write
// must still address the exact object and version seen by the collector.
pub(crate) struct Candidate {
    pub(crate) path: PathBuf,
    version: PersistentFileVersion,
    digest: Option<[u8; 32]>,
}

impl Candidate {
    pub(crate) fn new(path: PathBuf, version: PersistentFileVersion) -> Self {
        Self {
            path,
            version,
            digest: None,
        }
    }

    #[cfg(test)]
    fn capture(path: PathBuf) -> std::io::Result<Self> {
        let file = fluxdown_storage_guard::open_regular(&path)?;
        Ok(Self::new(path, PersistentFileVersion::of(&file)?))
    }

    pub(crate) fn prepare_mark(&mut self) -> std::io::Result<[u8; 32]> {
        let pinned = self.open()?;
        let digest = content_digest(&pinned, self.version.len())?;
        self.open()?;
        self.digest = Some(digest);
        Ok(digest)
    }

    // Reconcile only the original object, without issuing another attribute write.
    pub(crate) fn reconcile_mark(
        &self,
        expected: &[u8; 32],
    ) -> std::io::Result<PersistentFileVersion> {
        let pinned = fluxdown_storage_guard::open_regular(&self.path)?;
        let current = PersistentFileVersion::of(&pinned)?;
        if !self.version.same_after_rename(&current)
            || content_digest(&pinned, current.len())? != *expected
            || PersistentFileVersion::of(&fluxdown_storage_guard::open_regular(&self.path)?)?
                != current
        {
            return Err(std::io::Error::other("unconfirmed metadata write"));
        }
        Ok(current)
    }

    pub(crate) fn open(&self) -> std::io::Result<std::fs::File> {
        let file = fluxdown_storage_guard::open_regular(&self.path)?;
        if PersistentFileVersion::of(&file)? != self.version {
            return Err(std::io::Error::other("metadata target changed"));
        }
        Ok(file)
    }

    #[cfg(any(windows, target_os = "macos", all(test, unix)))]
    fn mark_with(
        &self,
        write: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
    ) -> std::io::Result<PersistentFileVersion> {
        #[cfg(windows)]
        let content_guard = platform::deny_content_writes(&self.path)?;
        let pinned = self.open()?;
        #[cfg(windows)]
        if !crate::file_hash::same_file(&content_guard, &pinned)? {
            return Err(std::io::Error::other("metadata guard target changed"));
        }

        // Windows excludes content writers above. On macOS the attribute write
        // itself changes ctime, masking in-place edits that restore mtime.
        #[cfg(unix)]
        let before = match self.digest {
            Some(digest) => digest,
            None => {
                let digest = content_digest(&pinned, self.version.len())?;
                self.open()?;
                digest
            }
        };

        write(&pinned)?;
        let version = PersistentFileVersion::of(&pinned)?;
        if !self.version.same_after_rename(&version) {
            return Err(std::io::Error::other(
                "metadata target changed during marking",
            ));
        }
        #[cfg(unix)]
        if content_digest(&pinned, version.len())? != before {
            return Err(std::io::Error::other("content changed during marking"));
        }
        // Check the exact post-write stamp *after* reading the content, not a
        // newer version sampled from the path after the handle was released.
        let current = fluxdown_storage_guard::open_regular(&self.path)?;
        if PersistentFileVersion::of(&current)? != version {
            return Err(std::io::Error::other(
                "metadata target changed during marking",
            ));
        }
        Ok(version)
    }
}

fn content_digest(mut file: &std::fs::File, len: u64) -> std::io::Result<[u8; 32]> {
    use sha2::{Digest as _, Sha256};
    use std::io::{Read as _, Seek as _};

    file.rewind()?;
    let mut digest = Sha256::new();
    // Never follow a concurrent append beyond the authorized snapshot.
    if std::io::copy(&mut file.take(len), &mut digest)? != len {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(digest.finalize().into())
}

/// 只接受 http(s)/ftp URL 写入标记，剥掉内嵌凭据与控制字符（ADS 内容按行解析，
/// 换行会注入额外键）。其它 scheme（`magnet:`、`torrent-file://local` 等）返回空。
#[cfg(any(windows, test))]
fn sanitize_zone_url(url: &str) -> String {
    let url = url.trim();
    let lower = url.to_ascii_lowercase();
    if !(lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("ftp://"))
    {
        return String::new();
    }
    if url.chars().any(char::is_control) {
        return String::new();
    }
    let Some(scheme_end) = url.find("://") else {
        return String::new();
    };
    let (scheme, rest) = url.split_at(scheme_end + 3);
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let host = authority.rsplit('@').next().unwrap_or(authority);
    format!("{scheme}{host}{tail}")
}

/// `SaveZoneInformation` 取值：1 = 不保留区域信息（组策略「已启用」）。
#[cfg(any(windows, test))]
const SAVE_ZONE_INFORMATION_DISABLED: u32 = 1;

/// 附件管理器策略判定：机器级（HKLM）存在即生效，否则看用户级（HKCU）；
/// 只有显式 1 才关闭标记，未配置 / 2 / 其它值保持 Windows 默认（写入）。
#[cfg(any(windows, test))]
fn zone_information_allowed(machine: Option<u32>, user: Option<u32>) -> bool {
    machine.or(user) != Some(SAVE_ZONE_INFORMATION_DISABLED)
}

/// `Zone.Identifier` 流内容：`ZoneId=3`（Internet），可带 ReferrerUrl / HostUrl。
#[cfg(any(windows, test))]
fn zone_identifier_content(host_url: &str, referrer: &str) -> String {
    let mut content = String::from("[ZoneTransfer]\r\nZoneId=3\r\n");
    let referrer = sanitize_zone_url(referrer);
    if !referrer.is_empty() {
        content.push_str("ReferrerUrl=");
        content.push_str(&referrer);
        content.push_str("\r\n");
    }
    let host = sanitize_zone_url(host_url);
    if !host.is_empty() {
        content.push_str("HostUrl=");
        content.push_str(&host);
        content.push_str("\r\n");
    }
    content
}

/// `com.apple.quarantine` 值：`<flags>;<十六进制秒>;<应用名>;`（UUID 段可省）。
#[cfg(any(target_os = "macos", test))]
fn quarantine_value(now_secs: u64) -> String {
    format!("0081;{now_secs:x};FluxDown;")
}

#[cfg(windows)]
mod platform {
    use super::{log_info, zone_information_allowed};
    use std::fs::File;
    use std::io::Write;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::path::Path;
    use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ};
    use winreg::RegKey;
    use winreg::enums::{HKEY_CURRENT_USER, HKEY_LOCAL_MACHINE};

    const ATTACHMENTS_POLICY_KEY: &str =
        r"Software\Microsoft\Windows\CurrentVersion\Policies\Attachments";

    /// 附件管理器策略是否允许写 `Zone.Identifier`（阻塞调用，读注册表）。
    pub(super) fn policy_allows_marking() -> bool {
        let machine = read_save_zone_information(HKEY_LOCAL_MACHINE, "HKLM");
        let user = read_save_zone_information(HKEY_CURRENT_USER, "HKCU");
        let allowed = zone_information_allowed(machine, user);
        if !allowed {
            log_info!("[motw] SaveZoneInformation policy disables Zone.Identifier, skipped");
        }
        allowed
    }

    /// 读取 `SaveZoneInformation`；键 / 值不存在为未配置，其它读取错误记日志后按未配置处理。
    fn read_save_zone_information(root: winreg::HKEY, label: &str) -> Option<u32> {
        let key = match RegKey::predef(root).open_subkey(ATTACHMENTS_POLICY_KEY) {
            Ok(key) => key,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
            Err(e) => {
                log_info!("[motw] open {label} attachments policy failed: {e}");
                return None;
            }
        };
        match key.get_value::<u32, _>("SaveZoneInformation") {
            Ok(value) => Some(value),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => {
                log_info!("[motw] read {label} SaveZoneInformation failed: {e}");
                None
            }
        }
    }

    // NTFS sharing modes are per stream: protect the unnamed data stream from
    // writes and deletion without denying the marker access to its own ADS.
    pub(super) fn deny_content_writes(path: &Path) -> std::io::Result<File> {
        File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
    }

    pub(super) fn write_zone_identifier(
        pinned: &File,
        path: &Path,
        content: &str,
    ) -> std::io::Result<()> {
        let original = pinned.metadata()?.modified()?;
        let mut stream = path.as_os_str().to_owned();
        stream.push(":Zone.Identifier");
        let mut ads = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(stream)?;
        if fluxdown_storage_guard::single_identity(pinned)?
            != fluxdown_storage_guard::single_identity(&ads)?
        {
            return Err(std::io::Error::other(
                "metadata stream belongs to another file",
            ));
        }
        // A partial write or even truncation can already have changed mtime.
        let written = ads
            .set_len(0)
            .and_then(|()| ads.write_all(content.as_bytes()));
        if let Err(restore) = ads.set_modified(original) {
            if let Err(write) = written {
                return Err(std::io::Error::other(format!(
                    "write Zone.Identifier: {write}; restore mtime: {restore}"
                )));
            }
            return Err(restore);
        }
        written
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use std::os::fd::AsRawFd as _;

    /// macOS 没有关闭隔离标记的系统策略。
    pub(super) fn policy_allows_marking() -> bool {
        true
    }

    pub(super) fn mark(file: &std::fs::File, value: &str) -> std::io::Result<()> {
        // SAFETY: the verified descriptor stays live through the synchronous call,
        // the attribute name is NUL-terminated and value covers exactly len bytes.
        let result = unsafe {
            libc::fsetxattr(
                file.as_raw_fd(),
                c"com.apple.quarantine".as_ptr(),
                value.as_ptr().cast(),
                value.len(),
                0,
                0,
            )
        };
        if result != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zone_content_carries_sanitized_urls_and_no_injected_keys() {
        let content = zone_identifier_content(
            "https://user:secret@cdn.example.com/a/b.bin?x=1",
            "https://example.com/page",
        );
        assert_eq!(
            content,
            "[ZoneTransfer]\r\nZoneId=3\r\nReferrerUrl=https://example.com/page\r\n\
             HostUrl=https://cdn.example.com/a/b.bin?x=1\r\n"
        );

        // 控制字符（换行）整条丢弃，不能让调用方注入额外键。
        let injected = zone_identifier_content("https://a.test/x\r\nZoneId=0", "");
        assert_eq!(injected, "[ZoneTransfer]\r\nZoneId=3\r\n");
    }

    #[test]
    fn non_network_urls_are_not_written() {
        assert_eq!(sanitize_zone_url("magnet:?xt=urn:btih:abc"), "");
        assert_eq!(sanitize_zone_url("torrent-file://local"), "");
        assert_eq!(sanitize_zone_url(""), "");
    }

    #[test]
    fn save_zone_information_policy_precedence() {
        // 未配置 / 显式保留：写入（Windows 默认行为）。
        assert!(zone_information_allowed(None, None));
        assert!(zone_information_allowed(None, Some(2)));
        // 用户级「不保留」生效。
        assert!(!zone_information_allowed(None, Some(1)));
        // 机器级优先于用户级，双向覆盖。
        assert!(!zone_information_allowed(Some(1), Some(2)));
        assert!(zone_information_allowed(Some(2), Some(1)));
    }

    #[test]
    fn quarantine_value_is_hex_timestamped() {
        assert_eq!(quarantine_value(255), "0081;ff;FluxDown;");
    }

    #[cfg(windows)]
    #[test]
    fn zone_identifier_preserves_delivery_time_and_excludes_content_writers() -> std::io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let server_time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_577_836_800);
        for (server, name) in [(true, "keep.bin"), (false, "plain.bin")] {
            let path = root.path().join(name);
            std::fs::write(&path, b"payload")?;
            if server {
                std::fs::File::options()
                    .write(true)
                    .open(&path)?
                    .set_modified(server_time)?;
            }
            let before = std::fs::metadata(&path)?.modified()?;
            let target = Candidate::capture(path.clone())?;
            let version = target.mark_with(|file| {
                assert!(std::fs::File::options().write(true).open(&path).is_err());
                platform::write_zone_identifier(file, &path, "[ZoneTransfer]\r\nZoneId=3\r\n")
            })?;
            assert_eq!(std::fs::metadata(&path)?.modified()?, before);
            assert_eq!(Candidate::capture(path.clone())?.version, version);
            assert_eq!(std::fs::read(&path)?, b"payload");
            let mut stream = path.into_os_string();
            stream.push(":Zone.Identifier");
            assert!(std::fs::read_to_string(stream)?.contains("ZoneId=3"));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn moved_during_marking_cannot_certify_the_replacement() -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("output");
        let saved = root.path().join("moved");
        std::fs::write(&path, b"first")?;
        let target = Candidate::capture(path.clone())?;
        let result = target.mark_with(|pinned| {
            std::fs::rename(&path, &saved)?;
            std::fs::write(&path, b"other")?;
            assert!(crate::file_hash::same_file(
                pinned,
                &std::fs::File::open(&saved)?
            )?);
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(std::fs::read(&path)?, b"other");
        assert_eq!(std::fs::read(saved)?, b"first");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn failed_mark_or_changed_content_cannot_issue_a_version() -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("output");
        std::fs::write(&path, b"first")?;
        let target = Candidate::capture(path.clone())?;
        let failed = target.mark_with(|_| Err(std::io::ErrorKind::PermissionDenied.into()));
        assert_eq!(
            failed.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );

        let changed = target.mark_with(|_| {
            std::fs::write(&path, b"other")?;
            std::fs::File::open(&path)?.set_modified(std::time::UNIX_EPOCH)
        });
        assert!(changed.is_err());
        assert_eq!(std::fs::read(&path)?, b"other");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn restored_mtime_cannot_certify_an_in_place_rewrite() -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("output");
        std::fs::write(&path, b"first")?;
        let target = Candidate::capture(path.clone())?;
        let result = target.mark_with(|pinned| {
            let modified = pinned.metadata()?.modified()?;
            let writer = std::fs::File::options().write(true).open(&path)?;
            std::os::unix::fs::FileExt::write_all_at(&writer, b"other", 0)?;
            writer.set_modified(modified)
        });
        let current = Candidate::capture(path.clone())?;
        assert!(target.version.same_after_rename(&current.version));
        assert!(result.is_err());
        assert_eq!(std::fs::read(path)?, b"other");
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn deferred_mark_rejects_same_size_replacement_and_hard_links() -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("output");
        std::fs::write(&file, b"first")?;
        let target = Candidate::capture(file.clone())?;
        std::fs::rename(&file, root.path().join("saved"))?;
        std::fs::write(&file, b"other")?;
        assert!(target.open().is_err());
        std::fs::hard_link(&file, root.path().join("alias"))?;
        assert!(Candidate::capture(file.clone()).is_err());
        assert_eq!(std::fs::read(file)?, b"other");
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn deferred_quarantine_marks_only_unchanged_delivery_members() -> anyhow::Result<()> {
        use std::process::Command;

        let root = tempfile::tempdir()?;
        let video = root.path().join("clip.mp4");
        let audio = root.path().join("clip.m4a");
        let extra = root.path().join("clip.srt");
        std::fs::write(&video, b"video")?;
        std::fs::write(&audio, b"audio")?;

        let db = crate::db::Db::connect("sqlite::memory:").await?;
        let url = "https://example.org/clip.mp4";
        let base = root.path().to_str().unwrap();
        db.insert_task("clip", url, "clip.mp4", base, 1, 0, "", "", "", 1)
            .await?;
        sqlx::query("UPDATE tasks SET audio_output_name='clip.m4a' WHERE id='clip'")
            .execute(db.pool())
            .await?;
        let run = db.claim_run("clip", 1).await?;
        let proof = run.delivery_members("clip").await?;
        run.seal_delivery("clip", &proof).await?;
        run.complete_transfer("clip", 10).await?;
        run.release_run().await?;

        std::fs::write(&extra, b"local")?;
        let members = db.source_mark_members("clip").await?;
        db.close().await;
        // 候选已交给异步标记器；首件被等长替换，不应连带跳过原音轨。
        std::fs::rename(&video, root.path().join("original"))?;
        std::fs::write(&video, b"other")?;
        spawn_mark_downloaded(members, url.into(), String::new(), false, Vec::new())
            .expect("macOS must schedule quarantine")
            .await?
            .expect_err("partial marking must not produce a delivery receipt");

        for path in [&video, &extra] {
            let attrs = Command::new("/usr/bin/xattr").arg(path).output()?;
            assert!(attrs.status.success(), "cannot list attributes of {path:?}");
            assert!(
                !String::from_utf8_lossy(&attrs.stdout)
                    .lines()
                    .any(|name| name == "com.apple.quarantine"),
                "unexpected quarantine on {path:?}"
            );
        }
        let attr = Command::new("/usr/bin/xattr")
            .args(["-p", "com.apple.quarantine"])
            .arg(&audio)
            .output()?;
        assert!(attr.status.success());
        let value = std::str::from_utf8(&attr.stdout)?.trim();
        assert!(value.starts_with("0081;") && value.ends_with(";FluxDown;"));
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn deferred_quarantine_returns_pinned_versions_in_delivery_order() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let primary = root.path().join("video");
        let audio = root.path().join("audio");
        std::fs::write(&primary, b"video")?;
        std::fs::write(&audio, b"audio")?;
        let members = vec![
            Candidate::capture(primary.clone())?,
            Candidate::capture(audio.clone())?,
        ];
        let versions =
            spawn_mark_downloaded(members, String::new(), String::new(), false, Vec::new())
                .expect("macOS must schedule quarantine")
                .await??;
        assert_eq!(
            versions,
            [
                Candidate::capture(primary)?.version,
                Candidate::capture(audio)?.version,
            ]
        );
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn quarantine_written_to_pinned_file_preserves_contents() -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("output");
        std::fs::write(&file, b"download")?;
        let target = Candidate::capture(file.clone())?;
        let value = quarantine_value(255);
        let version = target.mark_with(|pinned| platform::mark(pinned, &value))?;
        assert_eq!(Candidate::capture(file.clone())?.version, version);
        let output = std::process::Command::new("/usr/bin/xattr")
            .args(["-p", "com.apple.quarantine"])
            .arg(&file)
            .output()?;
        assert!(output.status.success());
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), value);
        assert_eq!(std::fs::read(file)?, b"download");
        Ok(())
    }
}
