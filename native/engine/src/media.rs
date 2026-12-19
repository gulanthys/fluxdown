//! Shared media limits, tool probe and sidecar naming. Neither adapter owns the other.
use crate::db::Db;
use crate::downloader::DownloadError;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// 小请求(playlist / 密钥 / MPD)的整体超时:响应体只有几 KB~几 MB,30s 足够;
/// 段 body 不能用整体超时(单段可达 256MB),见 `SEGMENT_IDLE_TIMEOUT`。
pub(crate) const SMALL_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// 段请求等待响应头的上限。
pub(crate) const SEGMENT_HEADER_TIMEOUT: Duration = Duration::from_secs(30);
/// 段 body 逐 chunk 空闲上限:比 HTTP 路径的 5/10s 宽松,HLS 常见限速 CDN。
pub(crate) const SEGMENT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// mux 使用的 ffmpeg 路径：manager 解析注入的组件路径，缺省回退 PATH 名。
pub(crate) fn effective_ffmpeg(configured: Option<&Path>) -> &Path {
    configured.unwrap_or(Path::new("ffmpeg"))
}

/// `ffmpeg -version` 能在 5 秒内正常退出即视为可用。
///
/// 用于在下载开始前决定是否值得下载独立音轨 / 走 ffmpeg 流复制——可用性在
/// 收尾阶段才暴露会白白浪费整条音轨的流量。
pub(crate) async fn ffmpeg_usable(ffmpeg: &Path) -> bool {
    let mut cmd = tokio::process::Command::new(ffmpeg);
    crate::proc::no_console_window(&mut cmd);
    let run = cmd
        .arg("-version")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .status();
    matches!(
        tokio::time::timeout(std::time::Duration::from_secs(5), run).await,
        Ok(Ok(status)) if status.success()
    )
}

pub(crate) fn build_audio_path(video_path: &Path) -> PathBuf {
    let stem = video_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("video");
    let file_name = format!("{}.audio.m4a", stem);
    match video_path.parent() {
        Some(parent) => parent.join(file_name),
        None => PathBuf::from(file_name),
    }
}

pub(crate) async fn record_audio_output(
    db: &Db,
    task_id: &str,
    audio: &Path,
) -> Result<(), DownloadError> {
    let name = audio
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            DownloadError::Other(format!("invalid audio output: {}", audio.display()))
        })?;
    db.add_task_artifact(task_id, name).await?;
    Ok(())
}

pub(crate) fn force_ts_extension(name: &str) -> String {
    let stem = name.rsplit_once('.').map_or(name, |(stem, _)| stem);
    format!("{stem}.ts")
}
