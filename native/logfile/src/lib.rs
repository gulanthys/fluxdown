//! 桌面进程（`fluxdown-desktop` / `fluxdown-agent`）共用的诊断日志文件。
//!
//! - 单文件 + 单个轮转副本：`<stem>.log` 写满 [`MAX_FILE_BYTES`] 后改名为 `<stem>.log.1`
//!   （覆盖旧副本），每个进程的日志总量恒不超过两倍上限；
//! - 每个文件开头都有会话头（进程、版本、环境），轮转后在新文件重写一遍，单个文件可独立阅读；
//! - 重复消息限流（见 [`throttle`]）：循环故障只保留前几条 + 周期摘要，不冲掉启动上下文；
//! - 逐行直接 `write` 到操作系统（无用户态缓冲），进程崩溃或被强杀时已写的行不丢；
//! - [`install_panic_hook`] 把 panic 与回溯写进同一文件，再交给原有 hook。
//!
//! 零第三方依赖：`log` / `tracing` 适配器由各宿主自己实现，本 crate 只负责落盘策略。

mod sanitize;
pub mod startup;
mod throttle;
mod time;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime};

pub use sanitize::{ANDROID_DISK_URL_PATTERN, SANITIZE_PATTERNS};
pub use time::utc_timestamp;

use throttle::{Decision, Summary, Throttle};

/// 单个日志文件上限；超出即轮转。
pub const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
/// 单行上限：超长的调试转储截断，避免一条消息挤掉大段历史。
const MAX_LINE_BYTES: usize = 8 * 1024;
/// panic hook 等待日志锁的上限（锁被其它线程短暂持有时）。
const PANIC_LOCK_WAIT: Duration = Duration::from_millis(200);

static GLOBAL: OnceLock<LogFile> = OnceLock::new();
static PANIC_HOOK: OnceLock<()> = OnceLock::new();

/// 日志级别；与 `log` / `tracing` 的五级一一对应。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl Level {
    /// 等宽级别名，日志列对齐。
    #[must_use]
    pub const fn as_padded_str(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN ",
            Self::Info => "INFO ",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }

    /// 解析 `error`/`warn`/`info`/`debug`/`trace`（大小写、首尾空白不敏感）。
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "error" => Some(Self::Error),
            "warn" | "warning" => Some(Self::Warn),
            "info" => Some(Self::Info),
            "debug" => Some(Self::Debug),
            "trace" => Some(Self::Trace),
            _ => None,
        }
    }
}

/// 一个进程的诊断日志文件。
pub struct LogFile {
    path: PathBuf,
    rotated_path: PathBuf,
    max_file_bytes: u64,
    sink: Sink,
    state: Mutex<State>,
}

type Verify = dyn Fn(&Path, Option<&File>) -> io::Result<()> + Send + Sync;

enum Sink {
    Plain,
    Redacted {
        redact: fn(&str) -> String,
        fallback_dir: Option<PathBuf>,
        fallback: OnceLock<Box<LogFile>>,
    },
    Guarded(Box<Verify>),
}

impl Sink {
    fn redacted(redact: fn(&str) -> String, fallback_dir: Option<PathBuf>) -> Self {
        Self::Redacted {
            redact,
            fallback_dir,
            fallback: OnceLock::new(),
        }
    }

    fn open_append(&self, path: &Path, fresh: bool) -> io::Result<File> {
        let mut options = OpenOptions::new();
        options.append(true);
        let Self::Guarded(verify) = self else {
            return options.create(true).open(path);
        };
        verify(path, None)?;
        if !fresh {
            match options.open(path) {
                Ok(file) => return Ok(file),
                Err(error) if error.kind() == io::ErrorKind::NotFound => verify(path, None)?,
                Err(error) => return Err(error),
            }
        }
        // A replaced name must not redirect creation, including after a rename.
        options.create_new(true).open(path)
    }

    fn rotate(&self, path: &Path, rotated_path: &Path, file: File) -> io::Result<File> {
        if let Self::Guarded(verify) = self {
            verify(path, None)?;
            verify(rotated_path, None)?;
            verify(path, Some(&file))?;
        }
        // Replace the backup in one rename; on failure leave both names intact.
        fs::rename(path, rotated_path)?;
        drop(file);
        self.open_append(path, true)
    }
}

struct State {
    file: Option<File>,
    size: u64,
    header: String,
    throttle: Throttle,
}

impl LogFile {
    /// 在 `dir` 下打开 `<stem>.log`（必要时先轮转）并写入会话头。
    ///
    /// `header` 是宿主提供的多行环境描述（版本、路径、关键环境变量……），每次轮转后重写。
    pub fn open(dir: &Path, stem: &str, header: String) -> io::Result<Self> {
        Self::open_with_limit(dir, stem, header, MAX_FILE_BYTES, Sink::Plain)
    }

    fn open_with_limit(
        dir: &Path,
        stem: &str,
        header: String,
        max_file_bytes: u64,
        sink: Sink,
    ) -> io::Result<Self> {
        let name = format!("{stem}.log");
        if matches!(sink, Sink::Guarded(_)) {
            if Path::new(&name).file_name() != Some(std::ffi::OsStr::new(&name)) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "guarded log must be a direct child",
                ));
            }
        } else {
            fs::create_dir_all(dir)?;
        }
        let path = dir.join(name);
        let rotated_path = dir.join(format!("{stem}.log.1"));
        let mut file = sink.open_append(&path, false)?;
        let mut size = file.metadata()?.len();
        if size >= max_file_bytes {
            file = sink.rotate(&path, &rotated_path, file)?;
            size = 0;
        }
        let header = match &sink {
            Sink::Redacted { redact, .. } => redact(&header),
            _ => header,
        };
        let log = Self {
            path,
            rotated_path,
            max_file_bytes,
            sink,
            state: Mutex::new(State {
                file: Some(file),
                size,
                header,
                throttle: Throttle::new(),
            }),
        };
        let mut state = log.lock();
        log.write_banner(&mut state, "session started")?;
        log.rotate_if_full(&mut state)?;
        drop(state);
        Ok(log)
    }

    /// 当前日志文件路径。
    #[must_use]
    pub fn path(&self) -> &Path {
        match &self.sink {
            Sink::Redacted { fallback, .. } => {
                fallback.get().map_or(self.path.as_path(), |log| log.path())
            }
            _ => &self.path,
        }
    }

    /// 写一条日志（受重复限流约束）。`text` 可含换行，续行缩进对齐。
    pub fn log(&self, level: Level, text: &str) {
        self.log_at(level, text, Instant::now());
    }

    fn log_at(&self, level: Level, text: &str, now: Instant) {
        let mut state = self.lock();
        let mut summaries = Vec::new();
        let decision = state.throttle.submit(level, text, now, &mut summaries);
        for summary in &summaries {
            self.write_summary(&mut state, summary);
        }
        match decision {
            Decision::Write {
                last_before_suppression: false,
            } => self.write_line(&mut state, level, text, None),
            Decision::Write {
                last_before_suppression: true,
            } => self.write_line(
                &mut state,
                level,
                text,
                Some("(repeated; identical messages are summarized for the next 60s)"),
            ),
            Decision::Suppress => {}
        }
    }

    /// 写一条不受限流约束的日志（panic、退出原因等一次性关键事件）。
    pub fn log_unthrottled(&self, level: Level, text: &str) {
        let mut state = self.lock();
        self.write_line(&mut state, level, text, None);
    }

    /// 补记所有尚未写出的限流摘要；进程正常退出前调用。
    pub fn flush_suppressed(&self) {
        let mut state = self.lock();
        let mut summaries = Vec::new();
        state.throttle.drain(&mut summaries);
        for summary in &summaries {
            self.write_summary(&mut state, summary);
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_banner(&self, state: &mut State, reason: &str) -> io::Result<()> {
        let banner = format!(
            "====== {} pid={} {reason} ======\n{}",
            utc_timestamp(SystemTime::now()),
            std::process::id(),
            state.header,
        );
        let mut banner = banner.trim_end().to_owned();
        banner.push('\n');
        self.write_bytes(state, banner.as_bytes())
    }

    fn write_summary(&self, state: &mut State, summary: &Summary) {
        let text = format!(
            "[suppressed {} repeats over {}s] {}",
            summary.suppressed,
            summary.span.as_secs(),
            summary.sample
        );
        self.write_line(state, summary.level, &text, None);
    }

    fn write_line(&self, state: &mut State, level: Level, text: &str, suffix: Option<&str>) {
        let sanitized;
        let text = if let Sink::Redacted { redact, .. } = &self.sink {
            sanitized = redact(text);
            sanitized.as_str()
        } else {
            text
        };
        let line = format_line(level, text, suffix, SystemTime::now());
        if let Err(error) = self.append_or_fallback(state, line.as_bytes()) {
            // 不调用宿主 logger：它会再次写入本文件。
            eprintln!(
                "fluxdown_logfile: writing {} failed: {error}",
                self.path.display()
            );
        }
    }

    fn append_or_fallback(&self, state: &mut State, bytes: &[u8]) -> io::Result<()> {
        let Sink::Redacted {
            fallback_dir: Some(dir),
            fallback,
            ..
        } = &self.sink
        else {
            return self.append(state, bytes);
        };
        if let Some(log) = fallback.get() {
            return log.append(&mut log.lock(), bytes);
        }
        if state.file.is_some() {
            match self.append(state, bytes) {
                Ok(()) => return Ok(()),
                Err(error) => eprintln!("fluxdown_logfile: external log write failed: {error}"),
            }
            state.file = None;
        }
        let stem = self
            .path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "log file has no valid stem")
            })?;
        let log = Self::open_with_limit(
            dir,
            stem,
            state.header.clone(),
            self.max_file_bytes,
            Sink::Plain,
        )?;
        let log = fallback.get_or_init(|| Box::new(log));
        log.append(&mut log.lock(), bytes)
    }

    fn append(&self, state: &mut State, bytes: &[u8]) -> io::Result<()> {
        self.write_bytes(state, bytes)?;
        self.rotate_if_full(state)
    }

    fn write_bytes(&self, state: &mut State, bytes: &[u8]) -> io::Result<()> {
        let file = state.file.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        if let Sink::Guarded(verify) = &self.sink {
            verify(&self.path, Some(file))?;
        }
        if let Err(error) = file.write_all(bytes) {
            state.file = None;
            return Err(error);
        }
        state.size = state.size.saturating_add(bytes.len() as u64);
        Ok(())
    }

    fn rotate_if_full(&self, state: &mut State) -> io::Result<()> {
        if state.size < self.max_file_bytes {
            return Ok(());
        }
        let file = state.file.take().ok_or(io::ErrorKind::NotConnected)?;
        state.file = Some(self.sink.rotate(&self.path, &self.rotated_path, file)?);
        state.size = 0;
        self.write_banner(state, "continued after rotation")
    }
}

/// `<UTC 时间> <级别> <文本>[ <后缀>]`，多行文本的续行缩进 4 格；超长截断。
fn format_line(level: Level, text: &str, suffix: Option<&str>, time: SystemTime) -> String {
    let text = truncate(text.trim_end(), MAX_LINE_BYTES);
    let mut line = format!("{} {} ", utc_timestamp(time), level.as_padded_str());
    let mut lines = text.split('\n');
    line.push_str(lines.next().unwrap_or_default().trim_end_matches('\r'));
    for continuation in lines {
        line.push_str("\n    ");
        line.push_str(continuation.trim_end_matches('\r'));
    }
    if let Some(suffix) = suffix {
        line.push(' ');
        line.push_str(suffix);
    }
    line.push('\n');
    line
}

fn truncate(text: &str, limit: usize) -> std::borrow::Cow<'_, str> {
    if text.len() <= limit {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!(
        "{} …[truncated {} bytes]",
        &text[..end],
        text.len() - end
    ))
}

fn initialize<'a>(
    global: &'a OnceLock<LogFile>,
    dir: &Path,
    stem: &str,
    header: String,
    sink: Sink,
) -> io::Result<&'a LogFile> {
    // Serialize the check and the first write, not just publication in OnceLock.
    static INIT: Mutex<()> = Mutex::new(());
    let _init = INIT.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = global.get() {
        if matches!(sink, Sink::Guarded(_)) || matches!(existing.sink, Sink::Guarded(_)) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "cannot reuse or replace a process log across guarded initializations",
            ));
        }
        return Ok(existing);
    }
    let log = LogFile::open_with_limit(dir, stem, header, MAX_FILE_BYTES, sink)?;
    Ok(global.get_or_init(|| log))
}

/// 初始化普通进程级日志文件；重复调用返回首次打开的非受保护实例。
pub fn init_global(dir: &Path, stem: &str, header: String) -> io::Result<&'static LogFile> {
    initialize(&GLOBAL, dir, stem, header, Sink::Plain)
}

/// 在宿主已固定的目录中初始化进程日志。不能复用先前的权限或回退至其它目录。
///
/// 创建或轮转前以 `None` 校验文件名，写入和轮转前以 `Some` 校验打开的原件。
/// 宿主须同时检查目录、租约和进程锁；验证器不能递归调用日志器。
///
/// ```no_run
/// # use std::{fs::File, io, path::Path};
/// # fn start(dir: &Path, check: fn(&Path, Option<&File>) -> io::Result<()>) -> io::Result<()> {
/// let log = fluxdown_logfile::init_guarded(dir, "desktop", "session".into(), check)?;
/// log.log(fluxdown_logfile::Level::Info, "started");
/// # Ok(()) }
/// ```
pub fn init_guarded(
    dir: &Path,
    stem: &str,
    header: String,
    verify: impl Fn(&Path, Option<&File>) -> io::Result<()> + Send + Sync + 'static,
) -> io::Result<&'static LogFile> {
    initialize(&GLOBAL, dir, stem, header, Sink::Guarded(Box::new(verify)))
}

/// Open the process log with a redactor applied before file writes, including panic records.
pub fn init_global_redacted(
    dir: &Path,
    stem: &str,
    header: String,
    redact: fn(&str) -> String,
    fallback_dir: Option<&Path>,
) -> io::Result<&'static LogFile> {
    initialize(
        &GLOBAL,
        dir,
        stem,
        header,
        Sink::redacted(redact, fallback_dir.map(Path::to_path_buf)),
    )
}

/// 进程级日志文件（未初始化时为 `None`）。
#[must_use]
pub fn global() -> Option<&'static LogFile> {
    GLOBAL.get()
}

/// 安装 panic hook：把线程名、位置、消息与回溯写进进程级日志文件，再调用原 hook。
///
/// 重复调用只安装一次。日志锁在 [`PANIC_LOCK_WAIT`] 内拿不到时放弃写文件（避免 panic
/// 发生在持锁路径上时自锁），原 hook 照常执行。
pub fn install_panic_hook() {
    PANIC_HOOK.get_or_init(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if let Some(log) = global() {
                let payload = info
                    .payload()
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("non-string panic payload");
                let location = info
                    .location()
                    .map(|location| format!("{}:{}", location.file(), location.line()))
                    .unwrap_or_else(|| "unknown location".to_owned());
                let thread = std::thread::current();
                let text = format!(
                    "panic in thread '{}' at {location}: {payload}\n{}",
                    thread.name().unwrap_or("<unnamed>"),
                    std::backtrace::Backtrace::force_capture(),
                );
                log.write_panic(&text);
            }
            previous(info);
        }));
    });
}

impl LogFile {
    fn write_panic(&self, text: &str) {
        let deadline = Instant::now() + PANIC_LOCK_WAIT;
        loop {
            match self.state.try_lock() {
                Ok(mut state) => {
                    self.write_line(&mut state, Level::Error, text, None);
                    return;
                }
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    let mut state = poisoned.into_inner();
                    self.write_line(&mut state, Level::Error, text, None);
                    return;
                }
                Err(std::sync::TryLockError::WouldBlock) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(std::sync::TryLockError::WouldBlock) => return,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fluxdown_logfile_{name}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        match fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => panic!("remove stale test directory: {error}"),
        }
        dir
    }

    fn read(path: &Path) -> String {
        fs::read_to_string(path).unwrap_or_else(|error| panic!("read test log: {error}"))
    }

    fn in_log_dir(name: &str, run: impl FnOnce(&Path) -> io::Result<()>) -> io::Result<()> {
        struct Cleanup(PathBuf);

        impl Drop for Cleanup {
            fn drop(&mut self) {
                if let Err(error) = fs::remove_dir_all(&self.0) {
                    eprintln!("clean test directory failed: {error}");
                }
            }
        }

        let dir = temp_dir(name);
        fs::create_dir(&dir)?;
        run(&Cleanup(dir).0)
    }

    fn guarded_log(
        dir: &Path,
        verify: impl Fn(&Path, Option<&File>) -> io::Result<()> + Send + Sync + 'static,
    ) -> io::Result<LogFile> {
        LogFile::open_with_limit(
            dir,
            "agent",
            "guarded header".to_owned(),
            512,
            Sink::Guarded(Box::new(verify)),
        )
    }

    #[test]
    fn guarded_init_requires_an_existing_directory_and_authorized_first_write() -> io::Result<()> {
        in_log_dir("guarded_init", |dir| {
            let missing = dir.join("missing");
            assert!(matches!(
                guarded_log(&missing, |_, _| Ok(())),
                Err(error) if error.kind() == io::ErrorKind::NotFound
            ));
            assert!(!missing.try_exists()?);
            let path = dir.join("agent.log");
            assert!(matches!(
                guarded_log(dir, |_, _| Err(io::ErrorKind::PermissionDenied.into())),
                Err(error) if error.kind() == io::ErrorKind::PermissionDenied
            ));
            assert!(!path.try_exists()?);
            for size in [32, 512] {
                let original = vec![b'a'; size];
                fs::write(&path, &original)?;
                assert!(matches!(
                    guarded_log(dir, |_, file| {
                        if file.is_some() {
                            return Err(io::ErrorKind::PermissionDenied.into());
                        }
                        Ok(())
                    }),
                    Err(error) if error.kind() == io::ErrorKind::PermissionDenied
                ));
                assert_eq!(fs::read(&path)?, original);
                assert!(!dir.join("agent.log.1").try_exists()?);
            }
            Ok(())
        })
    }

    #[test]
    fn guarded_init_never_reuses_a_process_log_or_lease() -> io::Result<()> {
        in_log_dir("guarded_global", |dir| {
            let guarded = || Sink::Guarded(Box::new(|_, _| Ok(())));
            for (first, second, stem) in [
                (Sink::Plain, guarded(), "agent"),
                (guarded(), guarded(), "agent"),
                (guarded(), guarded(), "desktop"),
                (guarded(), Sink::Plain, "desktop"),
            ] {
                let global = OnceLock::new();
                let log = initialize(&global, dir, "agent", String::new(), first)?;
                let before = fs::read(log.path())?;
                assert!(matches!(
                    initialize(&global, dir, stem, String::new(), second),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists
                ));
                assert_eq!(fs::read(log.path())?, before);
                assert!(!dir.join("desktop.log").try_exists()?);
            }
            Ok(())
        })
    }

    #[test]
    fn guarded_revocation_blocks_events_summaries_panics_and_rotation() -> io::Result<()> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        in_log_dir("guarded_revoked", |dir| {
            let revoked = Arc::new(AtomicBool::new(false));
            let check = Arc::clone(&revoked);
            let log = guarded_log(dir, move |_, _| {
                if check.load(Ordering::Relaxed) {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                Ok(())
            })?;
            let now = Instant::now();
            for _ in 0..12 {
                log.log_at(Level::Warn, "repeat", now);
            }
            let before = fs::read(log.path())?;
            let backup = dir.join("agent.log.1");
            fs::write(&backup, "previous")?;
            revoked.store(true, Ordering::Relaxed);
            log.flush_suppressed();
            log.log(Level::Error, "revoked");
            log.write_panic("panic after revocation");
            log.log_unthrottled(Level::Info, &"x".repeat(512));
            assert_eq!(fs::read(log.path())?, before);
            assert_eq!(read(&backup), "previous");
            Ok(())
        })
    }

    #[test]
    fn guarded_rotation_replaces_one_backup_and_repeats_the_header() -> io::Result<()> {
        in_log_dir("guarded_rotate", |dir| {
            let path = dir.join("agent.log");
            let backup = dir.join("agent.log.1");
            let original = "x".repeat(512);
            fs::write(&path, &original)?;
            let log = guarded_log(dir, |_, _| Ok(()))?;
            assert_eq!(read(&backup), original);
            log.log_unthrottled(Level::Info, &"y".repeat(512));
            let previous = read(&backup);
            assert!(previous.contains("session started"));
            assert!(previous.contains("guarded header"));
            log.write_panic("crash in new session");
            let current = read(&path);
            assert!(current.contains("continued after rotation"));
            assert!(current.contains("guarded header"));
            assert!(current.contains("ERROR crash in new session"));
            Ok(())
        })
    }

    #[test]
    fn guarded_rotation_cannot_write_to_a_rejected_reopen() -> io::Result<()> {
        in_log_dir("guarded_reopen", |dir| {
            let backup = dir.join("agent.log.1");
            let rotated = backup.clone();
            let log = guarded_log(dir, move |_, file| {
                if file.is_some() && rotated.try_exists()? {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                Ok(())
            })?;
            log.log_unthrottled(Level::Info, &"x".repeat(512));
            log.write_panic("not authorized");
            assert!(read(&backup).contains("guarded header"));
            assert!(fs::read(log.path())?.is_empty());
            Ok(())
        })
    }

    #[test]
    fn guarded_rotation_preserves_a_replaced_backup_and_the_current_log() -> io::Result<()> {
        in_log_dir("guarded_backup", |dir| {
            let log = guarded_log(dir, |path, file| {
                if file.is_none() && path.ends_with("agent.log.1") && path.try_exists()? {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                Ok(())
            })?;
            let backup = dir.join("agent.log.1");
            fs::write(&backup, "substitute")?;
            log.log_unthrottled(Level::Info, &"x".repeat(512));
            assert_eq!(read(&backup), "substitute");
            let current = read(log.path());
            assert!(current.contains("guarded header"));
            assert!(current.contains(&"x".repeat(512)));
            Ok(())
        })
    }

    #[test]
    fn failed_rename_never_truncates_the_current_log() -> io::Result<()> {
        in_log_dir("rename_failure", |dir| {
            let log = guarded_log(dir, |_, _| Ok(()))?;
            fs::create_dir(dir.join("agent.log.1"))?;
            log.log_unthrottled(Level::Info, &"x".repeat(512));
            let current = read(log.path());
            assert!(current.contains("guarded header"));
            assert!(current.contains(&"x".repeat(512)));
            Ok(())
        })
    }

    #[test]
    fn redacted_sink_persists_headers_events_and_panics_without_the_secret() -> io::Result<()> {
        let dir = temp_dir("redacted");
        let result = (|| {
            let log = LogFile::open_with_limit(
                &dir,
                "agent",
                "header secret".to_owned(),
                2048,
                Sink::redacted(|text| text.replace("secret", "[REDACTED]"), None),
            )?;
            log.log(Level::Info, "event secret");
            log.write_panic("panic secret");
            fs::read_to_string(log.path())
        })();
        fs::remove_dir_all(&dir)?;
        let text = result?;
        for line in ["header [REDACTED]", "event [REDACTED]", "panic [REDACTED]"] {
            assert!(text.contains(line), "{text}");
        }
        assert!(!text.contains("secret"), "{text}");
        Ok(())
    }

    #[test]
    fn external_write_failure_preserves_redaction_and_switches_active_path() -> io::Result<()> {
        let dir = temp_dir("fallback");
        let private = dir.join("private");
        let result = (|| {
            let log = LogFile::open_with_limit(
                &dir,
                "agent",
                String::new(),
                2048,
                Sink::redacted(
                    |text| text.replace("secret", "[REDACTED]"),
                    Some(private.clone()),
                ),
            )?;
            log.lock().file = Some(File::open(log.path())?);
            log.write_panic("panic secret");
            log.log(Level::Info, "continued secret");
            Ok::<_, io::Error>((log.path().to_path_buf(), fs::read_to_string(log.path())?))
        })();
        fs::remove_dir_all(&dir)?;
        let (active, text) = result?;
        assert_eq!(active, private.join("agent.log"));
        assert!(text.contains("panic [REDACTED]"), "{text}");
        assert!(text.contains("continued [REDACTED]"), "{text}");
        assert!(!text.contains("secret"), "{text}");
        Ok(())
    }

    #[test]
    fn rotation_keeps_one_previous_file_and_rewrites_the_header() {
        let dir = temp_dir("rotate");
        let log = LogFile::open_with_limit(
            &dir,
            "desktop",
            "  version: 1.2.3\n".to_owned(),
            2048,
            Sink::Plain,
        )
        .unwrap_or_else(|error| panic!("open: {error}"));
        for index in 0..200 {
            log.log_unthrottled(Level::Info, &format!("line {index} {}", "x".repeat(40)));
        }
        let current = read(&dir.join("desktop.log"));
        let rotated = read(&dir.join("desktop.log.1"));
        assert!(
            current.len() < 2048 + 256,
            "current file stays near the limit"
        );
        assert!(rotated.len() >= 2048 - 256);
        assert!(current.contains("continued after rotation"));
        assert!(
            current.contains("version: 1.2.3"),
            "header repeated after rotation"
        );
        assert!(!dir.join("desktop.log.2").exists(), "only one rotated copy");
        drop(log);
        if let Err(error) = fs::remove_dir_all(&dir) {
            eprintln!("clean test directory failed: {error}");
        }
    }

    #[test]
    fn oversized_file_is_rotated_on_open() {
        let dir = temp_dir("reopen");
        fs::create_dir_all(&dir).unwrap_or_else(|error| panic!("create test directory: {error}"));
        fs::write(dir.join("agent.log"), vec![b'a'; 4096])
            .unwrap_or_else(|error| panic!("write test log: {error}"));
        let log = LogFile::open_with_limit(&dir, "agent", String::new(), 1024, Sink::Plain)
            .unwrap_or_else(|error| panic!("open: {error}"));
        log.log(Level::Warn, "fresh");
        assert_eq!(
            fs::metadata(dir.join("agent.log.1"))
                .unwrap_or_else(|error| panic!("read rotated log metadata: {error}"))
                .len(),
            4096
        );
        assert!(read(&dir.join("agent.log")).contains("WARN  fresh"));
        drop(log);
        if let Err(error) = fs::remove_dir_all(&dir) {
            eprintln!("clean test directory failed: {error}");
        }
    }

    #[test]
    fn repeated_messages_are_summarized_in_the_file() {
        let dir = temp_dir("throttle");
        let log = LogFile::open(&dir, "desktop", String::new())
            .unwrap_or_else(|error| panic!("open: {error}"));
        let start = Instant::now();
        for _ in 0..25 {
            log.log_at(
                Level::Error,
                "DirectX device lost detected: 0x887A0005",
                start,
            );
        }
        log.flush_suppressed();
        let text = read(log.path());
        assert_eq!(text.matches("ERROR DirectX device lost").count(), 10);
        assert!(text.contains("[suppressed 15 repeats over 0s] DirectX device lost detected"));
        drop(log);
        if let Err(error) = fs::remove_dir_all(&dir) {
            eprintln!("clean test directory failed: {error}");
        }
    }

    #[test]
    fn multi_line_and_oversized_text_is_normalized() {
        let time = SystemTime::UNIX_EPOCH;
        let line = format_line(Level::Warn, "first\r\nsecond\n", Some("(tail)"), time);
        assert_eq!(
            line,
            "1970-01-01T00:00:00.000Z WARN  first\n    second (tail)\n"
        );
        let long = "é".repeat(MAX_LINE_BYTES);
        let line = format_line(Level::Info, &long, None, time);
        assert!(line.len() < MAX_LINE_BYTES + 128);
        assert!(line.contains("…[truncated"));
    }

    #[test]
    fn level_parsing_accepts_common_spellings() {
        assert_eq!(Level::parse(" WARN "), Some(Level::Warn));
        assert_eq!(Level::parse("warning"), Some(Level::Warn));
        assert_eq!(Level::parse("verbose"), None);
    }
}
