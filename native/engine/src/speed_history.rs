//! 任务整个下载期的速度曲线与统计（详情「速度」页的持久数据源）。
//!
//! 进度报告器（`download_manager::progress_reporter`）对下载态（status=1）的任务
//! 按墙钟逐秒把平滑速度喂给 [`SpeedHistory`]；横轴只计下载秒数，暂停 / 排队 /
//! 做种不计入。曲线点数封顶 [`SPEED_HISTORY_MAX_POINTS`]：满额时相邻两点合并、
//! 桶宽翻倍，任意时长的任务都以有界存储覆盖全程。
//!
//! 活跃任务的历史常驻内存（[`SpeedHistoryLive`]，挂在 [`Db`] 上供进度报告器与
//! daemon 查询共享），每 [`SAVE_INTERVAL`] 及离开下载态时落库到
//! `task_speed_history`；只在任务下载期间写库，不破坏空闲静默。

use std::collections::HashMap;
use std::time::{Duration, Instant};

use sqlx::Row as _;

use crate::db::{Db, DbError};

/// 曲线点数上限（偶数：满额时两两合并）。
pub const SPEED_HISTORY_MAX_POINTS: usize = 240;

/// 下载期间的落库间隔；离开下载态时另行立即落库。
const SAVE_INTERVAL: Duration = Duration::from_secs(30);

/// 相邻两帧间隔超过该秒数时只补这么多秒：进度帧在下载态至少每秒数次，
/// 更长的空窗来自进程挂起 / 系统休眠，不是下载时间。
const MAX_GAP_SECS: u64 = 10;

/// 一个任务的速度曲线与统计。
///
/// ```
/// use fluxdown_engine::speed_history::SpeedHistory;
/// let mut history = SpeedHistory::default();
/// history.push_second(100);
/// history.push_second(300);
/// assert_eq!(history.points(), vec![100, 300]);
/// assert_eq!(history.peak_bps, 300);
/// assert_eq!(history.transferred_bytes, 400);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpeedHistory {
    /// 每个已完成点覆盖的下载秒数。
    pub bucket_secs: u32,
    /// 已完成的点（每点为桶内平均速率，字节/秒），最旧在前；长度恒小于上限。
    pub samples: Vec<i64>,
    /// 当前未满桶的速率累计。
    pub pending_sum: i64,
    /// 当前未满桶已累计的秒数（恒小于 `bucket_secs`）。
    pub pending_secs: u32,
    /// 累计下载秒数。
    pub active_secs: i64,
    /// 按逐秒速率累计的传输字节。
    pub transferred_bytes: i64,
    /// 逐秒速率峰值。
    pub peak_bps: i64,
}

impl Default for SpeedHistory {
    fn default() -> Self {
        Self {
            bucket_secs: 1,
            samples: Vec::new(),
            pending_sum: 0,
            pending_secs: 0,
            active_secs: 0,
            transferred_bytes: 0,
            peak_bps: 0,
        }
    }
}

impl SpeedHistory {
    /// 记录一秒下载态的速率（负值按 0 计）。
    pub fn push_second(&mut self, bps: i64) {
        let bps = bps.max(0);
        self.active_secs = self.active_secs.saturating_add(1);
        self.transferred_bytes = self.transferred_bytes.saturating_add(bps);
        self.peak_bps = self.peak_bps.max(bps);
        self.pending_sum = self.pending_sum.saturating_add(bps);
        self.pending_secs += 1;
        if self.pending_secs >= self.bucket_secs {
            self.samples
                .push(self.pending_sum / i64::from(self.pending_secs));
            self.pending_sum = 0;
            self.pending_secs = 0;
            self.compact();
        }
    }

    /// 展示用点序列：已完成的点，外加未满桶的当前均值（若有）。
    #[must_use]
    pub fn points(&self) -> Vec<i64> {
        let mut points = Vec::with_capacity(self.samples.len() + 1);
        points.extend_from_slice(&self.samples);
        if self.pending_secs > 0 {
            points.push(self.pending_sum / i64::from(self.pending_secs));
        }
        points
    }

    /// 满额时相邻两点取均值合并、桶宽翻倍，直到低于上限（落库数据异常时可能多轮）。
    fn compact(&mut self) {
        while self.samples.len() >= SPEED_HISTORY_MAX_POINTS {
            self.samples = self
                .samples
                .chunks(2)
                .map(|pair| {
                    pair.iter().fold(0_i64, |sum, v| sum.saturating_add(*v)) / pair.len() as i64
                })
                .collect();
            self.bucket_secs = self.bucket_secs.saturating_mul(2);
        }
    }

    /// 修正落库值里不满足不变式的字段（桶宽 ≥ 1、未满桶小于桶宽、点数低于上限）。
    fn normalized(mut self) -> Self {
        self.bucket_secs = self.bucket_secs.max(1);
        self.compact();
        if self.pending_secs >= self.bucket_secs {
            self.samples
                .push(self.pending_sum / i64::from(self.pending_secs));
            self.pending_sum = 0;
            self.pending_secs = 0;
            self.compact();
        }
        self
    }
}

/// 下载中或尚未落库的历史；进度报告器写、daemon 查询读，落库与「重新下载」
/// 清空都在同一把锁内完成，过期的落库不会让已清空的历史复活。
#[derive(Default)]
pub struct SpeedHistoryLive {
    entries: tokio::sync::Mutex<HashMap<String, LiveEntry>>,
}

struct LiveEntry {
    history: SpeedHistory,
    /// 已计入历史的最后一秒边界；离开下载态即停表，即使落库失败。
    last_tick: Option<Instant>,
    last_saved: Instant,
    dirty: bool,
}

impl LiveEntry {
    async fn persist(&mut self, db: &Db, task_id: &str) -> Result<(), DbError> {
        if self.dirty {
            save(db, task_id, &self.history).await?;
            self.dirty = false;
            if let Some(tick) = self.last_tick {
                self.last_saved = tick;
            }
        }
        Ok(())
    }
}

/// 重下事务与历史落库互斥；事务未命中或失败时，旧任务仍持有未落库的采样。
pub(crate) async fn with_reset<F: Future<Output = Result<bool, DbError>>>(
    db: &Db,
    task_id: &str,
    reset: F,
) -> Result<bool, DbError> {
    let mut entries = db.speed_history_live().entries.lock().await;
    let committed = reset.await?;
    if committed {
        entries.remove(task_id);
    }
    Ok(committed)
}

impl Db {
    /// 任务的速度历史：优先取内存最新值（含停表后待重试的采样），否则读库。
    pub async fn task_speed_history(&self, task_id: &str) -> Result<Option<SpeedHistory>, DbError> {
        let entries = self.speed_history_live().entries.lock().await;
        if let Some(entry) = entries.get(task_id) {
            return Ok(Some(entry.history.clone()));
        }
        load(self, task_id).await
    }

    /// 清空任务的速度历史（「重新下载」从零开始）。
    pub async fn reset_task_speed_history(&self, task_id: &str) -> Result<(), DbError> {
        with_reset(self, task_id, async {
            sqlx::query("DELETE FROM task_speed_history WHERE task_id = $1")
                .bind(task_id)
                .execute(self.pool())
                .await?;
            // 首次落库前也可能已有内存采样。
            Ok(true)
        })
        .await?;
        Ok(())
    }

    /// 逐项结清活跃任务和停表后未写成的历史；单项失败不跳过其余任务。
    pub async fn flush_speed_history(&self) -> Result<(), DbError> {
        let mut entries = self.speed_history_live().entries.lock().await;
        let mut first_error = None;
        for (task_id, entry) in entries.iter_mut() {
            if let Err(error) = entry.persist(self, task_id).await {
                first_error.get_or_insert(error);
            }
        }
        entries.retain(|_, entry| entry.last_tick.is_some() || entry.dirty);
        first_error.map_or(Ok(()), Err)
    }
}

/// 进度报告器每处理一帧调用一次：下载态逐秒累计（首帧只起表），
/// 离开下载态时停表，落库成功才移出内存。错误只上报，不中断进度链路。
pub(crate) async fn observe(db: &Db, task_id: &str, downloading: bool, bps: i64, now: Instant) {
    let mut entries = db.speed_history_live().entries.lock().await;
    if !downloading {
        if let Some(entry) = entries.get_mut(task_id) {
            entry.last_tick = None;
            if let Err(error) = entry.persist(db, task_id).await {
                crate::logger::report_error("speed-history", "persist on stop", &error);
                return;
            }
            entries.remove(task_id);
        }
        return;
    }
    let Some(entry) = entries.get_mut(task_id) else {
        let history = match load(db, task_id).await {
            Ok(history) => history,
            Err(error) => {
                // 未知基线不能当作零，下一帧重读，避免覆盖已有历史。
                crate::logger::report_error("speed-history", "load", &error);
                return;
            }
        };
        entries.insert(
            task_id.to_owned(),
            LiveEntry {
                dirty: history.is_none(),
                history: history.unwrap_or_default(),
                last_tick: Some(now),
                last_saved: now,
            },
        );
        return;
    };
    let Some(last_tick) = entry.last_tick else {
        // 停表时的写入尚未成功，原地续用完整快照，不计暂停期间的空窗。
        entry.last_tick = Some(now);
        return;
    };
    let elapsed = now.saturating_duration_since(last_tick).as_secs();
    if elapsed == 0 {
        return;
    }
    entry.last_tick = Some(last_tick + Duration::from_secs(elapsed));
    for _ in 0..elapsed.min(MAX_GAP_SECS) {
        entry.history.push_second(bps);
    }
    entry.dirty = true;
    if now.saturating_duration_since(entry.last_saved) >= SAVE_INTERVAL
        && let Err(error) = entry.persist(db, task_id).await
    {
        crate::logger::report_error("speed-history", "persist", &error);
    }
}

/// 任务删除后丢弃内存历史（库行随任务级联删除）。
pub(crate) async fn forget(db: &Db, task_ids: &[String]) {
    let mut entries = db.speed_history_live().entries.lock().await;
    for task_id in task_ids {
        entries.remove(task_id);
    }
}

async fn load(db: &Db, task_id: &str) -> Result<Option<SpeedHistory>, DbError> {
    let Some(row) = sqlx::query(
        "SELECT bucket_secs, samples, pending_sum, pending_secs, active_secs, \
         transferred_bytes, peak_bps FROM task_speed_history WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_optional(db.pool())
    .await?
    else {
        return Ok(None);
    };
    let samples: String = row.try_get("samples")?;
    let samples: Vec<i64> = serde_json::from_str(&samples)
        .map_err(|error| DbError::Sqlx(sqlx::Error::Decode(Box::new(error))))?;
    let bucket_secs: i64 = row.try_get("bucket_secs")?;
    let pending_secs: i64 = row.try_get("pending_secs")?;
    Ok(Some(
        SpeedHistory {
            bucket_secs: u32::try_from(bucket_secs).unwrap_or(u32::MAX),
            samples,
            pending_sum: row.try_get("pending_sum")?,
            pending_secs: u32::try_from(pending_secs.max(0)).unwrap_or(u32::MAX),
            active_secs: row.try_get("active_secs")?,
            transferred_bytes: row.try_get("transferred_bytes")?,
            peak_bps: row.try_get("peak_bps")?,
        }
        .normalized(),
    ))
}

/// 覆盖写入；任务已删除时不产生孤儿行。
async fn save(db: &Db, task_id: &str, history: &SpeedHistory) -> Result<(), DbError> {
    let samples = serde_json::to_string(&history.samples)
        .map_err(|error| DbError::Sqlx(sqlx::Error::Encode(Box::new(error))))?;
    sqlx::query(
        "INSERT INTO task_speed_history (task_id, bucket_secs, samples, pending_sum, \
         pending_secs, active_secs, transferred_bytes, peak_bps) \
         SELECT $1, $2, $3, $4, $5, $6, $7, $8 WHERE EXISTS (SELECT 1 FROM tasks WHERE id = $1) \
         ON CONFLICT(task_id) DO UPDATE SET bucket_secs = excluded.bucket_secs, \
         samples = excluded.samples, pending_sum = excluded.pending_sum, \
         pending_secs = excluded.pending_secs, active_secs = excluded.active_secs, \
         transferred_bytes = excluded.transferred_bytes, peak_bps = excluded.peak_bps",
    )
    .bind(task_id)
    .bind(i64::from(history.bucket_secs))
    .bind(samples)
    .bind(history.pending_sum)
    .bind(i64::from(history.pending_secs))
    .bind(history.active_secs)
    .bind(history.transferred_bytes)
    .bind(history.peak_bps)
    .execute(db.pool())
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{
        MAX_GAP_SECS, SAVE_INTERVAL, SPEED_HISTORY_MAX_POINTS, SpeedHistory, load, observe,
    };
    use crate::db::Db;

    #[test]
    fn full_curve_merges_pairs_and_keeps_exact_totals() {
        let mut history = SpeedHistory::default();
        for second in 0..SPEED_HISTORY_MAX_POINTS as i64 {
            history.push_second(second * 10);
        }
        assert_eq!(history.bucket_secs, 2);
        assert_eq!(history.samples.len(), SPEED_HISTORY_MAX_POINTS / 2);
        assert_eq!(history.samples[0], 5);
        assert_eq!(history.active_secs, SPEED_HISTORY_MAX_POINTS as i64);
        assert_eq!(history.peak_bps, 2390);
        assert_eq!(
            history.transferred_bytes,
            (0..SPEED_HISTORY_MAX_POINTS as i64)
                .map(|s| s * 10)
                .sum::<i64>()
        );

        // 未满 2 秒的当前桶作为展示末点，满桶后才进入已完成点。
        history.push_second(1000);
        assert_eq!(history.points().len(), SPEED_HISTORY_MAX_POINTS / 2 + 1);
        assert_eq!(history.points().last(), Some(&1000));
        history.push_second(0);
        assert_eq!(history.samples.last(), Some(&500));
        assert_eq!(history.pending_secs, 0);
    }

    async fn insert_task(db: &Db, id: &str) {
        db.insert_task(
            id,
            "http://example.com/file.bin",
            "file.bin",
            "/tmp",
            1,
            0,
            "",
            "",
            "",
            0,
        )
        .await
        .expect("insert task");
    }

    async fn reject_writes(db: &Db) {
        sqlx::query(
            "CREATE TRIGGER reject_history BEFORE INSERT ON task_speed_history \
             WHEN NEW.task_id = 't' BEGIN SELECT RAISE(ABORT, 'history unavailable'); END",
        )
        .execute(db.pool())
        .await
        .expect("reject history writes");
    }

    async fn recover_writes(db: &Db) {
        sqlx::query("DROP TRIGGER reject_history")
            .execute(db.pool())
            .await
            .expect("restore history writes");
    }

    #[tokio::test]
    async fn shutdown_retries_stopped_history_without_rewriting_flushed_tasks() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        let start = Instant::now();
        for id in ["t", "active"] {
            insert_task(&db, id).await;
            observe(&db, id, true, 0, start).await;
            observe(&db, id, true, 100, start + Duration::from_secs(2)).await;
        }
        reject_writes(&db).await;
        observe(&db, "t", false, 0, start + Duration::from_secs(3)).await;
        assert_eq!(load(&db, "t").await.expect("rejected"), None);
        assert!(db.flush_speed_history().await.is_err());
        let active = load(&db, "active").await.expect("read").expect("flushed");
        assert_eq!(active.points(), [100, 100]);

        recover_writes(&db).await;
        sqlx::query(
            "CREATE TRIGGER reject_replay BEFORE UPDATE ON task_speed_history \
             BEGIN SELECT RAISE(ABORT, 'clean history replayed'); END",
        )
        .execute(db.pool())
        .await
        .expect("reject duplicate updates");
        db.flush_speed_history().await.expect("retry failed item");
        db.flush_speed_history().await.expect("repeat drain");
        observe(&db, "active", false, 0, start + Duration::from_secs(4)).await;
        db.flush_speed_history().await.expect("after stop");
        assert_eq!(load(&db, "t").await.expect("retried"), Some(active));
    }

    #[tokio::test]
    async fn failed_periodic_save_and_stop_keep_only_download_seconds_on_resume() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        insert_task(&db, "t").await;
        let start = Instant::now();
        observe(&db, "t", true, 0, start).await;
        reject_writes(&db).await;
        let due = start + SAVE_INTERVAL;
        observe(&db, "t", true, 100, due).await;
        assert_eq!(load(&db, "t").await.expect("rejected"), None);
        recover_writes(&db).await;
        observe(&db, "t", true, 200, due + Duration::from_secs(1)).await;
        let saved = load(&db, "t").await.expect("read").expect("retried");
        assert_eq!(saved.active_secs, MAX_GAP_SECS as i64 + 1);

        reject_writes(&db).await;
        observe(&db, "t", true, 300, due + Duration::from_secs(2)).await;
        observe(&db, "t", false, 0, due + Duration::from_secs(3)).await;
        recover_writes(&db).await;
        let resumed = due + Duration::from_secs(500);
        observe(&db, "t", true, 400, resumed).await;
        observe(&db, "t", true, 500, resumed + Duration::from_secs(1)).await;
        db.flush_speed_history().await.expect("drain resumed");
        let history = load(&db, "t").await.expect("read").expect("persisted");
        assert_eq!(history.active_secs, saved.active_secs + 2);
        assert_eq!(history.transferred_bytes, saved.transferred_bytes + 800);
        assert_eq!(history.peak_bps, 500);
    }

    #[tokio::test]
    async fn unreadable_history_is_not_overwritten_with_an_empty_baseline() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        insert_task(&db, "t").await;
        let start = Instant::now();
        observe(&db, "t", true, 0, start).await;
        observe(&db, "t", true, 100, start + Duration::from_secs(1)).await;
        observe(&db, "t", false, 0, start + Duration::from_secs(2)).await;

        sqlx::query("UPDATE task_speed_history SET samples = 'broken' WHERE task_id = 't'")
            .execute(db.pool())
            .await
            .expect("corrupt samples");
        observe(&db, "t", true, 0, start + Duration::from_secs(3)).await;
        observe(&db, "t", false, 0, start + Duration::from_secs(4)).await;
        db.flush_speed_history().await.expect("drain");
        assert!(db.task_speed_history("t").await.is_err());

        sqlx::query("UPDATE task_speed_history SET samples = '[100]' WHERE task_id = 't'")
            .execute(db.pool())
            .await
            .expect("repair samples");
        observe(&db, "t", true, 0, start + Duration::from_secs(5)).await;
        observe(&db, "t", true, 200, start + Duration::from_secs(6)).await;
        db.flush_speed_history().await.expect("after repair");
        let history = load(&db, "t").await.expect("read").expect("persisted");
        assert_eq!(history.points(), [100, 200]);
        assert_eq!(history.transferred_bytes, 300);
    }

    #[tokio::test]
    async fn rejected_reset_preserves_unflushed_samples_until_committed_reset() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        insert_task(&db, "t").await;
        let start = Instant::now();
        observe(&db, "t", true, 0, start).await;
        observe(&db, "t", true, 100, start + Duration::from_secs(1)).await;
        db.flush_speed_history().await.expect("initial save");
        observe(&db, "t", true, 200, start + Duration::from_secs(2)).await;
        sqlx::query(
            "CREATE TRIGGER reject_history BEFORE DELETE ON task_speed_history \
             BEGIN SELECT RAISE(ABORT, 'reset rejected'); END",
        )
        .execute(db.pool())
        .await
        .expect("reject delete");
        assert!(db.reset_task_speed_history("t").await.is_err());
        db.flush_speed_history().await.expect("retain old run");
        let history = load(&db, "t").await.expect("read").expect("persisted");
        assert_eq!(history.points(), [100, 200]);

        recover_writes(&db).await;
        observe(&db, "t", true, 300, start + Duration::from_secs(3)).await;
        db.reset_task_speed_history("t").await.expect("reset");
        db.flush_speed_history().await.expect("after reset");
        assert_eq!(load(&db, "t").await.expect("deleted"), None);
    }

    #[tokio::test]
    async fn observe_counts_download_seconds_persists_on_stop_and_resets() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        insert_task(&db, "t").await;
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);

        observe(&db, "t", true, 100, t0).await;
        observe(&db, "t", true, 100, t0 + Duration::from_millis(2500)).await;
        observe(&db, "t", true, 300, at(3)).await;
        // 休眠后的长空窗只补 MAX_GAP_SECS 秒。
        observe(&db, "t", true, 300, at(60)).await;
        let live = db
            .task_speed_history("t")
            .await
            .expect("live")
            .expect("recorded");
        assert_eq!(live.active_secs, 3 + MAX_GAP_SECS as i64);
        assert_eq!(live.peak_bps, 300);
        assert_eq!(&live.points()[..3], &[100, 100, 300]);

        // 离开下载态落库；暂停时长不计入，恢复后接着累计。
        observe(&db, "t", false, 0, at(61)).await;
        assert_eq!(
            db.task_speed_history("t").await.expect("stored"),
            Some(live.clone())
        );
        observe(&db, "t", true, 50, at(500)).await;
        observe(&db, "t", true, 50, at(501)).await;
        let resumed = db
            .task_speed_history("t")
            .await
            .expect("resumed")
            .expect("recorded");
        assert_eq!(resumed.active_secs, live.active_secs + 1);

        // 「重新下载」清空后，迟到的停止帧不得让旧历史复活。
        db.reset_task_speed_history("t").await.expect("reset");
        observe(&db, "t", false, 0, at(502)).await;
        assert_eq!(db.task_speed_history("t").await.expect("after reset"), None);
    }
}
