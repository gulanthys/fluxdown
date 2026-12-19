//! Sample live counters and settle session watermarks independently of slot policy.
use super::{DownloadManager, SeedRowTotals, TaskInfo};
use crate::bt_seeding::{SEED_TIME_FALLBACK_PERSIST_INTERVAL, seed_times_persist_due};
use crate::bt_seeding::{SeedingManager, seed_balance::UploadBatch};
use crate::db::DbError;
use crate::events::EngineEvent;
use crate::logger::log_info;
use std::collections::HashMap;
use std::time::{Duration, Instant};

const WINDOW: usize = 128;
const WRITE_BUDGET: Duration = Duration::from_millis(100);
const ISOLATION_ATTEMPTS: usize = 16;

#[derive(Default)]
pub(super) struct Settlement {
    cursor: String,
    width: usize,
}

fn row_rejected(error: &DbError) -> bool {
    match error {
        DbError::InvalidConfig(_) => true,
        DbError::Sqlx(sqlx::Error::Database(error)) => error.code().is_some_and(|code| {
            code.starts_with("23") || matches!(&*code, "P0001" | "1811" | "275" | "19")
        }),
        _ => false,
    }
}
impl DownloadManager {
    /// 本 tick 是否该把做种时长快照一并落库：有上传增量（同事务顺带写）或距上次
    /// 落库满 [`SEED_TIME_FALLBACK_PERSIST_INTERVAL`]。纯判定见
    /// [`seed_times_persist_due`]；落库时刻由写库成功后的
    /// [`Self::mark_seed_times_persisted`] 登记，写库失败时下个 tick 会重试。
    fn seed_times_due(&self, has_upload_delta: bool) -> bool {
        let last = *self
            .last_seed_time_persist
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        seed_times_persist_due(
            has_upload_delta,
            std::time::Instant::now(),
            last,
            SEED_TIME_FALLBACK_PERSIST_INTERVAL,
        )
    }

    /// 登记做种时长刚刚落库（重置兜底计时）。
    fn mark_seed_times_persisted(&self) {
        *self
            .last_seed_time_persist
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = std::time::Instant::now();
    }

    // Freeze the clock once. A retry must not create fresh work while draining.
    pub(super) async fn flush_seed_times(&self, deadline: tokio::time::Instant) {
        let owner = self.db.seed_projection.lock().await;
        let Some(manager) = owner.as_ref() else {
            return;
        };
        let ids = manager.settlement_ids().await;
        Self::sample_seeder_uploads(manager, &ids).await;
        if !ids.is_empty() {
            match self.db.load_tasks_by_ids(&ids).await {
                Ok(mut rows) => {
                    if let Err(error) = manager.project_rows(&mut rows).await {
                        log_info!("[manager] seeding seal projection: {error}");
                        return;
                    }
                }
                Err(error) => {
                    log_info!("[manager] seeding seal rows: {error}");
                    return;
                }
            }
        }
        let mut times = manager.seed_time_snapshot().await;
        loop {
            let batch = match manager.pending_uploads().await {
                Ok(batch) => batch,
                Err(error) => {
                    log_info!("[manager] seal seeding uploads: {error:?}");
                    return;
                }
            };
            if batch.marks().is_empty() && times.is_empty() {
                self.mark_seed_times_persisted();
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                log_info!(
                    "[manager] seeding drain deadline: {} marks, {} clocks",
                    batch.marks().len(),
                    times.len()
                );
                return;
            }
            if !self
                .settle_window(manager, &batch, &mut times, deadline)
                .await
            {
                tokio::time::sleep_until(
                    deadline.min(tokio::time::Instant::now() + Duration::from_millis(50)),
                )
                .await;
            }
        }
    }

    async fn settle_window(
        &self,
        manager: &SeedingManager,
        batch: &UploadBatch,
        times: &mut Vec<(String, i64)>,
        deadline: tokio::time::Instant,
    ) -> bool {
        times.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let marks = batch.marks();
        let mut ids: Vec<_> = marks
            .iter()
            .chain(times.iter())
            .map(|row| row.0.as_str())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() {
            return false;
        }
        let mut plan = self.seed_settlement.lock().await;
        let mut start = ids.partition_point(|id| *id <= plan.cursor.as_str()) % ids.len();
        let mut width = if plan.width == 0 { WINDOW } else { plan.width };
        let began = Instant::now();
        let mut progress = false;
        let mut paid = Vec::new();
        for _ in 0..ISOLATION_ATTEMPTS {
            if start == ids.len()
                || tokio::time::Instant::now() >= deadline
                || began.elapsed() >= WRITE_BUDGET
            {
                break;
            }
            let end = (start + width).min(ids.len());
            let bounds = |rows: &[(String, i64)]| {
                rows.partition_point(|r| r.0.as_str() < ids[start])
                    ..rows.partition_point(|r| r.0.as_str() <= ids[end - 1])
            };
            let part = batch.window(bounds(marks));
            let clocks = bounds(times);
            let result = self
                .db
                .apply_seeding_tick(&manager.session, part.marks(), &times[clocks.clone()])
                .await;
            if let Err(error) = manager
                .mark_uploads_persisted(&part, result.as_deref().ok())
                .await
            {
                log_info!("[manager] seeding receipt: {error:?}");
                break;
            }
            match result {
                Ok(_) => {
                    manager.ack_times(&times[clocks.clone()]).await;
                    paid.push(clocks);
                    progress = true;
                }
                Err(error) => {
                    log_info!("[manager] seeding settlement: {error}");
                    if !row_rejected(&error) {
                        break;
                    }
                    if end - start > 1 {
                        width = (end - start) / 2;
                        continue;
                    }
                }
            }
            plan.cursor.clear();
            plan.cursor.push_str(ids[end - 1]);
            start = end;
            width = (width * 2).min(WINDOW);
        }
        plan.width = if began.elapsed() >= WRITE_BUDGET {
            (width / 2).max(1)
        } else {
            width
        };
        for range in paid.into_iter().rev() {
            times.drain(range);
        }
        progress
    }

    /// 读每个活动做种者的 librqbit 上传计数，把增量计入其未落库累计。
    /// 返回 `(任务 id, 显示上传速率 B/s)`；暂停中（无 live 快照）的做种者跳过。
    async fn sample_seeder_uploads(
        seeding_mgr: &crate::bt_seeding::SeedingManager,
        task_ids: &[String],
    ) -> Vec<(String, i64)> {
        let mut observed = Vec::with_capacity(task_ids.len());
        let now = std::time::Instant::now();
        for task_id in task_ids {
            let Some(handle) = seeding_mgr.get_handle(task_id).await else {
                continue;
            };
            let stats = handle.stats();
            let Some(live) = stats.live.as_ref() else {
                // 暂停期间没有 live 快照——不能用 0 覆盖。
                continue;
            };
            let Ok(snapshot_uploaded) = i64::try_from(live.snapshot.uploaded_bytes) else {
                log_info!("[manager] seeding counter out of range: {task_id}");
                continue;
            };
            if let Some((_, upload_bps)) = seeding_mgr
                .apply_upload_snapshot(task_id, snapshot_uploaded, now)
                .await
            {
                observed.push((task_id.clone(), upload_bps));
            }
        }
        observed
    }

    /// 做种实时上传帧（每 [`crate::bt_seeding::SEEDING_UPLOAD_SAMPLE_INTERVAL`]）：
    /// 采样各活动做种者的上传，为每个做种者发一条带实时上传速率、累计上传
    /// （已落库 + 未落库）与内存实时做种时长的进度事件。宿主的总上传速率由
    /// 相邻帧的累计增量折算，帧间隔必须与下载进度同为 500ms 级。
    ///
    /// 不写库；任务行事实取自 [`Self::account_seeding_tick`] 刷新的缓存，仅对
    /// 首次出现的做种者批量读一次库。无会话或无做种者时零 I/O。文件名 / 目录 /
    /// 地址留空（各端投影按「空 = 不变」处理）。
    pub async fn tick_seeding_upload(&self) {
        let _order = self.db.lock_event_order().await;
        let owner = self.db.seed_projection.lock().await;
        let Some(seeding_mgr) = owner.as_ref() else {
            return;
        };
        let (task_ids, cut) = seeding_mgr.upload_read_cut().await;
        let missing: Vec<String> = {
            let mut cache = self
                .seed_row_totals
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cache.retain(|id, _| task_ids.contains(id));
            task_ids
                .iter()
                .filter(|id| !cache.contains_key(*id))
                .cloned()
                .collect()
        };
        if task_ids.is_empty() {
            return;
        }
        if !missing.is_empty() {
            match self.db.load_tasks_by_ids(&missing).await {
                Ok(mut tasks) => {
                    if !seeding_mgr
                        .accept_upload_rows(cut, &mut tasks, |t| {
                            (t.task_id.as_str(), &mut t.uploaded_bytes)
                        })
                        .await
                    {
                        return;
                    }
                    let mut cache = self
                        .seed_row_totals
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    for task in &tasks {
                        cache.insert(task.task_id.clone(), SeedRowTotals::of(task));
                    }
                }
                Err(e) => log_info!("[manager] seeding upload sample: load rows error: {}", e),
            }
        }

        let observed = Self::sample_seeder_uploads(seeding_mgr, &task_ids).await;
        let progress = match seeding_mgr.upload_progress().await {
            Ok(progress) => progress,
            Err(error) => {
                log_info!("[manager] seeding upload projection error: {:?}", error);
                return;
            }
        };
        for (task_id, upload_speed_bps) in observed {
            let row = self
                .seed_row_totals
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&task_id)
                .copied();
            let Some(row) = row else {
                continue;
            };
            let Some(&(uploaded_bytes, seeding_time_secs)) = progress.get(&task_id) else {
                continue;
            };
            self.sink.emit(EngineEvent::TaskProgress {
                task_id,
                status: 3,
                downloaded_bytes: row.downloaded_bytes,
                total_bytes: row.total_bytes,
                speed: 0,
                file_name: String::new(),
                save_dir: String::new(),
                url: String::new(),
                error_message: String::new(),
                upload_speed_bps,
                uploaded_bytes,
                seeding_status: 1,
                seeding_message: String::new(),
                seeding_time_secs,
            });
        }
    }

    // Project before submitting. A rejected or ambiguous write cannot change
    // what the limit evaluator sees, even if only part of the window settled.
    pub(super) async fn account_seeding_tick(&self) -> HashMap<String, TaskInfo> {
        let owner = self.db.seed_projection.lock().await;
        let Some(manager) = owner.as_ref() else {
            return HashMap::new();
        };
        let task_ids = manager.settlement_ids().await;
        Self::sample_seeder_uploads(manager, &task_ids).await;
        let mut tasks = match self.db.load_tasks_by_ids(&task_ids).await {
            Ok(tasks) => tasks,
            Err(error) => {
                log_info!("[manager] seeding rows: {error}");
                return HashMap::new();
            }
        };
        if let Err(error) = manager.project_rows(&mut tasks).await {
            log_info!("[manager] seeding projection: {error}");
            return HashMap::new();
        }
        let batch = match manager.pending_uploads().await {
            Ok(batch) => batch,
            Err(error) => {
                log_info!("[manager] seeding batch: {error:?}");
                return HashMap::new();
            }
        };
        let due = self.seed_times_due(!batch.marks().is_empty());
        let mut times = if due {
            manager.seed_time_snapshot().await
        } else {
            manager.deferred_times().await
        };
        if !batch.marks().is_empty() || !times.is_empty() {
            self.settle_window(
                manager,
                &batch,
                &mut times,
                tokio::time::Instant::now() + WRITE_BUDGET,
            )
            .await;
            if due && times.is_empty() {
                self.mark_seed_times_persisted();
            }
        }
        let rows: HashMap<_, _> = tasks.into_iter().map(|t| (t.task_id.clone(), t)).collect();
        *self
            .seed_row_totals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = rows
            .iter()
            .map(|(id, row)| (id.clone(), SeedRowTotals::of(row)))
            .collect();
        rows
    }
}
