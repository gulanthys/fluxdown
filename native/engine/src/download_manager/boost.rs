//! Boost（优先下载）：单个任务独占带宽，其余活跃 / 排队任务让位暂停，Boost 结束时按序恢复。
//!
//! 生命周期不变式：
//! - 只有未结束的任务（等待 / 准备中 / 下载中 / 暂停）可设为优先；已完成、失败的任务被拒绝
//!   （[`BoostError`]），绝不为它们暂停其他任务。
//! - 优先任务一旦不再在途（完成、失败、暂停、删除、插件解析失败或裂变、「文件已存在」
//!   取消……），Boost 立即结束并恢复让位任务：常规路径各自清理，引擎回流入口再经
//!   [`DownloadManager::reconcile_priority`] 统一兜底，不留「一直可取消」的残留状态。
//! - 状态随每次变化写入 config `boost_state`；daemon 重启后由
//!   [`DownloadManager::resume_on_start`] 按 `auto_resume_on_start` 恢复 Boost 或将让位任务
//!   视作被中断任务处理，避免它们永久停在暂停态。

use crate::db::{PersistedBoost, StartupClaim};

use super::{DownloadManager, QueuedTask};
use crate::db::DbError;
use crate::events::EngineEvent;
use crate::logger::log_info;

/// config 表 key：上次运行中的 Boost 状态（引擎私有，UI 不读写）。
const BOOST_STATE_KEY: &str = "boost_state";

/// 设为优先任务被拒绝的原因。
#[derive(Debug, thiserror::Error)]
pub enum BoostError {
    #[error("task not found")]
    NotFound,
    #[error("task is already completed")]
    Completed,
    #[error("task has ended with an error")]
    Ended,
    #[error("task belongs to a stopped queue")]
    QueueStopped,
    #[error("load task for boost: {0}")]
    Db(#[from] DbError),
}

impl DownloadManager {
    /// Set or toggle the priority (Boost) download task.
    ///
    /// - If `task_id` is empty, or equals the current priority task → cancel boost.
    /// - Completed, failed or blocked-by-queue targets leave other tasks untouched.
    /// - Otherwise: auto-pause all other active/queued tasks, ensure the target
    ///   task is downloading, and broadcast the new state to the host.
    pub async fn set_priority_task(&mut self, task_id: String) -> Result<(), BoostError> {
        if task_id.is_empty() || self.priority_task_id.as_deref() == Some(task_id.as_str()) {
            self.clear_priority().await;
            return Ok(());
        }
        let task = self
            .db
            .load_task_by_id(&task_id)
            .await?
            .ok_or(BoostError::NotFound)?;
        match task.status {
            3 => return Err(BoostError::Completed),
            4 => return Err(BoostError::Ended),
            _ => {}
        }
        // A waiting target in a stopped queue cannot take over. Leave the
        // current priority and all its workers intact, as on a failed launch.
        if !self.runs.active(&task_id) && !super::admission::running(&self.queues, &task.queue_id) {
            return Err(BoostError::QueueStopped);
        }
        drop(task);

        // 切换 boost 目标时，保留上一轮 boost 自动暂停的任务 ID，
        // 使它们在新 boost 结束时也能一并被恢复，避免永久卡在暂停状态。
        // 将新目标从集合中移除（它将被启动，不需要在结束时当作"恢复对象"）。
        self.auto_paused_ids.retain(|id| id != &task_id);
        self.priority_task_id = None;

        // Keep the original request, including any one-shot body, through handoff.
        let target_queued: Option<QueuedTask> = self
            .pending_queue
            .iter()
            .position(|q| q.task_id == task_id)
            .and_then(|pos| self.pending_queue.remove(pos));

        // 让位过程不调度新任务。恢复时现有运行和待重连任务优先，等待项保留 FIFO。
        let yielding: Vec<_> = self
            .runs
            .active_ids()
            .chain(self.runs.resuming_ids())
            .chain(self.pending_queue.iter().map(|task| &task.task_id))
            .filter(|id| **id != task_id)
            .cloned()
            .collect();
        for id in yielding {
            self.record_auto_paused(&id);
            self.edit_jobs.cancel(&id);
            self.pause_task_inner(&id, false, false, false).await;
        }

        self.priority_task_id = Some(task_id.clone());

        if !self.runs.active(&task_id) {
            if let Some(queued) = target_queued {
                self.pending_queue.push_front(queued);
                self.drain_queue().await;
            } else {
                self.resume_task(&task_id).await;
            }
        }

        // 验证目标任务是否真的启动成功（或处于重建连接 flush 窗口、旧 writer 收尾即恢复）。
        // 若 do_resume_task / resume_task 内部出错（DB 读取失败、BT 初始化失败等），
        // 任务不会出现在 active_tokens 中。此时必须取消 boost 并恢复已暂停的任务，
        // 否则客户端会显示 boost 激活但实际无任务下载，产生莫名其妙的结果。
        if !self.runs.active(&task_id)
            && !self.has_pending_resume(&task_id)
            && !self.pending_queue.iter().any(|q| q.task_id == task_id)
        {
            log_info!(
                "[manager] boost: target task {} failed to start — cancelling boost mode",
                task_id
            );
            self.clear_priority().await;
            return Ok(());
        }

        log_info!(
            "[manager] boost mode: priority={}, auto_paused={}",
            task_id,
            self.auto_paused_ids.len()
        );

        self.persist_boost().await;
        self.sink.emit(EngineEvent::PriorityTaskChanged {
            priority_task_id: task_id,
            auto_paused_count: self.auto_paused_ids.len() as i32,
        });
        Ok(())
    }

    /// 登记一个被 Boost 自动暂停的任务；已登记的保持原有顺序（去重）。
    pub(super) fn record_auto_paused(&mut self, task_id: &str) {
        if !self.auto_paused_ids.iter().any(|id| id == task_id) {
            self.auto_paused_ids.push(task_id.to_owned());
        }
    }

    /// Cancel boost mode and resume all auto-paused tasks.
    pub(super) async fn clear_priority(&mut self) {
        let was_active = self.priority_task_id.take().is_some();
        // 按暂停顺序恢复：先前活跃的任务优先拿回槽位，其后是原 FIFO 顺序的排队任务。
        let to_resume: Vec<String> = std::mem::take(&mut self.auto_paused_ids);
        if was_active {
            self.persist_boost().await;
        }
        log_info!(
            "[manager] boost cancelled, resuming {} tasks",
            to_resume.len()
        );
        self.restore_boost_paused(to_resume, &std::collections::HashSet::new())
            .await;
        // 在发出 PriorityTaskChanged 之前广播最新队列位置。
        // resume_task 对于无空余槽的任务只是将其入队，不会主动广播。
        // 此次广播确保宿主在收到 PriorityTaskChanged 时已知道哪些任务在队列中
        // （queuePosition > 0），使 pauseAll 能正确识别并暂停它们。
        self.broadcast_queue_positions();
        self.sink.emit(EngineEvent::PriorityTaskChanged {
            priority_task_id: String::new(),
            auto_paused_count: 0,
        });
    }

    /// 兜底：优先任务已不在途（活跃 / 解析中 / 排队都不是）→ 结束 Boost 并恢复让位任务。
    ///
    /// 引擎回流入口（`on_task_done` / `on_resolve_ready`）处理完后调用，覆盖完成、失败、
    /// 插件解析失败或裂变、「文件已存在」取消等不经常规 Boost 守卫的离场路径。
    pub(super) async fn reconcile_priority(&mut self) {
        let Some(priority) = self.priority_task_id.as_deref() else {
            return;
        };
        // 内部重建连接（改线程数 / 换全局出口）暂停后挂起的恢复：旧 writer 收尾即重新起飞，
        // 仍算在途。
        let in_flight = self.runs.active(priority)
            || self.has_pending_resolve(priority)
            || self.pending_queue.iter().any(|q| q.task_id == priority)
            || self.runs.resuming(priority);
        if in_flight {
            return;
        }
        log_info!(
            "[manager] boost: priority task {} is no longer in flight — ending boost",
            priority
        );
        self.clear_priority().await;
    }

    /// 批量暂停摘掉 Boost 登记后同步持久化（不经 [`Self::clear_priority`]）。
    pub(super) async fn release_priority_for_batch(&mut self) -> Vec<String> {
        self.priority_task_id = None;
        let paused = std::mem::take(&mut self.auto_paused_ids);
        self.persist_boost().await;
        paused
    }

    /// 把当前 Boost 状态写入 config（无 Boost 时删除 key）。只在 Boost 变化时调用，
    /// 不引入周期写。
    async fn persist_boost(&self) {
        let result = match self.priority_task_id.as_deref() {
            None => self.db.delete_config(BOOST_STATE_KEY).await,
            Some(priority) => {
                let state = PersistedBoost {
                    priority: priority.to_owned(),
                    auto_paused: self.auto_paused_ids.clone(),
                };
                match serde_json::to_string(&state) {
                    Ok(json) => self.db.set_config(BOOST_STATE_KEY, &json).await,
                    Err(error) => {
                        crate::logger::report_error(
                            "download-manager",
                            "encode boost state",
                            &error,
                        );
                        return;
                    }
                }
            }
        };
        if let Err(error) = result {
            crate::logger::report_error("download-manager", "persist boost state", &error);
        }
    }

    pub(super) fn startup_eligible(&self, row: &crate::model::TaskInfo) -> bool {
        row.properties.scheduled_at == 0
            && !self.browser_owns_source(row)
            && row.request_method.is_empty()
            && (!super::is_bt_url(&row.url) || (cfg!(feature = "bt") && self.bt_config.enabled))
            && (!super::is_ed2k_url(&row.url) || cfg!(feature = "ed2k"))
            && self
                .queues
                .get(&row.queue_id)
                .is_some_and(|queue| queue.is_running)
    }

    pub(super) async fn resume_on_start(&mut self, claim: &StartupClaim) -> Result<(), DbError> {
        self.db.validate_startup(claim).await?;
        let mut rows = self.prepare_batch_resume(&claim.ids).await?;
        rows.retain(|_, row| matches!(row.status, 0 | 1 | 2 | 5) && self.startup_eligible(row));
        // A spent budget is a known refusal. An unreadable budget must not
        // release the remaining reservation as if the target had been refused.
        for id in &claim.ids {
            if rows.contains_key(id)
                && (self.db.retry_budget(id).await?.blocked || self.retries.is_blocked(id))
            {
                rows.remove(id);
            }
        }
        let mut ids: Vec<_> = claim
            .ids
            .iter()
            .filter(|id| rows.contains_key(*id))
            .cloned()
            .collect();
        if let Some(target) = claim.priority.as_ref().filter(|p| rows.contains_key(*p)) {
            let target_rows = rows.remove_entry(target).into_iter().collect();
            self.priority_task_id = Some(target.clone());
            self.dispatch_batch_resume(std::slice::from_ref(target), target_rows, false)
                .await;
            if self.runs.active(target)
                || self.has_pending_resume(target)
                || self.pending_queue.iter().any(|q| &q.task_id == target)
            {
                ids.retain(|id| id != target);
                self.auto_paused_ids.clone_from(&ids);
                let state = PersistedBoost {
                    priority: target.clone(),
                    auto_paused: ids,
                };
                self.db
                    .finish_startup(claim, std::slice::from_ref(target), Some(&state))
                    .await?;
                self.sink.emit(EngineEvent::PriorityTaskChanged {
                    priority_task_id: target.clone(),
                    auto_paused_count: self.auto_paused_ids.len() as i32,
                });
                return Ok(());
            }
            self.priority_task_id = None;
            self.db
                .confirm_startup_dispatch(std::iter::once(target))
                .await?;
            ids.retain(|id| id != target);
        }
        self.dispatch_batch_resume(&ids, rows, false).await;
        self.db.finish_startup(claim, &ids, None).await
    }
}
