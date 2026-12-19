//! Projection only: transfer writers own checkpoints and terminal bytes.
use crate::bt_seeding::SEEDING_STATUS_ACTIVE;
use crate::db::Db;
use crate::downloader::{ProgressUpdate, SegmentProgressInfo};
use crate::events::{EngineEvent, EventSink};
use crate::logger::log_info;
use crate::model::SegmentDetail;
use crate::speed_meter::{
    CounterRate, EMA_ALPHA, SPEED_DECAY_FACTOR, SPEED_SAMPLE_INTERVAL_MS, SPEED_SEED_INTERVAL_MS,
    SPEED_ZERO_FLOOR,
};
use crate::transfer_activity::TaskRuntime;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;

mod receipt;
pub use receipt::Receipt;
pub(crate) use receipt::Received;

/// Per-task state tracked by the progress reporter for fixed-window speed
/// sampling.
///
/// Uses a fixed time window (`SPEED_SAMPLE_INTERVAL_MS`) instead of
/// per-update EMA: speed is computed once per window from the accumulated
/// byte delta, which naturally aggregates multi-segment updates and
/// eliminates noise from interleaved worker reports.
struct TaskSpeedState {
    /// EMA-smoothed speed in bytes/sec.
    ema_speed: f64,
    /// Speed counter at the start of the current sampling window (see
    /// `speed_from_transfer`).
    sample_bytes: i64,
    /// Timestamp of the current sampling window start.
    sample_time: std::time::Instant,
    /// Latest speed counter seen (for non-monotonic detection).
    latest_speed_bytes: i64,
    /// 测速计数器是否为传输层接收字节（`ProgressUpdate::transfer_bytes`），否则为
    /// 落盘字节。两种计数不可相减：来源切换时重设测量基线。
    speed_from_transfer: bool,
    /// Highest accepted cumulative input since the last explicit handoff.
    received_high_water: Option<i64>,
    /// Keep the generation identity through settlement until the terminal
    /// frame consumes the cached runtime or a new writer replaces this slot.
    input: Option<Received>,
    /// 已观测但尚未交给宿主的接收字节，展示帧被节流时仍需在退役前结清。
    unsent_transfer_bytes: i64,
    /// Staged transfer is in flight until a terminal frame re-anchors progress.
    staged_download: bool,
    /// Latest downloaded_bytes seen (transfer-baseline settlement).
    latest_bytes: i64,
    /// Resolved file_name (latched from the first non-empty update).
    file_name: String,
    /// Cached segment snapshot — updated on every incoming update that
    /// carries segment_details, regardless of rate-limiting.  This ensures
    /// the next send always has the latest segment data available.
    cached_segments: Option<Vec<SegmentProgressInfo>>,
    /// Latest observed transfer sample, retained until a terminal frame clears activity.
    cached_runtime: Option<TaskRuntime>,
    /// Last status sent to the host.  Used to detect status transitions so that
    /// they are always forwarded immediately (not rate-limited).
    last_sent_status: i32,
    /// Last raw status observed from downloader updates.
    last_raw_status: i32,
    /// 进入下载态后是否仍在等待第一个「有增长」的更新。该更新可能携带
    /// resume 基线跳变（先收 status=1/bytes=0，下一条直接跳到已恢复字节），
    /// 其 delta 不代表真实传输——只用作测量基线、不计入速度。取代旧的
    /// 「整窗 warmup 跳过」：首个速度值从 ~2s 提前到 <1s。
    awaiting_first_growth: bool,
    /// 本次下载态内是否已推送过非零速度。首个非零速度视同状态变更，
    /// 绕过 500ms 节流立即推送（UI 的速度与 ETA 即刻出现）。
    sent_nonzero_speed: bool,
    /// Whether the "no cached segments" anomaly has already been logged for
    /// this task — it indicates a real problem (segment visualization will
    /// be empty) but repeats on every update, so log it only once.
    logged_missing_segments: bool,
    /// 本次下载态内是否已得出过速度估计。只有第一个估计用种子短窗并直接采用；
    /// 停顿衰减到 0 后恢复仍走 1s 窗 + EMA，避免限速器空闲后的突发被短窗放大。
    has_estimate: bool,
    /// BT 上传显示速率：按 librqbit 会话计数器 `uploaded_bytes` 以与下载相同的口径折算，
    /// 不透传 librqbit 的 0.5s 窗瞬时值（见 [`crate::speed_meter`]）。
    upload_rate: CounterRate,
    /// Cumulative uploaded bytes for BT tasks. Kept in memory so the UI
    /// never shows the librqbit counter reset to zero after pause/resume.
    cumulative_uploaded: i64,
}

impl TaskSpeedState {
    fn observe_transfer(&mut self, cumulative: i64) {
        let high = self.received_high_water.get_or_insert(0);
        if cumulative > *high {
            // The balance is a subset of this interval's nonnegative high water.
            self.unsent_transfer_bytes += cumulative - *high;
            *high = cumulative;
        }
    }

    fn finish_transfer(&mut self, task_id: impl Into<String>, sink: &dyn EventSink) {
        if let Some(total) = self.input.as_ref().and_then(Received::retire) {
            // Includes bytes received before cancellation that never reached
            // a frame. The high water already includes the throttled balance.
            self.observe_transfer(total);
            self.received_high_water = None;
        }
        self.flush_transfer(task_id, sink);
    }

    fn flush_transfer(&mut self, task_id: impl Into<String>, sink: &dyn EventSink) {
        if self.unsent_transfer_bytes > 0 {
            sink.emit(EngineEvent::TaskTransferred {
                task_id: task_id.into(),
                bytes: std::mem::take(&mut self.unsent_transfer_bytes),
            });
        }
    }
}

/// Minimum interval between forwarding progress to the host (per task) to avoid
/// flooding the signal channel when many segments report simultaneously.
const MIN_HOST_INTERVAL_MS: u128 = 500;

/// The manager's original progress FIFO, consumed exactly once.
pub struct OrderedProgress(mpsc::Receiver<ProgressUpdate>);

impl OrderedProgress {
    pub(crate) fn new(rx: mpsc::Receiver<ProgressUpdate>) -> Self {
        Self(rx)
    }

    pub async fn report(self, db: Db, sink: Arc<dyn EventSink>) {
        project(self.0, db, sink, true).await;
    }
}

/// A raw receiver may have been filtered or reordered and cannot acknowledge
/// a writer's FIFO barrier.
pub async fn progress_reporter(
    rx: mpsc::Receiver<ProgressUpdate>,
    db: Db,
    sink: Arc<dyn EventSink>,
) {
    project(rx, db, sink, false).await;
}

async fn project(
    mut rx: mpsc::Receiver<ProgressUpdate>,
    db: Db,
    sink: Arc<dyn EventSink>,
    ordered: bool,
) {
    let mut states: HashMap<String, TaskSpeedState> = HashMap::new();
    // Track last time we forwarded progress to the host per task (rate limiting).
    let mut last_host_send: HashMap<String, std::time::Instant> = HashMap::new();
    // BT 数据完成通知去重:每个 task_id 只发一次 `EngineEvent::BtDataFinished`
    // (完成搬移失败后的重试路径可能再次进入 finished 分支)。
    let mut bt_finish_notified: HashSet<String> = HashSet::new();

    while let Some(update) = rx.recv().await {
        let input = if let Some(receipt) = update.receipt {
            let Some(input) = receipt.accept(&update.task_id, ordered, &mut states, sink.as_ref())
            else {
                continue;
            };
            // A replacement may arrive without a terminal frame. Settle the
            // previous input first and start a fresh speed and throttle window.
            if states.get(&update.task_id).is_some_and(|state| {
                state.input.as_ref().map_or_else(
                    || state.received_high_water.is_some(),
                    |old| !old.same_input(&input),
                )
            }) && let Some((id, mut state)) = states.remove_entry(&update.task_id)
            {
                state.finish_transfer(id, sink.as_ref());
                last_host_send.remove(&update.task_id);
            }
            Some(input)
        } else {
            None
        };
        if !update.deleted_tasks.is_empty() {
            let deleted = update.deleted_tasks;
            for task_id in &deleted {
                // The host forgets the task's accounting slot on TasksDeleted.
                if let Some((id, mut state)) = states.remove_entry(task_id) {
                    state.finish_transfer(id, sink.as_ref());
                }
                last_host_send.remove(task_id);
                bt_finish_notified.remove(task_id);
            }
            crate::speed_history::forget(&db, &deleted).await;
            // 与终态帧同理：必须排在任何「删除前读库」的快照之后，否则快照会让已删任务复活。
            let _order = db.lock_event_order().await;
            sink.emit(EngineEvent::TasksDeleted(deleted));
            continue;
        }
        let now = std::time::Instant::now();
        #[cfg(test)]
        let now = tests::FRAME_TIME.try_with(|&time| time).unwrap_or(now);
        let previous_downloaded_bytes = update
            .download_baseline
            .and_then(|_| states.get(&update.task_id).map(|state| state.latest_bytes));

        // 测速计数器：下载器上报了传输层接收字节时用它，否则用落盘字节。
        let initial_counter = update
            .transfer_bytes
            .map_or(update.downloaded_bytes, |n| n.max(0));

        // Latch file_name: once we get a non-empty name, remember it.
        let state = states.entry(update.task_id.clone()).or_insert_with(|| {
            TaskSpeedState {
                ema_speed: 0.0,
                sample_bytes: initial_counter,
                sample_time: now,
                latest_speed_bytes: initial_counter,
                speed_from_transfer: update.transfer_bytes.is_some(),
                received_high_water: None,
                input: None,
                unsent_transfer_bytes: 0,
                staged_download: false,
                latest_bytes: update.downloaded_bytes,
                file_name: String::new(),
                cached_segments: None,
                cached_runtime: None,
                last_sent_status: -1, // never sent yet
                last_raw_status: update.status,
                awaiting_first_growth: update.status == 1,
                sent_nonzero_speed: false,
                logged_missing_segments: false,
                has_estimate: false,
                upload_rate: CounterRate::default(),
                cumulative_uploaded: 0,
            }
        });

        if input.is_some() {
            state.input = input;
        }

        // HLS writers enqueue their final checkpoint before TaskDone (pause) or
        // the failure update. Keep the FIFO order without re-emitting status 1.
        if update.cache_runtime_only {
            state.cached_runtime = update.runtime;
            continue;
        }

        if !update.file_name.is_empty() {
            state.file_name = update.file_name.clone();
        }

        // Always cache the latest segment snapshot, regardless of rate-limiting.
        if update.segment_details.is_some() {
            state.cached_segments = update.segment_details.clone();
        }
        if let Some(runtime) = update.runtime {
            state.cached_runtime = Some(runtime);
        }

        // Out-of-order counters, restored checkpoints and display baselines do
        // not identify a new input. Use the same accepted counter for speed.
        if let Some(cumulative) = update.transfer_bytes {
            state.observe_transfer(cumulative);
        }
        let speed_counter = state.received_high_water.unwrap_or(update.downloaded_bytes);
        let speed_from_transfer = state.received_high_water.is_some();
        state.staged_download |= update.staged_download;

        // -----------------------------------------------------------------
        // Fixed-window speed calculation
        //
        // Instead of computing instant speed on every incoming update
        // (which is noisy for multi-segment downloads where dt can be as
        // short as 5 ms due to interleaved worker reports), we accumulate
        // bytes and compute speed once per SPEED_SAMPLE_INTERVAL_MS.
        //
        // Resume / status-transition handling:
        // - Entering downloading (5/2 -> 1) may carry baseline jumps.
        // - Some sources send an initial status=1 with downloaded=0, then
        //   quickly jump to resumed bytes on the next update.
        // - 首个「有增长」的更新被吸收为测量基线（awaiting_first_growth），
        //   之后的增量才计入速度——跳变永远进不了速度计算。
        // -----------------------------------------------------------------
        let entered_downloading = update.status == 1 && state.last_raw_status != 1;
        if entered_downloading {
            state.ema_speed = 0.0;
            state.sample_bytes = speed_counter;
            state.sample_time = now;
            state.awaiting_first_growth = true;
            state.sent_nonzero_speed = false;
            state.has_estimate = false;
        }

        if update.status == 1 {
            // Non-monotonic check (e.g. server reset, re-probe); switching
            // between written and received counters is a new baseline too.
            if speed_counter < state.latest_speed_bytes
                || speed_from_transfer != state.speed_from_transfer
            {
                state.ema_speed = 0.0;
                state.sample_bytes = speed_counter;
                state.sample_time = now;
                state.awaiting_first_growth = true;
                state.has_estimate = false;
            }

            state.latest_speed_bytes = speed_counter;
            state.speed_from_transfer = speed_from_transfer;

            // 首增长基线吸收：进入下载态后第一个「有增长」的更新可能携带
            // resume 基线跳变，其 delta 不代表真实传输。把它仅用作测量基线
            // （代价：丢弃至多一条更新 ≈ 200ms 的真实增量），后续增量即纯
            // 传输字节。
            if state.awaiting_first_growth && speed_counter > state.sample_bytes {
                state.awaiting_first_growth = false;
                state.sample_bytes = speed_counter;
                state.sample_time = now;
            }

            // Only compute speed when the sampling window expires.
            // 本次下载态尚无估计时用种子短窗尽快出第一个值并直接采用；之后一律
            // 1s 稳态窗 + EMA 平滑——包括停顿衰减到 0 后的恢复，否则限速器空闲期
            // 攒下的突发会被短窗直接显示成超限速度。
            let window_ms = if state.has_estimate {
                SPEED_SAMPLE_INTERVAL_MS
            } else {
                SPEED_SEED_INTERVAL_MS
            };
            let window_elapsed_ms = now.duration_since(state.sample_time).as_millis();
            if window_elapsed_ms >= window_ms {
                let dt = now.duration_since(state.sample_time).as_secs_f64();
                let delta = speed_counter.saturating_sub(state.sample_bytes);

                if delta > 0 && dt > 0.01 {
                    let window_speed = delta as f64 / dt;
                    if state.has_estimate {
                        state.ema_speed =
                            EMA_ALPHA * window_speed + (1.0 - EMA_ALPHA) * state.ema_speed;
                    } else {
                        // First valid sample — adopt directly for instant feedback.
                        state.ema_speed = window_speed;
                        state.has_estimate = true;
                    }
                } else {
                    // No new bytes in this window — connection may be stalling.
                    // Decay aggressively so the UI reflects actual throughput.
                    state.ema_speed *= SPEED_DECAY_FACTOR;
                    if state.ema_speed < SPEED_ZERO_FLOOR {
                        state.ema_speed = 0.0;
                    }
                }

                // Advance sampling window baseline.
                state.sample_bytes = speed_counter;
                state.sample_time = now;
            }
            // Within the window: just accumulate bytes, no speed recalc.
        } else {
            // Non-downloading state: reset everything.
            state.ema_speed = 0.0;
            state.awaiting_first_growth = false;
            state.sent_nonzero_speed = false;
            state.has_estimate = false;
            state.sample_bytes = speed_counter;
            state.sample_time = now;
            state.latest_speed_bytes = speed_counter;
            state.speed_from_transfer = speed_from_transfer;
        }
        state.latest_bytes = update.downloaded_bytes;
        state.last_raw_status = update.status;
        state
            .upload_rate
            .observe(u64::try_from(update.uploaded_bytes).unwrap_or(0), now);

        // -----------------------------------------------------------------
        // Only the protocol writer settles upload counters. Projection cannot replay a delta.
        state.cumulative_uploaded = state.cumulative_uploaded.max(update.uploaded_bytes);
        let cumulative_uploaded = state.cumulative_uploaded;

        // BT 数据下载完成标记:绕过节流立即上报(一次性事件,节流可能吞掉),
        // 按 task_id 去重。
        if update.bt_data_finished && bt_finish_notified.insert(update.task_id.clone()) {
            sink.emit(EngineEvent::BtDataFinished {
                task_id: update.task_id.clone(),
            });
        }

        let smoothed_speed = state.ema_speed as i64;
        // 任务速度曲线：下载态逐秒累计平滑速度（与界面显示同源），离开下载态落库。
        crate::speed_history::observe(
            &db,
            &update.task_id,
            update.status == 1,
            smoothed_speed,
            now,
        )
        .await;
        let resolved_name = state.file_name.clone();

        // For terminal states (completed / error / paused) always send immediately.
        // For downloading (status=1) and preparing (status=5), rate-limit to avoid flooding the host.
        // BT tasks that are actively seeding (status=3, seeding_status=1) are also
        // treated as live so the UI keeps receiving upload speed updates.
        let is_seeding = update.seeding_status == SEEDING_STATUS_ACTIVE;
        let is_terminal = update.status != 1 && update.status != 5 && !is_seeding;
        // Status transitions (e.g. preparing→downloading) must also be sent
        // immediately so the UI never skips an intermediate state.
        let is_status_change = update.status != state.last_sent_status;
        // 速度从 0 → 非零的首次转变（起步/恢复后的第一个速度估计）视同
        // 状态变更立即推送：不被 500ms 节流吞掉，速度与 ETA 即刻可见。
        let speed_now_visible =
            update.status == 1 && smoothed_speed > 0 && !state.sent_nonzero_speed;
        let should_send = is_terminal || is_status_change || speed_now_visible || {
            let last = last_host_send.get(&update.task_id);
            last.is_none()
                || now.duration_since(*last.unwrap_or(&now)).as_millis() >= MIN_HOST_INTERVAL_MS
        };

        // Always send if this update carries a newly resolved file_name.
        let has_new_name = !update.file_name.is_empty();

        if should_send
            || has_new_name
            || update.download_baseline.is_some()
            || update.end_transfer_measurement
        {
            // Terminal states (completed / error / paused) should report zero
            // speed so the UI doesn't show a stale EMA value. Active seeders keep
            // their upload speed so the list/detail panels remain accurate.
            let report_speed = if is_terminal { 0 } else { smoothed_speed };
            if report_speed > 0 {
                state.sent_nonzero_speed = true;
            }
            {
                // Terminal and authoritative baseline frames must follow any
                // snapshot whose DB read preceded this transfer boundary.
                let _order = if (update.status != 1 && update.status != 5)
                    || update.download_baseline.is_some()
                {
                    Some(db.lock_event_order().await)
                } else {
                    None
                };
                if let Some(downloaded_bytes) = update.download_baseline {
                    sink.emit(EngineEvent::TaskTransferBaseline {
                        task_id: update.task_id.clone(),
                        downloaded_bytes,
                        previous_downloaded_bytes,
                    });
                    // The host resets its measured flag on a written baseline.
                    // Reassert it even when no new bytes accompany this frame,
                    // or the next disk jump would be counted a second time.
                    if (state.input.is_some() || state.received_high_water.is_some_and(|n| n > 0))
                        && state.unsent_transfer_bytes == 0
                    {
                        sink.emit(EngineEvent::TaskTransferred {
                            task_id: update.task_id.clone(),
                            bytes: 0,
                        });
                    }
                }
                if matches!(update.status, 2..=4) || update.end_transfer_measurement {
                    state.finish_transfer(update.task_id.as_str(), sink.as_ref());
                } else {
                    state.flush_transfer(update.task_id.as_str(), sink.as_ref());
                }
                if state.staged_download && matches!(update.status, 2..=4) {
                    // All staged traffic was accounted above. The terminal
                    // value may restore the old checkpoint, not represent I/O.
                    sink.emit(EngineEvent::TaskTransferBaseline {
                        task_id: update.task_id.clone(),
                        downloaded_bytes: update.downloaded_bytes,
                        previous_downloaded_bytes: None,
                    });
                }
                sink.emit(EngineEvent::TaskProgress {
                    task_id: update.task_id.clone(),
                    status: update.status,
                    downloaded_bytes: update.downloaded_bytes,
                    total_bytes: update.total_bytes,
                    speed: report_speed,
                    file_name: resolved_name,
                    save_dir: update.save_dir,
                    url: String::new(),
                    error_message: update.error_message.clone(),
                    upload_speed_bps: if is_terminal {
                        0
                    } else {
                        state.upload_rate.bps()
                    },
                    uploaded_bytes: cumulative_uploaded,
                    seeding_status: update.seeding_status,
                    seeding_message: update.seeding_message.clone(),
                    seeding_time_secs: update.seeding_time_secs,
                });
                if update.end_transfer_measurement {
                    sink.emit(EngineEvent::TaskTransferMeasurementEnded {
                        task_id: update.task_id.clone(),
                    });
                    // The final measured delta and matching progress have both
                    // reached the host. The next counter starts at zero even
                    // when its first value exceeds the preceding interval.
                    state.received_high_water = None;
                    state.speed_from_transfer = false;
                    state.latest_speed_bytes = update.downloaded_bytes;
                    state.sample_bytes = update.downloaded_bytes;
                    state.sample_time = now;
                    state.ema_speed = 0.0;
                    state.has_estimate = false;
                    state.sent_nonzero_speed = false;
                    state.awaiting_first_growth = true;
                }
            }
            if let Some(mut runtime) = state.cached_runtime.clone() {
                if is_terminal {
                    runtime.sampled_at_ms = chrono::Utc::now().timestamp_millis();
                    runtime.sample_sequence = crate::transfer_activity::next_sample_sequence();
                    if update.total_bytes > 0 {
                        runtime.total_bytes = update.total_bytes;
                    }
                    runtime.active_transfers = runtime.active_transfers.map(|_| 0);
                    for segment in &mut runtime.segments {
                        segment.active = segment.active.map(|_| false);
                        if update.status == 3 {
                            segment.downloaded_bytes = segment.end_byte - segment.start_byte + 1;
                        }
                    }
                }
                sink.emit(EngineEvent::TaskRuntimeChanged(runtime));
            }

            // Send segment-level progress for IDM-style visualization.
            // Use the cached snapshot (updated on every incoming update)
            // instead of the current update's segment_details, because
            // rate-limiting may cause the current update to lack details.
            if let Some(ref segs) = state.cached_segments {
                // When task is completed (status==3), fix up each segment's
                // downloaded_bytes to its full size so the detail panel
                // displays 100% even if the last segment update was stale
                // (e.g. download finished too fast for an intermediate update).
                let final_segs: Vec<SegmentDetail> = if update.status == 3 {
                    segs.iter()
                        .map(|s| {
                            let full_size = s.end_byte - s.start_byte + 1;
                            SegmentDetail {
                                index: s.index,
                                start_byte: s.start_byte,
                                end_byte: s.end_byte,
                                downloaded_bytes: full_size,
                            }
                        })
                        .collect()
                } else {
                    segs.iter()
                        .map(|s| SegmentDetail {
                            index: s.index,
                            start_byte: s.start_byte,
                            end_byte: s.end_byte,
                            downloaded_bytes: s.downloaded_bytes,
                        })
                        .collect()
                };

                // Routine per-send logging is intentionally omitted here:
                // this branch fires up to twice per second per task and the
                // resulting "sending SegmentProgress" lines carry no
                // diagnostic value while dominating the log volume.
                sink.emit(EngineEvent::SegmentProgress {
                    task_id: update.task_id.clone(),
                    total_bytes: update.total_bytes,
                    segment_count: segs.len() as i32,
                    segments: final_segs,
                });
                state.logged_missing_segments = false;
            } else if !state.logged_missing_segments {
                // Genuine anomaly (segment panel will stay empty), but it
                // repeats on every rate-limited send — log once per task
                // until segments appear again.
                log_info!(
                    "[seg-vis] NO cached segments for task {}, segment_details in update: {}",
                    update.task_id,
                    update.segment_details.is_some()
                );
                state.logged_missing_segments = true;
            }

            state.last_sent_status = update.status;
            last_host_send.insert(update.task_id.clone(), now);
        }

        // Clean up tasks that are no longer actively downloading.
        // Status 2 (paused): speed state is stale; a fresh one will be
        //   created via `or_insert_with` when the task resumes.
        // Status 3 (completed) / 4 (error/cancelled/deleted): terminal.
        // 做种期的实时上传统计不经 reporter（由 manager 直接 sink.emit），
        // 完成帧之后不会再有本任务的 ProgressUpdate，保留状态只会泄漏。
        let should_remove_state = update.status == 2 || update.status == 3 || update.status == 4;
        if should_remove_state {
            states.remove(&update.task_id);
            last_host_send.remove(&update.task_id);
        }
    }

    // EOF follows every queued observation. Settle only the remaining measured
    // bytes, without replaying progress or synthesizing a terminal frame.
    for (task_id, mut state) in states {
        state.finish_transfer(task_id, sink.as_ref());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    tokio::task_local! {
        // Keep the real reporter in one throttle window, including across DB awaits.
        pub(super) static FRAME_TIME: std::time::Instant;
    }

    #[derive(Default)]
    struct Sink(Mutex<Vec<EngineEvent>>);

    impl EventSink for Sink {
        fn emit(&self, event: EngineEvent) {
            self.0.lock().expect("capture events").push(event);
        }
    }

    async fn report<const N: usize>(updates: [ProgressUpdate; N]) -> Vec<EngineEvent> {
        let db = Db::connect("sqlite::memory:")
            .await
            .expect("connect mem db");
        let sink = Arc::new(Sink::default());
        let (tx, rx) = mpsc::channel(N);
        for update in updates {
            tx.send(update).await.expect("enqueue progress");
        }
        drop(tx);
        FRAME_TIME
            .scope(
                std::time::Instant::now(),
                progress_reporter(rx, db, sink.clone()),
            )
            .await;
        std::mem::take(&mut *sink.0.lock().expect("read events"))
    }

    fn sample(task: &str, received: Option<i64>, written: i64) -> ProgressUpdate {
        ProgressUpdate {
            task_id: task.into(),
            status: 1,
            transfer_bytes: received,
            downloaded_bytes: written,
            ..Default::default()
        }
    }

    fn measured(input: &Received) -> ProgressUpdate {
        ProgressUpdate {
            receipt: Some(input.sample()),
            ..sample("hls", Some(input.total()), input.total())
        }
    }

    async fn ordered(
        rx: mpsc::Receiver<ProgressUpdate>,
        writer: impl Future<Output = ()>,
    ) -> Vec<EngineEvent> {
        let db = Db::connect("sqlite::memory:")
            .await
            .expect("connect mem db");
        let sink = Arc::new(Sink::default());
        let report = OrderedProgress::new(rx).report(db, sink.clone());
        tokio::join!(writer, FRAME_TIME.scope(std::time::Instant::now(), report));
        std::mem::take(&mut *sink.0.lock().expect("read events"))
    }

    #[tokio::test]
    async fn measured_zero_baseline_does_not_bill_restored_or_verified_bytes() {
        let (tx, rx) = mpsc::channel(2);
        let input = Received::new("hls", tx.downgrade());
        let events = ordered(rx, async move {
            tx.send(ProgressUpdate {
                download_baseline: Some(500),
                downloaded_bytes: 500,
                ..measured(&input)
            })
            .await
            .expect("restore");
            tx.send(ProgressUpdate {
                status: 3,
                ..sample("hls", None, 1000)
            })
            .await
            .expect("verified");
        })
        .await;
        assert!(matches!(
            events.as_slice(),
            [
                EngineEvent::TaskTransferBaseline {
                    downloaded_bytes: 500,
                    ..
                },
                EngineEvent::TaskTransferred { bytes: 0, .. },
                EngineEvent::TaskProgress {
                    downloaded_bytes: 500,
                    ..
                },
                EngineEvent::TaskProgress {
                    downloaded_bytes: 1000,
                    ..
                },
            ]
        ));
    }

    #[tokio::test]
    async fn ordered_drain_combines_throttled_and_unqueued_input_before_terminal() {
        let (tx, rx) = mpsc::channel(3);
        let input = Received::new("hls", tx.downgrade());
        let events = ordered(rx, async move {
            input.record(2);
            tx.send(measured(&input)).await.expect("first sample");
            input.record(1);
            tx.send(measured(&input)).await.expect("throttled sample");
            input.record(2);
            let (inner, guard) = tokio::join!(input.drain(), input.drain());
            inner.expect("writer settlement");
            guard.expect("concurrent settlement");
            input.drain().await.expect("repeat settlement");
            tx.send(ProgressUpdate {
                status: 2,
                ..sample("hls", None, 0)
            })
            .await
            .expect("pause");
        })
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { bytes: 2, .. },
                    EngineEvent::TaskProgress { status: 1, .. },
                    EngineEvent::TaskTransferred { bytes: 3, .. },
                    EngineEvent::TaskProgress { status: 2, .. },
                ]
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn drain_without_a_sample_only_charges_the_named_input_once() {
        let (tx, rx) = mpsc::channel(1);
        let input = Received::new("hls", tx.downgrade());
        let events = ordered(rx, async move {
            input.record(5);
            input.drain().await.expect("settle before first sample");
            drop(tx);
            input.drain().await.expect("already acknowledged");
        })
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [EngineEvent::TaskTransferred { task_id, bytes: 5 }] if task_id == "hls"
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn ordered_eof_uses_received_total_without_replaying_progress() {
        let (tx, rx) = mpsc::channel(2);
        let input = Received::new("hls", tx.downgrade());
        let events = ordered(rx, async move {
            input.record(2);
            tx.send(measured(&input)).await.expect("first sample");
            input.record(1);
            tx.send(measured(&input)).await.expect("throttled sample");
            input.record(2);
        })
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { bytes: 2, .. },
                    EngineEvent::TaskProgress { .. },
                    EngineEvent::TaskTransferred { bytes: 3, .. },
                ]
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn delayed_old_drain_and_sample_cannot_touch_reused_task_slot() {
        let (tx, rx) = mpsc::channel(6);
        let old = Received::new("hls", tx.downgrade());
        let new = Received::new("hls", tx.downgrade());
        let events = ordered(rx, async move {
            old.record(2);
            tx.send(measured(&old)).await.expect("old sample");
            old.record(3);
            new.record(7);
            tx.send(measured(&new)).await.expect("replacement");
            new.record(2);
            tx.send(measured(&new)).await.expect("new throttled sample");
            old.drain().await.expect("late retirement");
            tx.send(measured(&old)).await.expect("stale sample");
            new.record(2);
            new.drain().await.expect("new retirement");
        })
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { bytes: 2, .. },
                    EngineEvent::TaskProgress {
                        downloaded_bytes: 2,
                        ..
                    },
                    EngineEvent::TaskTransferred { bytes: 3, .. },
                    EngineEvent::TaskTransferred { bytes: 7, .. },
                    EngineEvent::TaskProgress {
                        downloaded_bytes: 7,
                        ..
                    },
                    EngineEvent::TaskTransferred { bytes: 4, .. },
                ]
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn raw_reporter_cannot_acknowledge_or_project_a_barrier() {
        let db = Db::connect("sqlite::memory:")
            .await
            .expect("connect mem db");
        let sink = Arc::new(Sink::default());
        let (tx, rx) = mpsc::channel(1);
        let input = Received::new("hls", tx.downgrade());
        input.record(5);
        let writer = async move {
            let result = input.drain().await;
            drop(tx);
            result
        };
        let (result, ()) = tokio::join!(writer, progress_reporter(rx, db, sink.clone()));
        assert_eq!(
            result.expect_err("raw receiver").kind(),
            std::io::ErrorKind::BrokenPipe
        );
        assert!(sink.0.lock().expect("events").is_empty());
    }

    #[tokio::test]
    async fn full_queue_drains_in_fifo_order_when_consumer_resumes() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        let sink = Arc::new(Sink::default());
        let (tx, rx) = mpsc::channel(1);
        let input = Received::new("hls", tx.downgrade());
        input.record(2);
        tx.try_send(ProgressUpdate {
            receipt: Some(input.sample()),
            ..sample("hls", Some(2), 0)
        })
        .expect("fill");
        input.record(3);
        let writer = async move {
            input.drain().await.expect("wait for capacity and receipt");
            drop(tx);
        };
        tokio::join!(biased; writer, OrderedProgress::new(rx).report(db, sink.clone()));
        let events = sink.0.lock().expect("events");
        let bytes: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::TaskTransferred { bytes, .. } => Some(*bytes),
                _ => None,
            })
            .collect();
        assert_eq!(bytes, [2, 3]);
    }

    #[tokio::test]
    async fn full_unconsumed_and_closed_queues_cannot_claim_settlement() {
        use std::io::ErrorKind;

        let (tx, mut rx) = mpsc::channel(1);
        let input = Received::new("hls", tx.downgrade());
        tx.try_send(sample("other", None, 0)).expect("fill queue");
        input.drain().await.expect("empty input needs no barrier");
        input.record(5);
        assert_eq!(
            input.drain().await.expect_err("queue full").kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(rx.try_recv().expect("queued sample").task_id, "other");
        assert_eq!(
            input.drain().await.expect_err("no consumer").kind(),
            ErrorKind::TimedOut
        );
        drop(rx);
        assert_eq!(
            input.drain().await.expect_err("closed queue").kind(),
            ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn regressing_inputs_and_written_baselines_cannot_reopen_a_measured_interval() {
        let events = report([
            sample("a", Some(5), 90),
            sample("a", Some(2), 2),
            sample("a", Some(5), 50),
            sample("a", Some(i64::MIN), 0),
            ProgressUpdate {
                download_baseline: Some(1),
                ..sample("a", Some(3), 1)
            },
            sample("a", None, 8000),
            sample("a", Some(5), 0),
            sample("a", Some(9), 1),
            sample("a", Some(6), 2),
        ])
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { bytes: 5, .. },
                    EngineEvent::TaskProgress {
                        downloaded_bytes: 90,
                        ..
                    },
                    EngineEvent::TaskTransferBaseline {
                        downloaded_bytes: 1,
                        ..
                    },
                    EngineEvent::TaskTransferred { bytes: 0, .. },
                    EngineEvent::TaskProgress {
                        downloaded_bytes: 1,
                        ..
                    },
                    EngineEvent::TaskTransferred { bytes: 4, .. },
                ]
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn explicit_handoff_flushes_before_restarting_the_counter() {
        let events = report([
            sample("a", Some(5), 0),
            sample("a", Some(8), 0),
            ProgressUpdate {
                end_transfer_measurement: true,
                ..sample("a", Some(7), 1)
            },
            sample("a", Some(11), 1),
            sample("a", Some(11), 1),
        ])
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { bytes: 5, .. },
                    EngineEvent::TaskProgress { .. },
                    EngineEvent::TaskTransferred { bytes: 3, .. },
                    EngineEvent::TaskProgress {
                        downloaded_bytes: 1,
                        ..
                    },
                    EngineEvent::TaskTransferMeasurementEnded { .. },
                    EngineEvent::TaskTransferred { bytes: 11, .. },
                ]
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn retiring_one_task_releases_only_its_high_water() {
        for status in [2, 3, 4] {
            let events = report([
                sample("a", Some(5), 0),
                sample("b", Some(10), 0),
                ProgressUpdate {
                    status,
                    ..sample("a", Some(5), 0)
                },
                sample("b", Some(3), 0),
                sample("a", Some(2), 0),
                sample("a", Some(5), 0),
            ])
            .await;
            let bytes: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    EngineEvent::TaskTransferred { task_id, bytes } => {
                        Some((task_id.as_str(), *bytes))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(bytes, [("a", 5), ("b", 10), ("a", 2), ("a", 3)]);
        }
    }

    #[tokio::test]
    async fn eof_settles_only_throttled_received_bytes_without_replaying_progress() {
        let events = report([
            sample("a", Some(2), 0),
            sample("a", Some(5), 0),
            sample("a", Some(5), 8000),
            sample("disk", None, 0),
            sample("disk", None, 9000),
        ])
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { task_id: first, bytes: 2 },
                    EngineEvent::TaskProgress { task_id: a, .. },
                    EngineEvent::TaskProgress { task_id: disk, .. },
                    EngineEvent::TaskTransferred { task_id: tail, bytes: 3 },
                ] if first == "a" && a == "a" && disk == "disk" && tail == "a"
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn deletion_settles_only_retiring_tasks_before_host_forgets_them() {
        let events = report([
            sample("a", Some(2), 0),
            sample("b", Some(7), 0),
            sample("a", Some(5), 0),
            sample("b", Some(11), 0),
            ProgressUpdate {
                deleted_tasks: vec!["a".into()],
                ..Default::default()
            },
        ])
        .await;
        assert!(
            matches!(
                events.as_slice(),
                [
                    EngineEvent::TaskTransferred { task_id: first, bytes: 2 },
                    EngineEvent::TaskProgress { .. },
                    EngineEvent::TaskTransferred { task_id: second, bytes: 7 },
                    EngineEvent::TaskProgress { .. },
                    EngineEvent::TaskTransferred { task_id: deleted, bytes: 3 },
                    EngineEvent::TasksDeleted(ids),
                    EngineEvent::TaskTransferred { task_id: live, bytes: 4 },
                ] if first == "a" && second == "b" && deleted == "a" && ids == &["a"] && live == "b"
            ),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn flushed_transfer_boundaries_leave_no_eof_balance() {
        for status in [1, 2, 3, 4] {
            let events = report([
                sample("a", Some(2), 0),
                sample("a", Some(5), 0),
                ProgressUpdate {
                    status,
                    download_baseline: (status == 1).then_some(9000),
                    ..sample("a", Some(5), 9000)
                },
            ])
            .await;
            let mut frames = events
                .iter()
                .filter(|event| !matches!(event, EngineEvent::TaskTransferBaseline { .. }));
            assert!(matches!(
                frames.next(),
                Some(EngineEvent::TaskTransferred { bytes: 2, .. })
            ));
            assert!(matches!(
                frames.next(),
                Some(EngineEvent::TaskProgress { status: 1, .. })
            ));
            assert!(matches!(
                frames.next(),
                Some(EngineEvent::TaskTransferred { bytes: 3, .. })
            ));
            assert!(
                matches!(frames.next(), Some(EngineEvent::TaskProgress { status: sent, .. }) if *sent == status)
            );
            assert!(frames.next().is_none(), "{events:?}");
        }
    }
}
