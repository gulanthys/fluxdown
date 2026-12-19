# G · 组合根、探测、状态写入与退出

| ID | 基线行 | 处置 | 入口与原因 | 目标权限与迁移步骤 | 前置 | 验收条件 | 现有测试 | 状态 |
|---|---|---|---|---|---|---|---|---|
| G01 | 1 | 收窄 | `../download_manager.rs::DownloadManager` 私有领域持有与对外 `pub rss` 共用同一行；外部可取走接收端或绕开任务入口 | 保留私有所有者及固有实现。先把订阅管理、事件领取、下一次唤醒分成不同能力；由 `Engine` 给宿主相应窄操作，不返回整个 `RssManager`；同批切换 `lib.rs`、daemon 与 `rss_pipeline` 调用后将字段限在引擎内部。先核对公开 Rust API 使用方和可见性变更，不改宿主 RPC | D21,G03 | 宿主不能取得解析结果提交权；插件后备源仍先于加载安装。补编译反例：库外不能直取字段；补测第二次领事件失败、刷新失败不丢队列 | rss_actor_releases_a_site_and_wakes_its_backlog_after_cooldown,rss_restart_smooths_same_site_backlog_and_keeps_other_sites_parallel | 已验收 |
| G02 | 2 | 迁移 | `../download_manager.rs::forget_deleted_task` 一处同时撤销解析、票据、计划、路径、重放、诊断和协议资源 | `coordinator/deletion` 只接收已提交 ID；分给各域一次性撤销操作，先撤输入和重试、再清排程与文件声明、浏览器和诊断，最后通知协议层。与 E 的 `forget` 接口一次切换，不把清理权交给磁盘 worker | A01,C16,D13,E01,G06 | 批量部分成功只清成功者，写库失败保留登记。补测协议清理回调看不到旧票/重放且不能影响其他任务；用户删除和过期删除各一次 | download_failure_diagnostics_flush_unreported_failures_and_forget_deleted_tasks,batch_delete_db_failure_preserves_the_shared_output_and_its_records | 已验收 |
| G03 | 3,6-7 | 保留 | `../lib.rs::Engine::{initialize}` 与 `../download_manager.rs::DownloadManager::new` 创建唯一管理器、共享 DB 和事件出口 | 保留配置校验、UA 回退、构造依赖与池句柄复用；不加运行期准入、重试或协议分流。检查初始化失败能释放写租约，禁止再造宿主级生命周期状态 | - | 第二写者受拒，释放后可重开。补测无效 UA 回退及初始化中途出错后能重开，已有记录不被重置 | exclusive_open_rejects_second_writer_until_guard_drops | 已验收 |
| G04 | 4-5 | 保留 | `../download_manager.rs::{take_done_rx,take_retry_rx}` 只移交单消费者，无结算权 | 保留 `Option` 一次取走语义；运行时只消费通知，是否接受由代次或票据所有者决定。接收端缺失时不得启动依赖该端的长驻循环 | G03 | 补测两种 receiver 二次领取均为 None；旧票不能消耗后继，关停不会死等满通道 | shutdown_unblocks_a_stopping_writer_on_a_full_done_channel,an_old_timer_cannot_consume_the_next_retry_during_a_bt_outage | 已验收 |
| G05 | 8-11 | 迁移 | `../net_probe.rs::{measure_routes_future,measure_source,plan_route}` 借整个 actor 做参数校验、源加载、UA 和路由决策 | 保留原公开入口作转发。`net_probe` 用只读来源投影及 F 的出口规划能力生成有界测量计划；不向执行 future 传 actor 或任务写权；最后取得单飞守卫，取消和失败释放 | F10,G03 | 补测 URL 与任务互斥、空路线默认值、4 条通过/5 条拒绝、并发 Busy、取消后可再测；不跨源泄露任务头，不改变真实下载的出口 | task_route_probe_keeps_issued_headers_only_on_the_issuing_origin,routes_parse_keywords_and_credential_free_proxies,budget_hit_stops_all_readers | 已验收 |
| G06 | 12,14 | 保留 | `../task_effects.rs::{BatchTransition::persist,Transition::persist}` 是批量及单项状态落库点，不是准入决策者 | 保留类型化请求与错误上抛，执行层不得自行发布或补位。审定批量提交和失败回滚的边界；专用复位、归档和 DASH 见 H07，不把这些写入当成普通迁移 | - | 批量失败不消耗票据、不发布成功；重排清旧完成时间和摘要，重复完成保留首次时间。补测跨 DB 分块边界的失败原子性 | update_tasks_status_batch_updates_all_listed_tasks,update_task_status_maintains_completed_at,rejected_batch_pending_preserves_the_last_retry_and_its_budget | 已验收 |
| G07 | 13 | 保留 | `../task_effects.rs::Transition::commit_stop` 是带观察值的条件写入，不等价于普通 `persist` | 仅停写阶段提供观察到的错误；保留未匹配、成功、DB 报错三种结果，未匹配时由回执流程重读，不能强写暂停 | G06 | 补测读取旧失败后换成新失败或完成，再提交停写返回未命中且不误发暂停；同一失败可以按原策略收尾 | pause_and_cancel_do_not_clobber_completed_task,late_preparing_write_keeps_the_last_stop_or_resume_intent | 已验收 |
| G08 | 15 | 收窄 | `../task_effects.rs::clear_error` 在换源后用旧 `TaskInfo.status` 回写整态，所需权限只是清消息 | 由换源事务按已观察记录清理旧错误，或用只清错误的条件更新；不得将旧状态、轨道归因或完成信息覆盖到新一轮。删除原整态调用；清错失败应可诊断，区分换源已提交和未提交 | G06,H07 | 补测读后并发完成/新失败、清错写失败、换源回滚；不抹新错误，不误重置已完成记录及摘要 | change_task_url_updates_url_and_clears_error_message,file_hash_survives_completion_and_clears_on_restart | 已验收 |
| G09 | 838-839 | 迁移 | `shutdown.rs::shutdown` 在门面排序关接收端、未决插件诊断、协议刷写和停机 | 在 `lifecycle/shutdown` 明确异步关闭前序，先阻止新回流，再仅报告尚未告警且仍对应当前失败的诊断，刷写后进入统一停机；诊断/刷写失败须可见且不跳过释放 | B20,C18,G04,G10 | 满队列下关停能结束；补测插件开/关、已告警与尚未报告、刷写失败、关停期间旧回执，不生成新重试 | shutdown_unblocks_a_stopping_writer_on_a_full_done_channel,download_failure_diagnostics_flush_unreported_failures_and_forget_deleted_tasks | 已验收 |
| G10 | 840,843 | 收窄 | `shutdown.rs::{stopping,Stopping}` 同时借可变资源、队列和运行表，还有共享散列控制 | 在各所有者暴露仅取消、清等待、排出句柄、会话退出的阶段能力；由 `lifecycle/shutdown` 先取消全部再按同一 deadline 等待。禁止启动、恢复、重排、改写业务终态 | G03,H09 | 补测多个迟退写者只用一个总期限，全部先收到取消、超时仅中止未退出者，最后关闭会话，等待期间无补位 | shutdown_unblocks_a_stopping_writer_on_a_full_done_channel | 已验收 |
| G11 | 841-842 | 保留 | `shutdown.rs::Drop::drop` 是 Rust 同步析构入口，不是业务端口 | 保留对 `detach` 的单向调用，只给同步撤销能力；不得阻塞、读库、创建异步关闭任务或隐式调用完整 `shutdown` | G10 | 补测无 runtime 释放、显式退出后析构、仍有等待者时直接析构，不发新任务也不重复提交。已有异步退出测试仅覆盖相邻路径 | shutdown_unblocks_a_stopping_writer_on_a_full_done_channel | 已验收 |

G01 的 `pub(super)` 与 `pub` 在现有清单都归入 `expose`，不能仅以行数判定；须有库外编译拒绝证据。G08 属于权限风险，不表示已经复现线上丢失错误。G02、G08 与删除/换源分别只有一位切换负责人，不单独先删除入口。

## 验收证据

[命令与结果](README.md#验收记录)按目标共享；原入口列用于追溯，当前权限归属见下表。

| ID | 落地位置 | 补充验证 |
|---|---|---|
| `G01` | `host.rs::Engine::{take_rss_events,next_rss_dispatch,reload_rss_sources}、rss_tasks.rs` | `startup_failure_releases_lease_and_mailboxes_are_single_use` |
| `G02` | `coordinator/release.rs::committed、../download_manager.rs::forget_deleted_task` | `committed_deletion_only_releases_its_own_replay_and_retry`、`rejected_batch_and_expiry_keep_original_retry_state` |
| `G03` | `../lib.rs::Engine::initialize、../download_manager.rs::DownloadManager::new` | `startup_failure_releases_lease_and_mailboxes_are_single_use` |
| `G04` | `../download_manager.rs::{take_done_rx,take_retry_rx}、host.rs::accept_worker_event` | `startup_failure_releases_lease_and_mailboxes_are_single_use` |
| `G05` | `../net_probe.rs::{select_source,prepare,route_plan,Measurement::execute}、routing.rs::probe_egress` | `invalid_sources_are_rejected_before_any_network_io`、`ranged_source_uses_parallel_connections_and_stops_at_byte_budget`、`site_user_agent_rules_are_reloaded_on_resume` |
| `G06` | `../task_effects.rs::{BatchTransition,Transition}::persist` | `lifecycle_sqlite_transactions`、`lifecycle_postgres_transactions`、`a_late_failed_chunk_retains_all_old_tickets_and_no_staged_nodes`、`ignored_pause_rolls_back_all_members_before_handoff` |
| `G07` | `../task_effects.rs::Transition::commit_stop、lifecycle/retirement.rs` | `lifecycle_sqlite_transactions`、`lifecycle_postgres_transactions`、`denied_stop_and_final_correction_do_not_emit_uncommitted_frames` |
| `G08` | `../db.rs::replace_task_sources、coordinator/editing.rs::replace_source` | `source_and_failure_change_commit_together`、`lifecycle_sqlite_transactions`、`lifecycle_postgres_transactions` |
| `G09` | `lifecycle/shutdown.rs::{finish,diagnose}、retry/delivery.rs::diagnostic` | `closed_callback_channel_leaves_no_retry_and_shutdown_reports_the_unsettled_failure` |
| `G10` | `lifecycle/shutdown.rs::{finish,stop}、shutdown.rs::join` | `all_writers_receive_shutdown_before_the_first_join` |
| `G11` | `lifecycle/shutdown.rs::detach、shutdown.rs::drop` | `dropping_without_a_runtime_cancels_all_workers` |
