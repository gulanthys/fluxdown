# A26 · 需求、入口、实际效果与证据的双向追踪

**设计基线，不是验收结果。** 要找「某条要求会改到谁」，先从下表找 I，再查 [A20](entries.md) 的 F、执行入口和 W，按 [A21](effects.md) 的 W 取主责 M，最后到 [A17–A19](migration.md) 取旧权去向、前置与证据。反向从实际操作找 W，取 A20 所有引用该 W 的 I，再取下表全部对应行。每一行还须按 [A27](combinations.md) 展开与其他流程和自身重复进入的交集，并继承 [A01–A06](contracts.md) 的责任和身份规则、[A07、A13–A14](recovery.md) 的资源和故障边界、[X 矩阵](acceptance.md) 的环境要求。表间按 ID 连接，不复制第二份权限定义。

## 1. 需求到落点

[项目原则](../architecture.md) 01–05 由 A01–A04、A16、A20–A21 限定事实、决策与权限；06–10 由 A05–A06、A08–A13、A22–A24 限定执行、提交和失败；11–12 由 A07、A18–A19、A26 限定上界与证据；13–17 由 A08–A09、A14 和能力矩阵约束降级；18–20 由 A13–A15、A24–A26 与真实宿主、混合版本和平台验收约束。原则共同适用，例如跨卷移动不能只验 14 而不验 08。

下表第三列**仅指生命周期旧号**，从 [A–H 分表](../lifecycle/README.md) 和 [876 行原始符号](../lifecycle/symbols.tsv) 按 item 连接。范围含两端，空位 `—` 表示没有同义旧条目，不能借相邻条目继承验收。旧条目可有多个消费者，不代表同一效果有两个决定者。最后一列为最低故障组合；每行另须跑该 F 和 M 自身的正例、拒绝例、取消与退出，不能以相邻 X 代替。

| I | 路径与新增契约 | 生命周期 | 最低 X |
|---|---|---|---|
| I01 | 单建、批建与重放 A24；固定执行端目录和根绑定 | D04–D08 | X23 X30 X37 X42 X43 |
| I02 | 浏览器代管 A09 | D01–D02 | X02 X12 X35 |
| I03 | HTML 副本 A21 | D03 | X33 |
| I04 | 已完成种子导入 A22 | — | X18 X29 |
| I05 | RSS 轮询和关联 A05 | D21–D23 | X23 X34 |
| I06 | 组、预览与裂变 A05/A23 | D09–D20 | X19 X23 |
| I07 | 停止、继续与批量 A05 | A07–A09 A14–A17 C09–C13 C22 G06–G07 H03 | X09 X10 X19 |
| I08 | 编辑和设置 A09/A23 | E04–E07 E17–E21 F22–F24 G08 | X02 X20 X21 X24 X27 |
| I09 | 重下、续签 A22/A23 | E07 F14–F15 H07 | X16 X21 |
| I10 | 删除、清盘、条件清历史与无任务残留控制 A09/A15/A20 | E01–E03 E08–E16 G02 H04 | X04 X05 X09 X28 X29 X38 X41 |
| I11 | BT 布局 A09/A23 | B05–B06 B15–B19 H05 | X02 X19 X28 |
| I12 | P2P 控制 A11/A23 | B01–B04 B20–B24 | X13 X22 |
| I13 | 制作、导出、本地做种 A22 | B22 | X17 X28 X29 |
| I14 | 验证、哈希 A09/A21 | E23–E25 | X28 X29 X31 |
| I15 | 队列和优先 A05 | A01–A06 A10–A13 A18–A22 | X07 X26 X27 |
| I16 | 网络与限速 A10/A23/A25 | E22 F16–F25 | X20 X26 |
| I17 | 诊断、测速 A21 | F09–F10 G05 | X30 X32 |
| I18 | 共享会话管理 A11/A23 | B01–B04 B12–B14 | X22 X34 |
| I19 | 插件、工具及忽略解析器的复合接管 A09/A10 | C03 C15 C18–C19 D13–D17 | X10 X30 X34 X39 |
| I20 | 选择等待与订阅 A23/A25 | C05–C08 | X14 X19 X25 |
| I21 | 查询和历史 A12/A15 | C01 C20 | X09 X13 X35 |
| I22 | Webhook A15 | C02–C04 | X34 |
| I23 | 迁移、出口、外部上报 A10/A15 | F16–F18 | X20 X34 |
| I24 | 捕获 A15/A22 | D04–D08 | X18 X23 X30 |
| I25 | 远程、离线和直连 A15/A23 | E07 H07 | X16 X21 X34 |
| I26 | 主机协议与取消 A15/A25 | H01–H02 H08 | X12 X25 X32 |
| I27 | 文件与系统动作 A21 | — | X25 X29 |
| I28 | 助手、同步与宿主效果 A24/A25 | F19 | X23 X26 X34 |
| I29 | 临存和文件流 A21/A22 | — | X18 X29 X30 |
| I30 | 主体、撤权与偏好 A15/A25 | — | X25 X34 |
| I31 | 调度、回执、退役与请求身份提案 A05/A06/A10 | A01–A09 B07–B11 C07–C08 C14 C20–C24 F01–F08 H02 H09 | X09 X12 X14 X19 X39 X40 X43 |
| I32 | 异步解析、插件与票据 A10 | C15–C19 C21 D13–D20 F05 F08 G04 | X10 X20 X34 |
| I33 | 定时、扫描与做种 A13/A21 | A18 A22 B20–B24 D21–D23 E15–E16 E21 H04 | X07 X13 X27 |
| I34 | 移动等待、归档与作业 A09 | B16–B19 E17–E20 E23–E25 F09–F10 H05 | X02 X16 X28 X31 |
| I35 | 纯定位、便携迁移、打开、恢复和关闭 A13/A24 | B15 F11–F13 G01 G03–G04 G09–G11 H01 H08 | X01 X03 X05 X06 X07 X08 X12 X24 X36 X37 X39 X40 X41 X42 X43 |
| I36 | 六协议及数据请求自适应 A10/A11/A23 | B01–B19 F01–F10 H07 | X11 X14 X15 X19 X20 X21 X22 X28 X31 X40 X43 |
| I37 | 录制公共层 A07–A12 | — | X01 X03 X04 X05 X09 X10 X11 X12 X43 |
| I38 | 计量、投影、通知 A12/A15 | B20–B24 C01–C04 C20–C24 | X09 X11 X12 X13 X25 X34 X38 |
| I39 | CLI、原生、宿主与目录解释 A13/A25 | H01–H02 H06 H08 | X07 X12 X16 X25 X36 X37 X42 X43 |

### 跨流程追加边

上表每个 I 的最低 X **还要并入下表含该 I 的全部行**。每行用 [A21](effects.md) 的 W → M 对照[故障表](acceptance.md)的联合交付者，按 [A27](combinations.md) 展开实际交错，再按 [A28–A31](decisions.md) 分别核对触发分支、操作资格、未决退出、各方确认；W02 和 W03 仍分别适用于所有受托写和文件动作。位置是反查起点，不表示该处已有目标实现。

| X | 入口 I | 生产路径 → 交接点 | 主查 W |
|---|---|---|---|
| X44 | I08 I09 I31 I35 I36 | `file_edit` → `replace_task_sources` → `Recovery::select` → `http_resume::confirms_range`；来源变更不抹验证基准 | W07 W13 W16 W17 W18 W21 |
| X45 | I10 I35 I38 | `removal` → `coordinator/deletion` → 删账；逐件计划与未决状态可查，保留与补删互斥 | W02 W03 W04 W11 W18 W26 W27 |
| X46 | I02 I26 I35 I38 | 扩展 `browser-handoff.ts` → NMH → `dm/browser`；找回原登记、归档决定或失联收尾 | W07 W13 W14 W18 W19 W20 W26 W27 |
| X47 | I01 I06 I09 I25 I38 | `agent/offline` → `coordinator/groups` → `renew::Queue`；逐成员创建结果、绑定修订与补查义务一起交接 | W07 W13 W16 W17 W20 W26 W27 W35 |
| X48 | I10 I25 I38 | `remote.rs::stale_bindings` → `discard_local_task_epoch` → `daemon_task_call`；按原因复核同一目标，不传裸删除 | W11 W13 W26 W27 W35 |
| X49 | I07 I15 I31 I35 | `boost/effects` → `db/startup` → `coordinator/priority`；原中断集、优先目标、让位顺序不因换领消失 | W02 W12 W13 W18 |
| X50 | I06 I07 I15 I31 I32 I33 I35 | `batch/executor` 与 `publication/hooks` → `retry`；撤自动资格包括未出票的在途观察 | W02 W12 W13 W17 W18 |
| X51 | I01 I06 I08 I09 I24 I36 | `creation/source` → `protocol_kind_for_source` → `transfer/media`；整对判定先于提示、预探和回退 | W04 W06 W08 W16 W20 W21 W22 W26 |
| X52 | I24 I26 I30 I35 I39 | `agent/{logging,runtime,state}`、`nmh/main`、CLI 与 daemon 启动 → 首次私有写；共同登记不授迁库权 | W01 W03 W04 W19 W26 W34 |
| X53 | I05 I10 I33 I35 I38 | `db/rss_link`、任务单删/批删和 BT 占位回收 → `prune_rss_items` → 再轮询；只清原链，抑制不随展示行消失 | W02 W11 W18 W20 W27 W34 |
| X54 | I01 I05 I06 I24 I25 I36 | `coordinator/creation` → `creation/transaction`；按原序核对库内和同批相容项，不以主 URL 吞轨 | W02 W04 W20 W22 W26 |
| X55 | I07 I09 I15 I25 I31 I32 I35 | `offline/renew` → `RenewOfflineTask` → `reset_offline_delivery`；安装、出票与停止共判一次后继 | W02 W07 W12 W13 W17 W18 W26 |
| X56 | I09 I10 I25 I26 I30 I35 | `remote.rs::owned_target`、`agent/offline` → daemon 入队、停写、删账或安装；分阶段复核关联，不从旧确认继承控制 | W03 W07 W11 W13 W17 W19 W26 W27 |
| X57 | I01 I05 I06 I32 I33 | `rss/model`、`rss_tasks::prepare` → `creation/transaction` 与 `db/rss_link`；先定资源角色和解析条目，再判取种或引用 | W02 W16 W20 W25 W34 |
| X58 | I01 I05 I10 I33 I35 I38 | `RssItemAction` 与 `rss::TorrentTickets` → `coordinator/rss` → 取种回流、退避或建档；查条目决定、认领及已发事实 | W02 W11 W16 W18 W19 W20 W25 W26 W27 W34 |
| X59 | I02 I07 I08 I16 I31 I33 I34 I35 | `dm/browser::register` → `task_properties`、`settings/reconnect` → `complete_browser_download`；原登记封住编辑和重连直到交付 | W04 W07 W12 W13 W17 W18 W20 W26 W36 |
| X60 | I02 I06 I10 I26 I35 I38 | `browser-handoff.ts` ↔ NMH ↔ daemon `BrowserDownloadProgress`、`BrowserDownloadFail` 与 `dm/removal`；核对消息方向、退管和归档争用 | W02 W03 W04 W07 W11 W13 W14 W18 W19 W20 W26 W27 |
| X61 | I10 I25 I26 I30 I35 I38 | `agent/remote.rs`、`remote/batch.rs` → daemon 实际处置、解绑保存、状态上报和云命令；回显只核原步 | W02 W11 W13 W18 W19 W26 W27 W35 |
| X62 | I01 I05 I06 I07 I09 I10 I25 I30 I35 I38 | `reset_missing_task_for_restart` → 关联恢复、上报与离线 `renew`；复位事务封住旧首建、引用和控制 | W02 W07 W11 W13 W17 W18 W20 W26 W27 W35 |
| X63 | I09 I10 I33 I34 I35 I37 | `dm/recovery/restart`、`scan` → 交付集合查证、幸存件交接与另名；核复位后再删任务时的保护 | W02 W03 W04 W06 W08 W09 W10 W11 W18 W25 W35 |
| X64 | I09 I10 I33 I35 I38 | `dm/file_clear`、`recover_pending_file_clears` → 原计划查证、补清或放弃；任务留存，按成员交还 | W02 W03 W04 W06 W08 W10 W11 W18 W26 W27 |
| X65 | I10 I16 I33 I35 I38 | `scan::publish_missing` → `actor::run_actor` → `remove_missing_records`；标记与待办同行，消费按策略及成员重判 | W02 W03 W04 W11 W18 W19 W20 W25 W27 W34 |
| X66 | I01 I02 I03 I05 I06 I24 I25 I36 | `capture`、`CreateTask` → `active_task_urls`、`coordinator/creation` → `http_request`；区分同址、同事务和可引用输入 | W02 W04 W16 W20 W21 W26 W34 |
| X67 | I01 I05 I06 I07 I10 I25 I31 I32 I35 I38 | `manifest::materialize` → `db.rs::fission_into_group` → `resolution::publish`；交接母项、兄弟、回链、绑定及各自准入 | W02 W04 W12 W13 W16 W18 W20 W25 W26 W27 |
| X68 | I01 I08 I09 I20 I21 I27 I28 I38 I39 | `assistant/tools/tasks::apply_new_task_props` → 编辑，`Delivery` → 通知及点击；分别验首建位置、字段修订和原交付 | W02 W07 W12 W18 W20 W26 W27 W29 W32 |
| X69 | I06 I07 I08 I09 I10 I15 I21 I25 I28 I39 | `jsonrpc::{find_task_by_gid,system_multicall}`、`api_host` → 服务与控制序位；核完整目标、原意图及各子结果 | W02 W07 W11 W12 W13 W18 W26 W27 |
| X70 | I01 I02 I03 I04 I05 I06 I09 I13 I15 I16 I28 I32 I33 I35 | `delete_queue`、`repair_default_queue`、`resolve_queue_id`、`rss_tasks::prepare`、`sync/collections` → 归属、默认、引用与在途认领 | W02 W04 W12 W16 W17 W18 W20 W25 W26 W27 W33 W34 W36 |
| X71 | I07 I15 I28 I31 I33 I35 I39 | GPUI/Web/iOS 建队与补计划 → `take_due_edges`、`set_running`、启动领取；核边沿决定、手动边界及待交成员 | W02 W12 W13 W17 W18 W26 W27 W36 |
| X72 | I22 I26 I35 I38 I39 | `push_log`、`clear_deliveries` → 库内裁剪、`publish_webhook_history`、`WebhooksCleared`、查询与客户端合并 | W02 W18 W26 W27 W32 |
| X73 | I15 I21 I28 I31 I33 I38 I39 | `pendingIn`、`QueueOrdering.pending`、`manage_queues` → `reorder_queue_tasks` → `queue_startable_task_ids`；比较真实启动、下次序与实时名次 | W02 W12 W18 W26 W27 |
| X74 | I15 I16 I22 I28 I38 | `sync/collections/webhooks`、`reload_endpoints` → `emit`、`deliver_impl`、`test_endpoint`；核匹配、等待、实际尝试和退出 | W12 W16 W25 W26 W27 W32 W34 |
| X75 | I07 I12 I15 I16 I31 I33 I35 I36 I38 | `move_task_to_queue`、`Remap` → `launch`、`refresh_limits`、`sync_queue_occupancy` → 通知；比较两队占用、原代许可及新准入 | W02 W12 W13 W17 W18 W23 W27 W32 W33 W36 |
| X76 | I01 I06 I10 I24 I25 I35 I38 | `capture::create_group` → `coordinator/groups::create` → `CreateGroupResponse` → 捕获结果、`gc_empty_groups` | W02 W11 W20 W26 W27 W34 |
| X77 | I05 I06 I07 I08 I15 I31 I33 I35 | `rss_tasks::prepare`、`batch`、`queue_startable_task_ids` → 计划与启动领取 → `admission` | W02 W07 W12 W13 W17 W18 W20 W36 |
| X78 | I01 I05 I24 I26 I28 I33 I35 I38 | `PowerService::run` → `execute`、`execute_system` 或 `request_quit`，反查 daemon 实际准入 | W12 W19 W20 W26 W27 W32 |
| X79 | I24 I26 I28 I34 I35 I38 | `engine_idle` → `install_task` → `install::apply` → `schedule`、`request_restart`、`run_pending` | W19 W25 W26 W27 W32 W34 |
| X80 | I26 I28 I35 I38 | `LocalWorkChanged` → `DaemonRuntimeStatsDto` → `PowerObservation`、`engine_idle`、`snapshot_is_idle` | W19 W27 W32 W34 |
| X81 | I24 I26 I27 I28 I35 I38 | `should_idle_exit`、`ShowWindowGuard`、`submit_opened_urls` → `Lifecycle::request_quit` | W19 W26 W27 W32 W34 |
| X82 | I26 I28 I35 | `bundle_watch::watch` → `current_exe_path`、`executable_present` → `request_quit` → `run_quit` | W18 W19 W34 |

**录制单独编号**。用 [K](../recording/K.md)、[C](../recording/C.md)、[S](../recording/S.md)、[V](../recording/V.md) 连接[录制 R01–R20](../recording/README.md)；保留各条自身前置、正反例和原始故障，不把生命周期 C 当录制 C。以下是 I37 向其他入口的交接，不是增加一套生产适配。

| 录制条目 | 联动入口 | 复核证据 |
|---|---|---|
| K01–K05 K12 C01–C03 | I01 I06 I20 I31 I36 I37 | V01 V02 V05 V09 |
| K06–K09 K11 C04–C11 | I07 I08 I10 I15 I16 I31 I32 I37 | V02 V03 V05 V07 |
| K10 C13 | I21 I37 I38 | V05 V08 |
| S01–S07 S11–S13 C12 | I08 I10 I34 I35 I37 | V04 V06 V08 |
| S08–S10 | I19 I32 I34 I37 | V04 V05 V06 |
| K01–K12 C01–C13 S01–S13 | I35 I36 I37 I38 I39 | V10 汇总并保留 V01–V09 各项证据 |

后续录制 F01–F12、H01–H12、D01–D12 分别由 [HTTP-FLV](../recording/F.md) 和 [HLS、DASH](../recording/M.md) 关联 I36/I37；[U01–U13](../recording/U.md) 关联 I20/I21/I24/I26/I38/I39。只在对应 G 阶段启用；不能用「未接入」豁免旧 HLS、现有输入判定或旧日志恢复。

### 十二项设计缺口的归位

| 原缺口 | 主契约 | 入口与故障 |
|---|---|---|
| 重下跨进程删旧与重建 | A22 | I09，X16 |
| 制种、导出、直接做种及免检 | A22 | I13，X17 |
| 旧批键与新强请求的兼容 | A24 | I01，X23 |
| 首次 prepare 真正未提交的负证 | A24 | I35，X24 |
| BT 选片、目录与停止交接 | A23 | I11 I20，X19 |
| 全局换路与单项显式代理分流 | A23 | I08 I16，X20 |
| 离线失败轨与补取范围分离 | A23 | I25，X21 |
| 已下载种子另建与附件输入分流 | A22 | I04 I24 I29，X18 X30 |
| 移动并行会话与通知短答复 | A25 | I20 I26 I39，X25 |
| eD2K 共享服务与 LowID 原服务器 | A23 | I12 I18 I36，X22 |
| 临时限速的授权、聚合与断连撤销 | A25 | I16 I28，X26 |
| 原清单、入口和实际效果缺逐项关联 | A20 A21 A26 | I01–I39、W01–W36，X35 |

反查补出的单项到期、BT 附件、文件读出、临存、元数据写、测速取消、HTML 副本和外部效果，分别归回 X27–X34，不另开独立重构方案。每项仍需按原 M 实施并提供证据；本表不改其状态。

### 根与控制补充的实际交接边

以下记录**本次已核读的源码边及其目标合同**，不是所有生产调用已封闭的证明。引擎路径相对 `native/engine/src/`。原先八项缺口各有一条或多条边，仍按原 A/M 施工；X 是待运行场景，不能因下表填满计成验收。

| 源码发起/交接 → 实际动作 | 目标授权、输入及结果 | 原边去向 / I、W、M、X |
|---|---|---|
| daemon `runtime.rs`、CLI `main.rs` 的目录解析 → `data_dir.rs` 便携主库/WAL 改名 | [根协议](roots.md) 纯定位不写；引擎宿主在首次写前登记实际私有范围（含显式 SQLite URL），隔离两端并耐久裁定布局，交唯一权威库或未决 | 日志定位和远端 CLI 无迁库权；旧逐件裸搬库退出。I35 I39；W01 W03；M01 M02 M18 M19；X36 |
| CLI `local.rs` → `creation/transaction.rs` 持久保存 `save_dir` → `launch/resume.rs`、`prelude.rs` 再读 | 创建前固定可信 cwd/执行主机锚点、目录绑定和路由修订，事务同行保存；未来只重验，不按当时 cwd 重解释 | 缺锚旧值隔离并提供维护重绑定，不扫新目录认缺失。I01 I08 I35 I39；W04 W07 W20；M04 M07 M18 M20 M26；X37 |
| API `jsonrpc.rs::{remove_download_result,purge_download_result}` → agent `api_host.rs::delete_task` → `dm/removal.rs` 停写及清理 | [条件清理](cleanup-control.md) 传冻结停止结果及修订，W11 在共同序位条件删历史，完整保留保护事实 | 清结果不转普通 delete，也不直调有级联的 DB 删除。断帧按移除原因裁定 Stop。I10 I26 I38；W11 W26 W27；M03 M11 M13 M26 M27；X38 |
| daemon `service.rs` 忽略插件 → `plugin/manager.rs::clear_task_resolver` → `db.rs::set_task_resolver`，再发 `ResumeTask` | [请求变更](request-mutations.md) 同号核对绑定/来源/失败、保留原票、预留准入，一次条件提交解绑及唯一后继 | 移除宿主先解绑再补继续的两命令边；拒绝不改变原票。I19 I07 I31 I32；W07 W12 W13 W16 W17；M03 M07 M12 M13 M16 M17 M20 M26；X39 |
| `downloader.rs`、`segment_coordinator.rs`、`dash_downloader.rs::send` 的拒绝/质询 → `ActiveRequestIdentity` 自适应/刷新 → `persist_adapted_spec` 基础上下文写回 | 请求域合并逐字段身份；持久保存另经原代/基础修订及字段掩码的受托条件写；保存结果不反转网络事实 | 运行身份不整份落库，旧确认不授新基础写。I31 I32 I36；W07 W13 W16 W17；M03 M07 M13 M16 M17 M21 M22；X40 |
| `coordinator/deletion.rs::commit_records` → `unlink_shared`；重发经 daemon `existing_task_ids` 丢缺行项 | 原事务转交独立责任；按原库/主体/操作/成员查询、复核、新授权、保留或无损交还，接单/执行/记账各有三态 | 已删行不作查询父项，任务删除不代替残留处置。I10 I35；W04 W11 W26 W27；M03 M04 M11 M18 M26 M27；X41 |
| `db.rs::list_task_ids_by_file` 的本库保护查询 → 各发布/删除执行端 | [根协议](roots.md) 先以共同可见归属和活跃占用排除别库，再查本库全部保护者；LibraryId 须绑定实际库及连续历史 | 单库零引用不能推出跨库独占；不支持共同隔离则拒绝相交写。I01 I10 I35 I39；W01 W03 W04 W20；M01–M04 M18 M20 M26；X42 |
| agent `daemon_client.rs::capture_call` 入队/应答截止 → `coordinator/creation.rs` 已接单入队 → `launch/worker` 独立执行 | [A07](recovery.md) 分 CallDeadline、有限 OperationDeadline、RequestBudget、周期及停止时钟；已接单任务重取网络预算 | 不将创建等待转成下载寿命；同次有限清理又不得逐卷重新起表。I01 I24 I26 I31 I36 I37 I39；W12 W13 W16 W17 W19 W20 W24；M12 M16 M17 M19 M20 M24 M26；X43 |

上述目标控制能力在旧端不可传递时按 A24 发送前拒绝，不能凭新增文档声称已存在 RPC。初次根登记、目录/库外日志、基础头保存及无任务残留处置，均需在候选源集重新展开其全部调用者和恢复者；只读核对尚不能证明分母穷尽。

## 2. 怎么从设计目录得到候选证据

1. **固定分母。** 每个候选记录源版本、未提交差异标识、宿主、目标平台和 feature。取方法常量与实际分派的并集，另取 `ActorOperation`、`ApiHost`、非 RPC 路由、引擎直接调用、时钟/回流、开关机、编辑与恢复读者。方法定义和清单并不完全相同，I02、I26 明列当前差异。分组要比**名字集合**，不是只比数量；整族须展开并同上一候选差集复核。不得把同名不同主机、原生直接调用、功能裁剪前后合为一个样本。
2. **独立取效果集合。** 从 SQL 表和列、键值日志、平台文件原语、库/工具代写、发送、调度、计量、广播、系统资源反查到所有生产调用方及功能条件。取 [A21](effects.md) 和 [A16](migration.md) 描述的边，不从已列入口反推「所有写点」。一个读操作如果能启动网络、改变订阅或暴露文件，就单列该效果。没有生产调用的分支要给出不可达条件和对照构建。兼容和恢复不是豁免域。
3. **按实际边登记。** 每条记录至少包含 `(候选, 构建, 入口符号, I, F, 调用点, 实际执行符号, 动作, W, M, 决定者, 提交/归还者, 旧去向, A, X或领域反例, 证据)`。同函数多个动作、同写点多个调用者分别记；不得把 I 行和 W 列机械做笛卡尔积。入口只转交必须能追到下一行，读查询注明范围与无写效果。多步操作标父子号、每步授权失效点、恢复者和上一步未知时的停止条件。按[四表](decisions.md)补分行与实际条件、权行与失效次序、退行与终局、跨行与两端事实；从效果反向追到所有这些分支。缺入口、不再有效的授权、没有安全出口和把两端合报成功分别求差。已有 A–H、录制表、M 表只引用，不改旧验收历史。
4. **求差而非打分。** 必须同时为空：生产入口减已分类入口、真实效果减已认领效果、可达边减已登记边、登记边减可核实边、无唯一决定者的动作、未交回或无法对账的资源、没有切换反例的旧权限、缺适用环境证据的 M。反向可达由实际符号与构建条件决定，不能仅靠同一模块名。前四项缺口阻断涉及的切换；实现和运行证据不全阻断相应验收，不误报为已有故障。公共原语失效沿 A18 后继和反向调用者重新取证。
5. **X35 让门禁自身接受反例。** 对照合法入口能通过，分别加入漏列的私有调用、同数替换方法、重复归属、仅在精简构建生效的旁路、经别名或闭包间接写、无归还的取消、失效符号、遗漏旧号与空测试过滤。预期拒绝必须定位到具体差集或越权点，而非因环境或编译缺依赖失败。当前 `check_lifecycle.py`、原始录制故障脚本和文档结构检查各有范围，**没有一个现有命令能自动证明以上全部集合为空**。

**示例**：从 `bt_partfile::remove_sidecar` 反查 `bt_downloader` 与 `dm/removal/torrent`，分别验证会话清退与任务删除。I36 的 W09 只给成员事实，I10 的 W11 才能签发本次删除范围，实际解链另经 W03；I11 移动、I13 挂载、I14 验证和 I35 恢复均可阻止退休。关联 M02/M04/M09/M11/M18/M23、X04/X19/X28。即使两条调用最终用同一个函数，删任务测试也不能替代会话重建中的旧侧车清理测试。
