# A20 · 下载引擎生产入口目录

本表定义**哪些调用必须进入同一业务决定**。按下载任务、其输入、文件、资源、宿主及外部结果划界，不把账户、支付等整个产品都改造成任务系统。I 是入口族，不是权限。每行列出直接触及的 [W 效果](effects.md)；转交另一个 I 后还要跟踪被调行。F 见[业务链](flows.md)。路径按[索引](README.md)缩写。`—` 表示不经过该枚举或无该接口，绝不表示无副作用。

## 1. 命令分派

核对源：`native/protocol/src/method.rs` 的常量与 `ALL_METHODS`、`daemon/{rpc,service,actor}.rs` 的实际分派、`api/service.rs::ApiHost` 与 `agent/api_host.rs`。方法列省略 `DAEMON_`，`TASK:` 只给本格各词加 `TASK_`；`@` 表示原名，`*` 是**本次已有**的整族，不能使未来增项自动获得授权。最后一列是 `ApiHost` 的对应入口族，不是要求每个 RPC 都经 API，亦不是跨列一一对应。`ActorOperation` 单列便于按变体反查。读模型和服务直办不能从 actor 枚举推导。

| I / F | 方法常量 | ActorOperation | 交接、直接效果 | ApiHost |
|---|---|---|---|---|
| I01 F01 | TASK: PREFLIGHT_CREATE CREATE CREATE_MANY | CreateTask CreateTasks | `service` 预判不占名；`dm/creation` 建档前固定执行宿主的目录锚点及根绑定，不能恢复时按新 cwd 解释，见 [根协议](roots.md)。附件转 I29；先查批键，再按资源、轨对和请求资格判引用（A24 X54、X57、X66）。W04 W20 W35 | create_task create_task_unattended |
| I02 F01 | TASK: BROWSER_START BROWSER_PROGRESS BROWSER_COMPLETE BROWSER_FAIL | BrowserDownloadStart BrowserDownloadProgress BrowserDownloadComplete BrowserDownloadFail | `agent/nmh` → `dm/browser` 代管登记、进度、归档、失败；不再派 HTTP。原登记、编辑限制、删除与外部取消分界见 [X46、X59、X60](projection.md)。W07 W11 W13 W14 W20 W26 | — |
| I03 F01 F06 | TASK: SAVE_HTML | SaveHtmlResponse | `dm/browser::save_html_response` 另建 HTML 副本，不是 I02 完成回报或重试原任务。W16 W20 | — |
| I04 F01 F11 | TASK: CREATE_FROM_TORRENT | — | `service::create_from_torrent` → `torrent_import` → I01 的 CreateTask；原任务和新任务独立。W29 W20 | — |
| I05 F02 | RSS_* | RssCreate RssUpdate RssReorder RssDelete RssRefresh RssItemAction RssListSources RssValidate | `dm/rss_tasks` 与 I33 定时回流，读条目、图片也区分请求和写入；订阅项建任务经 I01 的创建事务而非模拟 RPC。条目处置、取种、页外待办、删账与裁剪共守 [X53、X58](storage.md)，解析项先按 X57 分流。W16 W20 W25 W26 W34 | list_rss_sources create_rss_source update_rss_source delete_rss_source refresh_rss_source list_rss_items rss_item_action validate_rss_feed |
| I06 F03 F07 F10 | GROUP_* PLUGIN_RESOLVE_SOURCE | CreateGroup PauseGroup ResumeGroup DeleteGroup ResolvePreview ResolveSource | `groups`、`resolver`、`manifest` 预览不落任务；组建、组操作转 I01/I07/I10；清单原位改写及裂变按 [X67](flows.md) 核对母项与成员。W16 W20 W25 | resolve_preview create_task_group list_groups group_pause group_continue group_delete |
| I07 F04 F07 | TASK: PAUSE RESUME PAUSE_ALL RESUME_ALL PAUSE_MANY RESUME_MANY | PauseTask ResumeTask PauseAll ResumeAll PauseTasks ResumeTasks | `control`、`admission`、`batch` 依范围逐项移交；不由 UI 猜失败项、停种或让位语义。X50 撤销自动资格也约束 X55 续签。W12 W13 W17 W36 | pause_task continue_task pause_all continue_all |
| I08 F08 | TASK: RENAME CHANGE_URL EDIT_INFO EDIT SET_SEGMENTS SET_PROXY | RenameTask ChangeTaskUrl EditTask SetTaskSegments SetTaskProxy | `file_edit`、`task_properties`、`settings/reconnect`；只读编辑信息不授权修改。单项显式代理与 I16 分流。普通 HTTP 换源保留待验依据（X44）。W07 W12 W16 W17 W36 | rename_task change_task_url |
| I09 F09 | TASK: RESTART_FILE OFFLINE_RENEWAL_TARGET RENEW_OFFLINE | RestartMissingFile RenewOfflineTask | `host::redownload`、`recovery`、`file_edit`；[原位复位与幸存件](compound.md) 转 W18/W11，实际重建转 I10/I01，续签与旧绑定转 I25。W07 W11 W13 W17 W18 W35 | — |
| I10 F10 | TASK: DELETE DELETE_MANY CLEAR_FILE CLEAN_UNFINISHED RESCAN | DeleteTask DeleteTasks ClearTaskFile CleanUnfinishedTasks RescanFiles | 普通删除、退管、Records、清历史结果、清盘查证/补清/放弃、删账前续办及独立残留控制分流，见 [条件清理](cleanup-control.md)。aria2 当前仍转普通 delete，不代表目标已具备条件；X45、X41 须分别提供按操作/成员定位的新能力，不冒称现有任务 RPC 可处理。W04 W11 W15 W25 W26 | delete_task |
| I11 F08 F11 | TASK: BT_FILES SET_FILE_PRIORITIES RENAME_BT_FILE RECHECK MOVE_STORAGE | BtTaskFiles SetTaskFilePriorities RenameBtFile RecheckTask MoveTaskStorage | `bt_tasks`、`bt_storage_ops`；重检与 I14 的只读验证分开。W09 W23 W25 | — |
| I12 F11 | TASK: BT_STATUS SET_PIECE_PICKING SET_BT_LIMITS SET_SUPER_SEEDING ADD_WEB_SEED REANNOUNCE SET_SEED_LIMITS ED2K_STATUS | BtStatus SetTaskPiecePicking SetTaskBtLimits SetTaskSuperSeeding AddTaskWebSeed ReannounceTask SetTaskSeedLimits Ed2kStatus | 单任务会话命令与查询；共享网络变化另经 I18。W15 W16 W23 | — |
| I13 F01 F11 F13 | TASK: TORRENT_SHARE SEED_LOCAL | TorrentShare SeedLocal | `bt_local_seed`、`dm/seeding/local`。读种、制种、导出、建档和挂载分别授权，见 A22。W06 W09 W20 W23 W29 W35 | — |
| I14 F13 | TASK: VERIFY HASH | VerifyTask HashTask | `verification`、`file_hash`、`bt_verify`，自动归档后计算同约束。W09 W25 W29 | verify_task_hash |
| I15 F04 F12 | QUEUE_* | CreateQueue UpdateQueue DeleteQueue StartQueue StopQueue SetQueueSchedule ReorderQueue MoveToQueue Boost | `queue`、`boost`、`scheduler`；列表无写权，时间边沿见 I33。W12 W33 W36 | list_queues |
| I16 F08 F12 | CONFIG_GET CONFIG_PATCH CONFIG_ARIA2_OPTIONS CONFIG_PROXY_ROUTE CONFIG_CONN_POLICY CONFIG_CLEAR_CONN_POLICY CONFIG_SYSTEM_PROXY SITE_AUTH_* THROTTLE_SET | PatchConfig SetThrottleOverride ClearConnPolicy SiteAuthDelete SiteAuthSave SiteAuthClear | `settings`、`routing`；配置、站点凭据和连接级覆盖各有生命周期。W12 W16 W17 W33 W34 | get_config web_language apply_config list_site_auth get_site_auth save_site_auth delete_site_auth |
| I17 F13 | CONFIG_PROXY_TEST NET_* LINK_PROBE DIAGNOSTICS_* | TestProxy MeasureRoutes LinkProbe | `net_probe`、daemon 诊断；接口枚举、报告、修复组件和导出日志按不同权限处理。W25 W30 W31 W34 | link_probe |
| I18 F11 F13 | BT_* ED2K_* | BtPortStatus RefreshTrackerSubscription RefreshEd2kServerSubscription RefreshEd2kNodes Ed2kIdCheck Ed2kKadBootstrap | 会话引导、订阅、Guard 和观察，不借管理员配置改任务。W16 W23 W34 | bt_guard_state bt_guard_entries_list bt_guard_entries_add bt_guard_entry_remove bt_guard_events_list |
| I19 F03 F04 F06 F13 | PLUGIN_*（除 RESOLVE_SOURCE） COMPONENT_* | ResumeTask（忽略重试当前转 I07；其余服务直办） | `ignoreRetry` 当前先清 resolver 再转恢复；目标为同一失败/来源修订下的唯一复合接管，见 [请求变更](request-mutations.md)。其余插件管理、视图、授权和组件止于自身域；回调转 I32。W07 W08 W12 W13 W16 W17 W25 W34 W35 | list_plugins set_plugin_enabled uninstall_plugin update_plugin_settings plugin_auth install_plugin_zip install_plugin_dev ignore_plugin_retry market_list market_install plugin_missing_components |
| I20 F05 | SELECTION_* | — | 订阅、退订、回答和宿主自动策略 → `HostSelection`；BT 等待见 A23，不按订阅数判写者退出。W12 W13 | pending_selections resolve_selection |
| I21 F15 | TASK: LIST GET ACTIVITY SPEED_HISTORY | — | `service`/hub 的投影读取与持久读取按调用契约区分，不拿显示缓存授权。W27 | list_tasks get_task live_speeds subscribe_task_events |
| I22 F15 | WEBHOOK_* | WebhookDeliveries WebhookClear WebhookSimulate WebhookTest | `webhook` 记录、清历史、模拟和测试不生成任务事实。W32 | — |
| I23 F08 F13 | CDN_* EGRESS_PLAN MIGRATION_* | CdnReportsPeek CdnReportsAck CdnConfigApply MigrationLinkExport MigrationLinkAck MigrationGatewayExport MigrationGatewayAck | `egress` 仅交请求计划；本机数据迁移按导出版本确认，报告按原隐私边界。W16 W34 | — |
| I24 F01 F15 | @AGENT_CAPTURE_* | — | `capture`、NMH、扩展、用户脚本、分享、拖放：待确认或静默转 I01/I06，不等于 I02。W26 W30 | submit_external capture_statuses |
| I25 F01 F07 F09 F10 F15 | @AGENT_REMOTE_* @AGENT_OFFLINE_* @AGENT_LINK_* | — | `remote`、`offline`、`link/service` 的接单/控制和绑定；直连配对及设备发现不等于云端控制，见 A15。绑定补查、被动移除、自动续签、分步撤权、本机与云端分段结果、重下改意见 X47、X48、X55、X56、X61、X62。W26 W35 | link_ping_info link_pair_hello link_pair_reveal link_pair_confirm link_approve_incoming link_create_task link_peer_info link_unpair link_trusted_proxy link_generate_code link_stop_advertising link_discovery link_discovered link_pair_begin link_pair_finish link_devices link_remove_device link_dispatch |
| I26 F14 F15 | @SYSTEM_* @SERVICE_EVENT RUNTIME_STATS | — | 握手、快照、分页、心跳、关机、取消及事件；取消仅限本连接可取消的在途调用。W19 W27 | — |
| I27 F13 F15 | FS_* @AGENT_PLATFORM_* | — | `fs` 浏览和存在性提示；`agent/gateway`、`nmh` → `platform` 打开、定位、复制，系统集成只管自身设置。W29 W34 | — |
| I28 F01 F08 F14 F15 | @AGENT_ASSISTANT_* @AGENT_CLOUD_* @AGENT_POWER_* @AGENT_GAME_* @AGENT_UPDATE_* @AGENT_SYNC_* @AGENT_DIAGNOSTICS_* @AGENT_SOUND_* @AGENT_PLUGIN_* @AGENT_PRIVATE_* | — | 助手确认和[逐项补写](flows.md)转 I01/I08，同步落本机、诊断修复和游戏模式重新走对应命令；电源到点、安装重启、非驻留空闲退出另查[宿主交接](sessions.md)，不借任务写权。W19 W26 W32 W33 W34 | — |
| I29 F01 F13 F15 | 非 RPC 文件通道 | — | daemon `http.rs` 的 `/blobs/torrents`、`/blobs/plugins`、`/files/tasks/{task_id}`、`/exports/{export_id}`、`/plugin-images/{session}/{id}` 及 `agent/server_mode.rs` 对应代理。W29 W30 | — |

其余 `AGENT_{SESSION,AUTH,PROFILE,GATEWAY,DEVICE,PREFERENCES,PLAN,ORDER,REFERRAL}_*` 归 **I30 F15 W26** 的主体、授权与偏好边界：不直接签发下载写权；注销、设备撤权、服务端或账号变更使关联失效，设置触发真实引擎变化另转 I16。套餐、支付、推荐和资料的内部交易不在下载迁移范围。`AGENT_CLOUD_*` 中端点变更同样使旧关联失效，主题等无下载动作的调用止于自身域。

**不能只扫公开列表。** `DAEMON_TASK_BROWSER_{START,PROGRESS,COMPLETE,FAIL}` 经 NMH 直达 daemon；`SYSTEM_CANCEL` 由 `daemon/rpc.rs` 在服务分派前处理。这五个常量不在当前 `ALL_METHODS` 中。`SLOW_DAEMON_METHODS` 决定并发通道，不是取消许可；`CANCELLABLE_DAEMON_METHODS` 现含测速、Link 探测、代理测试、诊断探测。断开不撤回移动、编辑、安装或已送达的创建。普通创建和后随暂停不能被分到两个无序通道。

**没有任务命令也可能先写。** I24 的 NMH、I26 的宿主引导、I30 的 agent 状态与 I39 的本地/远端启动均在首次私有写前交 W03，按 [X52](roots.md) 区分必要状态与可停用诊断；不从 I35 借开库权。I02 的登记过期、I25 的绑定补查、I35 的优先恢复（X49）都是独立唤醒，不能只等下一条下载事件。

**同一方法内再分支。** I07/I08/I10 的普通控制沿 [X69](compatibility.md) 回查 `api/jsonrpc` 子调用、`AgentApiHost`、直连与选中行；I10 清历史另走 X38。I15 反查 GPUI、Web、iOS 和助手的创建后补计划、全待处理重排或选中项换位、启停与移队，再接 I05/I16/I33/I35 的引用和时钟（[X70、X71、X73、X75](flows.md)）。I22 区分历史读清、模拟和草稿，投递另查 I16/I28 配置及 I38 真实和延迟执行（[X72、X74](projection.md)）。

## 2. 无新命令也能执行的入口

| I / F | 谁唤醒 → 谁处理 | 直接效果与反例 |
|---|---|---|
| I31 F04 F05 F06 F07 | `dispatch_queued`、恢复/编辑释放、`launch/worker`、`TaskDone` → `accept_worker_event`、`coordinator/receipt` | W12 W13 W14 W17；复用候选、选择、辅助回执和终结并非同一类；无后续消息的拒绝同步交还。 |
| I32 F03 F04 F06 F13 | `resolve_rx`、`plugin_retry_rx`、retry 定时票、失败观察、`on_resolve_ready`、完成钩子、工具退出 | W08 W16 W17 W20 W25；旧输入不裂变、旧回调不开票，工具未退出不清工作区。 |
| I33 F02 F08 F10 F11 F12 F13 | `daemon/actor::run_actor` 的 RSS 唤醒/结果、队列排程/位置、单项定时、做种评估/上传、扫描/失踪/到期清理、空闲缩库 | W11 W12 W15 W19 W20 W25 W34 W36；分别转 I05/I10/I15，缺失通知只唤醒持久待办（X65），空闲缩库只释放缓存，不能清任务；不为扫描强开离线卷。 |
| I34 F08 F09 F11 F13 | `maintenance_rx`、`file_hash`、重下等待票及超时、BT 移动等待到期、后台预探、分类及归档 | W07 W09 W25 W29 W35；超时不是已停写，过时结果不得套新目录。 |
| I35 F04 F06 F14 | 纯根定位、取租前便携库对账、`Engine` 打开、初始化、复位、接管、续种、失租与退出 | W01 W02 W03 W04 W05 W18 W19；[根协议](roots.md) 的前置隔离不借尚未建立的 DB 租约。旧相对根、跨库重叠及残留先处理，不能初始化空库掩盖迁移失败。 |
| I36 F06 F11 | `launch/worker/transfer` → 六协议；HTTP 单流/分段可触发 UA/Referer 自适应与持久确认，DASH 清单/探长/分段共用受限身份 | W03 W04 W05 W06 W07 W08 W09 W13 W14 W16 W21 W22 W23 W28；身份写回不隐含在普通发包中，见 [请求变更](request-mutations.md)。首响、范围、连接及写者分别归还。 |
| I37 F06 F07 F08 F14 | `recording/{network,session,store,output}`、`task_effects/recording`、恢复与编辑 | W05 W10 W13 W14 W16 W17 W24 W28；公共层与存量日志在范围内，`TestRecording` 不是生产注册，现有 HLS 直播仍走 I36。 |
| I38 F06 F11 F15 | `progress_reporter`、`Delivery`、活动历史、做种采样、daemon/agent hub、通知、云上报、兼容订阅 | W14 W15 W27 W32；进度可合并，尾量有交接；整表替换不重发历史通知。 |
| I39 F01 F05 F07 F14 F15 | `cli/local`、CLI 日志定位、`mobile/{local,session,driver}`、嵌入式 agent、观察会话和通知 | W01 W03 W04 W13 W19 W20 W26 W27；纯定位不迁库，CLI 创建固定 cwd，执行/恢复根按 [根协议](roots.md)；本地只驱动本次尝试，关闭会话不停止其他宿主。 |

入口适配按 [A15](projection.md)、[A25](sessions.md)：桌面、Web、原生、独立 daemon 客户端、CLI 远端、REST、aria2 POST/WS、MCP、助手、外部打开均须保留原主体、主机、命令范围和答复语义。直接使用 `Engine`、`dm/host.rs`、`EventSink`、`HostSelection` 或协议库的调用也按实际动作归行，不能以无 RPC 豁免。离线节点 `native/offline_worker/src/bt_relay.rs` 使用 `bt_window`，不是本机 `TaskRegistry` 的第二个 BT 执行器；节点私有窗口与远端存储止于节点租约，进入本机取回才走 I25。共用文件原语的改动须反查该消费者，不把节点临存认作本机可清理件。
