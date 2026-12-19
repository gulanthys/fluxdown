# V · 公共核心验证与持续约束

验证与对应实现同批交付，不等接入第一个真实协议才找反例。表中现有入口是可复用的基线，不表示其已覆盖录制。公共组合同时接入 K、C、S 的真实实现；只替换不确定的输入源、时间与故障点，不能用预造提交回执代替文件和事务。

| ID | 约束 | 前置 | 现有入口 | 处置与唯一责任 | 验收条件与证据 | 状态 |
|---|---|---|---|---|---|---|
| V01 | R01,R02,R03,R16,R20 | K01 | `native/engine/src/download_manager/tests/mod.rs::policies_and_executors_build_without_a_host_or_transports`、`.github/scripts/check_lifecycle.py` | 扩展现有独编及权限门禁：纯判定无 I/O，编排只见端口，源只见本轨能力。核对新目录确实被检查，含重导出、泛型、闭包捕获、宏、feature 和测试外代码；CI 必须触发。 | 正例独编；反例引入具体下载器、任务写入、任意 SQL、直接删卷、越权完成或持有整个管理器应在预期位置失败。门禁自身有正反样例，不扩充生命周期授权基线。 | 已验收。`check_lifecycle.py::recording_builds` 独编真实模型与会话；`boundary.rs` 分开验证路径与方法越权，`test_lifecycle.py` 覆盖扫描及权限反例。 |
| V02 | R04,R06,R11,R13,R14,R20 | K04,K08,K09 | `hax.toml`、`proofs/engine/Engine/Spec/Writer.lean`、`proofs/engine/Engine/Verification/Writer.lean` | 对真实迁移函数证明初始无写者、同任务至多一租约、连接代匹配才接受、撤权不可复活、删除阻断未提交交付、未收齐不定稿及交付至多一次。 | 任意有限合法输入序列保持不变量；覆盖代次耗尽、不匹配、重复、已提交后停写。变异：放行旧代或少一轨仍交付，反例须被拒。 | 已验收。`policy::{transition,accepts,advance,replace_stop}` → `recording_{step,trace,stamp,epoch,stop}_spec`；旧连接和缺轨反例。 |
| V03 | R05,R07,R08,R19 | K07,C11 | `native/engine/src/download_manager/retry/policy.rs::next_attempt`、`proofs/engine/Engine/Spec/Retry.lean` | 证明许可只消费一次，有限同路预算跨轨、重连与任务重启不透支；无新有效媒体不重置连续失败计数，时长及次数任一触顶结束本轮。无限设置另证正等待和不溢出，不能据此断言最终会成功或停止。 | 检查零额度、切换为有限、上限值、旧票、重复初始化和旧媒体。变异：收到响应头即重置、计数回绕或重复扣同一票，反例须被拒。 | 已验收。`policy::{spend,failure_count,retry_allowed,wait_ms}` → `recording_{spend,budget,ticket,outage,no_reset,deadline,wait}_spec`；仅响应头、计数回绕和重复票反例。 |
| V04 | R05,R09,R10,R11,R12,R18 | K06,S10,S12 | `proofs/engine/Engine/Spec/Ownership.lean`、`proofs/engine/Engine/Spec/Commit.lean`、`scripts/formal/mutations.ts` | 证明同卷安全前缀单调且不领先同步边界，连续性未知不追加，无授权不清盘，未提交不回收最后副本，已提交操作重放不增加产物集合。 | 明列文件身份、持久同步与事务原子性为环境假设；反转同步上界、允许同名替换、重放再占名均须出现可复现反例。 | 已验收。`policy::{checkpoint,split,reclaim,reserve}` → `recording_{checkpoint,prefix,split,reclaim,reserve,replay}_spec`；未同步尾部、同名替换、重复占名反例。 |
| V05 | R04,R05,R06,R07,R08,R10,R13,R14,R20 | K12,C13,S13 | `native/engine/src/download_manager/tests/extensions.rs`、`native/engine/tests/engine/hls_live_recording.rs` | 从真实任务准入跑到退役；确定性源驱动首连无媒体、已有内容后停滞、反复空连、迟到媒体、部分轨失败、边界外控制、票据与退出交错。 | 同一轨迹比对请求、许可、在途写者、卷摘要、任务行、快照、通知及释放次数。慢接收端和已关闭通道不能死锁或触发假终态；断流时旧媒体逐字节保留。 | 已验收。`tests/extensions/recording.rs` 经真实任务行和文件：重复流量 15 字节只交 5 字节；空连 4 次授权共 5 次输入尝试、35 字节、一次失败；满通道退出与丢回执不重复交付。 |
| V06 | R04,R05,R09,R11,R12,R14,R18 | V05 | `native/engine/src/download_manager/tests/host_lifecycle.rs`、`native/engine/src/task_edit/storage.rs`、`native/engine/src/media_output.rs::produce` | 真实 SQLite 与独立 PostgreSQL 逐切点故障注入：写后同步前、同步后断点前、封卷、工具执行、逐件落位、提交前后、应答丢失、发布及回收。含跨设备、满盘、权限拒绝和同名替换。 | 每点重开两次比对归属、最后可恢复前缀、任务行和操作号。已完成不重跑；不明则隔离。含 FFmpeg 有/无、异常退出及后处理结果不明；停写超时不释放仍工作的句柄。 | 已验收。`recording/store/tests.rs::journal`、`task_effects/recording/tests.rs` 双库重开；`storage_faults`、`cross_device_move`、`real_mux_rejects` 分别实测磁盘与工具。 |
| V07 | R03,R06,R07,R15,R19 | V05 | `native/engine/tests/engine/post_only.rs`、`native/engine/tests/engine/change_url_resume.rs`、`native/engine/src/download_manager/egress_tests.rs` | 本地受控源记录请求链、速率与刷新；断言同一出口策略、跨站凭据范围、限速取消、重复刷新合并、切出口与旧连接隔离。检查新增持久字段、诊断和活动记录。 | 一次性响应和 POST 无额外探针或暗重放，跨站无越权头；低速限流或本地背压不误判源停滞；刷新失败不循环，不落盘敏感原文，不新增遥测。 | 已验收。`recording/network/tests.rs` 和 `tests/rate.rs`：一次性前缀、跨站跳转、并发刷新、换路与限速；`post_only`、`change_url_resume` 和 `plugin_interceptors` 覆盖原调用方。 |
| V08 | R04,R13,R17,R19 | V05 | `native/engine/src/mem_budget.rs::budget_for`、`native/engine/src/download_manager/scaling_tests.rs`、`native/engine/src/transfer_activity.rs::TransferTracker` | 固定任务数、轨数和输入速率，比对各内存档的短轨迹和重复十倍轨迹；再压慢盘、乱序、极多卷、长时间零进展、批量并发和退出。 | 记录缓冲字节、待办数、连接许可、分配、吞吐、唤醒、刷盘与 DB 次数；遵守[资源上界](README.md#资源上界)，历史只按页读，停机共用期限，空闲不轮询。 | 已验收。`session/tests/resource` 和 `store/tests/resource`：固定并发、十倍包数、静默时钟、卷回收与共同退出期限，观测口径见下。 |
| V09 | R01,R02,R03,R15,R16,R20 | V01,V05 | `native/engine/src/download_manager/tests/mod.rs::coordinator_workflows_are_independent`、`native/engine/src/download_manager/launch/worker/transfer/tests.rs`、`.github/workflows/ci.yml` | 接入未见过的测试源验证扩展范围；对照未切换前的生产入口、旧断点、默认与精简构建、插件开关和宿主。真实协议分支重跑此门槛，只允许对应入口变化。 | 普通 HTTP/FTP、HLS 点播与旧直播、静态 DASH、直链双轨、BT/eD2K、RSS、插件、CLI 和 daemon 的相关用例不退化；无新增状态码、无非目标协议判定、无孤立旧写入口。 | 已验收（差分，另有基线失败）。`TestRecording`、`boundary::Deck` 仅在测试装配；生产入口保持原判定。HTTP、FTP、HLS、DASH、BT、eD2K、RSS、插件和宿主回归范围见下。 |
| V10 | R01,R02,R03,R04,R05,R06,R07,R08,R09,R10,R11,R12,R13,R14,R15,R16,R17,R18,R19,R20 | V02,V03,V04,V06,V07,V08,V09 | `Taskfile.yml`、`.github/scripts/test_lifecycle.py`、`.github/scripts/check_ci_paths.py` | 按约束归集静态门禁、生产函数证明、真实执行与故障证据；按改动检查提取覆盖、验收定理和变异，单独列出不能由证明覆盖的环境事实。 | K、C、S 及 V01–V09 全部有证据和旧职责归属；零匹配、隐式跳过、缺库、模拟外部执行、只编译或只证明手写模型均不得充作对应验收。 | 已验收（公共工作区）。K、C、S 各行记录唯一归属和用例过滤词。变异与真实环境分别验收；提交间覆盖和冻结版本以 G01 为界。 |

## 公共验收记录

分表最后一列给出实际符号、回归过滤词或规格编号。原入口只在尚未迁移的生产协议和普通下载中继续使用。录制控制、结算、删除仍由任务域裁决；录制核心交付的是提案，不是完成事件。

- **V01**：下列三个架构脚本；其中独编分别验模型、编排和外部源，拒绝访问宿主、DB、下载器、文件删除、重试和终态端口。扫描器不代替 Rust 的类型检查。
- **V02–V04**：`bun scripts/formal/main.ts dev HEAD` 只列差异；`bun scripts/formal/main.ts all` 执行 hax 提取、构建、规格与变异。`proofs/engine/Engine/{Spec,Verification}/Recording.lean` 对应 15 个生产判定、22 条规格；`scripts/formal/mutations.ts` 有 12 个录制反例。`recording_clear_set_spec` 对任意长度的伴件观察序列要求全部可读且与主件一致，不能把末件读取失败当作不存在。假设单写者入口、按序核销、同步结果和文件身份可信、事务原子；不证明驱动、文件系统、第三方程序、网络终止或必然成功。它们分别由下面的运行用例覆盖可观测结果，不归为形式化证明。
- **V05–V08**：`cargo test --locked -p fluxdown_engine --lib --features plugins,components -- recording extensions:: lifecycle:: hosted_ --show-output`。用 `--no-default-features` 替换 features 组合另跑 `recording extensions::`。常规结果的 ignored 不算通过，逐项指定下列过滤词加 `--ignored`。
  - `recording_replay_survives_warning_panic_after_artifact_rollback` 组合 08、09：副件登记被忽略后回滚，禁用源解析再本地交付，警告回调异常并重复消费回执。两卷均交付，只有一次失败和一次完成，累计流量仍为 9 字节。
  - 每例单独新建空 PostgreSQL 实例并设置 `PG_TEST_URL`：`postgres_recording_upgrade`、`postgres_recording_journal`、`postgres_recording_delivery_rollback_and_lost_reply`、`lifecycle_postgres_transactions`。对应 SQLite 用例无需服务。升级断点、未确认落位、事务拒绝、应答丢失和部分回收后再开，比较任务、水位和操作号。
  - `FLUXDOWN_TEST_FFMPEG` 指向真实可执行文件跑 `real_mux_rejects`。非特权用户将 `FLUXDOWN_TEST_RECORDING_VOLUME` 指向独立 32 MiB 临时卷，串行跑 `cross_device_move_preserves`、`full_volume_preserves`、`permission_denial_preserves`；禁止指向普通数据卷。满盘和拒写后重开两次仍为原 5 字节。
  - `--show-output` 的 V08 行分开报告会话负载分配、在途数、唤醒、吞吐、同步批次和提交行数，不把行数当成 SQL 往返或进程 RSS。三档内存各 9 会话 × 2 轨，16 → 160 单元；写端另用 40 → 400 个 4 KiB 包。8 轨共享 2 个 HTTP 许可；虚拟静默 12 小时无周期唤醒。三档写端未同步峰值均为 128 KiB，同步批次 3 → 14，任务行变更 3 → 14；65 卷回收在末卷故障时保留 1 卷。
- **V09**：同一 lib 命令覆盖 `vod_ live_track_ ftp_downloader:: dash_downloader:: ed2k_resume_snapshot peer_cancelled_before_read hosted_ egress_tests:: retry::policy::` 和各分表具名基线。换为 `--test engine -- --include-ignored hls_live_recording:: dash_track_pair_resume:: dash_track_pair_progress:: change_url_resume:: post_only:: plugin_interceptors:: rss_pipeline:: bt_file_selection::` 跑受控网络与实际调用方。宿主用 `cargo test -p fluxdown_daemon --lib -- desktop_redownload shutdown_bounds delete_task_reports progress_event stalled_consumer bt_disabled_create_and_resume ed2k_status_reads_idle`、`cargo test -p fluxdown_cli --bins -- local::tests::`。
- **V10**：分表具名基线 44 项均有匹配成功结果。另测 `downloader::single_resume_tests::resume_with_complete_temp_file_skips_download`，原始基线 `a6ed5a08` 与当前实现均报 `Db(Sqlx(RowNotFound))`：夹具建临时文件却没有插入 `t1` 行，完整文件分支需要写进度。此项不计通过，不改变普通 HTTP 的缺行错误语义。工作区提取和运行证据不代替提交间覆盖核准，也不代替 G01 的两轮独立审查。

## P2 故障清单

以 [P0 候选与 P1 所有权表](README.md#不可逆操作与资源所有权) 为准。编号对应 `p2_NN_`，路径相对 `native/engine/src/`，`dm` 为 `download_manager`。优先级是问题等级，不是执行阶段。每行都是正确行为的断言，不准把当前错误改成期望值。

| 编号 / 等级 / 域 | 真实入口 | 故障窗口 → 必须观察的结果 |
|---|---|---|
| 01 P1 A | `downloader` 最终覆盖 → `ReusePublication::publish_file` | 交付拒绝后，另一 HTTP 任务由正文精修为同名 PDF → 保留待交付副卷身份与预订，HTTP 另存 |
| 02 P1 B/C | `recording/store/writer` → `store/edits` | 签封空轨后拒绝零水位，直接搬移 → 两次重启均无旧工作区或残留日志，新位置零水位可恢复 |
| 03 P1 B/C | `store/edits` → `task_edit/storage` | 首份数据已写但检查点被拒，不重开写者直接编辑 → 修尾后取版本，提交与两次恢复均不冻结 |
| 04 P1 C/D | `dm/recovery/restart` → `Db::reset_missing_task_for_restart` | 搬移提交后阻止清理，目标离线且任务标缺失 → 拒绝重下，任务、日志、归属和副件不变，无调度 |
| 05 P1 C | `dm/task_properties` → `Db::commit_task_edit` | 封卷发布后用硬链接仅改变 ctime → 作业确实验过摘要，actor 提交读取媒体摘要字节为零，允许快速拒绝 |
| 06 P2 C/H | `db/ios_paths` → `store/edits/recovery` | 在提交前后分别整体迁移容器 → 任务、两端预订及编辑日志一致重定位，两次打开均只保留正确一侧 |
| 07 P2 D | `dm/removal/single` → `store::clear_locked` | 单删仅记录、私有清理卡在发布锁，推进时钟超期 → 持锁时返回失败，释放后仍保留任务、卷、原始文件和签封 |
| 08 P1 E | `task_effects/recording::commit` | SQLite 忽略副件登记 → 整笔拒绝，恢复后仅一次本地交付，双卷齐全、流量仍 9 字节 |
| 09 P1 E | `task_effects/recording::settle` → `dm/diagnostics` | 交付提交后警告回调 panic → 原完成时间、双卷归属和单次完成通知保持，不发失败 |
| 10 P1 F | `Writer::observe` → `task_effects/recording::send_frame` | 进度队列只容纳零基线，首包后取消再恢复 → 取消累计 5 字节，恢复累计 11 字节，文件为 `firstsecond` |
| 11 P1 G | `dm/resources/torrent` → `seeding/settlement` | 513 条健康延期上传跨越单轮上限 → 正常退出每行恰好结算已有余额加对应增量 |
| 12 P2 G | `dm/batch` → `dm/progress::send_tasks_snapshot` | 拒绝停止时长落库 → 批停后的整表与先前停止帧的时长、状态一致，不回退至 0 |
| 13 P1 H | `native/daemon/src/actor.rs` → `dm/coordinator/recovery` | 快照装载后令录制表不可用，确认任务已复位 → 命令准入关闭或投影与数据库一致 |
| 14 P2 F | `task_effects/recording::replay` → `native/daemon/src/event_hub.rs` 的计量输入 | 本地重放封卷，真实 AAC 重封装为更大的 MP4 → 完成帧前已标明非网络增量，不得把封装开销计为下载 |

**执行与退出**：Unix、可观察硬链接 ctime 的临时卷、回环 TCP、SQLite CLI、具备 lavfi/AAC/MP4 的 FFmpeg（可指定 `FLUXDOWN_TEST_FFMPEG`）。`task check:recording-faults` 与 CI 均严格验收全部 14 项，无 Task 时直接 `bun .github/scripts/recording_faults.ts`。每个独立进程只运行一个精确测试，60 秒超时。构建失败、缺号、重复、超时、夹具或断言失败均阻断。依赖外部工具的用例由此入口显式执行。严格验收全绿只是冻结的必要条件，不能替代组合测试、跨平台实测及两轮独立审查。

**权限门禁边界**：`check_lifecycle.py` 的 `EFFECT_CALLS` 对指定生产方法按编译器解析出的调用文件和次数双向检查，新增和过期均拒绝，`test_lifecycle.py` 含别名反例。它不能证明同文件内的调用顺序、SQL 语义或任意新文件 API 的权限；故障注入验证行为，后续迁移还须用类型和模块可见性收窄权限。这里不把异步 I/O、系统调用、外部进程或宿主事件声明为已提取证明。

## 验证入口

- 架构：`python3 -B .github/scripts/test_lifecycle.py`、`python3 -B .github/scripts/check_lifecycle.py`、`python3 .github/scripts/check_ci_paths.py`。以实际新增的独编正反例验证扫描范围；清单本身不会阻止违规代码合入。
- 证明：按 `.omp/skills/lean-verify/SKILL.md` 运行 `task formal:dev BASE=HEAD`、`task formal:rust -- engine`、`task formal`；提交间另核对相对实际基线的覆盖与保护门禁。`hax.toml` 是唯一提取清单。对照 Rust 整数宽度、单位、错误分支和定理依赖，禁止只验恒真包装或缩窄输入。
- 运行：`cargo check -p fluxdown_engine --lib --no-default-features`；`cargo nextest run -p fluxdown_engine --features plugins,components <过滤器>` 按各行实际用例和调用方筛选，另跑无插件路径、依赖宿主测试与显式忽略项。数据库必须为一次性独立实例；以 `PG_TEST_URL` 运行双库对应项。保留故障输入、可重放顺序和断言值，释放测试目录、服务、进程及容器。
- 协议分支各自补上真实解析器、断点与本地流源，不能拿公共输入代替。U 表按客户端原生构建、模型验证和真实界面操作交付；协议样例不替代界面验证。
