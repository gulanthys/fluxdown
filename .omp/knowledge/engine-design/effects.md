# A21 · 从实际效果反查写权

按**实际发生的动作**分类，不按最外层方法名。W 是效果族，M 是收回该权限的[实施单元](migration.md)，I 是[调用入口](entries.md)。下列锚点是当前核查起点；所有权、拒绝条件和复核方式是目标，不是已封闭声明。一个动作只有一个许可签发者；同一业务可以依次触发多种动作。执行端只能消费该次许可，不能从后一步的需要反推前一步有权。完整的控制字段和回执见 [A03–A06](contracts.md)，持久写、文件能力及退役顺序见 [A08–A09](storage.md)。

## 1. 授权目录

| W | 主责 | 实际效果锚点 | 唯一授权与交还；应当被拒的旧路 |
|---|---|---|---|
| W01 | M01 | `data_dir.rs` 候选定位与便携迁移、`Engine` 打开、`db/lease.rs` 和池写入身份 | 库外先隔离旧新根，权威库可证后才签本实例身份；LibraryId/根归属不等于 LeaseEpoch，见 [根协议](roots.md)。失租停签，旧池不得借新身份。 |
| W02 | M03 | `db.rs` 初始化、两库迁移与 `commit_checked`，分域内联事务、级联和清表 | 存储端只执行持租的领域条件写，交已确认键集或同号未决；零行、部分键或丢应答不算成功。所有持久写隐含本项，不逐格重复。 |
| W03 | M02 | `file_hash`、`temp_file_guard`、`dm/rename`、`bt_durability`、平台句柄与目录同步 | 文件端提供库外共同登记，启动私有范围与产物申请在此互斥；判根、对象、父目录和动作能力；不具备排他或稳定绑定时拒绝相应动作。所有文件动作隐含本项。 |
| W04 | M04 | 根绑定、`artifact_reuse`、`dm/{reservation,output_claim,file_edit}`、日志及工作区占用 | 先验固定目录基准与持久根归属，再授本库互斥范围；不同库的重叠管理根按 [根协议](roots.md) 拒绝，不以本库查无引用认独占。预订不授覆盖/删除。 |
| W05 | M05 | `temp_file_guard/partial`、HTTP restart、`recording/{files,output/workspace}`、`media_output` 的私有目录和候选件 | 工作区 owner 先留独立证据，按成员建、修尾、清退；建目录成功但身份未证不递归清扫。 |
| W06 | M06 | `artifact_reuse/publication`、`media_output/publication`、`output`、`db/media` 的放置、覆盖、备份和退休 | 文件事务根据操作阶段签发逐件落位权，交指针和前任事实；未决不反向覆盖。 |
| W07 | M07 | 编辑、分类、浏览器归档、resolver 解绑及 `persist_adapted_spec` 请求上下文写回 | 显式编辑与 [请求变更](request-mutations.md) 各交完整前提，只经受托 CAS 写本次获准字段；不将运行期补丁写回基础凭据，不以 TaskId 授旧结果修改新源。 |
| W08 | M08 | `dm/prelude`、`artifact_reuse/commit`、`intercept/drive`、`db/plugin_output` | 采用/替换事务确认最终名称、对象和引用；候选、路径返回、Skip 不授权改原件。 |
| W09 | M09 | `bt_downloader/members`、`bt_task_files`、`bt_move`、`bt_partfile`、`bt_sparse`、`dm/bt_archive` | BT 布局域按原索引冻结选择、目录、成员和边界数据，交布局修订；库缓存与目录本身不授写权。 |
| W10 | M10 | `recording/store/{writer,edits,publish,recovery}`、`task_effects/recording` | 录制存储端按会话、卷、轨与同步水位记账，交已签封成员集；未提交尾部不得跨别人的预订修剪。 |
| W11 | M11 | 删除/清盘/保留期/扫描、aria2 结果清理及独立残留控制 | [条件清理](cleanup-control.md) 分开停任务权、条件删历史权和成员清理权；删账前按原计划逐件续办或交还任务，删账后无任务行仍可查残留、重授权、确认保留或另行无损交还。原用户许可不跨重启，批中拒绝者不得被广播删除。退管只删登记（X60），幸存件只保留（X63），补清与放弃互斥（X64），意外缺失只按同一策略修订条件删记录（X65）。 |
| W12 | M12 | `Dispatch`、`queue`、`boost`、`admission`、`batch`、`HostSelection` | 调度域持槽、位置、优先和问答关联；让槽不释放写者，未接管不得吞让位者。按[队列契约](flows.md)交接引用、控制、启动顺序及真实占用，运行绑定不靠归属反推（X70、X71、X73、X75）。 |
| W13 | M13 | `lifecycle`、`launch/worker/supervision`、`db/writer`、`task_effects`、`terminal`、`completion` | 登记域发 RunKey，受托事务核对旧代后提交，回执退役；旧代、无身份回调、panic 和通道关闭不能越代写。 |
| W14 | M14 | 各输入读端、`progress`、`speed_history`、`task_activity`、daemon 统计 | 计量域按来源接收累计及末量，区分展示和可信水位；本地重放不再计，节流丢帧不丢正常停机尾量。 |
| W15 | M15 | `seeding/{sampling,settlement}`、`publication`、`progress::Delivery` | 做种域持上传余额和时长高水位，同号结清；活跃与延期不能各加一次。 |
| W16 | M16 | `http_request`、路由、解析/刷新、`ActiveRequestIdentity` 自适应及每次实际发送 | 请求域发单次或范围许可；自动头变化按 [请求变更](request-mutations.md) 合并身份、确认及持久写回。阶段预算见 A07；不因新 UA 绕重放限制或因旧 RPC 截止误杀已接单任务。 |
| W17 | M17 | 重试/插件票、设置重连、录制 debit、忽略解析器的手动接管 | 重试域按周期与剩余预算签票；[解绑](request-mutations.md) 的票/绑定/恢复意图同号决定，待决不补票，拒绝不重算到期。刷新或调头不重置尝试次数和周期账。停止、插件出票与离线续签安装共用自动资格裁决（X50、X55）。 |
| W18 | M18 | `db/{startup,ios_paths}`、`dm/recovery`、旧录制导入、队列和 Boost 重建 | 恢复域区分启动复位与 F09 原位复位；前者建立保护视图、带角色和顺序领取并逐项确认（X49），后者同行推进下载意图并移交保留集合（X62、X63）；每件实际修复仍回到原 W，不存在全能恢复许可。 |
| W19 | M19 | `daemon/{runtime,actor,rpc}`、`agent/{lifecycle,shell,bundle_watch,update/restart}`、`cli/local`、`mobile/local`、`dm/shutdown` | 宿主生命周期持有接收端、停机与就绪决定；调用取消、关窗口和释放独占是不同操作。按 [X78–X82](sessions.md) 与 W32 电源、W34 安装和 W27 统计交接最后准入和退出原因。 |
| W20 | M20 | 创建事务、批次/RSS、浏览器及本地做种建档 | 创建前固定相对输入的解释基准和 RootBinding，任务、默认/分类选择及其根引用同行提交；根登记失败不留无锚任务。按 X54、X57、X66 区分批重放与资源引用；首建固定下载意图与后继前提，引用不授删改权。代管登记、RSS 关联与抑制、清单成员映射分别交 X46、X53/X58、X67，属性补写另交 W07（X68）。 |
| W21 | M21 | `downloader`、`segment_coordinator/file_layout`、`ftp_downloader`、稀疏标记、预分配、分段和单流写 | 文件传输端仅持绑定版本的授权区间；长度、稀疏洞、假 REST 不作已下载证据。换源按 X44 逐段验证，不覆盖唯一旧件。 |
| W22 | M22 | `hls_downloader/resume`、`dash_downloader`、`transfer/media`、`ts_remux` | 媒体执行端持单轨水位与私有输出；原轨保留与交付由 W06，不能因容器失败再拉已完成视频。显式双直链按 X51 接整对，不按后缀丢轨。 |
| W23 | M23 | `resources/torrent`、`bt_downloader`、`ed2k/{client,peer,storage,mod}` 和库内写者 | 协议资源域发共享会话内的单任务租用与块范围，回报退出、块验证和做种交接；共享连接非任务世代。 |
| W24 | M24 | `recording/{model,session,network,output}` | 录制会话按轨接管首响应、停采与封卷；只交会话事实，不发布任务终态。 |
| W25 | M25 | `task_jobs`、`verification`、`probe`、`plugin/bridge`、`components`、`recording/output/mux/tool` | 作业域持 JobKey、输入修订、工作区和真实退出义务；等待者离开不释放在写工具。 |
| W26 | M26 | `agent/{capture,remote,state,api_host,offline,link,gateway,assistant}`、NMH、API | 接入端持当前主体、原主机、关联和控制范围；仅首次创建证据允许绑定相应控制，跨进程逐步验权（X56），本机与云步独立查证（X61），原位重下不继承关联（X62），不让被动移除冒充显式删件。 |
| W27 | M27 | `EventSink`、两级 `event_hub`、`event_pump`、`protocol`、Web/GPUI/原生 store | 各流 owner 发本流顺序与快照，缺口重同步，Stop 核实已决移除原因；禁止由半张表、旧连接或合帧补造命令。 |
| W28 | M02 | `dm/publication/artifact::land`、`mark_of_the_web`、`recording/store/outputs/refresh`、时间属性 | 文件端签发同对象元数据写许可；执行者交修改后版本或未执行原因，不改已经确认的业务结果。 |
| W29 | M26 | `daemon/http::download_task_file`、`torrent_import`、`agent/{platform,nmh}`、本机分享及只读校验 | 文件端按读取目的、主体、范围与对象发只读许可；接入端不以展示路径代替对象，不扩大为目录读写。 |
| W30 | M26 | `daemon/{http,blob_store,service}`、插件图片及 `agent/server_mode` 代理 | 临存域签发有种类、期限和作用域的领取权；实体入库和临存回收分开，不能以回收失败撤回任务。 |
| W31 | M16 | `net_probe::{load_source,measure_routes_future,run}`、代理、Link 和诊断探测 | 请求域只给探测所需的有界发送许可；结果仅交请求方，不带出凭据或取得任务票。 |
| W32 | M25 | `dm/notifications`、`webhook`、`agent/{background_effects,cloud_notify,power}`、兼容通知 | 对应事件消费者按已确认边沿交外部效果或未决结果；禁止按快照重演，外部失败不反写任务。Webhook [清空历史与发送授权](projection.md)分别按代与端点修订判（X72、X74）。 |
| W33 | M12 | `settings`、`speed_limiter`、`queue_limiter_for`、daemon 临时覆盖和 `agent/game_mode` | 限速域合成当前配置、队列、任务和连接覆盖；撤一来源不清其余限额，见 A25。 |
| W34 | M25 | 配置、站点授权、迁移确认、插件安装、订阅、Guard、CDN、诊断与系统集成 | 每个相邻域只可通过自己的写端更新该域资产；下节逐项划界，不授统一的配置或安装写权。 |
| W35 | M20 | `coordinator/recovery::redownload`、`service::{create_from_torrent,seed_local}`、批建与跨库绑定 | 复合意图发起端只协调原号与各步回执；删除由 W11、创建由 W20、关联由 W26 决定，禁止在未知时开下一步。 |
| W36 | M12 | `task_properties/schedule::consume`、`tick_task_schedules`、`tick_queue_schedules` | 调度域拥有到期认领，单项计划由编辑域改，队列计划由 W12 改。X27 与 [X71](flows.md) 分账，不能用旧时钟信号恢复已改意的任务。 |

## 2. 从存储反查，而非只查 manager

表名取 `db.rs` 两份 schema、`db/lease.rs` 和 `recording/store.rs`。下表是**修改语义**的归属，表共用不意味着能更新整行。新增列、事务内辅助表、二进制日志或同键 JSON 子字段也按语义分权。

| 实际表 | 写入边界 |
|---|---|
| `fluxdown_writer` | W01 实例隔离，安装与升级经 W02；不当任务锁。 |
| `tasks` | W20 初始记录；W13 代次、停止与终态；W12 排队，W36 消费排程；W07 属性和换源；W06/W08/W09/W10 各自提交的绑定；W14 进度、W15 上传、W17 重试、W25 校验、W18 受控复位、W11 删账。共写一笔时只允许一个受托提交点，必须携带各自前提。 |
| `task_segments`、`ed2k_blocks`、`ed2k_hashset`、`torrent_files` | W21/W23 更新范围及验证；种子原件由 W20 随创建交 W09；复位、替换和级联按原来源与代次撤销。 |
| `output_publications`、`task_artifacts` | W06 放置，W08 引用与替换，W07 迁移，W11 只清已退休集合。 |
| `recording_sessions`、`recording_volumes`、`recording_products`、`recording_outputs`、`recording_output_moves`、`recording_edit_paths`、`recording_edit_volumes`、`recording_retirements` | W10 统一解释，W07/W11/W18 申请专用事务；旧表导入和无任务退休项同样保护。 |
| `queues`、`startup_interrupted`、`startup_claims` | W12 队列和成员，W18 复位与领取；W36 不可代替启动确认。 |
| `task_groups`、`task_create_batches`、`rss_sources`、`rss_items` | W20 建组、裂变、批回执和关联；W34 的 RSS 域管订阅、处置、认领、取种结果交接与退避；W25 收实际作业，W20 确认关联时同行核销认领（X58）。W11 清回链与 W20 交接抑制事实同事务，裁剪不得让旧 GUID 自动重派（[X53](storage.md)）。组删和订阅删除不推导文件权。旧批清理见 [A24](compatibility.md)。 |
| `task_activity`、`task_activity_retention`、`task_speed_history`、`webhook_deliveries`、`plugin_audit` | W14 采样与活动历史，W32 投递，插件域管审计；保留期清理不得删除操作对账依据。 |
| `config`、`link_devices` | W34 按键限定：设置域持用户配置、站点授权域持本机引用、路由域持学习数据、同步迁移端按原版本确认；设备迁移只交给 agent 对应接收端，旧副本未确认不得删。任务日志即使编码在配置内仍由原领域解释。 |
| `bt_guard_entries`、`bt_guard_strikes`、`bt_guard_ledger`、`bt_guard_events`、`bt_guard_cloud_meta` | Guard 自有证据、名单、签名元数据和保留策略，不能授任务重试、删除或上报许可。 |

**库外边界**：W34 的代理/凭据、设备绑定和同步仅按[项目决定](../README.md)在指定域保存；订阅、组件、规则、插件及更新下载用既有宿主出口，各安装域只拥有本域目录和已验来源。Guard、CDN 和通知各按原同意与撤销条件运行，不因建了操作日志而新增采集。日志、导出包、缓存、安装临时件不能从 `save_dir` 推导删除权限。`plugin/bridge` 的文件写、工具输出和插件登记产物分别受插件授权、W25 工作区与 W08 提交约束。工具实际执行的写入与进程树、librqbit 文件和恢复缓存、系统属性写也是写点，不因 Rust 只传递了参数而排除。

## 3. 容易从主链遗漏的动作

- **X27 单项定时不是队列时段。** 当前 `task_properties/schedule.rs` 以旧 `edit_properties` 和 `queue_id` 比较后清零，清零不等于已经接管。目标用任务、计划修订、到期值和队列修订认领；未到期、停队、移动或编辑中先保留，读失败不撤计划。到期消费与可恢复的待派事实同事务，接管或明确撤销后才销账。用户手动继续取消旧计划时不顺带发第二次到期命令。暂停以已确认的停止/计划修改为准，不能把为等待到期而暂停误作永久禁用。清零后崩溃、同秒改回原时间、移队、回拨、休眠跨多个时段：旧唤醒不得消费新计划；重开按现行队列时段和未决认领判一次，不循环补跑错过的时段。
- **X28 BT 附件有自己的身份。** `bt_partfile::{write_sidecar,load_sidecar_layout,remove_sidecar}`、`dm/bt_session/integrity`、`dm/seeding/mount`、`dm/removal/torrent` 共享原索引、infohash、布局修订和边界字节证据。将 `.parts` 及其引用、位图、快恢记录与最终成员分别登记。写侧车中断不让半件替代旧件；旧布局仍在读则不清。`bt_verify` 只读，缺未选边界不能报全量已验，不能补写或把未选文件变成可删件。稀疏标记、预分配和真实 piece 不等价；注入侧车过期、同 hash 另任务、跨卷搬移及后续空间不足，核对验证范围、挂载和清理均不越界。
- **X29 读出与系统动作。** 当前 `daemon/http.rs` 按完成行打开并检查普通文件；目标在发头前按已授权主机和交付修订复核已打开对象，目录、替代物、撤权或无可判成员不发正文。发送期间持只读占用，禁止原地改写；结束、取消或断流释放，不从重用路径续流。读取不计入任务下载量。打开、定位、复制路径、分享、下载字节是不同许可；定位按原语义可指向父目录，不给文件内容。没法约束外部程序接手后的再次打开，不声称其仍持引擎句柄；不得将服务器路径当客户端路径。测试切主机、换物、删移撞慢读、目录与空文件。
- **X30 临存先领取后交接。** `BlobStore` 的 ID、种类、进程、授权范围、期限与受领操作绑定；临存文件不等于 `torrent_files`。目标同一单用输入并发领取至多一个使用者，读/消费与过期清扫串行裁决；已取得的不可变输入由操作持有。确认未使用且仍有效才归还，已提交仅补清理，不再创建或安装。过期、错种类、重启丢上下文不得凭同名文件重领。日志导出单用领取不承诺网络送达；插件图片按视图会话失效，不套单用上传规则。注入双领、TTL 跨界、提交后回收失败、下载断连。
- **X31 完成后的元数据仍是写入。** 普通新下载由 `artifact::land` 发起，采用已有件不补写；已交付录制只由 `outputs/refresh` 在退休中处理。Windows 来源流、保留服务器时间和 macOS 扩展属性只动核过的对象，遵守系统策略；无能力或失败按既有非致命语义诊断，不撤销完成。修改前保留旧证据与操作身份，修改后核内容不变并刷新版本；结果不明先对账，期间禁止按旧版本删改。并发移动、同名替换和标记后崩溃时不污染替代件、不重复标记或重下。
- **X32 测速和取消。** `net_probe::load_source` 可从任务读取请求上下文，但测量不是原请求重放权。冻结目标、来源修订、出口集合、连接/字节/时间预算与截止点；只用可授权的探测方式，不消费唯一正文、离线刷新权、任务重试或任务计量。`system.cancel` 仅中止同连接同请求的可取消调用；连接号复用、取消和结果同时到达都只归还一次。并发取消与真实停机后查连接、配额、报告归属及下一次探测可用性；普通写命令继续按原操作对账。
- **X33 保存 HTML 是新意图。** `browser::html_copy` 仅受理允许保存网页的 HTTP 失败，排除 HTML 副本自身；显式方法需匹配仍在的浏览器重放上下文。每次用户明确调用创建独立任务；冻结失败修订，核对保存动作和请求重放许可，丢失一次性输入不降级为空 GET。凭据引用仍受原范围限制。建档失败不通知、不恢复；成功后仅新 ID 进入准入，批量展示抑制不丢新建边沿。测试旧失败已改源、会话丢失、两次明确保存与单次应答不明；原任务状态、文件和重试额度不变。

- **X34 外部效果与主体撤权。** 在网络投递、插件/工具写盘或系统动作之前复核原主体、同意、目标和操作身份；已提交任务事实不因投递失败回滚。远程接单与绑定、RSS 关联、Webhook、私有推送、CDN/Guard、同步、组件/插件安装、助手确认分别使用自身域的记录和重试条件，不合并成通用发送授权。阻塞发送后撤权、切账号、关闭独立上报开关、来源订阅删除、事件缺口及重启：未发作业撤销，已发未知按该外部协议核实，不自动再次执行不可幂等效果。配额、凭据、签名地址和隐私字段遵循原决定；没有对端幂等或查询能力时报告不明，不声称恰好一次。正例取一次确认的新边沿，冷启动整表不重演，旧回执不替新绑定应答。工具仍在写、投递仍持句柄或等待系统回调时只保留相应占用，不延长任务运行槽。

每项切换都需把宏展开、动态 SQL、阻塞线程、库代写、子进程与平台边界列入[反查规则](trace.md)，列出可达的实际调用者及旧权限去向。目录是设计分类，不是每一处运行时效果均已被追踪器截获的证明。
