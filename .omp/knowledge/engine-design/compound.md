# A22 · 重下、制作种子与从成品建任务

[索引](README.md) · [业务链](flows.md) · [提交与文件权](storage.md) · [宿主与投影](projection.md) · [验收矩阵](acceptance.md)

这三条链不能只看最后一个 `taskId`。重下可能已经删旧但没有新任务；制作可能已经写出种子但未挂载；导入可能建了占位任务，随后才发现重复。下文「现状」指生产调用，「目标」用 [A03–A04](contracts.md) 的内部身份和回执，不宣称现有 RPC 有操作号、查账接口或跨调用事务。`dm/` 相对 `native/engine/src/download_manager/`，其余引擎路径相对 `native/engine/src/`，宿主名后省略 `native/<包>/src/`。

**共同边界（目标）**：M26 固定发起主体、目标主机及下载库、确认范围、能力和输入版本；M20 或相应业务协调器持 `OpId`，每项效果各有前置条件、结果及未结责任。`RequestKey` 只在双方确有稳定键时关联同一意图，RPC 序号、旧任务 ID、URL、路径、info hash 都不是请求键。M03 在业务提交中保存可读回结果，M18 按原号对账，M27 只发布已证实的变化。断连不等于撤销，无法查证就保留未确认；换主机、换账号或旧连接迟答均不能把下一步发给新主体。多选逐项处理，不从一个成功项推断整批成功。

## X16 · 重下：原位复位，还是删旧后另建？

### 现状：`restartFile` 不负责创建替代任务

| 入口 | 如何准备与调用 |
|---|---|
| GPUI `crates/downloads/src/pages/downloads.rs::redownload_commands` → `crates/app/src/downloads_port.rs` | 缺失的非 BT 项直接 `daemon.task.restartFile({taskId})`，不授权重建。其余可重下项优先用 `originUrl`，为空用 `url`；先取 `editInfo` 的 `browserSourceOnly` 投影，再调带 `recreateIfPresent:true` 的 `restartFile`，必要时单独 `create` |
| Web `web/src/pages/downloads/model/actions.ts::redownloadViews`、`web/src/lib/rpc/methods/daemon.ts` | `redownloadInfo` 实为同一 `editInfo`；逐项走带标志的分支。与 GPUI 一样带文件名、保存目录、队列、来源页、代理、校验和 TLS 选择，分段用默认值，不从快照还原 Cookie、请求体或凭据 |
| Android/iOS `TaskActions.kt`、`TaskActions.swift` → mobile `session.rs::HostSession::redownload_task` | 确认绑定原会话；原生表单取**当前** `url`、文件名、目录、队列。桥接层只取一次 `caller` 完成投影、重下及必要的单建；原位返回旧 ID，重建返回单建回执中的 ID。iOS store 不开放 P2P 重下 |
| agent `assistant/tools/task_ops.rs::restart` | 助手也按已选任务逐项调用带标志的重下，取原始地址优先，另拼 `freshDownload:true` 的请求，**没有**上述投影步骤。沿用[助手确认边界](../README.md#ai-助手)，不能把一次删除确认用于另一条任务或另一轮重试 |

`daemon/service.rs` 从库读投影：`browserSource` 是来源信息而非重放许可；`nameExplicit:false` 才使重建名成为提示。`hlsHint` 针对原始地址，移动端按 `currentHlsUrl` 与实发 URL 是否相等裁决，旧端缺该字段才回退 `hlsHint`。投影与客户端任务快照不是同一次读取。三端重建均显式 `freshDownload:true`，不重跑分类路由；不是普通继续或缺失扫描自动建任务。

`daemon/actor.rs::{PendingRedownload,next_worker_event,run_actor}` 等待匹配代真正退役；`dm/host.rs::redownload` → `dm/coordinator/recovery.rs::{redownload,try_restart}` → `dm/recovery/restart.rs::inspect` 决策。**内部** `try_restart` 成功返回 `false` 只表示适用重建；**外部** `true` 则必须是允许重建且 `delete_task(id,true)` 已成功。`protocol/daemon.rs::TaskRestartFileOutcome` 把 `false` 和旧 `{ok:true}` 解作原位，只有布尔 `true` 才进入第二次 RPC；`{ok:false}`、异常形状、超时和丢应答都不能据以创建。未带标志的调用只接受原位，不支持时返回错误。

### 目标：F09 串起 F07、F10、F01 和 F04，各自提交

1. **先冻结意图。** M26 将「只许原位」与「允许删旧重建」分开，固定当前源或原始源的选择、命名意图、HLS 提示对应的源、目录、队列及本入口已有的请求选项。M12/M13 只等 `Status::restartable` 的 Completed/Failed 旧代；重复等待拒绝，同时到达先消化已到回执，辅助消息不算退役。等待中应答方已离开、超时或代次不符，不进入尚未授权的删改。回流后复核修订、真实布局、共享成员、排队、编辑、清盘、录制及发布占用；早先快照不能批准删除后来换过源的任务。
2. **原位优先。** 非 BT 完成项已确认缺失、主动清空或需保留共享主件/伴件时走下文 X63 专用复位；清盘未决先按 [X64](cleanup-control.md) 核实结案或由用户明确放弃并安全交还，不能以重下代为放弃。先按 M16 核对原请求仍可完整重放；已复位分支只续接，不再清零。提交后撤旧校验与重试、清速度历史，经 M14 交零基线，再准入和发快照。基线未交、拒写或排队失败只对账原 ID，不改走删除。
3. **先证可建，再准删。** 其余适用项（如有独占成品、普通失败项、可重建磁链）须再过 M16 的[重放规则](transport.md)、协议开关和 F01 准入预检。`blob:`/`data:`、无种子字节的 `torrent-file://` 哨兵、丢失必需输入、一次性授权耗尽都不能拼成 GET。`download_manager.rs::ReplayableRequest` 只驻内存，`dm/publication/artifact.rs::land` 完成时清掉；当前非空 `request_method` 不许替代单建。保留同进程明确授权且原事务仍全的适用原位操作，不扩展为跨进程重放。双轨、解析器或凭据依赖不能省成另一份请求；无法安全保留必需依据，先要求重获/重新捕获，不先删旧。
4. **交接不靠客户端存活。** 对能关联完整意图的调用，破坏前持久化独立于旧行级联的 `OpId`、主体、旧 ID/修订、已选分支、重建参数的受限引用与版本、授权范围及阶段。不得复制请求体、Cookie、签名地址或整份 DTO 到日志。M11 按 F10 逐件处置，删账、残留责任与「已删待建」同事务；M20 仅凭该阶段和仍有效的新建授权领取一次，按 F01 将新行、旧新 ID 对应和结果同事务提交，之后才交 M12。`freshDownload` 排除同 URL 去重和直接采用，不豁免冲突与 BT 重复检查。引用不等于新建，不从旧行自动继承 RSS、组、远程控制或文件权。
5. **兼容边界。** 现有分拆调用没有跨两次 RPC 的稳定关联。不得一面由宿主代建，一面仍回 `true` 让旧客户端再建；旧链只有收到明示许可的原调用方可按原意图发一次 `create`。缺键、缺查证能力或仅拿到旧式 ID 时，不承诺恰好一次，不靠同名任务认领。不能表达安全前提时先挡住破坏性分支；已发生的部分效果如实显示。新旧双方能区分由谁续办，且同一操作可核销后，才可切换续办责任。

| X16 中断点 | 重连、重开两次应观察到的结果 |
|---|---|
| ① 投影后、旧代未退或删除尚未确认 | 同时改名、换源、拔盘、断连；未授权不删。已动部分成员按 M11 留证，删除提交未知先查方向；旧行暂不可见不是 `true`，重启不续用用户删件许可 |
| ② 删账已提交，`true` 丢失或 `create` 未到达 | 明确显示旧项已删、新项未确认。只有原操作可证尚未建、输入和授权仍有效且已委托续办时才继续；否则等待用户重新提供输入或确认，不伪造旧行、不再删一次 |
| ③ 新建已发，提交或响应丢失 | 按原操作查新 ID、提交结果和准入位置；已建只补投影或未结准入，未决不再单建。对照旧 `{ok:true}`、明确拒绝及新任务随后被删，均不重复创建、发通知或把旧 checkpoint 写到新代 |

### X62、X63 · 同一 ID 不是同一下载，也不是同一套文件

**现状。** `dm/recovery/restart.rs::inspect` 按任务缺失位、清盘探测和复用路径判断；`db.rs::reset_missing_task_for_restart` 会清 `recording_outputs`、`task_artifacts`、音轨名和旧断点，`bind_missing_task_restart` 另交新名。仅主件消失时，清旧登记可能撤掉幸存分卷的唯一凭据；仅伴件消失时，只查主件又可能误选删旧重建。

**目标分支。** 对已完成项，W35 在实际复位或删旧前都要取 [W11 的全套交付判据](cleanup-control.md)，不要求扫描已更新列表。按原请求、原版本及用户选择决定一次：

| 已完成交付 | F09 决定 |
|---|---|
| 非 BT，已主动清空或全部证实缺失 | 符合重放条件才原位复位；不把后来同名出现的文件当成可覆盖物 |
| 非 BT，主件失而伴件在、主件在而必需伴件失、缺任一必需卷，或需保留共享件 | 展示缺件及保留范围，原位另下完整新副本，不补写幸存件、不走删旧；仅可选件缺失不冒充必需交付失败。不是离线失败轨续签，不借 X21/X51 拼接旧轨 |
| 非 BT，全部必需件在且无共享保护 | 仅有明确删旧重建授权才按 X16 继续；仅许原位则拒绝。仅可选件缺失时仍按原计划逐件验权 |
| BT 或其他自管布局 | 不按目录或普通缺失位复位；W09/W23 先核对成员、在途校验、搬移及做种。重检另走 F11，只有本就可重建、可重放且逐件处置授权完整才走 X16，不能借重下删未选件、用户原件或他人共享件 |
| 集合不完整、观察未知、清盘或旧效果未决、无法安全移交 | 不改任务、不断旧保护；先查证。旧端不能识别部分缺失、保留范围或条件复位时拒绝该分支，不能降级成 `recreateIfPresent` 或按 ID 先删 |

1. **先确定接手者。** W04 封闭发布、占名、共享增减、清盘、自动清理和编辑竞争；W06/W08/W10 按原交付修订证明幸存件、共享者、保留侧和依赖。W11 接收独立的**仅保留、无删除权**记录，键含原库、原 `TaskId` 和下载意图修订、复位 `OpId`、逐件 `MemberId`、原根/父目录、相对名、对象版本与保护关系；保持其他持有者的原权利，不把其授权转给重下。仍需解释或恢复的旧工作区、轨道和断点由各 owner 无损接住，不因复位变成可自动回收的垃圾。无独立归宿即拒绝。
2. **一次交接。** 原库按 A08 核对租约、原操作、任务/下载意图/交付/布局和观察修订、同代已退役、无冲突及完整键集。独立保留、原绑定退出本次任务、失效旧缺失候选、旧进度/检查点/校验复位、保留 ID 和合法请求、设置 `RestartPending` 及新副本意图、记录结果同事务完成。W04 只在确认后切换预订，旧保护没有空窗。幸存件从原库存储管理按旧意图独立可查，即使新任务又被删也不失效；只可按 [X41 保留件交还](cleanup-control.md) 另行无损交还，不走补删。新一套在实际命名和落位时逐件避让原件、别名及新占用；不采用、不覆盖、不沿用旧清理权。拒写保留旧交付；失答围住两侧，W18 重开先核原号和全部交接，未决不准入、不重复复位。取消或退出不能撤回已提交交接；后续仅按仍有效的准入意图续接，不能重放失效请求。
3. **同 ID 换意图（X62）。** W20 首建时建立持久的下载意图修订；上述原位复位在同一条件事务只推进一次。`TaskRevision`、`RunKey`、文件名和完成时间均不能替代；普通恢复、重试和 `RestartPending` 续接不推进。执行端按旧意图挡住旧云命令、被动清理、离线续签及迟到的绑定、票和回写，不能等 agent 知道后才失效。原云端创建证明、进度关联与离线资格不继承；W26 按 [A15 X62](projection.md) 对账旧关联，不把新进度回给旧云任务。旧命令先提交则复位必须重验、不得跨未结步骤；复位先提交则旧消息即使同 ID 也不能认领后继。缺分代能力不开放有歧义的跨端操作。

**同一 ID 上的 RSS 引用（X53、X62）。** `rss_items.task_id` 只提供任务导航，条目已派发的决定仍属原意图。复位不模拟删账、不清抑制、不把新意图标成 RSS 自动创建；W18 在复位事务保留原意图界线，W20 的关联证据不追写成新意图。无法区分版本时只展示可证历史，不能借回链把新进度、文件或控制交给旧主体。之后真正删账仍按当时的实际回链处理；若订阅已手动改绑另一项，旧任务删除不清新链。反向让引用提交晚于复位，按 X57/X66 重判，不能直接挂回旧候选。

**X63 对照。** 三卷录制分别移走主件、中卷，另测独立伴音缺失、幸存件已有第二引用。令转交写拒绝、复位提交应答丢失、命名前同名新物出现，重开两次后再删新任务。核对旧件内容、所有保护者、意图修订、原记录可查性与实际落位；拒写仍归旧任务，提交后保留集合只交一次，旧清理、扫描及远程回流均不能动新一代。

## X17 · 生成或导出种子、登记已有内容、挂载做种

### 现状：三个结果可以不同

GPUI `crates/downloads/src/pages/seed_local.rs` 与 Web `web/src/pages/downloads/dialogs/{SeedLocalDialog.tsx,seedLocal.ts}` 调 `daemon.task.seedLocal`。`protocol/daemon.rs::{DaemonSeedLocalParams,SeedLocalResultDto}` 的 `path` 是 **daemon 主机**上的内容路径，`torrentPath` 是现成种子输入，`torrentOutput` 是另一个输出，不是客户端保存路径。

| 分支 | 当前实效与风险点 |
|---|---|
| 无 `torrentPath` | `daemon/service.rs::{seed_local_build_options,seed_local}` → `bt_local_seed.rs::build_torrent` 在 actor 外生成；版本 v1/v2/hybrid、私有、分层 tracker、分片大小、Web 源、注释及 `source` 按原规则编码。`source` 改变 info hash。给了输出就先 `tokio::fs::write` 覆盖，再交 actor |
| `createOnly:true` | 必须有绝对 `torrentOutput`，不得带 `torrentPath`；写出后立即返回路径、空 `taskId`，不建档、不进会话。GPUI `seed_outcome` 考虑旧端仅回非空 ID；Web `seedLocalFeedback` 可直接用请求路径报已保存，不能据此证明旧端执行了只生成 |
| 有 `torrentPath` | 忽略生成选项，服务先检查普通文件及 32 MiB 上限再读；表单不带输出，但服务仍可收到同时带 `torrentOutput` 的请求，且先写出再验内容形态。`actor.rs::SeedLocal` → `plan_local_seed` 检查单文件同名同形或目录下非空清单；这不是 piece 校验 |
| 建档与挂载 | `dm/seeding.rs::create_local_seed` → `dm/coordinator/seeding.rs::create` → `dm/seeding/local.rs::persist_local` 查库中种子与磁链的 hash，再分步写完成行、目录标志、种子字节、进度、偏好和停止原因。先发布再 `resume`，其 `Some(false)` 也不是 `None`；拿到 ID 不证明正在上传。`dm/seeding/mount.rs` 异步校验，`bt_downloader.rs::readd_for_seeding` 以暂停态加入，现有 `AlreadyManaged` 也可返回句柄 |

### 目标：F13 交材料，F01 专用事务建档，F11 只接已提交的档

1. **读取与生成（M25/M04/M09）。** 先分清仅制作、制作并做种、现成种子做种、可选另存。核对构建、权限与主机绝对路径；需要做种才检查运行开关，不用「完成后自动做种」开关拦显式做种。无 BT 构建不能先写文件。只生成不能暗降为建任务：不能确认旧宿主支持该语义时不发有歧义的请求；旧回执有非空 ID 就核实实际建档，不据请求值宣告已保存或擅自补删。按 `OpId` 登记无父任务的作业，固定内容根、成员、版本、种子输入及输出前任；限量读同一句柄并校验实际总量，目录遍历、哈希和解析不占 actor。生成期间成员变化、输入输出同物/别名或输出被纳入待哈希清单，拒绝冲突，不改来源。
2. **输出（M06）。** 仅有 `torrentOutput` 才取得本次落位权。按 A09 私有写入、同步、验摘要，新增名无覆盖，约定覆盖也只替换被授权的前任并保留恢复证据。输出提交独立于建档，失败或不明先停在此步；成功后重复、建档失败或取消挂载都不撤回已交付的种子。只生成到此结束，不查重建档、不启 tracker、不计下载。输出成功后崩溃按落位凭据核实，不重新生成带另一创建时间的字节覆盖它。
3. **查重与建档（M20/M03）。** 在同一仲裁范围核对持久种子、磁链、会话和在途认领；兼容 v1、纯 v2、混合种子的会话键，能取得完整 v2 身份时一并核对，冲突或归属不明不接管。重复返回 `duplicate:true`、已有 ID/名称及实际写出路径，不改原行、限额、目录或句柄。新项按内容父目录、末段、目录标志、原始成员索引及来源证明，连同 `torrent-file://local`、种子字节、队列、总量与进度、`Completed`、初始 `UserStopped`、`unlimited` 四项不限、`superSeeding` 选择和操作结果一次提交；拒写任一项整笔回滚。**这是直接登记已有内容，不是一次下载完成**；不造接收量、下载回执或二次完成通知。
4. **挂载（M23/M15）。** 建档后另领绑定任务、布局修订、会话和 `JobKey` 的挂载权。生成种子仅对刚哈希的同一版本免复算；现成种子仅显式 `skipCheck` 才可跳过首次内容哈希，仍验类型、成员、长度、身份和授权。`skip_next_check` → `apply_task_options` 的一次性意图不得被另一作业消费；失败、取消、换物、换会话或重启即失效，不恢复成永久信任。先排队校验，仍属本项且完整才按容量转活跃或排队做种；`AlreadyManaged` 先验原持有人，不能登记或卸载他人句柄。校验失败保留完成档及停止原因，不补下载。暂停、删除、关停先撤销接管，等库内作业确实结束，再按原会话核销或结清上传和时长。
5. **来源与恢复（M11/M18）。** 用户已有内容、输入种子、独立导出件、库内元数据和引擎私有件分别记权。做种只授读取指定成员，不借库内初始化创建占位、截断、修补或递归删源；取消、失败、去重、移除记录及过期都不能带走用户原件。另有明确文件操作仍须逐件过 F08/F10。建档提交不明查同号，已建未挂只核对做种意图；不把初始停止项冒充上次活跃项。重启按原自动续种策略核对上次活跃/排队与用户停种，手动继续复用原 ID，绝不重制或补建第二行。

**另一路导出**：`dm/bt_tasks.rs::torrent_share` → `bt_local_seed.rs::torrent_share` → `daemon.task.torrentShare` 是按 BT 任务只读取分享材料，非 `seedLocal`。按原版本返回 `btih`/`btmh` 与 tracker；`includeTorrent` 且库有字节才带 `torrentB64`，纯磁链无字节不能伪造文件。GPUI `pages/task_torrent_share.rs` 在**客户端**选路径写盘；Web `model/actions.ts::exportTorrent` 交浏览器 Blob 下载。M27 对名称做安全化，区分取材、用户取消、实际写入与浏览器已接单，不把客户端路径当宿主写权；本机覆盖仍须核对目标，分享数据不写诊断或遥测。

**X17 反例**：同一目录生成中换入等长文件，输出硬链接回内容，读取现成种子时增长越限，均不得截源或继承免检。对照仅制作成功时零任务零会话；同 hash 并发两次只建一档，另一次只返回引用。分别在输出后、写种子字节被拒、建档提交未应答、首次挂载前后中断，重开两次对照输出摘要、完整任务行、来源清单、实际句柄、停种原因与上传账；校验时删除或切会话不能让迟到结果复活任务。

## X18 · 用已下载的 `.torrent` 成品另建 BT 任务

### 现状：源任务不是下载请求，也不是 RSS 条目

`protocol/method.rs::CAPABILITY_DAEMON_CREATE_FROM_TORRENT`（`daemon.createFromTorrent`）由 `daemon/runtime.rs::runtime_capabilities` 按初始化和 BT 构建声明，经 agent `daemon_client.rs`、`gateway.rs::session_hello` 转交。GPUI `pages/task_torrent_share.rs::on_create_from_torrent_selected`、Web `model/actions.ts::createFromTorrent` 和两端原生 `TaskActions` 检查能力及 `bt_enabled`；iOS 仅 full。调用 `daemon.task.createFromTorrent` **只传源 `taskId`**，不传路径、不上传文件。旧端无能力不降级为远程读路径。

`daemon/service.rs::create_from_torrent` 拒绝演示模式，读事件投影 → `daemon/torrent_import.rs::read_completed_torrent` 限量读取主机文件 → 再比完成、未缺失、文件名与目录 → `ActorOperation::CreateTask`。第二次仍是投影，不等于创建提交时复核源修订、队列和实物版本。`Created` 与 `ExistingTask` 都只回 `{taskId}`。`dm/creation/source.rs` 对嵌入字节不按 URL 去重；不能从 `torrent-file://local` 相同推出同一任务。

### 目标：F13 只读取证 → F01 建新行 → F05 选片 → F11 会话

1. M26 在实际提交主机复核身份、能力与可写性。M25 从持久来源固定旧 `TaskId/TaskRevision`、已交付成员、卷与父目录、叶名、版本、队列和目录；拒绝 BT 源、未完成、缺失、清盘/移动/替换未决、不是单个普通叶名或非 `.torrent`（忽略大小写）。校验祖先及打开句柄，拒绝链接、重解析点和换挂载；保留现有 **非空且 ≤ 4 MiB** 上限，最多读上限加一，与 X17 的 32 MiB 不混用。`bt_downloader.rs::valid_torrent_metainfo` 校验元信息且至少有一个非 padding 成员，另按 M09 验目标布局。
2. 从同一固定版本取得不可变字节及摘要。M04 保护读引用至交接；M20 在提交边界复核原绑定、版本、授权及当前 BT 准入，改名后改回、同名替换、重下或队列变化均不能沿用旧计划。源删除先成立则拒绝旧提案；新建先提交则新任务已独立持有字节，不因后删源或移走文件而失效。整个流程不移动、消费、重新标记源成品，也不把源的删件权交给新任务。
3. 沿用源目录和队列输入，走普通默认值解析；临时 URL 为 `torrent-file://<叶名>`，下载名留给 BT。`dm/creation/source/torrent.rs` 与 `db.rs::insert_new_tasks` 将新 ID、种子字节、初始选择和创建结果同事务提交。`unattended:false`、非 `freshDownload`，不继承捕获凭据、校验和、分类、RSS 关联或来源状态。仅新行发创建事实；按已有选择请求交互，无截止的选片不因断连自动全选，放弃按原规则暂停。后续发现重复由 `dm/resources/torrent/placeholder.rs` 与 `startup.rs` 对账本次占位项；不得动原 BT owner、源任务、其成员或绑定。仅回 ID 不证明首创，更不证明已开传。

**邻近入口不合并**：GPUI 打开/关联文件经 agent `gateway.rs::capture_submit_torrent_file` → `capture.rs::create_torrent`，静默与跳过选择受捕获策略约束；Web `dialogs/torrents.ts` 上传后给 `torrentBlobId`。移动端 `TorrentImport.kt/.swift` 经用户授权读文件，和 `api/aria2.rs` 的 `addTorrent` 一样可交 `request.torrentB64`。这些是 `daemon/service.rs::create_task` 的附件入口，不是成品读取。两种附件互斥；`daemon/blob_store.rs` 的 `read` 与 `consume` 分离，仅新建提交后清理，TTL 或清理失败不说明建档成败。目标按主体、类型、有效期与操作排他领取，防并发双读后双建；未决先对账，清理仅限本次私有 blob。F02 RSS 自有 `(sourceId,guid)` 和无人值守选择，不套到以上入口。

**X18 反例**：合法 `a.TORRENT` 只读一次，选片后独立下载；对照空文件、上限加一、HTML、全 padding、失去能力、读后换父目录或同长度替物，均无新行。创建排队期间先删源、提交后再删源分别验证两种方向；拒写 `torrent_files` 不留空壳。插入后丢应答（`rpcReplyLost` / `receiptLost`）只提示未确认并重同步，无键不盲发；重复占位清理中断、同 blob 并发提交及重开两次，对照源文件、两组任务身份、选择请求、实际会话和事件，不能重复发布或移除真正持有人。
