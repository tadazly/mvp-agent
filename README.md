# MVP Agent

在局域网内把工作交给已配对电脑上的 Codex。每台主机的主调度可接收多台电脑的委托，每个任务有自己的工作会话，进展、问题和结果回到发起委托的聊天。

## 安装

在 Codex 桌面端添加 [S Plugins](https://github.com/tadazly/s-plugins) 市场，选择 **MVP Agent** 并安装。也可以使用同一用户的 Codex CLI。

```sh
codex plugin marketplace add tadazly/s-plugins
codex plugin add mvp-agent@s-plugins
```

安装后新建聊天即可使用。后续可用 `codex plugin marketplace upgrade s-plugins` 更新。

## 使用

1. 在主机的工作目录中新建聊天，输入「把当前聊天设为主调度。」Agent 会给出一句含一次性短码的配对请求。
2. 将整句粘贴到委托电脑的 Codex 聊天。配对保存在设备上，该主机成为当前聊天的默认目标。可以继续添加其他主机。
3. 在希望接收结果的聊天里输入「把这项工作交给已配对的主机，完成后在这里告诉我。」补充要求、查询进度和叫停都可以在原聊天进行。

只有一台主机时，新聊天可直接派单。有多台时可以说「这个聊天以后默认用工作站」，或只指定一次「这张图交给笔记本处理」。已有任务始终由接单的主机继续处理，切换默认主机后仍在原聊天收件。升级时会沿用原有配对和任务归属。

| 工具 | 用途 |
| --- | --- |
| `host` | 绑定主调度、签发配对码、管理来源与设备、停止共享 |
| `hosts` | 列出已配对主机及当前聊天的默认目标 |
| `pair` | 用配对码添加主机，或为当前聊天选择已有主机 |
| `send` | 创建委托、传达指示或回报结果 |
| `status` | 查询可见任务的状态，也可按请求恢复通知 |
| `history` | 在主调度授权的目录内查找相关历史聊天 |
| `work` | 创建工作会话，或从相关历史派生独立会话 |
| `watch` | 主调度按需登记直属 subagent 的单轮完成通知、标记已处理或取消 |

发送方可以选择只记录进度、排队、引导当前回合或中断。实时操作核对任务和回合并返回实际结果。停止一轮回报后，该任务在这个聊天里的通知会暂停，其他任务继续。委托方修改要求后，调度需要按最新版本确认交付。

`send` 统一默认优先 `steer` 已绑定目标聊天的当前回合。聊天空闲、活动回合不可访问或 Codex 明确拒绝引导时，同一条消息自动转为排队投递。显式 `queue` 让消息另开一轮。发起新委托时省略 `taskId`，后续消息使用返回的 `taskId`。主调度的普通消息默认回报委托方，委托方和工作方的普通消息默认发往主调度，给工作会话发指示时加 `to=worker`。

跨电脑的指示先持久保存到发件队列，返回 `deliveryStatus=submitted`。接收端保存后尝试实时投递，离线期间的消息会在重连后继续处理。附件在目标电脑完成校验后才交给聊天。旧主机沿用其已有投递能力，升级前已接收请求的重试会复用原回执。

发单、追加、加急或返工通常省略 mode。只有用户明确要求排队或另开一轮才用 queue。原生回执不明确时（`unconfirmed`）插件核对原回合，重试沿用同一 `requestId` 和参数。

### 重要回报和断连排查

工作方回报主调度、主调度回报委托方时，普通进度可用 `mode=status_only, reportKind=progress`。完成或可验收、提交或推送、阻塞、需要确认时立即省略 mode 主动通知，`reportKind` 分别为 `completed`、`submitted`、`blocked`、`needs_input`。即使任务仍在 running，也要按实际内容标注。工作方只传类型，主调度可另传任务状态。

重要类型以及 `state=done/failed/needs_input/paused` 误用静默会自动转为 steer。未标类型时会识别常见交付措辞，无法覆盖全部自然语言。仅用户明确要求本次静默才同时传 `mode=status_only, silentByRequest=true`。旧请求重试沿用原结果，手动停止的聊天继续尊重原有暂停设置。

主调度发送后查 `reportDelivery`，或用 `status(taskId)` 的 `reportDeliveries` 查看最近 16 条主动回报。按 `reportSequence` 和 `eventId` 区分各条回报。静默进度和附件签收不会替代聊天接收回执。

| stage | 能确认的事实 |
| --- | --- |
| pending | 发件端已保存 |
| received | 委托端插件已保存，等待引导结果 |
| queued | 已选择排队路径，尚无原生接收证据 |
| legacy_queued | 旧版委托端仅确认接收，无法核实后续投递 |
| unconfirmed | 正在核实原回合，不能重复投递 |
| delayed | 委托端尝试排队时遇到错误，保留原消息重试 |
| admitted / applied | Codex 已收下排队消息或当前回合已接受引导，用户是否已读仍未知 |

两端都升级并重启后台后，新回报支持跨机接收确认。等待确认超过 60 秒会在主调度产生投递告警，已暂停的回报除外。告警不改变任务结论。先核对最新回执，避免重复派单。旧版回执无法追溯补齐。

1. `not_loaded` 或 `idle` 表示这个连接没有可引导的活动回合，可等待排队回执。`disconnected` 表示委托端插件与本机 Codex App Server 断开。优先排查委托电脑。
2. 在委托端运行 `mvp-agent service status`，检查 `reportReceipts`、`recentErrors` 和 `codexRuntime`。这是后台所用 CLI 的路径和连接快照。`not_started` 表示尚未建立连接，`busy` 可稍后再查。`cli_missing`、`start_failed`、`initialize_failed` 分别表示找不到程序、启动失败、初始化失败。
3. 在相同用户环境中用该路径运行 `codex --version` 和 `codex app-server --help`，核对能启动并支持 `--stdio`。若选错程序，在后台启动环境用 `MVP_AGENT_CODEX` 指定可用的 Codex CLI 绝对路径。确认工作已交接后运行 `mvp-agent service stop`，再在原聊天调用 `hosts` 启动后台。若更新过桌面程序或修改了启动环境，先完整退出再打开 Codex。
4. 原聊天用 `status(taskId, inspectQueue=true)` 检查 `localQueue.origin`。连接恢复后由插件重试，核对主调度端是否达到 `admitted` 或 `applied`。无需删除任务数据或重新配对。

后台独立监测自己启动的 Codex App Server。子进程退出时，即使其他进程仍持有管道，后台也会断开旧连接。下次请求或队列重试时自动启动新进程。可在 `service status` 中通过 `codexRuntime.pid` 核对新进程，通过 `recentErrors` 查看异常退出记录。重连不会重放结果未知的 RPC。已中断的工作回合仍需主调度核对进度后续派。

### 专职调度

在已共享的主会话调用 `host(dispatchMode="worker_required")`，单独切换不会签发配对码。该模式保存在主机，使用 `manual` 可恢复手动决定。每个执行类任务先查 `status(taskId)`，核对来源、已有执行者、最新补充和文件冲突，再调用 `work(taskId, text, originRevision)`。主调度完成分派即可结束本轮，等待工作会话回报。已有绑定用 `send(to="worker")` 续派。未绑定时插件拒绝回报 running 和执行结果 done。纯问候、查询等无需执行的答复用 `coordinationOnly=true` 回报 done。这个策略约束派工和回报，不会禁用聊天中的其他工具。

结单时按最新 originRevision 核对委托要求。也可单独用 `status(taskId, reviewedRevision)` 确认已处理到的版本。已确认的自动排队文字补充仅在尚未尝试投递时跳过，保留原始历史、附件、显式 queue、已进 Codex 及回执待核实的消息。

CLI 调度端可先运行 `codex app-server daemon start`，再用 `codex resume --remote unix:// <会话ID>` 连接同一个本机运行时。避免同时打开同一会话。`mvp-agent service status` 的 dispatcherRuntime 显示控制连接上的会话状态。owner_unreachable 表示控制连接不可用，notLoaded 表示该服务未加载此会话，idle 表示当前空闲。recentErrors 仅列最近一小时内的错误。

使用独立的本机 App Server 时，先把 `MVP_AGENT_CODEX_SOCKET` 设为当前用户私有目录中的专用套接字绝对路径。在两个终端分别使用 `codex app-server --listen unix://<绝对路径>` 和 `codex resume --remote unix://<同一绝对路径> <会话ID>`，并确保插件后台启动时继承该变量。切换前先完成工作交接并停止旧后台。

### MVP Agent 插件的提交规范

每条 Commit 注释的最后三行依次填写任务、关联人和提交负责人。标题、正文和其他说明都放在这三行之前。

```text
修复购买确认框重复打开的问题

任务：礼包优化
关联人：策划张三、后台李四、测试王五、赵六
提交负责人：陈七
```

任务可写策划案名称或具体需求简述。关联人写任务相关负责人，职务未知时只写姓名。提交负责人是明确允许本次提交或推送的人。信息不足时先确认，不能根据 Git 作者或设备名称猜测。只允许提交时不得推送。

接单机后台在新委托、派工和补充指示中附带规则，适用于手动调度和独立派工。只在接单机提交时，升级该机插件并重启其后台即可，委托端无需同步升级。已送达的消息不会改写。规则由 Agent 执行，插件不安装 Git 或 SVN 钩子。

### 让独立工作会话沿用主调度权限

默认沿用 Codex 的工作会话设置。主机用户明确授权后，在启动插件后台的环境中设置 `MVP_AGENT_INHERIT_PERMISSIONS_FROM=<已绑定的主调度会话ID>`。该主会话需要通过上面的共享 App Server 运行。先交接在途工作，再重启后台。用 `mvp-agent service status` 检查 `workerPermissions`，开启后显示 `inherit`，未开启显示 `default`，主调度不匹配显示 `mismatch`。移除变量并重启后台即可停止继承。配对端不能在任务参数中设置权限。

启用后，创建、从历史分支创建、冷恢复和向空闲工作会话续派前，插件读取主调度的当前权限配置、审批策略和审批方式，并核对 Codex 返回的有效沙箱。读取失败、会话不匹配或权限不一致时停止本次派工或保留待投递消息。运行中的引导不会修改当前回合权限。需要立即切换时，先安全中断对应工作回合，再给原工作会话发送接续指令。

**主调度为 Full Access 时，所有独立工作会话都能以该系统用户的权限访问本机文件和网络。** 只对可信的配对设备启用。授权工作目录用于选择项目，无法限制 Full Access 下的文件访问。插件不会代替用户批准交互请求。

### 桌面端转接实验

桌面聊天使用私有 stdio 时，独立工作会话可以正常创建。插件后台能读取历史和提交队列，但只有持有当前回合的 App Server 能直接执行 `turn/steer`。另起一个空的 daemon 无法接管已打开的聊天。

仓库提供可选的本地转接程序。已在 Windows 官方桌面程序的独立窗口上使用真实模型测试同回合引导、独立派工和权限继承。验证通过 App Server 和会话记录完成，未测试界面点击或以后版本的兼容性。正式插件默认不启用。正在运行的私有 stdio 会话需要退出后重新启动。

- 将同一份构建文件复制为 `mvp-codex-desktop.exe`，通过桌面启动环境的 `CODEX_CLI_PATH` 选择它。转接程序保留桌面的 stdio 协议，原版 Codex 使用本机用户专用的 `CODEX_HOME/mvp-desktop/owner.sock`。Windows 打包应用可能重定向 AppData，路径长度要按重定向后的位置计算。优先使用用户目录下的短路径。
- Windows 默认配置下，转接程序从启动它的官方 Store 应用目录定位配套 CLI。独立配置需在其启动进程中单独指定 `MVP_AGENT_DESKTOP_CLI` 指向原始 Codex。转接不开放 TCP 监听，不记录消息正文，不自动审批。同一用户下能访问控制套接字的进程可以控制会话。请勿覆盖原版程序或把转接程序放进项目目录。
- 仅当本机用户授权权限继承时，才在默认配置的转接程序旁放置同版本 `mvp-agent.exe` 和本地 `mvp-desktop.json`。其中 `agentHome` 指向已有 MVP 数据目录，`dispatcherThreadId` 指定唯一授权聊天。后台会在桌面启动时检查运行状态并按需启动。可选的 `restoreDispatcher: true` 仅在绑定匹配、聊天未载入且原生队列为空时尝试恢复订阅，不提交新输入。更换主调度后必须重新授权。
- 已运行的后台不会自动获得新进程的环境变量。切换后用 `mvp-agent service status` 核对 `dispatcherRuntime` 和 `workerPermissions`。回退时恢复原 `CODEX_CLI_PATH`、停止转接使用的后台并重启桌面。请保留原始配对数据。

协议复验使用临时用户目录、本机回环配对、真实的 Codex App Server 和模拟模型。参数依次为当前源码构建的 MVP Agent 和需测试的 Codex 可执行文件。测试检查同回合投递、正文去重、独立派工、权限、重复派工、执行方引导与空闲状态，并模拟委托端 CLI 启动失败，恢复后核对完成回报仅入队一次。末尾追加 `--wait-alert` 会额外等待约一分钟，检查主调度是否收到告警。测试不启动桌面 GUI。

```powershell
go build -trimpath -o .\dist\mvp-agent.exe .
python scripts/smoke_desktop.py .\dist\mvp-agent.exe (Get-Command codex.exe).Source
```

### 核对实际送达

`status(taskId, inspectQueue=true)` 的 hostQueue 在新版主机上包含 workerBound 和最近 16 条委托指示 recentDeliveries。按 originRevision 核对 requestedMode、stage 和 reason。pending 仍在主机等待，admitted 已进入 Codex 队列，applied 已引导，reviewed 表示已确认处理并跳过通知。旧主机没有这些字段时保持未知。

发件端遇到 HTTP 400 或明确的工作会话未绑定拒绝时，会隔离该消息并放行后续消息。查看 `status(taskId).rejectedMessages` 核对 requestId，原样重试返回 rejected。若原因是 worker_unbound，先核对最新进展，需要再次发给调度时使用新的 requestId。断网、限流和服务故障继续重试。旧版配对无需重建，发件队列修复在发件电脑升级后生效。

工作方和主调度可以在 `send` 中附上单行 `summary`，把结论和待办直接交给接收 Agent，完整记录放在 `text`。简短回报只填 `text` 即可。聊天中显示来源、任务前缀、回报编号和摘要。接收 Agent 可直接答复，只有需要原文或附件时才用 `status(reportRef="#编号")` 读取对应消息。在原聊天里也可以把这个编号作为 `taskId` 继续操作。每条已投递回报的详情按接收聊天保存在本机插件数据目录的 `reports/` 下。

委托端支持 Codex 默认的本机 App Server 控制套接字。使用自定义套接字时，可在委托端后台的环境中将 `MVP_AGENT_CODEX_SOCKET` 设为其绝对路径。只通过私有 stdio 运行的桌面聊天无法从其他进程调用原生引导。

用户希望在本轮等回报时，委托聊天可用 `status(taskId, waitSeconds=30, afterSequence=已读序号)`。即使桌面使用私有 stdio，新回报和已校验的附件也能通过这次查询返回。发送方提供摘要时，等待结果的 `lastMessage` 直接给出摘要，`lastReportRef` 可用于查该条原文。到期返回当前进展。一般派单可以直接结束本轮。

### 独立回合完成通知

主调度可以自行等待 subagent，也可以在启动或续派它的同一回合调用 `watch`。登记时指定 `taskId`、本轮唯一的 `requestId`、Codex 返回的 `agentPath` 和 `mode`。插件通过本机 Codex 的生命周期记录核实直属关系和具体子回合。同一子回合只能绑定一个任务，同一请求重试会返回原登记。无登记时不会扫描其他聊天。记录缺失、版本不支持或无法确定归属时，登记会报错。同一回合多次调用同一路径时，还需明确 `expectedTurnId`。

- `queue` 在登记的主调度回合和子回合都结束后，给原主调度排队一条完成事件。手动暂停期间保留待投递消息。中断登记回合或子回合不会唤醒主调度。
- `status_only` 仅在主机上记录子回合状态。
- 主调度可用 `status(taskId)` 查看 `subagentWatches`。用同一 `taskId` 和 `requestId` 调用 `watch(action=handled)` 或 `watch(action=cancel)` 可以停止提醒，不会中断子会话。已经尝试送入 Codex 的消息可能仍会到达。

通知只带任务和回合标识，没有结果正文。登记与待投递消息可跨后台重启保留。`watching` 表示仍在等待结束证据，`completed` 表示已观察到子回合结束。是否通过、是否继续以及是否回报都由 Agent 决定。任务结束、设备撤权或更换主调度后，旧登记不会转给其他聊天。

### 回报积压与崩溃恢复

`running` 记录任务上次上报的状态。要核实排队进展，用 `status(taskId, inspectQueue=true)` 单独查询。结果包含本机的 `localQueue`。委托聊天还会通过原配对连接读取 `hostQueue`。主机离线、尚未接单或版本不支持时，`hostQueueError` 表示远端情况未知。普通查询不访问远端。

快照按目标列出本任务尚未确认结束的排队消息数 `pendingCount`、队首消息 ID、发送时间和投递阶段 `headStage`。排队消息进入回合后仍计入数量。引导和网络传输单独处理。

| 阶段 | 已核实的情况 |
| --- | --- |
| `pending` / `waiting_files` / `paused` | 等待投递、附件校验或恢复通知 |
| `attempted` / `admitted` | 已尝试投递或 Codex 已收下消息 |
| `awaiting_turn_end` | 消息已进入回合，尚未核实回合结束 |

如果 Codex 崩溃后漏写结束记录，插件会核对原消息及同一聊天的回合记录。确认该聊天随后开始并完成了另一个回合，插件才会放行后续消息，并用 `lastQueueRecovery` 标记结果待核实的原消息。原消息不会重发，任务状态保持不变。若崩溃后还没有新回合结束，可在原聊天询问一次进展。手动停止仍会暂停该任务的通知，由用户决定何时恢复。

Codex 桌面端和插件后台运行时，排队回报可在原聊天未选中、窗口最小化时自动开始下一轮。当前回合仍在运行时会先等待它结束。手动停止后已暂停的任务，可在原聊天明确恢复通知。

### 任务附件

例如「把这张设计稿交给主机，导出预览图后发回这里」。两端都需要支持附件。发送方在 `send.files` 中选择本聊天工作目录的文件。工作方收到本机路径，用相同方式提交输出，调度用 `attachmentIds` 将选定的文件转交原聊天。每次最多 16 个文件，单文件上限 16 GiB，每个任务最多 1,024 个附件、合计 32 GiB。转发已有的附件 ID 不重复占额度。跨电脑共享超过 128 个附件前，两端后台需连通并确认都支持更高的上限。

`status(taskId)` 用 `attachmentCount` 和 `attachmentBytes` 表示本端登记的累计数量和字节数。超过 128 个时，默认只列出最新的 16 个以及最近工作回报和调度回报引用的附件。完整列表可通过 `status(taskId, attachmentOffset=0)` 按登记顺序读取，每页最多 16 个。继续传返回的 `nextAttachmentOffset`，直到该字段消失。

插件将发送内容保存为快照，通过已配对的 HTTPS 连接分段传输。断线后按接收端的偏移继续，核对大小与 SHA-256 后才提供本机路径。`status.attachments` 显示字节进度、`localReady` 和对端签收状态 `peerReceived`。收发的文件保存在插件数据目录中，按任务和附件分别存放。需要编辑时先复制到工作目录。

### 共享与访问权限

任务正文、回报和附件在电脑间通过 TLS 1.3 传输。配对时，一次性随机密钥用于核验主机证书，后续连接固定校验证书指纹。每台委托设备有独立的主机凭据。插件在本机使用回环 HTTP 和随机令牌与后台通信。任务、附件和设备凭据保存在当前用户的数据目录，磁盘保护取决于系统账户权限和磁盘加密设置。

开启共享会在选定的私网或回环地址监听一个 TCP 端口。同网段的设备可能发现它。已知委托电脑的地址时，可以在主调度聊天说「只允许这两台电脑连接」，并给出 IP。主调度可用 `host(allowFrom=[...])` 指定 IP 或私网 CIDR，立即断开范围外的连接。空数组恢复默认的私网及回环来源。使用隧道时填写主机实际看到的来源地址。插件在 TLS 握手前限制并发连接和未经认证的新连接，已认证的附件流按原分段大小传输。

在主调度聊天说「列出已配对设备」可查看设备 ID、配对时观察到的来源和本次监听期间的拒绝计数。委托方可在 `hosts` 中核对自己对应的 `peerId`，旧记录可能没有来源地址。主调度可用 `host(revokePeerId=...)` 永久撤销这个设备对本主机的凭据，立即断开其连接。其他设备继续工作。已派出的本地工作需要停止时，可在主机上另行中断。应只向可信设备分享配对码，并为执行工作的系统账户配置所需的最小权限。

重新授权已撤销设备时，双方先升级到支持撤销后换发凭据的版本。主机撤销后再签发新码，委托端正常调用 `pair(code)`。客户端在主机确认旧凭据已撤销后，为这台主机生成新凭据和 peerId。旧凭据保持失效，旧任务不自动继承。无需重置设备密钥或其他主机的配对。

## 运行环境

发布包包含 Windows x64 和 macOS Apple Silicon 的原生程序。两端都需要已登录的 Codex、可执行的 Codex CLI 和彼此可达的局域网。MCP 调用使用 Codex 提供的聊天身份。其他客户端的清单用于市场兼容，聊天委托依赖 Codex App Server。

macOS 后台由当前用户的 launchd 按需启动。断开 SSH 或关闭发起聊天后，后台可继续收发任务。升级后若 `mvp-agent service status` 仍显示 0.7.1 或更早版本，等在途任务完成后运行 `mvp-agent service stop`。在 Codex 中查询已配对的主机即可启动新版并沿用原配对。

`MVP_AGENT_HOME` 可指定独立数据目录，默认位于用户配置目录。`MVP_AGENT_CODEX` 可指定 Codex CLI 的可执行文件。配对码有效期十分钟；设备凭据、证书和任务数据均保存在用户机器上。

## 开发与发布

```sh
go test ./...
go vet ./...
python scripts/plugin_kit.py sync
python scripts/plugin_kit.py check
```

源分支保存 Go 源码和插件清单。CI 执行测试、漏洞检查和原生协议冒烟检查。Release 从同一源提交通过的 CI 运行中提取两个平台的文件，写入版本标签并创建 GitHub Release。市场从该标签的 `plugins/mvp-agent` 目录安装。版本变化见 [CHANGELOG](CHANGELOG.md)。

Apple Silicon 托管运行器容量不足时，可手动用 `macos-15-intel` 运行 CI。在 Apple Silicon 上用 `python scripts/smoke.py <文件路径>` 检查该次 CI 的 `darwin-arm64-cross` 文件，再向 Release 传入该次 `ci_run` 和文件的 `macos_sha256`。Release 会复核散列。

## 许可

[MIT License](LICENSE)。
