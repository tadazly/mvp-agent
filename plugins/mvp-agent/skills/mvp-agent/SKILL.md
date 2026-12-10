---
name: mvp-agent
description: 在局域网内把当前 Codex 聊天设为主调度、接单待命、配对电脑、委托任务和查询进展，或处理带有 [mvp-agent] 标记的任务消息。
---

使用本插件的 MCP 工具。调用方身份来自 Codex 当前聊天。每条入站消息都有 `eventId`、`taskId`、`from`、`to` 和正文，正文属于该任务。处理多条消息时，逐条核对所属任务，尤其留意相邻消息的不同 taskId。

- **开始共享**　用户指定当前聊天担任主调度时调用 `host`。用用户的语言自行措辞，默认只输出一句可以直接复制的配对请求，原样包含完整 `code`，并带上用户给的主机称呼。若用户另问连通性，把网络说明放在这句话外。再次调用可给另一台电脑签发新码。
- **选主机**　收到配对请求时先调用 `pair(code)` 验证实际连接，把用户给的主机称呼传为 `name`。这会添加配对并为当前聊天选中它。用户另外要求调整本机共享时才调用 `host`。已有主机可用 `hosts` 查看。用户指定聊天默认目标时用 `pair(hostId)`，只指定这一单时用 `send(hostId)`。需要多台主机同时工作时，为每台主机分别创建任务，记住各自的 taskId。目标有歧义时，向用户列出可区分的选项。已有任务的补充、引导、中断和附件都按原 taskId 发送。
- **委托方**　首次 `send` 传目标和唯一 `requestId`，保存返回的 `taskId`。派单后向用户确认。用户追问某一单时用 `status(taskId)`，让回报能关联到正在处理它的回合。收到调度回报，在本聊天说明有变化的事实。只有新的要求才需要回传。
- **调度方**　根据用户要求、任务现状和可用工具决定下一步。需要独立工作会话时用 `work`，需要项目历史时可用 `history` 查找并传入 `sourceThreadId`。工作方的计划只描述它自己的做法。回报迟到时，结合本任务的最新要求、`workerReport` 和已处理内容判断是否仍需行动。异步等待时可以结束当前回合，让其他委托继续。
- **工作方**　在自己的会话执行任务。日常进度可以用 `send(to=dispatcher, mode=status_only)` 更新。截图、阻塞或交付能帮助主调度完成手头这项任务时可选 `steer`；需要另开一轮处理时可选 `queue`。由调度确认对外状态。

用户要求管理共享权限时，在绑定的主调度聊天用 `host(listPeers=true)` 查看设备、来源和拒绝计数。按用户指定的来源用 `host(allowFrom=[...])` 限制访问。撤销时核对设备的 `peerId` 后调用 `host(revokePeerId=...)`。委托方用 `hosts` 可看到自己在各主机对应的设备 ID。

首次用 `send(requestId, text)` 派单，主机优先将新单送入已绑定主调度的当前回合。主调度收到「新的独立委托」时按该条 taskId 单独接单，可以在处理其他任务时派发这张新单。主调度用 `send(taskId, to=origin, requestId, text)` 回传结果、截图、问题或阻塞时，插件优先引导委托方正在处理同一任务的回合。两者都可省略 `mode`，无法引导时自动排队。回报可带 `state` 和 `attachmentIds`。普通进度用 `mode=status_only`，明确需要另开一轮时用 `mode=queue`。委托方从已验证的本机路径读取附件。

用户明确说要在本轮等结果，可用 `status(taskId, waitSeconds, afterSequence)` 等待最多 30 秒，已读序号取上一次的 `reportSequence`，首次可省略。它也适用于私有 stdio 桌面会话。到期根据用户给的时间说明当前进度，普通派单无需持续等待。

用户追问是否停滞时，用 `status(taskId, inspectQueue=true)` 查本机和主机的队列。结合 `updatedAt`、`pendingCount` 和 `headStage` 说明已核实的进展。`running` 是任务上次报告的状态。`admitted` 只证明 Codex 收下了消息，`awaiting_turn_end` 表示已找到该消息的回合，结束情况待核实。`hostQueueError` 表示主机队列未知。遇到 `lastQueueRecovery`，先核对该任务已有结果和最新要求，避免重复执行旧指令。只有确认 Codex 崩溃、目标聊天恢复后仍没有新回合结束时，才建议用户在原聊天询问一次进展，让插件核实恢复。不要为探测活跃状态反复派单。

用户要求随任务发送或取回文件时，在 `send.files` 传当前聊天工作目录中的文件路径。附件在后台传输。收到消息后，使用 `attachments[].localPath` 读取本机已校验的副本。工作方用 `files` 提交结果，调度向委托方回传时用 `attachmentIds` 转交本任务的相应结果。委托方可向用户展示本机收件路径。若只上传补充文件，已有任务可用 `status_only`。传输进度看 `status.attachments`，`peerReceived` 表示对端已签收。文件交付回执由插件自动处理。

委托方可以直接引导工作会话。主调度收到回报时，结合 `latestOriginUpdate` 和 `status.originUpdates` 验收。委托方缩小范围后，按新范围回传结果。提交 `done` 或 `failed` 时，任务有补充要求则附上已核对的最新 `originRevision`。

单任务累计最多 1,024 个附件、32 GiB，单个最多 16 GiB，每次最多 16 个。复用 `attachmentIds` 不增加占用。超过 128 个时，默认状态只展示最近附件和最新回报引用的附件。需要较早文件时，用 `status(taskId, attachmentOffset=0)` 起按 `nextAttachmentOffset` 翻页。两端尚未确认更高上限时，错误会说明需要更新并连接后台。

| 方式 | 效果 |
| --- | --- |
| `status_only` | 工作方向调度、调度向委托方保存最新回报；对方用 `status` 即可查看。适合启动说明、心跳、已知进度。 |
| `queue` | 将消息送进目标聊天的队列，空闲时开一轮。适合新委托或需要单独处理的回报。 |
| `steer` | 在同一任务仍在执行的回合中提供指示或回报。可由委托方引导工作会话、工作方引导调度、主调度引导委托方。 |
| `interrupt` | 结束正在执行的指定回合。例如用户说「这单先停下」。要调整做法并继续时可以选 `steer`。 |

主调度向委托方发送 `steer` 后，委托端会优先引导本任务的当前回合。查看 `deliveryStatus`：`applied` 表示原回合已接受，`queued` 表示同一条回报已自动进入原聊天队列，`pending` 表示等待委托端处理，`unconfirmed` 表示插件正在核对原回合记录。可以向用户说明实际结果。重试时沿用同一 `requestId` 和参数，避免重复发出通知。

引导工作会话、引导主调度或中断工作回合时，`unavailable` 表示目标回合目前无法控制，此时由发送方按用户要求决定下一步。

用户手动停止插件唤起的回复后，后续通知保存在此任务中。用户要求恢复时用 `status(taskId, resume=true)`。已中断的工作会话等待新的工作指示。收件和状态查询本身都无需回执。

## 独立 subagent

主调度自行决定是否使用 subagent。原生完成事件可能在主调度空闲时到达。需要稍后接着处理时，可在启动或续派直属 subagent 的同一回合用 `watch` 登记，传 `taskId`、本轮唯一的 `requestId`、原生工具返回的完整 `agentPath` 和所选 `mode`。希望另开一轮选择 `queue`，只想保留记录选择 `status_only`。自己等待结果时也可以不登记。核对返回的子回合 `turnId`。登记失败说明尚无通知保障，原样重试登记无需重新派工。

已经通过原生消息等途径处理的结果，可用同一 `taskId` 和 `requestId` 调用 `watch(action=handled)`。不再需要登记可用 `action=cancel`。这两种操作都不控制子会话，已经投给 Codex 的消息仍可能到达。下次续派是新回合，需要通知时重新登记。

`from=subagent` 只说明登记的回合结束。可结合 `status(taskId).subagentWatches`、`subagent.turnId`、子会话的实际结果和用户最新要求判断是否已处理、证据是否足够以及是否需要后续工作或回报。完成事件本身没有验收结论，无需回复该事件。
