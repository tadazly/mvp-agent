# MVP Agent

在局域网内把工作交给另一台电脑上的 Codex。多个委托聊天共用一个主调度，每个任务有自己的工作会话，进展、问题和结果回到发起委托的聊天。

## 安装

在 Codex 桌面端添加 [S Plugins](https://github.com/tadazly/s-plugins) 市场，选择 **MVP Agent** 并安装。也可以使用同一用户的 Codex CLI。

```sh
codex plugin marketplace add tadazly/s-plugins
codex plugin add mvp-agent@s-plugins
```

安装后新建聊天即可使用。后续可用 `codex plugin marketplace upgrade s-plugins` 更新。

## 使用

1. 在主机的工作目录中新建聊天，输入「把当前聊天设为主调度。」Agent 会给出一句含一次性短码的配对请求。
2. 将整句粘贴到委托电脑的 Codex 聊天。配对以设备为单位，同一设备上的其他聊天也能派单。
3. 在希望接收结果的聊天里输入「把这项工作交给已配对的主机，完成后在这里告诉我。」补充要求、查询进度和叫停都可以在原聊天进行。

| 工具 | 用途 |
| --- | --- |
| `host` | 绑定当前聊天为主调度、签发配对码或停止共享 |
| `pair` | 建立与主机的配对 |
| `send` | 创建委托、传达指示或回报结果 |
| `status` | 查询可见任务的状态，也可按请求恢复通知 |
| `history` | 在主调度授权的目录内查找相关历史聊天 |
| `work` | 创建工作会话，或从相关历史派生独立会话 |

发送方可以选择只记录进度、排队、引导当前回合或中断。实时操作核对任务和回合并返回实际结果。停止一轮回报后，该任务在这个聊天里的通知会暂停，其他任务继续。委托方修改要求后，调度需要按最新版本确认交付。

主机保存任务绑定和未送达消息。委托端断线后会重连，回报按任务投递。聊天忙碌时排队，已卸载的聊天可在重新打开后收件。

### 任务附件

例如「把这张设计稿交给主机，导出预览图后发回这里」。两端都需要支持附件。发送方在 `send.files` 中选择本聊天工作目录的文件。工作方收到本机路径，用相同方式提交输出，调度用 `attachmentIds` 将选定的文件转交原聊天。每次最多 16 个文件，单文件上限 16 GiB，每个任务最多 128 个文件、合计 32 GiB。

插件将发送内容保存为快照，通过已配对的 HTTPS 连接分段传输。断线后按接收端的偏移继续，核对大小与 SHA-256 后才提供本机路径。`status.attachments` 显示字节进度、`localReady` 和对端签收状态 `peerReceived`。收发的文件保存在插件数据目录中，按任务和附件分别存放。需要编辑时先复制到工作目录。

## 运行环境

发布包包含 Windows x64 和 macOS Apple Silicon 的原生程序。两端都需要已登录的 Codex、可执行的 Codex CLI 和彼此可达的局域网。MCP 调用使用 Codex 提供的聊天身份。其他客户端的清单用于市场兼容，聊天委托依赖 Codex App Server。

`MVP_AGENT_HOME` 可指定独立数据目录，默认位于用户配置目录。`MVP_AGENT_CODEX` 可指定 Codex CLI 的可执行文件。配对码有效期十分钟；设备凭据、证书和任务数据均保存在用户机器上。

## 开发与发布

```sh
go test ./...
go vet ./...
python scripts/plugin_kit.py sync
python scripts/plugin_kit.py check
```

源分支保存 Go 源码和插件清单。CI 在目标系统运行协议冒烟检查。Release 工作流按通过 CI 的源提交构建两个平台，将可执行文件写入版本标签并创建 GitHub Release。市场从该标签的 `plugins/mvp-agent` 目录安装。版本变化见 [CHANGELOG](CHANGELOG.md)。

## 许可

[MIT License](LICENSE)。
