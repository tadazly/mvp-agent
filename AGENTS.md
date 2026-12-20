# 维护约定

Go 源码和测试位于仓库根目录。可分发的插件位于 `plugins/mvp-agent/`。编辑 Codex 清单和技能后运行 `python scripts/plugin_kit.py sync`，生成市场和客户端清单。

提交前运行 `go test ./...`、`go vet ./...` 与 `python scripts/plugin_kit.py check`。发布使用经过 CI 检查的源提交。可执行文件仅随版本标签和 Release 分发。

每条 Commit 注释必须按 README「提交规范」以「任务：」「关联人：」「提交负责人：」三行结尾，注明需求、相关负责人和明确授权提交或推送的人。职务不明时只写姓名，缺少必要信息先确认。

文档使用简体中文。测试使用通用数据。用户的任务内容、设备信息和会话记录保存在各自的运行环境。
