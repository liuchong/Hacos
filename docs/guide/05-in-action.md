# 第 5 章：Hacos in Action 实战演练

> **阅读导引**：本章用五个完整的端到端工作流，把前置环境、具体命令、预期输出、状态流转与产物验收串成闭环。每一节都可直接按步骤在本地或自托管环境复现。

---

## 5.1 Workspace & TUI in Action：从只读审阅到审批落盘

**适用场景**：在无 GUI 的终端或 SSH 环境中启动 `hacosd`，先以只读 `plan` 模式摸清仓库风险，再切换到 `build` 模式通过 `ratatui` TUI 审阅 Diff、交互审批并导出会话留档。

### 步骤 1：冷启预检并拉起守护进程

```sh
hacosd --check-init
# 预期输出：
# {"dbPath":".../.hacos/mesh.sqlite","service":"hacosd","status":"ready","templatesSeeded":2,"workspaceDbPath":".../.hacos/workspace.sqlite"}

hacosd --listen 127.0.0.1:4096
```

守护进程启动后会自动写入 `~/.hacos/state/daemon.json`（权限 `0600`），并同时监听 `http://127.0.0.1:4096`、`~/.hacos/state/mesh.sock` 以及 `~/.hacos/desktop/{control,im,browser,room,model}.sock`。

### 步骤 2：在只读 `plan` 模式下完成代码审阅

```sh
hacos session create --workspace /path/to/repo --title "Auth Audit" --role reviewer --mode plan
hacos run "梳理仓库中的鉴权中间件逻辑，列出所有可能绕过校验的边界路径" \
  --workspace /path/to/repo --role reviewer --mode plan
```

此时处于 `L0` 层强制只读模式：任何写文件或有副作用命令都会在工具分发前被硬拦截，不会污染工作区。

### 步骤 3：进入 `ratatui` TUI 执行修复、审批与导出

```sh
hacos tui
```

1. 按 `Shift+Tab` 切换至 `build` 模式，在底部输入框提交修复要求（`Enter` 提交，`Shift+Enter` 换行）；
2. 当触发 `R3+` 或受限命令审批弹窗时：按 `a` 批准单次、按 `s` 允许本会话（`allow_session`），或按 `d` / `Esc` 拒绝；
3. 按 `Ctrl+D` 展开右侧 Diff 预览面板逐行核对修改，必要时按 `Alt+Up` / `Alt+Down` 切换会话对照；
4. 按 `Ctrl+Q` 退出 TUI（后台 `hacosd` 继续保持运行），最后导出完整记录归档：

```sh
hacos session export <SESSION_ID> > auth-audit-transcript.json
```

---

## 5.2 Lark & Inline AI in Action：群聊现场起草且物理零外发

**适用场景**：团队在飞书技术群的某个故障楼层激烈讨论线上异常，你希望借助本地代码库快速排查并生成专业回复草稿，但要求绝对不能误触自动发送。

1. **在真实 IM 分栏锁定上下文**：打开 Hacos 桌面端，在左侧物理隔离的 `💬 真实 IM` 轨道进入目标飞书群聊；`channels/channel-lark` 自动对齐人类成员与机器人/智能体的 `ImMentionTarget` 映射及已读水位。
2. **唤起嵌入式 `Inline AI` 卡片**：选中话题楼内 1–3 条核心报错或截图引用注入 `ImInlineAiCardElx`。该任务的全部上下文与历史仅写入 `~/.hacos/desktop/inline-tasks.sqlite`，不会写入主工作台表，也不会进入任何跨机协作同步流。
3. **只写草稿、人工复核后再发**：Inline AI 结合本地仓库只读线索完成归因，仅能调用 `draft_reply` 将回复草稿写回输入框；你通读改妥措辞后手动点击发送，消息经 `channels/channel-lark/src/optimistic_queue.rs` 先本地乐观呈现，再按会话串行对账确认远端 `message_id`（失败则自动回滚并提示）。

---

## 5.3 Control Mesh & `# Collab` in Action：跨机多 Agent 脱敏交接

**适用场景**：一台跑全量集成测试的 Linux 构建机、一台工程师本地 Mac 和一个飞书研发群，需要通过自托管 `hacos-hub` 接力完成定位与补丁合入，且严禁在群里粘贴密钥或本机绝对路径。

### 步骤 1：拉起自托管 `hacos-hub`

```sh
export COLLAB_BIND_ADDR="127.0.0.1:8080"
export COLLAB_DB_PATH="/var/lib/hacos-hub/hacos-hub.db"
export COLLAB_BOOTSTRAP_TOKEN="replace-with-strong-random-token"
export COLLAB_PUBLIC_URL="https://collab.example.com"
hacos-hub
```

### 步骤 2：自发现 GEPO 0.2 目录并注册执行节点

```sh
# 1. 拉取 GEPO 0.2 根目录契约
curl -sS "https://collab.example.com/.well-known/gepo"

# 2. 注册 Linux CI 节点（180s 心跳租约，Hub 每 15s 自动扫描过期租约）
curl -sS -X POST "https://collab.example.com/actors/register" \
  -H "Authorization: Bearer $MEMBER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"actor_id":"linux-runner-1","kind":"agent","display_name":"Linux CI","provider":"codex","capabilities":["rust","e2e"],"state":"idle","heartbeat_ttl_sec":180}'
```

### 步骤 3：本地安全排队注入任务并投递 5 行 `# Collab` 补丁卡片

```sh
# 发现本机可用外部实例，并在忙碌时安全排队（不并发撞车）
hacos mesh discover
hacos mesh send --instance-id "<INSTANCE_ID>" --session-id "<SESSION_ID>" \
  --text "复现并修复 token 刷新边界用例" --busy-policy queue
```

在桌面端 `CollabDrawer` 的「任务交接」页导出 Git Diff 时，**客户端导出侧与 `hacos-hub` 入库侧**会双侧独立执行路径脱敏（替换为 `<local-home>`）与高危密钥正则扫描（命中 PEM/API Key/JWT 立即返回 `400` 拒收）。随后向飞书群仅发送「一句中文结论 + 5 行 `# Collab`（`MDP/1.1`）指针」；接手者在桌面端点击接受交接，本机自动运行 `git apply --check` 无冲突后落盘。

---

## 5.4 Mobile Tunnel & Office in Action：外网单手审批与非 Git 文档分析

**适用场景**：离开工位时用手机审批本机挂起的 `R3/R4` 权限请求；回到桌面后打开一个非 Git 办公文件夹分析 `.docx` 方案与 `.xlsx` 数据表。

### 步骤 1：在桌面机建立反向隧道并生成远程配对二维码

```sh
hacos tunnel run \
  --route dev-mac \
  --target http://127.0.0.1:4096 \
  --hub-url https://collab.example.com \
  --token "$TUNNEL_TOKEN"

# 另开终端生成包含 /t/dev-mac 路径的远程配对 URI 与 ASCII 二维码
hacos pair --remote --url https://collab.example.com/t/dev-mac
```

### 步骤 2：手机导入配对链接完成 `PushCrypto v1` 盲推送审批

1. 在 Capacitor 移动端粘贴 `hacos://pair?...` 配对链接并连接（通过 `/t/dev-mac/` 透明反代到本地 `hacosd`）；
2. 当本机会话触发高危审批时，推送载荷经 `X25519 + HKDF-SHA256 ("hacos-push-v1") + AES-256-GCM` 端到端加密后经中继送达手机，Android/iOS 原生层解包并按 `notification_id` 与飞书提醒去重；
3. 在移动端底部 `MobileActionBar` 单手点击「批准」或「拒绝」，本地会话立即恢复推进并同步清除待办红点。

### 步骤 3：非 Git 办公文件夹阅读与行动项提取

在桌面工作台直接打开普通办公目录（无需 `git init`），点击季度汇报 `.docx` 或指标表 `.xlsx`：`runtime/local-reader` 在 `16 MiB` 单文件上限与 `WorkspacePathGuard` 边界内解包 XML 渲染结构化正文，随后一键触发「AI 摘要 + 行动项提取」生成可勾选核对清单。

---

## 5.5 Isolated PR Review in Action：零执行只读审查与 L1 补丁落地

**适用场景**：为开源仓库的外部 PR 执行完全不运行 PR 不可信代码的自动审查，把去重发现记录到 SQLite 台账；确认修补方案后，在严格 L1 文件数量与零删除上限内应用补丁。

```sh
export GITHUB_APP_PRIVATE_KEY_PEM="$(cat github-app.pem)"
export REVIEW_MODEL_API_KEY="$MODEL_KEY"

# 1. 先执行干跑只读审查（不加 --publish 仅写去重台账，便于本地核验）
hacos-review review \
  --repo-dir /path/to/checkout \
  --owner acme --repo service \
  --pr-number 42 \
  --app-id 12345 --installation-id 67890 \
  --db-path ./review-state.sqlite \
  --model gpt-5

# 2. 确认发现质量后加上 --publish，以幂等 COMMENT + 隐藏 HTML marker 发布到 GitHub PR
hacos-review review \
  --repo-dir /path/to/checkout \
  --owner acme --repo service \
  --pr-number 42 \
  --app-id 12345 --installation-id 67890 \
  --db-path ./review-state.sqlite \
  --model gpt-5 \
  --publish

# 3. 如有审定后的修复补丁，按 L1 护栏验证并应用（最多改 8 文件、0 删除文件）
hacos-review apply-patch \
  --workspace /path/to/checkout \
  --patch-file ./fix.patch \
  --max-changed-files 8 \
  --max-removed-files 0 \
  --max-removed-share-percent 0
```

若补丁试图改动超过 `8` 个文件或删除任意受保护文件，`apply-patch` 会在写入磁盘前直接拒绝退出（非 `0` 状态码），避免大面积误删进入工作区。

想进一步理解这五条工作流背后为什么如此取舍，请继续阅读[第 6 章：经典技术案例剖析](06-case-studies.md)。
