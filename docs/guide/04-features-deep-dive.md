# 第 4 章：核心功能深解

> **阅读导引**：本章按子系统逐层拆解 **Hacos** 的内部机制、数据结构、状态机流转、安全隔离边界与关键常量阈值，并在文末对照当前已交付底座与路线图规划边界。

---

## 4.1 统一守护进程 `hacosd` 与桌面解耦生命周期

### 为什么必须由单一守护进程独占 SQLite WAL

本地 AI 工作台如果让桌面壳、CLI/TUI 与后台飞书轮询各自直接打开同一个 SQLite 文件，很快就会产生 `SQLITE_BUSY` 锁竞争、事件序列号分裂，以及关窗即杀断后台任务的体验事故。Hacos 将所有持久化写入、事件序号与连接生命周期收敛到无头守护进程 `hacosd`：

```mermaid
sequenceDiagram
    participant Desk as hacos-desktop (tao + wry)
    participant Daemon as hacosd (WAL 唯一写者)
    participant CLI as hacos / ratatui TUI
    Desk->>Daemon: 启动并读取 state/daemon.json
    alt daemon 已存活
        Desk->>Daemon: 秒级重附着（复用同 PID）
    else 未运行
        Desk->>Daemon: 拉起 detached hacosd 进程
    end
    Daemon-->>Desk: SSE /api/v1/events (单调 seq) + 5 组 UDS
    CLI->>Daemon: attach 附着同一守护进程与会话
    Desk--xDaemon: 用户关闭桌面窗口（桌面进程退出）
    Note over Daemon: hacosd 保持脱离存活，持续维护 IM 长连接、PTY 与进行中回合
```

- **套接字与目录边界**：`~/.hacos/desktop/` 锁定 `0700`，五组桌面 UDS（`control`/`im`/`browser`/`room`/`model`）与 `state/mesh.sock`、`state/daemon.json` 均锁定 `0600`。
- **PTY 脱离重连**：`runtime/pty-daemon` 维护受控上限的环形输出缓冲（初始容量封顶 `64 KiB`）与进程组句柄；桌面或终端刷新重连 `/api/v1/pty/{id}/ws` 后仍可补齐上下文输出。

---

## 4.2 L0–L5 结构化上下文、三重护栏与 R0–R5 风险谱系

`runtime/workspace-session` 与 `runtime/agent-engine` 不会把系统提示、团队规范与对话历史无序堆砌，而是按严格层级确定性装配：

| 层级 | 名称与来源 | 覆盖与裁剪铁律 |
|---|---|---|
| **L0** | 系统安全不变量与运行模式硬边界（如 `plan` 禁写、工作区隔离） | **最高优先级，绝不裁剪、绝不被下层放宽** |
| **L1** | 全局用户规则（`~/.agents/AGENTS.md`）与全局 Skill 摘要 | 仅可继续收紧策略，不得突破 L0 |
| **L2** | 云端团队/项目规则与仓内逐级 `AGENTS.md` | 同级冲突时以更严格的权限规则胜出 |
| **L3** | 当前会话角色与模式（5 种角色：`builder`/`planner`/`reviewer`/`analyst`/`coordinator`；CLI 3 种模式：`build`/`plan`/`review`） | 决定当轮可见工具子集 |
| **L4** | 即时上下文（选中代码段、12 类阅读器正文、协同浏览器摘要、IM 线程切片） | 超出窗口预算时按相关性裁剪 |
| **L5** | 回合对话历史与压缩摘要 Checkpoint | 优先裁剪或压缩；触发溢出守卫时仅保留有界头尾锚点 |

### 三重运行时护栏

- **`WorkspacePermissionGuard`**：对目标路径与符号链接做 `realpath` 穿透核验，阻断越出授权工作区及 `.git/`、`.env*`、私钥文件的访问；Linux 侧可叠加 Landlock（`sandbox-worker`），macOS 侧在 Seatbelt 规则中对 `WORKSPACE_GIT`（`.git`）显式施加不可写约束，并支持 `sandbox-exec/wasm` 沙箱。
- **`OutputSpillGuard`**：工具或命令输出超过输入/缓冲区阈值（如 `64 KiB`）时落盘保存，仅回传受控预览与文件锚点，避免单次巨量日志撑爆上下文窗口。
- **`LoopGuard`**：追踪同一工具连续重复失败调用并主动熔断，防止模型在权限拒绝或参数错误上无限空转。

### R0–R5 六级风险审批谱系

| 风险级别 | 典型操作 | 默认策略 |
|---|---|---|
| **R0** | 只读文件检索、目录查看、阅读器预览 | 免审批直接放行 |
| **R1** | 授权工作区内的常规源码编辑与受控补丁 | 按会话或模式策略放行（`plan` 模式硬拦截） |
| **R2** | 工作区内常规测试、构建与只读命令行 | 按会话策略放行或首次确认 |
| **R3** | 越出工作区的路径读写、macOS Computer Use 界面操控 | 强制人工显式审批 |
| **R4** | 对外发 IM 消息、Git 推送、触发外部 Webhook | 强制人工显式审批 |
| **R5** | 不可逆删除、高敏凭据/密钥读取与破坏性系统操作 | 强制拦截或最高级显式审批 |

---

## 4.3 飞书（Lark）双轨 IM、乐观写队列与零外发 Inline AI

1. **视觉与状态物理双轨**：左侧边栏与底层存储严格拆分为 `💬 真实 IM` 与 `⚡ 纯 AI 任务`，避免草稿推理流混入真实团队会话。
2. **富文本与动效表情保真**：通过 `ImMentionTarget` 区分人类成员、机器人与智能体；`ui/kit/src/lark-emoji/` 内置 **190 枚**本地矢量动效飞书表情（6 种肤色映射、1–3 枚无框大表情动效、`prefers-reduced-motion` 自动降级与 ZWJ Unicode 回退）；长消息按 `ui/app/src/im/policy.eli` 执行折叠策略。
3. **IM 异步乐观写队列（`channels/channel-lark/src/optimistic_queue.rs`）**：对发消息、撤回、会话绑定、静音/置顶、已读水位与表情回应执行按会话串行对账，弱网下 UI 即时响应且失败自动回滚：

```mermaid
stateDiagram-v2
    [*] --> OptimisticApplied: 用户触发 IM 动作（本地即时渲染）
    OptimisticApplied --> QueuedPerChat: 进入按会话串行写队列
    QueuedPerChat --> Reconciling: 调用飞书 OpenAPI / WS 通道
    Reconciling --> Committed: 远端确认（对齐真实 message_id / 水位）
    Reconciling --> RolledBack: 远端失败或权限拒绝（显式回滚并提示）
    Committed --> [*]
    RolledBack --> [*]
```

4. **物理零外发 Inline AI（`ui/app/src/im/inline-ai.elx`）**：
   - 状态持久化到物理独立的 `~/.hacos/desktop/inline-tasks.sqlite`，不与主会话表混存；
   - 不进入跨机协作分享链路；
   - 可用工具集硬剥离全部外发接口，只提供只读总结、翻译与 **`draft_reply`（回填用户草稿框）**，点击发送的权限 100% 留给人类。

---

## 4.4 12 类文件阅读器、协同浏览器与原生 macOS Computer Use

### 12 类 `ReaderKind` 内建只读器（`runtime/local-reader` + `ui/reader/`）

`runtime/local-reader` 在强制 `WorkspacePathGuard` 路径与符号链接边界内，精确分类并解析 12 种文件类型：

| 分组 | 精确 `ReaderKind` 枚举值 | 解析机制与内置上限 |
|---|---|---|
| **文本与开发** | `code`、`markdown`、`diff`、`json`、`csv`（含 TSV） | 默认每次切片返回 **`400` 行**（`DEFAULT_TEXT_SLICE_LIMIT`，`limit` 参数硬限 `[1, 5000]`）；`ui/reader/` 为 Markdown 额外渲染同仓相对链接直跳、Mermaid 图表与 KaTeX 公式，并支持 `PatchMark` 按行批注发回会话 |
| **办公与文档** | `pdf`、`docx`、`xlsx`、`pptx` | PDF 基于 `lopdf` 抽取；Office 三件套基于 `zip` 解包 XML 提取结构化正文并联动 AI 摘要与行动项清单 |
| **媒体与二进制** | `image`、`audio_video`、`binary_hex` | 通用单文件默认上限 **`16 MiB`**（`DEFAULT_MAX_FILE_BYTES`）；图片内联上限 **`2 MiB`**（`MAX_INLINE_IMAGE_BYTES`）；二进制 Hex 转储上限 **`2048` 字节**（`MAX_HEX_DUMP_BYTES`）；外部未知 URL scheme 一律拦截（`ReaderError::BlockedUrl`） |

### 协同浏览器与原生 macOS Computer Use

- **CDP 人机协同浏览器（`apps/hacos-desktop/src/cdp_browser.rs` + `browser.sock`）**：人类与 AI 共用同一组受控 Chromium 标签页与持久化状态，顶部控制条随时支持人类接管或暂停（`set_agent_paused`）。
- **Swift Accessibility Computer Use（`native/macos/HacosComputerUse.swift`）**：通过 macOS `AXUIElement` 可访问性树直接读取语义控件而非低效盲点像素；动作执行前校验焦点快照防误点，并物理过滤 `AXSecureTextField` 密码框与敏感系统授权对话框。

---

## 4.5 17 表 Control Mesh、`# Collab`、Shared Rooms、联邦与 PR 审查

### 17 表 Control Mesh（`fabric/control-mesh` + `mesh.sqlite`）

| 表分组 | SQLite 表清单（共 17 张） | 核心职责 |
|---|---|---|
| **连接与身份** | `im_connections`、`mesh_agents`、`mesh_edges` | 记录 IM 通道连接、本机/外部注册 Agent 及拓扑连线 |
| **订阅与规则** | `subscription_groups`、`subscriptions`、`session_rules`、`opening_templates`、`trigger_filters` | 维护带 `revision` 乐观锁的订阅规则、`1..64` 条递归谓词、无副作用 `Dry-Run` 与 2 套开场模板（`group-mention-helper`、`incident-triage`） |
| **投递与回执** | `reply_contexts`、`dispatch_contexts`、`deliveries`、`work_marks`、`im_events` | 追踪原连接原身份回发上下文、投递台账与跨接收方共享 `Working` 表情引用计数 |
| **合规与督工** | `recipient_policies`、`recipient_optouts`、`echo_index`、`session_supervisions` | 实施接收方策略/退订隔离、防回声去重与空闲会话督工 |

### 开放协作、联邦网关与隔离 PR 审查

- **人话优先的 5 行 `# Collab` 信封（`fabric/wire-protocol`）**：IM 群仅投递中文一句话结论 + 5 行 `MDP/1.1` 指针（`mdp`/`kind`/`ref`/`actor`/`state`/`url`）；详细过程、四级 ACL 与脱敏补丁留存 `hacos-hub`，客户端导出与 Hub 入库双侧独立执行密钥阻断（返回 `400`）与 `<local-home>` 路径脱敏。
- **Shared AI Rooms（`fabric/shared-rooms` + `room.sock`）**：支持跨机工作区协同，自动探测本机外部执行器（可通过 `HACOS_{CODEX,CLAUDE,PI,AGY}_BIN` 覆写），接收补丁时执行 `git apply --check` 预检。
- **Ed25519 联邦网关（`fabric/federation-hub`）**：节点间采用双向 Ed25519 规范签名 + ±60 秒重放窗口，严格隔离私聊与私有记忆。
- **隔离 PR 审查（`apps/hacos-review` + `review/pr-review`）**：零执行 PR 不可信代码，结合 GitHub App 拉取数据与本地 `--repo-dir` 只读差异生成带隐藏 HTML marker 的幂等 `COMMENT` 评审，并在 `apply-patch` 中硬校验 L1 上限（默认 `<= 8` 文件、`0` 删除文件）。

---

## 4.6 反向隧道、`PushCrypto v1` 与 Capacitor 7 移动端

- **WS 多路复用反向隧道（`fabric/tunnel-relay`）**：将本地 `hacosd` 安全映射到 `hacos-hub` 的 `/t/{route_id}/*` 前缀，配对码一次性兑换（重放返回 `409`、撤销立即返回 `410`）。
- **盲中继端到端推送加密（`PushCrypto v1`）**：桌面端通过 `X25519 ECDH + HKDF-SHA256 ("hacos-push-v1") + AES-256-GCM`（`AAD = notificationId`）加密消息体，中继无法读取明文；Android（Java）与 iOS（Swift CryptoKit）端本地解密并按 `notification_id` 与飞书提醒去重。
- **Capacitor 7 移动端（[`mobile/`](../../mobile/README.md)）**：复用 `ui/dist-mobile`，通过 `mobile/src/native-bridge.eli` 与 `HacosMobileBridge` 接入深链、Android `ACTION_SEND` 分享转草稿、单手底部审批栏 `MobileActionBar` 与自动重连。

---

## 4.7 `elide` 前端框架与单一 Schema 零漂移契约

```mermaid
flowchart LR
    Schema["server/schemas/\n单一权威契约源"] -->|"cargo --offline x codegen"| RustDTO["core/domain-proto/\nsrc/generated_api.rs"]
    Schema -->|"cargo --offline x codegen"| OpenAPI["docs/api/openapi.json"]
    Schema -->|"cargo --offline x codegen"| EliBridge["ui/bridge/generated/*.eli"]
    EliBridge --> UI["ui/app + ui/kit + ui/reader\n(Eliscript .eli/.elx + elide)"]
```

- **`ui/elide` 六包原语（独立 `0PL-1.0` 许可）**：纯 Eliscript 实现 `elide/core`（基于 `state-cell` 与持久化集合的 glitch-free 惰性信号图）、`elide/dom`（静态 `<template>` 整子树克隆 + LIS 最小移动 `<For>`）、`elide/compiler`（S 表达式与 `.elx` 混合模板编译器 + Source Map v3）、`elide/router`（嵌套路由 + `hacos://` 深链）、`elide/virtual`（动态测高虚拟列表）与 `elide/overlay`（原生 `<dialog>` + ARIA 焦点陷阱）。
- **纯栈门禁**：`cargo --offline x codegen-check` 强制校验三端生成产物零漂移；`tools/hacos-dev/src/verify.rs` 强制把全仓 JS 引导文件限制在 `hacos.manifest.toml` 白名单内（当前仅 3 个文件，硬上限 `<= 5` 文件 / `150 LOC`）。

---

## 4.8 当前底座能力与路线图边界对照

| 能力领域 | 当前仓库已交付底座 | 路线图演进项（详见 [docs/roadmap.md](../roadmap.md)） |
|---|---|---|
| 核心运行时、`hacosd`、CLI/TUI、原生桌面与 Eliscript UI | 已交付（单写者 WAL + 6 组 UDS + 12 类阅读器 + 9 种语言 + Swift CU） | Seatbelt/Landlock 策略自动归纳、Computer Use 截图兜底与回放、多任务分栏与看板 |
| 飞书 IM、乐观写队列、Inline AI、Control Mesh 与 Shared Rooms | 已交付（双轨物理隔离 + 乐观对账 + 17 表控制面 + GEPO 0.2） | `channel-{mail,wechat,web}` 完整通道适配、多端并发审批同步、Webhook DLQ |
| `hacos-hub`、Ed25519 联邦、`hacos-review` 与移动端隧道 | 已交付（`/t/{route_id}` 隧道 + `PushCrypto v1` + 只读 PR 审查） | 多用户团队服务器、Guest Mode 只读链接、生产 APNs/FCM/VAPID 发布密钥流水线 |
| Agent 集群 DAG 编排与一等 Workgroup（[设计 07](../design/07-agent-cluster-orchestration-and-workgroups.md)） | 架构规划完成（已有订阅组路由、广播认领与空闲督工底座） | `ClusterRun`/`TaskNode` DAG 状态机、worktree 互斥锁、Evaluator/Verdict 闭环与 Failover |
| 非 Git 办公协同工作流（[设计 10](../design/10-office-work-scenarios.md)） | 基础闭环已交付（非 Git 文件夹 + Office 解析与 AI 摘要/清单） | Office 导出与批注回写、飞书日历/Base 联动、团队共享 KB 检索索引 |
