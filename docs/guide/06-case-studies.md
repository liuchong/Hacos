# 第 6 章：经典技术案例剖析

> **阅读导引**：本章围绕 **Hacos** 演进过程中最关键的五个架构难点，统一沿着「现象与挑战 → 根因与机制拆解 → 设计权衡与架构解法 → 防线与验证方法」展开复盘，帮助维护者和架构师理解每条硬边界为何如此划定、何时绝不能妥协。

---

## 案例一：桌面端关窗不断连——单写者 SQLite WAL 与 `hacosd` 脱离机制

- **现象与挑战**：一次复杂的重构、全量测试或跨机协同往往持续数十分钟；期间用户会随手关闭桌面窗口，或同时在终端里用 `hacos` CLI/TUI 查看进度。如果桌面壳自己持有 SQLite 写连接、飞书 WebSocket 长连接与 PTY 进程组，关闭窗口就会强杀所有后台任务；若允许桌面、CLI 和后台服务各自直连 SQLite，又会立刻爆发 `SQLITE_BUSY` 与 SSE 事件序号乱序。
- **根因与机制拆解**：本质冲突在于把**短生命周期的视图进程（GUI / TUI）**与**长生命周期的状态与连接所有权**耦合进了同一个 OS 进程。
- **设计权衡与架构解法**：

| 备选方案 | 优点 | 致命短板 | Hacos 取舍 |
|---|---|---|---|
| 桌面进程内置数据库与连接 | 启动链条少一个进程 | 关窗即断任务，CLI 无法并发写库 | 否决 |
| 多进程共享 SQLite + 文件锁重试 | 架构看起来对称 | 高并发下 `SQLITE_BUSY` 频发，事件 seq 难以全局单调 | 否决 |
| **单一无头守护进程 `hacosd` 独占 WAL + 脱离存活** | 写入零锁争用、事件单调一致、多端热附着 | 需管理 `state/daemon.json` 与 UDS 权限 | **采用** |

  `hacos-desktop` 启动时先检查 `$HACOS_HOME/state/daemon.json`：已存活则秒级复用同 PID，未运行则以 detached 方式拉起 `hacosd`；用户关闭桌面窗口时默认不终止 `hacosd`，保持 IM 长连接、PTY 进程组与运行中会话持续存活。
- **防线与验证方法**：桌面端 crate 不允许直接打开业务 SQLite，所有界面请求统一经 `__HACOS_BRIDGE__` → 5 组桌面 UDS / HTTP+SSE 转发；[`apps/hacos-desktop/tests/desktop_daemon_detach.rs`](../../apps/hacos-desktop/tests/desktop_daemon_detach.rs) 端到端验证桌面退出后 `hacosd` 存活与二次附着行为。

---

## 案例二：在聊天软件里内嵌 AI，怎样物理杜绝“误发到全员群”

- **现象与挑战**：研发与运营在飞书长线程里阅读上下文时，非常需要 AI 就地总结、翻译和起草专业回复；但一旦模型“热心过度”自动调用发消息工具，或把本地私有日志粘贴进几十人的群聊，就会造成难以挽回的沟通与信息安全事故。
- **根因与机制拆解**：如果聊天内嵌 AI 复用了主工作台的会话表和工具注册表，仅在 System Prompt 里叮嘱“千万不要直接发送”属于纯软约束，无法在工具执行层对抗提示词注入或模型幻觉。
- **设计权衡与架构解法**：`ui/app/src/im/inline-ai.elx`（`ImInlineAiCardElx`）实施**物理三隔离**：
  1. **存储隔离**：单独落库 `~/.hacos/desktop/inline-tasks.sqlite`，与真实 IM/主工作台会话表彻底分库；
  2. **传播隔离**：Inline AI 上下文不进入 `# Collab`、Shared Rooms 或任何跨机同步通道；
  3. **工具集硬裁剪**：模型可用工具表在代码层直接剔除所有外发写接口，仅暴露只读上下文与 **`draft_reply`（填入草稿框）**。真正发送必须由人类点击并经 `channels/channel-lark/src/optimistic_queue.rs` 按会话串行入队。
- **防线与验证方法**：前端回归测试 `ui/app/tests/im.test.eli` 持续断言 Inline AI 零外发边界、独立存储与草稿回填逻辑；后端乐观队列对账与失败回滚在 `channels/channel-lark/tests/` 中覆盖。

---

## 案例三：群聊信噪比与防泄密兼得——5 行 `# Collab` 信封与双侧密钥阻断

- **现象与挑战**：把几百行 Git Diff、多轮工具输出和心跳状态直接发进飞书群会彻底淹没人类讨论；但如果让使用者手动复制粘贴补丁片段，又极易在无意间把本机绝对主目录路径或 `.env` 中的 API Key/私钥发到群里。
- **根因与机制拆解**：IM 群聊的强项是**高信噪比的结论通知与可点击跳转锚点**，而不是充当原始 Diff 与大日志的传输层；且安全脱敏绝不能只放在单边（客户端被旧版本绕过或代理直调 Hub 都会击穿单边校验）。
- **设计权衡与架构解法**：
  - **薄信封 + 富中枢分层**：飞书群只投递「一句人话结论 + 5 行 `# Collab`（`MDP/1.1`：`mdp`/`kind`/`ref`/`actor`/`state`/`url`）指针」；桌面 UI 将其渲染为交互式 `CollabMessageCardElx`，而普通飞书客户端依然能干净阅读 Markdown 摘要，完整过程、四级 ACL 与脱敏补丁留存 `hacos-hub`；
  - **双侧零信任阻断**：客户端导出端与 `hacos-hub` 接收端各自独立运行高危密钥正则（命中 `BEGIN PRIVATE KEY`、`sk-*`、`ghp_*`、`xoxb-*`、`AIza*`、JWT 等直接返回 `400` 拒收）并将本机宿主路径替换为中性占位 `<local-home>`。
- **防线与验证方法**：`core/domain-proto/src/redaction.rs`、`fabric/wire-protocol/src/lib.rs`、`fabric/collab-client/tests/`、`server/state-store/src/lib.rs` 与 `ui/app/tests/collab.test.eli` 均包含合成密钥与路径脱敏的双侧断言；同时 `tools/hacos-dev/src/verify.rs` 在 `check-prepush` 阶段阻止任何真实宿主路径混入源码。

---

## 案例四：Rust + Eliscript 跨语言零漂移、纯栈纪律与万行时间线稳定渲染

- **现象与挑战**：后端用 Rust 2024，前端和扩展用 Eliscript（`.eli`/`.elx`），同时还要对外提供 `docs/api/openapi.json`。手工维护三套 DTO 必然很快出现字段拼写漂移；随着工具链演进，仓库也容易不知不觉长出零散的 Python/TypeScript/JS 胶水脚本；而在长研发会话里，单条时间线可能堆积上万条日志与折叠卡片，全量挂 DOM 会立刻拖垮帧率。
- **根因与机制拆解**：跨语言漂移源于“多真源”，栈污染源于“缺乏自动门禁”，万行卡顿源于“DOM 节点数与历史消息数呈 $O(N)$ 线性耦合”。
- **设计权衡与架构解法**：
  1. **单一真源零漂移**：以 [`server/schemas/`](../../server/schemas/) 作为唯一权威源，由 `core/schema-codegen`（`cargo --offline x codegen`）一次性生成 `core/domain-proto/src/generated_api.rs`、[`docs/api/openapi.json`](../api/openapi.json) 与 `ui/bridge/generated/*.eli`，`codegen-check` 接入 `ci` 强门禁；
  2. **纯栈文件预算门禁**：`tools/hacos-dev/src/verify.rs` 遍历 `git ls-files`，硬拒绝 `.py`/`.ts`/`.tsx`/`.jsx` 与清单外 `.js`/`.mjs`/`.cjs`，并把 [`hacos.manifest.toml`](../../hacos.manifest.toml) 白名单内的引导脚本死锁在 `<= 5` 文件且 `<= 150 LOC`（当前仅 3 个文件）；
  3. **虚拟视口 + 静态模板整子树克隆**：`ui/elide/packages/dom` 跳过 Virtual DOM diff 直接克隆 `<template>` 静态子树并做细粒度信号更新，`ui/elide/packages/virtual` 将万行时间线压制在可视区加缓冲窗口的常数级 DOM 节点数内。
- **防线与验证方法**：`cargo --offline x ci` 强制跑完 `codegen-check`、`brand-assets-check`、`elide-build`、`lint`、`test-ui`（含万行虚拟列表 DOM 节点上限断言）与 `check-prepush-strict`。

---

## 案例五：外部 PR 零信任审查——不执行不可信代码的只读证据核验

- **现象与挑战**：开源仓库收到的外部 Pull Request 可能在 `build.rs`、`package.json` 脚本或测试夹具里植入恶意命令；如果 CI 直接签出 PR 并运行编译/测试再喂给审查 Agent，就面临供应链与凭据外泄风险。反之，如果只把几十行 diff hunk 喂给大模型，模型丢失仓库上下文又会产生大量误报。
- **根因与机制拆解**：安全失守源于“**不可信代码执行**”与“**高权限 GitHub App / 模型凭据**”共处同一进程边界。
- **设计权衡与架构解法**：`apps/hacos-review` 将代码审查收敛到纯只读工具集合（仅注册 `GixGitTool` 只读 Git 工具、单次工具输出上限 `16 KiB`），绝不触发外部构建或脚本执行：
  - 通过 GitHub App 私钥拉取 PR 元数据与变更文件，结合 `--repo-dir` 本地只读差异核验跨文件上下文（本地不可用时降级为空差异而非报错中断）；
  - 为 `ModelGateway` 叠加 `StreamGuard`（空闲 `30s` / 总时长 `180s` / 上限 `4096` 事件）、`CircuitBreaker`（`3` 次失败冷却 `30s`）与 `BudgetLimiter`（`200,000`）防止慢流或刷屏耗尽预算；
  - 审查结果写入 SQLite `FindingLedger` 去重，发布时使用 `COMMENT` + 隐藏 HTML marker 幂等对账并与 GitHub thread `isResolved` 对齐；
  - 补丁落地拆分到独立子命令 `hacos-review apply-patch`，默认强制 L1 上限（`--max-changed-files 8`、`--max-removed-files 0`、`--max-removed-share-percent 0`）。
- **防线与验证方法**：`review/pr-review/tests/pr_review_integration.rs` 验证只读差异分析、去重台账、幂等发布与 L1 补丁上限拒收逻辑。

下一步，请翻到[第 7 章：常见团队场景配方与故障排障手册](07-scenarios-and-troubleshooting.md)，直接拿走可复制配置和排障速查表。
