# Hacos 文档与设计体系总索引

本目录汇总 **Hacos（v0.0.1）** 的渐进式七章使用手册、11 份统一系统架构设计规格与演进路线图，完整覆盖 Rust 2024 后端核心与服务端（39 个工作区 crate：`core/`、`runtime/`、`fabric/`、`channels/`、`review/`、`edge/`、`server/`、`apps/`、`tools/`）、Eliscript（`.eli`/`.elx`）跨端界面与 `elide` 原生原语（`ui/{elide,theme,bridge,kit,reader,app,build,locales}`），以及原生桌面、移动端与 IDE 扩展宿主（`apps/hacos-desktop` + `native/macos/`、`mobile/`、`sdks/vscode/`）。

每份文档均严格区分**当前仓库已交付实现**与**规划演进方向**，完整演进矩阵见 [**`docs/roadmap.md`**](./roadmap.md)；基于 `docs/` 构建、由浏览器在线实时编译 Eliscript 的项目展示站见 [**在线站点**](https://liuchong.github.io/Hacos/)（源码入口 [`docs/index.html`](./index.html) 与 [`docs/pages/site.eli`](./pages/site.eli)）。

---

## 一、渐进式使用手册（[`docs/guide/`](./guide/README.md)）

| 章节 | 适用对象与覆盖内容 |
|---|---|
| [`docs/guide/README.md`](./guide/README.md) | 全书定位、按角色阅读路径与七章总目录 |
| [`01-introduction.md`](./guide/01-introduction.md) | 痛点对比、全景架构与 39-crate 分层、6 种运行形态、10 条系统不变量、`~/.hacos` 布局与 2 分钟上手 |
| [`02-common-commands.md`](./guide/02-common-commands.md) | 工作台 CLI、`ratatui` TUI 快捷键、桌面/隧道、Mesh/MCP 与源码构建高频速查 |
| [`03-command-and-config-reference.md`](./guide/03-command-and-config-reference.md) | 全部 6 个程序参数与默认值、完整 HTTP/SSE/WS/UDS 端点、深链、全量环境变量、配置文件与退出码 |
| [`04-features-deep-dive.md`](./guide/04-features-deep-dive.md) | 守护进程脱离、L0–L5、R0–R5、飞书乐观队列与 Inline AI、12 类 `ReaderKind`、17 表 Mesh、隧道加密与 `elide` 深解 |
| [`05-in-action.md`](./guide/05-in-action.md) | 五个端到端闭环工作流实战演练 |
| [`06-case-studies.md`](./guide/06-case-studies.md) | 五个核心工程决策与系统防护案例深度剖析 |
| [`07-scenarios-and-troubleshooting.md`](./guide/07-scenarios-and-troubleshooting.md) | 四套可复制团队配置配方与 12 类高频问题排障矩阵 |

---

## 二、统一架构与设计规格目录（`01`–`11`）

| 编号 | 设计文档 | 核心覆盖范围 | 关键状态提示 |
|---|---|---|---|
| `01` | [`01-architecture-and-runtime.md`](./design/01-architecture-and-runtime.md) | 能力分层职责、10 条系统不变量、`~/.hacos` 布局、6 种运行形态、域事件总线与 6 组 UDS 桥 | 核心架构就绪；多用户团队服务器在规划中 |
| `02` | [`02-context-sessions-rules.md`](./design/02-context-sessions-rules.md) | L0–L5 结构化上下文与隐私分级、`OutputSpillGuard`、会话状态机、Inline AI 隔离、多层 `AGENTS.md` 防护、多模态归一化 | 含上下文透视、分支会话与队列合并等规划项 |
| `03` | [`03-agents-roles-modes-and-tasks.md`](./design/03-agents-roles-modes-and-tasks.md) | Role×Mode 正交模型、7 类平级 `AgentHarness` + `ContextBridge`、任务状态机与 `LoopGuard`、长任务断点、子 Agent、定时调度 | 含自定义 Role、`Goal`/`Roadmap` 与本地断点等规划项 |
| `04` | [`04-models-security-and-computer-use.md`](./design/04-models-security-and-computer-use.md) | 多引擎/直连路由、凭据钥匙串隔离、R0–R5 风险谱系、`WorkspacePermissionGuard`、Swift Accessibility Computer Use | 含自动路由、Seatbelt 硬化与操作回放等规划项 |
| `05` | [`05-ui-applications-and-asset-standards.md`](./design/05-ui-applications-and-asset-standards.md) | 双轨三栏 Eliscript UI、`elide/virtual` 虚拟滚动、9 种内置语言包、语义设计令牌、多通道品牌资产规范、190 枚动态表情、安全区、IM 架构、12 类阅读器/浏览器/`CollabDrawer` | 含多任务并排分栏与看板视图等规划项 |
| `06` | [`06-im-collab-and-agent-mesh.md`](./design/06-im-collab-and-agent-mesh.md) | 飞书（Lark）全栈通道、`@` 提及对齐、IM 乐观写队列、`hacosd` 17 表控制面与规则引擎、`edge/` 跨进程适配、Shared Rooms、GEPO 0.2 + `# Collab`/`# Mesh`、`/mesh` 拓扑 | 多通道（`mail`/`wechat`/`web`）外部适配器持续扩展 |
| `07` | [`07-agent-cluster-orchestration-and-workgroups.md`](./design/07-agent-cluster-orchestration-and-workgroups.md) | 集群 DAG 任务编排器、worktree 互斥锁、一等 Workgroup/Swarm 角色花名册与共享板、独立 Evaluator/Verdict 验收闭环、全局并发/预算/Failover/DLQ 治理 | 集群编排层架构规划 |
| `08` | [`08-federation-and-cloud-services.md`](./design/08-federation-and-cloud-services.md) | 互信 Ed25519 Federation Hub、PR Review 双入口自动审查、个人账号隔离执行、云端配置同步与组织协同扩展 | Federation 与 PR Review 就绪；多用户与 Guest Mode 演进中 |
| `09` | [`09-mobile-and-tunnel-architecture.md`](./design/09-mobile-and-tunnel-architecture.md) | `fabric/tunnel-relay` 多路复用 WS 隧道、`/t/{route_id}` 前缀自适应、`PushCrypto v1` 盲推送、Iroh P2P、Capacitor 移动端 & Relay/Direct 双轨、宿主接入契约 | `mobile/` 壳工程与隧道就绪；生产推送密钥流水线按部署接入 |
| `10` | [`10-office-work-scenarios.md`](./design/10-office-work-scenarios.md) | 非 Git 文件夹模式、`.docx/.xlsx/.pptx` 阅读与 AI 闭环、会话模板与行动清单、定时面板、L0–L2 办公权限 | 含文档导出/批注回写、日程联动与共享 KB 等规划项 |
| `11` | [`11-rust-and-eliscript-architecture.md`](./design/11-rust-and-eliscript-architecture.md) | **双栈技术架构规范**：Rust 2024 后端控制面与 Eliscript（`.eli`/`.elx`）UI 与构建分层契约 | 架构规范 |

---

## 三、仓库源码、清单与契约入口

- **后端与端侧原生应用**：[`apps/hacos-server/`](../apps/hacos-server/)（`hacos-hub`）、[`apps/hacos-review/`](../apps/hacos-review/)（`hacos-review`）、[`apps/hacosd/`](../apps/hacosd/)（`hacosd`）、[`apps/hacos-cli/`](../apps/hacos-cli/)（`hacos` + Ratatui TUI）、[`apps/hacos-desktop/`](../apps/hacos-desktop/)（`hacos-desktop`）、[`tools/hacos-dev/`](../tools/hacos-dev/)（工程构建与校验工具）、[`tools/hacos-x/`](../tools/hacos-x/)（锁定 `cargo-x` 任务入口）
- **品牌与工作区清单**：[`brand/brand.toml`](../brand/brand.toml)、[`hacos.manifest.toml`](../hacos.manifest.toml)、[`x.toml`](../x.toml)
- **协议 Schema 与 OpenAPI 契约**：[`server/schemas/`](../server/schemas)、[`docs/api/openapi.json`](./api/openapi.json)
- **端侧工程 README**：[`mobile/README.md`](../mobile/README.md)、[`sdks/vscode/README.md`](../sdks/vscode/README.md)、[`ui/elide/README.md`](../ui/elide/README.md)
