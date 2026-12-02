# Hacos 使用手册

> **一本从三分钟快速上手到深入掌控多端协同、控制面与架构防线的渐进式技术图书。**  
> 本手册面向 **Hacos v0.0.1**（Rust 2024 39-crate 后端与守护进程 + Eliscript `.eli`/`.elx` & `elide` 跨端界面栈），按“建立心智模型 → 高频速查 → 零遗漏参考字典 → 核心机制深解 → In Action 端到端实战 → 经典工程案例 → 团队配方与排障”七章递进组织。手册中所有命令、参数、路由、表结构与环境变量均逐行核对自当前仓库源码。

---

## 按角色选择阅读路径

| 读者角色 | 推荐阅读顺序 | 阅读收益 |
|---|---|---|
| **初次上手使用者** | [第 1 章](01-introduction.md) → [第 2 章](02-common-commands.md) → [第 5 章](05-in-action.md) | 两分钟从源码预检并跑通守护进程与桌面/TUI，掌握日常 80% 常用指令与工作流 |
| **一线研发工程师** | [第 2 章](02-common-commands.md) → [第 4 章](04-features-deep-dive.md) → [第 5 章](05-in-action.md) → [第 6 章](06-case-studies.md) | 理解单写者 WAL、L0–L5 上下文、飞书物理双轨隔离、Control Mesh 交接与 `elide` 前端机制 |
| **外部工具与 Agent 接入者** | [第 3 章](03-command-and-config-reference.md) → [第 4 章](04-features-deep-dive.md) → [第 5 章](05-in-action.md) | 精确对接 `hacosd` HTTP/SSE/WS 与 6 组 UDS、GEPO 0.2 自发现、MCP `/mcp` 与 `# Collab` 信封 |
| **团队运维与架构师** | [第 1 章](01-introduction.md) → [第 3 章](03-command-and-config-reference.md) → [第 6 章](06-case-studies.md) → [第 7 章](07-scenarios-and-troubleshooting.md) | 自托管 `hacos-hub` + Caddy + `systemd`、配置安全边界与零信任 PR 审查、按症状快速排障 |

---

## 七章目录总览

| 章节 | 文件 | 核心问题与覆盖内容 |
|---|---|---|
| **第 1 章** | [认识 Hacos 与两分钟快速上手](01-introduction.md) | 痛点对比、全栈架构与 39-crate 分层、6 种运行形态、10 条系统不变量、`~/.hacos` 权限布局与两分钟跑通第一轮 |
| **第 2 章** | [高频常用命令速查](02-common-commands.md) | CLI、`ratatui` TUI 快捷键、守护进程与三通道桌面、远程隧道配对、Control Mesh / MCP 与源码构建高频卡片 |
| **第 3 章** | [完整命令、路由与配置参考手册](03-command-and-config-reference.md) | `hacos`、`hacosd`、`hacos-desktop`、`hacos-hub`、`hacos-review` 与 `cargo x` / `hacos-dev` 全量字典、完整路由、全量环境变量、配置文件、9 种语言包与退出码 |
| **第 4 章** | [核心功能深解](04-features-deep-dive.md) | `hacosd` 单写者与桌面脱离、L0–L5 与三重护栏、R0–R5、飞书双轨乐观写队列与零外发 Inline AI、12 类 `ReaderKind`、17 表 Mesh、隧道盲加密、`elide` 与演进边界 |
| **第 5 章** | [Hacos in Action 实战演练](05-in-action.md) | 五个端到端闭环实战：终端只读审阅与审批、飞书群内零外发草稿、自托管 Hub + Mesh 脱敏补丁交接、隧道移动审批 + Office 清单、零执行隔离 PR 审查 |
| **第 6 章** | [经典技术案例剖析](06-case-studies.md) | 沿「现象 → 根因 → 权衡 → 防线与验证」深度剖析单写者 WAL、Inline AI 物理三隔离、5 行 `# Collab` 双侧阻断、Schema 零漂移 + 万行虚拟列表与 PR 零信任边界 |
| **第 7 章** | [常见团队场景配方与故障排障手册](07-scenarios-and-troubleshooting.md) | 四套可直接落地的团队配置配方 + 覆盖 12 类高频故障的「症状 → 根因 → 排查命令 → 修复动作」排障矩阵 |

---

## 配套规格、契约与端侧指南

- **在线展示站（Eliscript GitHub Pages）**：[https://liuchong.github.io/Hacos/](https://liuchong.github.io/Hacos/)（源码入口 [`docs/index.html`](../index.html)）
- **仓库首页**：[README.md](../../README.md)
- **统一架构规格总索引（`01–11`）**：[docs/README.md](../README.md) · [能力全景与演进路线图](../roadmap.md)
- **协议 Schema 与 OpenAPI 契约**：[`server/schemas/`](../../server/schemas/) · [openapi.json](../api/openapi.json)
- **端侧工程指南**：[移动端 App（Android & iOS）](../../mobile/README.md) · [VS Code 扩展](../../sdks/vscode/README.md) · [Elide UI 框架](../../ui/elide/README.md)
