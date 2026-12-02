<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="brand/assets/lockup-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="brand/assets/lockup.svg">
    <img src="brand/assets/lockup.png" alt="Hacos — Harmonic Agent Concord Operating System" width="360">
  </picture>

  <p><strong>Harmonic Agent Concord Operating System · v0.0.1</strong></p>

  <p>
    <a href="https://liuchong.github.io/Hacos/">在线站点</a> ·
    <a href="#工作原理一览">工作原理</a> ·
    <a href="#2-分钟快速上手">2 分钟快启</a> ·
    <a href="#高频命令速查">高频速查</a> ·
    <a href="docs/guide/README.md">渐进式使用手册</a> ·
    <a href="docs/README.md">架构设计</a> ·
    <a href="docs/roadmap.md">路线图</a>
  </p>
</div>

**Hacos** 是面向人类与多引擎智能体的统一协同工作台与控制系统，采用 **Rust 2024**（39 个工作区 crate）与 **Eliscript（`.eli`/`.elx` + `elide`）** 纯双栈构建，将本地守护进程、原生桌面、终端 TUI、Web/移动端、飞书即时通讯、跨机 Control Mesh 与隔离 PR 自动审查收束在同一套状态与安全边界之下。

---

## 工作原理一览

```mermaid
flowchart LR
    UI["桌面 / Web / 移动 / VS Code UI\n(Eliscript .eli/.elx + elide · 9 种语言)"] -->|"wry IPC (__HACOS_BRIDGE__) / HTTP+SSE+WS"| Daemon["hacosd\n本地唯一 WAL 写者与 6 组 UDS 守护进程"]
    CLI["hacos CLI & ratatui TUI"] -->|"UDS / HTTP+SSE"| Daemon
    Daemon -->|"runtime/* + workspace.sqlite + mesh.sqlite (17 表)"| Local["L0–L5 上下文 · R0–R5 审批 · 12 类阅读器"]
    Daemon -->|"Lark WS / GEPO 0.2 / Tunnel WS"| Hub["hacos-hub & hacos-review\n开放协作 · /t/{route_id} 隧道 · Ed25519 联邦 · PR 审查"]
```

| 核心维度 | 设计机制 | 关键源码位置 |
|---|---|---|
| **本地单写者与多端一致** | `hacosd` 独占读写 `workspace.sqlite` / `mesh.sqlite`（17 表，WAL），经 HTTP/SSE/WS 与 6 组 `0600` UDS 驱动桌面、TUI、Web 与移动端，关闭桌面窗口不断连 | `apps/hacosd` · `apps/hacos-desktop` · `apps/hacos-cli` |
| **结构化上下文与安全护栏** | `L0–L5` 确定性分层装配、`R0–R5` 风险审批谱系，叠加 `WorkspacePermissionGuard`、`OutputSpillGuard` 与 `LoopGuard` 三重防线 | `runtime/workspace-session` · `runtime/agent-engine` · `runtime/tool-runtime` |
| **双轨飞书 IM 与零外发 Inline AI** | 侧栏与存储物理隔离 `💬 真实 IM` 与 `⚡ 纯 AI 任务`；内置 190 枚本地矢量动效表情、乐观写队列，以及独立库且仅填草稿的 `Inline AI` | `channels/channel-lark` · `ui/app/src/im/` · `ui/kit/src/lark-emoji/` |
| **Control Mesh、隧道与隔离审查** | GEPO 0.2 自发现、5 行 `# Collab` 双侧脱敏信封、Shared Rooms、`/t/{route_id}` 反向隧道、`PushCrypto v1` 盲推送与不执行 PR 代码的 `hacos-review` | `fabric/*` · `apps/hacos-server` · `apps/hacos-review` |

---

## 2 分钟快速上手

前置环境：Rust 2024 工具链（见 [`rust-toolchain.toml`](rust-toolchain.toml)）、Bun（`packageManager` 锁定 `bun@1.4.4`，`1.4.x` 兼容）；macOS 桌面原生辅助需 Xcode Command Line Tools。

```sh
# 1. 预取锁定 Rust 依赖并验证工作区测试，随后做本地守护进程冷启预检
cargo fetch --locked
CARGO_BUILD_JOBS=4 cargo --offline x --no-auto test-rust
cargo run --offline --locked -p hacosd -- --check-init
# 预期输出：{"dbPath":".../.hacos/mesh.sqlite","service":"hacosd","status":"ready","templatesSeeded":2,"workspaceDbPath":".../.hacos/workspace.sqlite"}

# 2. 安装前端工作区依赖，构建 Web / Mobile 产物并校验桌面通道配置
cargo x --no-auto ui-install
cargo --offline x --no-auto elide-build
cargo --offline x --no-auto build-ui
cargo --offline x --no-auto build-mobile
cargo run --offline --locked -p hacos-desktop -- --headless-check --channel stable
# 预期输出：{"accent":"#0234C0","channel":"stable","daemonAttached":false,"dataDir":".../.hacos","status":"ready","title":"Hacos"}

# 3. 运行全量前后端离线 CI 门禁（Clippy + Rust 测试 + Eliscript 编译/测试 + 三端构建 + 严格预推送校验）
CARGO_BUILD_JOBS=4 cargo --offline x --no-auto ci
```

> 首次本地联调原生桌面壳时，请先启动 `hacosd --listen 127.0.0.1:4096` 并托管 `ui/dist`（桌面壳默认加载 `--ui-url http://127.0.0.1:4173`），再执行 `bun run dev:desktop`。

---

## 高频命令速查

| 使用场景 | 可直接复制的命令 |
|---|---|
| 启动本地统一守护进程 | `hacosd --listen 127.0.0.1:4096` |
| 启动交互式 `ratatui` 终端工作台 | `hacos`（或 `hacos tui --session <ID>`） |
| 只读规划模式执行单轮分析 | `hacos run "梳理鉴权逻辑" --workspace . --role reviewer --mode plan` |
| 启动原生桌面端（Stable / Beta / Nightly） | `bun run dev:desktop`（或 `:beta` / `:nightly`） |
| 生成局域网 / 远程隧道配对二维码 | `hacos pair --url http://<lan-ip>:4096` / `hacos pair --remote --route <ROUTE_ID>` |
| 发现本机外部 AI 实例并安全排队发消息 | `hacos mesh discover` / `hacos mesh send --instance-id <ID> --session-id <SID> --text "..."` |
| 校验协议代码生成与三通道品牌资产 | `cargo --offline x codegen-check` / `cargo --offline x brand-assets-check` |
| 打包全部 5 个发布二进制至 `target/brand-dist/` | `cargo --offline x package`（或 `bun run pack`） |

---

## 文档导航

### 渐进式使用手册（[`docs/guide/`](docs/guide/README.md) 七章全书）

| 章节 | 阅读目标与覆盖内容 |
|---|---|
| [全书总览与阅读路径](docs/guide/README.md) | 按初次使用者、研发工程师、外部接入者与团队运维划分推荐顺序 |
| [第 1 章：认识 Hacos 与两分钟快速上手](docs/guide/01-introduction.md) | 痛点对比、全栈架构与 39-crate 分层、6 种运行形态、10 条系统不变量、`~/.hacos` 布局与快启 |
| [第 2 章：高频常用命令速查](docs/guide/02-common-commands.md) | 日常 80% 场景卡片：CLI、`ratatui` TUI 快捷键、守护进程与隧道、Mesh/MCP 与源码构建检查 |
| [第 3 章：完整命令、路由与配置参考手册](docs/guide/03-command-and-config-reference.md) | 零遗漏字典：全部 6 个程序参数与默认值、HTTP/SSE/WS/UDS 端点、深链、全量环境变量、配置文件与退出码 |
| [第 4 章：核心功能深解](docs/guide/04-features-deep-dive.md) | 守护进程脱离、L0–L5、R0–R5、飞书乐观队列与 Inline AI、12 类阅读器、17 表 Mesh、隧道加密、`elide` 与路线图边界 |
| [第 5 章：Hacos in Action 实战演练](docs/guide/05-in-action.md) | 五个端到端闭环演练：终端审批、飞书草稿、Control Mesh 补丁交接、隧道移动审批 + Office 与隔离 PR 审查 |
| [第 6 章：经典技术案例剖析](docs/guide/06-case-studies.md) | 五个核心工程决策拆解：单写者 WAL、物理零外发隔离、双侧密钥阻断、Schema 零漂移与 PR 零信任审查 |
| [第 7 章：常见团队场景配方与故障排障手册](docs/guide/07-scenarios-and-troubleshooting.md) | 四套开箱即用团队配置配方 + 覆盖 12 类高频问题的「症状 → 根因 → 排查 → 修复」排障矩阵 |

### 架构规格、契约与端侧工程

- **架构与设计规格总索引（`01–11`）**：[docs/README.md](docs/README.md) · [能力全景与演进路线图](docs/roadmap.md) · [OpenAPI 契约](docs/api/openapi.json)
- **端侧工程指南**：[移动端 App（Android & iOS）](mobile/README.md) · [VS Code 扩展](sdks/vscode/README.md) · [Elide UI 框架](ui/elide/README.md)

---

## 许可证与第三方声明

本项目基于 [1号公共许可证（1PL Version 1.0）](LICENSE)（[license.pub/1pl](https://license.pub/1pl/)）发布；如需商业豁免或附加许可（依据许可证第 7 条），请另行联系版权持有人获取书面授权。子框架 `ui/elide` 独立采用 [0PL-1.0](ui/elide/LICENSE)；相关第三方组件与开源资产归属详见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
