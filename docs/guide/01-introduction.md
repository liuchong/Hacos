# 第 1 章：认识 Hacos 与两分钟快速上手

> **阅读导引**：读完这一章，你会建立 **Hacos** 的完整心智模型——为什么需要它、39 个 Rust crate 与 Eliscript 前端如何分层协作、本地数据与权限边界画在哪里——并能在两分钟内从源码完成依赖预检、守护进程冷启检查、前端与桌面校验及完整 CI 验证。

---

## 1.1 Hacos 解决什么问题

单兵聊天式的 AI 编程工具默认所有工作都发生在“左侧文件树 + 右侧对话框”的单窗口里，但真实团队工程天然跨越飞书群聊、代码仓库、终端、浏览器、办公文档与多台设备：

| 传统孤立工具痛点 | Hacos 的解决机制 | 对应源码支撑 |
|---|---|---|
| **需求讨论与代码执行割裂** | 飞书（Lark）群聊消息流与本地 AI 工作台同窗协同，同时在视图、存储与工具集三层物理隔离 IM 外发与本地推理 | `ui/app/src/im/` · `channels/channel-lark` · `inline-tasks.sqlite` |
| **多窗口/多进程并发写库打架** | 本地唯一守护进程 `hacosd` 独占 SQLite WAL 写入，通过 HTTP/SSE/WS 与 6 组 `0600` UDS 向桌面、TUI、Web、移动端广播一致事件 | `apps/hacosd` · `runtime/workspace-session` |
| **跨人跨 AI 交接失真与泄密** | IM 群只发人话结论与 5 行 `# Collab` 指针，详细时间线与脱敏 Git 补丁留存中枢，导出端与入库端双侧拦截密钥与本机路径 | `fabric/control-mesh` · `fabric/wire-protocol` · `apps/hacos-server` |
| **多引擎、移动端与 PR 审查分散** | 在统一上下文装配（L0–L5）与 R0–R5 风险谱系之上调度本地/云端能力，统一提供原生桌面、反向隧道移动端与零执行 PR 自动审查 | `runtime/*` · `apps/hacos-{desktop,server,review}` · `mobile/` |

---

## 1.2 总体架构与工作区分层

Hacos 采用 **Rust 2024 后端控制面与运行时 + Eliscript（`.eli`/`.elx` + `elide`）跨端界面与构建脚本** 的纯双栈结构。全部权威状态由 `hacosd` 维护并通过单调递增事件流驱动所有客户端：

```mermaid
flowchart TB
    subgraph UI["跨端界面层 ui/ + mobile/ + sdks/vscode/ (Eliscript .eli/.elx + elide · 9 种内置语言)"]
        WorkspaceUI["⚡ 纯 AI 工作台 + 12 类阅读器 + 协同浏览器视图"]
        ImUI["💬 真实 IM (Lark) + Inline AI + CollabDrawer + Rooms + Mesh"]
    end

    subgraph Clients["终端、桌面与原生宿主"]
        Desktop["apps/hacos-desktop\nRust (tao + wry + muda + tray-icon + CDP + Swift CU)"]
        CLI["apps/hacos-cli (hacos)\nRust CLI + 嵌入式 ratatui TUI"]
        Mobile["mobile/\nCapacitor 7 Android/iOS + native-bridge.eli"]
        VSCode["sdks/vscode/\nEliscript VS Code 扩展"]
    end

    subgraph LocalDaemon["本地唯一守护进程 apps/hacosd"]
        Sessions["runtime/workspace-session + agent-engine + llm-gateway"]
        ReaderPty["runtime/local-reader (12 类) + runtime/pty-daemon"]
        MeshChan["fabric/control-mesh (17 表) + channels/channel-lark + edge/"]
        LocalDB["~/.hacos/{workspace,mesh}.sqlite (WAL 独占写入)"]
    end

    subgraph Cloud["云端中枢、隧道与审查 apps/hacos-server + apps/hacos-review"]
        Hub["hacos-hub\nAPI Gateway | Control Mesh Hub | Tunnel Relay | Ed25519 Federation | Vault"]
        Review["hacos-review\n隔离只读 PR 审查内核 + L1 受控补丁落地"]
    end

    UI <-->|"wry IPC (__HACOS_BRIDGE__) / HTTP+SSE+WS"| Desktop
    UI <-->|"127.0.0.1 HTTP+SSE+WS (state/daemon.json)"| LocalDaemon
    Desktop <-->|"5 UDS (control/im/browser/room/model.sock) + mesh.sock"| LocalDaemon
    CLI <-->|"UDS + HTTP/SSE"| LocalDaemon
    VSCode -->|"CLI / 终端集成 (HACOS_CALLER=vscode)"| CLI
    Mobile <-->|"Direct / Tunnel (/t/{route_id})"| Hub
    LocalDaemon --> LocalDB
    LocalDaemon <-->|"Tunnel WS / GEPO 0.2 / OAuth"| Hub
    Hub --- Review
```

### 39 个 Rust Crate 与前端目录分层地图

| 分层目录 | 成员数量 | 核心职责与代表模块 |
|---|---:|---|
| `core/` | 2 | 品牌常量、CORS/脱敏原语、生成式 DTO（`domain-proto`）与唯一 Schema 代码生成器（`schema-codegen`） |
| `runtime/` | 12 | 会话与工作区状态机（`workspace-session`）、代理引擎（`agent-engine`）、协议（`agent-protocol`）、模型网关（`llm-gateway`）、12 类本地阅读器（`local-reader`）、PTY 守护（`pty-daemon`）、OS/WASM 沙箱（`sandbox-exec`）、MCP 宿主、记忆库、补丁引擎、技能引擎与工具执行器 |
| `fabric/` | 6 | 17 表 Control Mesh（`control-mesh`）、开放协作客户端与隧道（`collab-client`）、反向隧道中继（`tunnel-relay`）、Ed25519 联邦网关（`federation-hub`）、Shared AI Rooms（`shared-rooms`）与 `MDP/1.1` / 脱敏线协议（`wire-protocol`） |
| `channels/` | 4 | 飞书全栈通道与乐观写队列（`channel-lark`），以及持续扩展中的 `channel-mail`、`channel-wechat`、`channel-web` |
| `review/` | 2 | GitHub App 客户端（`github-client`）与零执行隔离 PR 审查引擎（`pr-review`） |
| `edge/` | 1 | 本机外部 AI 进程与适配器发现桥接 |
| `server/` | 5 | 协作中枢持久层（`state-store`）、API 网关（`api-gateway`）、任务队列（`job-queue`）、知识库 OAuth 网关（`kb-gateway`）与个人凭据金库（`personal-vault`） |
| `apps/` | 5 | 5 个正式可执行程序：`hacosd`、`hacos`（`hacos-cli`）、`hacos-desktop`、`hacos-hub`（`hacos-server`）、`hacos-review` |
| `tools/` | 2 | 工程校验/资产/代码生成/打包工具（`hacos-dev`）与锁定版 `cargo-x` 任务入口（`hacos-x`） |
| `ui/` + `mobile/` + `sdks/vscode/` | — | 纯 Eliscript 前端框架 `elide`（6 包）、9 种内置语言包、`ui/{theme,bridge,kit,reader,app,build}`、Capacitor 7 移动端与 VS Code 扩展 |

---

## 1.3 六种运行形态与交付边界

| 运行形态 | 宿主 / 二进制 | 当前交付状态 | 核心职责与边界 |
|---|---|---|---|
| **本地守护进程** | `hacosd`（`apps/hacosd`） | 已交付 | 唯一本地状态写者与事件源；托管会话循环、12 类文件阅读、PTY 守护、飞书长连接与乐观写队列、外部适配器与 6 组 UDS |
| **原生桌面应用** | `hacos-desktop`（`apps/hacos-desktop`） | 已交付 | 托管原生窗口（`tao`+`wry`）、系统托盘与菜单、悬浮通知、CDP 协同浏览器及 macOS `HacosComputerUse.swift`；不直连业务 SQLite，关窗默认保留 `hacosd` 存活 |
| **命令行与 TUI** | `hacos`（`apps/hacos-cli`） | 已交付 | 无子命令直接启动三区 `ratatui` 工作台；提供单轮运行、会话管理、凭据档案、配对二维码、Control Mesh、MCP Server 与反向隧道等 15 组顶层子命令 |
| **云端协作与隧道中枢** | `hacos-hub`（`apps/hacos-server`） | 已交付 | 自托管团队协作中枢（GEPO 0.2 / WS / HTML 预览）、`/t/{route_id}` 反向隧道、Ed25519 联邦、Personal Vault、KB OAuth 与 15 秒租约回收器 |
| **隔离 PR 自动审查** | `hacos-review`（`apps/hacos-review`） | 已交付 | 不执行 PR 不可信代码的只读审查 CLI，写入去重发现台账、支持 `--publish` 幂等 `COMMENT` 评审与 L1 安全上限内 `apply-patch` |
| **多用户团队服务器** | 团队并发审批与 Guest Mode | 规划中（见 [roadmap.md](../roadmap.md)） | 跨成员并发审批同步、策略强制与无账号只读 Guest Mode 视图 |

---

## 1.4 十条系统不变量

所有运行时模块、通道与扩展都必须满足同一组硬边界，后续第 3 至第 6 章的具体防线均由此推导：

1. **本地凭据与敏感数据不出边界**：API Key、OAuth Refresh Token 与设备私钥仅驻留钥匙串或 `0600`/`0700` 受控存储，经 `model.sock` 隔离供给。
2. **所有副作用可归因**：文件写入、命令执行、IM 外发与 PR 评论均绑定到明确的会话、回合与工具调用记录。
3. **审批先于执行**：高危动作（`R3–R5`）必须经过策略校验或人工显式批准后方可触发。
4. **上下文确定性分层**：严格按 `L0–L5` 层级与预算装配，裁剪优先回收高编号层，任何情况不覆盖 `L0` 安全规则。
5. **规则收敛优先**：`builtin -> user -> team -> project -> directory` 逐层收紧，上层配置与自定义角色不得放宽下层底线。
6. **单会话单主循环**：同一会话同一时刻只允许一个主循环执行，并发任务通过 Git Worktree、Shared Rooms 或多节点拆分。
7. **实时路径边界**：`realpath` 穿透解析禁止越出授权工作区，物理屏蔽 `.git/`、`.env*` 与私钥文件。
8. **任意时刻可停止与重连**：SSE 事件流（单调序列号）与 PTY 环形缓冲支持断线增量续传与安全中止。
9. **事件即事实**：`hacosd` 发布唯一权威事件流，桌面、Web、移动端与 TUI 均为无状态订阅视图。
10. **先发现再调度**：所有 UDS、本机外部适配器与远端中枢均经显式契约（如 GEPO 0.2）与鉴权握手接入。

---

## 1.5 本地数据根目录 `~/.hacos` 与权限隔离

默认数据根目录为 `~/.hacos`，可通过 `HACOS_HOME` 覆写；桌面端不同发布通道自动物理隔离数据目录（`Stable` → `~/.hacos`、`Beta` → `~/.hacos-beta`、`Nightly` → `~/.hacos-nightly`）：

```text
~/.hacos/
├── workspace.sqlite              # 本地会话、工作区与审批状态（hacosd 独占 WAL 写入）
├── mesh.sqlite                   # Control Mesh 17 张表（im_connections/subscriptions/deliveries 等）
├── auth.json                     # 本地 Provider 凭据档案（0600，不回显原文密钥）
├── mesh-endpoints.json           # 可选：本机外部 AI 适配器端点清单（供 mesh discover 加载）
├── state/
│   ├── daemon.json               # 0600：守护进程监听 URL、PID 与访问口令
│   └── mesh.sock                 # 0600：Control Mesh UDS
├── desktop/                      # 目录权限严格 0700，以下 5 组 UDS 均为 0600
│   ├── control.sock              # 主窗口与受控设置自省
│   ├── im.sock                   # Lark 与 collab_* 操作桥
│   ├── browser.sock              # 协同 Chromium 浏览器与阅读器控制
│   ├── room.sock                 # Shared AI Rooms 跨机协同与补丁流转
│   ├── model.sock                # 隔离凭据与设备 Token 供给
│   └── inline-tasks.sqlite       # Inline AI 物理独立库（不共享真实会话表）
└── collab/config.json            # 0600：远端 hacos-hub 地址与 Bearer Token（可用 HACOS_COLLAB_CONFIG_PATH 覆写）
```

---

## 1.6 两分钟跑通第一轮

前置工具链：Rust 2024 稳定版（含 `clippy`、`rustfmt`，见 [`rust-toolchain.toml`](../../rust-toolchain.toml)）、Bun（`bun@1.4.4`，`1.4.x` 兼容）；macOS 桌面原生辅助构建需安装 Xcode Command Line Tools。

### 第 1 步：预取锁定 Rust 依赖并做守护进程预检

`x.toml` 中的 Rust 任务默认使用 `--offline --locked` 以保证构建确定性，冷缓存环境先运行一次 `cargo fetch --locked`：

```sh
cargo fetch --locked
CARGO_BUILD_JOBS=4 cargo --offline x --no-auto test-rust
cargo run --offline --locked -p hacosd -- --check-init
```

`--check-init` 预期立即初始化 `mesh.sqlite`、写入 2 套内置开场规则模板并打印 JSON（退出码 `0`）：

```json
{"dbPath":".../.hacos/mesh.sqlite","service":"hacosd","status":"ready","templatesSeeded":2,"workspaceDbPath":".../.hacos/workspace.sqlite"}
```

### 第 2 步：安装 UI 依赖、构建前端产物并预检桌面通道

```sh
cargo x --no-auto ui-install
cargo --offline x --no-auto elide-build
cargo --offline x --no-auto build-ui
cargo --offline x --no-auto build-mobile
cargo run --offline --locked -p hacos-desktop -- --headless-check --channel nightly
```

`--headless-check` 不会拉起 GUI 窗口，而是校验发布通道配色、数据根目录与当前 `hacosd` 附着状态后输出 JSON 并退出 `0`：

```json
{"accent":"#DF7134","channel":"nightly","daemonAttached":false,"dataDir":".../.hacos-nightly","status":"ready","title":"Hacos Nightly"}
```

### 第 3 步：运行全仓离线 CI 门禁

```sh
CARGO_BUILD_JOBS=4 cargo --offline x --no-auto ci
```

该流水线按顺序执行 `clippy`（`-D warnings`）→ `test-rust` → `elide-build` → `lint`（UI + VS Code 扩展）→ `test-ui` → `build-ui` → `build-mobile` → `build-vscode` → `check-prepush-strict`（含品牌资源校验、Schema 代码生成零漂移校验、路径安全与 JS 入口预算校验）。

全部通过后，可以继续查阅[第 2 章：高频常用命令速查](02-common-commands.md)快速上手日常工作流。
