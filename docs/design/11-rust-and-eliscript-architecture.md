# 11 · Rust 后端与 Eliscript 前端双栈架构规范

---

## 1. 技术栈分界与分层设计

**Hacos** 采用 **Rust 2024 底层核心与服务端 + Eliscript（`.eli`/`.elx`）跨端界面与构建流水线** 的分层边界：

1. **云端网关、协作中枢与 PR 自动审查（Rust 2024）**：
   - `apps/hacos-server`（`hacos-hub`）、`apps/hacos-review`（`hacos-review`）与 `server/{api-gateway,job-queue,kb-gateway,personal-vault,state-store}` 提供云端 API 网关、调度队列与 PR 自动审查内核；
   - `fabric/{control-mesh,tunnel-relay,federation-hub,shared-rooms,collab-client,wire-protocol}` 承担开放协作、反向隧道、Ed25519 联邦与协议脱敏检验。
2. **本地守护进程、终端 CLI/TUI 与原生桌面壳（Rust 2024）**：
   - `apps/hacosd`（`hacosd`）、`apps/hacos-cli`（`hacos` CLI + 嵌入式 `ratatui` TUI）、`channels/*`、`runtime/*` 与 `edge/` 承担会话主循环、12 类文件安全阅读、PTY 守护、Lark 长连接与乐观写队列、沙箱策略、记忆检索与唯一 SQLite WAL 写入；
   - `apps/hacos-desktop` 基于 `tao` + `wry` + `muda` + `tray-icon` + CDP 托管 Chromium + `native/macos/HacosComputerUse.swift` 提供原生桌面宿主，不直接连接本地 SQLite，状态统一经 5 组 UDS 与 HTTP/SSE/WS 由 `hacosd` 管理；
   - `tools/hacos-dev` + `core/schema-codegen` 负责协议代码生成、三通道品牌资产生成与仓库构建检查编排；`tools/hacos-x`（锁定 `cargo-x = "=0.4.2"`）配合根目录 `x.toml` 与 `.cargo/config.toml` 提供统一的 `cargo x` 任务执行入口。
3. **跨端界面、端侧桥接与构建工具链（Eliscript `.eli`/`.elx`）**：
   - `ui/elide` 提供 Eliscript 原生响应式 `core`/`dom`/`compiler`/`router`/`virtual`/`overlay` 原语；
   - `ui/{theme,bridge,kit,reader,app,locales,build}`、`mobile/src/native-bridge.eli` 与 `sdks/vscode/src/extension.eli` 均以 `.eli`/`.elx` 编写，配合最小静态 Vite 启动入口完成 Web、Mobile 与扩展产物打包。

---

## 2. 目录架构矩阵

| 目录 | 技术栈与定位 | 核心责任与接口契约 |
|---|---|---|
| `core/`, `runtime/`, `fabric/`, `channels/`, `review/`, `server/`, `apps/`, `tools/` | Rust 2024（领域协议、运行时、传输、IM、审查、网关、产品可执行程序与 `hacos-{x,dev}` 工具） | 业务核心、状态机与本地持久化中心；全部 crate 继承工作区 `unsafe_code = "forbid"` 与严格 `clippy` 规范。 |
| `edge/` | Rust 跨进程本机适配器桥接 | 连接本机外部 AI 工具与 `hacosd` 控制面。 |
| `apps/hacos-desktop/`、`native/macos/`、`mobile/`、`sdks/vscode/` | 原生桌面 / Swift AX / Capacitor Android+iOS / VS Code 扩展 | 薄原生宿主层，仅留窗口/WebView、Swift/Kotlin/Capacitor 原生能力、`.eli` 桥接与系统通知。 |
| `ui/{elide,theme,bridge,kit,reader,app,build,locales}/` | Eliscript（`.eli`/`.elx`）+ CSS + JSON 多语言字典 | 状态管理、设计系统组件、12 类阅读器、飞书 IM/Inline AI、Shared Rooms 与 Web/Mobile 构建打包。 |
| `server/schemas/` | GEPO / MDP / Workspace API Schema 源文件 | 单一跨栈契约源，通过 `core/schema-codegen` 同步生成 Rust DTO、`docs/api/openapi.json` 及 `ui/bridge/generated/*.eli`。 |

---

## 3. 工程质量与契约边界

- **单一真源与类型同步**：所有跨前后端实体均源自 `server/schemas/`，构建前由 `cargo --offline x codegen-check` 校验生成文件零偏差。
- **接口隔离边界**：前端 `.eli`/`.elx` 不感知本地文件锁、SQLite Schema 或上游 IM 原始帧，统一通过 `hacosd` / `hacos-hub` 的稳定领域事件与 RPC 契约通信；Rust 核心亦不耦合具体 UI 视图细节。
- **持续检验门禁**：通过 `cargo --offline x --no-auto check-prepush`（或 `check-prepush-strict`）统一核验符号链接/路径策略、JS 入口预算、crate 约束、`clippy --all-targets -- -D warnings`、`brand-assets-check`、`codegen-check` 与 `.eli`/`.elx` 零诊断编译校验。
