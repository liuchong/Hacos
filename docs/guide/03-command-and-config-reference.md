# 第 3 章：完整命令、路由与配置参考手册

> **阅读导引**：本章是 **Hacos v0.0.1** 的零遗漏参考字典，逐行对照源码列出全部 6 个程序（`hacos`、`hacosd`、`hacos-desktop`、`hacos-hub`、`hacos-review` 与 `hacos-dev`/`cargo x`）的子命令、开关、默认值、解析优先级、完整 HTTP/SSE/WS/UDS 端点、深链格式、环境变量、配置文件索引、内置语言包与退出码契约。

---

## 3.1 `hacos` CLI（`apps/hacos-cli`）

### 全局标志

| 标志 | 对应环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `--socket <PATH>` | — | 无 | 指定本地 Unix Domain Socket 路径 |
| `--url <URL>` | `HACOS_DAEMON_URL` | 无 | 指定 `hacosd` HTTP 基址 |
| `--token <TOKEN>` | `HACOS_DAEMON_TOKEN` | 无 | 守护进程 Bearer 访问口令 |
| `--json` | — | `false` | 以标准 JSON 输出机器可读结果 |

### 连接目标解析优先级（命中即止）

- **工作区 API 操作（`run`、`session`、`attach`、`tui`）**：`--attach`（仅 `run` / `attach` 位置参数） → `--url` / `HACOS_DAEMON_URL` → `--socket` → `$HACOS_HOME/state/daemon.json` → 回退 `http://127.0.0.1:4096`。
- **Mesh / MCP / Collab 操作**：`--url` / `HACOS_DAEMON_URL` → `--socket` → `$HACOS_HOME/state/mesh.sock`。

### 全部子命令与开关

| 子命令 | 参数与默认值 | 说明 |
|---|---|---|
| *（无子命令）* | — | 启动交互式 `ratatui` 工作台 UI，自动读取 `$HACOS_HOME/state/daemon.json` |
| `run <PROMPT>` | `--session <ID>`、`--workspace <DIR>`、`--model <ID>`、`--role <NAME>`（默认 `builder`）、`--mode <NAME>`（默认 `build`）、`--attach <URL>` | 发起单轮非交互执行并等待返回结果 |
| `attach [TARGET]` | `--session <ID>` | 附着到运行中的 `hacosd`（HTTP URL 或 UDS）进入交互 TUI |
| `tui` | `--session <ID>` | 启动或附着 `ratatui` TUI 并可选定位指定会话 |
| `session list` | — | 列出当前所有工作区会话 |
| `session show <ID>` | `<ID>` | 查看指定会话详情与消息记录 |
| `session create` | `--workspace <DIR>`、`--title <TEXT>`、`--role <NAME>`（默认 `builder`）、`--mode <NAME>`（默认 `build`） | 创建新会话 |
| `session export <ID>` | `<ID>` | 导出指定会话的完整转录与元信息 JSON |
| `session abort <ID>` | `<ID>` | 安全中止正在执行回合的会话 |
| `auth login` | `--provider <NAME>`、`--token <TOKEN>`、`--label <LABEL>` | 登记凭据档案至 `$HACOS_HOME/auth.json`（`0600`） |
| `auth logout` | `--provider <NAME>`、`--label <LABEL>` | 移除指定凭据档案 |
| `auth list` | — | 列出已登记凭据档案摘要（脱敏，不回显密钥） |
| `models` | — | 查询守护进程可用模型目录；守护进程离线时回退列出 `["anthropic", "openai", "google", "local"]` |
| `agent list` / `agent roles` | — | 输出内建 5 种角色（`builder`、`planner`、`reviewer`、`analyst`、`coordinator`）与 3 种模式（`build`、`plan`、`review`） |
| `pair` | `--remote`（默认 `false`）、`--route <ROUTE_ID>`、`--url <URL>` | 生成 `hacos://pair?...` 配对 URI 与 ASCII 二维码；`--remote` 需配合 `--route` 或显式 `/t/{route_id}` `--url` |
| `upgrade` | `--check`（默认 `false`） | 输出当前二进制名、版本（`0.0.1`）、`checkOnly` 与仓库地址 |
| `mesh status` | — | 查询 Control Mesh 健康态与统计 |
| `mesh discover` | — | 发现本机外部 AI 实例与已注册适配器 |
| `mesh send` | `[--instance-id <ID>]`、`--session-id <ID>`、`--text <TEXT>`、`--busy-policy <P>`（默认 `queue`）、`[--idempotency-key <KEY>]` | 向内部会话或外部实例发送/排队输入；传入 `--instance-id` 时按 `external_agent` 路由 |
| `mesh read` | `--conversation-id <ID>`、`--limit <N>`（默认 `20`） | 读取跨端会话或 IM 消息上下文 |
| `mesh create` | — | 创建新的 Mesh 会话目标 |
| `mesh sub` | — | 列举当前订阅组列表（GEPO `sub.list`） |
| `mesh rules` | `--target-key <KEY>` | 查询目标绑定会话的执行规则（GEPO `rules.get`） |
| `mesh reply` | `--reply-context-id <ID>`、`--text <TEXT>` | 按原连接与原身份回发文本 |
| `mesh complete` | `--delivery-id <ID>` | 完成投递台账条目并释放共享回执租约 |
| `mesh topology` | — | 导出节点、订阅与路由拓扑 |
| `mcp serve` | — | 在 stdin/stdout 上提供标准 MCP JSON-RPC 2.0 服务 |
| `service daemon install` | `--home <DIR>`、`--binary <PATH>`（默认 `hacosd`）、`--data-dir <DIR>` | 注册本地常驻守护进程 |
| `service daemon status` | `--home <DIR>` | 检查本地常驻守护进程状态 |
| `service daemon uninstall` | `--home <DIR>` | 卸载本地常驻守护进程注册 |
| `skill install` | `--home <DIR>`、`--all`（默认 `false`）、`--source <PATH>`（可选，未传时释放内置 `hacos-mesh` Skill） | 安装声明式 Skill（默认 `.agents/skills`；`--all` 覆及 `.agents` / `.codex` / `.cursor` / `.claude` / `.gemini/config` 5 处目录，仅管理己方登记链接） |
| `skill status` / `uninstall` | `--home <DIR>` | 核查已安装链接状态或安全移除己方安装链接 |
| `tunnel ensure` | — | 校验远端隧道 Hub 健康状态与配置就绪 |
| `tunnel public-url` | `--route <ID>` | 计算指定路由 ID 的公开访问地址 |
| `tunnel run` | `--route <ID>`、`--target <URL>`、`--hub-url`（env `HACOS_TUNNEL_HUB_URL`）、`--token`（env `HACOS_TUNNEL_TOKEN`）、`--node-name`、`--device-id`、`--target-basic-auth`（env `HACOS_TUNNEL_TARGET_AUTH`）、`--once`（默认 `false`） | 启动到 `hacos-hub` 的反向 WebSocket 多路复用隧道 |
| `collab` | `--request-json <JSON>` | 发送原始 JSON 请求到协作路由 |
| `sandbox-worker` | `<POLICY> <PROGRAM> [ARGS...]` | Linux 平台内部 Landlock 沙箱执行器入口（非通用交互命令） |

---

## 3.2 `hacosd` 本地守护进程（`apps/hacosd`）

### CLI 参数

| 标志 | 对应环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `--data-dir <DIR>` | `HACOS_HOME` | `~/.hacos` | 数据库、运行状态与 UDS 根目录 |
| `--listen <ADDR>` | — | `127.0.0.1:4096` | HTTP / SSE / WebSocket 绑定地址 |
| `--token <TOKEN>` | `HACOS_DAEMON_TOKEN` | 自动生成或无 | HTTP 访问鉴权口令 |
| `--hub-url <URL>` | `HACOS_HUB_URL` | 无 | 远端 `hacos-hub` 基址 |
| `--hub-token <TOKEN>` | `HACOS_HUB_TOKEN` | 无 | 远端协作中枢 Bearer Token |
| `--check-init` | — | `false` | 初始化 `mesh.sqlite` 与 2 套内置模板，打印就绪 JSON 后退出 |

### 6 组本地 UDS 套接字

| 路径 | 权限 | 用途 |
|---|---|---|
| `$HACOS_HOME/state/mesh.sock` | `0600` | Control Mesh、GEPO 0.2、MCP 与 Collab 本地 RPC |
| `$HACOS_HOME/desktop/control.sock` | `0600`（父目录 `0700`） | 主窗口控制与受控设置自省 |
| `$HACOS_HOME/desktop/im.sock` | `0600` | 飞书 IM 与 `collab_*` 操作桥 |
| `$HACOS_HOME/desktop/browser.sock` | `0600` | 协同 Chromium（CDP）与阅读器控制 |
| `$HACOS_HOME/desktop/room.sock` | `0600` | Shared AI Rooms 跨机协同与补丁流转 |
| `$HACOS_HOME/desktop/model.sock` | `0600` | 隔离凭据与设备 Token 供给 |

### 完整 HTTP / SSE / WebSocket 路由表

`hacosd` 同时挂载工作区 API 路由与合并后的 `control-mesh` 路由（非 UDS 访问受 `HACOS_CORS_ORIGINS` 校验保护）：

| 类别 | 方法与路径 | 用途 |
|---|---|---|
| **健康与工作区** | `GET /health` | 守护进程健康探活 |
| | `GET / POST /api/v1/workspaces` | 列出或登记本地 Git / 非 Git 工作区目录 |
| **会话与回合** | `GET / POST /api/v1/sessions` | 列举或创建工作区会话 |
| | `GET /api/v1/sessions/{id}` | 获取会话详情、消息与状态 |
| | `POST /api/v1/sessions/{id}/prompt` | 提交用户或代理回合指令 |
| | `POST /api/v1/sessions/{id}/abort` | 安全中止进行中回合 |
| | `POST /api/v1/sessions/{id}/permissions/{pid}/reply` | 提交 `R1–R5` 权限审批决定 |
| | `POST /api/v1/sessions/{id}/questions/{qid}/reply` | 回复澄清选择题 |
| **阅读器与 PTY** | `POST /api/v1/reader/preview` | 调用 `local-reader` 安全预览 12 类文件（支持 `offset`/`limit` 行切片） |
| | `GET / POST /api/v1/pty` | 列出或创建托管交互 PTY |
| | `GET / DELETE /api/v1/pty/{id}` | 读取或终止 PTY 进程组 |
| | `POST /api/v1/pty/{id}/write`、`POST /api/v1/pty/{id}/resize` | 写入 stdin 与同步终端行列尺寸 |
| | `GET /api/v1/pty/{id}/ws` | PTY WebSocket 双向实时字节流 |
| **事件与桥接** | `GET /api/v1/events` | 支持单调游标的权威 SSE 事件流 |
| | `POST /api/v1/uds/{channel}` | 统一 UDS 通道调度桥（`mesh`/`control`/`im`/`browser`/`room`/`model`） |
| | `POST /api/im/request`、`POST /api/collab/rpc`、`POST /api/rooms/rpc` | IM 请求、开放协作 RPC 与 Shared Rooms RPC |
| **Control Mesh** | `GET /.well-known/gepo`、`GET /mesh/`、`GET /mesh/.gepo` | GEPO 0.2 自发现与目录清单 |
| | `POST /mesh/{op}` | 调用指定 Control Mesh 操作 |
| | `POST / GET /mcp` | HTTP / SSE 传输的 MCP 协议端点 |
| | `GET /api/mesh/ws` | Control Mesh WebSocket 实时事件通道 |
| | `GET /api/collab/events`、`GET /api/lark/events`、`GET /api/rooms/events` | 协作、飞书与 Shared Rooms 分主题 SSE 事件流 |

---

## 3.3 `hacos-desktop` 原生桌面壳（`apps/hacos-desktop`）

### CLI 参数与发布通道优先级

| 标志 | 对应环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `--channel <CH>` | `HACOS_CHANNEL`（优先于 `--channel`） | `stable` | 可选 `stable`、`beta`、`nightly` |
| `--data-dir <DIR>` | `HACOS_HOME` | 见下表通道目录 | 覆盖通道默认数据根目录 |
| `--hacosd-bin <PATH>` | `HACOSD_BIN` | 同目录 `hacosd` → `$PATH` | 指定托管拉起的守护进程路径 |
| `--ui-url <URL>` | — | `http://127.0.0.1:4173` | 前端 WebView 加载地址 |
| `--headless-check` | — | `false` | 无头预检通道配置与 `hacosd` 附着态，打印 JSON 后退出 `0` |

| 通道 (`channel`) | 窗口标题 | 强调色 | 默认数据目录 |
|---|---|---|---|
| `stable` | `Hacos` | `#0234C0` | `~/.hacos` |
| `beta` | `Hacos Beta` | `#0234C0` | `~/.hacos-beta` |
| `nightly` | `Hacos Nightly` | `#DF7134` | `~/.hacos-nightly` |

### `hacos://` 深链映射（`apps/hacos-desktop/src/channels.rs`）

- `hacos://session/{id}?...` → `/sessions/{id}?...`
- `hacos://im/{channel}/{conversationId}?...` → `/im/{channel}/{conversationId}?...`（`channel` 缺省回退 `lark`）
- `hacos://pair?...` → `/pair?...`
- `hacos://approval/{requestId}?...` → `/approvals/{requestId}?...`
- `hacos://share?...` → `/share?...`

---

## 3.4 `hacos-hub` 云端协作与隧道中枢（`apps/hacos-server`）

`hacos-hub` 通过环境变量配置，内置每 **15 秒**执行一次的租约回收扫描器，自动回收过期 Actor 心跳与超时已认领广播并推送事件。

### 核心路由表

| 类别 | 方法与路径 | 说明 |
|---|---|---|
| **协作与 GEPO 0.2** | `GET /`、`GET /.well-known/gepo`、`GET /.gepo`、`ANY /{*tail}` | GEPO 0.2 根清单与协作操作分发 |
| | `GET /ws` | 实时事件与协作状态 WebSocket |
| | `GET /view/processes/{id}`、`GET /view/handoffs/{id}` | 过程与交接只读 HTML 预览页 |
| **反向隧道** | `GET /tunnel/node/ws`、`GET /tunnel/nodes` | 节点反向隧道注册与在线节点列表 |
| | `POST /tunnel/im/dispatch`、`POST /tunnel/im/action` | 跨网 IM 指令派发与交互回调 |
| | `ANY /t/{route_id}`、`ANY /t/{route_id}/{*path}` | 多路复用反向隧道透明代理入口 |
| **云端运行时扩展**（设置 `HACOS_SERVER_SETTINGS` 时挂载） | `GET /health`、`POST /webhooks/{channel}` | 扩展健康探活与 Webhook 接入 |
| | `POST /runtime/{session}/turns`、`GET /runtime/{session}/events`、`GET /runtime/{session}/ws`、`POST /runtime/{session}/submissions` | 云端托管会话回合、事件流与提交 |
| | `POST /rooms`、`GET / PATCH /rooms/{room}`、`GET /rooms/{room}/events`、`PUT /rooms/{room}/members` | 云端房间管理与成员事件 |
| | `POST /personal/execute`、`PUT /personal/credentials`、`GET / POST /schedules` | 个人隔离执行、加密凭据托管与定时任务 |
| | `GET /oauth/{provider}/start`、`GET /knowledge/oauth/callback` | 知识库 OAuth 授权入口与回调（`server/kb-gateway`） |

---

## 3.5 `hacos-review` 隔离 PR 审查内核（`apps/hacos-review`）

| 子命令 | 标志与默认值 | 必填凭据环境变量 | 内置网关与护栏参数 |
|---|---|---|---|
| `review` | `--repo-dir`、`--owner`、`--repo`、`--pr-number`、`--installation-id`（`1`）、`--app-id`（`0`）、`--api-base`（`https://api.github.com`）、`--private-key-pem`、`--db-path`、`--model-endpoint`（`https://api.openai.com/v1`）、`--model`（`gpt-5`）、`--focus`、`--publish`（`false`） | `REVIEW_MODEL_API_KEY`；未传 `--private-key-pem` 时需 `GITHUB_APP_PRIVATE_KEY_PEM` | `StreamGuard`（空闲 `30s` / 总时长 `180s` / 上限 `4096` 事件）、`AuthCooldown`（`10s`）、`CircuitBreaker`（阈值 `3` / 冷却 `30s`）、`BudgetLimiter`（`200,000`）、单次工具输出上限 `16 KiB` |
| `apply-patch` | `--workspace`、`--patch-file`、`--max-changed-files`（`8`）、`--max-removed-files`（`0`）、`--max-removed-share-percent`（`0`） | — | L1 硬边界校验，超限即拒绝应用 |

---

## 3.6 `cargo x`（`x.toml`）、`hacos-dev` 与 `package.json`

仓库通过 `.cargo/config.toml` 的 `[alias] x` 调用 `tools/hacos-x`（锁定 `cargo-x = "=0.4.2"`）读取 [`x.toml`](../../x.toml)，并提供三个短别名：`t` → `test`、`c` → `check`、`l` → `lint`。

| 任务名 | 实际行为 |
|---|---|
| `fetch` | `cargo fetch --locked`，为离线构建预热 Cargo 缓存 |
| `clippy` / `test-rust` | 离线锁定执行 `--workspace --features sandbox-exec/wasm` 的严格 Clippy（`-D warnings`）与全工作区 Rust 测试 |
| `ui-install` | 运行 `bun install`（仓库不提交 `bun.lock`，冷缓存需在线解析一次） |
| `elide-build` | 通过 `ui/run.mjs` 执行 `ui/build/elide-build.eli`，编译 6 个 `elide` 包 |
| `lint-ui` / `lint-vscode` / `lint` | 零诊断编译校验 Eliscript UI 与 VS Code 扩展 |
| `test-ui` / `test` | 运行 `ui/{build,elide,theme,bridge,kit,reader,app}`、`mobile`、`sdks/vscode` 全部 `.test.eli`；`test` 顺序运行 `test-rust` + `test-ui` |
| `build-ui` / `build-mobile` / `build-vscode` / `dev-web` | 构建 `ui/dist`、`ui/dist-mobile`、打包并冒烟验证 VS Code 扩展 `.vsix` |
| `dev` / `build-desktop` | 启动开发态或构建 release 版 `hacos-desktop` |
| `brand-assets` / `brand-assets-check` | 生成或校验 Stable/Beta/Nightly 全套 SVG/PNG/ICO/ICNS 与 `ui/bridge/generated/brand.eli` |
| `codegen` / `codegen-check` | 从 `server/schemas/` 同步生成或校验 Rust DTO、`docs/api/openapi.json` 与 `ui/bridge/generated/*.eli` |
| `extract-locales` | 同步 `ui/locales/*.json` 并重建 `ui/locales/index.eli` |
| `check-prepush` / `check-prepush-strict` / `check` | 执行仓库完整性、纯栈文件策略、宿主路径防泄、品牌资产、Schema 与 Eliscript 校验（`-strict` 强制 `HACOS_REQUIRE_UI=1`） |
| `package` / `pack` | 编译 release 版 5 个主二进制并归档到 `target/brand-dist/` |
| `ci` | 按序执行 `clippy` → `test-rust` → `elide-build` → `lint` → `test-ui` → `build-ui` → `build-mobile` → `build-vscode` → `check-prepush-strict` |

`hacos-dev` 原生子命令：`brand-assets [--check]`、`codegen [--check]`、`extract-locales`、`check-prepush`、`package [--release] [--out-dir <DIR>]`。纯栈策略（`tools/hacos-dev/src/verify.rs`）禁止仓库出现 `.py`/`.ts`/`.tsx`/`.jsx` 与清单外 `.js`/`.mjs`/`.cjs`，仅允许 [`hacos.manifest.toml`](../../hacos.manifest.toml) 登记的 3 处引导脚本（`ui/run.mjs`、`ui/boot.mjs`、`ui/vite.config.mjs`，预算上限 `<= 5` 文件且合计 `<= 150 LOC`）。

---

## 3.7 全量环境变量参考表

| 环境变量 | 读取组件 | 默认值 | 说明 |
|---|---|---|---|
| `HACOS_HOME` | `hacos` / `hacosd` / `hacos-desktop` / `collab-client` / `shared-rooms` | `~/.hacos` | 覆写本地数据、数据库与 UDS 根目录 |
| `HACOS_CHANNEL` | `hacos-desktop` | `stable` | 覆写桌面发布通道（`stable`/`beta`/`nightly`，优先级高于 `--channel`） |
| `HACOSD_BIN` | `hacos-desktop` | 同目录 `hacosd` 或 `$PATH` | 指定桌面壳拉起的 `hacosd` 二进制路径 |
| `HACOS_DAEMON_URL` | `hacos` | 无 | 指定守护进程 HTTP 基址 |
| `HACOS_DAEMON_TOKEN` | `hacos` / `hacosd` | 无 / 自动生成 | 守护进程 HTTP 访问口令 |
| `HACOS_CORS_ORIGINS` | `hacosd`（`domain-proto`） | 空 | 逗号分隔的额外允许跨域 `Origin` 白名单 |
| `HACOS_HUB_URL` / `HACOS_HUB_TOKEN` | `hacosd` | 无 | 本地守护进程关联的远端 `hacos-hub` 地址与 Token |
| `HACOS_COLLAB_CONFIG_PATH` | `fabric/collab-client` | `$HACOS_HOME/collab/config.json` | 覆写协作客户端配置文件路径 |
| `HACOS_TUNNEL_HUB_URL` / `HACOS_TUNNEL_TOKEN` / `HACOS_TUNNEL_TARGET_AUTH` | `hacos tunnel run` | 无 | 反向隧道 Hub 地址、鉴权令牌与目标 Basic Auth |
| `HACOS_CODEX_BIN` / `HACOS_CLAUDE_BIN` / `HACOS_PI_BIN` / `HACOS_AGY_BIN` | `fabric/shared-rooms` | `codex` / `claude` / `pi` / `agy` | 覆写 Shared Rooms 探测外部执行器二进制路径 |
| `LARK_SHARED_WEBHOOK_APP_ID` | `channels/channel-lark` | 无 | 飞书共享 Webhook 模式可选应用 ID |
| `COLLAB_BIND_ADDR` | `hacos-hub` | `127.0.0.1:8080` | 云端协作中枢监听地址 |
| `COLLAB_DB_PATH` | `hacos-hub` | `data/hacos-hub.db` | 云端协作中枢 SQLite 路径 |
| `COLLAB_BOOTSTRAP_TOKEN` | `hacos-hub` | 无 | 首次启动自动播种默认团队与管理员引导口令 |
| `COLLAB_PUBLIC_URL` | `hacos-hub` | 无 | 拼接 `/view/*` 与 `/t/{route_id}` 对外公开 URL 前缀 |
| `HACOS_SERVER_SETTINGS` | `hacos-hub` | 无 | 云端扩展运行时配置文件路径（启用 Vault/KB/Webhook 路由） |
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `_TRACES_ENDPOINT` | `hacos-hub` | 无 | 设置后启用 OpenTelemetry HTTP Trace 上报 |
| `RUST_LOG` | `hacosd` / `hacos-desktop` / `hacos-hub` | `hacos_server=info,tower_http=info,runtime=info`（Hub） | `tracing` 日志过滤规则 |
| `REVIEW_MODEL_API_KEY` | `hacos-review` | 无（必填） | PR 审查模型端点 Bearer API Key |
| `GITHUB_APP_PRIVATE_KEY_PEM` | `hacos-review` | 无（未传 `--private-key-pem` 时必填） | GitHub App RSA 私钥 PEM 内容 |
| `HACOS_REQUIRE_UI` | `tools/hacos-dev` | `0` | 设为 `1` 时 `check-prepush` 强制要求完整 UI 依赖与 Eliscript 检查通过 |
| `HACOS_CALLER` | `sdks/vscode` | 无 | VS Code 扩展启动终端会话时注入的调用来源标识（`vscode`） |

---

## 3.8 核心配置文件与内置语言包索引

| 文件路径 | 作用与关键内容 |
|---|---|
| [`hacos.manifest.toml`](../../hacos.manifest.toml) | 全仓权威清单：`[brand]`（程序名、Bundle ID、URL Scheme）、`[desktop.{stable,beta,nightly}]`、`[codegen]` 与 `[ui].allowed_js_entries` |
| [`x.toml`](../../x.toml) | 工作区构建、校验、测试与打包任务清单 |
| [`brand/brand.toml`](../../brand/brand.toml) | 三通道品牌 SVG/PNG/ICO/ICNS 生成规范 |
| [`package.json`](../../package.json) | 锁定 `packageManager: "bun@1.4.4"`、workspaces（`ui`、`ui/elide`）及便捷脚本 |
| [`rust-toolchain.toml`](../../rust-toolchain.toml) | 锁定 Rust `stable` 通道及 `clippy`/`rustfmt` 组件 |
| `~/.hacos/state/daemon.json` | 守护进程运行态地址、PID 与访问口令（`0600`） |
| `~/.hacos/auth.json` | 本地 Provider 凭据档案（`0600`） |
| `~/.hacos/mesh-endpoints.json` | 可选本机外部适配器端点清单（`hacosd` 启动时加载供 `mesh discover` 使用） |
| `ui/locales/*.json` | 9 种内置界面语言包：`zh`（简体中文）、`zht`（繁体中文）、`en`、`ja`、`ko`、`de`、`fr`、`es`、`pt`（索引见 `ui/locales/index.eli`） |

---

## 3.9 退出码契约

| 退出码 | 含义与典型场景 |
|---|---|
| `0` | 命令正常完成、`--check-init` / `--headless-check` 探活就绪、`--check` / `codegen-check` / `brand-assets-check` 校验通过 |
| `1` | 运行期错误：缺少必填环境变量/凭据（如 `REVIEW_MODEL_API_KEY`）、无法连接 `hacosd`/`hacos-hub`、路径越界或安全策略拒绝、校验发现漂移 |
| `2` | CLI 参数解析错误（`clap` 未知标志、缺少必填参数）或脚本调用参数缺失 |
