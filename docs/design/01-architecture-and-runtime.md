# 01 · 总体架构、能力分层与运行形态

> 本文档定义 `Hacos` 一体化工程工作台、AI Agent 集群控制平面、协同中枢与云端服务的总体能力分层架构、系统不变量与运行时契约。
> 相关参考：[Rust 与 Eliscript 双栈架构](./11-rust-and-eliscript-architecture.md) · [设计总览](../README.md)

---

## 1. 模块划分（模块化 Rust 工作区 + 多端界面）

| 目录分层 | 核心职责 | 技术栈 |
|---|---|---|
| `core/` & `runtime/` | 核心协议原语、Agent 运行引擎、LLM 网关、MCP 宿主、记忆库、Patch 引擎、PTY 守护、12 类只读器、沙箱与工具运行时 | Rust 2024 · SQLite / PostgreSQL |
| `fabric/` & `channels/` | Control Mesh 控制面、Tunnel Relay、Federation Hub、Shared Rooms、Wire 协议与飞书（Lark）等通道 | Rust 2024 · `axum` · SQLite WAL |
| `review/` & `server/` | GitHub PR 审查内核、状态库、Personal Vault、调度队列、KB 与 API 网关 | Rust 2024 · SQLx · Apalis |
| `apps/` & `tools/` | `hacosd`、`hacos-cli`（`hacos` + TUI）、`hacos-desktop`（`tao`+`wry`）、`hacos-server`（`hacos-hub`）、`hacos-review` 与 `tools/hacos-{x,dev}` 工程工具 | Rust 2024 |
| `edge/` | 跨进程第三方本机 AI 适配器发现与控制桥 | Rust 2024 |
| `ui/`、`mobile/`、`sdks/vscode/`、`native/macos/` | `elide` 原生原语、主题/桥接、设计系统、12 类阅读器、双轨应用、9 种内置语言包、`ui/build`、Capacitor Android/iOS 与 VS Code 扩展 | Eliscript (`.eli`/`.elx`) · CSS · Capacitor · Swift |
| `deploy/` & `server/schemas/` | Hub/Cloud 部署清单与 GEPO/MDP 协议 Schema | systemd · Caddy · MDP Schema |

---

## 2. 十条系统级全局不变量

1. **本地数据与凭据不出边界**：上下文、会话正文、截图与审批记录离开本机前必须经过显式路由授权；`sensitive` 级数据默认阻断出站；API Key、OAuth Refresh Token 与设备私钥仅存系统钥匙串或 `0600`/`0700` 受控原生存储，严禁明文进入上下文与日志。
2. **所有副作用可归因**：任意写盘、命令执行、消息外发或 PR 评论均可追溯至 `sessionId / clusterRunId -> taskId -> toolCallId -> approvalRecord`。
3. **审批先于执行**：高危副作用工具（R3–R5）仅在权限校验或人工确认通过后执行；强停采用原子落盘与租约撤销语义，不留半截未收口状态。
4. **上下文是受约束的结构化数据**：按 L0–L5 层级、来源、隐私级别与 Token 预算确定性装配，绝不黑盒拼接长字符串。
5. **规则分层、收紧优先**：`builtin -> user -> team -> project -> directory` 逐层解析冲突，上层仓库或自定义角色永远不得放宽下层安全底线。
6. **单会话单主循环 + 集群受控并发**：同一会话内同时仅运行一个主执行循环；并发通过隔离 Subagent、Worktree 工作组、DAG 调度器或 Shared AI Room 跨机节点完成。
7. **信任目录与实时路径边界**：只读/Chat/Plan 模式严禁写工具；文件与命令受 `realpath` 解析后的授权工作区根目录限制。
8. **任意时刻可停止与恢复**：运行中回合可在步骤边界暂停或强停，保留已完成变更与压缩点，跨进程/跨机异步投递通过幂等键与租约状态机防止重复。
9. **事件即事实（Single Source of Truth）**：控制面、协作中枢与集群引擎通过类型化事件流发布状态，UI 与客户端仅作订阅视图，断线按游标序号增量恢复。
10. **先发现/注册再调度**：本机守护进程、第三方 AI 实例、集群工作节点、MCP 工具与远端服务一律通过 UDS 注册表、GEPO 0.2 自发现或相互加密签名认证接入，不做隐式猜测。

---

## 3. 分层与数据根目录布局

```text
~/.hacos/                     # 可由 HACOS_HOME 覆盖；隔离测试使用 HACOS_TEST_ROOT
├── bin/hacos                 # 本机 bundled CLI 入口
├── desktop/
│   ├── drafts.sqlite               # 草稿与桌面局部缓冲
│   ├── inline-tasks.sqlite         # 聊天流嵌入式 Inline AI 隔离库
│   ├── hacos-dispatch.settings  # 派单授权与项目别名映射（零路径外泄）
│   └── {control,im,browser,room,model}.sock
├── state/
│   ├── daemon.json / mesh.sock     # 无头 Rust 守护进程 (hacosd) 状态、端口、随机口令与控制面 UDS
│   └── mesh.sqlite                 # Mesh 控制面 17 表（WAL，由 hacosd 独占写入）
└── collab/config.json              # 协作中枢地址与 Bearer 凭据（0600）
```

---

## 4. 运行形态矩阵

| 形态 | 宿主 / 进程 | 职责边界 |
|---|---|---|
| **桌面应用** | `hacos-desktop`（纯 Rust `tao` + `wry` + `muda` + `tray-icon` + `.elx` 渲染 + Swift CU） | 富交互三栏 UI、12 类阅读器、CDP 协同浏览器、Swift Computer Use、原生菜单与悬浮通知 |
| **无头 CLI + TUI** | `hacos-cli` / `hacos`（纯 Rust CLI + 嵌入式 `ratatui` TUI） | 终端触发、`run` / `attach` / `pair` / `mcp` / `mesh`、交互式对话与 Diff 审批终端 |
| **系统级无头守护进程** | `hacosd`（Rust 2024，`launchd` / `systemd --user`） | 脱离桌面独立常驻，统一托管工作区会话、12 类只读器、PTY 守护、Lark 长连接（含乐观写队列）、Mesh 与 5 组 UDS |
| **协作与隧道中枢** | `fabric/control-mesh` + `fabric/tunnel-relay` | 团队/Actor 租约、广播抢单、过程直播、交接脱敏工件、WS 多路复用反向隧道 |
| **云端服务与 PR 审查中心** | `apps/hacos-server` (`hacos-hub`) + `apps/hacos-review` | Lark 全栈助手、个人账号隔离执行、GitHub PR 自动审查、Ed25519 联邦中枢 |
| **团队服务器扩展（规划中）** | 多用户组织级控制与分布式审批链（`approve` scope） | 跨成员/跨设备共享队列、策略强制与多客户端并发审批同步 |

---

## 5. 本地服务与 5 组专用 UDS 控制面

- **`hacosd` HTTP/SSE/WS API**：仅监听 `127.0.0.1` 随机端口并校验随机口令；`hacos-desktop` 原生壳仅对可信渲染 Origin 自动注入 `window.__HACOS_BRIDGE__` 与鉴权头，进程退出后 `hacosd` 默认脱离存活供秒级重连。
- **5 组私有 UDS（父目录 `0700` / 套接字 `0600`）**：
  - `control.sock`：主窗口与标签页安全控制及白名单设置键自省/修改。
  - `im.sock`：飞书（Lark）通道消息与 `collab_*` 动作桥接。
  - `browser.sock`：人机协同 Chromium 浏览器与 12 类格式内建阅读器控制桥。
  - `room.sock`：Shared AI Rooms 成员心跳、工作区越界防护、跨节点只读/补丁协作。
  - `model.sock`：设备 Token 与钥匙串隔离读取，不向渲染层与子工具暴露明文密钥。
- **Mesh UDS 与协议面**：`$HACOS_HOME/state/mesh.sock` + GEPO 0.2 HTTP + Streamable HTTP MCP (`/mcp`) + `/api/mesh/ws`。
