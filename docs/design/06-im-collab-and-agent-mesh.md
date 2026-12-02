# 06 · 飞书 IM 通道、分布式协作网络与 Agent Mesh 控制平面

> 本文档定义 **Hacos** 的飞书（Lark）IM 通道与扩展通道设计、`hacosd` Control Mesh 17 表控制面与 GEPO 0.2 开放协作协议。

---

## 1. 飞书（Lark）原生 IM 与全异步写缓存

1. **Lark 双向统一工作台**：
   - 统一消息/会话模型、群聊与话题楼（Thread）、表情回应与 6 肤色、引用回复、已读水位与 `stealthRead`（仅暂停自动回执上报）；
   - **`ImMentionTarget` 双向 `@` 提及对齐**：支持 `all` / `user` / `bot` / `agent`、`conversation.members` 候选弹窗、Lark `<at>`/`post` 编码渲染；
   - **多身份运行时（`channels/channel-lark`）**：同时在线 Lark 本人 OAuth 与多机器人 App；Lark User `refresh_token` 采用单写锁持久化保护防轮转互踢；后台持续扩展 `channel-{mail,wechat,web}` 等通用开放通道。
2. **IM 写操作全异步本地缓存 + 乐观同步队列**：
   - `clearConversationUnread` / `syncConversationRead`、`toggleReaction` 与 `sendMessage` / `recallMessage` / `bindConversationProject` / `setConversationMuted` / `setConversationPinned` 均通过 `channels/channel-lark/src/optimistic_queue.rs` 接入本地乐观提交 → 按会话串行合并同步队列 → 服务端权威对账 / 失败回滚状态机（UI 对接 `ui/app/src/im/policy.eli`）。

---

## 2. 无头 `hacosd` Control Mesh 与规则引擎

`hacosd`（Rust 2024 守护进程，`apps/hacosd`）作为唯一连接所有者，基于 `fabric/control-mesh` 与 `server/state-store` 管理 **`mesh.sqlite`（WAL，13 核心表）**：

| 模块 | 核心设计契约 |
|---|---|
| 存储与队列（`state-store` / `control-mesh/store`） | 维护 `im_connections`、`mesh_agents`、`subscription_groups`、`subscriptions`（带 `revision` 乐观并发锁）、`session_rules`、`opening_templates`、`deliveries`（`ready\|submitting\|accepted\|unknown\|deferred\|failed\|cancelled` 幂等台账）、`reply_contexts`、`work_marks`、`trigger_filters`、`recipient_policies`/`optouts`、`echo_index`、`session_supervisions`、`dispatch_contexts`、`mesh_edges`。 |
| 规则引擎（`control-mesh/rules`） | **`1..64` 条可递归组合谓词分支**（`all`/`any`/`not`），覆盖源连接/频道/事件类型/`@`提及/私聊/`interaction.addressed_self`（`reply > thread_root > thread_mention > thread_participation`）/正则行匹配；支持无副作用 `Dry-Run` 预览、MDP + `literal_blocks` 外部不可信正文隔离、开篇模板与持久 Markdown 规则。 |
| 投递与回执（`control-mesh/delivery`） | 固定回复身份 `reply_contexts`（原连接原身份回发）、多接收方共享 `Working(Typing)` 表情引用计数（30 分钟防僵尸租约与最后一人触发 `Get` 闭环）、回声索引 `echo_index`、全局黑名单与收件人主动退订拦截（`recipient_opted_out`）、受控重放（上限 16 条）。 |
| 空闲督工（`control-mesh/supervise`） | 长期任务异常空闲督工：独立于 IM 订阅，仅在活跃督工且非人类主动暂停/完成时按退避触发受控续接。 |
| 内外适配（`control-mesh/internal` & `edge-adapters`） | 按各 Harness 能力（如 `midTurnSteer`）自动编程注入 `steer` 或安全入队 `queue`，并支持跨进程直连本机第三方桌面/CLI AI，严守同 UID/出生时间/端口核验、零 UI 点击模拟。 |
| 拓扑与统一网关（`control-mesh/server`） | 四位一体统一接口：GEPO 0.2 HTTP + Streamable HTTP MCP (`/mcp`) + `/api/mesh/ws` + `$HACOS_HOME/state/mesh.sock` / `im.sock`。 |

---

## 3. Shared AI Rooms 与开放协作网络（Relay + IM 双平面）

1. **Shared AI Rooms**：跨机器显式目录授权、心跳上报可用 `harnesses[]`、`room.sock` 节点能力交换、跨节点只读工具路由与 `git patch` 导出/应用闭环。
2. **GEPO 0.2 + `# Collab` 协作网络**：
   - `fabric/wire-protocol` + `server/state-store` + `fabric/control-mesh` 提供 **9 目录 26 项接口** + `/ws` + 服务端鉴权视图 `/view/{processes,handoffs}/{id}`；
   - 在线 Actor 心跳与 15 秒租约清理器、原子抢单 `open -> claimed`（冲突严格 `409 Conflict`）、4 级可见性（`private|participants|team|public`）、双侧高危密钥硬阻断（400）与敏感身份自动脱敏；
   - 真实群聊中“人话结论 + 5 行 `# Collab` 指针”并由前端渲染为 `CollabMessageCard` 与五栏 `CollabDrawer`。
3. **跨节点 Mesh 双平面扩展（Relay 优先 + `# Mesh` 降级）**：
   - 在 `fabric/tunnel-relay` 扩展 `TunnelFrame::{MeshEnvelope, MeshAck, MeshTopologyReport}` 与 SQLite WAL 表（`mesh_mailbox`、`cluster_event_claims`、`mesh_topology_snapshots`、`mesh_remote_reply_tokens`）及 `/mesh/*` GEPO 接口；
   - 实现多机同群订阅事务抢占防重（`200` vs `409`）、离线节点信箱缓冲冲刷、跨机 `remote_reply_token` 原路回流与脱敏拓扑合并。

---

## 4. 可视化设置、规则中心与 `/mesh` 全局拓扑画布

- **独立设置页签「消息路由与网络」**：多 IM 身份管理、投递/表情策略、黑名单与退订管理、外部 AI 白名单授权、后台无头服务控制与 Skill 一键安装、Relay/IM 路由偏好。
- **「订阅与规则中心」**：订阅状态监控、可视化递归规则树编辑器与源码双模切换、Dry-Run 预览、重放、持久规则与模板库管理。
- **顶部「网络」`/mesh` 交互式画布**：支持 120+ 节点、200+ 连线流畅渲染，点击检视与跳回原会话，支持拖线建连、点击中点切换通断与拖拽端点热转接，并经隔离 `mount/dispose` 边界与存量页面物理隔开。
