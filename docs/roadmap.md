# Hacos 能力全景与演进路线图

> 本路线图汇总 **Hacos** 当前代码底座能力与后续核心演进里程碑。

---

## 1. 全域能力矩阵

| 领域 | 当前底座能力（仓库路径） | 后续重点演进 |
|---|---|---|
| **多引擎 Harness 与上下文桥** | `runtime/{agent-engine,llm-gateway,mcp-host,memory-store,patch-engine,pty-daemon,local-reader,workspace-session,sandbox-exec,skill-engine,tool-runtime}` 与 `apps/hacosd` | 持续增强高并发多智能体 DAG 协同调度 |
| **本地工作台、UDS 桥与应用原语** | `apps/hacos-desktop`（`tao`+`wry`+`muda`+CDP+Swift CU）、`apps/hacos-cli`（CLI+`ratatui` TUI）、`ui/{elide,theme,bridge,kit,reader,app,build,locales}`（`.eli`/`.elx` 三栏双轨、虚拟滚动、9 种内置语言、12 类阅读器、协同浏览器、190 飞书动效表情、5 组 UDS） | Seatbelt 硬化、Computer Use 截图兜底与回放、多任务分栏、工作项看板 |
| **Role/Mode 与会话/上下文进阶** | `chat`/`work`/`plan`、L0–L5 结构化上下文、遥测挂点与溢出守卫、Inline AI 零外发隔离、定时面板 | 自定义 Role、`Goal`/`Roadmap` 模式、树状分支会话、本地 Checkpoints、队列合并 UI |
| **飞书 IM、Mesh 与开放协作** | `channels/channel-lark`（含本地乐观写队列与失败回滚 `optimistic_queue.rs`）+ `fabric/control-mesh` + `apps/hacosd`（17 表控制面与规则引擎）+ `edge/` + `Shared Rooms` + `ui/app/src/{im,collab,rooms,mesh}/` | 多通道（`channel-{mail,wechat,web}`）外部适配器扩展、多端并发审批、Guest Mode、Webhook DLQ |
| **Agent 集群编排与工作组（`07`）** | 已有 `subscription_groups` 单点路由、广播认领与单会话空闲督工 | **DAG 任务编排器、worktree 锁隔离、一等 Workgroup/Swarm、独立 Evaluator/Verdict 闭环、全局预算与 Failover/DLQ** |
| **云端服务、PR 审查与联邦** | `apps/hacos-server`（`hacos-hub`）+ `apps/hacos-review` + `server/{api-gateway,job-queue,kb-gateway,personal-vault,state-store}` + `review/{github-client,pr-review}` + `fabric/federation-hub` | 多节点配置同步完善、集群接入 Federation、Team Server 扩展 |
| **反向隧道、Iroh 与移动端** | `fabric/tunnel-relay` + `0x01` 流、`/t/{route_id}`、`PushCrypto v1`、Iroh P2P、`mobile/`（Capacitor Android/iOS + `native-bridge.eli` + `ui/dist-mobile`）与 Relay/Direct 双轨 | 生产 APNs/FCM/VAPID 发布密钥注入、独立原生宿主深嵌接按需扩展 |
| **文档与办公协同工作流（`10`）** | 非 Git 文件夹、Office 渲染+AI 动作、快捷模板、清单提取、定时任务面板 | 双向文档导出/批注回写、飞书日历/Base 联动、团队共享 KB 索引与模板同步 |
| **Rust 后端 + Eliscript UI 双栈架构（`11`）** | Rust 2024 workspace（`core`/`runtime`/`fabric`/`channels`/`review`/`edge`/`server`/`apps`/`tools`）+ Eliscript（`.eli`/`.elx`）UI 与 `ui/build` 构建流水线 + `hacos-{x,dev}` 校验脚本 | 持续完善 `elide` 原语与多端工程能力 |

---

## 2. 近期与中远期演进方向

### 近期重点 · 核心集群编排与本地安全硬化
1. **Agent 集群 DAG 编排器与工作树锁底座**（对应 [`07`](./design/07-agent-cluster-orchestration-and-workgroups.md)）：
   - 在 `fabric/control-mesh` 与 `hacosd` 落地 `ClusterRun` / `TaskNode` / `ArtifactEdge` DAG 状态机与同仓写操作 `worktree_lock_key` 自动隔离；
   - 实现 **独立 Evaluator / Verdict 验收闭环** 与防空转上限升级人审机制。
2. **Agent Role 自定义与 `Goal` / `Roadmap` 模式**（对应 [`03`](./design/03-agents-roles-modes-and-tasks.md)）：
   - 支持项目级/全局自定义 `Role`（严格不突破 `L0`）；
   - 增加带可验证验收判据、总步数/时长硬上限与定期自评的 `Goal` 与 `Roadmap` 运行模式。
3. **本地执行引擎 OS 沙箱硬化**（对应 [`04`](./design/04-models-security-and-computer-use.md)）：
   - 强化 `runtime/sandbox-exec`（macOS Seatbelt / Linux Landlock / WASM）与权限策略双防线。

### 中期扩展 · 工作组协作、可观测性与办公导出增强
1. **一等 Workgroup/Swarm 与集群资源 Failover 治理**（对应 [`07`](./design/07-agent-cluster-orchestration-and-workgroups.md)）：
   - 完善 Coordinator / Author / Verifier / Monitor 花名册、共享消息板、阶段合并汇流以及主机/配额限流、节点掉线故障转移与 DLQ，并在 `/mesh` 增加工作组视图。
2. **上下文/会话深度可观测与长任务 Checkpoints**（对应 [`02`](./design/02-context-sessions-rules.md)、[`03`](./design/03-agents-roles-modes-and-tasks.md)）：
   - 基于 `L0–L5` 遥测与队列骨架，完善规则变更对比提醒、树状分支会话（分叉对比与合并）、可视化子 Agent 树监控、以及本地长任务断点与外部工作区冲突裁决。
3. **文档导出回写与 UI / Computer Use 增强**（对应 [`04`](./design/04-models-security-and-computer-use.md)、[`05`](./design/05-ui-applications-and-asset-standards.md)、[`10`](./design/10-office-work-scenarios.md)）：
   - 支持本地 Office 导出与批注回写、飞书日历/Base 联动自动化；
   - 补充声明式模型自动路由、安全审批规则归纳、Computer Use 截图兜底与操作帧回放、多任务分栏与工作项看板。

### 远期协同 · 联邦集成、团队服务器与知识库索引
1. **联邦集成与多用户团队服务器**（对应 [`08`](./design/08-federation-and-cloud-services.md)）：
   - 将控制节点作为 Peer 接入联邦中枢；支持团队多用户服务器、多客户端并发审批同步、Guest Mode 只读链接与通用 Webhook 模板/DLQ。
2. **团队共享资料库与模板同步**（对应 [`09`](./design/09-mobile-and-tunnel-architecture.md)、[`10`](./design/10-office-work-scenarios.md)）：
   - 完善移动推送生产密钥流水线与跨机调试，提供团队共享非 Git 资料库检索索引与自动化模板同步。
