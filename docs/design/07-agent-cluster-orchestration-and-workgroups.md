# 07 · Agent 集群编排、一等工作组、独立验收裁决与集群资源治理

> **定位**：**规划中的 Agent 集群控制平面扩展**
> 本文档定义 Hacos 面向复杂多阶段工程任务的四大集群控制平面支柱：**DAG 任务编排器**、**一等工作组（Workgroup/Swarm）**、**证据驱动的独立验收裁决（Evaluator/Verdict）** 与 **集群资源及故障治理**。

---

## 1. 从单点协作走向集群编排

现有 `Agent Mesh` 与 `Collab` 已覆盖实例互发现、按规则路由 IM 事件、避免多机重复认领同一条群消息及共享开发时间线，面对复杂工程与长周期任务仍需以下四项集群控制能力：

| 现有机制 | 已解决的问题 | 尚未覆盖的集群能力缺口 |
|---|---|---|
| `subscription_groups`（`round_robin` / `least_busy` 等） | 一条入站事件选 1 个接收者投递 | 无法把一个复杂目标拆成多阶段、有前后依赖关系的并行 DAG 任务图 |
| `broadcasts/claim` & `handoffs` | 扁平抢单与点对点交接 | 缺乏围绕同一目标的多角色持久化团队（Coordinator / Developer / Reviewer / Tester） |
| Worker 自报 `done` + 异常空闲督工 | 防止会话无故停摆 | 缺乏“不信任 Worker 自述、必须经独立验证器收集客观证据才判定通过”的裁决闭环 |
| 单会话 Token/步数上限 | 防止单会话失控 | 缺乏跨节点/跨引擎的全局并发槽位、费用/CPU/内存配额、锁回收与节点宕机故障转移 |

---

## 2. 集群级任务拆解与 DAG 编排器（Cluster Orchestrator）

### 2.1 分层定位
- **复用现有执行节点，不重造模型循环**：Orchestrator 不替代 `AgentHarness`（Codex / Claude / Pi / Native / Cloud），而是通过 `hacosd` + `fabric/control-mesh` 对外暴露的统一注册表与执行接口调度节点。
- **核心实体**：
  - `ClusterRun`：一次集群级总目标运行实例（绑定目标描述、总预算、全局验收契约、审批策略）；
  - `TaskNode`：DAG 中的原子可执行单元（声明 `required_capabilities`、`role`、`workspace_scope`、`write_lock_key`、`depends_on[]`、`acceptance_contract`）；
  - `ArtifactEdge`：上游节点向下一跳节点传递的强类型工件引用（Patch Diff、Schema 校验报告、测试产物清单，严禁只传空泛自然语言“我做好了”）。

### 2.2 调度与冲突隔离规则
1. **写锁与工作树隔离**：凡涉及工作区写入（R1+）的同仓并行 `TaskNode`，禁止在同一工作目录并发写盘——调度器强制按 `worktree_lock_key` 互斥或自动分配独立共享副本/隔离分支（如 `_worktrees/<run>-<task>/`）；纯只读审查/分析节点允许共享目录只读并发。
2. **能力与负载感知派发**：就绪队列（所有前置依赖已 `verdict_passed`）按能力标签、引擎健康度、所在机器算力与并发配额匹配最优空闲/可执行节点。
3. **动态重规划入口**：当某个下游节点因外部约束或前置假设失真失败时，Orchestrator 将失败证据冒泡至规划节点执行局部子图重写（Partial Re-plan），保留已完成节点产出（符合阶段成果保护原则）。

---

## 3. 一等工作组（Workgroup / Swarm）协作模型

针对需要多 Agent 持续深度协作的项目，在现有 `Collab` 与 `mesh_agents` 之上建立一等 **Workgroup**：

### 3.1 显式角色花名册（Role Roster）
每个 Workgroup 绑定明确且互不越权的角色实例（可绑定本机不同 AI 工具、不同模型或远端节点）：
- **Coordinator（协调者）**：持有总目标、维护阶段清单（Step Checklist）、拆派与裁决子任务、汇流整合（不与并行作者争抢同一文件写权）；
- **Authors / Implementers（实现者）**：按工作区隔离策略在各自独立目录/分支并行编写代码或资料；
- **Reviewer / Verifier（独立核查与验证者）**：仅以只读或受控测试身份独立核查实现、运行全量测试并产出可追溯证据；
- **Monitor（可选巡检守卫）**：周期性检查工作组是否出现静默僵持、等待超时或互锁，必要时精确唤醒阻塞责任方（而非全员群发唤醒浪费配额）。

### 3.2 共享消息板与阶段汇流
- **共享消息板（Board）**：组内所有成员订阅同一个轻量状态板与 `@mention` 寻址；不直接把完整长上下文互相转贴，一律传递文件锚点、Git SHA 与工件 ID。
- **确定性合流与清理**：工作组内某一阶段全部并行作者经 Verifier 放行后，由 Coordinator 或合并流水线按顺序执行 rebase / 测试复验 / 合并进目标分支，随后立即回收临时 worktree 与分支，禁止遗留“幽灵分叉”。
- **前端可观测性（规划融入 `/mesh`）**：在 `/mesh` 画布新增「工作组视图 / 阶段泳道 + 共享面板」，一键查看目标、成员状态（`working` / `waiting` / `blocked`）、锁持有情况与验收时间线。

---

## 4. 证据驱动的独立验收裁决闭环（Evaluator / Verdict Loop）

借鉴并收敛严格管理控制理念，确立**“Worker 完成声明不等于系统事实”**的铁律：

```text
TaskNode 实现提交 ─► Worker 仅可标记 "ready_for_verdict"
                         │
                         ▼
               独立 Evaluator 执行验证契约
        (真实编译 / 测试 / 静态扫描 / UI 或 API 实测 / 产物检查)
                         │
          ┌──────────────┴──────────────┐
          ▼                             ▼
    Verdict = PASS                Verdict = REJECT / BLOCKED
   解锁下游依赖节点             附具体失败行号、复现命令与日志切片
   归档证据签名记录             打回原 Worker 或重派同能力替补节点
                               (连续 N 次失败则升级人工裁决)
```

1. **强验收契约（Acceptance Contract）**：每个 `TaskNode` 在创建时即明确“做到什么算过”（必填命令列表、期望退出码、关键文件/接口断言、禁止静默跳过规则），Evaluation 过程禁止 Worker 自己篡改判定用例或测试基线。
2. **证据不可伪造**：Verifier 输出的通过判定必须关联当次执行后的真实工作树状态与完整日志引用，且当修改再次发生时先前验收立即失效，必须重新取证。
3. **打回防死循环护栏**：连续多次（可配置上限，如 2 次）同因打回直接中止自动重派并生成完整现场诊断报告交由人类或 Coordinator 重新决策，绝不无限空转烧配额。

---

## 5. 集群资源、配额与故障治理

1. **全局并发与主机负载保护**：
   - 按机器（CPU/内存压力/footprint）、按引擎/账号（如单供应商并发槽位与速率限制）设置最大并发上限；当主机触发内存高水位时自动暂停新建重型编译/构建节点并在压力回落后从断点安全续接。
2. **预算、配额与优先级队列**：
   - `ClusterRun` 支持设置总 Token 预算、估算费用上限、最大执行步数与时间硬截止；支持紧急任务高优插队，低优长期任务可安全降速让路。
3. **心跳租约与节点故障转移（Failover）**：
   - 继承 `fabric/control-mesh` 15 秒租约模型，每个执行中 `TaskNode` 绑定 `(node_id, lease_epoch, lease_expires_at)`；
   - 若远端节点失联超期或进程异常退出，Sweeper 回收工作锁并查询节点最后一致检查点：只读/幂等节点自动故障转移（Failover）至同一能力在线节点；含未确认写副作用的节点先锁定状态并按「未知态先查后定」核对实际 Git/文件现场后决定续跑或人审。
4. **死信队列（DLQ）与熔断器**：
   - 当某类引擎或远端节点短时间连续失败率超阈值时触发集群级熔断（停止继续路由并切备用引擎/节点）；不可自动恢复的任务转入集群 DLQ 供人工检视与一键重试。

---

## 6. 分步演进规划

- **单机多成员编排与独立验收**：在 `fabric/control-mesh` 与 `hacosd` 内承载 `ClusterRun` / `TaskNode` DAG 状态机、worktree 锁与 Verifier 闭环。
- **Workgroup 共享板与 UI 融合**：把角色花名册、阶段状态与汇流操作接入 GEPO 0.2 / `/mesh` 拓扑视图与 MCP 工具集。
- **跨机集群与联合联邦**：打通跨机能力/负载发现、跨节点 Failover 与 [`08-federation-and-cloud-services.md`](./08-federation-and-cloud-services.md) 的联邦提案协作。
