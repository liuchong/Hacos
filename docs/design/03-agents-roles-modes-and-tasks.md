# 03 · Agent 角色与模式、任务运行时、长任务检查点与调度

> 本文档定义 **Hacos** 的 Role×Mode 正交模型、7 类平级 `AgentHarness`、任务状态机与调度机制。（路线图见 [docs/roadmap.md](../roadmap.md)）

---

## 1. 角色（Role）与运行模式（Mode）正交模型

**角色（我是谁）** 与 **运行模式（怎么推进）** 相互独立、正交组合：

| 维度 | 分类 | 说明 |
|---|---|---|
| **Role（角色）** | `coder` / `reviewer` / `planner` / `assistant` / 自定义角色 | 绑定提示词追加段、工具白/黑名单与首选模型；受 `L0` 底线硬约束，不可降级安全门槛（支持基础角色，项目/全局自定义 Role 编辑器在规划中） |
| **Mode · `chat`** | 纯只读问答 | 禁用一切写工具，提供清晰模式切换引导 |
| **Mode · `work`** | 标准工程执行 | 按工作区路径守卫与会话审批策略推进 |
| **Mode · `plan`** | 只读规划与审查 | 生成结构化计划并等待用户审阅通过后切入执行 |
| **Mode · `goal`（规划中）** | 目标驱动自主循环 | 绑定可验证验收判据、定期自评进度、受总步数/时长与连续无进展停机护栏约束，高危动作逐次人工确认 |
| **Mode · `roadmap`（规划中）** | 里程碑对齐推进 | 围绕项目 `docs/roadmap.md` 组织跨会话交付、勾项与实测证据回写 |

---

## 2. 七类平级 `AgentHarness` 与真上下文共享

系统围绕统一运行时契约，将以下 **7 类执行引擎** 设为平级的一等 Harness：
- `NativeHarness`（原生内置循环）
- `CloudHarness`（云端协同网关）
- `Codex`（严格禁用 Fast mode）
- `Claude Code`
- `Pi`
- `agy`
- 通用 `ACP`

**跨引擎切换能力**：
- 通过 `session_harness_bindings` 游标与 `ContextBridge / ContextPacker` 实现增量包（`[Shared Context Delta]`）+ 原生 `resume thread_id` 接力，从引擎 A 切到引擎 B 再切回 A 不丢上下文；
- 统一流式输出、审批卡片、轮中纠偏（`steer`）、中途打断、前后一致的 Git/文件 Snapshot Diff，以及统一 MCP 工具注入。

---

## 3. 任务运行时与三模式输入分流

```text
pending ─► running ─┬─► await-approval ─► running
                    ├─► await-input    ─► running
                    ├─► paused         ─► running
                    ├─► completed / failed
                    └─► cancelled (任意时刻可强停)
```

1. **三模式输入**：
   - `interrupt`：安全停止当前流/等待原子工具收尾后立即以新意图重规划；
   - `append / steer`：在下一步骤边界无损并入上下文；
   - `queue`：暂存排队队列待终态按序消费。
2. **保护护栏**：`LoopGuard` 拦截连续重复失败调用与空转循环；写操作采用原子落盘语义；等待人工审批时不计入模型空闲超时。

---

## 4. 长期任务断点恢复与本地 Checkpoints

- **云端游标恢复**：携带 `(task_id, run_id, lease_epoch, event_seq)` 与 `ack_seq`，断线先探测本地真实状态再续传，绝不盲目重放写动作。
- **本地长期任务 Checkpoints（规划中）**：
  - 结构化记录已完成里程碑、剩余计划、上下文快照与 `resumable` 标志；
  - 恢复前执行工作区外部修改冲突检测（External Diff Check）并引导用户裁决；
  - 支持多工作日/总预算分段护栏与工作区互斥锁。

---

## 5. 子 Agent 协作与可视化监控

- **上下文投影（`ProjectionSpec`）**：仅传递 `L0`、子角色规则、`purpose` 目标与显式工件，过滤无关历史与敏感块；单向权限只降不升（不能从 `plan` 提权为 `work`）；审批冒泡至父会话且禁止自动审批学习；父停则级联停止全部子 Agent。
- **可视化子 Agent 树监控面板（规划中）**：实时展示活跃/暂停/结束子 Agent 树状关系、各自消耗、工具日志流与单节点暂停/终止控制。

---

## 6. 统一调度与定时任务引擎

所有定时与事件触发统一收敛为“**按受控预算与审批策略创建一次新任务/回合**”，已落地 `/api/experimental/automation/*` 后端引擎与设置页「定时任务」面板：
- 支持一次性绝对时间（`at`）、周期表达式（`cron` + `tz`）、固定间隔（`everyMs`）及常用模板；
- 离线错过策略（跳过或标注延迟补跑）与防重入跳过/排队保护；
- 会话归档自动停用关联定时器，删除会话前显式确认定时器去留。
