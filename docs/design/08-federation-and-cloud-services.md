# 08 · 联邦协议、云端服务、PR 自动审查与团队配置中心

> 本文档定义 **Hacos** 的 Ed25519 联邦网关（`fabric/federation-hub`）、云端服务（`apps/hacos-server` / `hacos-hub` + `server/*`）与 GitHub PR 自动审查体系（`review/{github-client,pr-review}` + `apps/hacos-review`）。

---

## 1. 通用互信 AI 联邦协议（Federation Hub v1）

`fabric/federation-hub` + `apps/hacos-server`（二进制 `hacos-hub`）作为领域无关的 **Federation Hub**，以密码学级双向认证打通外部自治集群与组织知识：

- **双向 Ed25519 防篡改认证**：
  - 请求方与 Hub 对每次 HTTP 调用规范串（`METHOD\nPATH\nTIMESTAMP\nNONCE\nSHA256_HEX(BODY)`）进行双向签名与 ±60s 时间窗口 + 一次性 `X-Fed-Nonce` 重放校验；
  - 持久 WebSocket（`/federation/v1/ws`）连接先完成 `WS_CHALLENGE\n{nonce}` 双向挑战再开放反向工具 RPC。
- **顾问推理（`/federation/v1/ai/infer`）**：按 `(peer_id, scope_key)` 保持会话连续性，汇聚可公开的 `<global_decision_context>`（公开群聊、共享文档/评论、PR 审查历史、联邦事件与在线 Peer 实时反向工具），严格 fail-closed（绝不静默降级）。
- **严格隐私墙**：彻底剔除 `privacy_mode` 群组、私聊（P2P）与个人私有 `user_memory`；反向 RPC 与顾问护栏剥离所有个人出站写工具，工作建议必须经 `/federation/v1/work/proposals` 人工审批门禁。
- **演进方向**：将本地 Mesh 控制节点（`hacosd` / `fabric/control-mesh`）通过 Ed25519 Peer 注册标准接入 Federation Hub，实现跨团队可审计知识问答与提案联动。

---

## 2. GitHub PR 自动化审查体系（`review/pr-review` + `apps/hacos-review`）

由 `apps/hacos-server`（Webhook 调度与状态库）+ `apps/hacos-review`（GitHub Action 审查二进制 `hacos-review`）构成双入口共享架构：

1. **双入口同核心**：
   - **GitHub App Webhook（`/webhook/github-app`）**：验签与校验身份后经 `server/job-queue`（Apalis + SQLx）异步调度；
   - **GitHub Actions Workflow（`hacos-review`）**：在不可信 PR 代码不执行的前提下，通过 OIDC 与可信 base/head Git Object 元数据+变更 blob SHA 校验提交快照给后端；无完整源码上下文时强制停止审查，绝不退回“只看 diff 瞎猜”。
2. **耐久性、隔离执行与幂等回读**：
   - Worker 采用租约锁 + `pending` outbox 重投；
   - 审查调用完全冷启动、零工具、零记忆、零外部网络的隔离无状态审查内核；
   - 发布前再次核对 PR head/open/draft 状态（变化则标为 `superseded`），发布时只用 `COMMENT` review 并凭不可见 HTML marker 回读对账，以实际 GitHub review thread `isResolved` 为唯一解决凭据，维护独立的审阅事实库。

---

## 3. 云端配置中心、个人账号执行与团队协作扩展

1. **个人账号隔离执行（`server/personal-vault`）**：
   - 独立的 AES-GCM 多版本密钥 + 持久化状态库，通过飞书 OAuth 授权确认与细粒度 GitHub/Lark 凭据绑定执行个人代码与文档任务；
   - 凭据与私钥永不注入模型进程或日志，机器人仅可通过低权限 `/proposals` 暂存建议供本人网页单次或按任务确认执行。
2. **Hacos 云端配置中心**：
   - 支持设置「配置」三页签：**团队**（草稿/差异/发布/撤回/回滚）、**个人**（跨设备加密同步/显式启停/冲突保留导出）、**当前项目**（区分下轮预览 vs 本轮已采用/按目录加载/同名覆盖）；
   - 持续完善多节点加密配置同步与冲突解决体验，并逐步支持公共技能索引与配置备份。
3. **团队多用户协同扩展（规划中）**：
   - **团队服务器 / 多用户预设**：支持多成员共用服务器与分布式审批链（`approve` scope）；
   - **多客户端并发审批同步**：同会话多端打开时先审先得并即时撤回他端待审批卡片；
   - **无账号只读访客视图（Guest Mode）**：签发带 TTL、物理剔除系统/团队/项目规则层的只读短期链接；
   - **通用 Webhook 入站连接器模板 & 死信重试**；
   - **第三方远端 Agent 市场准入与贡献度量**：静态能力声明、出站载荷预览及基于真实域事件的用量审计。
