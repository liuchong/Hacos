# 04 · 模型路由、安全审批边界、沙箱硬化与 Computer Use

> 本文档定义 **Hacos** 的多引擎模型路由、凭据隔离、R0–R5 风险控制与 Swift Accessibility Computer Use。（路线图见 [docs/roadmap.md](../roadmap.md)）

---

## 1. 多引擎供给与模型路由

1. **三类推理与执行通道**：
   - **云端协作引擎（`hacos-hub`）**：签名设备 Token（7 天有效期，可撤销）连接云端运行时，集成团队/个人云规则与 Lark 派单；右侧分离快捷按钮支持与主选择器独立锁定。
   - **本地托管执行引擎**：`pi-local`（工作区直接文件/命令）、`codex-local`（`codex app-server --stdio` JSON-RPC 2.0，严格禁用 Fast mode）等。
   - **直连多厂商 API**：OpenAI 兼容、Anthropic 等标准 Provider 与连通性探活。
2. **无损会中切换**：当前步骤结束后切换模型，按新上下文窗口重算预算并写入转录切换标记。
3. **凭据隔离**：所有私钥、OAuth Token、API Key 存于系统钥匙串或受保护原生区，仅通过 `model.sock` 向后台注入句柄引用。
4. **声明式自动路由（规划中）**：支持按任务类型（`coding`/`review`/`docs`）、语言或上下文大小声明自动选择最适配模型/引擎及降级回退策略。

---

## 2. 六级风险谱系（R0–R5）与本地双防线

| 级别 | 类别 | 典型动作 | 默认策略 |
|---|---|---|---|
| **R0** | 只读查询 | `read`、`grep`、`glob`、UI 控件只读观察 | 免审批 |
| **R1** | 工作区内写入 | 修改项目普通源码与文档 | 遵循目录与会话审批策略 |
| **R2** | 本地命令与进程 | shell 执行、包管理器、`app.focus` | 按目录与黑白名单确认或放行 |
| **R3** | 越界写入 / 系统 UI | 工作区外写入、系统设置变更、桌面输入点击 | **必须逐次确认**（Computer Use / 跨目录例外） |
| **R4** | 出站外部动作 | Git push/PR、发送 IM 消息、Webhook 外发 | **强制显式人工确认目标与正文** |
| **R5** | 不可逆高危 | 递归删除、读写敏感凭据文件、强覆写 | 默认拦截或强确认 |

### 既有防线与硬化规划
- **`WorkspacePermissionGuard`**：`realpath` 路径穿透解析、工作区 containment 校验、自动拦截 `.git/` / `.env*` / 私钥与越界 symlink；Lark 派单仅向云端上报项目短别名，永不发送本机绝对路径；只读审查审批策略仅放行严格只读核查工具。
- **OS 级 macOS Seatbelt (`sandbox-exec`) 可选硬化（规划中）**：为 `pi-local` / `codex-local` 等本地执行引擎提供按工作区动态生成的 `.sb` profile，实现文件系统写边界与外网出站的内核级强制兜底。
- **安全候选规则自动归纳（规划中）**：基于 R1/R2 历史人工审批轨迹，由后台离线归纳可收敛的白名单建议并经人工确认后启用（严禁对 R3–R5、Computer Use、子 Agent/远程委派自动放行）。

---

## 3. 原生 macOS Computer Use（`Hacos Computer Use`）

- **核心能力**（`native/macos/HacosComputerUse.swift`，由 `apps/hacos-desktop` 通过 `swiftc` 编译联动）：
  - 基于 macOS `AXUIElement` 可访问性树优先发现界面语义，焦点控件与输入框置顶重排；
  - **先观察后操作 + 焦点锁校验**：动作前核验观察快照 ID 与前台应用焦点，失配即中止；
  - **敏感界面物理屏蔽**：`AXSecureTextField` 密码框与系统支付/授权弹窗物理脱敏跳过，交由用户接管；
  - **授权自检菜单**：**Help → Check Computer Use Permission** 实时检测并直达系统辅助功能设置。
- **规划增强**：
  - **可选截屏兜底识别**：当自绘 Canvas / 游戏 / 无完整 AX 语义应用无法通过可访问性树定位时，经人工授权后结合局部截图坐标辅助定位；
  - **操作帧回放面板**：在会话流与右栏保留每次观察快照与点击靶点缩略图的时间线回放，方便审计与排障。
