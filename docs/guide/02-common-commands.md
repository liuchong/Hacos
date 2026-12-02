# 第 2 章：高频常用命令速查

> **阅读导引**：日常 80% 的工作只需要下面五组速查卡片。每条命令都标明了适用时机、可直接复制的完整写法与预期反馈；需要查冷门参数、环境变量或 HTTP/UDS 端点契约时，请直接翻到[第 3 章](03-command-and-config-reference.md)。

---

## 2.1 `hacos` 工作台与会话管理

| 何时使用 | 可直接复制的命令 | 预期反馈 |
|---|---|---|
| 启动交互式 `ratatui` 工作台 | `hacos` 或 `hacos tui --session <ID>` | 自动读取 `$HACOS_HOME/state/daemon.json` 并附着 `hacosd` 进入三区终端界面 |
| 只读规划模式分析代码库 | `hacos run "梳理鉴权中间件的边界风险" --workspace . --role reviewer --mode plan` | `L0` 层硬拦截所有写工具，仅做只读检索并输出分析结论 |
| 研发模式执行单轮任务并输出 JSON | `hacos --json run "为配置解析补充边界校验" --workspace . --role builder --mode build` | 创建或复用指定会话执行回合，输出机器可读 JSON 详情 |
| 创建、列举、查看或中止会话 | `hacos session create --workspace . --title "Auth Fix"` / `list` / `show <ID>` / `abort <ID>` | 返回会话 ID、摘要列表、消息记录或安全中止回执 |
| 导出完整会话转录留档 | `hacos session export <ID>` | 输出该会话的完整消息列表、元信息与状态 JSON |
| 登记或查看本地模型凭据 | `hacos auth login --provider openai --token "$KEY" --label work` / `hacos auth list` | 以 `0600` 权限写入 `$HACOS_HOME/auth.json`；`auth list` 脱敏展示，绝不回显明文密钥 |
| 查看内置 Role / Mode 与模型目录 | `hacos agent roles` / `hacos models` | 返回 5 种角色（`builder`/`planner`/`reviewer`/`analyst`/`coordinator`）、3 种模式与可用 Provider |
| 显式附着指定守护进程地址 | `hacos --url http://127.0.0.1:4096 --token "$TOKEN" --json session list` | 绕过 `daemon.json` 直连目标守护进程，便于脚本管道集成 |

---

## 2.2 `ratatui` 终端工作台快捷键

下列按键直接对应 `apps/hacos-cli/src/tui/keybinds.rs` 中的实际绑定：

| 按键 | 适用状态 | 行为说明 |
|---|---|---|
| `Ctrl+C` / `Ctrl+Q` | 全局 | 退出 TUI 客户端（后台 `hacosd` 继续保持脱离存活） |
| `Tab` / `Shift+Tab` | 全局 | 顺次切换焦点区域 / 循环切换工作模式 |
| `Ctrl+D` | 全局 | 展开或折叠右侧 Diff 预览面板 |
| `PageUp` / `PageDown` | 全局 | 向上 / 向下滚动消息流 5 行 |
| `Alt+Up` / `Alt+Down` | 全局 | 切换到上一条 / 下一条会话 |
| `Enter` / `Shift+Enter` | 输入框 | 提交当前草稿 / 在输入框内换行 |
| `a` / `s` / `d` / `Esc` | 工具权限审批弹窗 | 批准本次 / 本会话允许（`allow_session`）/ 拒绝（`deny`） |
| `Up`/`k`、`Down`/`j`、`Enter` | Question 澄清弹窗 | 上下移动候选选项并确认提交 |

---

## 2.3 守护进程、三通道桌面与移动端隧道

| 何时使用 | 可直接复制的命令 | 预期反馈 |
|---|---|---|
| 冷启初始化并验证状态库 | `hacosd --check-init` | 初始化 `mesh.sqlite` 与 2 套内置模板，打印 `status: "ready"` JSON 后退出 `0` |
| 前台启动本地统一守护进程 | `hacosd --listen 127.0.0.1:4096` | 写入 `state/daemon.json`（`0600`）并拉起 HTTP/SSE/WS 与 6 组 UDS |
| 安装 / 查看 / 卸载本机常驻服务 | `hacos service daemon install` / `status` / `uninstall` | 注册或查询守护进程常驻状态，脱离桌面窗口持续运行 |
| 启动桌面端 Stable / Beta / Nightly | `bun run dev:desktop` / `bun run dev:desktop:beta` / `bun run dev:desktop:nightly` | 启动对应强调色与独立数据目录的纯 Rust 原生桌面窗口 |
| 无头校验桌面配置与守护进程附着态 | `cargo run --offline --locked -p hacos-desktop -- --headless-check --channel beta` | 打印 `channel`/`accent`/`dataDir`/`daemonAttached` JSON 后立即退出 `0` |
| 生成局域网配对 URI 与终端二维码 | `hacos pair --url http://<lan-ip>:4096` | 输出 `hacos://pair?url=...&token=...` 与 ASCII 二维码供移动端导入 |
| 打通外网反向隧道并生成远程配对码 | `hacos tunnel run --route <ROUTE_ID> --target http://127.0.0.1:4096` 后执行 `hacos pair --remote --route <ROUTE_ID>` | 建立经由 `hacos-hub` 的 `/t/{route_id}` 多路复用隧道并生成远程配对链接 |

---

## 2.4 Control Mesh、MCP Server 与开放协作

| 何时使用 | 可直接复制的命令 | 预期反馈 |
|---|---|---|
| 查询控制面健康态与外部适配器发现 | `hacos mesh status` / `hacos mesh discover` | 返回在线节点、外部 AI 实例与本地 UDS 可达状态 |
| 查看路由与订阅拓扑 | `hacos mesh topology` / `hacos mesh sub` | 输出节点连线、订阅组与当前规则路由拓扑 |
| 向运行中会话安全排队发消息 | `hacos mesh send --session-id <SID> --text "补充边界单测" --busy-policy queue`（外部实例另加 `--instance-id <ID>`） | 目标忙碌时自动排队或按策略介入，杜绝并发输入撞车 |
| 读取跨端消息上下文或执行规则 | `hacos mesh read --conversation-id <CID> --limit 20` / `hacos mesh rules --target-key <KEY>` | 返回近期上下文切片或目标绑定的执行规则 |
| 按原连接原身份回发并结束投递租约 | `hacos mesh reply --reply-context-id <RID> --text "已修复"` / `hacos mesh complete --delivery-id <DID>` | 原路回发文本并正常释放共享 `Working` 表情回执租约 |
| 以 stdio MCP Server 暴露本地工作台 | `hacos mcp serve` | 通过 stdin/stdout 提供标准 JSON-RPC 2.0 MCP 服务供外部 AI 客户端挂载 |
| 安装或校验内置 `hacos-mesh` Skill | `hacos skill install`（或 `--all`）/ `hacos skill status` | 将声明式 Skill 安装到 `.agents/skills`（`--all` 覆盖 5 类常见目录），不破坏已有非托管文件 |
| 直接调用 Collab 协作 JSON 路由 | `hacos collab --request-json '{"type":"status"}'` | 经 `mesh.sock` 路由至协作处理器并返回结构化 JSON |

---

## 2.5 源码开发、检验、测试与发布打包

| 何时使用 | 可直接复制的命令 | 预期反馈 |
|---|---|---|
| 列出全部工作区 `cargo x` 任务 | `cargo --offline x --list` | 打印 [`x.toml`](../../x.toml) 定义的所有任务与别名（`t`/`c`/`l`） |
| 运行 Rust 严格 Lint 与全工作区测试 | `CARGO_BUILD_JOBS=4 cargo --offline x clippy && CARGO_BUILD_JOBS=4 cargo --offline x test-rust` | 零 warning，全部工作区单测与集成测试通过 |
| 校验协议代码生成与三通道品牌资产 | `cargo --offline x codegen-check && cargo --offline x brand-assets-check` | 确认 `server/schemas/` 与 Rust/OpenAPI/`.eli` 零漂移，品牌资产一致 |
| 编译 `elide`、检查 Eliscript 与运行全端测试 | `cargo --offline x elide-build && cargo --offline x lint && cargo --offline x test-ui` | 编译 6 个 `elide` 包，零诊断检查 `.eli`/`.elx` 与 VS Code 扩展并跑通全套 `.test.eli` |
| 构建 Web、Mobile 与 VS Code 扩展产物 | `cargo --offline x build-ui && cargo --offline x build-mobile && cargo --offline x build-vscode` | 输出 `ui/dist`、`ui/dist-mobile` 并打包/冒烟验证 `hacos.vsix` |
| 打包全部 5 个发布二进制 | `cargo --offline x package`（或 `bun run pack`） | 将 release 版 `hacos`、`hacosd`、`hacos-desktop`、`hacos-hub`、`hacos-review` 汇总至 `target/brand-dist/` |
| 提交/推送前跑全套离线门禁 | `CARGO_BUILD_JOBS=4 cargo --offline x --no-auto ci` | 依次完成后端、前端、扩展与 `check-prepush-strict` 全部校验 |

需要查阅每个命令的完整标志、环境变量、路由路径与配置格式时，请继续阅读[第 3 章：完整命令、路由与配置参考手册](03-command-and-config-reference.md)。
