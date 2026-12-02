# 第 7 章：常见团队场景配方与故障排障手册

> **阅读导引**：本章前半部分提供四套按团队规模与使用场景拆分的开箱即用配置配方，后半部分汇总覆盖 12 类高频异常的「症状 → 常见根因 → 排查命令 → 修复动作」排障矩阵。

---

## 7.1 四套开箱即用团队配置配方

### 配方一：个人开发者零外部依赖本地工作台

适合单机专注研发、终端 TUI 与本地 12 类文件分析，不依赖云端 Hub 或飞书账号：

```sh
# 1. 初始化并启动仅监听回环与本地 UDS 的守护进程
hacosd --check-init
hacosd --listen 127.0.0.1:4096

# 2. 登记本地模型凭据（写入 0600 权限的 ~/.hacos/auth.json）
hacos auth login --provider openai --token "$OPENAI_API_KEY" --label personal

# 3. 终端 TUI 或纯 Rust 原生桌面按需接入
hacos                  # 嵌入式 ratatui 终端工作台
bun run dev:desktop    # 原生桌面应用（Stable 通道）
```

> 若希望开机常驻，可执行 `hacos service daemon install` 注册本机守护进程服务。

---

### 配方二：工程团队自托管 `hacos-hub` + Caddy + `systemd`

适合 5–50 人研发团队搭建私有开放协作网络、GEPO 0.2 节点调度与 `/t/{route_id}` 反向隧道中继：

1. **创建受限运行用户与只读环境目录**：
   ```sh
   sudo useradd --system --home /var/lib/hacos-hub --shell /usr/sbin/nologin collab
   sudo install -d -m 0750 -o root -g collab /etc/hacos-hub
   ```
2. **写入 `/etc/hacos-hub/env`（权限 `0640`，属主 `root:collab`）**：
   ```ini
   COLLAB_BIND_ADDR=127.0.0.1:8080
   COLLAB_DB_PATH=/var/lib/hacos-hub/hacos-hub.db
   COLLAB_BOOTSTRAP_TOKEN=<strong-random-bootstrap-token>
   COLLAB_PUBLIC_URL=https://collab.example.com
   RUST_LOG=hacos_server=info,tower_http=info,runtime=info
   ```
3. **直接复用仓库模板 [`deploy/hub/hacos-hub.service`](../../deploy/hub/hacos-hub.service) 与 [`deploy/hub/Caddyfile`](../../deploy/hub/Caddyfile)**：
   - `hacos-hub.service` 已开启 `NoNewPrivileges=true`、`ProtectSystem=strict`、`ProtectHome=true`、`PrivateTmp=true` 与 `StateDirectory=hacos-hub`；
   - `Caddyfile` 通过 `{$COLLAB_DOMAIN}` 自动签发 HTTPS 证书并配置 `flush_interval -1` 保障 SSE 与 `/ws` 实时流不被缓冲；
4. **成员签发与热备**：使用管理员引导口令为每位工程师或 CI Runner 签发独立成员 Token，并通过 `sqlite3 /var/lib/hacos-hub/hacos-hub.db ".backup /backup/hacos-hub-$(date +%F).db"` 做每日在线热备。

---

### 配方三：非研发与产品/运营团队办公协同

适合日常处理 `.docx` / `.xlsx` / `.pptx` / `.pdf`、梳理飞书长线程并用零外发草稿加速沟通的成员：

- 在工作台直接打开普通本地目录（无需 `git init`）；
- 所有文档与附件均在 `runtime/local-reader`（`16 MiB` 单文件上限 + `WorkspacePathGuard`）沙箱内只读渲染，拦截未知外部 URL scheme；
- 飞书群内分析一律使用嵌入式 `ImInlineAiCardElx` 生成 `draft_reply` 草稿，人工复核后再点击发送，物理杜绝误发。

---

### 配方四：源码贡献者离线 CI 与纯栈门禁流程

修改任意 Rust crate、`server/schemas/`、`brand/brand.toml`、`ui/` Eliscript 组件或文档后，按下列顺序一次验证到位：

```sh
# 1. 冷缓存环境先预取 Rust 锁依赖与前端工作区依赖（已预热环境可跳过）
cargo fetch --locked
cargo x --no-auto ui-install

# 2. 一次性跑通完整离线 CI（clippy + test-rust + elide-build + lint + test-ui + 三端构建 + check-prepush-strict）
CARGO_BUILD_JOBS=4 cargo --offline x --no-auto ci
```

若仅需定向快速回归，可单独执行 `cargo --offline x codegen-check`、`cargo --offline x brand-assets-check`、`cargo --offline x test-ui` 或 `CARGO_BUILD_JOBS=4 cargo --offline x test-rust`。

---

## 7.2 故障排障速查矩阵

| 症状 | 常见根因 | 排查命令 | 修复动作 |
|---|---|---|---|
| `hacos` 或桌面端无法连接守护进程 | `hacosd` 未运行，或 `HACOS_HOME` / 发布通道目录（`~/.hacos` vs `~/.hacos-beta` / `~/.hacos-nightly`）不一致 | `hacosd --check-init`；查看 `$HACOS_HOME/state/daemon.json` 是否存在及 PID 是否存活 | 启动 `hacosd --listen 127.0.0.1:4096` 或 `hacos service daemon install`，确认 `--data-dir` / `HACOS_HOME` 与桌面通道一致 |
| 访问 `/api/v1/uds/*` 或本地 UDS 报权限拒绝 / 连接失败 | `desktop/` 目录权限非 `0700`、socket 非 `0600`，或 `hacosd` 由不同系统用户拉起 | `ls -ld ~/.hacos/desktop ~/.hacos/desktop/*.sock ~/.hacos/state/mesh.sock` | 停止异主进程并由当前用户重启 `hacosd`，确保 `desktop/` 为 `0700`、全部 `*.sock` 为 `0600` |
| 关闭桌面窗口后，`hacosd` 仍在后台运行 | **预期架构行为**——桌面退出默认脱离（detach）保留守护进程以维持 IM 长连接与运行中回合 | `hacos mesh status` 或 `hacos session list` | 正常无需处理；若确需彻底关闭，通过 `hacos service daemon status` 停止服务或向 `daemon.json` 中的 PID 发送 `SIGTERM` |
| 飞书内 Inline AI 执行完成后没有直接发出消息 | **物理安全边界**——Inline AI 仅挂接 `draft_reply` 工具，禁止直接外发 | 检查飞书对话框草稿输入栏 | 人工核对草稿内容后点击发送；若需自动化触发规则，请在 Control Mesh 规则中显式配置并审定 |
| 手机配对 `hacos pair --remote` 失败，或隧道访问返回 `409` / `410` | 未提供 `--route <ROUTE_ID>` / 完整 `/t/{route_id}` URL；`409` 为一次性配对码重复兑换，`410` 为桌面端已撤销隧道 | `hacos tunnel public-url --route <ROUTE>`；检查 `hacos tunnel run` 进程状态 | 确认电脑端 `hacos tunnel run` 在线，重新运行 `hacos pair --remote --route <ROUTE>` 生成新配对链接 |
| Android 经局域网或 USB `adb reverse` 访问报明文 / Mixed Content 拦截 | `mobile/capacitor.config.json` 将 `androidScheme` 设为 `"https"`，直接请求未反代的明文 `http://` 会被安全上下文拦截 | `adb reverse --list`；检查 `mobile/capacitor.config.json` | 局域网与外网统一走 HTTPS 反代或隧道；USB 调试本地回环时先配置反代或在本地 Android 工程按需开放回环明文后执行 `adb reverse tcp:4096 tcp:4096` |
| Web 客户端跨域请求 `hacosd` 被 CORS 拒绝 | 请求来源不在内置本地/移动 WebView 允许列表中 | 检查浏览器控制台 `Origin` 头与 `hacosd` 启动环境 | 启动 `hacosd` 前设置逗号分隔的 `HACOS_CORS_ORIGINS="https://your-origin.example.com"` |
| macOS Computer Use 读不到界面元素或密码框内容为空 | 未授予系统“辅助功能”权限，或目标控件属于物理屏蔽的 `AXSecureTextField` / 敏感授权框 | 桌面菜单 **Help → Check Computer Use Permission** | 在“系统设置 → 隐私与安全性 → 辅助功能”勾选对应桌面应用；密码框与系统授权窗口设计上永不暴露给 AI，须本人手动输入 |
| `codegen-check` 或 `brand-assets-check` 退出非 `0` | 修改了 `server/schemas/` 或 `brand/brand.toml` 但未重新生成对应派生文件 | `cargo --offline x --no-auto codegen-check` / `brand-assets-check` | 运行 `cargo --offline x --no-auto codegen` 或 `brand-assets` 同步生成产物后一并提交 |
| `lint-elx.eli` 提示 `elide/compiler missing for .elx check` | 尚未构建 `ui/elide/packages/*/dist` 运行时输出 | 检查 `ui/elide/packages/compiler/dist/index.mjs` 是否存在 | 运行 `cargo --offline x --no-auto elide-build` 或直接运行 `cargo --offline x --no-auto ci` |
| `check-prepush` 报 `unexpected non-manifest JavaScript file` 或 `disallowed source` | 仓库内新增了 `.ts`/`.tsx`/`.py` 或未登记在 `hacos.manifest.toml` 的 `.js`/`.mjs`（例如把构建生成的 JS 提交进了仓库） | `git status` 与 `cargo --offline x --no-auto check-prepush` | 删除生成产物或改用纯 Eliscript（`.eli`/`.elx`）编写源码；严禁提交预编译 JS 到仓库 |
| `hacos-review review` 启动即退出，或评审缺少本地 Diff 上下文 | 缺少 `REVIEW_MODEL_API_KEY` / GitHub App 私钥；或 `--repo-dir` 非有效 Git 检出目录导致回退为空差异 | 检查环境变量与 `git -C <repo-dir> status` | 补齐 `REVIEW_MODEL_API_KEY` 与 `--private-key-pem`（或 `GITHUB_APP_PRIVATE_KEY_PEM`），确认 `--repo-dir` 指向完整检出仓库后再加 `--publish` |
