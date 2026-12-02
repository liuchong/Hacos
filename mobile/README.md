# Hacos 移动端 App（Android & iOS）

`@hacos/mobile` 基于 Capacitor 7 为 Hacos 提供原生 Android 与 iOS 壳工程，直接复用 [`ui`](../ui) 的 `--mode mobile` 构建产物（`dist-mobile`），并通过 `HacosMobileBridge` 接入原生安全存储、深链、分享与推送解密能力。

详细前后端与原生桥接契约见 [09-mobile-and-tunnel-architecture.md](../docs/design/09-mobile-and-tunnel-architecture.md)；完整使用教程与功能深解见 [第 4 章：核心功能深解](../docs/guide/04-features-deep-dive.md) 与 [第 5 章：移动端与办公实战](../docs/guide/05-in-action.md)。

---

## 核心能力

- **复用统一移动前端**：基于 `ui` 的响应式移动视图（`dist-mobile`），启动后直接进入连接/配对引导或已保存的桌面节点。
- **单手底部审批栏（`MobileActionBar`）**：支持在手机单手握持区直接切换已配对设备，并对工具执行/权限请求点击「批准」「始终允许」或「拒绝」（含震动反馈）。
- **原生桥接与运行时能力（`HacosMobileBridge` / `ui/bridge/mobile.eli` & `mobile/src/native-bridge.eli`）**：
  - 基于 Capacitor `@capacitor/preferences` / 内存态持久化多设备节点列表与访问凭据（系统钥匙串原生插件按后续发布按需接入）；
  - `hacos://` 深链唤起与路由（`session` / `approval` / `pair` / `share`）；
  - Android 系统分享（`ACTION_SEND` `text/plain`）直转新对话草稿；
  - 前台恢复 / 网络恢复（`appStateChange` / `networkStatusChange`）触发自动重连；
  - 原生 `PushCryptoDecryptor`（Android Java / iOS Swift CryptoKit）离线解密平台加密推送信封。

---

## 如何连接电脑端的 Hacos

首次在手机上打开 App 时会进入 **「连接到服务器」** 页面，支持三种连接方式：

### 方式一：局域网配对链接

1. 确保手机与电脑处于同一 Wi-Fi / 局域网（Mac 上 `hacosd` 或桌面端处于运行状态）。
2. 在电脑终端运行：
   ```sh
   hacos pair --url http://<lan-ip>:4096
   ```
   也可在桌面客户端「设置 → 服务器 / 远程访问」界面生成配对链接或二维码。
3. 在手机 App 粘贴 `hacos://pair?...` 配对链接并点击 **「连接」** 即可完成配对（原生相机扫码模块待后续按宿主接入）。

### 方式二：跨网远程隧道 + 飞书协同（外网随时连接）

1. 在电脑端「设置 → 服务器 → 远程访问」或通过 CLI 启用经由自建 Control Mesh Hub 的 `/t/{route_id}/*` 反向隧道，并运行：
   ```sh
   hacos pair --remote --route <route_id>
   # 或显式指定完整隧道路由 URL：
   hacos pair --remote --url https://collab.example.com/t/<route_id>
   ```
2. 手机粘贴配对 URI 或直接填写 `/t/{route_id}` 地址与守护进程令牌完成连接。
3. 支持通过 `/tunnel/nodes` 自动发现同一账号下关联设备节点，并在飞书中同步接收去重后的审批提醒与执行结果。

### 方式三：手动输入地址与令牌 / USB 调试

1. 在引导页底部点击 **「没有配对链接？ 使用密码」**。
2. 填写服务器 URL（局域网地址或隧道 `/t/{route_id}` 地址）与 `$HACOS_HOME/state/daemon.json` 中的守护进程令牌。
3. 如果通过 USB 数据线连接 Android 手机调试本机回环服务（如 `127.0.0.1:4096`），可先在电脑端执行端口转发，再在手机输入 `http://127.0.0.1:4096`（注：当前 `mobile/capacitor.config.json` 中 `androidScheme` 为 `"https"`，调试明文回环地址需按需在本地配置开启明文或改用 HTTPS 反代）：
   ```sh
   adb reverse tcp:4096 tcp:4096
   ```

> **提示**：当之前保存的电脑离线或 IP 变更导致首页显示「无法访问此服务器」时，直接点击下方 **「管理服务器连接」** 即可切换节点、重新配对或清理旧连接，无需卸载重装。

---

## 本地构建与真机安装

前置要求：根目录已安装锁定版本的 Bun（`1.4.4+`）、已在仓库根目录与 `mobile/` 目录分别安装工作区依赖（`cargo x --no-auto ui-install` 与 `bun install --cwd mobile`）、Android SDK（含 `adb`）或 Xcode + CocoaPods（iOS）。

### 1. 安装依赖并同步移动前端资源

```sh
cargo x --no-auto ui-install
bun install --cwd mobile
bun run --cwd mobile sync
```

该命令会执行 `ui` 的 `--mode mobile` 构建输出至 `ui/dist-mobile/`（同时在 Vite 打包阶段生成 `index.html` 与匹配的 `sw.js` 离线缓存），并运行 `cap sync` 同步 Android/iOS 原生工程文件。

### 2. Android Debug 构建与 USB 真机安装

```sh
bun run --cwd mobile build:android
adb install -r -t mobile/android/app/build/outputs/apk/debug/app-debug.apk
```

- vivo / OriginOS 等国产 Android 系统通过 `adb install` 安装时，需在手机屏幕上解锁并确认 USB 安装弹窗。
- 当前 [`mobile/capacitor.config.json`](capacitor.config.json) 将 `androidScheme` 设为 `"https"`（保留完整 WebView 安全上下文）；若通过 USB `adb reverse` 联调本机明文 `http://127.0.0.1:4096`，请改用局域网 HTTPS 反代或在本地 Android 工程按需允许回环明文流量。

### 3. iOS 模拟器构建

```sh
cd mobile/ios/App && pod install
cd ../../.. && bun run --cwd mobile build:ios-sim
```

### 4. 真机分发签名与推送凭据边界

App Store / TestFlight 发布证书、APNs `.p8`、FCM `google-services.json` 与生产 WebPush VAPID 密钥等敏感外部凭据**严禁提交入库**，需在本地签名打包或 CI 密钥环境中单独注入；未配置第三方推送证书时，应用内消息与飞书通道仍可完整闭环通知与审批。
