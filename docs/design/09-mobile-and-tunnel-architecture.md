# 09 · 多路复用反向隧道、跨机传输与真实移动端架构

> 本文档定义 **Hacos** 的多路复用反向隧道（`fabric/tunnel-relay`）、Blind Push 加密协议、Iroh P2P 与 Capacitor 移动端契约。

---

## 1. 集成于 Control Mesh 的多路复用反向隧道

1. **Rust 零 `unsafe` 实现**：`fabric/tunnel-relay` + `server/state-store` 管理隧道与绑定表（`tunnel_routes`、`tunnel_pairings`、`push_subscriptions`、`im_bridge_bindings`），提供 `/tunnel/node/ws`、`/t/{route_id}/*`、`/tunnel/nodes`、`/tunnel/im/*` 及 GEPO 接口，兼容 Caddy `flush_interval -1` SSE/WS 零缓冲传输，并支持 `0x01` 二进制分块响应流以降低大载荷吞吐开销。
2. **CLI & 配对体验**：`hacos pair --remote --route <route_id>`（或 `--url https://<hub>/t/<route_id>`）生成带隧道地址与认证令牌的 `hacos://pair?...` 二维码与 URI；Hub 侧同步内置一次性配对码兑换接口（二次兑换严格 `409 Conflict` 防重放，撤销后立即 `410`）与经 `/tunnel/nodes` 的设备发现列表。

---

## 2. 双轨加密推送、飞书辅控与 Iroh P2P 传输

1. **盲中继加密推送（`PushCrypto v1` + `PushRouter`）**：
   - 桌面端使用 `X25519 ECDH + HKDF-SHA256 ("hacos-push-v1") + AES-256-GCM`（`AAD = notificationId`）加密消息正文；中继网关仅做盲转发，不接触明文内容；
   - 移动端（Android Java / iOS Swift CryptoKit / WebPush）各自实现同构原生密文解包后本地弹窗；同时与飞书通知按 `notification_id` 去重并在审批完成后调用 `POST /push/clear` 消红点。
2. **飞书辅控闭环**：当主 App 未开启或处于弱网时，可通过飞书卡片直接执行「允许/拒绝审批」或发送简洁指令，经 `/tunnel/im/action` 回传至在线桌面节点 `ImTunnelBridge` 驱动本地会话。
3. **Iroh P2P/DERP 跨机传输（`hacos-link/1`）**：支持跨机文件复制与加密端口转发（严格校验 ALPN `hacos-link/1` 与完整性摘要）。

---

## 3. 真实移动端应用（Capacitor + 双端工程）与原生嵌入边界

### 3.1 统一前端构建与中继通信策略
- 前端以 `bun run build:mobile` 产出共享 `ui/dist-mobile/`，并由 Capacitor 包装为原生 **Android（`mobile/android`）** 与 **iOS（`mobile/ios`）** 应用（原生桥接逻辑位于纯 Eliscript 的 `mobile/src/native-bridge.eli`），同时保留 PWA 零安装浏览兜底。
- **Desktop Relay**：飞书 IM（`/im`）、Shared Rooms（`/rooms`）与节点发现均经 `hacosd` Basic Auth `/api/desktop-bridge/*` 透传给桌面 `im.sock` / `room.sock`，手机端零明文存储任何 IM 凭据与 OAuth Token。
- **单手移动体验**：底部大触控区单手审批操作条（`@capacitor/haptics` 震动反馈）、紧凑 Diff 折行、通过 `ui/bridge/mobile.eli` / `mobile/src/native-bridge.eli`（Capacitor `@capacitor/preferences` 与内存兜底）持久化多节点与访问凭据，并支持 `hacos://` 深链路由。

### 3.2 原生宿主嵌入与发布安全边界
- **独立宿主嵌入**：`HacosMobileBridge`（全局对象 `globalThis.__HACOS_MOBILE_BRIDGE__`）已完成跨端稳定契约设计，支持后续接入独立原生宿主工程。
- **生产推送与分发密钥**：APNs `.p8`、Apple Distribution Profile、FCM `google-services.json` 与生产 VAPID 私钥按安全规范由外部发布流水线注入（当前开发包使用 Debug/Simulator + 飞书通知闭环兜底）。
