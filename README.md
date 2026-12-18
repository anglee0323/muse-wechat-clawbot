# 微信 ClawBot × Muse 通道

在微信里和 ClawBot 聊天，背后是你的 Muse 本人：同一份记忆、同一套规矩，
只是换了个媒介。问事情、派活、查结果、发图片语音，都能在微信里完成；
定时任务的结果也能推回微信（见限制）。

## 效果（2026-12-17 实测）

- 简单文字消息往返 **1.4–2.8 秒**
- 图片往返约 **4 秒**（收到并识别）
- 语音可收（微信服务端转文字），回复只能文字/图片/文件，不能发语音条
- 收到消息立刻显示「对方正在输入」
- 引用某条旧消息提问能识别原文（本地引用缓存还原）；一句话拆成
  几条连发会合并理解、只回一条

## 原理

```
微信 ClawBot 窗口
   │  (腾讯 iLink 协议，纯 HTTP 长轮询，仅出站，无需公网 IP/域名)
   ▼
网关进程 gateway.py（跑在 Muse 云电脑，systemd 常驻）
   │  入站落盘 state/inbox.jsonl          ▲ 出站读 state/outbox.jsonl
   ▼                                      │
常驻响应会话（一个长效 Muse 会话，阻塞守队列，消息一到立刻处理）
   +
hook 兜底（5 秒轮询队列；常驻会话失效时唤醒独立 worker 处理，不丢消息）
```

关键设计：**常驻响应会话**。每条消息新唤醒一个 worker 的做法实测约 15–25 秒
且成本高；常驻会话阻塞等待不消耗推理，上下文和缓存续上，往返压到 1–3 秒。
来龙去脉见 [METHODOLOGY.md](METHODOLOGY.md)。

## 限制（iLink 协议本身，不是实现问题）

- **24 小时回复窗口**：Bot 只能在用户最近一条消息后 24 小时内主动发消息，
  连发约 **10 条**封顶；用户再发一条即重置。日常一问一答碰不到；
  长期不说话时定时推送会排队，等用户开口后第一时间补发。
- **仅单聊**，不支持群聊。一个微信号绑定一个 Bot，只有主人能和它聊。
- 审批类操作（付款、发帖确认等）仍需回 Muse App 点。
- 凭证失效（errcode -14）需主人重新扫码，网关会暂停并等待。
- 微信需较新版本（iOS ≥ 8.0.70 / Android ≥ 8.0.69），ClawBot 仍在逐步放量，
  账号没被放量时扫码可能报网络错误。

## 成本

零。ClawBot 免费，网关跑在 Muse 云电脑上，唯一消耗是聊天本身的 token，
与在 Muse App 里聊相同量级（常驻会话缓存续上，不比 App 贵多少）。

## 部署

把这个仓库发给你的 Muse，让它照 [DEPLOY.md](DEPLOY.md) 做；
中间需要你用微信扫一次码绑定。

## 文件

- `gateway/gateway.py` — iLink 网关（扫码登录、长轮询、媒体下载/上传、
  配额状态机、断连重试与断点续传、引用缓存、白名单 fail-closed、
  静默丢弃判定重试）
- `gateway/muse-wechat-gateway.service` — systemd 单元模板
- `hook/wechat-inbox.sh` + `hook/prompt.md` — 兜底 hook 脚本与 worker prompt
- `resident-prompt.md` — 常驻响应会话的 prompt 模板
- `DEPLOY.md` — 给 Muse 的部署指令
- `METHODOLOGY.md` — 方法论与踩坑记录

按腾讯官方协议文档（Tencent/openclaw-weixin `docs/protocol.md`）自研实现，
未使用第三方 SDK 代码。引用缓存、白名单 fail-closed、静默丢弃判定等
设计思路借鉴开源项目 gfydfhcf/wechat-ilink-muse-bridge
（https://github.com/gfydfhcf/wechat-ilink-muse-bridge），
代码独立实现，对比见 METHODOLOGY.md 第 8 节。
依赖仅 PyPI 的 `qrcode`、`cryptography` 两个包。
