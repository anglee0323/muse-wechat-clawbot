# 微信 ClawBot × Muse / 随禾 通道网关

在微信里直接和你的云端助手聊天：同一份记忆、同一套规矩，纯出站 HTTPS 长轮询接入腾讯官方 iLink 协议，无需公网 IP 或域名。

## 核心架构
- `gateway/gateway.py`：单实例守护进程（扫码、SVG+PNG 双二维码输出、热控制指令 `state/command.json`、长轮询、Range 断点续传下载/AES 加解密、`-14` 过期重试保护、FIFO 有界去重、线程安全的引用缓存与状态锁、5 MB 日志轮转）。
- `gateway/resident_wait.py`：`os.stat` 零耗盘预检 + `flock` 原子认领 + 10 秒心跳 + 异常状态告警。
- `gateway/setup.sh`：幂等一键部署脚本（自动装 `qrcode`/`cryptography` 到 `vendor/` 并拉起 systemd 服务）。
- `hook/wechat-inbox.sh` & `hook/prompt.md`：5 秒轮询兜底 + 服务自愈 + 常驻会话心跳看护。
- `resident-prompt.md`：常驻响应子对话提示词（简单问答实测 1.4–2.8 秒往返）。
- `tests/test_gateway.py`：自动化单元测试（FIFO 去重、多线程原子写、并发引用缓存、控制指令解析、SVG 二维码生成、无端口代理规范化、`resident_wait` 认领）。

## 运行测试
```bash
python3 -m unittest discover -s tests -v
```
