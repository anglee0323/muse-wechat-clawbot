# 部署指令（给 Muse / 随禾云端助手看）

主人让你开启/部署微信连接通道时，照下面做。中间需要主人用微信扫一次码（客户端界面会自动展示二维码，或你现读发图），其余你自己完成。**严禁把 bot_token 或任何凭证写进聊天、记忆、日志。**

## 0. 前置条件
- 你跑在云电脑上，能用 exec、hooks、subagent。
- 主人微信为较新版本（iOS ≥ 8.0.70 / Android ≥ 8.0.69）。
- 网关支持环境变量代理（`HTTPS_PROXY` / `WECHAT_GATEWAY_PROXY`，含无端口及带认证代理格式），不填则直连 `ilinkai.weixin.qq.com`。

## 1. 确认包目录（随禾客户端已预同步内置版）
- **随禾客户端场景（优先检查）**：检查 `/home/hatch/.suihe-packs/wechat/gateway/gateway.py` 是否已存在；若存在，直接将 `/home/hatch/.suihe-packs/wechat/gateway` 作为 `GATEWAY_DIR`，无需重新克隆仓库！
- **独立 Muse 场景**：将本仓库放到 `~/workspace/wechat-clawbot-muse/`，其 `gateway/` 作为 `GATEWAY_DIR`。

## 2. 一键安装依赖并启动服务
直接执行随附的幂等安装脚本（自动装 `qrcode` 与 `cryptography` 到 `vendor/`、配置权限、注册并启动 systemd 服务 `muse-wechat-gateway`）：
```bash
bash {{GATEWAY_DIR}}/setup.sh
```
执行后最多等待 12 秒，脚本会返回状态摘要（绝不打印密钥）。

## 3. 扫码绑定与控制指令
- 服务启动后会自动生成登录二维码：
  - `state/qr.png`（PNG 位图）与 `state/qr.svg`（矢量轻量化二维码）；
  - `state/status.json` 的 `phase` 为 `awaiting_scan`（客户端「设置 → 微信连接」面板会自动实时拉取展示并倒计时，无需手发给主人；若主人是在聊天窗口直接问你要二维码，再现读 `state/qr.png` 发给他）。
- **控制指令文件 `state/command.json`**（支持实时热控，无需重启进程）：
  - `{"action": "refresh_qr"}`：立刻换新二维码
  - `{"action": "rescan"}`：清空旧登录态或打破 `-14` 休眠，立刻生成新二维码
  - `{"action": "unbind"}`：发送下线通知、清空凭证并进入 `unbound` 待机状态
- 主人手机显示 PIN 数字时，写入 `state/verify_code.txt`，网关自动读取并删除。
- 扫码确认后 `phase` 变 `running`、`bound=true`，重启服务自动免扫码恢复。绑定完成**不要**主动发第一条微信消息，等主人先发。

## 4. 建 hook 兜底（防止消息漏收 & 常驻进程看护）
用 hooks 工具建 hook（不要直改 `~/hooks/definitions/`）：
- id：`wechat-inbox`，poll_interval_secs：5
- script：读取 `{{PACKAGE_DIR}}/hook/wechat-inbox.sh` 全文（已支持自动探测 `~/.suihe-packs/wechat/gateway` 与 `~/workspace/wechat-clawbot-muse/gateway`）
- prompt：`{{PACKAGE_DIR}}/hook/prompt.md` 替换占位符后的全文
- 先 dry_run 验证无消息时 silent，再 enable。

## 5. 拉起常驻响应会话（1–3 秒极速回复的关键）
用 `subagent.spawn` 拉起一个长效子对话，任务内容用 `{{PACKAGE_DIR}}/resident-prompt.md` 替换占位符后的全文。它通过 `{{GATEWAY_DIR}}/resident_wait.py` 阻塞监听入站队列（内置 `os.stat` 零耗盘快速检测与每 10 秒心跳），消息一到 1~3 秒回复；hook 作为 180 秒失活兜底与看护。

## 6. 安全与运维纪律
- `state/credentials.json`（600）绝不进聊天、记忆、日志、仓库；日志自动按 5 MB 轮转。
- 主人白名单 fail-closed，陌生人仅记录 id 与次数到 `state/unknown_senders.json`。
- `-14` 会话过期时出站队列不会耗尽重试次数，重扫恢复后自动补发。
