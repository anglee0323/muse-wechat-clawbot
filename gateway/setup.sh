#!/usr/bin/env bash
# 幂等一键部署微信 ClawBot 网关服务（可在随禾云电脑 /home/hatch/.suihe-packs/wechat/gateway 直接运行）
set -euo pipefail

GATEWAY_DIR="$(cd "$(dirname "$0")" && pwd)"
VENDOR_DIR="$GATEWAY_DIR/vendor"
STATE_DIR="$GATEWAY_DIR/state"
SERVICE_SRC="$GATEWAY_DIR/muse-wechat-gateway.service"
SERVICE_DST="/etc/systemd/system/muse-wechat-gateway.service"

mkdir -p "$VENDOR_DIR" "$STATE_DIR/media"
chmod 700 "$STATE_DIR"
chmod +x "$GATEWAY_DIR/gateway.py" "$GATEWAY_DIR/resident_wait.py" "$GATEWAY_DIR/setup.sh"

# 1. 安装运行依赖到 vendor/（仅 qrcode 与 cryptography）
if ! /usr/bin/python3 -c "import sys; sys.path.insert(0, '$VENDOR_DIR'); import qrcode, cryptography" 2>/dev/null; then
  if command -v uv >/dev/null 2>&1; then
    uv pip install --python /usr/bin/python3 --target "$VENDOR_DIR" qrcode cryptography
  elif /usr/bin/python3 -m pip --version >/dev/null 2>&1; then
    /usr/bin/python3 -m pip install --no-user --target "$VENDOR_DIR" qrcode cryptography
  elif command -v pip3 >/dev/null 2>&1; then
    pip3 install --target "$VENDOR_DIR" qrcode cryptography
  else
    echo "ERROR: pip3 / uv not available to install qrcode and cryptography" >&2
    exit 1
  fi
fi

# 2. 渲染并安装 systemd 单元（同时回写一份已解析路径的本地副本供 hook 恢复）
if [[ -f "$SERVICE_SRC" ]]; then
  sed "s|{{GATEWAY_DIR}}|$GATEWAY_DIR|g" "$SERVICE_SRC" > "$GATEWAY_DIR/muse-wechat-gateway.rendered.service"
  cp "$GATEWAY_DIR/muse-wechat-gateway.rendered.service" "$SERVICE_DST"
  systemctl daemon-reload
  systemctl enable muse-wechat-gateway
  systemctl restart muse-wechat-gateway
fi

# 3. 最多等待 12 秒待网关写好 status.json（绝不输出任何凭证内容）
for _ in $(seq 1 24); do
  if [[ -f "$STATE_DIR/status.json" ]]; then
    /usr/bin/python3 -c '
import json, sys
s = json.load(open(sys.argv[1], encoding="utf-8"))
print(json.dumps({
  "phase": s.get("phase"),
  "bound": s.get("bound"),
  "qr_ready": bool(s.get("qr_svg_path") or s.get("qr_path")),
  "resident_alive": s.get("resident_alive"),
}, ensure_ascii=False))
' "$STATE_DIR/status.json"
    exit 0
  fi
  sleep 0.5
done

echo '{"phase":"starting","bound":false,"qr_ready":false}'
