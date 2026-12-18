#!/usr/bin/env bash
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

# TODO(部署时替换): 网关目录的绝对路径，与 DEPLOY.md 第 3 步一致
GW="${WECHAT_GATEWAY_DIR:-$HOME/workspace/wechat-clawbot-muse/gateway}"
INBOX="$GW/state/inbox.jsonl"
CURSOR_FILE="$GW/state/worker_cursor.txt"
STATUS="$GW/state/status.json"
HEARTBEAT_FILE="$GW/state/resident_heartbeat.txt"
CLAIM_FILE="$GW/state/resident_claim.txt"

cursor=0
[[ -f "$CURSOR_FILE" ]] && cursor=$(cat "$CURSOR_FILE" 2>/dev/null || echo 0)
[[ "$cursor" =~ ^[0-9]+$ ]] || cursor=0

lines=0
[[ -f "$INBOX" ]] && lines=$(wc -l < "$INBOX" | tr -d ' ')

phase="unknown"
if [[ -f "$STATUS" ]]; then
  phase=$(jq -r '.phase // "unknown"' "$STATUS" 2>/dev/null || echo unknown)
fi

# Recovery guard: if the gateway service died (e.g. VM replacement wiped
# /etc/systemd), restore the unit from its canonical copy and start it.
if [[ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]]; then
  if ! systemctl is-active --quiet muse-wechat-gateway 2>/dev/null; then
    if [[ ! -f /etc/systemd/system/muse-wechat-gateway.service && -f "$GW/muse-wechat-gateway.service" ]]; then
      cp "$GW/muse-wechat-gateway.service" /etc/systemd/system/ 2>/dev/null || true
      systemctl daemon-reload 2>/dev/null || true
      systemctl enable muse-wechat-gateway 2>/dev/null || true
    fi
    systemctl start muse-wechat-gateway 2>/dev/null || true
    log "gateway service was inactive; start attempted" '{}'
  fi
fi

state=$(hook_state_get)
last_phase=$(printf '%s' "$state" | jq -r '.last_phase // ""')
now=$(date +%s)

# Resident watchdog: resident_wait.py refreshes resident_heartbeat.txt every
# ~10s while waiting and on claim. No heartbeat file = resident has not
# adopted the heartbeat wait script yet; do not judge it dead.
hb=0
[[ -f "$HEARTBEAT_FILE" ]] && hb=$(cat "$HEARTBEAT_FILE" 2>/dev/null || echo 0)
[[ "$hb" =~ ^[0-9]+$ ]] || hb=0
hb_age=-1
[[ "$hb" -gt 0 ]] && hb_age=$((now - hb))
claim=0
[[ -f "$CLAIM_FILE" ]] && claim=$(cat "$CLAIM_FILE" 2>/dev/null || echo 0)
[[ "$claim" =~ ^[0-9]+$ ]] || claim=0
claim_age=-1
[[ "$claim" -gt 0 ]] && claim_age=$((now - claim))
resident_dead=false
if [[ "$phase" == "running" && "$hb_age" -gt 180 ]]; then
  resident_dead=true
fi

if [[ "$lines" -gt "$cursor" ]]; then
  pending=$((lines - cursor))
  # Wake dedupe: polling every 5s while a worker is still processing would
  # spawn a fresh worker per poll for the same message. Wake once per new
  # inbox line count, then only re-wake if still unprocessed after 120s.
  last_wake_lines=$(printf '%s' "$state" | jq -r '.last_wake_lines // 0')
  last_wake_at=$(printf '%s' "$state" | jq -r '.last_wake_at // 0')
  if [[ "$lines" -ne "$last_wake_lines" || $((now - last_wake_at)) -ge 120 ]]; then
    hook_state_set "$(printf '%s' "$state" | jq -c --arg p "$phase" --argjson l "$lines" --argjson t "$now" '.last_phase=$p | .last_wake_lines=$l | .last_wake_at=$t')"
    # Carry the new messages in the wake payload so the worker does not
    # spend a tool round reading the inbox. Cap each text at 2000 chars
    # and flag truncation; the worker then reads the file for full text.
    messages=$(sed -n "$((cursor + 1)),${lines}p" "$INBOX" | jq -c -s '[.[] | {received_at: .received_at, text: ((.text // "")[0:2000]), truncated: (((.text // "") | length) > 2000), media_paths: (.media_paths // []), media_failed: (.media_failed // []), media_kinds: [(.media // [])[] | .kind], has_media: (((.media // []) | length) > 0), quoted: (.quoted // null)}]' 2>/dev/null || echo '[]')
    payload=$(jq -cn --argjson pending "$pending" --arg phase "$phase" --argjson target_cursor "$lines" --argjson messages "$messages" --argjson resident_dead "$resident_dead" --argjson heartbeat_age_secs "$hb_age" --argjson claim_age_secs "$claim_age" '{pending: $pending, phase: $phase, target_cursor: $target_cursor, messages: $messages, resident_dead: $resident_dead, heartbeat_age_secs: $heartbeat_age_secs, claim_age_secs: $claim_age_secs}')
    wake "wechat inbound messages pending" "$payload"
  fi
  silent "wechat messages pending, worker already woken" "{\"pending\": $pending, \"phase\": \"$phase\", \"resident_dead\": $resident_dead, \"heartbeat_age_secs\": $hb_age}"
fi

# No pending messages but heartbeat stale: resident likely dead. Wake once
# per death event (identified by the frozen heartbeat value), then at most
# once per 30 minutes while it stays dead.
if [[ "$resident_dead" == "true" ]]; then
  last_dead_hb=$(printf '%s' "$state" | jq -r '.last_dead_hb // 0')
  last_dead_wake_at=$(printf '%s' "$state" | jq -r '.last_dead_wake_at // 0')
  if [[ "$hb" -ne "$last_dead_hb" || $((now - last_dead_wake_at)) -ge 1800 ]]; then
    hook_state_set "$(printf '%s' "$state" | jq -c --arg p "$phase" --argjson hb "$hb" --argjson t "$now" '.last_phase=$p | .last_dead_hb=$hb | .last_dead_wake_at=$t')"
    payload=$(jq -cn --arg phase "$phase" --argjson target_cursor "$lines" --argjson heartbeat_age_secs "$hb_age" --argjson claim_age_secs "$claim_age" '{pending: 0, phase: $phase, target_cursor: $target_cursor, messages: [], resident_dead: true, heartbeat_age_secs: $heartbeat_age_secs, claim_age_secs: $claim_age_secs}')
    wake "wechat resident heartbeat stale" "$payload"
  fi
  silent "wechat resident dead, watchdog already woken" "{\"phase\": \"$phase\", \"resident_dead\": true, \"heartbeat_age_secs\": $hb_age}"
fi

if [[ "$phase" != "$last_phase" && ( "$phase" == "needs_rescan" || "$phase" == "need_verifycode" || "$phase" == "running" ) ]]; then
  hook_state_set "$(printf '%s' "$state" | jq -c --arg p "$phase" '.last_phase=$p')"
  wake "wechat gateway phase changed" "{\"phase\": \"$phase\"}"
fi

silent "no new wechat messages" "{\"lines\": $lines, \"cursor\": $cursor, \"phase\": \"$phase\", \"heartbeat_age_secs\": $hb_age}"
