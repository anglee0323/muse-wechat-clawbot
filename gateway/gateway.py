#!/usr/bin/env python3
"""WeChat ClawBot / iLink gateway for Muse & 随禾.

Single-instance daemon. Pure outbound HTTPS long-polling against
https://ilinkai.weixin.qq.com per Tencent's published protocol doc
(Tencent/openclaw-weixin docs/protocol.md). No third-party SDK code.

State layout (this directory):
  state/credentials.json  0600  bot_token etc. Never logged.
  state/state.json        0600  cursor, context_token, quota, seen ids
  state/inbox.jsonl             inbound messages for the Muse worker
  state/outbox.jsonl            outbound requests written by Muse
  state/outbox_results.jsonl    send outcomes
  state/status.json             non-sensitive status snapshot
  state/command.json            control command (refresh_qr | rescan | unbind)
  state/qr.png                  current login QR PNG (when awaiting scan)
  state/qr.svg                  current login QR SVG (when awaiting scan)
  state/media/                  downloaded inbound media
  gateway.log                   redacted log (rotated at 5 MB)
"""
import base64
import fcntl
import hashlib
import json
import mimetypes
import os
import random
import signal
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.join(BASE_DIR, "state")
MEDIA_DIR = os.path.join(STATE_DIR, "media")
CRED_PATH = os.path.join(STATE_DIR, "credentials.json")
STATE_PATH = os.path.join(STATE_DIR, "state.json")
INBOX_PATH = os.path.join(STATE_DIR, "inbox.jsonl")
OUTBOX_PATH = os.path.join(STATE_DIR, "outbox.jsonl")
RESULTS_PATH = os.path.join(STATE_DIR, "outbox_results.jsonl")
STATUS_PATH = os.path.join(STATE_DIR, "status.json")
COMMAND_PATH = os.path.join(STATE_DIR, "command.json")
QR_PATH = os.path.join(STATE_DIR, "qr.png")
QR_SVG_PATH = os.path.join(STATE_DIR, "qr.svg")
QUOTE_CACHE_PATH = os.path.join(STATE_DIR, "quote_cache.json")
UNKNOWN_SENDERS_PATH = os.path.join(STATE_DIR, "unknown_senders.json")
HEARTBEAT_PATH = os.path.join(STATE_DIR, "resident_heartbeat.txt")
LOG_PATH = os.path.join(BASE_DIR, "gateway.log")
LOCK_PATH = os.path.join(STATE_DIR, "gateway.lock")

DEFAULT_BASE = "https://ilinkai.weixin.qq.com"
CDN_BASE = "https://novac2c.cdn.weixin.qq.com/c2c"
CHANNEL_VERSION = "3.0.1/muse-wechat-gateway-0.2"
CLIENT_VERSION = str((3 << 16) | (0 << 8) | 1)
TEXT_CHUNK = 3500          # chars per outbound text item (community ~4000 cap)
QUOTA_LIMIT = 10           # consecutive outbound msgs per inbound window
WINDOW_SECS = 24 * 3600
MAX_LOG_BYTES = 5 * 1024 * 1024
RESIDENT_STALE_SECS = 180

sys.path.insert(0, os.path.join(BASE_DIR, "vendor"))

_stop = threading.Event()
_log_lock = threading.Lock()


class SessionExpiredError(RuntimeError):
    """Raised on iLink errcode/ret -14 so callers preserve retry budget."""


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def log(msg):
    line = f"{now_iso()} {msg}\n"
    with _log_lock:
        try:
            if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) >= MAX_LOG_BYTES:
                rotated = LOG_PATH + ".1"
                try:
                    os.replace(LOG_PATH, rotated)
                except OSError:
                    pass
            with open(LOG_PATH, "a", encoding="utf-8") as f:
                f.write(line)
        except OSError:
            pass
    print(line, end="", flush=True)


def atomic_write(path, data_bytes, mode=0o600):
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        view = memoryview(data_bytes)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fsync(fd)
    finally:
        os.close(fd)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def append_jsonl(path, obj):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def read_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def append_bounded_unique(seq, items, cap=2000):
    """Maintain insertion-ordered FIFO deduplication capped at `cap`."""
    seen = set(seq)
    out = list(seq)
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    if len(out) > cap:
        out = out[-cap:]
    return out


def normalize_proxy_url(raw_proxy):
    """Normalize proxy URL safely (with or without explicit port), returning
    (full_proxy_url, redacted_log_proxy)."""
    if not raw_proxy:
        return "", ""
    raw_proxy = raw_proxy.strip()
    if "://" not in raw_proxy:
        raw_proxy = "http://" + raw_proxy
    u = urllib.parse.urlparse(raw_proxy)
    if not u.hostname:
        return "", ""
    host = u.hostname
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port_part = f":{u.port}" if u.port is not None else ""
    scheme = u.scheme or "http"
    redacted = f"{scheme}://{host}{port_part}"
    if u.username is not None:
        user_enc = urllib.parse.quote(urllib.parse.unquote(u.username), safe="")
        pwd_enc = urllib.parse.quote(urllib.parse.unquote(u.password or ""), safe="")
        full = f"{scheme}://{user_enc}:{pwd_enc}@{host}{port_part}"
    else:
        full = redacted
    return full, redacted


def render_qr_svg(content):
    """Render compact crisp QR SVG using qrcode matrix with zero XML deps."""
    import qrcode as qrlib
    qr = qrlib.QRCode(
        error_correction=qrlib.constants.ERROR_CORRECT_M,
        box_size=1,
        border=2,
    )
    qr.add_data(content)
    qr.make(fit=True)
    matrix = qr.get_matrix()
    size = len(matrix)
    paths = []
    for y, row in enumerate(matrix):
        x = 0
        while x < size:
            if row[x]:
                x_end = x + 1
                while x_end < size and row[x_end]:
                    x_end += 1
                paths.append(f"M{x},{y}h{x_end - x}v1h-{x_end - x}z")
                x = x_end
            else:
                x += 1
    d_attr = "".join(paths)
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {size} {size}" '
        f'width="240" height="240" shape-rendering="crispEdges">'
        f'<rect width="{size}" height="{size}" fill="#ffffff"/>'
        f'<path d="{d_attr}" fill="#16211c"/>'
        f'</svg>\n'
    )
    return svg, qr


class Gateway:
    def __init__(self):
        os.makedirs(MEDIA_DIR, exist_ok=True)
        os.chmod(STATE_DIR, 0o700)
        self.creds = read_json(CRED_PATH, None)
        self.state = read_json(STATE_PATH, {})
        self.state.setdefault("cursor", "")
        self.state.setdefault("context_token", "")
        self.state.setdefault("owner_user_id", "")
        self.state.setdefault("last_inbound_at", 0)
        self.state.setdefault("last_outbound_at", 0)
        self.state.setdefault("sent_in_window", 0)
        self.state.setdefault("seen_message_ids", [])
        self.state.setdefault("processed_outbox_ids", [])
        self.state.setdefault("needs_rescan", False)
        self.phase = "starting"
        self._state_lock = threading.Lock()
        self._quote_lock = threading.Lock()
        self._quote_cache = None
        self._typing_ticket = ""
        self._qr_content = ""
        self._qr_updated_at = None
        self._qr_expires_at = None
        self._interrupt_poll = threading.Event()
        self._pending_command = None
        self._outbox_started = False

        raw_proxy = (
            os.environ.get("WECHAT_GATEWAY_PROXY")
            or os.environ.get("HTTPS_PROXY")
            or os.environ.get("https_proxy")
            or ""
        )
        self.proxy, self.proxy_redacted = normalize_proxy_url(raw_proxy)
        self._pool_lock = threading.Lock()
        self._pool_conn = None
        self._pool_host = ""

    def _opener(self):
        if not self.proxy:
            return urllib.request.build_opener()
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({"https": self.proxy, "http": self.proxy})
        )

    def _open_retry(self, make_req, timeout, attempts=3, read_body=True):
        import http.client
        last = None
        for i in range(attempts):
            try:
                with self._opener().open(make_req(), timeout=timeout) as r:
                    headers = r.headers
                    if not read_body:
                        return b"", headers
                    chunks = []
                    while True:
                        chunk = r.read(65536)
                        if not chunk:
                            break
                        chunks.append(chunk)
                    data = b"".join(chunks)
                    clen = headers.get("Content-Length")
                    if clen is not None and len(data) != int(clen):
                        raise http.client.IncompleteRead(data, int(clen))
                    return data, headers
            except (
                http.client.IncompleteRead,
                http.client.RemoteDisconnected,
                ConnectionResetError,
                ConnectionAbortedError,
                BrokenPipeError,
                TimeoutError,
                urllib.error.URLError,
            ) as e:
                last = e
                if i + 1 < attempts:
                    _stop.wait(1.5 * (i + 1))
        raise last

    # ---------- persistence & commands ----------
    def save_state(self):
        with self._state_lock:
            atomic_write(STATE_PATH, json.dumps(self.state).encode())

    def save_creds(self):
        with self._state_lock:
            atomic_write(CRED_PATH, json.dumps(self.creds).encode())

    def _read_resident_info(self):
        try:
            raw = open(HEARTBEAT_PATH, encoding="utf-8").read().strip()
            hb = int(raw or 0)
            if hb > 0:
                return hb, (int(time.time()) - hb) <= RESIDENT_STALE_SECS
        except (OSError, ValueError):
            pass
        return None, False

    def write_status(self, extra=None):
        hb_at, alive = self._read_resident_info()
        with self._state_lock:
            last_in = self.state.get("last_inbound_at") or None
            sent_win = self.state.get("sent_in_window", 0)
            needs_rescan = bool(self.state.get("needs_rescan"))
            win_open = self._window_open_unlocked()
            bound = bool(self.creds)
        st = {
            "phase": self.phase,
            "updated_at": now_iso(),
            "bound": bound,
            "needs_rescan": needs_rescan,
            "last_inbound_at": last_in,
            "sent_in_window": sent_win,
            "window_open": win_open,
            "gateway_pid": os.getpid(),
            "resident_heartbeat_at": hb_at,
            "resident_alive": alive,
            "qr_path": QR_PATH if os.path.exists(QR_PATH) else None,
            "qr_svg_path": QR_SVG_PATH if os.path.exists(QR_SVG_PATH) else None,
            "qr_updated_at": self._qr_updated_at,
            "qr_expires_at": self._qr_expires_at,
            "qr_content": self._qr_content if self.phase == "awaiting_scan" and self._qr_content else None,
        }
        if extra:
            st.update(extra)
        atomic_write(STATUS_PATH, json.dumps(st, ensure_ascii=False).encode(), 0o644)

    def _window_open_unlocked(self):
        last = self.state.get("last_inbound_at") or 0
        return (
            bool(last)
            and (time.time() - last) < WINDOW_SECS
            and self.state.get("sent_in_window", 0) < QUOTA_LIMIT
        )

    def window_open(self):
        with self._state_lock:
            return self._window_open_unlocked()

    def _pop_command(self):
        if self._pending_command:
            cmd = self._pending_command
            self._pending_command = None
            return cmd
        if not os.path.exists(COMMAND_PATH):
            return None
        data = read_json(COMMAND_PATH, {})
        try:
            os.remove(COMMAND_PATH)
        except OSError:
            pass
        action = (data.get("action") or "").strip().lower() if isinstance(data, dict) else ""
        if action in ("refresh_qr", "rescan", "unbind"):
            log(f"received control command: {action}")
            return action
        return None

    def _wait_or_command(self, seconds):
        deadline = time.time() + max(0.0, seconds)
        while not _stop.is_set():
            cmd = self._pop_command()
            if cmd:
                return cmd
            rem = deadline - time.time()
            if rem <= 0:
                return None
            _stop.wait(min(1.0, rem))
        return None

    def _clear_qr_files(self):
        self._qr_content = ""
        self._qr_updated_at = None
        self._qr_expires_at = None
        for p in (QR_PATH, QR_SVG_PATH):
            try:
                os.remove(p)
            except OSError:
                pass

    def _reset_session_for_rebind(self, unbind=False):
        try:
            if self.creds:
                self.post("/ilink/bot/msg/notifystop", {"base_info": self.base_info()}, timeout=10)
        except Exception:
            pass
        self.creds = None
        try:
            os.remove(CRED_PATH)
        except OSError:
            pass
        self._clear_qr_files()
        with self._state_lock:
            self.state["needs_rescan"] = False
            self.state["context_token"] = ""
            self._typing_ticket = ""
        self.save_state()
        self.phase = "unbound" if unbind else "awaiting_scan"
        self.write_status()

    # ---------- HTTP ----------
    def headers(self, auth=True, json_body=True):
        h = {"iLink-App-Id": "bot", "iLink-App-ClientVersion": CLIENT_VERSION}
        if json_body:
            h["Content-Type"] = "application/json"
            h["AuthorizationType"] = "ilink_bot_token"
            uin = str(random.randint(0, 2**32 - 1))
            h["X-WECHAT-UIN"] = base64.b64encode(uin.encode()).decode()
        if auth and self.creds:
            h["Authorization"] = "Bearer " + self.creds["bot_token"]
        return h

    def base_url(self):
        if self.creds and self.creds.get("baseurl"):
            return self.creds["baseurl"].rstrip("/")
        return DEFAULT_BASE

    def post(self, path, body, auth=True, timeout=45, base=None, attempts=3):
        url = (base or self.base_url()) + path
        payload = json.dumps(body).encode()
        data, _ = self._open_retry(
            lambda: urllib.request.Request(
                url, data=payload, headers=self.headers(auth=auth), method="POST"
            ),
            timeout=timeout,
            attempts=attempts,
        )
        return json.loads(data.decode("utf-8", "replace"))

    def _pool_connect(self, host, timeout):
        import http.client
        if self.proxy:
            pu = urllib.parse.urlparse(self.proxy)
            raw = socket.create_connection((pu.hostname, pu.port or 443), timeout=timeout)
            connect_hdrs = f"CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n"
            if pu.username is not None:
                user_pwd = f"{urllib.parse.unquote(pu.username)}:{urllib.parse.unquote(pu.password or '')}"
                b64_auth = base64.b64encode(user_pwd.encode()).decode()
                connect_hdrs += f"Proxy-Authorization: Basic {b64_auth}\r\n"
            raw.sendall((connect_hdrs + "\r\n").encode())
            resp = b""
            while b"\r\n\r\n" not in resp:
                chunk = raw.recv(4096)
                if not chunk:
                    raise ConnectionError("proxy CONNECT closed")
                resp += chunk
            if b" 200" not in resp.split(b"\r\n", 1)[0]:
                raise ConnectionError("proxy CONNECT refused")
        else:
            raw = socket.create_connection((host, 443), timeout=timeout)
        ctx = ssl.create_default_context()
        tls = ctx.wrap_socket(raw, server_hostname=host)
        conn = http.client.HTTPConnection(host, 443, timeout=timeout)
        conn.sock = tls
        return conn

    def post_fast(self, path, body, timeout=15):
        host = urllib.parse.urlparse(self.base_url()).hostname or ""
        payload = json.dumps(body).encode()
        try:
            with self._pool_lock:
                if self._pool_conn is None or self._pool_host != host:
                    self._pool_conn = self._pool_connect(host, timeout)
                    self._pool_host = host
                conn = self._pool_conn
                conn.sock.settimeout(timeout)
                conn.request("POST", path, body=payload, headers=self.headers())
                r = conn.getresponse()
                data = r.read()
                status = r.status
                if r.will_close:
                    self._pool_conn = None
                    conn.close()
            if not 200 <= status < 300:
                raise RuntimeError(f"HTTP {status} on {path}")
            return json.loads(data.decode("utf-8", "replace"))
        except Exception:
            with self._pool_lock:
                if self._pool_conn is not None:
                    try:
                        self._pool_conn.close()
                    except Exception:
                        pass
                    self._pool_conn = None
            return self.post(path, body, timeout=max(timeout, 30))

    def get(self, url, timeout=45):
        data, _ = self._open_retry(
            lambda: urllib.request.Request(
                url, headers=self.headers(json_body=False), method="GET"
            ),
            timeout=timeout,
            attempts=3,
        )
        return json.loads(data.decode("utf-8", "replace"))

    def base_info(self):
        return {"channel_version": CHANNEL_VERSION, "bot_agent": "MuseWechatGateway/0.2"}

    # ---------- login ----------
    def fetch_qr(self):
        local = [self.creds["bot_token"]] if self.creds else []
        resp = self.post(
            "/ilink/bot/get_bot_qrcode?bot_type=3",
            {"local_token_list": local},
            auth=False,
            base=DEFAULT_BASE,
            timeout=20,
        )
        content = resp.get("qrcode_img_content") or ""
        qrcode_val = resp.get("qrcode") or ""
        if not content or not qrcode_val:
            raise RuntimeError(f"get_bot_qrcode unexpected response keys={sorted(resp)}")

        svg_str, qr = render_qr_svg(content)
        atomic_write(QR_SVG_PATH, svg_str.encode("utf-8"), 0o644)

        img = qr.make_image(fill_color="#16211c", back_color="white")
        tmp = f"{QR_PATH}.tmp.{os.getpid()}.png"
        img.save(tmp)
        os.chmod(tmp, 0o644)
        os.replace(tmp, QR_PATH)

        now_ts = int(time.time())
        self._qr_content = content
        self._qr_updated_at = now_ts
        self._qr_expires_at = now_ts + 120
        log("login QR generated (png + svg)")
        return qrcode_val

    def login_loop(self):
        """Block until bound. Supports live refresh_qr / unbind commands."""
        self.phase = "awaiting_scan"
        refreshes = 0
        qrcode_val = self.fetch_qr()
        poll_base = DEFAULT_BASE
        verify_code = None
        self.write_status()
        while not _stop.is_set():
            cmd = self._pop_command()
            if cmd in ("refresh_qr", "rescan"):
                verify_code = None
                refreshes = 0
                qrcode_val = self.fetch_qr()
                poll_base = DEFAULT_BASE
                self.phase = "awaiting_scan"
                self.write_status()
            elif cmd == "unbind":
                self._clear_qr_files()
                self.phase = "unbound"
                self.write_status()
                return "unbound"

            url = poll_base + "/ilink/bot/get_qrcode_status?qrcode=" + urllib.parse.quote(qrcode_val)
            if verify_code:
                url += "&verify_code=" + urllib.parse.quote(verify_code)
            try:
                resp = self.get(url, timeout=15)
            except Exception as e:
                log(f"qr status poll error: {type(e).__name__}")
                wcmd = self._wait_or_command(3)
                if wcmd in ("refresh_qr", "rescan"):
                    self._pending_command = wcmd
                elif wcmd == "unbind":
                    self._pending_command = wcmd
                continue

            status = resp.get("status") or ""
            if status == "confirmed":
                self.creds = {
                    "bot_token": resp["bot_token"],
                    "ilink_bot_id": resp.get("ilink_bot_id", ""),
                    "baseurl": resp.get("baseurl") or DEFAULT_BASE,
                    "ilink_user_id": resp.get("ilink_user_id", ""),
                    "bound_at": now_iso(),
                }
                self.save_creds()
                with self._state_lock:
                    self.state["owner_user_id"] = self.creds["ilink_user_id"]
                    self.state["needs_rescan"] = False
                self.save_state()
                self._clear_qr_files()
                log("login confirmed; credentials saved")
                return "bound"
            if status == "scaned":
                verify_code = None
                self.phase = "scanned_waiting_confirm"
                self.write_status()
                log("QR scanned, waiting for confirm on phone")
            elif "need_verifycode" in status:
                self.phase = "need_verifycode"
                self.write_status()
                pin_path = os.path.join(STATE_DIR, "verify_code.txt")
                pin = ""
                if os.path.exists(pin_path):
                    with open(pin_path, encoding="utf-8") as f:
                        pin = f.read().strip()
                    try:
                        os.remove(pin_path)
                    except OSError:
                        pass
                if pin:
                    verify_code = pin
                    log("verify code supplied, retrying poll")
                else:
                    log("waiting for verify PIN in state/verify_code.txt")
                    wcmd = self._wait_or_command(3)
                    if wcmd:
                        self._pending_command = wcmd
            elif status == "scaned_but_redirect" and resp.get("redirect_host"):
                poll_base = "https://" + resp["redirect_host"]
                log("qr poll redirected to another host")
            elif status == "binded_redirect":
                log("already bound to this instance; no new credentials issued")
                if self.creds:
                    self._clear_qr_files()
                    return "bound"
                self.phase = "binded_redirect_no_creds"
                self.write_status()
                wcmd = self._wait_or_command(15)
                if wcmd:
                    self._pending_command = wcmd
            elif status in ("expired", "verify_code_blocked"):
                refreshes += 1
                verify_code = None
                if refreshes > 3:
                    log("QR refresh limit reached; pausing before new round")
                    wcmd = self._wait_or_command(30)
                    refreshes = 0
                    if wcmd == "unbind":
                        self._pending_command = wcmd
                        continue
                qrcode_val = self.fetch_qr()
                poll_base = DEFAULT_BASE
                self.phase = "awaiting_scan"
                self.write_status()
        return "stopped"

    # ---------- inbound ----------
    def extract_text(self, msg):
        parts = []
        media = []
        for item in msg.get("item_list") or []:
            t = item.get("type")
            if t == 1:
                parts.append((item.get("text_item") or {}).get("text", ""))
            elif t == 3:
                voice = item.get("voice_item") or {}
                if voice.get("text"):
                    parts.append(voice["text"])
                media.append({"kind": "voice", "transcript": voice.get("text", "")})
            elif t == 2:
                media.append({"kind": "image"})
            elif t == 4:
                media.append({
                    "kind": "file",
                    "file_name": (item.get("file_item") or {}).get("file_name", ""),
                })
            elif t == 5:
                media.append({"kind": "video"})
            else:
                media.append({"kind": f"type{t}"})
        return "\n".join(p for p in parts if p), media

    # ---------- quote cache ----------
    QUOTE_TTL = 30 * 86400
    QUOTE_CAP = 10000

    def _ensure_quote_cache_locked(self):
        if self._quote_cache is not None:
            return self._quote_cache
        data = read_json(QUOTE_CACHE_PATH, {})
        if not isinstance(data, dict):
            self._quote_cache = {"by_id": {}, "by_svr": {}}
        else:
            self._quote_cache = {
                "by_id": dict(data.get("by_id") or {}),
                "by_svr": dict(data.get("by_svr") or {}),
            }
        return self._quote_cache

    def _save_quote_cache_locked(self, cache):
        now = int(time.time())
        by_id = {
            m: e for m, e in cache["by_id"].items()
            if now - int(e.get("at", 0) or 0) <= self.QUOTE_TTL
        }
        if len(by_id) > self.QUOTE_CAP:
            ordered = sorted(by_id.items(), key=lambda kv: kv[1].get("at", 0))
            by_id = dict(ordered[-self.QUOTE_CAP:])
        trimmed = {
            "by_id": by_id,
            "by_svr": {s: m for s, m in cache["by_svr"].items() if m in by_id},
        }
        self._quote_cache = trimmed
        try:
            atomic_write(QUOTE_CACHE_PATH, json.dumps(trimmed, ensure_ascii=False).encode())
        except OSError as e:
            log(f"quote cache save failed: {type(e).__name__}")

    def _quote_upsert(self, entries, svr_map=None):
        if not entries and not svr_map:
            return
        with self._quote_lock:
            cache = self._ensure_quote_cache_locked()
            if entries:
                cache["by_id"].update(entries)
            if svr_map:
                cache["by_svr"].update(svr_map)
            self._save_quote_cache_locked(cache)

    def _seed_quote_cache_from_inbox(self):
        with self._quote_lock:
            cache = self._ensure_quote_cache_locked()
            if cache["by_id"] or not os.path.exists(INBOX_PATH):
                return
        entries = {}
        try:
            with open(INBOX_PATH, encoding="utf-8") as f:
                for ln in f:
                    try:
                        e = json.loads(ln)
                    except ValueError:
                        continue
                    mid = str(e.get("message_id") or "")
                    if not mid:
                        continue
                    text = e.get("text") or ""
                    paths = e.get("media_paths") or []
                    if not text and paths:
                        text = "[图片]"
                    if text or paths:
                        entries[mid] = {
                            "text": text,
                            "kind": "text",
                            "from": "user",
                            "at": int(time.time()),
                            **({"media_path": paths[0]} if paths else {}),
                        }
        except OSError:
            return
        if entries:
            self._quote_upsert(entries)
            log(f"quote cache seeded from inbox: {len(entries)} entries")

    def _resolve_quote(self, msg):
        for item in msg.get("item_list") or []:
            ref = item.get("ref_msg")
            if not isinstance(ref, dict) or not ref:
                continue
            ref_item = ref.get("message_item") or {}
            target = ref_item.get("msg_id") or ref.get("msg_id")
            with self._quote_lock:
                cache = self._ensure_quote_cache_locked()
                if not target and ref.get("svr_id"):
                    target = cache["by_svr"].get(str(ref["svr_id"]))
                entry = dict(cache["by_id"].get(str(target))) if (target and str(target) in cache["by_id"]) else None

            quoted = {}
            if target:
                quoted["ref_msg_id"] = str(target)
            if ref.get("svr_id"):
                quoted["ref_svr_id"] = str(ref["svr_id"])
                if ref_item.get("msg_id"):
                    self._quote_upsert({}, {str(ref["svr_id"]): str(ref_item["msg_id"])})
            if ref.get("title"):
                quoted["title"] = ref["title"]
            partial = ref.get("partial_text") or {}
            if partial.get("start") or partial.get("end"):
                quoted["fragment"] = {"start": partial.get("start"), "end": partial.get("end")}
            if entry:
                quoted.update({k: entry[k] for k in ("text", "kind", "from", "media_path") if entry.get(k)})
                quoted["resolved"] = True
            else:
                quoted["resolved"] = False
            return quoted
        return None

    def _note_unknown_sender(self, sender):
        book = read_json(UNKNOWN_SENDERS_PATH, {})
        if not isinstance(book, dict):
            book = {}
        now = int(time.time())
        ent = book.get(sender) or {"first_seen": now, "count": 0}
        ent["last_seen"] = now
        ent["count"] = ent.get("count", 0) + 1
        book[sender] = ent
        if len(book) > 100:
            book = dict(sorted(book.items(), key=lambda kv: kv[1].get("last_seen", 0))[-100:])
        try:
            atomic_write(UNKNOWN_SENDERS_PATH, json.dumps(book).encode())
        except OSError:
            pass

    def _download_cdn(self, urls, kind):
        import http.client
        partial = b""
        expected = None
        last = None
        attempt = 0
        for url in urls:
            host = urllib.parse.urlparse(url).hostname or "?"
            for _ in range(4):
                attempt += 1
                headers = {
                    "User-Agent": "Mozilla/5.0 (compatible; MuseWechatGateway/0.2)",
                    "Accept": "*/*",
                    "Accept-Encoding": "identity",
                    "Connection": "close",
                }
                if partial:
                    headers["Range"] = f"bytes={len(partial)}-"
                try:
                    req = urllib.request.Request(url, headers=headers, method="GET")
                    with self._opener().open(req, timeout=60) as r:
                        status = r.status
                        clen = r.headers.get("Content-Length")
                        enc = r.headers.get("Content-Encoding")
                        te = r.headers.get("Transfer-Encoding")
                        crange = r.headers.get("Content-Range")
                        if status == 206 and partial:
                            base = partial
                            if crange and "/" in crange:
                                total = crange.rsplit("/", 1)[-1]
                                if total.isdigit():
                                    expected = int(total)
                        else:
                            base = b""
                            if clen is not None:
                                expected = int(clen)
                        chunks = []
                        got = 0
                        while True:
                            chunk = r.read(65536)
                            if not chunk:
                                break
                            chunks.append(chunk)
                            got += len(chunk)
                        data = base + b"".join(chunks)
                    log(
                        f"media dl {kind} attempt={attempt} host={host} "
                        f"status={status} clen={clen} enc={enc} te={te} "
                        f"range_from={len(base)} got={got} total={len(data)} expected={expected}"
                    )
                    if expected is not None and len(data) != expected:
                        partial = data
                        raise http.client.IncompleteRead(data, expected)
                    if not data:
                        raise ValueError("empty CDN response")
                    return data
                except Exception as e:
                    last = e
                    if isinstance(e, http.client.IncompleteRead) and e.partial:
                        if len(e.partial) > len(partial):
                            partial = e.partial
                        if e.expected:
                            expected = e.expected
                    log(
                        f"media dl {kind} attempt={attempt} host={host} "
                        f"stage=download err={type(e).__name__} partial={len(partial)} expected={expected}"
                    )
                    _stop.wait(min(1.0 * attempt, 4.0))
            partial = b""
            expected = None
        raise last

    def download_media(self, msg):
        saved = []
        failed = []
        for item in msg.get("item_list") or []:
            t = item.get("type")
            if t not in (2, 4, 5):
                continue
            kind = {2: "image", 4: "file", 5: "video"}[t]
            sub = item.get({2: "image_item", 4: "file_item", 5: "video_item"}[t]) or {}
            media = sub.get("media") or {}
            urls = []
            if media.get("full_url"):
                urls.append(media["full_url"])
            if media.get("encrypt_query_param"):
                constructed = (
                    CDN_BASE + "/download?encrypted_query_param="
                    + urllib.parse.quote(media["encrypt_query_param"], safe="")
                )
                if constructed not in urls:
                    urls.append(constructed)
            log(
                f"media dl {kind} candidates={len(urls)} "
                f"has_full_url={bool(media.get('full_url'))} "
                f"has_eqp={bool(media.get('encrypt_query_param'))} "
                f"has_aeskey={bool(sub.get('aeskey'))} "
                f"has_aes_key={bool(media.get('aes_key'))} "
                f"mid_size={sub.get('mid_size')}"
            )
            if not urls:
                failed.append(kind)
                continue
            try:
                data = self._download_cdn(urls, kind)
                key = None
                if t == 2 and sub.get("aeskey"):
                    key = bytes.fromhex(sub["aeskey"])
                elif media.get("aes_key"):
                    raw = base64.b64decode(media["aes_key"])
                    key = bytes.fromhex(raw.decode()) if len(raw) == 32 else raw
                log(f"media dl {kind} stage=decrypt cipher_len={len(data)} key_len={len(key) if key else 0}")
                if key:
                    if not data or len(data) % 16:
                        raise ValueError(f"ciphertext len {len(data)} not multiple of 16")
                    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
                    dec = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
                    data = dec.update(data) + dec.finalize()
                    pad = data[-1]
                    if not (1 <= pad <= 16) or data[-pad:] != bytes([pad]) * pad:
                        raise ValueError("bad PKCS7 padding after decrypt")
                    data = data[:-pad]
                if not data:
                    raise ValueError("empty media payload")
                name = sub.get("file_name") or f"{int(time.time())}_{uuid.uuid4().hex[:8]}" + {
                    2: ".jpg", 4: ".bin", 5: ".mp4"
                }[t]
                name = os.path.basename(name)
                path = os.path.join(MEDIA_DIR, name)
                atomic_write(path, data, 0o600)
                saved.append(path)
            except Exception as e:
                log(f"media download failed after retries: kind={kind} err={type(e).__name__}")
                failed.append(kind)
        return saved, failed

    def handle_inbound(self, msgs):
        new_ids = []
        with self._state_lock:
            seen = set(self.state["seen_message_ids"])
            owner = self.state.get("owner_user_id")
        for msg in msgs:
            mid = str(msg.get("message_id", ""))
            sender = msg.get("from_user_id", "")
            if msg.get("message_type") != 1:
                if mid:
                    text, media = self.extract_text(msg)
                    if not text and media:
                        text = {"image": "[图片]", "video": "[视频]"}.get(media[0].get("kind"), "[文件]")
                    if text:
                        self._quote_upsert({mid: {
                            "text": text, "kind": "text", "from": "bot", "at": int(time.time())
                        }})
                continue
            if mid and mid in seen:
                continue
            if not owner or sender != owner:
                if sender:
                    self._note_unknown_sender(sender)
                log("ignored message from non-owner sender")
                continue
            text, media = self.extract_text(msg)
            paths, media_failed = self.download_media(msg)
            entry = {
                "id": uuid.uuid4().hex,
                "received_at": now_iso(),
                "message_id": mid,
                "from_user_id": sender,
                "text": text,
                "media": media,
                "media_paths": paths,
                "media_failed": media_failed,
                "processed": False,
            }
            quoted = self._resolve_quote(msg)
            if quoted:
                entry["quoted"] = quoted
            if mid and (text or paths):
                self._quote_upsert({mid: {
                    "text": text or "[图片]",
                    "kind": "text",
                    "from": "user",
                    "at": int(time.time()),
                    **({"media_path": paths[0]} if paths else {}),
                }})
            with self._state_lock:
                if msg.get("context_token") and msg["context_token"] != self.state.get("context_token"):
                    self.state["context_token"] = msg["context_token"]
                    self._typing_ticket = ""
                self.state["last_inbound_at"] = time.time()
                self.state["sent_in_window"] = 0
                if mid:
                    seen.add(mid)
                    new_ids.append(mid)
            self.save_state()
            append_jsonl(INBOX_PATH, entry)
            self.start_typing()
            log(f"inbound message queued (text {len(text)} chars, media {len(media)})")

        if new_ids:
            with self._state_lock:
                self.state["seen_message_ids"] = append_bounded_unique(
                    self.state["seen_message_ids"], new_ids, cap=2000
                )
            self.save_state()
        self.write_status()

    # ---------- typing indicator ----------
    def _send_typing(self, status):
        with self._state_lock:
            owner = self.state.get("owner_user_id", "")
            ctx_tok = self.state.get("context_token", "")
        if not owner or not self.creds:
            return
        ticket = self._typing_ticket
        if not ticket:
            cfg = self.post_fast(
                "/ilink/bot/getconfig",
                {"ilink_user_id": owner, "context_token": ctx_tok, "base_info": self.base_info()},
                timeout=10,
            )
            ticket = cfg.get("typing_ticket") or ""
            if cfg.get("ret") not in (0, None) or not ticket:
                log(f"getconfig ret={cfg.get('ret')}; typing skipped")
                return
            self._typing_ticket = ticket
        self.post_fast(
            "/ilink/bot/sendtyping",
            {
                "ilink_user_id": owner,
                "typing_ticket": ticket,
                "status": status,
                "base_info": self.base_info(),
            },
            timeout=10,
        )

    def start_typing(self):
        inbound_at = time.time()

        def run():
            for _ in range(5):
                if _stop.is_set() or self.phase != "running":
                    return
                if self.state.get("last_outbound_at", 0) > inbound_at:
                    break
                try:
                    self._send_typing(1)
                except Exception as e:
                    self._typing_ticket = ""
                    log(f"typing failed: {type(e).__name__}")
                _stop.wait(8)
            if self.state.get("last_outbound_at", 0) > inbound_at:
                try:
                    self._send_typing(2)
                except Exception:
                    pass

        threading.Thread(target=run, daemon=True).start()

    def poll_loop(self):
        backoff = 2
        while not _stop.is_set() and not self._interrupt_poll.is_set():
            try:
                resp = self.post(
                    "/ilink/bot/getupdates",
                    {"get_updates_buf": self.state.get("cursor", ""), "base_info": self.base_info()},
                    timeout=45,
                    attempts=1,
                )
            except Exception as e:
                log(f"getupdates error: {type(e).__name__}; backoff {backoff}s")
                cmd = self._wait_or_command(backoff)
                if cmd in ("rescan", "unbind"):
                    self._reset_session_for_rebind(unbind=(cmd == "unbind"))
                    return "unbound" if cmd == "unbind" else "rescan"
                backoff = min(backoff * 2, 60)
                continue

            if self._interrupt_poll.is_set() or _stop.is_set():
                break

            backoff = 2
            ret, err = resp.get("ret"), resp.get("errcode")
            if ret == -14 or err == -14:
                log("session expired (-14); pausing up to 1h or until rescan command")
                with self._state_lock:
                    self.state["needs_rescan"] = True
                self.phase = "needs_rescan"
                self.save_state()
                self.write_status()
                cmd = self._wait_or_command(3600)
                unbind = cmd == "unbind"
                self._reset_session_for_rebind(unbind=unbind)
                return "unbound" if unbind else "rescan"
            if ret not in (0, None):
                log(f"getupdates ret={ret} errcode={err}")
                cmd = self._wait_or_command(5)
                if cmd in ("rescan", "unbind"):
                    self._reset_session_for_rebind(unbind=(cmd == "unbind"))
                    return "unbound" if cmd == "unbind" else "rescan"
                continue

            msgs = resp.get("msgs") or []
            new_cursor = resp.get("get_updates_buf") or ""
            if msgs:
                self.handle_inbound(msgs)
            if new_cursor:
                with self._state_lock:
                    self.state["cursor"] = new_cursor
                self.save_state()

        return "interrupted" if self._interrupt_poll.is_set() else "stopped"

    # ---------- outbound ----------
    def send_text(self, text, client_id=None):
        chunks = [text[i:i + TEXT_CHUNK] for i in range(0, len(text), TEXT_CHUNK)] or [""]
        for i, chunk in enumerate(chunks):
            cid = f"{client_id}-{i}" if client_id else None
            self.send_item({"type": 1, "text_item": {"text": chunk}}, client_id=cid)

    def send_item(self, item, client_id=None):
        with self._state_lock:
            owner = self.state["owner_user_id"]
            ctx_tok = self.state.get("context_token", "")
        body = {
            "msg": {
                "from_user_id": "",
                "to_user_id": owner,
                "client_id": client_id or uuid.uuid4().hex,
                "message_type": 2,
                "message_state": 2,
                "context_token": ctx_tok,
                "item_list": [item],
            },
            "base_info": self.base_info(),
        }
        resp = self.post_fast("/ilink/bot/sendmessage", body, timeout=15)
        ret, err = resp.get("ret"), resp.get("errcode")
        log(
            f"sendmessage resp ret={ret} errcode={err} "
            f"errmsg={resp.get('errmsg', '')!r} "
            f"message_id={resp.get('message_id')} keys={sorted(resp)}"
        )
        if ret == -14 or err == -14:
            with self._state_lock:
                self.state["needs_rescan"] = True
            self.phase = "needs_rescan"
            self.save_state()
            self.write_status()
            raise SessionExpiredError("sendmessage session expired (-14); rescan needed")
        if ret not in (0, None):
            raise RuntimeError(f"sendmessage ret={ret} errmsg={resp.get('errmsg', '')}")
        if not resp.get("message_id"):
            raise RuntimeError("sendmessage silent drop: ret=0, no message_id")

        if item.get("type") == 1:
            qtext = (item.get("text_item") or {}).get("text", "")
        else:
            qtext = {2: "[图片]", 5: "[视频]"}.get(item.get("type"), "[文件]")
        if qtext:
            self._quote_upsert({str(resp["message_id"]): {
                "text": qtext, "kind": "text", "from": "bot", "at": int(time.time())
            }})
        with self._state_lock:
            self.state["sent_in_window"] = self.state.get("sent_in_window", 0) + 1
            self.state["last_outbound_at"] = time.time()
        self.save_state()
        self.write_status()

    def send_file(self, path, client_id=None):
        with open(path, "rb") as f:
            plain = f.read()
        mime = mimetypes.guess_type(path)[0] or ""
        if mime.startswith("image/"):
            media_type, item_type, sub_key = 1, 2, "image_item"
        elif mime.startswith("video/"):
            media_type, item_type, sub_key = 2, 5, "video_item"
        else:
            media_type, item_type, sub_key = 3, 4, "file_item"
        key = os.urandom(16)
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        pad = 16 - (len(plain) % 16)
        enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
        cipher = enc.update(plain + bytes([pad]) * pad) + enc.finalize()
        filekey = uuid.uuid4().hex
        with self._state_lock:
            owner = self.state["owner_user_id"]
        resp = self.post(
            "/ilink/bot/getuploadurl",
            {
                "filekey": filekey,
                "media_type": media_type,
                "to_user_id": owner,
                "rawsize": len(plain),
                "rawfilemd5": hashlib.md5(plain).hexdigest(),
                "filesize": len(cipher),
                "no_need_thumb": True,
                "aeskey": key.hex(),
                "base_info": self.base_info(),
            },
            timeout=30,
        )
        upload_url = resp.get("upload_full_url")
        if not upload_url and resp.get("upload_param"):
            upload_url = (
                CDN_BASE
                + "/upload?encrypted_query_param="
                + urllib.parse.quote(resp["upload_param"])
                + "&filekey="
                + urllib.parse.quote(filekey)
            )
        if not upload_url:
            raise RuntimeError("getuploadurl returned no upload url")
        _, up_headers = self._open_retry(
            lambda: urllib.request.Request(
                upload_url,
                data=cipher,
                method="POST",
                headers={"Content-Type": "application/octet-stream"},
            ),
            timeout=120,
            attempts=3,
        )
        enc_param = up_headers.get("x-encrypted-param")
        if not enc_param:
            raise RuntimeError("upload missing x-encrypted-param header")
        sub = {
            "media": {
                "encrypt_query_param": enc_param,
                "aes_key": base64.b64encode(key.hex().encode()).decode(),
                "encrypt_type": 1,
            }
        }
        if item_type == 4:
            sub["file_name"] = os.path.basename(path)
            sub["len"] = str(len(plain))
        elif item_type == 2:
            sub["mid_size"] = len(cipher)
        elif item_type == 5:
            sub["video_size"] = len(cipher)
        self.send_item({"type": item_type, sub_key: sub}, client_id=client_id)

    @staticmethod
    def _outbox_sig():
        try:
            st = os.stat(OUTBOX_PATH)
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return (0, 0)

    def _process_pending_command_if_running(self):
        if self.phase != "running":
            return
        cmd = self._pop_command()
        if cmd in ("rescan", "unbind"):
            self._interrupt_poll.set()
            self._reset_session_for_rebind(unbind=(cmd == "unbind"))

    def outbox_loop(self):
        """Single long-lived outbound worker thread. Handles outbox & live commands."""
        last_sig = None
        has_pending_retry = False
        while not _stop.is_set():
            self._process_pending_command_if_running()
            sig = self._outbox_sig()
            can_send = (
                self.phase == "running"
                and self.creds
                and self.state.get("owner_user_id")
                and not self.state.get("needs_rescan")
                and self.window_open()
            )
            if can_send and (sig != last_sig or has_pending_retry) and os.path.exists(OUTBOX_PATH):
                has_pending_retry = False
                new_processed = []
                try:
                    with open(OUTBOX_PATH, encoding="utf-8") as f:
                        lines = [ln for ln in f if ln.strip()]
                    with self._state_lock:
                        processed = set(self.state["processed_outbox_ids"])
                    for ln in lines:
                        if _stop.is_set() or self.phase != "running":
                            break
                        try:
                            entry = json.loads(ln)
                        except ValueError:
                            continue
                        eid = entry.get("id")
                        if not eid or eid in processed:
                            continue
                        if not self.window_open():
                            has_pending_retry = True
                            break
                        try:
                            if entry.get("file"):
                                if entry.get("caption"):
                                    self.send_text(entry["caption"], client_id=eid + "-cap")
                                self.send_file(entry["file"], client_id=eid)
                            else:
                                self.send_text(entry.get("text", ""), client_id=eid)
                            append_jsonl(RESULTS_PATH, {"id": eid, "ok": True, "at": now_iso()})
                            log("outbound message sent")
                            processed.add(eid)
                            new_processed.append(eid)
                        except SessionExpiredError:
                            # Do NOT burn retry quota when iLink session expires (-14).
                            has_pending_retry = True
                            log("outbound deferred due to session expiry (-14)")
                            break
                        except Exception as e:
                            with self._state_lock:
                                attempts = self.state.setdefault("outbox_attempts", {})
                                attempts[eid] = attempts.get(eid, 0) + 1
                                count = attempts[eid]
                            self.save_state()
                            if count < 5:
                                has_pending_retry = True
                                log(f"outbound send failed (attempt {count}/5), will retry: {str(e)[:150]}")
                                _stop.wait(3)
                                continue
                            append_jsonl(RESULTS_PATH, {
                                "id": eid, "ok": False, "at": now_iso(), "error": str(e)[:300]
                            })
                            log(f"outbound send failed permanently: {str(e)[:200]}")
                            processed.add(eid)
                            new_processed.append(eid)
                    if new_processed:
                        with self._state_lock:
                            self.state["processed_outbox_ids"] = append_bounded_unique(
                                self.state["processed_outbox_ids"], new_processed, cap=2000
                            )
                        self.save_state()
                    last_sig = sig
                except Exception as e:
                    has_pending_retry = True
                    log(f"outbox loop error: {type(e).__name__}")

            deadline = time.time() + 0.5
            while not _stop.is_set() and time.time() < deadline:
                if self._outbox_sig() != sig or os.path.exists(COMMAND_PATH):
                    break
                _stop.wait(0.02)

    # ---------- main ----------
    def run(self):
        os.makedirs(STATE_DIR, exist_ok=True)
        lock_fd = os.open(LOCK_PATH, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            log("another gateway instance holds the lock; exiting")
            return 1
        log("gateway starting")
        self._seed_quote_cache_from_inbox()
        if not self._outbox_started:
            self._outbox_started = True
            threading.Thread(target=self.outbox_loop, daemon=True).start()

        while not _stop.is_set():
            if not self.creds:
                res = self.login_loop()
                if res == "unbound":
                    while not _stop.is_set():
                        cmd = self._wait_or_command(3600)
                        if cmd in ("rescan", "refresh_qr"):
                            break
                    continue
                if res != "bound":
                    break

            self._interrupt_poll.clear()
            self.phase = "running"
            self.write_status()
            for path in ("/ilink/bot/msg/notifystop", "/ilink/bot/msg/notifystart"):
                try:
                    resp = self.post(path, {"base_info": self.base_info()}, timeout=15)
                    log(f"{path.rsplit('/', 1)[-1]} ret={resp.get('ret')} errcode={resp.get('errcode')}")
                except Exception as e:
                    log(f"{path.rsplit('/', 1)[-1]} failed: {type(e).__name__}")

            outcome = self.poll_loop()
            if outcome == "unbound":
                while not _stop.is_set():
                    cmd = self._wait_or_command(3600)
                    if cmd in ("rescan", "refresh_qr"):
                        break
            elif outcome != "rescan":
                try:
                    self.post("/ilink/bot/msg/notifystop", {"base_info": self.base_info()}, timeout=15)
                except Exception:
                    pass

        self.phase = "stopped"
        self.write_status()
        log("gateway stopped")
        return 0


if __name__ == "__main__":
    _gw = Gateway()

    def _shutdown(*_):
        if _stop.is_set():
            return
        _stop.set()

        def _notify_and_exit():
            try:
                if _gw.creds:
                    resp = _gw.post("/ilink/bot/msg/notifystop", {"base_info": _gw.base_info()}, timeout=10)
                    log(f"notifystop on shutdown ret={resp.get('ret')} errcode={resp.get('errcode')}")
            except Exception as e:
                log(f"notifystop on shutdown failed: {type(e).__name__}")
            log("gateway stopped")
            os._exit(0)

        threading.Thread(target=_notify_and_exit, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    sys.exit(_gw.run())
