#!/usr/bin/env python3
"""WeChat ClawBot / iLink gateway for Muse.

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
  state/qr.png                  current login QR (when awaiting scan)
  state/media/                  downloaded inbound media
  gateway.log                   redacted log

Outbox entry format (one JSON object per line, append-only):
  {"id": "<unique>", "text": "..."}                      text reply
  {"id": "<unique>", "file": "/abs/path", "caption": ""} image/video/file
The gateway tracks processed outbox ids in state.json; never edit old lines.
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
QR_PATH = os.path.join(STATE_DIR, "qr.png")
QUOTE_CACHE_PATH = os.path.join(STATE_DIR, "quote_cache.json")
UNKNOWN_SENDERS_PATH = os.path.join(STATE_DIR, "unknown_senders.json")
LOG_PATH = os.path.join(BASE_DIR, "gateway.log")
LOCK_PATH = os.path.join(STATE_DIR, "gateway.lock")

DEFAULT_BASE = "https://ilinkai.weixin.qq.com"
CDN_BASE = "https://novac2c.cdn.weixin.qq.com/c2c"
CHANNEL_VERSION = "3.0.1/muse-wechat-gateway-0.1"
CLIENT_VERSION = str((3 << 16) | (0 << 8) | 1)
TEXT_CHUNK = 3500          # chars per outbound text item (community ~4000 cap)
QUOTA_LIMIT = 10           # consecutive outbound msgs per inbound window
WINDOW_SECS = 24 * 3600

sys.path.insert(0, os.path.join(BASE_DIR, "vendor"))

_stop = threading.Event()


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def log(msg):
    line = f"{now_iso()} {msg}\n"
    try:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line)
    except OSError:
        pass
    print(line, end="", flush=True)


def atomic_write(path, data_bytes, mode=0o600):
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.write(fd, data_bytes)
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
        self.state.setdefault("sent_in_window", 0)
        self.state.setdefault("seen_message_ids", [])
        self.state.setdefault("processed_outbox_ids", [])
        self.state.setdefault("needs_rescan", False)
        self.phase = "starting"
        self._state_lock = threading.Lock()
        # Outbound proxy: WECHAT_GATEWAY_PROXY wins, then the standard
        # HTTPS_PROXY/https_proxy. Empty means direct connection.
        # On Muse cloud VMs the environment proxy is normally set and
        # direct egress to Tencent may time out, so keep it if present.
        proxy = (os.environ.get("WECHAT_GATEWAY_PROXY")
                 or os.environ.get("HTTPS_PROXY")
                 or os.environ.get("https_proxy") or "")
        if proxy:
            u = urllib.parse.urlparse(proxy)
            proxy = f"{u.scheme}://{u.hostname}:{u.port}"  # strip any userinfo
        self.proxy = proxy
        # Warm pooled connection for small JSON posts (sendmessage /
        # sendtyping / getconfig). Typing on inbound builds the tunnel,
        # so the reply seconds later skips proxy CONNECT + TLS setup.
        # Any failure discards it and falls back to _open_retry.
        self._pool_lock = threading.Lock()
        self._pool_conn = None
        self._pool_host = ""

    def _opener(self):
        # Fresh opener (new proxy tunnel) per attempt: the egress proxy
        # frequently drops reused/long-lived connections
        # (RemoteDisconnected / IncompleteRead), so never reuse one.
        if not self.proxy:
            return urllib.request.build_opener()
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({"https": self.proxy, "http": self.proxy}))

    def _open_retry(self, make_req, timeout, attempts=3, read_body=True):
        """Open request with connection-level retries on transient drops.
        make_req() must build a fresh Request each call. Returns
        (body_bytes, headers)."""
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
            except (http.client.IncompleteRead, http.client.RemoteDisconnected,
                    ConnectionResetError, ConnectionAbortedError,
                    BrokenPipeError, TimeoutError, urllib.error.URLError) as e:
                last = e
                if i + 1 < attempts:
                    _stop.wait(1.5 * (i + 1))
        raise last

    # ---------- persistence ----------
    def save_state(self):
        with self._state_lock:
            atomic_write(STATE_PATH, json.dumps(self.state).encode())

    def save_creds(self):
        atomic_write(CRED_PATH, json.dumps(self.creds).encode())

    def write_status(self, extra=None):
        st = {
            "phase": self.phase,
            "updated_at": now_iso(),
            "bound": bool(self.creds),
            "needs_rescan": bool(self.state.get("needs_rescan")),
            "last_inbound_at": self.state.get("last_inbound_at") or None,
            "sent_in_window": self.state.get("sent_in_window", 0),
            "window_open": self.window_open(),
            "qr_path": QR_PATH if os.path.exists(QR_PATH) else None,
        }
        if extra:
            st.update(extra)
        atomic_write(STATUS_PATH, json.dumps(st, ensure_ascii=False).encode(), 0o644)

    def window_open(self):
        last = self.state.get("last_inbound_at") or 0
        return bool(last) and (time.time() - last) < WINDOW_SECS \
            and self.state.get("sent_in_window", 0) < QUOTA_LIMIT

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
                url, data=payload, headers=self.headers(auth=auth),
                method="POST"),
            timeout=timeout, attempts=attempts)
        return json.loads(data.decode("utf-8", "replace"))

    def _pool_connect(self, host, timeout):
        import http.client
        if self.proxy:
            pu = urllib.parse.urlparse(self.proxy)
            raw = socket.create_connection((pu.hostname, pu.port), timeout=timeout)
            raw.sendall(f"CONNECT {host}:443 HTTP/1.1\r\n"
                        f"Host: {host}:443\r\n\r\n".encode())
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
        """POST small JSON over the warm pooled connection; on any
        failure discard it and fall back to post() with full retries.
        Safe for sendmessage: stable client_id dedupes server-side if
        the pooled attempt actually landed before failing."""
        host = urllib.parse.urlparse(self.base_url()).hostname or ""
        payload = json.dumps(body).encode()
        try:
            with self._pool_lock:
                if self._pool_conn is None or self._pool_host != host:
                    self._pool_conn = self._pool_connect(host, timeout)
                    self._pool_host = host
                conn = self._pool_conn
                conn.sock.settimeout(timeout)
                conn.request("POST", path, body=payload,
                             headers=self.headers())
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
                url, headers=self.headers(json_body=False), method="GET"),
            timeout=timeout, attempts=3)
        return json.loads(data.decode("utf-8", "replace"))

    def base_info(self):
        return {"channel_version": CHANNEL_VERSION,
                "bot_agent": "MuseWechatGateway/0.1"}

    # ---------- login ----------
    def fetch_qr(self):
        local = [self.creds["bot_token"]] if self.creds else []
        resp = self.post("/ilink/bot/get_bot_qrcode?bot_type=3",
                         {"local_token_list": local}, auth=False,
                         base=DEFAULT_BASE, timeout=20)
        content = resp.get("qrcode_img_content") or ""
        qrcode_val = resp.get("qrcode") or ""
        if not content or not qrcode_val:
            raise RuntimeError(f"get_bot_qrcode unexpected response keys={sorted(resp)}")
        import qrcode as qrlib
        img = qrlib.make(content)
        tmp = QR_PATH + ".tmp.png"
        img.save(tmp)
        os.replace(tmp, QR_PATH)
        log("login QR generated")
        return qrcode_val

    def login_loop(self):
        """Block until bound. Refresh QR on expiry (max 3 per round, then retry)."""
        self.phase = "awaiting_scan"
        refreshes = 0
        qrcode_val = self.fetch_qr()
        poll_base = DEFAULT_BASE
        verify_code = None
        self.write_status()
        while not _stop.is_set():
            url = poll_base + "/ilink/bot/get_qrcode_status?qrcode=" + \
                urllib.parse.quote(qrcode_val)
            if verify_code:
                url += "&verify_code=" + urllib.parse.quote(verify_code)
            try:
                resp = self.get(url, timeout=45)
            except Exception as e:  # treated as wait per protocol doc
                log(f"qr status poll error: {type(e).__name__}")
                _stop.wait(3)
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
                self.state["owner_user_id"] = self.creds["ilink_user_id"]
                self.state["needs_rescan"] = False
                self.save_state()
                try:
                    os.remove(QR_PATH)
                except OSError:
                    pass
                log("login confirmed; credentials saved")
                return True
            if status == "scaned":
                verify_code = None
                self.phase = "scanned_waiting_confirm"
                self.write_status()
                log("QR scanned, waiting for confirm on phone")
            elif "need_verifycode" in status:
                # Phone shows a PIN; user must relay it via state/verify_code.txt
                self.phase = "need_verifycode"
                self.write_status()
                pin_path = os.path.join(STATE_DIR, "verify_code.txt")
                pin = ""
                if os.path.exists(pin_path):
                    with open(pin_path) as f:
                        pin = f.read().strip()
                    os.remove(pin_path)
                if pin:
                    verify_code = pin
                    log("verify code supplied, retrying poll")
                else:
                    log("waiting for verify PIN in state/verify_code.txt")
                    _stop.wait(5)
            elif status == "scaned_but_redirect" and resp.get("redirect_host"):
                poll_base = "https://" + resp["redirect_host"]
                log("qr poll redirected to another host")
            elif status == "binded_redirect":
                log("already bound to this instance; no new credentials issued")
                if self.creds:
                    return True
                self.phase = "binded_redirect_no_creds"
                self.write_status()
                _stop.wait(30)
            elif status in ("expired", "verify_code_blocked"):
                refreshes += 1
                verify_code = None
                if refreshes > 3:
                    log("QR refresh limit reached; pausing before new round")
                    _stop.wait(60)
                    refreshes = 0
                qrcode_val = self.fetch_qr()
                poll_base = DEFAULT_BASE
                self.phase = "awaiting_scan"
                self.write_status()
            # wait / unknown: keep polling
        return False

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
                media.append({"kind": "file",
                              "file_name": (item.get("file_item") or {}).get("file_name", "")})
            elif t == 5:
                media.append({"kind": "video"})
            else:
                media.append({"kind": f"type{t}"})
        return "\n".join(p for p in parts if p), media

    # ---------- quote cache ----------
    # iLink ref_msg carries only the quoted message's id (full quote) or
    # id + partial_text fragment (selective quote), never the original
    # text. Restoring it needs a local id -> content cache, fed by
    # inbound owner messages, bot echoes in getupdates, and confirmed
    # outbound sends. Best-effort: a lost cache only costs a future
    # quote resolution, never a duplicate send. (Design inspired by
    # gfydfhcf/wechat-ilink-muse-bridge; implemented independently.)
    QUOTE_TTL = 30 * 86400
    QUOTE_CAP = 10000

    def _load_quote_cache(self):
        data = read_json(QUOTE_CACHE_PATH, {})
        if not isinstance(data, dict):
            return {"by_id": {}, "by_svr": {}}
        return {"by_id": data.get("by_id") or {},
                "by_svr": data.get("by_svr") or {}}

    def _save_quote_cache(self, cache):
        now = int(time.time())
        by_id = {m: e for m, e in cache["by_id"].items()
                 if now - int(e.get("at", 0) or 0) <= self.QUOTE_TTL}
        if len(by_id) > self.QUOTE_CAP:
            ordered = sorted(by_id.items(), key=lambda kv: kv[1].get("at", 0))
            by_id = dict(ordered[-self.QUOTE_CAP:])
        cache = {"by_id": by_id,
                 "by_svr": {s: m for s, m in cache["by_svr"].items()
                            if m in by_id}}
        try:
            atomic_write(QUOTE_CACHE_PATH,
                         json.dumps(cache, ensure_ascii=False).encode())
        except OSError as e:
            log(f"quote cache save failed: {type(e).__name__}")

    def _quote_upsert(self, entries, svr_map=None):
        if not entries and not svr_map:
            return
        cache = self._load_quote_cache()
        cache["by_id"].update(entries)
        if svr_map:
            cache["by_svr"].update(svr_map)
        self._save_quote_cache(cache)

    def _seed_quote_cache_from_inbox(self):
        """One-time backfill so quotes of pre-cache messages resolve."""
        cache = self._load_quote_cache()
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
                            "text": text, "kind": "text", "from": "user",
                            "at": int(time.time()),
                            **({"media_path": paths[0]} if paths else {})}
        except OSError:
            return
        if entries:
            self._quote_upsert(entries)
            log(f"quote cache seeded from inbox: {len(entries)} entries")

    def _resolve_quote(self, msg):
        """Return quoted-content dict for the first ref_msg in msg, or None."""
        for item in msg.get("item_list") or []:
            ref = item.get("ref_msg")
            if not isinstance(ref, dict) or not ref:
                continue
            ref_item = ref.get("message_item") or {}
            target = ref_item.get("msg_id") or ref.get("msg_id")
            cache = self._load_quote_cache()
            if not target and ref.get("svr_id"):
                target = cache["by_svr"].get(str(ref["svr_id"]))
            entry = cache["by_id"].get(str(target)) if target else None
            quoted = {}
            if target:
                quoted["ref_msg_id"] = str(target)
            if ref.get("svr_id"):
                quoted["ref_svr_id"] = str(ref["svr_id"])
                if ref_item.get("msg_id"):
                    self._quote_upsert(
                        {}, {str(ref["svr_id"]): str(ref_item["msg_id"])})
            if ref.get("title"):
                quoted["title"] = ref["title"]
            partial = ref.get("partial_text") or {}
            if partial.get("start") or partial.get("end"):
                quoted["fragment"] = {"start": partial.get("start"),
                                      "end": partial.get("end")}
            if entry:
                quoted.update({k: entry[k] for k in
                               ("text", "kind", "from", "media_path")
                               if entry.get(k)})
                quoted["resolved"] = True
            else:
                quoted["resolved"] = False
            return quoted
        return None

    def _note_unknown_sender(self, sender):
        """Approval queue: ids + counts only, never message content."""
        book = read_json(UNKNOWN_SENDERS_PATH, {})
        if not isinstance(book, dict):
            book = {}
        now = int(time.time())
        ent = book.get(sender) or {"first_seen": now, "count": 0}
        ent["last_seen"] = now
        ent["count"] = ent.get("count", 0) + 1
        book[sender] = ent
        if len(book) > 100:
            book = dict(sorted(book.items(),
                               key=lambda kv: kv[1].get("last_seen", 0))[-100:])
        try:
            atomic_write(UNKNOWN_SENDERS_PATH,
                         json.dumps(book).encode())
        except OSError:
            pass

    def _download_cdn(self, urls, kind):
        """Download CDN bytes with diagnostics + Range resume.

        urls: candidate URLs in preference order (full_url, constructed).
        Logs host/status/lengths/stage only -- never the URL query, key,
        or token. Raises the last error when all attempts fail.
        """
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
                    "User-Agent": "Mozilla/5.0 (compatible; MuseWechatGateway/0.1)",
                    "Accept": "*/*",
                    "Accept-Encoding": "identity",
                    "Connection": "close",
                }
                if partial:
                    headers["Range"] = f"bytes={len(partial)}-"
                try:
                    req = urllib.request.Request(url, headers=headers,
                                                 method="GET")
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
                    log(f"media dl {kind} attempt={attempt} host={host} "
                        f"status={status} clen={clen} enc={enc} te={te} "
                        f"range_from={len(base)} got={got} total={len(data)} "
                        f"expected={expected}")
                    if expected is not None and len(data) != expected:
                        partial = data
                        raise http.client.IncompleteRead(data, expected)
                    if not data:
                        raise ValueError("empty CDN response")
                    return data
                except Exception as e:
                    last = e
                    if isinstance(e, http.client.IncompleteRead) and e.partial:
                        # Keep the longest partial for Range resume.
                        if len(e.partial) > len(partial):
                            partial = e.partial
                        if e.expected:
                            expected = e.expected
                    log(f"media dl {kind} attempt={attempt} host={host} "
                        f"stage=download err={type(e).__name__} "
                        f"partial={len(partial)} expected={expected}")
                    _stop.wait(min(1.0 * attempt, 4.0))
            # Next candidate URL: partial bytes may belong to a different
            # representation, so restart clean.
            partial = b""
            expected = None
        raise last

    def download_media(self, msg):
        """Download+decrypt inbound media with retries.
        Returns (saved_paths, failed_kinds)."""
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
                constructed = CDN_BASE + "/download?encrypted_query_param=" + \
                    urllib.parse.quote(media["encrypt_query_param"], safe="")
                if constructed not in urls:
                    urls.append(constructed)
            log(f"media dl {kind} candidates={len(urls)} "
                f"has_full_url={bool(media.get('full_url'))} "
                f"has_eqp={bool(media.get('encrypt_query_param'))} "
                f"has_aeskey={bool(sub.get('aeskey'))} "
                f"has_aes_key={bool(media.get('aes_key'))} "
                f"mid_size={sub.get('mid_size')}")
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
                log(f"media dl {kind} stage=decrypt cipher_len={len(data)} "
                    f"key_len={len(key) if key else 0}")
                if key:
                    if not data or len(data) % 16:
                        raise ValueError(f"ciphertext len {len(data)} not multiple of 16")
                    from cryptography.hazmat.primitives.ciphers import (
                        Cipher, algorithms, modes)
                    dec = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
                    data = dec.update(data) + dec.finalize()
                    pad = data[-1]
                    if not (1 <= pad <= 16) or data[-pad:] != bytes([pad]) * pad:
                        raise ValueError("bad PKCS7 padding after decrypt")
                    data = data[:-pad]
                if not data:
                    raise ValueError("empty media payload")
                name = sub.get("file_name") or \
                    f"{int(time.time())}_{uuid.uuid4().hex[:8]}" + \
                    {2: ".jpg", 4: ".bin", 5: ".mp4"}[t]
                name = os.path.basename(name)
                path = os.path.join(MEDIA_DIR, name)
                atomic_write(path, data, 0o600)
                saved.append(path)
            except Exception as e:
                log(f"media download failed after retries: "
                    f"kind={kind} err={type(e).__name__}")
                failed.append(kind)
        return saved, failed

    def handle_inbound(self, msgs):
        seen = set(self.state["seen_message_ids"])
        for msg in msgs:
            mid = str(msg.get("message_id", ""))
            sender = msg.get("from_user_id", "")
            if msg.get("message_type") != 1:
                # Bot echo: cache it so the owner can quote our replies.
                if mid:
                    text, media = self.extract_text(msg)
                    if not text and media:
                        text = {"image": "[图片]", "video": "[视频]"}.get(
                            media[0].get("kind"), "[文件]")
                    if text:
                        self._quote_upsert({mid: {
                            "text": text, "kind": "text", "from": "bot",
                            "at": int(time.time())}})
                continue
            if mid and mid in seen:
                continue
            owner = self.state.get("owner_user_id")
            if not owner or sender != owner:
                # Fail closed: bound gateway with no recorded owner
                # accepts nobody. Strangers never queue, never wake
                # the worker; only id+count is noted for approval.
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
                    "text": text or "[图片]", "kind": "text",
                    "from": "user", "at": int(time.time()),
                    **({"media_path": paths[0]} if paths else {})}})
            # Update context_token BEFORE queueing/typing so any reply
            # or typing call triggered by this message uses the fresh
            # token from this inbound message, never a stale one.
            if msg.get("context_token") and \
                    msg["context_token"] != self.state.get("context_token"):
                self.state["context_token"] = msg["context_token"]
                self._typing_ticket = ""
            self.state["last_inbound_at"] = time.time()
            self.state["sent_in_window"] = 0
            self.save_state()
            append_jsonl(INBOX_PATH, entry)
            self.start_typing()
            if mid:
                seen.add(mid)
            log(f"inbound message queued (text {len(text)} chars, media {len(media)})")
        self.state["seen_message_ids"] = sorted(seen)[-2000:]
        self.save_state()
        self.write_status()

    # ---------- typing indicator ----------
    def _send_typing(self, status):
        # getconfig -> typing_ticket -> sendtyping (official protocol.md).
        # Ticket cached; post() already retries dropped connections.
        owner = self.state.get("owner_user_id", "")
        if not owner or not self.creds:
            return
        ticket = getattr(self, "_typing_ticket", "")
        if not ticket:
            cfg = self.post_fast("/ilink/bot/getconfig", {
                "ilink_user_id": owner,
                "context_token": self.state.get("context_token", ""),
                "base_info": self.base_info(),
            }, timeout=10)
            ticket = cfg.get("typing_ticket") or ""
            if cfg.get("ret") not in (0, None) or not ticket:
                log(f"getconfig ret={cfg.get('ret')}; typing skipped")
                return
            self._typing_ticket = ticket
        self.post_fast("/ilink/bot/sendtyping", {
            "ilink_user_id": owner,
            "typing_ticket": ticket,
            "status": status,
            "base_info": self.base_info(),
        }, timeout=10)

    def start_typing(self):
        # Fire-and-forget: show "typing" immediately on inbound, renew
        # every 8s until a reply goes out or ~40s pass. Never blocks
        # the poll loop or message handling.
        inbound_at = time.time()

        def run():
            for _ in range(5):
                if _stop.is_set():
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
        while not _stop.is_set():
            try:
                resp = self.post("/ilink/bot/getupdates", {
                    "get_updates_buf": self.state.get("cursor", ""),
                    "base_info": self.base_info(),
                }, timeout=50, attempts=1)
            except Exception as e:
                log(f"getupdates error: {type(e).__name__}; backoff {backoff}s")
                _stop.wait(backoff)
                backoff = min(backoff * 2, 60)
                continue
            backoff = 2
            ret, err = resp.get("ret"), resp.get("errcode")
            if ret == -14 or err == -14:
                log("session expired (-14); pausing 1h, rescan likely needed")
                self.state["needs_rescan"] = True
                self.phase = "needs_rescan"
                self.save_state()
                self.write_status()
                _stop.wait(3600)
                # After pause, drop credentials and go back to QR login.
                self.creds = None
                try:
                    os.remove(CRED_PATH)
                except OSError:
                    pass
                return
            if ret not in (0, None):
                log(f"getupdates ret={ret} errcode={err}")
                _stop.wait(5)
                continue
            msgs = resp.get("msgs") or []
            new_cursor = resp.get("get_updates_buf") or ""
            if msgs:
                self.handle_inbound(msgs)
            if new_cursor:
                self.state["cursor"] = new_cursor
                self.save_state()

    # ---------- outbound ----------
    def send_text(self, text, client_id=None):
        chunks = [text[i:i + TEXT_CHUNK]
                  for i in range(0, len(text), TEXT_CHUNK)] or [""]
        for i, chunk in enumerate(chunks):
            cid = f"{client_id}-{i}" if client_id else None
            self.send_item({"type": 1, "text_item": {"text": chunk}},
                           client_id=cid)

    def send_item(self, item, client_id=None):
        body = {
            "msg": {
                "from_user_id": "",
                "to_user_id": self.state["owner_user_id"],
                "client_id": client_id or uuid.uuid4().hex,
                "message_type": 2,
                "message_state": 2,
                "context_token": self.state.get("context_token", ""),
                "item_list": [item],
            },
            "base_info": self.base_info(),
        }
        resp = self.post_fast("/ilink/bot/sendmessage", body, timeout=15)
        ret, err = resp.get("ret"), resp.get("errcode")
        # Always record the business result: ret=0/absent has been
        # observed with silent non-delivery, so the response shape
        # (keys, message_id presence) is the only diagnostic.
        log(f"sendmessage resp ret={ret} errcode={err} "
            f"errmsg={resp.get('errmsg','')!r} "
            f"message_id={resp.get('message_id')} keys={sorted(resp)}")
        if ret == -14 or err == -14:
            self.state["needs_rescan"] = True
            self.phase = "needs_rescan"
            self.save_state()
            self.write_status()
            raise RuntimeError("sendmessage session expired (-14); rescan needed")
        if ret not in (0, None):
            raise RuntimeError(f"sendmessage ret={ret} errmsg={resp.get('errmsg','')}")
        if not resp.get("message_id"):
            # ret=0 with no message_id = silent drop (server accepted
            # nothing). Treat as failure so the outbox retry path runs
            # with the same client_id instead of recording a phantom
            # success. (Lesson also documented by
            # gfydfhcf/wechat-ilink-muse-bridge.)
            raise RuntimeError("sendmessage silent drop: ret=0, no message_id")
        # Cache our own reply so the owner can quote it later.
        if item.get("type") == 1:
            qtext = (item.get("text_item") or {}).get("text", "")
        else:
            qtext = {2: "[图片]", 5: "[视频]"}.get(item.get("type"), "[文件]")
        if qtext:
            self._quote_upsert({str(resp["message_id"]): {
                "text": qtext, "kind": "text", "from": "bot",
                "at": int(time.time())}})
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
        resp = self.post("/ilink/bot/getuploadurl", {
            "filekey": filekey,
            "media_type": media_type,
            "to_user_id": self.state["owner_user_id"],
            "rawsize": len(plain),
            "rawfilemd5": hashlib.md5(plain).hexdigest(),
            "filesize": len(cipher),
            "no_need_thumb": True,
            "aeskey": key.hex(),
            "base_info": self.base_info(),
        }, timeout=30)
        upload_url = resp.get("upload_full_url")
        if not upload_url and resp.get("upload_param"):
            upload_url = CDN_BASE + "/upload?encrypted_query_param=" + \
                urllib.parse.quote(resp["upload_param"]) + \
                "&filekey=" + urllib.parse.quote(filekey)
        if not upload_url:
            raise RuntimeError("getuploadurl returned no upload url")
        _, up_headers = self._open_retry(
            lambda: urllib.request.Request(
                upload_url, data=cipher, method="POST",
                headers={"Content-Type": "application/octet-stream"}),
            timeout=120, attempts=3)
        enc_param = up_headers.get("x-encrypted-param")
        if not enc_param:
            raise RuntimeError("upload missing x-encrypted-param header")
        sub = {"media": {
            "encrypt_query_param": enc_param,
            "aes_key": base64.b64encode(key.hex().encode()).decode(),
            "encrypt_type": 1,
        }}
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

    def outbox_loop(self):
        while not _stop.is_set():
            sig = self._outbox_sig()
            try:
                lines = []
                if os.path.exists(OUTBOX_PATH):
                    with open(OUTBOX_PATH, encoding="utf-8") as f:
                        lines = [ln for ln in f if ln.strip()]
                processed = set(self.state["processed_outbox_ids"])
                for ln in lines:
                    if _stop.is_set():
                        break
                    try:
                        entry = json.loads(ln)
                    except ValueError:
                        continue
                    eid = entry.get("id")
                    if not eid or eid in processed:
                        continue
                    if not self.creds or not self.state.get("owner_user_id"):
                        break  # not bound yet; retry later
                    if not self.window_open():
                        break  # wait for next inbound to reopen window
                    try:
                        if entry.get("file"):
                            if entry.get("caption"):
                                self.send_text(entry["caption"],
                                               client_id=eid + "-cap")
                            self.send_file(entry["file"], client_id=eid)
                        else:
                            self.send_text(entry.get("text", ""),
                                           client_id=eid)
                        append_jsonl(RESULTS_PATH, {
                            "id": eid, "ok": True, "at": now_iso()})
                        log("outbound message sent")
                    except Exception as e:
                        attempts = self.state.setdefault("outbox_attempts", {})
                        attempts[eid] = attempts.get(eid, 0) + 1
                        if attempts[eid] < 5:
                            # Keep unprocessed; retry on a later loop.
                            # Stable client_id=eid dedupes server-side
                            # if an earlier attempt actually landed.
                            log(f"outbound send failed (attempt "
                                f"{attempts[eid]}/5), will retry: "
                                f"{str(e)[:150]}")
                            self.save_state()
                            _stop.wait(3)
                            continue
                        append_jsonl(RESULTS_PATH, {
                            "id": eid, "ok": False, "at": now_iso(),
                            "error": str(e)[:300]})
                        log(f"outbound send failed permanently: {str(e)[:200]}")
                    processed.add(eid)
                    self.state["processed_outbox_ids"] = sorted(processed)[-2000:]
                    self.save_state()
            except Exception as e:
                log(f"outbox loop error: {type(e).__name__}")
            # Near-instant pickup: stat every 20ms until outbox changes,
            # 0.5s cap so window/quota state still gets rechecked.
            deadline = time.time() + 0.5
            while not _stop.is_set() and time.time() < deadline:
                if self._outbox_sig() != sig:
                    break
                _stop.wait(0.02)

    # ---------- main ----------
    def run(self):
        # single-instance lock
        os.makedirs(STATE_DIR, exist_ok=True)
        lock_fd = os.open(LOCK_PATH, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            log("another gateway instance holds the lock; exiting")
            return 1
        log("gateway starting")
        self._seed_quote_cache_from_inbox()
        while not _stop.is_set():
            if not self.creds:
                if not self.login_loop():
                    break
            self.phase = "running"
            self.write_status()
            # Clear any stale server-side session left by a previous
            # instance killed without notifystop (VM replacement,
            # SIGKILL after TimeoutStopSec), then start fresh.
            # Stale sessions are a suspected cause of sendmessage
            # returning success while downlink silently drops.
            for path in ("/ilink/bot/msg/notifystop",
                         "/ilink/bot/msg/notifystart"):
                try:
                    resp = self.post(path, {"base_info": self.base_info()},
                                     timeout=15)
                    log(f"{path.rsplit('/',1)[-1]} ret={resp.get('ret')} "
                        f"errcode={resp.get('errcode')}")
                except Exception as e:
                    log(f"{path.rsplit('/',1)[-1]} failed: {type(e).__name__}")
            out_thread = threading.Thread(target=self.outbox_loop, daemon=True)
            out_thread.start()
            self.poll_loop()  # returns on session expiry -> re-login
            try:
                self.post("/ilink/bot/msg/notifystop",
                          {"base_info": self.base_info()}, timeout=15)
            except Exception:
                pass
        self.phase = "stopped"
        self.write_status()
        log("gateway stopped")
        return 0


if __name__ == "__main__":
    _gw = Gateway()

    def _shutdown(*_):
        # systemd TimeoutStopSec (20s) is shorter than the getupdates
        # long-poll (50s), so the normal loop would be SIGKILLed
        # before sending notifystop, leaving a stale server session.
        # Send it from a thread and exit promptly.
        if _stop.is_set():
            return
        _stop.set()

        def _notify_and_exit():
            try:
                if _gw.creds:
                    resp = _gw.post("/ilink/bot/msg/notifystop",
                                    {"base_info": _gw.base_info()},
                                    timeout=10)
                    log(f"notifystop on shutdown ret={resp.get('ret')} "
                        f"errcode={resp.get('errcode')}")
            except Exception as e:
                log(f"notifystop on shutdown failed: {type(e).__name__}")
            log("gateway stopped")
            os._exit(0)

        threading.Thread(target=_notify_and_exit, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    sys.exit(_gw.run())
