#!/usr/bin/env python3
"""Resident responder wait loop with stat fast-path, heartbeat + atomic claim.

Usage: python3 resident_wait.py [gateway_dir] [timeout_secs]
Blocks until inbox changes & exceeds cursor, claims under flock, prints
STATUS / CLAIMED_TO / MSG lines and exits 0. Prints TIMEOUT on timeout.
"""
import fcntl
import json
import os
import sys
import time

GW = os.path.expanduser(
    sys.argv[1] if len(sys.argv) > 1 else os.environ.get("WECHAT_GATEWAY_DIR", ".")
)
TIMEOUT = int(sys.argv[2]) if len(sys.argv) > 2 else 1800
BASE = os.path.join(GW, "state")
HEARTBEAT = os.path.join(BASE, "resident_heartbeat.txt")
CLAIM = os.path.join(BASE, "resident_claim.txt")
CURSOR = os.path.join(BASE, "worker_cursor.txt")
INBOX = os.path.join(BASE, "inbox.jsonl")
STATUS = os.path.join(BASE, "status.json")
LOCK = os.path.join(BASE, "resident_claim.lock")


def atomic_write(path, text):
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def beat():
    try:
        atomic_write(HEARTBEAT, str(int(time.time())))
    except Exception:
        pass


def read_cursor():
    try:
        return int(open(CURSOR, encoding="utf-8").read().strip() or 0)
    except Exception:
        return 0


def read_lines():
    try:
        return open(INBOX, encoding="utf-8").read().splitlines()
    except Exception:
        return []


def inbox_sig():
    try:
        st = os.stat(INBOX)
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return (0, 0)


def read_status():
    try:
        with open(STATUS, encoding="utf-8") as f:
            raw = f.read()
        return raw, json.loads(raw)
    except Exception:
        return "{}", {}


def try_claim():
    """Claim pending lines under flock. Returns (cursor, lines) or None."""
    with open(LOCK, "a+", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        cursor = read_cursor()
        lines = read_lines()
        if len(lines) <= cursor:
            return None
        atomic_write(CURSOR, str(len(lines)))
        atomic_write(CLAIM, str(int(time.time())))
        return cursor, lines


def main():
    beat()
    deadline = time.time() + TIMEOUT
    last_beat = time.time()
    last_sig = None
    last_phase = None

    while time.time() < deadline:
        sig = inbox_sig()
        if sig != last_sig:
            last_sig = sig
            claimed = try_claim()
            if claimed:
                cursor, lines = claimed
                beat()
                raw_status, _ = read_status()
                print("STATUS", raw_status)
                print("CLAIMED_TO", len(lines))
                for line in lines[cursor:]:
                    print("MSG", line)
                return 0

        now = time.time()
        if now - last_beat >= 10:
            beat()
            last_beat = now
            _, st_obj = read_status()
            cur_phase = st_obj.get("phase")
            if last_phase is not None and cur_phase != last_phase and cur_phase in ("needs_rescan", "need_verifycode"):
                print("PHASE_ALERT", cur_phase)
                return 0
            last_phase = cur_phase

        time.sleep(0.05)

    beat()
    print("TIMEOUT")
    return 0


if __name__ == "__main__":
    sys.exit(main())
