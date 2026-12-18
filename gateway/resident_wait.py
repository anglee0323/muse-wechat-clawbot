#!/usr/bin/env python3
"""Resident responder wait loop with heartbeat + atomic claim.

Usage: python3 resident_wait.py [gateway_dir] [timeout_secs]
Blocks until inbox lines exceed cursor, claims them atomically under flock,
prints STATUS / CLAIMED_TO / MSG lines, exits 0. Prints TIMEOUT on timeout.
Writes state/resident_heartbeat.txt (epoch) every ~10s while waiting and on
claim, and state/resident_claim.txt (epoch of last claim) so the watchdog
hook can tell a dead resident from one busy on a long task.
"""
import fcntl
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
LOCK = os.path.join(BASE, "resident_claim.lock")


def atomic_write(path, text):
    tmp = f"{path}.tmp{os.getpid()}"
    with open(tmp, "w") as f:
        f.write(text)
    os.replace(tmp, path)


def beat():
    try:
        atomic_write(HEARTBEAT, str(int(time.time())))
    except Exception:
        pass


def read_cursor():
    try:
        return int(open(CURSOR).read().strip() or 0)
    except Exception:
        return 0


def read_lines():
    try:
        return open(INBOX).read().splitlines()
    except Exception:
        return []


def try_claim():
    """Claim pending lines under flock. Returns (cursor, lines) or None."""
    with open(LOCK, "a+") as lock:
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
    while time.time() < deadline:
        claimed = try_claim()
        if claimed:
            cursor, lines = claimed
            beat()
            try:
                status = open(os.path.join(BASE, "status.json")).read()
            except Exception:
                status = "{}"
            print("STATUS", status)
            print("CLAIMED_TO", len(lines))
            for line in lines[cursor:]:
                print("MSG", line)
            return 0
        if time.time() - last_beat >= 10:
            beat()
            last_beat = time.time()
        time.sleep(0.05)
    beat()
    print("TIMEOUT")
    return 0


if __name__ == "__main__":
    sys.exit(main())
