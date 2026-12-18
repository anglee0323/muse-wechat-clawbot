import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
GATEWAY_PY = REPO_ROOT / "gateway" / "gateway.py"
RESIDENT_PY = REPO_ROOT / "gateway" / "resident_wait.py"


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


gw_mod = load_module("muse_wechat_gateway", GATEWAY_PY)


class GatewayOptimizationTests(unittest.TestCase):
    def test_append_bounded_unique_fifo(self):
        seq = [f"id-{i}" for i in range(1995)]
        # Add ids that sort lexicographically earlier (e.g. '000-new') to verify FIFO not lexicographic!
        new_items = ["000-a", "id-10", "000-b", "000-c", "000-d", "000-e", "000-f", "000-g"]
        out = gw_mod.append_bounded_unique(seq, new_items, cap=2000)
        self.assertEqual(len(out), 2000)
        self.assertEqual(out[-7:], ["000-a", "000-b", "000-c", "000-d", "000-e", "000-f", "000-g"])
        self.assertNotIn("id-0", out)
        self.assertNotIn("id-1", out)
        # Duplicate 'id-10' should not appear twice
        self.assertEqual(out.count("id-10"), 1)

    def test_normalize_proxy_url_without_port_and_with_auth(self):
        full, redacted = gw_mod.normalize_proxy_url("http://user:s3cr3t@proxy.internal")
        self.assertEqual(full, "http://user:s3cr3t@proxy.internal")
        self.assertEqual(redacted, "http://proxy.internal")
        self.assertNotIn("None", full)

        full2, redacted2 = gw_mod.normalize_proxy_url("https://proxy.example.com:8443")
        self.assertEqual(full2, "https://proxy.example.com:8443")
        self.assertEqual(redacted2, "https://proxy.example.com:8443")

        empty, empty_r = gw_mod.normalize_proxy_url("")
        self.assertEqual((empty, empty_r), ("", ""))

    def test_render_qr_svg(self):
        try:
            import qrcode  # noqa: F401
        except ImportError:
            self.skipTest("qrcode not installed in active python env")
        svg, qr = gw_mod.render_qr_svg("https://ilinkai.weixin.qq.com/qr/test-123")
        self.assertIn("<svg ", svg)
        self.assertIn('shape-rendering="crispEdges"', svg)
        self.assertIn("<path ", svg)
        self.assertGreater(len(qr.get_matrix()), 10)

    def test_concurrent_atomic_write_and_quote_cache(self):
        with tempfile.TemporaryDirectory(prefix="gw-test-") as tmp:
            orig_state_dir = gw_mod.STATE_DIR
            orig_media_dir = gw_mod.MEDIA_DIR
            orig_cred = gw_mod.CRED_PATH
            orig_state = gw_mod.STATE_PATH
            orig_quote = gw_mod.QUOTE_CACHE_PATH
            orig_status = gw_mod.STATUS_PATH
            orig_cmd = gw_mod.COMMAND_PATH
            try:
                gw_mod.STATE_DIR = tmp
                gw_mod.MEDIA_DIR = os.path.join(tmp, "media")
                gw_mod.CRED_PATH = os.path.join(tmp, "credentials.json")
                gw_mod.STATE_PATH = os.path.join(tmp, "state.json")
                gw_mod.QUOTE_CACHE_PATH = os.path.join(tmp, "quote_cache.json")
                gw_mod.STATUS_PATH = os.path.join(tmp, "status.json")
                gw_mod.COMMAND_PATH = os.path.join(tmp, "command.json")

                gw = gw_mod.Gateway()
                errors = []

                now_ts = int(time.time())
                gw._quote_upsert({"expired-1": {"text": "old", "from": "user", "at": 1000000000}})

                def worker(tid: int):
                    try:
                        for j in range(15):
                            mid = f"m-{tid}-{j}"
                            gw._quote_upsert({mid: {"text": f"hi {mid}", "from": "user", "at": now_ts}})
                            gw.write_status()
                    except Exception as exc:
                        errors.append(exc)

                threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()

                self.assertEqual(errors, [])
                with open(gw_mod.QUOTE_CACHE_PATH, encoding="utf-8") as f:
                    qcache = json.load(f)
                self.assertNotIn("expired-1", qcache["by_id"])
                self.assertEqual(len(qcache["by_id"]), 60)

                # Command handling
                with open(gw_mod.COMMAND_PATH, "w", encoding="utf-8") as f:
                    json.dump({"action": "refresh_qr"}, f)
                self.assertEqual(gw._pop_command(), "refresh_qr")
                self.assertFalse(os.path.exists(gw_mod.COMMAND_PATH))
            finally:
                gw_mod.STATE_DIR = orig_state_dir
                gw_mod.MEDIA_DIR = orig_media_dir
                gw_mod.CRED_PATH = orig_cred
                gw_mod.STATE_PATH = orig_state
                gw_mod.QUOTE_CACHE_PATH = orig_quote
                gw_mod.STATUS_PATH = orig_status
                gw_mod.COMMAND_PATH = orig_cmd

    def test_resident_wait_claim_and_stat_fastpath(self):
        with tempfile.TemporaryDirectory(prefix="rw-test-") as tmp:
            state_dir = Path(tmp) / "state"
            state_dir.mkdir(parents=True)
            inbox = state_dir / "inbox.jsonl"
            inbox.write_text('{"id":"1","text":"hello"}\n{"id":"2","text":"world"}\n', encoding="utf-8")
            (state_dir / "status.json").write_text('{"phase":"running"}', encoding="utf-8")

            proc = subprocess.run(
                [sys.executable, str(RESIDENT_PY), tmp, "5"],
                check=True,
                capture_output=True,
                text=True,
                encoding="utf-8",
            )
            self.assertIn("CLAIMED_TO 2", proc.stdout)
            self.assertEqual(proc.stdout.count("MSG "), 2)
            self.assertEqual((state_dir / "worker_cursor.txt").read_text(encoding="utf-8").strip(), "2")
            self.assertTrue((state_dir / "resident_heartbeat.txt").is_file())


if __name__ == "__main__":
    unittest.main()
