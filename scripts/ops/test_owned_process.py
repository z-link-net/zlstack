#!/usr/bin/env python3
import os
import signal
import subprocess
import sys
import unittest

import owned_process


class OwnedProcessTest(unittest.TestCase):
    def test_bad_identity_does_not_signal_child(self):
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        try:
            start = owned_process.process_starttime(child.pid)
            with self.assertRaises(owned_process.IdentityError):
                owned_process.signal_owned_process(child.pid, start + 1, signal.SIGKILL)
            self.assertIsNone(child.poll())
            owned_process.signal_owned_process(child.pid, start, signal.SIGTERM)
            self.assertEqual(-signal.SIGTERM, child.wait(timeout=5))
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()

    def test_rejected_identity_closes_pidfd(self):
        start = owned_process.process_starttime(os.getpid())
        before = len(os.listdir("/proc/self/fd"))
        for _ in range(32):
            with self.assertRaises(owned_process.IdentityError):
                owned_process.open_owned_process(os.getpid(), start + 1)
        self.assertEqual(before, len(os.listdir("/proc/self/fd")))

    def test_invalid_identity_rejected(self):
        for pid in (0, -1, True, "1"):
            with self.assertRaises(owned_process.IdentityError):
                owned_process.open_owned_process(pid, 1)
        for start in (0, -1, True, "1"):
            with self.assertRaises(owned_process.IdentityError):
                owned_process.open_owned_process(os.getpid(), start)


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/ops/test_owned_process.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
