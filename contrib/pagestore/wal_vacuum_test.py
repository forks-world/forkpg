"""Exercise the real daemon's vacuum request queue and client lifecycle."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

daemon, vacuum, inspect = (Path(arg).resolve() for arg in sys.argv[1:])
with tempfile.TemporaryDirectory(prefix="ps-vacuum-") as directory:
    root = Path(directory)
    pause = root / "maintenance.pause"
    pause.touch()
    shm = f"/psvacuum_{os.getpid()}"
    command = [str(vacuum), "--shm", shm]
    with (root / "daemon.log").open("w") as log:
        process = subprocess.Popen(
            [str(daemon), "--shm", shm, "--store", str(root / "store"),
             "--test-maintenance-pause-file", str(pause)], stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 120
            while subprocess.run([str(inspect), "--shm", shm, "health"],
                                 capture_output=True).returncode:
                assert process.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.02)

            def call(*args):
                return subprocess.run(command + list(args), capture_output=True,
                                      text=True, timeout=30)

            before = call("--status")
            assert before.returncode == 0, before.stderr
            assert json.loads(before.stdout)["requested"] == 0
            timeout = call("--wait-seconds", "1")
            assert timeout.returncode == 1 and "remains queued" in timeout.stderr
            assert json.loads(timeout.stdout)["completed"] == 0
            pause.unlink()
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(lambda _: call(), range(8)))
            for result in results:
                assert result.returncode == 0, result.stderr
                row = json.loads(result.stdout)
                assert row["completed"] >= row["ticket"] > 0
                assert row["prefix_reclaims"] == row["frontier_advance_bytes"] == 0
            row = json.loads(call("--status").stdout)
            assert row["completed"] == row["requested"] == 9
            assert row["passes"] >= row["manual_passes"] >= 1
            passes = row["passes"]
            deadline = time.monotonic() + 5
            while json.loads(call("--status").stdout)["passes"] <= passes:
                assert time.monotonic() < deadline
                time.sleep(0.02)

            pause.touch()
            time.sleep(0.1)
            queued = subprocess.Popen(command, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.monotonic() + 5
                while json.loads(call("--status").stdout)["requested"] != 10:
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
                process.kill()
                process.wait(timeout=10)
                out, err = queued.communicate(timeout=5)
                assert queued.returncode == 1 and "exited or restarted" in err, (out, err)
            finally:
                if queued.poll() is None:
                    queued.kill()
                    queued.wait()
            assert call("--status").returncode == 1
            for args in [("--wait-seconds", "0"), ("--wait-seconds", "-1"),
                         ("--wait-seconds", "3601"), ("--unknown",)]:
                assert call(*args).returncode == 2
            print("WAL vacuum queue, concurrent callers, automatic passes, timeout and daemon exit passed")
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=120)
            # Avoid registering the daemon's large mapping with resource_tracker.
            import _posixshmem
            _posixshmem.shm_unlink(shm)
