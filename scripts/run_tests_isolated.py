#!/usr/bin/env python3
"""Run unittest with an explicit disposable state directory, including as root."""
import os
import subprocess
import sys
import tempfile
from pathlib import Path


def main():
    with tempfile.TemporaryDirectory(prefix="simple-hyper-test-state-") as folder:
        env = dict(os.environ, SIMPLE_HYPER_STATE_DIR=folder)
        args = sys.argv[1:] or ["discover", "-s", "tests", "-q"]
        print("Isolated test state:", folder, flush=True)
        return subprocess.run([sys.executable, "-m", "unittest", *args],
                              cwd=Path(__file__).resolve().parents[1], env=env).returncode


if __name__ == "__main__":
    raise SystemExit(main())
