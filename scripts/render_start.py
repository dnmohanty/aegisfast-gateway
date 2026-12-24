import os
import signal
import subprocess
import sys
import time
import urllib.request
from types import FrameType


def _wait_health(url: str, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.2)


def main() -> None:
    children: list[subprocess.Popen[bytes]] = []
    if os.getenv("START_EMBEDDED_MOCKS", "false").lower() == "true":
        for port in ("9001", "9002"):
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "mock_upstream.server:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    port,
                    "--log-level",
                    "warning",
                ]
            )
            children.append(proc)
        _wait_health("http://127.0.0.1:9001/healthz")
        _wait_health("http://127.0.0.1:9002/healthz")

    port = os.getenv("PORT", "8000")
    gateway = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "0.0.0.0",
            "--port",
            port,
        ]
    )
    children.append(gateway)

    def _shutdown(signum: int, _frame: FrameType | None) -> None:
        del signum, _frame
        for proc in children:
            if proc.poll() is None:
                proc.terminate()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    exit_code = gateway.wait()
    for proc in children:
        if proc.poll() is None:
            proc.terminate()
    for proc in children:
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
