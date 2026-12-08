import contextlib
import socket
import subprocess
import tempfile
import time
from typing import Iterator

import requests


@contextlib.contextmanager
def run_opa(bundle_path: str, start_timeout_s: float = 60) -> Iterator[int]:
    """An OPA server serving bundle_path (a bundle directory or .tar.gz) on a free local port; yields the port."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
    # a file, not a pipe: OPA logs every request, and an unread pipe fills up and blocks it
    stderr = tempfile.TemporaryFile()
    process = subprocess.Popen(
        ["opa", "run", "--server", "--log-level", "error", "--addr", f"127.0.0.1:{port}", "--bundle", bundle_path],
        stdout=subprocess.DEVNULL,
        stderr=stderr,
    )
    try:
        deadline: float = time.monotonic() + start_timeout_s
        while True:
            if process.poll() is not None:
                stderr.seek(0)
                raise RuntimeError(f"OPA exited while starting: {stderr.read().decode()[-2000:]}")
            with contextlib.suppress(requests.RequestException):
                # ?bundles: healthy only once the bundle is loaded
                if requests.get(f"http://127.0.0.1:{port}/health?bundles", timeout=1).ok:
                    break
            if time.monotonic() > deadline:
                raise RuntimeError(f"OPA did not start within {start_timeout_s}s")
            time.sleep(0.1)
        yield port
    finally:
        process.terminate()
        process.wait()
        stderr.close()
