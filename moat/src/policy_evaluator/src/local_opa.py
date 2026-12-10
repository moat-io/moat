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
    with tempfile.TemporaryFile() as stderr:
        try:
            process = subprocess.Popen(
                [
                    "opa",
                    "run",
                    "--server",
                    "--log-level",
                    "error",
                    "--addr",
                    f"127.0.0.1:{port}",
                    "--bundle",
                    bundle_path,
                ],
                stdout=subprocess.DEVNULL,
                stderr=stderr,
            )
        except FileNotFoundError as e:
            raise RuntimeError(
                "Could not start private OPA: 'opa' binary not found on PATH"
            ) from e

        def _read_stderr() -> str:
            stderr.seek(0)
            return stderr.read().decode(errors="replace")[-2000:]

        try:
            deadline: float = time.monotonic() + start_timeout_s
            while True:
                if process.poll() is not None:
                    raise RuntimeError(f"OPA exited while starting: {_read_stderr()}")
                with contextlib.suppress(requests.RequestException):
                    # ?bundles: healthy only once the bundle is loaded
                    if (
                        requests.get(f"http://127.0.0.1:{port}/health?bundles", timeout=1).ok
                        and process.poll() is None
                    ):
                        break
                if time.monotonic() > deadline:
                    raise RuntimeError(
                        f"OPA did not start within {start_timeout_s}s: {_read_stderr()}"
                    )
                time.sleep(0.1)
            yield port
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
