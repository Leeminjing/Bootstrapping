"""Supervise one IPython process for the lifetime of a build sandbox."""

import json
import os
import select
import signal
import subprocess
import sys
import time
from pathlib import Path

from .limits import MAX_PAYLOAD

_MAX_REPLY = MAX_PAYLOAD + 1
_MAX_CODE = 256 * 1024
_CELL_ENV = (
    "HOME",
    "LANG",
    "LC_ALL",
    "PATH",
    "MODEL_GATEWAY_URL",
    "MODEL_GATEWAY_TOKEN",
    "MODEL_GATEWAY_ENVIRONMENT_ID",
    "MODEL_GATEWAY_MODEL",
    "MODEL_GATEWAY_CA_PEM",
)


class Kernel:
    def __init__(self, workspace: Path):
        read_fd, write_fd = os.pipe()
        try:
            self._process = subprocess.Popen(
                [sys.executable, "-I", "-m", "touchstone_runner.cell_worker", str(write_fd)],
                cwd=workspace,
                env={key: os.environ[key] for key in _CELL_ENV if key in os.environ},
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                pass_fds=(write_fd,),
                start_new_session=True,
            )
        except BaseException:
            os.close(read_fd)
            raise
        finally:
            os.close(write_fd)
        self._output = read_fd
        self._input = self._process.stdin.fileno()
        os.set_blocking(self._input, False)
        self._closed = False
        self._results = {}

    def execute(self, number: int, code: str, timeout_ms: int) -> dict:
        if type(number) is not int or number < 1:
            raise ValueError("cell_no must start at one")
        if not isinstance(code, str) or len(code.encode("utf-8")) > _MAX_CODE:
            raise ValueError("invalid Cell source or Cell source too large")
        if type(timeout_ms) is not int or timeout_ms < 1:
            raise ValueError("timeout_ms must be positive")
        identity = (code, timeout_ms)
        cached = self._results.get(number)
        if cached is not None:
            original, result = cached
            if original != identity:
                raise ValueError("Cell number already has a different request")
            return result
        if number != len(self._results) + 1:
            raise ValueError("Cell numbers must be submitted in order")
        if self._closed:
            return {"error": "IPython process is unavailable", "recoverable": False, "exit_code": 1}

        deadline = time.monotonic() + timeout_ms / 1000
        try:
            self._write(json.dumps(code).encode("utf-8") + b"\n", deadline)
            result = self._read(deadline)
            if result.get("error") and not result.get("recoverable"):
                self.close()
        except (OSError, ValueError) as failure:
            error = "Cell deadline exceeded" if isinstance(failure, TimeoutError) else "IPython process failed"
            self.close()
            result = {"error": error, "recoverable": False, "exit_code": 1}
        self._results[number] = (identity, result)
        return result

    @staticmethod
    def _remaining(deadline: float) -> float:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        return remaining

    def _write(self, data: bytes, deadline: float) -> None:
        pending = memoryview(data)
        while pending:
            _, writable, _ = select.select([], [self._input], [], self._remaining(deadline))
            if not writable:
                raise TimeoutError
            pending = pending[os.write(self._input, pending):]

    def _read(self, deadline: float) -> dict:
        reply = bytearray()
        while len(reply) <= _MAX_REPLY:
            readable, _, _ = select.select([self._output], [], [], self._remaining(deadline))
            if not readable:
                raise TimeoutError
            chunk = os.read(self._output, 65536)
            if not chunk:
                raise OSError("IPython process closed its result stream")
            reply.extend(chunk)
            if reply.endswith(b"\n"):
                if len(reply) > _MAX_REPLY:
                    break
                value = json.loads(reply)
                if not isinstance(value, dict):
                    raise ValueError("invalid Cell result")
                return value
        raise ValueError("Cell result exceeded the result size limit")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            os.killpg(self._process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self._process.stdin.close()
        os.close(self._output)
        self._process.wait()
