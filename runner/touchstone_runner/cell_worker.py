"""Execute Cells in one IPython shell and return bounded output to its supervisor."""

import io
import json
import os
import sys
import tempfile
from contextlib import contextmanager, redirect_stderr, redirect_stdout

from IPython.core.interactiveshell import InteractiveShell
from traitlets.config import Config

from .limits import MAX_PAYLOAD

_DIAGNOSTIC_CHARS = 8 * 1024


@contextmanager
def _redirect_descriptor(descriptor: int, spool):
    saved = os.dup(descriptor)
    try:
        os.dup2(spool.fileno(), descriptor)
        raw = os.fdopen(os.dup(descriptor), "wb", buffering=0)
        with io.TextIOWrapper(raw, encoding="utf-8", errors="backslashreplace", write_through=True) as stream:
            yield stream
    finally:
        os.dup2(saved, descriptor)
        os.close(saved)


def _read_log(spool, limit: int) -> str:
    return os.pread(spool.fileno(), limit, 0).decode("utf-8", errors="backslashreplace")


def _run_cell(shell: InteractiveShell, code: str) -> dict:
    with tempfile.TemporaryFile(buffering=0) as stdout, tempfile.TemporaryFile(buffering=0) as stderr:
        with (
            _redirect_descriptor(1, stdout) as text_stdout,
            _redirect_descriptor(2, stderr) as text_stderr,
            redirect_stdout(text_stdout),
            redirect_stderr(text_stderr),
        ):
            execution = shell.run_cell(code, store_history=True)
            error = execution.error_before_exec or execution.error_in_exec
        stdout_size = os.fstat(stdout.fileno()).st_size
        stderr_size = os.fstat(stderr.fileno()).st_size
        if stdout_size + stderr_size > MAX_PAYLOAD:
            return _overflow_result({
                "stdout": _read_log(stdout, _DIAGNOSTIC_CHARS),
                "stderr": _read_log(stderr, _DIAGNOSTIC_CHARS),
            })
        result = {
            "stdout": _read_log(stdout, stdout_size),
            "stderr": _read_log(stderr, stderr_size),
            "exit_code": 0,
        }
    # IPython prints rich results once into stdout. Only add direct scalar
    # output here, since formatting user objects again may run their code.
    if type(execution.result) in (str, int, float, bool):
        result["output"] = str(execution.result)
    if error is not None:
        result.update(
            error=f"{type(error).__name__}: {error}",
            recoverable=True,
            exit_code=1,
        )
    return result


def _overflow_result(result: dict) -> dict:
    return {
        "stdout": result["stdout"][:_DIAGNOSTIC_CHARS],
        "stderr": result["stderr"][:_DIAGNOSTIC_CHARS],
        "error": "Cell transcript exceeds the Runner message limit. Logs contain only a diagnostic prefix.",
        "recoverable": False,
        "exit_code": 1,
    }


def main() -> None:
    config = Config()
    config.HistoryManager.hist_file = ":memory:"
    config.InteractiveShell.colors = "nocolor"
    shell = InteractiveShell(config=config)
    os.set_inheritable(int(sys.argv[1]), False)
    with os.fdopen(int(sys.argv[1]), "wb", buffering=0) as replies:
        for line in sys.stdin.buffer:
            result = _run_cell(shell, json.loads(line))
            encoded = (json.dumps(result) + "\n").encode("utf-8")
            if len(encoded) > MAX_PAYLOAD + 1:
                encoded = (json.dumps(_overflow_result(result)) + "\n").encode("utf-8")
            pending = memoryview(encoded)
            while pending:
                pending = pending[replies.write(pending):]


if __name__ == "__main__":
    main()
