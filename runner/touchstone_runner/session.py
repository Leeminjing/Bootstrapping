"""Dispatch the optimizer-specific portion of the Runner protocol."""

import json

from .kernel import Kernel
from .limits import MAX_PAYLOAD
from .workspace import Workspace


class OptimizerSession:
    def __init__(self, workspace: Workspace):
        self.workspace = workspace
        self.kernel = None

    def close(self) -> None:
        if self.kernel is not None:
            self.kernel.close()
        self.workspace.close()

    def operate(self, raw: bytes) -> bytes:
        try:
            request = json.loads(raw)
            if not isinstance(request, dict):
                raise ValueError("expected an operation object")
            encoded = json.dumps(self._operate(request), allow_nan=False).encode("utf-8")
            if len(encoded) > MAX_PAYLOAD:
                raise ValueError("operation result exceeded the transfer limit")
            return encoded
        except (ValueError, TypeError, OSError) as error:
            result = {"error": str(error), "recoverable": False, "exit_code": 1}
            return json.dumps(result).encode("utf-8")

    def _operate(self, request: dict) -> dict:
        kind = request.get("kind")
        if kind == "snapshot":
            return {"files": self.workspace.snapshot(), "exit_code": 0}
        if kind == "files":
            files = request.get("files") or {}
            paths = request.get("read_files") or []
            if not isinstance(files, dict) or not isinstance(paths, list):
                raise ValueError("files requires a path map and a list of paths")
            self.workspace.write(files)
            return {"files": self.workspace.read(paths), "exit_code": 0}
        if kind == "cell":
            if self.kernel is None:
                self.kernel = Kernel(self.workspace.root)
            return self.kernel.execute(
                request.get("cell_no"), request.get("code"), request.get("timeout_ms")
            )
        raise ValueError("unsupported optimizer operation")
