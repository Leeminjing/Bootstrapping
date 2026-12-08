"""Send requests to the scoped model gateway with the pinned model."""

import json
import os
import ssl
import time
from collections.abc import Mapping, Sequence
from threading import Lock
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_observations: list[dict] = []
_observations_lock = Lock()


def _take_observations() -> list[dict]:
    with _observations_lock:
        records = _observations.copy()
        _observations.clear()
    return records


def chat(messages: Sequence[Mapping[str, Any]], *, timeout: float, **parameters) -> dict[str, Any]:
    gateway = os.environ["MODEL_GATEWAY_URL"]
    model = os.environ["MODEL_GATEWAY_MODEL"]
    if urlsplit(gateway).scheme != "https":
        raise ValueError("MODEL_GATEWAY_URL must use HTTPS")
    credentials = os.environ["MODEL_GATEWAY_TOKEN"]
    environment = os.environ["MODEL_GATEWAY_ENVIRONMENT_ID"]
    ca_pem = os.environ.get("MODEL_GATEWAY_CA_PEM")
    payload = {**parameters, "model": model, "messages": list(messages)}
    request = Request(
        gateway.rstrip("/") + "/v1/chat/completions",
        data=json.dumps(payload, allow_nan=False).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {credentials}",
            "Content-Type": "application/json",
            "X-Touchstone-Environment": environment,
        },
        method="POST",
    )
    context = ssl.create_default_context(cadata=ca_pem)
    opener = build_opener(HTTPSHandler(context=context), _NoRedirect())
    started = time.monotonic_ns()
    status = None
    succeeded = False
    try:
        with opener.open(request, timeout=timeout) as response:
            status = response.status
            data = json.load(response)
        if not isinstance(data, dict):
            raise ValueError("gateway returned an invalid completion")
        succeeded = True
        return data
    except HTTPError as error:
        status = error.code
        raise
    finally:
        duration_ms = (time.monotonic_ns() - started) // 1_000_000
        observation = {
            "name": "Model call",
            "kind": "model",
            "output": {
                "model": model,
                "duration_ms": duration_ms,
                "status": "succeeded" if succeeded else "failed",
                "http_status": status,
            },
        }
        with _observations_lock:
            _observations.append(observation)
