"""Read the OCI input envelope and emit a machine-readable result to stdout."""

import json
import math
import sys
from collections.abc import Mapping, Sequence
from typing import Any

from .models import _take_observations


def read_input() -> dict[str, Any]:
    value = json.load(sys.stdin)
    if not isinstance(value, dict):
        raise ValueError("expected an OCI input object")
    return value


def agent_result(output: Any, observations: Sequence[Mapping[str, Any]] = ()) -> None:
    records = [*observations, *_take_observations()]
    print(json.dumps({"output": output, "observations": records}, allow_nan=False))


def verification_result(scores: Mapping[str, float]) -> None:
    for name, value in scores.items():
        if not isinstance(name, str) or not name:
            raise ValueError("score names must be nonempty strings")
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError(f"score {name!r} must be a finite number")
    print(json.dumps({"scores": dict(scores)}, allow_nan=False))
