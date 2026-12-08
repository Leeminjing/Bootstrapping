"""Run one persistent optimizer and return its results over authenticated gRPC."""

import ctypes
import logging
import os
import time
from pathlib import Path

import grpc

from .limits import MAX_MESSAGE
from .session import OptimizerSession
from .workspace import Workspace

_RETRYABLE = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.ABORTED,
}


def _retry_rpc(call, request, timeout: float):
    delay = 0.2
    while True:
        try:
            return call(request, timeout=timeout)
        except grpc.RpcError as error:
            if error.code() not in _RETRYABLE:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 5.0)


def main() -> None:
    from .proto import runner_pb2, runner_pb2_grpc

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # This process owns the callback credential. The Linux dumpable flag
    # prevents the Cell process from reading its environment through /proc.
    pr_set_dumpable = 4
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(pr_set_dumpable, 0, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "could not protect Runner process")

    environment = os.environ["RUNNER_ENVIRONMENT_ID"]
    token = os.environ["RUNNER_TOKEN"]
    executor = os.environ["RUNNER_EXECUTOR"]
    address = os.environ["RUNNER_CALLBACK_ADDR"]
    pem = os.environ.get("RUNNER_TLS_CA_PEM")
    credentials = grpc.ssl_channel_credentials(pem.encode() if pem else None)
    options = [
        ("grpc.max_send_message_length", MAX_MESSAGE),
        ("grpc.max_receive_message_length", MAX_MESSAGE),
    ]
    session = OptimizerSession(Workspace(Path("/workspace")))
    try:
        with grpc.secure_channel(address, credentials, options=options) as channel:
            broker = runner_pb2_grpc.RunnerServiceStub(channel)
            claim = runner_pb2.ClaimRequest(environment_id=environment, token=token, executor=executor)
            while True:
                operation = _retry_rpc(broker.Claim, claim, 45.0)
                if not operation.id:
                    time.sleep(0.1)
                    continue
                result_json = session.operate(operation.request_json)
                result = runner_pb2.CompleteRequest(
                    environment_id=environment,
                    token=token,
                    executor=executor,
                    operation_id=operation.id,
                    result_json=result_json,
                )
                # Retry transmitting the same bytes if the acknowledgement is lost.
                _retry_rpc(broker.Complete, result, 20.0)
    except grpc.RpcError as error:
        logging.error("Runner callback failed (%s)", error.code().name)
        raise SystemExit(1) from None
    finally:
        session.close()
