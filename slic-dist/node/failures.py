"""gRPC failure classification and bounded retry timing."""
from __future__ import annotations

import random

import grpc


TRANSIENT_RPC_CODES = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
}
STATE_LOSS_RPC_CODES = {grpc.StatusCode.NOT_FOUND}


def classify_rpc_error(error: grpc.RpcError, operation: str) -> str:
    """Return retry, state_lost, or fatal; application errors are never retried."""
    code = error.code()
    if code in TRANSIENT_RPC_CODES:
        return "retry"
    if code in STATE_LOSS_RPC_CODES and operation in {"run_iteration", "get_labels"}:
        return "state_lost"
    return "fatal"


def retry_delay(attempt: int, base: float, maximum: float, jitter: float,
                random_value: float | None = None) -> float:
    """Capped exponential backoff with bounded positive jitter."""
    if attempt < 1:
        raise ValueError("attempt deve ser >= 1")
    delay = min(maximum, base * (2 ** (attempt - 1)))
    sample = random.random() if random_value is None else random_value
    return delay + max(0.0, min(1.0, sample)) * jitter
