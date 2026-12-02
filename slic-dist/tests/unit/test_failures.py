from __future__ import annotations

import grpc
import pytest

from failures import classify_rpc_error, retry_delay


class RpcFailure(grpc.RpcError):
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code

    def details(self):
        return self._code.name


@pytest.mark.parametrize("code", [grpc.StatusCode.UNAVAILABLE,
                                   grpc.StatusCode.DEADLINE_EXCEEDED,
                                   grpc.StatusCode.RESOURCE_EXHAUSTED])
def test_transient_transport_errors_are_retryable(code):
    assert classify_rpc_error(RpcFailure(code), "run_iteration") == "retry"


@pytest.mark.parametrize("code", [grpc.StatusCode.INVALID_ARGUMENT,
                                   grpc.StatusCode.FAILED_PRECONDITION,
                                   grpc.StatusCode.INTERNAL,
                                   grpc.StatusCode.UNIMPLEMENTED,
                                   grpc.StatusCode.DATA_LOSS,
                                   grpc.StatusCode.CANCELLED])
def test_application_errors_are_not_retried(code):
    assert classify_rpc_error(RpcFailure(code), "run_iteration") == "fatal"


def test_not_found_only_means_recoverable_worker_state_loss_for_stateful_operations():
    error = RpcFailure(grpc.StatusCode.NOT_FOUND)
    assert classify_rpc_error(error, "run_iteration") == "state_lost"
    assert classify_rpc_error(error, "load_strip") == "fatal"


def test_backoff_is_exponential_capped_and_has_bounded_jitter():
    assert retry_delay(1, 0.1, 0.4, 0.05, random_value=0.0) == pytest.approx(0.1)
    assert retry_delay(2, 0.1, 0.4, 0.05, random_value=1.0) == pytest.approx(0.25)
    assert retry_delay(10, 0.1, 0.4, 0.05, random_value=0.5) == pytest.approx(0.425)
    with pytest.raises(ValueError):
        retry_delay(0, 0.1, 0.4, 0.05)
