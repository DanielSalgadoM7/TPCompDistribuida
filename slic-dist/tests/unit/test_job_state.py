from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from job_state import RequestConflict, RequestRegistry


class FakeResponse:
    def __init__(self, labels=b"result", ok=True):
        self.labels = labels
        self.ok = ok


def test_duplicate_request_reuses_cached_result():
    registry = RequestRegistry(max_entries=4, ttl_seconds=30, max_response_bytes=100)
    calls = 0

    def operation():
        nonlocal calls
        calls += 1
        return FakeResponse()

    first, duplicate_first = registry.execute("request-1", "hash-a", operation)
    second, duplicate_second = registry.execute("request-1", "hash-a", operation)
    assert first is second
    assert not duplicate_first and duplicate_second
    assert calls == 1


def test_concurrent_duplicate_waits_for_original_operation():
    registry = RequestRegistry(max_entries=4, ttl_seconds=30, max_response_bytes=100)
    entered = threading.Event()
    release = threading.Event()
    calls = 0

    def operation():
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(3)
        return FakeResponse(b"same")

    with ThreadPoolExecutor(max_workers=2) as executor:
        owner = executor.submit(registry.execute, "same-id", "same-hash", operation)
        assert entered.wait(1)
        duplicate = executor.submit(
            registry.execute, "same-id", "same-hash",
            lambda: pytest.fail("duplicate operation must not run"), 3)
        time.sleep(0.02)
        release.set()
        first, is_duplicate = owner.result(timeout=2)
        second, was_duplicate = duplicate.result(timeout=2)
    assert first is second
    assert not is_duplicate and was_duplicate
    assert calls == 1


def test_reusing_id_with_different_payload_is_rejected():
    registry = RequestRegistry()
    registry.execute("same-id", "first", lambda: FakeResponse())
    with pytest.raises(RequestConflict):
        registry.execute("same-id", "different", lambda: FakeResponse())


def test_response_cache_is_bounded_and_expiring():
    registry = RequestRegistry(max_entries=2, ttl_seconds=0.01, max_response_bytes=4)
    registry.execute("one", "1", lambda: FakeResponse(b"1234"))
    assert registry.cached_bytes == 4
    time.sleep(0.02)
    registry.execute("one", "1", lambda: FakeResponse(b"1"))
    assert registry.cached_bytes == 1
    registry.execute("two", "2", lambda: FakeResponse(b"2"))
    registry.execute("three", "3", lambda: FakeResponse(b"3"))
    assert registry.cached_bytes <= 4
