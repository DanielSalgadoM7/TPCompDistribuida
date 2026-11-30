"""Bounded in-memory idempotency registry for client image submissions."""
from __future__ import annotations

import hashlib
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future, TimeoutError
from dataclasses import dataclass
from typing import Callable, TypeVar


T = TypeVar("T")


class RequestConflict(ValueError):
    """A request ID was reused for a different payload."""


class RequestCapacityError(RuntimeError):
    """All request-registry slots are occupied by active jobs."""


def image_fingerprint(request) -> str:
    digest = hashlib.sha256()
    for value in (request.width, request.height, request.k, request.max_iter):
        digest.update(int(value).to_bytes(8, "big", signed=True))
    digest.update(float(request.compactness).hex().encode("ascii"))
    digest.update(request.rgb)
    return digest.hexdigest()


@dataclass
class _Entry:
    fingerprint: str
    future: Future
    created_at: float
    completed_at: float | None = None
    response_bytes: int = 0


class RequestRegistry:
    """Deduplicate concurrent/repeated requests without claiming durability."""

    def __init__(self, max_entries: int = 32, ttl_seconds: float = 600.0,
                 max_response_bytes: int = 64 * 1024 * 1024):
        self.max_entries = max_entries
        self.ttl_seconds = ttl_seconds
        self.max_response_bytes = max_response_bytes
        self._entries: OrderedDict[str, _Entry] = OrderedDict()
        self._cached_bytes = 0
        self._lock = threading.Lock()

    def _prune_locked(self, now: float) -> None:
        for request_id, entry in list(self._entries.items()):
            if (entry.completed_at is not None and
                    now - entry.completed_at > self.ttl_seconds):
                self._cached_bytes -= entry.response_bytes
                del self._entries[request_id]

    def execute(self, request_id: str, fingerprint: str, operation: Callable[[], T],
                timeout: float | None = None) -> tuple[T, bool]:
        if not request_id:
            raise ValueError("request_id não pode ser vazio")
        now = time.monotonic()
        with self._lock:
            self._prune_locked(now)
            entry = self._entries.get(request_id)
            owner = entry is None
            if entry is not None:
                if entry.fingerprint != fingerprint:
                    raise RequestConflict("request_id reutilizado com conteúdo diferente")
                self._entries.move_to_end(request_id)
            else:
                while len(self._entries) >= self.max_entries:
                    evictable = next((key for key, item in self._entries.items()
                                      if item.completed_at is not None), None)
                    if evictable is None:
                        raise RequestCapacityError("limite de jobs simultâneos atingido")
                    removed = self._entries.pop(evictable)
                    self._cached_bytes -= removed.response_bytes
                entry = _Entry(fingerprint=fingerprint, future=Future(), created_at=now)
                self._entries[request_id] = entry

        if owner:
            try:
                response = operation()
            except BaseException as error:
                entry.future.set_exception(error)
                with self._lock:
                    if self._entries.get(request_id) is entry:
                        del self._entries[request_id]
                raise
            size = len(getattr(response, "labels", b""))
            cacheable = bool(getattr(response, "ok", True)) and size <= self.max_response_bytes
            entry.future.set_result(response)
            with self._lock:
                if not cacheable:
                    self._entries.pop(request_id, None)
                else:
                    entry.completed_at = time.monotonic()
                    entry.response_bytes = size
                    self._cached_bytes += size
                    while (self._cached_bytes > self.max_response_bytes and
                           len(self._entries) > 1):
                        evictable = next((key for key, item in self._entries.items()
                                          if item.completed_at is not None and key != request_id), None)
                        if evictable is None:
                            break
                        removed = self._entries.pop(evictable)
                        self._cached_bytes -= removed.response_bytes
            return response, False

        try:
            return entry.future.result(timeout=timeout), True
        except TimeoutError as error:
            raise TimeoutError("requisição idêntica ainda está em processamento") from error

    @property
    def active_count(self) -> int:
        with self._lock:
            return sum(entry.completed_at is None for entry in self._entries.values())

    @property
    def cached_bytes(self) -> int:
        with self._lock:
            return self._cached_bytes
