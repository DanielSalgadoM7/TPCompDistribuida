"""Dynamic worker discovery and temporary quarantine after transport failures."""
from __future__ import annotations

import time
from threading import Lock

import grpc
import slic_pb2

from failures import retry_delay


class WorkerPool:
    def __init__(self, stubs, clock, log, leader_id, leader_term, config):
        self.stubs = stubs
        self.clock = clock
        self.log = log
        self.leader_id = leader_id
        self.leader_term = leader_term
        self.config = config
        self._lock = Lock()
        self._failures = {}
        self._unavailable_until = {}

    def refresh(self):
        alive = []
        heartbeat_timeout = self.config["timeouts"]["heartbeat_rpc"]
        for node_id, stub in sorted(self.stubs.items()):
            try:
                ack = stub.Heartbeat(slic_pb2.Ping(
                    from_id=self.leader_id, lamport=self.clock.send(),
                    leader_id=self.leader_id, leader_term=self.leader_term),
                    timeout=heartbeat_timeout)
                self.clock.receive(ack.lamport)
                if (not ack.ready or ack.node_id != node_id or
                        ack.leader_id != self.leader_id or
                        ack.leader_term != self.leader_term):
                    continue
                alive.append(node_id)
            except grpc.RpcError:
                continue
        return alive

    def available(self):
        now = time.monotonic()
        alive = self.refresh()
        with self._lock:
            available = []
            for node_id in alive:
                if self._unavailable_until.get(node_id, 0.0) <= now:
                    self._unavailable_until.pop(node_id, None)
                    self._failures.pop(node_id, None)
                    available.append(node_id)
            return available

    def mark_unavailable(self, node_id, reason):
        retry = self.config["retry"]
        with self._lock:
            failures = self._failures.get(node_id, 0) + 1
            self._failures[node_id] = failures
            delay = retry_delay(failures, retry["worker_cooldown"],
                                max(retry["worker_cooldown"], retry["backoff_max"]),
                                retry["jitter"])
            self._unavailable_until[node_id] = time.monotonic() + delay
        self.log(f"worker {node_id} temporariamente indisponível por {delay:.2f}s: {reason}",
                 event_type="worker_quarantined", message_id=f"node-{node_id}")

    def healthy_alternatives(self, preferred):
        nodes = self.available()
        return ([preferred] if preferred in nodes else []) + [node_id for node_id in nodes
                                                              if node_id != preferred]
