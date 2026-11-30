from __future__ import annotations

import time

import slic_pb2
from worker_pool import WorkerPool


class FakeClock:
    def send(self):
        return 1

    def receive(self, _value):
        return 2


class FakeStub:
    def __init__(self, node_id, leader_id, term):
        self.node_id = node_id
        self.leader_id = leader_id
        self.term = term

    def Heartbeat(self, _request, timeout=None):
        return slic_pb2.Ack(
            ok=True, lamport=2, node_id=self.node_id, leader_id=self.leader_id,
            leader_term=self.term, ready=True)


def test_worker_pool_quarantines_failed_nodes_then_discovers_them_again():
    config = {
        "timeouts": {"heartbeat_rpc": 0.1},
        "retry": {"worker_cooldown": 0.01, "backoff_max": 0.02, "jitter": 0.0},
    }
    pool = WorkerPool(
        {1: FakeStub(1, 3, 8), 2: FakeStub(2, 3, 8), 3: FakeStub(3, 3, 8)},
        FakeClock(), lambda *_args, **_kwargs: None, 3, 8, config)

    assert pool.available() == [1, 2, 3]
    pool.mark_unavailable(1, "injetado no teste")
    assert pool.healthy_alternatives(1) == [2, 3]
    time.sleep(0.02)
    assert pool.available() == [1, 2, 3]


def test_worker_pool_rejects_stale_or_unready_heartbeat():
    config = {"timeouts": {"heartbeat_rpc": 0.1},
              "retry": {"worker_cooldown": 0.01, "backoff_max": 0.02,
                        "jitter": 0.0}}
    pool = WorkerPool(
        {1: FakeStub(1, 2, 7), 2: FakeStub(2, 2, 8)}, FakeClock(),
        lambda *_args, **_kwargs: None, 2, 8, config)
    assert pool.available() == [2]
