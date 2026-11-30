from __future__ import annotations

import numpy as np
from skimage.color import rgb2lab

import coordinator
import slic_core
import slic_pb2
from lamport import LamportClock
from metrics import adjusted_rand_index


class FakeElection:
    id = 1
    current_term = 4
    current_leader = 1


class FakeWorker:
    def __init__(self, clock):
        self.clock = clock
        self.lab = None
        self.row_start = 0
        self.partition = 0
        self.labels = None
        self.iteration = -1

    def Heartbeat(self, request, timeout=None):
        return slic_pb2.Ack(
            ok=True, lamport=self.clock.send(), node_id=1, leader_id=1,
            leader_term=4, ready=True)

    def LoadStrip(self, request, timeout=None):
        self.lab = np.frombuffer(request.lab_data, dtype=np.float32).reshape(
            request.row_end - request.row_start, request.width, 3).copy()
        self.row_start = request.row_start
        self.partition = request.partition
        return slic_pb2.Ack(ok=True, lamport=self.clock.send(), node_id=1,
                            leader_id=1, leader_term=4, ready=True)

    def RunIteration(self, request, timeout=None):
        centers = np.asarray(request.values, dtype=np.float32).reshape(-1, 5)
        self.labels = slic_core.assign(self.lab, self.row_start, centers,
                                       request.step, request.compactness)
        sums, counts = slic_core.accumulate(
            self.lab, self.row_start, self.labels, len(centers))
        self.iteration = request.iteration
        return slic_pb2.PartialSums(
            lamport=self.clock.send(), iteration=request.iteration,
            sums=sums.ravel().tolist(), counts=counts.tolist(),
            job_id=request.job_id, partition=request.partition,
            leader_term=request.leader_term)

    def GetLabels(self, request, timeout=None):
        return slic_pb2.LabelStrip(
            lamport=self.clock.send(), row_start=self.row_start,
            row_end=self.row_start + self.labels.shape[0],
            width=self.labels.shape[1], labels=self.labels.tobytes(),
            job_id=request.job_id, partition=request.partition,
            iteration=request.iteration, leader_id=request.leader_id,
            leader_term=request.leader_term)


def test_process_aggregates_a_worker_partition_and_returns_valid_labels():
    rng = np.random.default_rng(7)
    image = rng.integers(0, 256, size=(8, 8, 3), dtype=np.uint8)
    request = slic_pb2.ImageRequest(
        lamport=1, width=8, height=8, rgb=image.tobytes(), k=4,
        compactness=10.0, max_iter=2, request_id="coordinator-unit")
    clock = LamportClock()
    config = {
        "timeouts": {"worker_rpc": 1.0, "heartbeat_rpc": 1.0},
        "retry": {"max_attempts": 2, "backoff_base": 0.0,
                  "backoff_max": 0.01, "jitter": 0.0, "worker_cooldown": 0.01},
    }
    events = []

    def log(message, **fields):
        events.append((message, fields))

    response = coordinator.process(
        request, {1: FakeWorker(clock)}, clock, log, FakeElection(), config)
    labels = np.frombuffer(response.labels, dtype=np.int32).reshape(8, 8)
    reference = slic_core.slic_local(rgb2lab(image).astype(np.float32), 4,
                                     m=10.0, max_iter=2)
    assert response.ok
    assert response.leader_id == 1
    assert response.leader_term == 4
    assert response.participants == [1]
    assert labels.shape == (8, 8)
    assert (labels >= 0).all()
    assert adjusted_rand_index(labels, reference) == 1.0
    assert any(fields.get("event_type") == "job_completed" for _, fields in events)
