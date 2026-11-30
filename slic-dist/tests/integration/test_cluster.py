from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import time
import uuid

import grpc
import numpy as np
import pytest
import slic_pb2
import slic_pb2_grpc

from client import submit_request


def make_request(height=48, width=64, k=24, max_iter=4, request_id=None):
    rng = np.random.default_rng(43)
    image = rng.integers(0, 256, size=(height, width, 3), dtype=np.uint8)
    return slic_pb2.ImageRequest(
        lamport=1, width=width, height=height, rgb=image.tobytes(),
        k=k, compactness=10.0, max_iter=max_iter,
        request_id=request_id or uuid.uuid4().hex)


@pytest.mark.integration
def test_two_real_processes_elect_leader_distribute_and_return_valid_result(cluster_factory):
    cluster = cluster_factory(node_count=2)
    response = submit_request(make_request(), cluster.addresses, cluster.config, timeout=15)
    assert response.ok
    assert response.status == slic_pb2.JOB_COMPLETED
    assert response.leader_id == 2
    assert response.participants == [1, 2]
    labels = np.frombuffer(response.labels, dtype=np.int32)
    assert labels.size == 48 * 64
    assert (labels >= 0).all()
    assert int(labels.max()) + 1 == response.num_superpixels


@pytest.mark.integration
def test_submit_image_without_request_id_generates_compatibility_id(cluster_factory):
    cluster = cluster_factory(node_count=2)
    request = make_request()
    request.request_id = ""

    response = cluster.stubs[2].SubmitImage(request, timeout=15)

    assert response.ok
    assert response.status == slic_pb2.JOB_COMPLETED
    assert response.request_id.startswith("compat-")
    assert response.leader_id == 2


@pytest.mark.integration
def test_submit_image_rejects_malformed_image_payload(cluster_factory):
    cluster = cluster_factory(node_count=2)
    request = make_request(request_id="malformed-image-payload")
    request.rgb = request.rgb[:-1]

    response = cluster.stubs[2].SubmitImage(request, timeout=5)

    assert not response.ok
    assert response.status == slic_pb2.JOB_FAILED
    assert response.request_id == "malformed-image-payload"
    assert "dados inválidos" in response.message


@pytest.mark.integration
def test_submit_image_on_follower_redirects_to_elected_leader(cluster_factory):
    cluster = cluster_factory(node_count=2)
    request = make_request(request_id="follower-redirect")

    response = cluster.stubs[1].SubmitImage(request, timeout=5)

    assert not response.ok
    assert response.status == slic_pb2.JOB_INTERRUPTED
    assert response.request_id == "follower-redirect"
    assert response.leader_id == 2
    assert "não é o líder" in response.message


@pytest.mark.integration
def test_submit_image_reports_full_active_job_capacity(cluster_factory):
    cluster = cluster_factory(
        node_count=2, config_overrides={"jobs": {"request_cache_entries": 1}})
    active_request = make_request(height=512, width=512, k=625, max_iter=40,
                                  request_id="capacity-active-job")
    log_path = cluster.base_dir / "logs" / "node_2.log"

    with ThreadPoolExecutor(max_workers=1) as executor:
        active = executor.submit(
            cluster.stubs[2].SubmitImage, active_request, timeout=30)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if log_path.exists() and "job_started" in log_path.read_text(
                    encoding="utf-8", errors="replace"):
                break
            if active.done():
                pytest.fail(f"job ativo terminou cedo: {active.result()}")
            time.sleep(0.01)
        else:
            pytest.fail("lÃ­der nÃ£o registrou o inÃ­cio do job dentro do prazo")

        rejected = cluster.stubs[2].SubmitImage(
            make_request(height=24, width=32, k=8,
                         request_id="capacity-rejected-job"), timeout=5)
        assert not rejected.ok
        assert rejected.status == slic_pb2.JOB_FAILED
        assert "limite de jobs simultâneos" in rejected.message

        completed = active.result(timeout=30)
    assert completed.ok
    assert completed.request_id == "capacity-active-job"


@pytest.mark.integration
def test_submit_image_reports_interruption_when_higher_leader_takes_over(cluster_factory):
    cluster = cluster_factory(node_count=3, launch_ids=[1, 2])
    request = make_request(height=512, width=512, k=625, max_iter=40,
                           request_id="leader-takeover-active-job")
    log_path = cluster.base_dir / "logs" / "node_2.log"

    with ThreadPoolExecutor(max_workers=1) as executor:
        active = executor.submit(
            cluster.stubs[2].SubmitImage, request, timeout=30)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if log_path.exists() and "job_started" in log_path.read_text(
                    encoding="utf-8", errors="replace"):
                break
            if active.done():
                pytest.fail(f"job terminou antes da eleição do novo líder: {active.result()}")
            time.sleep(0.01)
        else:
            pytest.fail("líder não registrou o início do job dentro do prazo")

        cluster.start_node(3)
        channel = grpc.insecure_channel(cluster.addresses[3])
        cluster.channels[3] = channel
        cluster.stubs[3] = slic_pb2_grpc.NodeStub(channel)
        status = cluster.wait_for_leader(3, timeout=10)
        assert status.leader_id == 3

        interrupted = active.result(timeout=15)

    assert not interrupted.ok
    assert interrupted.status == slic_pb2.JOB_INTERRUPTED
    assert interrupted.request_id == "leader-takeover-active-job"
    assert interrupted.leader_id == 3
    assert "job interrompido pela mudança de liderança" in interrupted.message.lower()


@pytest.mark.integration
def test_repeated_request_id_reuses_result_and_rejects_different_payload(cluster_factory):
    cluster = cluster_factory(node_count=2)
    request = make_request(request_id="idempotent-integration-request")
    first = submit_request(request, cluster.addresses, cluster.config, timeout=15)
    assert first.ok

    repeated = cluster.stubs[first.leader_id].SubmitImage(request, timeout=5)
    assert repeated.ok
    assert repeated.request_id == first.request_id
    assert repeated.labels == first.labels

    changed = slic_pb2.ImageRequest()
    changed.CopyFrom(request)
    changed.rgb = bytes([request.rgb[0] ^ 1]) + request.rgb[1:]
    conflict = cluster.stubs[first.leader_id].SubmitImage(changed, timeout=5)
    assert not conflict.ok
    assert conflict.status == slic_pb2.JOB_FAILED
    assert "conteúdo diferente" in conflict.message


@pytest.mark.integration
def test_concurrent_independent_jobs_keep_separate_results(cluster_factory):
    cluster = cluster_factory(node_count=2)
    first_request = make_request(height=24, width=32, k=8,
                                 request_id="parallel-job-one")
    second_request = make_request(height=24, width=32, k=8,
                                  request_id="parallel-job-two")
    second_request.rgb = bytes(len(second_request.rgb))

    with ThreadPoolExecutor(max_workers=2) as executor:
        first_future = executor.submit(
            submit_request, first_request, cluster.addresses, cluster.config, 15)
        second_future = executor.submit(
            submit_request, second_request, cluster.addresses, cluster.config, 15)
        first = first_future.result(timeout=18)
        second = second_future.result(timeout=18)

    assert first.ok and second.ok
    assert first.request_id == "parallel-job-one"
    assert second.request_id == "parallel-job-two"
    assert first.labels != second.labels
    assert len(first.labels) == len(second.labels) == 24 * 32 * 4


@pytest.mark.integration
@pytest.mark.parametrize("operation", ["load_strip", "run_iteration", "get_labels"])
def test_transient_worker_rpc_failure_recovers_without_losing_partition(
        cluster_factory, operation):
    cluster = cluster_factory(
        node_count=3,
        test_hooks={"fail_once": {"node_id": 1, "operation": operation,
                                   "code": "UNAVAILABLE", "count": 1}})
    response = submit_request(make_request(), cluster.addresses, cluster.config, timeout=15)
    assert response.ok, response.message
    assert response.status == slic_pb2.JOB_COMPLETED
    assert response.participants == [2, 3]
    labels = np.frombuffer(response.labels, dtype=np.int32).reshape(48, 64)
    assert labels.shape == (48, 64)
    assert (labels >= 0).all()


@pytest.mark.integration
@pytest.mark.parametrize("operation", ["load_strip", "run_iteration", "get_labels"])
def test_worker_process_crash_during_rpc_recovers_on_another_process(
        cluster_factory, operation):
    cluster = cluster_factory(
        node_count=3,
        test_hooks={"crash_once": {"node_id": 1, "operation": operation,
                                    "count": 1}})
    response = submit_request(make_request(), cluster.addresses, cluster.config, timeout=15)
    assert response.ok, response.message
    assert response.status == slic_pb2.JOB_COMPLETED
    assert response.participants == [2, 3]
    assert cluster.processes[1].poll() == 86
    labels = np.frombuffer(response.labels, dtype=np.int32).reshape(48, 64)
    assert labels.shape == (48, 64)
    assert (labels >= 0).all()


@pytest.mark.integration
def test_all_workers_failing_returns_controlled_job_error(cluster_factory):
    cluster = cluster_factory(
        node_count=1,
        test_hooks={"fail_once": {"node_id": 1, "operation": "run_iteration",
                                   "code": "UNAVAILABLE", "count": 20}})
    response = submit_request(make_request(height=24, width=32, k=8),
                              cluster.addresses, cluster.config, timeout=8)
    assert not response.ok
    assert response.status == slic_pb2.JOB_FAILED
    assert "tentativa" in response.message.lower() or "worker" in response.message.lower()


@pytest.mark.integration
def test_restarted_worker_rejoins_after_losing_volatile_state(cluster_factory):
    cluster = cluster_factory(node_count=3)
    old_term = cluster.status_summary()[1][1]
    cluster.close_node(1)
    process = cluster.start_node(1)
    deadline = time.monotonic() + 10
    status = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        try:
            status = cluster.stubs[1].Status(
                slic_pb2.StatusRequest(), timeout=0.2)
            if status.ready and status.leader_id == 3:
                break
        except Exception:
            pass
        time.sleep(0.05)
    assert process.poll() is None
    assert status is not None and status.leader_id == 3
    assert status.leader_term >= old_term
    response = submit_request(make_request(), cluster.addresses, cluster.config, timeout=15)
    assert response.ok
    assert 1 in response.participants


@pytest.mark.integration
def test_client_restarts_job_from_input_after_leader_process_crash(cluster_factory):
    cluster = cluster_factory(node_count=3)
    leader_status = cluster.wait_for_leader(3)
    request = make_request(height=512, width=512, k=625, max_iter=40)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(submit_request, request, cluster.addresses,
                                  cluster.config, 35)
        log_path = cluster.base_dir / "logs" / "node_3.log"
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if log_path.exists():
                contents = log_path.read_text(encoding="utf-8", errors="replace")
                if "job_started" in contents:
                    break
            if future.done():
                pytest.fail(f"job terminou antes de injetar a queda: {future.result()}")
            time.sleep(0.01)
        else:
            pytest.fail("líder não registrou o início do job dentro do prazo")
        cluster.close_node(3)
        new_leader = cluster.wait_for_leader(2, timeout=10)
        assert new_leader.leader_term > leader_status.leader_term

        # The surviving worker must learn the new term and reject work from
        # the coordinator process that has just stopped.
        stale_request = slic_pb2.Strip(
            lamport=10, job_id="stale-after-leader-crash", row_start=0,
            row_end=1, width=1, lab_data=np.zeros((1, 1, 3), dtype=np.float32).tobytes(),
            partition=0, leader_id=3, leader_term=leader_status.leader_term)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                worker_status = cluster.stubs[1].Status(
                    slic_pb2.StatusRequest(), timeout=0.2)
                if (worker_status.leader_id == 2 and
                        worker_status.leader_term == new_leader.leader_term):
                    break
            except Exception:
                pass
            time.sleep(0.05)
        with pytest.raises(Exception) as error:
            cluster.stubs[1].LoadStrip(stale_request, timeout=1)
        assert "ABORTED" in str(error.value)
        response = future.result(timeout=35)
    assert response.ok, response.message
    assert response.status == slic_pb2.JOB_RESTARTED
    assert response.leader_id == 2
    assert "desde o início" in response.message
