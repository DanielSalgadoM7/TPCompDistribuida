from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

import grpc
import pytest
import yaml

SLIC_DIR = Path(__file__).resolve().parents[1]
NODE_DIR = SLIC_DIR / "node"
BENCHMARK_DIR = SLIC_DIR / "benchmarks"
sys.path.insert(0, str(NODE_DIR))
sys.path.insert(0, str(BENCHMARK_DIR))
sys.path.insert(0, str(SLIC_DIR))

import slic_pb2
import slic_pb2_grpc


def _free_ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


class LocalCluster:
    def __init__(self, base_dir, node_count=2, launch_ids=None, test_hooks=None,
                 config_overrides=None):
        self.base_dir = Path(base_dir) / f"cluster-{uuid.uuid4().hex[:8]}"
        self.base_dir.mkdir(parents=True)
        self.node_ids = list(range(1, node_count + 1))
        self.launch_ids = list(launch_ids if launch_ids is not None else self.node_ids)
        ports = _free_ports(node_count)
        self.addresses = {node_id: f"127.0.0.1:{ports[node_id - 1]}"
                          for node_id in self.node_ids}
        self.config = {
            "nodes": [{"id": node_id, "host": "127.0.0.1",
                       "port": ports[node_id - 1]} for node_id in self.node_ids],
            "timeouts": {
                "startup_delay": 0.12, "heartbeat_interval": 0.2,
                "heartbeat_rpc": 0.5, "election_rpc": 0.5,
                "election_announcement": 0.5, "election_wait": 0.8,
                "worker_rpc": 5.0, "client_submit": 20.0, "status_rpc": 0.5,
            },
            "retry": {
                "max_attempts": 3, "backoff_base": 0.02,
                "backoff_max": 0.08, "jitter": 0.001,
                "worker_cooldown": 0.15, "client_max_attempts": 60,
                "client_backoff_base": 0.04, "client_backoff_max": 0.12,
            },
            "jobs": {
                "ttl_seconds": 15.0, "max_entries": 16,
                "request_cache_ttl": 10.0, "request_cache_entries": 16,
                "request_cache_bytes": 2 * 1024 * 1024,
            },
            "server": {"max_rpc_workers": 16},
            "state_dir": str(self.base_dir / "state"),
        }
        for section, overrides in (config_overrides or {}).items():
            if not isinstance(overrides, dict):
                raise ValueError(f"config override '{section}' must be a mapping")
            self.config.setdefault(section, {}).update(overrides)
        if test_hooks:
            self.config["test_hooks"] = test_hooks
        self.config_path = self.base_dir / "config.yaml"
        self.config_path.write_text(yaml.safe_dump(self.config), encoding="utf-8")
        self.processes = {}
        self._output_files = ExitStack()
        self.channels = {}
        self.stubs = {}

    def __enter__(self):
        return self.start()

    def __exit__(self, *_args):
        self.close()

    def start(self):
        for node_id in self.launch_ids:
            self.start_node(node_id)
            channel = grpc.insecure_channel(self.addresses[node_id])
            self.channels[node_id] = channel
            self.stubs[node_id] = slic_pb2_grpc.NodeStub(channel)
        expected_leader = max(self.launch_ids)
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            statuses = {}
            for node_id, stub in self.stubs.items():
                if self.processes[node_id].poll() is not None:
                    output = (self.base_dir / f"node-{node_id}.out.log").read_text(
                        encoding="utf-8", errors="replace")
                    raise RuntimeError(f"nó {node_id} encerrou durante a inicialização:\n{output}")
                try:
                    statuses[node_id] = stub.Status(
                        slic_pb2.StatusRequest(), timeout=0.5)
                except grpc.RpcError:
                    continue
            if (len(statuses) == len(self.launch_ids) and
                    all(status.leader_id == expected_leader and status.leader_term > 0
                        for status in statuses.values())):
                return self
            time.sleep(0.04)
        raise TimeoutError(f"cluster não elegeu o nó {expected_leader} em 12s: "
                           f"{self.status_summary()}")

    def start_node(self, node_id):
        output_name = (f"node-{node_id}.out.log" if node_id not in self.processes
                       else f"node-{node_id}-restart-{time.time_ns()}.out.log")
        output = self._output_files.enter_context(
            (self.base_dir / output_name).open("w", encoding="utf-8"))
        env = os.environ.copy()
        if self.config.get("test_hooks"):
            env["SLIC_ENABLE_TEST_HOOKS"] = "1"
        else:
            env.pop("SLIC_ENABLE_TEST_HOOKS", None)
        env["SLIC_TEST_SHUTDOWN"] = "1"
        process = subprocess.Popen(
            [sys.executable, str(NODE_DIR / "server.py"), "--id", str(node_id),
             "--config", str(self.config_path)],
            cwd=self.base_dir, env=env, stdin=subprocess.PIPE, stdout=output,
            stderr=subprocess.STDOUT, text=True, encoding="utf-8")
        self.processes[node_id] = process
        return process

    def status_summary(self):
        result = {}
        for node_id, stub in self.stubs.items():
            try:
                status = stub.Status(slic_pb2.StatusRequest(), timeout=0.2)
                result[node_id] = (status.leader_id, status.leader_term)
            except grpc.RpcError as error:
                result[node_id] = error.code().name
        return result

    def wait_for_leader(self, leader_id, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                status = self.stubs[leader_id].Status(
                    slic_pb2.StatusRequest(), timeout=0.2)
                if status.leader_id == leader_id and status.leader_term > 0:
                    return status
            except grpc.RpcError:
                pass
            time.sleep(0.05)
        raise TimeoutError(f"nó {leader_id} não assumiu liderança: {self.status_summary()}")

    def close_node(self, node_id, graceful=False):
        process = self.processes.get(node_id)
        if process is not None and process.poll() is None:
            if graceful and process.stdin is not None:
                try:
                    process.stdin.write("__SLIC_TEST_SHUTDOWN__\n")
                    process.stdin.flush()
                    process.stdin.close()
                except (BrokenPipeError, OSError, ValueError):
                    pass
            else:
                self._kill_process_tree(process)
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self._kill_process_tree(process)
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)

    @staticmethod
    def _kill_process_tree(process):
        if os.name == "nt":
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(process.pid)],
                           check=False, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        else:
            process.kill()

    def close(self):
        for node_id in list(self.processes):
            self.close_node(node_id, graceful=True)
        for channel in self.channels.values():
            channel.close()
        self._output_files.close()


@pytest.fixture
def cluster_factory(tmp_path):
    clusters = []

    def create(node_count=2, launch_ids=None, test_hooks=None, config_overrides=None):
        cluster = LocalCluster(tmp_path, node_count, launch_ids, test_hooks,
                               config_overrides)
        clusters.append(cluster)
        return cluster.start()

    yield create
    for cluster in reversed(clusters):
        cluster.close()
