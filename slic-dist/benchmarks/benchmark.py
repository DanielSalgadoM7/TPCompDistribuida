"""Reproducible local/distributed SLIC benchmark with CSV, JSON, and plots."""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import numpy as np
import yaml
from skimage import img_as_ubyte, io
from skimage.color import gray2rgb, rgb2lab

SLIC_DIR = Path(__file__).resolve().parents[1]
NODE_DIR = SLIC_DIR / "node"
sys.path.insert(0, str(NODE_DIR))
sys.path.insert(0, str(SLIC_DIR))

import slic_core
import slic_pb2
from client import submit_request
from metrics import adjusted_rand_index, make_synthetic_image, summarize, speedup
from plotting import write_plots
from runtime_config import load_config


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


class ManagedCluster:
    """Start an isolated local cluster; processes and state live in a temp dir."""

    def __init__(self, base_config_path, participants):
        with Path(base_config_path).open(encoding="utf-8") as stream:
            base = yaml.safe_load(stream)
        base_nodes = sorted(base.get("nodes", []), key=lambda node: node["id"])
        if participants < 1 or participants > len(base_nodes):
            raise ValueError(f"configuração possui {len(base_nodes)} nós; "
                             f"não suporta {participants} participantes")
        self.temp = tempfile.TemporaryDirectory(prefix="slic-benchmark-")
        self.directory = Path(self.temp.name)
        ports = _free_ports(participants)
        selected = base_nodes[:participants]
        self.nodes = [{"id": source["id"], "host": "127.0.0.1", "port": port}
                      for source, port in zip(selected, ports)]
        self.addresses = {node["id"]: f'{node["host"]}:{node["port"]}'
                          for node in self.nodes}
        self.config_data = {key: value for key, value in base.items()
                            if key not in {"nodes", "state_dir", "test_hooks"}}
        self.config_data["nodes"] = self.nodes
        self.config_data["state_dir"] = str(self.directory / "state")
        self.config_path = self.directory / "config.yaml"
        self.config_path.write_text(yaml.safe_dump(self.config_data), encoding="utf-8")
        self.config = load_config(self.config_path)
        self.processes = []
        self.output_streams = []

    def __enter__(self):
        try:
            for node in self.nodes:
                output = (self.directory / f"node-{node['id']}.log").open("w", encoding="utf-8")
                self.output_streams.append(output)
                environment = os.environ.copy()
                environment.pop("SLIC_ENABLE_TEST_HOOKS", None)
                process = subprocess.Popen(
                    [sys.executable, str(NODE_DIR / "server.py"), "--id", str(node["id"]),
                     "--config", str(self.config_path)],
                    cwd=self.directory, env=environment,
                    stdout=output, stderr=subprocess.STDOUT)
                self.processes.append(process)
            self._wait_ready()
            return self
        except Exception:
            self.__exit__(None, None, None)
            raise

    def _wait_ready(self):
        import grpc
        import slic_pb2_grpc
        stubs = {}
        channels = []
        try:
            for node_id, address in self.addresses.items():
                channel = grpc.insecure_channel(address)
                channels.append(channel)
                stubs[node_id] = slic_pb2_grpc.NodeStub(channel)
            expected_leader = max(self.addresses)
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                statuses = {}
                for node_id, stub in stubs.items():
                    process = self.processes[list(self.addresses).index(node_id)]
                    if process.poll() is not None:
                        log_path = self.directory / f"node-{node_id}.log"
                        output = log_path.read_text(encoding="utf-8", errors="replace")
                        raise RuntimeError(
                            f"nó {node_id} encerrou durante a inicialização "
                            f"(código {process.returncode}):\n{output[-4000:]}"
                        )
                    try:
                        statuses[node_id] = stub.Status(slic_pb2.StatusRequest(), timeout=0.25)
                    except grpc.RpcError:
                        continue
                if (len(statuses) == len(self.addresses) and
                        all(status.ready and status.leader_id == expected_leader and
                            status.leader_term > 0 for status in statuses.values())):
                    return
                time.sleep(0.05)
            details = {node_id: (status.leader_id, status.leader_term)
                       for node_id, status in statuses.items()}
            raise TimeoutError(
                f"cluster não elegeu {expected_leader}: {details}; "
                f"processos={[process.poll() for process in self.processes]}"
            )
        finally:
            for channel in channels:
                channel.close()

    def __exit__(self, *_args):
        for process in self.processes:
            if process.poll() is None:
                if os.name == "nt":
                    subprocess.run(["taskkill", "/F", "/T", "/PID", str(process.pid)],
                                   check=False, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL)
                else:
                    process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
        for stream in self.output_streams:
            stream.close()
        try:
            self.temp.cleanup()
        except PermissionError:
            # Windows may briefly retain a just-closed process log handle.
            time.sleep(0.1)
            self.temp.cleanup()


def parse_size(value):
    try:
        width_text, height_text = value.lower().split("x", 1)
        width, height = int(width_text), int(height_text)
    except (ValueError, AttributeError) as error:
        raise argparse.ArgumentTypeError("use WIDTHxHEIGHT, por exemplo 256x256") from error
    if width <= 0 or height <= 0:
        raise argparse.ArgumentTypeError("dimensões devem ser positivas")
    return width, height


def read_image(path):
    image = io.imread(path)
    if image.ndim == 2:
        image = gray2rgb(image)
    if image.ndim != 3 or image.shape[2] < 3:
        raise ValueError("imagem precisa ter ao menos três canais")
    return np.ascontiguousarray(img_as_ubyte(image[..., :3]))


def run_local(image, k, compactness, max_iter):
    started = time.perf_counter()
    lab = rgb2lab(image).astype(np.float32)
    labels = slic_core.slic_local(lab, k, m=compactness, max_iter=max_iter)
    elapsed = time.perf_counter() - started
    return elapsed, labels


def run_distributed(image, k, compactness, max_iter, addresses, config):
    height, width, _ = image.shape
    request = slic_pb2.ImageRequest(
        lamport=1, width=width, height=height, rgb=image.tobytes(),
        k=k, compactness=compactness, max_iter=max_iter,
        request_id=f"benchmark-{uuid.uuid4().hex}")
    started = time.perf_counter()
    result = submit_request(request, addresses, config)
    wall_seconds = time.perf_counter() - started
    if not result.ok:
        raise RuntimeError(f"job {result.request_id} terminou: {result.message}")
    if (result.width != width or result.height != height or
            len(result.labels) != height * width * np.dtype(np.int32).itemsize):
        raise ValueError("resultado distribuído tem dimensões ou payload inválidos")
    labels = np.frombuffer(result.labels, dtype=np.int32).reshape(height, width)
    if ((labels < 0).any() or int(labels.max()) + 1 != result.num_superpixels or
            not result.participants):
        raise ValueError("resultado distribuído falhou na validação dos rótulos/participantes")
    return wall_seconds, result.elapsed, labels, result


def _summary_row(run_id, timestamp, image_name, image, k, compactness, max_iter,
                 mode, samples, server_samples, ari_samples, participant_ids,
                 local_mean, status="ok", error=""):
    height, width = image.shape[:2]
    sample_stats = summarize(samples) if samples else {
        "mean": float("nan"), "median": float("nan"), "std": float("nan"),
        "min": float("nan"), "max": float("nan"),
    }
    participants = (float(np.mean([len(value) for value in participant_ids]))
                    if participant_ids else 1.0 if mode == "local" else 0.0)
    mean_seconds = sample_stats["mean"]
    measured_speedup = (1.0 if mode == "local" and status == "ok" else
                        speedup(local_mean, mean_seconds)
                        if mode == "distributed" and status == "ok" else None)
    efficiency = (measured_speedup / participants * 100.0
                  if mode == "distributed" and status == "ok" and participants > 0 else None)
    return {
        "timestamp_utc": timestamp,
        "run_id": run_id,
        "image_name": image_name,
        "image_label": f"{width}x{height}",
        "image_pixels": width * height,
        "width": width,
        "height": height,
        "k": k,
        "compactness": compactness,
        "max_iter": max_iter,
        "mode": mode,
        "requested_participants": None,
        "participants": participants,
        "participant_ids_json": json.dumps(participant_ids),
        "sample_count": len(samples),
        "mean_seconds": sample_stats["mean"],
        "median_seconds": sample_stats["median"],
        "std_seconds": sample_stats["std"],
        "min_seconds": sample_stats["min"],
        "max_seconds": sample_stats["max"],
        "server_mean_seconds": (float(np.mean(server_samples)) if server_samples else None),
        "speedup": measured_speedup,
        "efficiency_pct": efficiency,
        "integrity_ari_mean": float(np.mean(ari_samples)) if ari_samples else
                              (1.0 if mode == "local" and status == "ok" else None),
        "integrity_ari_min": float(np.min(ari_samples)) if ari_samples else
                             (1.0 if mode == "local" and status == "ok" else None),
        "num_superpixels_mean": None,
        "status": status,
        "error": error,
        "sample_times_seconds_json": json.dumps(samples),
        "server_times_seconds_json": json.dumps(server_samples),
        "ari_samples_json": json.dumps(ari_samples),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
    }


def run_benchmark(args):
    if args.repeats < 1 or args.warmups < 0:
        raise ValueError("repeats deve ser >=1 e warmups deve ser >=0")
    if not math_is_positive(args.compactness) or args.max_iter < 1:
        raise ValueError("compactness e max_iter devem ser positivos")
    if args.external_cluster and len(args.participants) != 1:
        raise ValueError("modo --external-cluster aceita exatamente um valor --participants")
    if not args.external_cluster and not args.participants:
        raise ValueError("informe ao menos um número de participantes")
    if any(participants < 1 for participants in args.participants):
        raise ValueError("cada quantidade de participantes deve ser positiva")

    base_config = load_config(args.config)
    external_addresses = {node["id"]: f'{node["host"]}:{node["port"]}'
                          for node in base_config["nodes"]}
    scenarios = []
    if args.image:
        image = read_image(args.image)
        scenarios.append((Path(args.image).name, image))
    else:
        for index, (width, height) in enumerate(args.sizes):
            image = make_synthetic_image(height, width, args.seed + index)
            scenarios.append((f"synthetic-seed-{args.seed + index}", image))

    run_id = uuid.uuid4().hex
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = []
    manifest = {
        "run_id": run_id,
        "timestamp_utc": timestamp,
        "mode": "external_cluster" if args.external_cluster else "managed_local_cluster",
        "config_file": str(Path(args.config).resolve()),
        "requested_participants": args.participants,
        "repeats": args.repeats,
        "warmups": args.warmups,
        "seed": args.seed,
        "k": args.k,
        "compactness": args.compactness,
        "max_iter": args.max_iter,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "measurement": {
            "local": "perf_counter around RGB->Lab conversion and slic_local",
            "distributed": "client wall time includes status probes, request transfer, RPC and result transfer; server elapsed is exported separately",
            "server_startup": "excluded for managed clusters; cluster is ready before warmup",
            "effective_participants": "unique node IDs returned by ImageResult.participants, including leader if it processed a strip",
        },
        "scenarios": [],
    }

    for image_name, image in scenarios:
        height, width = image.shape[:2]
        k = args.k if args.k is not None else min(100, height * width)
        if not 1 <= k <= height * width:
            raise ValueError(f"k={k} incompatível com imagem {width}x{height}")
        local_times = []
        local_labels = None
        try:
            for _ in range(args.warmups):
                run_local(image, k, args.compactness, args.max_iter)
            for _ in range(args.repeats):
                elapsed, local_labels = run_local(image, k, args.compactness, args.max_iter)
                if local_labels.shape != (height, width) or (local_labels < 0).any():
                    raise ValueError("SLIC local retornou mapa de rótulos inválido")
                local_times.append(elapsed)
            local_stats = summarize(local_times)
            local_row = _summary_row(
                run_id, timestamp, image_name, image, k, args.compactness, args.max_iter,
                "local", local_times, [], [], [], local_stats["mean"])
            local_row["num_superpixels_mean"] = float(local_labels.max() + 1)
            rows.append(local_row)
            local_status, local_error = "ok", ""
        except Exception as error:
            local_status, local_error = "failed", f"{type(error).__name__}: {error}"
            rows.append(_summary_row(
                run_id, timestamp, image_name, image, k, args.compactness, args.max_iter,
                "local", local_times, [], [], [], float("nan"), local_status, local_error))
            manifest["scenarios"].append({"image": image_name, "status": "local_failed",
                                          "error": local_error})
            continue

        counts_for_image = [args.participants[0]] if args.external_cluster else args.participants
        for requested_count in counts_for_image:
            samples, server_samples, ari_samples, participant_ids, superpixels = [], [], [], [], []
            scenario_error = ""
            try:
                if args.external_cluster:
                    addresses = external_addresses
                    runtime_config = base_config
                    cluster_context = None
                else:
                    cluster_context = ManagedCluster(args.config, requested_count)
                    cluster = cluster_context.__enter__()
                    addresses = cluster.addresses
                    runtime_config = cluster.config
                try:
                    for _ in range(args.warmups):
                        run_distributed(image, k, args.compactness, args.max_iter,
                                        addresses, runtime_config)
                    for _ in range(args.repeats):
                        wall, server_elapsed, distributed_labels, result = run_distributed(
                            image, k, args.compactness, args.max_iter,
                            addresses, runtime_config)
                        samples.append(wall)
                        server_samples.append(server_elapsed)
                        participant_ids.append(list(result.participants))
                        superpixels.append(result.num_superpixels)
                        ari_samples.append(adjusted_rand_index(local_labels,
                                                               distributed_labels))
                finally:
                    if cluster_context is not None:
                        cluster_context.__exit__(None, None, None)
            except Exception as error:
                scenario_error = f"{type(error).__name__}: {error}"
            status = "ok" if len(samples) == args.repeats and not scenario_error else "failed"
            row = _summary_row(
                run_id, timestamp, image_name, image, k, args.compactness, args.max_iter,
                "distributed", samples, server_samples, ari_samples, participant_ids,
                local_stats["mean"], status, scenario_error)
            row["num_superpixels_mean"] = (float(np.mean(superpixels)) if superpixels else None)
            row["requested_participants"] = requested_count
            rows.append(row)
            manifest["scenarios"].append({
                "image": image_name, "width": width, "height": height,
                "requested_participants": requested_count,
                "actual_participant_ids_per_run": participant_ids,
                "status": status, "error": scenario_error,
                "wall_samples_seconds": samples,
                "server_samples_seconds": server_samples,
                "adjusted_rand_index_samples": ari_samples,
            })

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    prefix = datetime.now(timezone.utc).strftime("benchmark_%Y%m%dT%H%M%SZ") + "_" + run_id[:8]
    csv_path = output_dir / f"{prefix}.csv"
    json_path = output_dir / f"{prefix}.json"
    fieldnames = list(rows[0]) if rows else []
    with csv_path.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    with json_path.open("x", encoding="utf-8") as stream:
        json.dump(manifest, stream, indent=2)
    plot_paths = write_plots(rows, output_dir, prefix)
    print(f"CSV: {csv_path}")
    print(f"JSON: {json_path}")
    for path in plot_paths:
        print(f"Gráfico: {path}")
    for row in rows:
        if row["status"] == "ok":
            print(f"{row['image_label']} {row['mode']} n={row['participants']:.2f}: "
                  f"média={row['mean_seconds']:.4f}s speedup={row['speedup']} "
                  f"ARI={row['integrity_ari_mean']}")
        else:
            print(f"{row['image_label']} {row['mode']} falhou: {row['error']}")
    return rows


def math_is_positive(value):
    try:
        return float(value) > 0 and np.isfinite(value)
    except (TypeError, ValueError):
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--participants", nargs="+", type=int, default=[1, 2, 3])
    parser.add_argument("--external-cluster", action="store_true",
                        help="use the already running nodes in --config; do not start local processes")
    parser.add_argument("--image", help="real image; otherwise deterministic synthetic images are generated")
    parser.add_argument("--sizes", nargs="+", type=parse_size,
                        default=[(128, 128), (256, 256), (512, 512)])
    parser.add_argument("--seed", type=int, default=20261130)
    parser.add_argument("--k", type=int, default=None)
    parser.add_argument("--m", dest="compactness", type=float, default=10.0)
    parser.add_argument("--iter", dest="max_iter", type=int, default=10)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--output-dir", default="benchmarks/results")
    args = parser.parse_args()
    try:
        run_benchmark(args)
    except Exception as error:
        parser.exit(2, f"benchmark interrompido: {type(error).__name__}: {error}\n")


if __name__ == "__main__":
    main()
