"""Image client with bounded leader discovery and idempotent resubmission."""
from __future__ import annotations

import argparse
import math
import sys
import time
import uuid

sys.path.insert(0, "node")

import grpc
import numpy as np
import slic_pb2
import slic_pb2_grpc
from runtime_config import load_config
from skimage import img_as_ubyte, io, segmentation
from skimage.color import gray2rgb

MAX_MSG = 512 * 1024 * 1024
OPTIONS = [("grpc.max_send_message_length", MAX_MSG),
           ("grpc.max_receive_message_length", MAX_MSG)]


def submit_request(request, addresses, config, timeout=None):
    """Submit to the elected leader, retrying only uncertain/interrupted attempts."""
    retry = config["retry"]
    timeouts = config["timeouts"]
    total_timeout = float(timeout or timeouts["client_submit"])
    deadline = time.perf_counter() + total_timeout
    request_id = request.request_id or uuid.uuid4().hex
    base_request = slic_pb2.ImageRequest()
    base_request.CopyFrom(request)
    base_request.request_id = request_id
    failure_seen = False
    attempts = 0
    last_error = "nenhum líder pronto respondeu"
    channels = {}

    def stub_for(node_id):
        channel = channels.get(node_id)
        if channel is None:
            channel = grpc.insecure_channel(addresses[node_id], options=OPTIONS)
            channels[node_id] = channel
        return slic_pb2_grpc.NodeStub(channel)

    try:
        while (time.perf_counter() < deadline and
               attempts < int(retry.get("client_max_attempts", 30))):
            remaining = deadline - time.perf_counter()
            statuses = []
            for node_id in sorted(addresses, reverse=True):
                if time.perf_counter() >= deadline:
                    break
                try:
                    status = stub_for(node_id).Status(
                        slic_pb2.StatusRequest(),
                        timeout=min(timeouts["status_rpc"], deadline - time.perf_counter()))
                    if status.ready and status.leader_id in addresses:
                        statuses.append((status.leader_term, status.leader_id))
                except grpc.RpcError as error:
                    last_error = f"status do nó {node_id}: {error.code().name}"
            leaders = sorted(set(statuses), reverse=True)
            if not leaders:
                delay = min(float(retry.get("client_backoff_base", 0.2)),
                            max(0.0, deadline - time.perf_counter()))
                if delay:
                    time.sleep(delay)
                continue

            made_progress = False
            for term, leader_id in leaders:
                if time.perf_counter() >= deadline:
                    break
                attempts += 1
                req = slic_pb2.ImageRequest()
                req.CopyFrom(base_request)
                req.lamport = attempts
                req.retry_after_failure = failure_seen
                call_timeout = min(timeouts["client_submit"],
                                   max(0.01, deadline - time.perf_counter()))
                try:
                    response = stub_for(leader_id).SubmitImage(req, timeout=call_timeout)
                except grpc.RpcError as error:
                    last_error = f"líder {leader_id}, época {term}: {error.code().name}"
                    if error.code() in {grpc.StatusCode.UNAVAILABLE,
                                        grpc.StatusCode.DEADLINE_EXCEEDED}:
                        failure_seen = True
                    made_progress = True
                    continue
                if response.ok:
                    return response
                last_error = response.message or "líder recusou o job"
                if response.status == slic_pb2.JOB_FAILED:
                    return response
                if response.status == slic_pb2.JOB_INTERRUPTED:
                    # A redirect before work started is not a restart; the server's
                    # explicit interruption message is the signal that it is.
                    if "job interrompido" in response.message.lower():
                        failure_seen = True
                    made_progress = True
                    continue
            if made_progress and time.perf_counter() < deadline:
                exponential = min(
                    float(retry.get("client_backoff_max", 1.0)),
                    float(retry.get("client_backoff_base", 0.2)) *
                    (2 ** min(max(attempts - 1, 0), 8)))
                time.sleep(min(exponential, max(0.0, deadline - time.perf_counter())))
            if not made_progress:
                delay = min(float(retry.get("client_backoff_base", 0.2)),
                            max(0.0, deadline - time.perf_counter()))
                if delay:
                    time.sleep(delay)
        raise TimeoutError(f"não foi possível concluir o job em {total_timeout:.1f}s "
                           f"({attempts} tentativas): {last_error}")
    finally:
        for channel in channels.values():
            channel.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("image")
    parser.add_argument("--k", type=int, default=500, help="número desejado de superpixels")
    parser.add_argument("--m", type=float, default=10.0, help="compactness")
    parser.add_argument("--iter", type=int, default=10)
    parser.add_argument("--out", default="resultado.png")
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--timeout", type=float, default=None,
                        help="limite total de descoberta, submissão e recuperação (s)")
    parser.add_argument("--request-id", default=None,
                        help="identificador idempotente opcional para reproduzir uma submissão")
    args = parser.parse_args()

    try:
        config = load_config(args.config)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    addresses = {node["id"]: f'{node["host"]}:{node["port"]}'
                 for node in config["nodes"]}
    image = io.imread(args.image)
    if image.ndim == 2:
        image = gray2rgb(image)
    if image.ndim != 3 or image.shape[2] < 3:
        parser.error("a imagem deve possuir pelo menos três canais de cor")
    image = np.ascontiguousarray(img_as_ubyte(image[..., :3]))
    height, width, _ = image.shape
    if height <= 0 or width <= 0:
        parser.error("a imagem deve ter largura e altura maiores que zero")
    if not 1 <= args.k <= height * width:
        parser.error("--k deve estar entre 1 e a quantidade de pixels da imagem")
    if args.iter < 1:
        parser.error("--iter deve ser maior que zero")
    if not math.isfinite(args.m) or args.m <= 0:
        parser.error("--m deve ser um número finito maior que zero")
    if args.timeout is not None and (not math.isfinite(args.timeout) or args.timeout <= 0):
        parser.error("--timeout deve ser um número positivo")
    request_id = args.request_id or uuid.uuid4().hex
    request = slic_pb2.ImageRequest(
        lamport=1, width=width, height=height, rgb=image.tobytes(),
        k=args.k, compactness=args.m, max_iter=args.iter, request_id=request_id)

    try:
        result = submit_request(request, addresses, config, args.timeout)
    except TimeoutError as error:
        sys.exit(str(error))
    if not result.ok:
        sys.exit(f"job {result.request_id} {slic_pb2.JobStatus.Name(result.status)}: "
                 f"{result.message}")
    if (result.width != width or result.height != height or
            len(result.labels) != height * width * np.dtype(np.int32).itemsize):
        sys.exit("o líder retornou mapa de rótulos inválido")
    labels = np.frombuffer(result.labels, dtype=np.int32).reshape(height, width)
    if (labels < 0).any() or int(labels.max()) + 1 != result.num_superpixels:
        sys.exit("o líder retornou índices ou quantidade de rótulos inconsistentes")
    io.imsave(args.out, img_as_ubyte(segmentation.mark_boundaries(image, labels)))
    participants = ",".join(map(str, result.participants)) or "desconhecidos"
    status = slic_pb2.JobStatus.Name(result.status)
    print(f"job={result.request_id} status={status} líder={result.leader_id} "
          f"época={result.leader_term} participantes={participants}")
    if result.message:
        print(result.message)
    print(f"{result.num_superpixels} superpixels em {result.elapsed:.2f}s; salvo em {args.out}")


if __name__ == "__main__":
    main()
