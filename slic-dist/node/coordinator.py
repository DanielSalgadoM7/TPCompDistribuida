"""SLIC leader: partition work, recover worker failures, and validate aggregation."""
from __future__ import annotations

import math
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import grpc
import numpy as np
import slic_core
import slic_pb2
from failures import classify_rpc_error, retry_delay
from skimage.color import rgb2lab
from worker_pool import WorkerPool


RPC_TIMEOUT = 30.0  # compatibility constant; runtime config overrides this value


class JobExecutionError(RuntimeError):
    pass


class LeadershipChanged(JobExecutionError):
    pass


def _par(fn, items):
    if not items:
        return []
    with ThreadPoolExecutor(max_workers=len(items)) as executor:
        return list(executor.map(fn, items))


def _rpc_error(action, nid, error):
    code = error.code()
    detail = error.details() or code.name
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return f"timeout ao {action} no nó {nid} após o deadline"
    if code == grpc.StatusCode.UNAVAILABLE:
        return f"nó {nid} indisponível ao {action}: {detail}"
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        return f"nó {nid} sem recursos para {action}: {detail}"
    return f"erro RPC {code.name} ao {action} no nó {nid}: {detail}"


def _runtime_config(config):
    if config is not None:
        return config
    from runtime_config import DEFAULT_CONFIG
    import copy
    return copy.deepcopy(DEFAULT_CONFIG)


def process(req, stubs, clock, log, election=None, config=None):
    """Execute one complete job. A new leader must restart from the input image."""
    settings = _runtime_config(config)
    t0 = time.perf_counter()
    height, width = req.height, req.width
    if height <= 0 or width <= 0:
        raise ValueError("altura e largura devem ser maiores que zero")
    if len(req.rgb) != height * width * 3:
        raise ValueError("buffer RGB deve conter exatamente altura x largura x 3 bytes")
    if req.k < 0 or req.k > height * width:
        raise ValueError("k deve ser zero (padrão) ou estar entre 1 e a quantidade de pixels")
    if req.max_iter < 0:
        raise ValueError("max_iter não pode ser negativo")
    if not math.isfinite(req.compactness) or req.compactness < 0:
        raise ValueError("compactness deve ser um número finito não negativo")
    compactness = req.compactness or 10.0
    max_iter = req.max_iter or 10
    leader_id = election.id if election is not None else 0
    leader_term = election.current_term if election is not None else 0
    request_id = req.request_id or uuid.uuid4().hex
    job_id = uuid.uuid4().hex

    rgb = np.frombuffer(req.rgb, dtype=np.uint8).reshape(height, width, 3)
    lab = rgb2lab(rgb).astype(np.float32)
    centers, step = slic_core.init_centers(lab, req.k or 500)
    center_count = len(centers)
    pool = WorkerPool(stubs, clock, log, leader_id, leader_term, settings)
    nodes = pool.available()
    if not nodes:
        raise JobExecutionError("nenhum worker respondeu ao heartbeat")
    # There cannot be more nonempty horizontal strips than image rows.
    nodes = nodes[:height]
    bounds = np.linspace(0, height, len(nodes) + 1).astype(int)
    parts = [{"partition": index, "worker": node_id,
              "start": int(row_start), "end": int(row_end), "tasks": {}}
             for index, (node_id, row_start, row_end) in enumerate(
                 zip(nodes, bounds[:-1], bounds[1:]))]
    log(f"job {job_id}: {width}x{height}, K={center_count}, S={step}, "
        f"época={leader_term}, workers={nodes}", event_type="job_started",
        job_id=job_id, message_id=request_id)

    def part_job(part):
        return f"{job_id}-{leader_term}-{part['partition']}"

    def task_for(part, operation):
        return part["tasks"].setdefault(operation, {
            "job_id": job_id, "partition": part["partition"],
            "operation": operation, "worker": part["worker"],
            "state": "PENDING", "attempts": 0, "result": None,
        })

    def invoke(part, task, operation, request_factory, action, prepare=None):
        last_error = None
        attempted = set()
        max_attempts = settings["retry"]["max_attempts"]
        for attempt in range(1, max_attempts + 1):
            candidates = pool.healthy_alternatives(task["worker"])
            candidates = [node_id for node_id in candidates if node_id not in attempted] or candidates
            if not candidates:
                delay = retry_delay(attempt, settings["retry"]["backoff_base"],
                                    settings["retry"]["backoff_max"],
                                    settings["retry"]["jitter"])
                log(f"job {job_id}: sem worker pronto; nova sondagem em {delay:.2f}s",
                    event_type="worker_discovery_retry", job_id=job_id,
                    message_id=f"partition-{part['partition']}")
                time.sleep(delay)
                candidates = pool.healthy_alternatives(task["worker"])
                if not candidates:
                    last_error = "nenhum worker disponível após nova verificação"
                    continue
            node_id = candidates[0]
            old_worker = task["worker"]
            task["worker"] = part["worker"] = node_id
            task["attempts"] += 1
            task["state"] = "RUNNING"
            try:
                if prepare is not None and (node_id != old_worker or node_id in attempted):
                    prepare(stubs[node_id], node_id)
                response = operation(stubs[node_id], request_factory(node_id),
                                     settings["timeouts"]["worker_rpc"])
                if hasattr(response, "lamport"):
                    clock.receive(response.lamport)
                task["state"] = "COMPLETED"
                task["result"] = response
                return response
            except grpc.RpcError as error:
                disposition = classify_rpc_error(error, task["operation"])
                last_error = _rpc_error(action, node_id, error)
                if error.code() == grpc.StatusCode.ABORTED:
                    task["state"] = "FAILED"
                    raise LeadershipChanged(
                        f"época de liderança {leader_term} rejeitada pelo nó {node_id}; "
                        "o job foi interrompido para evitar aceitar mensagens antigas"
                    ) from error
                if disposition == "fatal":
                    task["state"] = "FAILED"
                    log(f"job {job_id}: {last_error}; erro não transitório, retry cancelado",
                        event_type="rpc_fatal", job_id=job_id,
                        message_id=f"partition-{part['partition']}")
                    raise JobExecutionError(last_error) from error
                if disposition == "retry":
                    pool.mark_unavailable(node_id, last_error)
                else:
                    # NOT_FOUND means the worker restarted and its volatile job state is gone.
                    attempted.add(node_id)
                task["state"] = "PENDING"
                delay = retry_delay(attempt, settings["retry"]["backoff_base"],
                                    settings["retry"]["backoff_max"],
                                    settings["retry"]["jitter"])
                log(f"job {job_id} partição {part['partition']} tentativa {attempt}/"
                    f"{max_attempts}: {last_error}; próxima tentativa em {delay:.2f}s",
                    event_type="rpc_retry", job_id=job_id,
                    message_id=f"partition-{part['partition']}-{task['operation']}")
                if attempt < max_attempts:
                    time.sleep(delay)
            except JobExecutionError:
                raise
            except Exception as error:
                task["state"] = "FAILED"
                raise JobExecutionError(
                    f"falha local ao {action} na partição {part['partition']}: "
                    f"{type(error).__name__}: {error}"
                ) from error
        task["state"] = "FAILED"
        raise JobExecutionError(
            f"limite de {max_attempts} tentativas excedido na partição "
            f"{part['partition']} ({action}); última falha: "
            f"{last_error or 'nenhum worker disponível'}")

    def make_strip(part):
        return slic_pb2.Strip(
            lamport=clock.send(), job_id=part_job(part),
            row_start=part["start"], row_end=part["end"], width=width,
            lab_data=lab[part["start"]:part["end"]].tobytes(),
            partition=part["partition"], leader_id=leader_id,
            leader_term=leader_term)

    def load(part):
        task = task_for(part, "load_strip")
        return invoke(part, task,
                      lambda stub, request, timeout: stub.LoadStrip(request, timeout=timeout),
                      lambda _node_id: make_strip(part), "carregar faixa")

    _par(load, parts)
    log(f"job {job_id}: {len(parts)} faixas carregadas", event_type="strips_loaded",
        job_id=job_id, message_id=request_id)

    def load_on(stub, part):
        response = stub.LoadStrip(make_strip(part),
                                  timeout=settings["timeouts"]["worker_rpc"])
        clock.receive(response.lamport)

    final_iteration = -1
    final_values = None

    def make_centers(part, iteration, values):
        return slic_pb2.Centers(
            lamport=clock.send(), job_id=part_job(part), iteration=iteration,
            values=values, step=step, compactness=compactness,
            partition=part["partition"], leader_id=leader_id,
            leader_term=leader_term)

    def restore_iteration(stub, part, iteration, values):
        load_on(stub, part)
        response = stub.RunIteration(
            make_centers(part, iteration, values),
            timeout=settings["timeouts"]["worker_rpc"])
        clock.receive(response.lamport)
        if (response.job_id != part_job(part) or response.partition != part["partition"] or
                response.iteration != iteration or response.leader_term != leader_term):
            raise JobExecutionError("worker retornou metadados inconsistentes ao restaurar faixa")

    for iteration in range(max_iter):
        values = centers.ravel().tolist()
        final_iteration, final_values = iteration, values

        def run(part):
            task = task_for(part, f"run_iteration:{iteration}")
            response = invoke(
                part, task,
                lambda stub, request, timeout: stub.RunIteration(request, timeout=timeout),
                lambda _node_id: make_centers(part, iteration, values),
                "executar iteração",
                prepare=lambda stub, _node_id: restore_iteration(
                    stub, part, iteration, values))
            if (response.job_id != part_job(part) or response.partition != part["partition"] or
                    response.iteration != iteration or response.leader_term != leader_term):
                raise JobExecutionError(
                    f"resposta incompatível com job/faixa/época na iteração {iteration}"
                )
            if len(response.sums) != center_count * 5 or len(response.counts) != center_count:
                raise JobExecutionError(f"quantidade de somas inválida na partição {part['partition']}")
            partial_sums = np.asarray(response.sums, dtype=np.float64).reshape(center_count, 5)
            partial_counts = np.asarray(response.counts, dtype=np.int64)
            if (not np.isfinite(partial_sums).all() or (partial_counts < 0).any()):
                raise JobExecutionError(f"parciais inválidas na partição {part['partition']}")
            task["result"] = (partial_sums, partial_counts)
            return partial_sums, partial_counts

        results = _par(run, parts)
        sums = np.sum([result[0] for result in results], axis=0)
        counts = np.sum([result[1] for result in results], axis=0)
        if not np.isfinite(sums).all() or (counts < 0).any():
            raise JobExecutionError("agregação produziu somas ou contagens inválidas")
        centers, residual = slic_core.update_centers(sums, counts, centers)
        log(f"job {job_id}: iteração {iteration} resíduo={residual:.3f}",
            event_type="iteration_completed", job_id=job_id,
            message_id=f"iteration-{iteration}", iteration=iteration)
        if residual < 0.1:
            break

    if final_iteration < 0 or final_values is None:
        raise JobExecutionError("job terminou sem executar uma iteração")

    def get_labels(part):
        task = task_for(part, f"get_labels:{final_iteration}")
        response = invoke(
            part, task,
            lambda stub, value, timeout: stub.GetLabels(value, timeout=timeout),
            lambda _node_id: slic_pb2.JobRef(
                lamport=clock.send(), job_id=part_job(part), partition=part["partition"],
                iteration=final_iteration, leader_id=leader_id, leader_term=leader_term),
            "coletar rótulos",
            prepare=lambda stub, _node_id: restore_iteration(
                stub, part, final_iteration, final_values))
        expected_rows = part["end"] - part["start"]
        if (response.job_id != part_job(part) or response.partition != part["partition"] or
                response.iteration != final_iteration or response.leader_term != leader_term or
                response.row_start != part["start"] or response.row_end != part["end"] or
                response.width != width or
                len(response.labels) != expected_rows * width * np.dtype(np.int32).itemsize):
            raise JobExecutionError(f"rótulos inválidos na partição {part['partition']}")
        strip = np.frombuffer(response.labels, dtype=np.int32).reshape(expected_rows, width)
        # SLIC can leave a pixel without a nearby center after centers move.
        # Keep its -1 sentinel until the global connectivity pass fills it,
        # matching slic_local(); reject impossible IDs before that pass.
        if (strip < -1).any() or (strip >= center_count).any():
            raise JobExecutionError(f"índice de rótulo fora do intervalo na partição {part['partition']}")
        return part["partition"], response.row_start, strip

    returned = sorted(_par(get_labels, parts), key=lambda item: item[0])
    expected_start = 0
    for expected_partition, (partition, row_start, strip) in enumerate(returned):
        if partition != expected_partition:
            raise JobExecutionError("agregação contém partição duplicada ou ausente")
        if row_start != expected_start:
            raise JobExecutionError("agregação contém lacuna ou sobreposição entre faixas")
        expected_start += strip.shape[0]
    if not returned or expected_start != height:
        raise JobExecutionError("agregação incompleta: as faixas não cobrem a imagem")

    labels = np.concatenate([item[2] for item in returned], axis=0)
    labels = slic_core.enforce_connectivity(labels, step)
    if (labels.shape != (height, width) or (labels < 0).any() or
            not np.isfinite(labels).all()):
        raise JobExecutionError("mapa final de rótulos inválido")
    participant_ids = sorted({part["worker"] for part in parts})
    elapsed = time.perf_counter() - t0
    log(f"job {job_id}: concluído, {labels.max() + 1} superpixels em {elapsed:.2f}s; "
        f"participantes={participant_ids}", event_type="job_completed",
        job_id=job_id, message_id=request_id)
    status = (slic_pb2.JOB_RESTARTED if req.retry_after_failure
              else slic_pb2.JOB_COMPLETED)
    message = ("job reiniciado desde o início após falha da tentativa anterior"
               if req.retry_after_failure else "")
    return slic_pb2.ImageResult(
        lamport=clock.send(), ok=True, message=message, request_id=request_id,
        status=status, leader_id=leader_id, leader_term=leader_term,
        participants=participant_ids,
        width=width, height=height, labels=labels.tobytes(),
        num_superpixels=int(labels.max() + 1), elapsed=elapsed)
