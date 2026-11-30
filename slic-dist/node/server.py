"""gRPC node process for client submissions, worker tasks, and Bully election."""
from __future__ import annotations

import argparse
import math
import os
import threading
import time
import sys
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from pathlib import Path

import coordinator
import grpc
import numpy as np
import slic_core
import slic_pb2
import slic_pb2_grpc
from election import Election
from job_state import (RequestCapacityError, RequestConflict, RequestRegistry,
                       image_fingerprint)
from lamport import LamportClock, make_logger
from runtime_config import load_config, resolve_state_dir
import yaml

MAX_MSG = 512 * 1024 * 1024
OPTIONS = [("grpc.max_send_message_length", MAX_MSG),
           ("grpc.max_receive_message_length", MAX_MSG)]


class NodeService(slic_pb2_grpc.NodeServicer):
    def __init__(self, node_id, stubs, clock, log, election, config=None):
        self.id = node_id
        self.stubs = stubs
        self.clock = clock
        self.log = log
        self.election = election
        self.config = config or {}
        self.jobs = {}
        self.jobs_lock = threading.Lock()
        job_settings = self.config.get("jobs", {})
        self.job_ttl = float(job_settings.get("ttl_seconds", 3600.0))
        self.max_jobs = int(job_settings.get("max_entries", 64))
        self.requests = RequestRegistry(
            max_entries=int(job_settings.get("request_cache_entries", 32)),
            ttl_seconds=float(job_settings.get("request_cache_ttl", 600.0)),
            max_response_bytes=int(job_settings.get("request_cache_bytes", 67108864)))
        self._fault_lock = threading.Lock()
        self._faults = {}
        self._crashes = {}
        if os.environ.get("SLIC_ENABLE_TEST_HOOKS") == "1":
            hook = self.config.get("test_hooks", {}).get("fail_once")
            if isinstance(hook, dict) and hook.get("node_id") == node_id:
                self._faults[str(hook.get("operation", ""))] = {
                    "code": str(hook.get("code", "UNAVAILABLE")),
                    "remaining": int(hook.get("count", 1)),
                }
            crash = self.config.get("test_hooks", {}).get("crash_once")
            if isinstance(crash, dict) and crash.get("node_id") == node_id:
                self._crashes[str(crash.get("operation", ""))] = {
                    "remaining": int(crash.get("count", 1)),
                }

    def _maybe_inject_test_fault(self, operation, context):
        """One-shot RPC error injection, disabled unless tests opt in explicitly."""
        with self._fault_lock:
            fault = self._faults.get(operation)
            if fault is None or fault["remaining"] <= 0:
                return
            fault["remaining"] -= 1
            code = getattr(grpc.StatusCode, fault["code"], grpc.StatusCode.UNAVAILABLE)
        self.log(f"teste: injetando {code.name} em {operation}",
                 event_type="test_fault_injected", message_id=operation)
        context.abort(code, f"falha de teste injetada em {operation}")

    def _maybe_crash_test_process(self, operation):
        """Terminate a test-only worker at an RPC boundary to model process loss."""
        with self._fault_lock:
            crash = self._crashes.get(operation)
            if crash is None or crash["remaining"] <= 0:
                return
            crash["remaining"] -= 1
        self.log(f"teste: encerrando processo durante {operation}",
                 event_type="test_process_crash", message_id=operation)
        os._exit(86)

    def _cleanup_jobs(self):
        now = time.monotonic()
        with self.jobs_lock:
            expired = [key for key, value in self.jobs.items()
                       if now - value["updated_at"] > self.job_ttl]
            for key in expired:
                self.jobs.pop(key, None)

    def _authorize_task(self, leader_id, leader_term, context):
        if leader_id <= 0 or leader_term <= 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "leader_id e leader_term devem ser positivos")
        if not self.election.accept_task_leader(leader_id, leader_term):
            context.abort(grpc.StatusCode.ABORTED,
                          f"mensagem obsoleta de líder/época ({leader_id}, {leader_term}); "
                          f"líder atual={self.election.current_leader}, "
                          f"época atual={self.election.current_term}")

    def _worker_ack(self):
        return slic_pb2.Ack(ok=True, lamport=self.clock.send(), node_id=self.id,
                            leader_id=self.election.current_leader or 0,
                            leader_term=self.election.current_term, ready=True)

    # ---------- cliente -> líder ----------
    def SubmitImage(self, request, context):
        self.clock.receive(request.lamport)
        leader_id = self.election.current_leader
        leader_term = self.election.current_term
        request_id = request.request_id or f"compat-{time.time_ns()}-{self.id}"
        if leader_id != self.id:
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_INTERRUPTED,
                request_id=request_id, message="este nó não é o líder",
                leader_id=leader_id or 0, leader_term=leader_term)
        normalized = slic_pb2.ImageRequest()
        normalized.CopyFrom(request)
        normalized.request_id = request_id
        self.log(f"SubmitImage recebido: request={request_id}, época={leader_term}",
                 event_type="request_received", job_id=request_id,
                 message_id=request_id)

        def run():
            return coordinator.process(normalized, self.stubs, self.clock, self.log,
                                       self.election, self.config)

        timeout = context.time_remaining()
        try:
            response, duplicate = self.requests.execute(
                request_id, image_fingerprint(normalized), run, timeout=timeout)
            if duplicate:
                self.log(f"request duplicado reutilizou resultado: {request_id}",
                         event_type="request_deduplicated", job_id=request_id,
                         message_id=request_id)
            return response
        except RequestConflict as error:
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_FAILED,
                request_id=request_id, message=str(error), leader_id=self.id,
                leader_term=self.election.current_term)
        except RequestCapacityError as error:
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_FAILED,
                request_id=request_id, message=str(error), leader_id=self.id,
                leader_term=self.election.current_term)
        except FutureTimeout:
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_INTERRUPTED,
                request_id=request_id,
                message="requisição idêntica continua em processamento; aguarde ou consulte o líder",
                leader_id=self.election.current_leader or 0,
                leader_term=self.election.current_term)
        except ValueError as error:
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_FAILED,
                request_id=request_id, message=f"dados inválidos: {error}",
                leader_id=self.id, leader_term=self.election.current_term)
        except coordinator.LeadershipChanged as error:
            current_leader = self.election.current_leader or 0
            current_term = self.election.current_term
            message = (f"job interrompido por mudança/validação de época de liderança; "
                       f"líder conhecido={current_leader}, época={current_term}; "
                       "reenvie a imagem ao líder para reiniciar desde o início: "
                       f"{error}")
            self.log(message, event_type="job_interrupted", job_id=request_id,
                     message_id=request_id)
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_INTERRUPTED,
                request_id=request_id, message=message, leader_id=current_leader,
                leader_term=current_term)
        except (grpc.RpcError, RuntimeError) as error:
            reason = (f"{error.code().name}: {error.details()}"
                      if isinstance(error, grpc.RpcError) else str(error))
            current_leader = self.election.current_leader or 0
            current_term = self.election.current_term
            interrupted = current_leader != self.id or current_term != leader_term
            status = slic_pb2.JOB_INTERRUPTED if interrupted else slic_pb2.JOB_FAILED
            message = (f"job interrompido pela mudança de liderança; submeta novamente ao líder "
                       f"{current_leader} (o cálculo será reiniciado desde o início): {reason}"
                       if interrupted else f"job encerrado sem resultado: {reason}")
            self.log(message, event_type="job_interrupted" if interrupted else "job_failed",
                     job_id=request_id, message_id=request_id)
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=status,
                request_id=request_id, message=message, leader_id=current_leader,
                leader_term=current_term)
        except Exception as error:
            self.log(f"erro inesperado no job {request_id}: {type(error).__name__}: {error}",
                     event_type="job_failed", job_id=request_id, message_id=request_id)
            return slic_pb2.ImageResult(
                lamport=self.clock.send(), ok=False, status=slic_pb2.JOB_FAILED,
                request_id=request_id,
                message=f"erro interno durante o processamento ({type(error).__name__})",
                leader_id=self.id, leader_term=self.election.current_term)

    # ---------- líder -> worker ----------
    def LoadStrip(self, request, context):
        self.clock.receive(request.lamport)
        self._maybe_crash_test_process("load_strip")
        self._maybe_inject_test_fault("load_strip", context)
        if not request.job_id:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "job_id não pode ser vazio")
        if (request.width <= 0 or request.row_start < 0 or
                request.row_end <= request.row_start or request.partition < 0):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "limites da faixa, partição ou largura inválidos")
        expected = ((request.row_end - request.row_start) * request.width * 3 *
                    np.dtype(np.float32).itemsize)
        if len(request.lab_data) != expected:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "tamanho de lab_data incompatível com a faixa")
        lab = np.frombuffer(request.lab_data, dtype=np.float32).reshape(
            request.row_end - request.row_start, request.width, 3)
        if not np.isfinite(lab).all():
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "lab_data deve conter valores finitos")
        self._authorize_task(request.leader_id, request.leader_term, context)
        self._cleanup_jobs()
        now = time.monotonic()
        with self.jobs_lock:
            previous = self.jobs.get(request.job_id)
            if previous is not None:
                same_meta = (previous["g0"] == request.row_start and
                             previous["partition"] == request.partition and
                             previous["leader_id"] == request.leader_id and
                             previous["leader_term"] == request.leader_term)
                if (same_meta and previous["lab"] is not None and
                        previous["lab"].shape == lab.shape and
                        np.array_equal(previous["lab"], lab)):
                    previous["last_ts"] = max(previous["last_ts"], request.lamport)
                    previous["updated_at"] = now
                    return self._worker_ack()
                context.abort(grpc.StatusCode.ALREADY_EXISTS,
                              "job_id já existe com faixa ou época diferente")
            completed = [key for key, value in self.jobs.items()
                         if value["label_result"] is not None]
            while len(self.jobs) >= self.max_jobs and completed:
                self.jobs.pop(completed.pop(0), None)
            if len(self.jobs) >= self.max_jobs:
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED,
                              "limite de jobs ativos do worker atingido")
            self.jobs[request.job_id] = {
                "lab": lab, "g0": request.row_start, "partition": request.partition,
                "leader_id": request.leader_id, "leader_term": request.leader_term,
                "labels": None, "last_ts": request.lamport, "last_it": -1,
                "results": {}, "lock": threading.RLock(), "label_result": None,
                "updated_at": now,
            }
        self.log(f"LoadStrip: partição={request.partition}, linhas "
                 f"{request.row_start}-{request.row_end}, época={request.leader_term}",
                 event_type="strip_loaded", job_id=request.job_id,
                 message_id=f"partition-{request.partition}")
        return self._worker_ack()

    def _job_for(self, request, context):
        with self.jobs_lock:
            job = self.jobs.get(request.job_id)
        if job is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "job/faixa não existe neste worker")
        if (job["partition"] != request.partition or
                job["leader_id"] != request.leader_id or
                job["leader_term"] != request.leader_term):
            context.abort(grpc.StatusCode.ABORTED,
                          "metadados da partição ou época não correspondem ao job carregado")
        return job

    def RunIteration(self, request, context):
        self.clock.receive(request.lamport)
        self._maybe_crash_test_process("run_iteration")
        self._maybe_inject_test_fault("run_iteration", context)
        self._authorize_task(request.leader_id, request.leader_term, context)
        job = self._job_for(request, context)
        if (request.iteration < 0 or not request.values or len(request.values) % 5 or
                not np.isfinite(request.values).all()):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "centros ou iteração inválidos")
        if (request.step <= 0 or not math.isfinite(request.step) or
                not math.isfinite(request.compactness) or request.compactness < 0):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "step/compactness inválidos")
        with job["lock"]:
            cached = job["results"].get(request.iteration)
            signature = (tuple(request.values), request.step, request.compactness)
            if cached is not None:
                if cached[0] != signature:
                    context.abort(grpc.StatusCode.ALREADY_EXISTS,
                                  "iteração repetida com dados diferentes")
                return slic_pb2.PartialSums(
                    lamport=self.clock.send(), iteration=request.iteration,
                    sums=cached[1], counts=cached[2], job_id=request.job_id,
                    partition=request.partition, leader_term=request.leader_term)
            if request.iteration <= job["last_it"] or request.lamport <= job["last_ts"]:
                self.log(f"mensagem obsoleta rejeitada: L={request.lamport}, "
                         f"última={job['last_ts']}, iteração={request.iteration}",
                         event_type="stale_message_rejected", job_id=request.job_id,
                         message_id=f"iteration-{request.iteration}")
                context.abort(grpc.StatusCode.ABORTED, "mensagem de iteração obsoleta")
            if (job["last_it"] >= 0 and
                    request.iteration != job["last_it"] + 1):
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "iterações devem ser processadas em sequência")
            if job["lab"] is None:
                context.abort(grpc.StatusCode.NOT_FOUND,
                              "estado volátil do worker foi perdido")
            try:
                centers = np.asarray(request.values, dtype=np.float32).reshape(-1, 5)
                labels = slic_core.assign(job["lab"], job["g0"], centers,
                                          request.step, request.compactness)
                sums, counts = slic_core.accumulate(job["lab"], job["g0"],
                                                    labels, len(centers))
            except Exception as error:
                self.log(f"falha ao processar iteração: {type(error).__name__}: {error}",
                         event_type="task_failed", job_id=request.job_id,
                         message_id=f"iteration-{request.iteration}")
                context.abort(grpc.StatusCode.INTERNAL,
                              "falha interna ao processar faixa")
            job["last_ts"] = request.lamport
            job["last_it"] = request.iteration
            job["updated_at"] = time.monotonic()
            job["labels"] = labels
            cached = (signature, tuple(sums.ravel().tolist()), tuple(counts.tolist()))
            job["results"] = {request.iteration: cached}
            self.log(f"RunIteration {request.iteration} concluída",
                     event_type="task_completed", job_id=request.job_id,
                     message_id=f"iteration-{request.iteration}",
                     iteration=request.iteration)
            return slic_pb2.PartialSums(
                lamport=self.clock.send(), iteration=request.iteration,
                sums=cached[1], counts=cached[2], job_id=request.job_id,
                partition=request.partition, leader_term=request.leader_term)

    def GetLabels(self, request, context):
        self.clock.receive(request.lamport)
        self._maybe_crash_test_process("get_labels")
        self._maybe_inject_test_fault("get_labels", context)
        self._authorize_task(request.leader_id, request.leader_term, context)
        job = self._job_for(request, context)
        with job["lock"]:
            if job["label_result"] is not None:
                result = job["label_result"]
                if request.iteration != result[4]:
                    context.abort(grpc.StatusCode.ABORTED,
                                  "requisição de rótulos pertence a iteração obsoleta")
                job["updated_at"] = time.monotonic()
                return slic_pb2.LabelStrip(
                    lamport=self.clock.send(), row_start=result[0], row_end=result[1],
                    width=result[2], labels=result[3], job_id=request.job_id,
                    partition=request.partition, iteration=result[4],
                    leader_id=request.leader_id, leader_term=request.leader_term)
            if request.lamport <= job["last_ts"]:
                context.abort(grpc.StatusCode.ABORTED,
                              "requisição de rótulos obsoleta")
            if request.iteration != job["last_it"]:
                context.abort(grpc.StatusCode.ABORTED,
                              "rótulos solicitados para iteração que não está concluída")
            if job["labels"] is None:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "rótulos ainda não estão disponíveis")
            labels = job["labels"]
            row_end = job["g0"] + labels.shape[0]
            job["label_result"] = (job["g0"], row_end, labels.shape[1],
                                   labels.tobytes(), request.iteration)
            job["last_ts"] = request.lamport
            job["updated_at"] = time.monotonic()
            job["lab"] = None
            job["labels"] = None
            job["results"].clear()
            self.log("GetLabels: enviando rótulos", event_type="labels_returned",
                     job_id=request.job_id,
                     message_id=f"partition-{request.partition}",
                     iteration=request.iteration)
            return slic_pb2.LabelStrip(
                lamport=self.clock.send(), row_start=job["g0"], row_end=row_end,
                width=labels.shape[1], labels=job["label_result"][3],
                job_id=request.job_id, partition=request.partition,
                iteration=request.iteration, leader_id=request.leader_id,
                leader_term=request.leader_term)

    # ---------- election, heartbeat, status ----------
    def Election(self, request, context):
        self.clock.receive(request.lamport)
        if request.term < 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "term não pode ser negativo")
        self.election.on_election(request.from_id, request.term)
        self.log(f"Election recebido do nó {request.from_id}, época={request.term}",
                 event_type="election_message", message_id=f"term-{request.term}")
        return slic_pb2.ElectionAnswer(
            alive=True, lamport=self.clock.send(),
            leader_id=self.election.current_leader or 0,
            term=self.election.current_term)

    def Coordinator(self, request, context):
        self.clock.receive(request.lamport)
        accepted = self.election.on_coordinator(request.leader_id, request.term)
        return slic_pb2.Ack(ok=accepted, lamport=self.clock.send(), node_id=self.id,
                            leader_id=self.election.current_leader or 0,
                            leader_term=self.election.current_term, ready=True)

    def Heartbeat(self, request, context):
        self.clock.receive(request.lamport)
        if request.leader_id > 0 and request.leader_term > 0:
            self.election.accept_task_leader(request.leader_id, request.leader_term)
        self._cleanup_jobs()
        return self._worker_ack()

    def Status(self, request, context):
        return slic_pb2.NodeStatus(
            node_id=self.id, leader_id=self.election.current_leader or 0,
            leader_term=self.election.current_term, ready=True,
            active_jobs=len(self.jobs) + self.requests.active_count)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--config", default="config.yaml")
    args = parser.parse_args()
    try:
        cfg = load_config(args.config)
    except (OSError, ValueError, yaml.YAMLError) as error:
        parser.error(str(error))
    addrs = {node["id"]: f'{node["host"]}:{node["port"]}' for node in cfg["nodes"]}
    if args.id not in addrs:
        parser.error(f"ID {args.id} não está definido na configuração")
    port = next(node["port"] for node in cfg["nodes"] if node["id"] == args.id)

    clock = LamportClock()
    log = make_logger(args.id, clock)
    channels = {node_id: grpc.insecure_channel(address, options=OPTIONS)
                for node_id, address in addrs.items()}
    stubs = {node_id: slic_pb2_grpc.NodeStub(channel)
             for node_id, channel in channels.items()}
    state_dir = resolve_state_dir(cfg)
    timeouts = cfg["timeouts"]
    election = Election(
        args.id, stubs, clock, log,
        hb_interval=timeouts["heartbeat_interval"],
        startup_delay=timeouts["startup_delay"],
        rpc_timeout=timeouts["heartbeat_rpc"],
        announcement_timeout=timeouts["election_announcement"],
        election_wait=timeouts["election_wait"],
        term_path=state_dir / f"term_node_{args.id}.json")
    log.term_provider = lambda: election.current_term

    server = grpc.server(
        ThreadPoolExecutor(max_workers=int(cfg["server"]["max_rpc_workers"])),
        options=OPTIONS)
    slic_pb2_grpc.add_NodeServicer_to_server(
        NodeService(args.id, stubs, clock, log, election, cfg), server)
    listen_host = cfg["listen_host"]
    if server.add_insecure_port(f"{listen_host}:{port}") == 0:
        for channel in channels.values():
            channel.close()
        raise RuntimeError(f"não foi possível abrir a porta {port}")
    try:
        server.start()
    except Exception:
        for channel in channels.values():
            channel.close()
        raise
    log(f"nó {args.id} escutando na porta {port}", event_type="node_ready")
    election.start()
    try:
        if os.environ.get("SLIC_TEST_SHUTDOWN") == "1":
            for command in sys.stdin:
                if command.strip() == "__SLIC_TEST_SHUTDOWN__":
                    break
        else:
            while True:
                time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        election.stop()
        server.stop(0).wait()
        for channel in channels.values():
            channel.close()


if __name__ == "__main__":
    main()
