"""Bully election with persisted leadership terms and heartbeat monitoring."""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from pathlib import Path

import grpc
import slic_pb2


class Election:
    def __init__(self, node_id, stubs, clock, log, hb_interval=2.0,
                 startup_delay=3.0, rpc_timeout=1.0, announcement_timeout=1.0,
                 election_wait=5.0, term_path=None):
        self.id = node_id
        self.stubs = {i: s for i, s in stubs.items() if i != node_id}
        self.node_ids = set(self.stubs) | {node_id}
        self.clock = clock
        self.log = log
        self.hb_interval = hb_interval
        self.startup_delay = startup_delay
        self.rpc_timeout = rpc_timeout
        self.announcement_timeout = announcement_timeout
        self.election_wait = election_wait
        self.term_path = Path(term_path) if term_path else None
        self._lock = threading.RLock()
        self._term = self._read_term()
        self.leader_id = None
        self._electing = False
        self._coord_event = threading.Event()
        self._stop = threading.Event()

    def _read_term(self):
        if self.term_path is None or not self.term_path.exists():
            return 0
        try:
            record = json.loads(self.term_path.read_text(encoding="utf-8"))
            term = record["term"]
            if not isinstance(term, int) or isinstance(term, bool) or term < 0:
                raise ValueError("term inválido")
            return term
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as error:
            raise RuntimeError(f"não foi possível ler época persistida {self.term_path}: {error}") from error

    def _persist_term_locked(self):
        if self.term_path is None:
            return
        self.term_path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=f".{self.term_path.name}.",
                                         dir=self.term_path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump({"node_id": self.id, "term": self._term}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.term_path)
        except Exception:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise

    @property
    def current_leader(self):
        with self._lock:
            return self.leader_id

    @property
    def current_term(self):
        with self._lock:
            return self._term

    def _observe_term_locked(self, term):
        if term > self._term:
            self._term = term
            self.leader_id = None
            self._persist_term_locked()
            return True
        return False

    def observe_term(self, term):
        if term < 0:
            return False
        with self._lock:
            return self._observe_term_locked(term)

    def _next_term(self):
        with self._lock:
            self._term += 1
            self.leader_id = None
            self._persist_term_locked()
            self._coord_event.clear()
            return self._term

    def _advance_campaign_if_unled(self):
        """Atomically advance a campaign unless a coordinator won the race."""
        with self._lock:
            if self.leader_id is not None:
                return None
            return self._next_term()

    def start(self):
        thread = threading.Thread(target=self._loop, name=f"election-{self.id}", daemon=True)
        thread.start()

    def stop(self):
        self._stop.set()
        self._coord_event.set()

    def _loop(self):
        if self._stop.wait(self.startup_delay):
            return
        self.start_election()
        fails = 0
        while not self._stop.wait(self.hb_interval):
            leader_id = self.current_leader
            term = self.current_term
            if leader_id is None:
                self.start_election()
                continue
            if leader_id == self.id:
                continue
            try:
                msg = slic_pb2.Ping(from_id=self.id, lamport=self.clock.send(),
                                    leader_id=leader_id, leader_term=term)
                ack = self.stubs[leader_id].Heartbeat(msg, timeout=self.rpc_timeout)
                self.clock.receive(ack.lamport)
                if ack.leader_term > self.current_term:
                    self.on_coordinator(ack.leader_id, ack.leader_term)
                elif ack.leader_id and ack.leader_id != leader_id:
                    self.on_coordinator(ack.leader_id, ack.leader_term)
                fails = 0
            except grpc.RpcError:
                with self._lock:
                    if self.leader_id != leader_id:
                        fails = 0
                        continue
                    fails += 1
                    should_elect = fails >= 2
                    if should_elect:
                        self.leader_id = None
                if should_elect:
                    self.log(f"líder {leader_id} não responde ao heartbeat -> eleição",
                             event_type="leader_failure", message_id=f"term-{term}")
                    fails = 0
                    self.start_election()

    def start_election(self):
        with self._lock:
            if self._electing or self._stop.is_set() or self.leader_id is not None:
                return
            self._electing = True
            # Increment in the same critical section as the state check so a
            # coordinator announcement cannot be cleared by a racing election.
            term = self._next_term()
        self.log(f"inicia eleição na época {term}", event_type="election_started",
                 message_id=f"term-{term}")
        try:
            while not self._stop.is_set():
                got_answer = False
                observed_newer_term = False
                # Bully campaigns query only higher-ID candidates. Probing
                # lower nodes creates term feedback loops while they are
                # waiting for this election's coordinator announcement.
                for nid in sorted(node_id for node_id in self.stubs
                                  if node_id > self.id):
                    if self._stop.is_set():
                        return
                    try:
                        msg = slic_pb2.ElectionMsg(from_id=self.id,
                                                   lamport=self.clock.send(), term=term)
                        ans = self.stubs[nid].Election(msg, timeout=self.rpc_timeout)
                        self.clock.receive(ans.lamport)
                        if ans.term > term:
                            self.observe_term(ans.term)
                            observed_newer_term = True
                        if nid > self.id and ans.alive:
                            self.log(f"nó {nid} (maior) respondeu à eleição da época {term}",
                                     event_type="election_response", message_id=f"term-{term}")
                            got_answer = True
                    except grpc.RpcError:
                        continue
                if self._coord_event.is_set():
                    return
                if observed_newer_term or self.current_term > term:
                    if got_answer:
                        # A higher-ID node has already observed a newer term.
                        # Wait for its coordinator announcement instead of
                        # racing it by immediately creating an even newer term.
                        term = self.current_term
                    else:
                        term = self._advance_campaign_if_unled()
                        if term is None:
                            return
                        self.log(f"época atualizada após consulta aos nós: {term}",
                                 event_type="election_term_advanced",
                                 message_id=f"term-{term}")
                        continue
                if not got_answer:
                    if self.current_term == term:
                        self._become_leader(term)
                    elif self.current_leader is None:
                        term = self._advance_campaign_if_unled()
                        if term is None:
                            return
                        continue
                    return
                if self._coord_event.wait(timeout=self.election_wait):
                    return
                expired_term = term
                term = self._advance_campaign_if_unled()
                if term is None:
                    return
                self.log(f"Coordinator não chegou para época {expired_term}; "
                         f"reiniciando na época {term}",
                         event_type="election_retry", message_id=f"term-{expired_term}")
        finally:
            with self._lock:
                self._electing = False

    def _become_leader(self, term):
        with self._lock:
            if term != self._term or (self.leader_id is not None and
                                      self.leader_id != self.id):
                return
            self.leader_id = self.id
            self._persist_term_locked()
        self.log(f"venceu a eleição: sou o líder na época {term}",
                 event_type="leader_elected", message_id=f"term-{term}")
        for nid, stub in self.stubs.items():
            try:
                msg = slic_pb2.CoordinatorMsg(leader_id=self.id,
                                              lamport=self.clock.send(), term=term)
                ack = stub.Coordinator(msg, timeout=self.announcement_timeout)
                self.clock.receive(ack.lamport)
            except grpc.RpcError as error:
                self.log(f"anúncio da época {term} não chegou ao nó {nid}: {error.code().name}",
                         event_type="coordinator_announcement_failure",
                         message_id=f"term-{term}")

    def on_election(self, from_id, term):
        self.observe_term(term)
        # A lower-ID candidate must not start a second campaign while a valid
        # coordinator is already known in this term.
        with self._lock:
            if from_id < self.id and self.leader_id is not None and term <= self._term:
                return
        if from_id < self.id:
            threading.Thread(target=self.start_election,
                             name=f"election-request-{self.id}", daemon=True).start()

    def on_coordinator(self, leader_id, term):
        if leader_id not in self.node_ids or term <= 0:
            self.log(f"anúncio ignorado: líder/época inválidos ({leader_id}, {term})",
                     event_type="coordinator_rejected")
            return False
        start_own_election = False
        with self._lock:
            if term < self._term:
                self.log(f"anúncio obsoleto ignorado: líder {leader_id}, época {term} < {self._term}",
                         event_type="coordinator_rejected", message_id=f"term-{term}")
                return False
            if leader_id < self.id:
                if (term == self._term and self.leader_id is not None and
                        leader_id < self.leader_id):
                    self.log(f"anúncio inferior ignorado: líder {leader_id}, época {term}",
                             event_type="coordinator_rejected", message_id=f"term-{term}")
                    return False
                # Do not start another election on every repeated heartbeat
                # from a lower-ID leader already rejected in this term.
                if term == self._term and self.leader_id == self.id:
                    return False
                self._observe_term_locked(term)
                self.leader_id = None
                start_own_election = True
            elif (term == self._term and self.leader_id is not None and
                  leader_id < self.leader_id):
                self.log(f"anúncio inferior ignorado: líder {leader_id}, época {term}",
                         event_type="coordinator_rejected", message_id=f"term-{term}")
                return False
            else:
                if term == self._term and self.leader_id == leader_id:
                    self._coord_event.set()
                    return True
                self._observe_term_locked(term)
                self.leader_id = leader_id
                self._persist_term_locked()
                self._coord_event.set()
        if start_own_election:
            self.log(f"nó vivo de ID maior rejeitou líder {leader_id}; iniciando eleição",
                     event_type="coordinator_rejected", message_id=f"term-{term}")
            threading.Thread(target=self.start_election,
                             name=f"election-higher-id-{self.id}", daemon=True).start()
            return False
        self.log(f"novo líder reconhecido: nó {leader_id}, época {term}",
                 event_type="coordinator_accepted", message_id=f"term-{term}")
        return True

    def accept_task_leader(self, leader_id, term):
        """Fence worker operations using the persisted term and elected leader."""
        if not self.on_coordinator(leader_id, term):
            return False
        return self.current_leader == leader_id and self.current_term == term
