"""Demonstra o descarte de mensagens obsoletas pelo relógio de Lamport.

Uso: com o nó 1 rodando (python node/server.py --id 1), execute: python test_stale.py
"""
import sys
import uuid

sys.path.insert(0, "node")

import grpc
import numpy as np
import slic_pb2
import slic_pb2_grpc
import yaml

with open("config.yaml") as f:
    cfg = yaml.safe_load(f)
node = cfg["nodes"][0]
channel = grpc.insecure_channel(f'{node["host"]}:{node["port"]}')
stub = slic_pb2_grpc.NodeStub(channel)
status = stub.Status(slic_pb2.StatusRequest(), timeout=5)
if status.leader_id <= 0 or status.leader_term <= 0:
    raise RuntimeError("nenhum líder/época foi eleito; aguarde a inicialização do cluster")

# job de brinquedo: faixa 10x20 pixels, 1 centro
job_id = f"teste-{uuid.uuid4().hex}"
lab = np.random.rand(10, 20, 3).astype(np.float32)
stub.LoadStrip(slic_pb2.Strip(
    lamport=10, job_id=job_id, row_start=0, row_end=10, width=20,
    lab_data=lab.tobytes(), partition=0, leader_id=status.leader_id,
    leader_term=status.leader_term), timeout=5)


def enviar(ts, it):
    msg = slic_pb2.Centers(lamport=ts, job_id=job_id, iteration=it,
                           values=[0.5, 0.5, 0.5, 10, 5], step=10, compactness=10,
                           partition=0, leader_id=status.leader_id,
                           leader_term=status.leader_term)
    try:
        stub.RunIteration(msg, timeout=5)
        print(f"L={ts:>3} iteração {it}: ACEITA")
    except grpc.RpcError as e:
        print(f"L={ts:>3} iteração {it}: REJEITADA ({e.code().name}: {e.details()})")


enviar(20, 0)   # normal
enviar(30, 1)   # normal
enviar(25, 2)   # timestamp antigo (atrasada/duplicada) -> deve ser rejeitada
enviar(40, 0)   # iteração antiga -> deve ser rejeitada
enviar(50, 2)   # normal
channel.close()
