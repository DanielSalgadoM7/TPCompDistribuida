"""Display readiness, leadership term, and active-job count for configured nodes."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "node"))

import grpc
import slic_pb2
import slic_pb2_grpc
from runtime_config import load_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config.yaml")
    args = parser.parse_args()
    try:
        config = load_config(args.config)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    for node in config["nodes"]:
        address = f'{node["host"]}:{node["port"]}'
        channel = grpc.insecure_channel(address)
        try:
            status = slic_pb2_grpc.NodeStub(channel).Status(
                slic_pb2.StatusRequest(), timeout=config["timeouts"]["status_rpc"])
            leader = status.leader_id or "eleição pendente"
            print(f"nó={status.node_id} endereço={address} pronto={status.ready} "
                  f"líder={leader} época={status.leader_term} "
                  f"jobs_ativos={status.active_jobs}")
        except grpc.RpcError as error:
            print(f"nó={node['id']} endereço={address} indisponível={error.code().name}")
        finally:
            channel.close()


if __name__ == "__main__":
    main()
