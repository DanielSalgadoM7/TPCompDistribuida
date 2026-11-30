"""Defaults and validation shared by node processes and the client."""
from __future__ import annotations

from copy import deepcopy
from pathlib import Path

import yaml


DEFAULT_CONFIG = {
    "timeouts": {
        "startup_delay": 3.0,
        "heartbeat_interval": 2.0,
        "heartbeat_rpc": 1.0,
        "election_rpc": 1.0,
        "election_announcement": 1.0,
        "election_wait": 5.0,
        "worker_rpc": 30.0,
        "client_submit": 180.0,
        "status_rpc": 1.0,
    },
    "retry": {
        "max_attempts": 3,
        "backoff_base": 0.05,
        "backoff_max": 0.5,
        "jitter": 0.02,
        "worker_cooldown": 0.5,
        "client_max_attempts": 30,
        "client_backoff_base": 0.2,
        "client_backoff_max": 1.0,
    },
    "jobs": {
        "ttl_seconds": 3600.0,
        "max_entries": 64,
        "request_cache_ttl": 600.0,
        "request_cache_entries": 32,
        "request_cache_bytes": 67108864,
    },
    "server": {"max_rpc_workers": 16},
    "listen_host": "0.0.0.0",
    "state_dir": ".state",
}


def load_config(path: str | Path) -> dict:
    """Load the YAML topology and fill optional runtime settings with defaults."""
    config_path = Path(path).resolve()
    with config_path.open(encoding="utf-8") as stream:
        raw = yaml.safe_load(stream)
    if not isinstance(raw, dict):
        raise ValueError("configuração YAML deve ser um objeto")
    nodes = raw.get("nodes")
    if not isinstance(nodes, list) or not nodes:
        raise ValueError("configuração deve conter uma lista não vazia em 'nodes'")

    config = deepcopy(DEFAULT_CONFIG)
    for section in ("timeouts", "retry", "jobs", "server"):
        override = raw.get(section, {})
        if not isinstance(override, dict):
            raise ValueError(f"'{section}' deve ser um objeto de configuração")
        config[section].update(override)
    config["nodes"] = nodes
    config["listen_host"] = raw.get("listen_host", config["listen_host"])
    config["state_dir"] = raw.get("state_dir", config["state_dir"])
    config["test_hooks"] = raw.get("test_hooks", {})
    config["config_path"] = config_path

    ids = [node.get("id") for node in nodes if isinstance(node, dict)]
    if (len(ids) != len(nodes) or
            any(not isinstance(node_id, int) or isinstance(node_id, bool) or node_id <= 0
                for node_id in ids) or len(ids) != len(set(ids))):
        raise ValueError("cada nó deve ter um ID inteiro positivo e único")
    for node in nodes:
        if (not isinstance(node.get("host"), str) or not node["host"] or
                not isinstance(node.get("port"), int) or isinstance(node.get("port"), bool) or
                not 1 <= node["port"] <= 65535):
            raise ValueError("cada nó deve ter host e porta entre 1 e 65535")
    if (not isinstance(config["listen_host"], str) or not config["listen_host"] or
            ":" in config["listen_host"]):
        raise ValueError("'listen_host' deve ser um endereço IPv4 ou nome de interface")
    for section in ("timeouts", "retry", "jobs", "server"):
        for key, value in config[section].items():
            allow_zero = section == "retry" and key == "jitter"
            if (isinstance(value, bool) or not isinstance(value, (int, float)) or
                    value < 0 or (value == 0 and not allow_zero)):
                raise ValueError(f"{section}.{key} deve ser positivo"
                                 f"{' ou zero' if allow_zero else ''}")
    if not isinstance(config["test_hooks"], dict):
        raise ValueError("'test_hooks' deve ser um objeto")
    return config


def resolve_state_dir(config: dict) -> Path:
    """Resolve persistent node metadata beside the selected config by default."""
    state_dir = Path(config["state_dir"])
    if not state_dir.is_absolute():
        state_dir = Path(config["config_path"]).parent / state_dir
    state_dir.mkdir(parents=True, exist_ok=True)
    return state_dir
