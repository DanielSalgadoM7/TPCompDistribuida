from __future__ import annotations

import pytest
import yaml

from runtime_config import load_config, resolve_state_dir


def test_config_fills_defaults_and_resolves_state_relative_to_config(tmp_path):
    config_path = tmp_path / "cluster.yaml"
    config_path.write_text(yaml.safe_dump({
        "nodes": [{"id": 1, "host": "127.0.0.1", "port": 51001}],
        "timeouts": {"heartbeat_interval": 0.25},
        "state_dir": ".node-state",
    }), encoding="utf-8")

    config = load_config(config_path)
    assert config["timeouts"]["heartbeat_interval"] == 0.25
    assert config["timeouts"]["worker_rpc"] > 0
    assert config["listen_host"] == "0.0.0.0"
    assert resolve_state_dir(config) == tmp_path / ".node-state"
    assert (tmp_path / ".node-state").is_dir()


@pytest.mark.parametrize("nodes", [
    [],
    [{"id": 1, "host": "localhost", "port": 50051},
     {"id": 1, "host": "localhost", "port": 50052}],
    [{"id": 0, "host": "localhost", "port": 50051}],
    [{"id": 1, "host": "localhost", "port": 0}],
])
def test_invalid_node_topology_is_rejected(tmp_path, nodes):
    config_path = tmp_path / "invalid.yaml"
    config_path.write_text(yaml.safe_dump({"nodes": nodes}), encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(config_path)


def test_invalid_timeout_is_rejected(tmp_path):
    config_path = tmp_path / "invalid-timeout.yaml"
    config_path.write_text(yaml.safe_dump({
        "nodes": [{"id": 1, "host": "localhost", "port": 50051}],
        "timeouts": {"worker_rpc": 0},
    }), encoding="utf-8")
    with pytest.raises(ValueError, match="worker_rpc"):
        load_config(config_path)


def test_invalid_listener_address_is_rejected(tmp_path):
    config_path = tmp_path / "invalid-listener.yaml"
    config_path.write_text(yaml.safe_dump({
        "nodes": [{"id": 1, "host": "localhost", "port": 50051}],
        "listen_host": "[::]",
    }), encoding="utf-8")
    with pytest.raises(ValueError, match="listen_host"):
        load_config(config_path)
