"""The simulated stack must stay apart from a real one on the same machine."""

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).parents[2]


def run(*command: str) -> dict[str, Any]:
    # Settings a real deployment might leave in the shell; none may reach the simulated stack.
    hostile = {
        "COMPOSE_PROJECT_NAME": "edgeio",
        "HOST_BIND": "0.0.0.0",
        "DASHBOARD_BIND": "0.0.0.0",
        "DASHBOARD_PORT": "5173",
        "TIMESCALE_PORT": "5433",
        "POSTGRES_PASSWORD": "real-secret",
    }
    done = subprocess.run(
        command, cwd=ROOT, env=os.environ | hostile, capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    config: dict[str, Any] = json.loads(done.stdout)
    return config


@pytest.fixture(scope="module")
def sim() -> dict[str, Any]:
    return run("make", "-s", "sim-config")


def test_has_its_own_project_volumes_and_images(sim: dict[str, Any]) -> None:
    assert sim["name"] == "edgeio-sim"
    assert {v["name"] for v in sim["volumes"].values()} == {
        "edgeio-sim_kafka-data",
        "edgeio-sim_timescale-data",
    }
    ours = {name: s["image"] for name, s in sim["services"].items() if "edgeio" in s["image"]}
    assert set(ours) == {"migrate", "worker", "api", "dashboard", "simulator"}
    assert all(image.startswith("edgeio-sim/") for image in ours.values()), ours


def test_publishes_only_its_own_local_ports(sim: dict[str, Any]) -> None:
    ports = {
        (name, p["host_ip"], p["published"])
        for name, s in sim["services"].items()
        for p in s.get("ports", [])
    }
    assert ports == {
        ("dashboard", "127.0.0.1", "5174"),
        ("api", "127.0.0.1", "8001"),
        ("kafka", "127.0.0.1", "19092"),
        ("timescaledb", "127.0.0.1", "5434"),
    }


def test_kafka_does_not_send_clients_to_the_real_broker(sim: dict[str, Any]) -> None:
    advertised = sim["services"]["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"]
    assert advertised == "INTERNAL://kafka:29092,EXTERNAL://localhost:19092"


def test_the_real_stack_has_no_simulator() -> None:
    real = run("docker", "compose", "-f", "docker-compose.yml", "config", "--format", "json")
    assert "simulator" not in real["services"]


def test_does_not_pick_up_a_real_database_password(sim: dict[str, Any]) -> None:
    assert "real-secret" not in json.dumps(sim)


@pytest.mark.parametrize("target", ["up", "down", "logs", "psql", "topics"])
def test_every_stack_command_has_a_simulated_version(target: str) -> None:
    done = subprocess.run(["make", "-n", f"{target}-sim"], cwd=ROOT, capture_output=True, text=True)
    commands = done.stdout.splitlines()
    assert done.returncode == 0 and commands, done.stderr
    assert all("-p edgeio-sim " in command for command in commands), commands
