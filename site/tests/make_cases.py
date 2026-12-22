"""Print the results the page's JavaScript must reproduce, taken from the real worker code.

uv run python site/tests/make_cases.py > site/tests/cases.json
"""

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from edgeio_contracts.samples import sample_report
from edgeio_contracts.validation import ContractError, validate_report
from edgeio_simulator.config import SimulatorSettings
from edgeio_simulator.malformed import MALFORMATIONS, malform
from edgeio_worker.config import WorkerSettings
from edgeio_worker.rules import (
    OFFLINE_RULE,
    THRESHOLD_RULES,
    Severity,
    apply_actions,
    device_status,
    evaluate,
)
from edgeio_worker.transform import to_row

NOW = datetime(2026, 10, 6, 9, 50, tzinfo=UTC)
NORMAL: dict[str, Any] = {"temp": 55, "disk": 50, "ram": 50, "loss": 0, "stopped": 0}
PATHS = {
    "temp": "system.cpu_temperature_c",
    "disk": "disk.root_usage_percent",
    "ram": "system.ram_usage_percent",
    "loss": "network.packet_loss_percent",
    "stopped": "containers.stopped",
}
FIELD_FOR_RULE = {
    "cpu_temp_high": "temp",
    "disk_usage_high": "disk",
    "ram_usage_high": "ram",
    "packet_loss_high": "loss",
    "containers_stopped": "stopped",
}
RUNNING = {"docker": "running", "edge_streamer": "running", "postgresql": "running"}


def sequence(
    name: str, changes: list[dict[str, Any]], opened: Mapping[str, Severity] | None = None
) -> dict[str, Any]:
    alerts = dict(opened or {})
    steps = []
    for change in changes:
        values = {**NORMAL, **{k: v for k, v in change.items() if k in PATHS}}
        services = {**RUNNING, **change.get("services", {})}
        report = sample_report(
            {**{PATHS[k]: v for k, v in values.items()}, "services": services},
        )
        actions = evaluate(to_row(report, None), report.services, alerts)
        alerts = apply_actions(alerts, actions)
        steps.append(
            {
                "reading": {**values, "services": services},
                "actions": [
                    {
                        "kind": a.kind,
                        "rule": a.rule,
                        "severity": a.severity,
                        "value": a.value,
                        "message": a.message,
                    }
                    for a in actions
                ],
                "status": device_status(alerts),
            }
        )
    return {"name": name, "open": dict(opened or {}), "steps": steps}


def threshold_sequences() -> list[dict[str, Any]]:
    result = []
    for rule in THRESHOLD_RULES:
        field = FIELD_FOR_RULE[rule.name]
        assert rule.warning is not None
        values = [rule.warning, rule.warning + 1]
        if rule.critical is not None:
            values += [rule.critical, rule.critical + 1]
        if rule.clear_at < rule.warning:
            values.append((rule.warning + rule.clear_at) / 2)
        values.append(rule.clear_at)
        result.append(sequence(rule.name, [{field: v} for v in values]))
    return result


def bad_messages() -> list[dict[str, str]]:
    result = []
    for kind in MALFORMATIONS:
        try:
            validate_report(malform(sample_report(), kind), NOW)
        except ContractError as exc:
            result.append({"kind": kind, "stage": exc.stage, "error": exc.message})
        else:
            raise AssertionError(f"{kind} was accepted")
    return result


def main() -> None:
    failed = {"edge_streamer": "failed"}
    cases = {
        "sequences": [
            *threshold_sequences(),
            sequence(
                "service_down",
                [
                    {"services": failed},
                    {"services": {**failed, "docker": "stopped"}},
                    {"services": {}},
                ],
            ),
            sequence("back from offline", [{}], {OFFLINE_RULE: "critical"}),
            sequence(
                "heat and a failed service",
                [{"temp": 91, "services": failed}, {"temp": 60, "services": failed}],
            ),
        ],
        "bad": bad_messages(),
        "timing": {
            "report_every": SimulatorSettings.model_fields["sim_interval_seconds"].default,
            "offline_after": WorkerSettings.model_fields["offline_after_seconds"].default,
            "sweep_every": WorkerSettings.model_fields["sweep_interval_seconds"].default,
        },
    }
    print(json.dumps(cases, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
