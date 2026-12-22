import json
import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from edgeio_contracts.samples import sample_payload, set_path
from edgeio_worker.config import WorkerSettings
from edgeio_worker.consumer import run


def create_topics(bootstrap: str, partitions: int = 3) -> tuple[str, str]:
    suffix = uuid.uuid4().hex[:8]
    topic, dlq = f"device.health.{suffix}", f"device.health.dlq.{suffix}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics([NewTopic(topic, partitions, 1), NewTopic(dlq, 1, 1)])
    for future in futures.values():
        future.result(timeout=30)
    return topic, dlq


def wait_for(condition: Callable[[], bool], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.5)
    raise AssertionError("condition not met in time")


def read_topic(bootstrap: str, topic: str, expected: int, timeout: float) -> list[Any]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"reader-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    messages: list[Any] = []
    deadline = time.monotonic() + timeout
    while len(messages) < expected and time.monotonic() < deadline:
        msg = consumer.poll(0.5)
        if msg is not None and msg.error() is None:
            messages.append(msg)
    consumer.close()
    return messages


def count_readings(conn: psycopg.Connection) -> int:
    row = conn.execute("SELECT count(*) FROM health_readings").fetchone()
    return int(row[0]) if row else 0


def test_valid_reports_are_stored_and_invalid_ones_dead_lettered(
    kafka_bootstrap: str, database_url: str, conn: psycopg.Connection
) -> None:
    topic, dlq = create_topics(kafka_bootstrap)
    now = datetime.now(UTC).replace(microsecond=0)
    reports = [
        json.dumps(
            set_path(sample_payload(), "timestamp", (now - timedelta(minutes=5 * i)).isoformat())
        ).encode()
        for i in (2, 1, 0)
    ]
    producer = Producer({"bootstrap.servers": kafka_bootstrap})
    for value in reports:
        producer.produce(topic, key=b"100.101.12.7", value=value)
    producer.produce(topic, key=b"bad-device", value=b"{not json")
    producer.produce(topic, key=b"100.101.12.7", value=reports[-1])  # redelivered duplicate
    assert producer.flush(10) == 0

    settings = WorkerSettings(
        kafka_bootstrap=kafka_bootstrap,
        kafka_topic=topic,
        kafka_dlq_topic=dlq,
        kafka_group_id=f"worker-{uuid.uuid4()}",
        database_url=database_url,
        poll_timeout_seconds=0.2,
        sweep_interval_seconds=3600,
    )
    stop = threading.Event()
    worker = threading.Thread(target=run, args=(settings, stop), daemon=True)
    worker.start()
    try:
        wait_for(lambda: count_readings(conn) == 3, timeout=60)
        dead = read_topic(kafka_bootstrap, dlq, expected=1, timeout=30)
    finally:
        stop.set()
        worker.join(timeout=30)

    assert not worker.is_alive()
    assert count_readings(conn) == 3
    assert len(dead) == 1
    assert dead[0].value() == b"{not json"
    assert dict(dead[0].headers())["error_stage"] == b"decode"
    status = conn.execute("SELECT status, last_seen FROM devices").fetchone()
    assert status == ("warning", now)  # sample has 1 stopped container → warning


def test_report_failing_in_the_database_is_dead_lettered_and_worker_keeps_going(
    kafka_bootstrap: str, database_url: str, conn: psycopg.Connection
) -> None:
    # A DB-side failure that no contract check can predict (stands in for any DataError etc.).
    conn.execute(
        "CREATE OR REPLACE FUNCTION reject_poison() RETURNS trigger LANGUAGE plpgsql AS $$ "
        "BEGIN IF NEW.hostname = 'poison' THEN RAISE EXCEPTION 'poison row'; END IF; "
        "RETURN NEW; END $$"
    )
    conn.execute(
        "CREATE TRIGGER reject_poison BEFORE INSERT ON health_readings "
        "FOR EACH ROW EXECUTE FUNCTION reject_poison()"
    )
    topic, dlq = create_topics(kafka_bootstrap)
    now = datetime.now(UTC).replace(microsecond=0)
    good = set_path(sample_payload(), "timestamp", now.isoformat())
    poison = set_path(sample_payload(), "timestamp", now.isoformat())
    set_path(poison, "device_id", "100.64.0.9")
    set_path(poison, "system.hostname", "poison")
    poison_bytes = json.dumps(poison).encode()

    producer = Producer({"bootstrap.servers": kafka_bootstrap})
    producer.produce(topic, key=b"100.64.0.9", value=poison_bytes)
    producer.produce(topic, key=b"100.101.12.7", value=json.dumps(good).encode())
    assert producer.flush(10) == 0

    settings = WorkerSettings(
        kafka_bootstrap=kafka_bootstrap,
        kafka_topic=topic,
        kafka_dlq_topic=dlq,
        kafka_group_id=f"worker-{uuid.uuid4()}",
        database_url=database_url,
        poll_timeout_seconds=0.2,
        sweep_interval_seconds=3600,
    )
    stop = threading.Event()
    worker = threading.Thread(target=run, args=(settings, stop), daemon=True)
    worker.start()
    try:
        wait_for(lambda: count_readings(conn) == 1, timeout=60)
        dead = read_topic(kafka_bootstrap, dlq, expected=1, timeout=30)
        assert worker.is_alive()
    finally:
        stop.set()
        worker.join(timeout=30)
        conn.execute("DROP TRIGGER IF EXISTS reject_poison ON health_readings")

    assert len(dead) == 1
    assert dead[0].value() == poison_bytes
    headers = dict(dead[0].headers())
    assert headers["error_stage"] == b"store"
    assert b"poison row" in headers["error"]


def test_sweeper_flags_a_silent_device_once_the_worker_has_caught_up(
    kafka_bootstrap: str, database_url: str, conn: psycopg.Connection
) -> None:
    topic, dlq = create_topics(kafka_bootstrap)
    stale = (datetime.now(UTC) - timedelta(minutes=30)).replace(microsecond=0)
    producer = Producer({"bootstrap.servers": kafka_bootstrap})
    payload = set_path(sample_payload(), "timestamp", stale.isoformat())
    producer.produce(topic, key=b"100.101.12.7", value=json.dumps(payload).encode())
    assert producer.flush(10) == 0

    settings = WorkerSettings(
        kafka_bootstrap=kafka_bootstrap,
        kafka_topic=topic,
        kafka_dlq_topic=dlq,
        kafka_group_id=f"worker-{uuid.uuid4()}",
        database_url=database_url,
        poll_timeout_seconds=0.2,
        sweep_interval_seconds=1,
    )
    stop = threading.Event()
    worker = threading.Thread(target=run, args=(settings, stop), daemon=True)
    worker.start()

    def offline() -> bool:
        row = conn.execute("SELECT status FROM devices").fetchone()
        return row == ("offline",)

    try:
        wait_for(offline, timeout=60)
    finally:
        stop.set()
        worker.join(timeout=30)
    rules = conn.execute("SELECT rule FROM alerts WHERE resolved_at IS NULL").fetchall()
    assert ("offline",) in rules


def test_worker_without_partitions_stops_so_it_can_be_restarted(
    kafka_bootstrap: str, database_url: str
) -> None:
    # Two workers share a one-partition topic, so one of them holds nothing. That is the state a
    # worker is stuck in when it rejoins a replaced broker before the topic exists again.
    topic, dlq = create_topics(kafka_bootstrap, partitions=1)
    settings = WorkerSettings(
        kafka_bootstrap=kafka_bootstrap,
        kafka_topic=topic,
        kafka_dlq_topic=dlq,
        kafka_group_id=f"worker-{uuid.uuid4()}",
        database_url=database_url,
        poll_timeout_seconds=0.2,
        sweep_interval_seconds=3600,
        unassigned_timeout_seconds=10,
    )
    stop = threading.Event()
    errors: list[Exception] = []

    def work() -> None:
        try:
            run(settings, stop)
        except Exception as exc:
            errors.append(exc)

    workers = [threading.Thread(target=work, daemon=True) for _ in range(2)]
    for worker in workers:
        worker.start()
    try:
        wait_for(lambda: bool(errors), timeout=40)
        assert sum(worker.is_alive() for worker in workers) == 1  # the other keeps consuming
    finally:
        stop.set()
        for worker in workers:
            worker.join(timeout=30)
    assert [type(error).__name__ for error in errors] == ["NoPartitionsError"]
