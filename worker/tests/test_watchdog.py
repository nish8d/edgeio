import pytest

from edgeio_worker.watchdog import AssignmentWatchdog, NoPartitionsError


def test_raises_after_too_long_without_partitions() -> None:
    watchdog = AssignmentWatchdog(timeout_seconds=180)
    watchdog.check(has_partitions=False, now=1000)
    watchdog.check(has_partitions=False, now=1179)
    with pytest.raises(NoPartitionsError):
        watchdog.check(has_partitions=False, now=1180)


def test_getting_partitions_restarts_the_clock() -> None:
    watchdog = AssignmentWatchdog(timeout_seconds=180)
    watchdog.check(has_partitions=False, now=1000)
    watchdog.check(has_partitions=True, now=1100)
    watchdog.check(has_partitions=False, now=1200)
    watchdog.check(has_partitions=False, now=1379)


def test_time_between_checks_with_partitions_does_not_count() -> None:
    # A long database outage blocks the loop; losing partitions meanwhile isn't a stall yet.
    watchdog = AssignmentWatchdog(timeout_seconds=180)
    watchdog.check(has_partitions=True, now=1000)
    watchdog.check(has_partitions=False, now=9000)
