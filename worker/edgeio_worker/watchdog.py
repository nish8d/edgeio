"""Detects a consumer that is in its group but was given no partitions."""


class NoPartitionsError(Exception):
    """The worker has had nothing to consume for too long; it needs a fresh consumer."""


class AssignmentWatchdog:
    """After a broker is replaced, librdkafka can rejoin before the topic exists, be assigned
    nothing, and never ask again: no error, no readings. Only a new consumer recovers, so raise
    and let the container's restart policy start one.

    Assumes one worker per partition at most; a surplus worker would restart forever."""

    def __init__(self, timeout_seconds: float) -> None:
        self._timeout = timeout_seconds
        self._unassigned_since: float | None = None

    def check(self, has_partitions: bool, now: float) -> None:
        if has_partitions:
            self._unassigned_since = None
            return
        if self._unassigned_since is None:
            self._unassigned_since = now
        elapsed = now - self._unassigned_since
        if elapsed >= self._timeout:
            raise NoPartitionsError(f"no partitions assigned for {elapsed:.0f} s")
