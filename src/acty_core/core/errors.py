"""Typed exceptions for acty-core."""


class ActyError(Exception):
    """Base error for acty-core."""


class SchedulerClosed(ActyError):
    """Scheduler session is closed."""


class GroupClosed(ActyError):
    """Group is closed and cannot accept new followers."""


class CacheExpired(ActyError):
    """Cache handle expired or no longer valid."""
