"""In-process asynchronous execution primitives."""
from __future__ import annotations

import asyncio
import math
import random
from dataclasses import dataclass
from collections.abc import Awaitable, Callable
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Bounded exponential backoff; attempts includes the initial call."""

    attempts: int = 3
    initial_delay: float = 0.25
    max_delay: float = 10.0
    multiplier: float = 2.0
    jitter: float = 0.1
    exceptions: tuple[type[Exception], ...] = (Exception,)

    def __post_init__(self) -> None:
        if isinstance(self.attempts, bool) or not isinstance(self.attempts, int) or self.attempts < 1:
            raise ValueError("attempts must be a positive integer")
        for name in ("initial_delay", "max_delay", "multiplier", "jitter"):
            if not math.isfinite(getattr(self, name)):
                raise ValueError(f"{name} must be finite")
        if not 0 <= self.initial_delay <= self.max_delay:
            raise ValueError("require 0 <= initial_delay <= max_delay")
        if self.multiplier < 1 or not 0 <= self.jitter <= 1:
            raise ValueError("require multiplier >= 1 and jitter between 0 and 1")
        if not isinstance(self.exceptions, tuple) or not self.exceptions or not all(
            isinstance(e, type) and issubclass(e, Exception) for e in self.exceptions
        ):
            raise ValueError("exceptions must be a nonempty tuple of Exception types")


async def retry(
    operation: Callable[P, Awaitable[T]],
    /,
    *args: P.args,
    policy: RetryPolicy = RetryPolicy(),
    **kwargs: P.kwargs,
) -> T:
    """Retry a callable, propagating cancellation and the final error."""
    delay = policy.initial_delay
    for attempt in range(policy.attempts):
        try:
            return await operation(*args, **kwargs)
        except policy.exceptions:
            if attempt + 1 == policy.attempts:
                raise
            wait = min(policy.max_delay, delay * random.uniform(1 - policy.jitter, 1 + policy.jitter))
            await asyncio.sleep(wait)
            delay = min(policy.max_delay, delay * policy.multiplier)
    raise AssertionError("unreachable")


class Scheduler:
    """Manage delayed and immediate tasks with bounded concurrent execution.

    Tasks are kept in memory and must be awaited to observe their results.
    Use as an async context manager, or explicitly call close().
    """

    def __init__(self, concurrency: int = 4) -> None:
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
            raise ValueError("concurrency must be a positive integer")
        self._slots = asyncio.Semaphore(concurrency)
        self._tasks: set[asyncio.Task] = set()
        self._closed = False

    def submit(
        self,
        operation: Callable[P, Awaitable[T]],
        /,
        *args: P.args,
        delay: float = 0,
        policy: RetryPolicy | None = None,
        **kwargs: P.kwargs,
    ) -> asyncio.Task[T]:
        """Schedule a callable and return its asyncio task handle."""
        if self._closed:
            raise RuntimeError("scheduler is closed")
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("delay must be finite and nonnegative")
        loop = asyncio.get_running_loop()

        async def run() -> T:
            if delay:
                await asyncio.sleep(delay)

            async def execute() -> T:
                async with self._slots:
                    return await operation(*args, **kwargs)

            if policy is None:
                return await execute()
            return await retry(execute, policy=policy)

        task = loop.create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def close(self, *, cancel: bool = False) -> None:
        """Stop accepting tasks and wait for pending work; optionally cancel."""
        self._closed = True
        pending = self._tasks.copy()
        if cancel:
            for task in pending:
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    async def __aenter__(self) -> Scheduler:
        if self._closed:
            raise RuntimeError("scheduler is closed")
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close(cancel=exc_type is not None)
