import asyncio
import multiprocessing
import time

import pytest

from killing_timeout_process_pool_async_executor_for_python import (
    ChildProcessRaised,
    KillingProcessExecutor,
)


def add(left: int, right: int) -> int:
    return left + right


def sleep_then_return(delay_s: float) -> str:
    time.sleep(delay_s)
    return "done"


def explode() -> None:
    raise RuntimeError("child boom")


def test_process_result() -> None:
    async def scenario() -> None:
        executor = KillingProcessExecutor(max_workers=1)
        assert await executor.run(2.0, add, 2, 3) == 5

    asyncio.run(scenario())


def test_timeout_kills_child() -> None:
    async def scenario() -> None:
        executor = KillingProcessExecutor(max_workers=1)
        with pytest.raises(TimeoutError):
            await executor.run(0.05, sleep_then_return, 2.0)
        assert await executor.run(2.0, add, 1, 4) == 5

    asyncio.run(scenario())


def test_cancel_kills_child() -> None:
    async def scenario() -> None:
        before_pids = {child.pid for child in multiprocessing.active_children()}
        executor = KillingProcessExecutor(max_workers=1)
        task = asyncio.create_task(executor.run(10.0, sleep_then_return, 10.0))
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.2)
        after_children = [
            child
            for child in multiprocessing.active_children()
            if child.pid not in before_pids and child.is_alive()
        ]
        assert after_children == []

    asyncio.run(scenario())


def test_child_exception_is_reported() -> None:
    async def scenario() -> None:
        executor = KillingProcessExecutor(max_workers=1)
        with pytest.raises(ChildProcessRaised) as exc_info:
            await executor.run(2.0, explode)
        assert "child boom" in str(exc_info.value)

    asyncio.run(scenario())
