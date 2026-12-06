"""
Helper functions shared by the tests.
"""

import asyncio
from collections.abc import Awaitable, Coroutine
from typing import Any

import pytest

# No test takes anywhere near this long. It only stops a broken test from blocking forever.
TEST_TIMEOUT = 5


async def run_until(worker: Coroutine[Any, Any, None], condition: Awaitable[Any]) -> None:
    """
    Run a worker, that never returns on its own, until the condition is met. Then cancel the worker like the shutdown of
    the logger does.

    Parameters
    ----------
    worker: Coroutine
        The producer or consumer to run.
    condition: Awaitable
        The worker is cancelled as soon as this is done.
    """
    worker_task = asyncio.ensure_future(worker)
    condition_task = asyncio.ensure_future(condition)
    await asyncio.wait({worker_task, condition_task}, timeout=TEST_TIMEOUT, return_when=asyncio.FIRST_COMPLETED)
    try:
        if worker_task.done():
            worker_task.result()  # Raises the error, that stopped the worker
            pytest.fail("The worker returned, although it must run forever.")
        assert condition_task.done(), "The worker did not get its work done in time."
    finally:
        condition_task.cancel()
        worker_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker_task
