"""
Fixtures shared by the tests.
"""

import asyncio

import pytest


@pytest.fixture(name="sleep_delays")
def fixture_sleep_delays(monkeypatch) -> list[float]:
    """
    Replace `asyncio.sleep()`, so that the tests do not have to wait for the reconnect interval. The delays requested
    are returned as a list instead.
    """
    delays: list[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)
        await real_sleep(0)  # Still hand over to the event loop

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    return delays
