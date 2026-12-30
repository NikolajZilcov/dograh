"""Offline failures must not stop unrelated SIP calls."""

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.db import db_client
from api.services.sip_runtime.worker import Call, Settings
from api.services.telephony.providers.didww import calls


async def test_bad_password_cannot_poison_route_snapshot(monkeypatch):
    workflow = SimpleNamespace(id=1)
    number = SimpleNamespace(id=2, address_normalized="+14155550100")

    def candidate(password):
        config = SimpleNamespace(
            id=3,
            organization_id=4,
            credentials={"inbound_user": "local", "inbound_password": password},
        )
        return config, number, workflow

    malformed = candidate("local")
    malformed[0].credentials["didww_setup"] = {"inbound": None}
    candidates = [malformed, candidate("ø" * 129), candidate("ø" * 128)]
    monkeypatch.setattr(db_client, "sip_routes", AsyncMock(return_value=candidates))
    manager = calls.Manager(AsyncMock(), 5070)
    await manager.refresh()
    routes = list(manager.routes.values())
    assert len(routes) == 1 and routes[0].password == "ø" * 128
    manager.worker.refresh.assert_awaited_once_with(routes)


@pytest.mark.parametrize("stop_signal", [True, None])
async def test_control_retries_then_stops_on_cancel_or_ownership_loss(
    monkeypatch, stop_signal
):
    worker = AsyncMock()
    manager = calls.Manager(worker, 5070)
    call = Call(worker, "out", "a", "1001")
    poll = AsyncMock(side_effect=[ConnectionError, False, stop_signal])
    monkeypatch.setattr(db_client, "sip_control", poll)
    async with asyncio.timeout(2):
        await manager.watch(call, "key", calls.cutoff() - 15000)
    assert poll.await_count == 3
    assert [c.kwargs["renew"] for c in poll.await_args_list] == [True, True, False]
    assert [c.args[0] for c in worker.send.await_args_list] == ["alive", "hangup"]


async def test_control_outage_cannot_extend_last_successful_cutoff(monkeypatch):
    worker = AsyncMock()
    manager = calls.Manager(worker, 5070)
    call = Call(worker, "out", "a", "1001")

    async def stalled(*args, **kwargs):
        await asyncio.Event().wait()

    monkeypatch.setattr(db_client, "sip_control", stalled)
    until = calls.cutoff() - 19850
    async with asyncio.timeout(1):
        await manager.watch(call, "key", until)
    assert time.time() * 1000 >= until - 1
    worker.send.assert_awaited_once_with("hangup", "out")


async def test_polling_recovers_before_real_helper_loss(monkeypatch):
    ready = asyncio.Event()
    ready.set()
    worker = SimpleNamespace(
        ready=ready, settings=Settings(), incoming=asyncio.Event().wait
    )
    manager = calls.Manager(worker, 5070)
    manager.refresh = AsyncMock(side_effect=[ValueError, None])
    redis = AsyncMock()
    redis.set.side_effect = [ConnectionError, True, True, True, True, True]
    monkeypatch.setattr(calls, "get_arq_redis", AsyncMock(return_value=redis))

    async def claim(*args):
        if poll.await_count == 1:
            raise TimeoutError
        if manager.refresh.await_count == 2:
            ready.clear()

    poll = AsyncMock(side_effect=claim)
    monkeypatch.setattr(db_client, "claim_sip", poll)
    stopped = []

    async def live():
        while not manager.stopping:
            await asyncio.sleep(0.02)
        stopped.append(ready.is_set())

    manager.spawn(live())
    async with asyncio.timeout(5):
        with pytest.raises(ConnectionError, match="helper lost"):
            await manager.serve(asyncio.Event())
    assert stopped == [False]
    assert manager.refresh.await_count == 2
    assert redis.set.await_count > poll.await_count >= 2
