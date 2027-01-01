"""Private synthetic deployment; no external calls or cloud credentials."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.db import db_client
from api.services.sip_runtime.config import deployment
from api.services.telephony.providers.didww import calls
from api.services.telephony.providers.didww.setup import approval_key


def endpoint(id, address):
    return {
        "id": id,
        "node": id,
        "address": address,
        "media": address,
        "egress": address,
        "port": 5060,
    }


def isolated():
    return {
        "DOGRAH_SIP_ENABLED": "1",
        "DOGRAH_SIP_MODE": "isolated",
        "DOGRAH_SIP_ENDPOINTS": json.dumps(
            [endpoint("a", "10.1.0.2"), endpoint("b", "10.1.0.3")]
        ),
        "DOGRAH_SIP_NODE": "a",
        "DOGRAH_SIP_BIND": "10.1.0.2",
        "DOGRAH_SIP_PEER": "10.1.0.4",
        "DOGRAH_SIP_PEER_PORT": "5060",
        "DOGRAH_SIP_MEDIA_SOURCES": "10.1.0.4/32",
        "DOGRAH_SIP_SIGNAL_SOURCES": "10.1.0.4/32",
    }


def test_only_confirmed_receiver_loads_managed_credentials():
    config = deployment(isolated())
    a, b = config.endpoints
    state = {
        "receivers": {
            e.id: {
                "id": e.id,
                "ip": e.address,
                "verified": True,
                "user": e.id,
                "password": "test",
            }
            for e in config.endpoints
        }
    }
    account = SimpleNamespace(
        id=1, organization_id=2, credentials={"didww_setup": state}
    )
    number = SimpleNamespace(id=3, address_normalized="+14155550100")
    candidates = [(account, number, SimpleNamespace(id=4))]
    assert not list(calls.inbound_routes(candidates, a))
    receipt = {"target": "a", "number": 3}
    state["receipts"] = {number.address_normalized: receipt}
    assert next(calls.inbound_routes(candidates, a))[0].login == "a"
    assert not list(calls.inbound_routes(candidates, b))
    receipt["target"] = "b"
    assert not list(calls.inbound_routes(candidates, a))
    assert next(calls.inbound_routes(candidates, b))[0].login == "b"
    account.credentials.update(inbound_user="manual", inbound_password="override")
    route = next(calls.inbound_routes(candidates, b))[0]
    assert (route.login, route.password) == ("manual", "override")
    assert not list(calls.inbound_routes(candidates, a))
    number.id = 5
    assert not list(calls.inbound_routes(candidates, b))


async def test_invalid_sip_settings_fail_startup_without_leaking_input(monkeypatch):
    from api.app import app, lifespan

    monkeypatch.setenv("DOGRAH_SIP_MODE", "public")
    monkeypatch.setenv("DOGRAH_SIP_ENDPOINTS", "sensitive-invalid-input")
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "0")
    assert not deployment().endpoints
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "1")
    with pytest.raises(RuntimeError, match="DOGRAH_SIP_ENDPOINTS") as error:
        async with lifespan(app):
            pytest.fail("invalid deployment started")
    assert "sensitive" not in str(error.value)


def test_modes(monkeypatch):
    assert not deployment({}).outbound
    assert (
        deployment(
            {"DOGRAH_SIP_ENABLED": "1", "DOGRAH_DIDWW_LOOPBACK_PORT": "5090"}
        ).port
        == 5090
    )
    env = isolated()
    config = deployment(env)
    assert config.inbound and config.outbound
    assert config.worker(env)[0].id == "a"
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    local = approval_key({}, "test")
    env.update(
        DOGRAH_SIP_MODE="public",
        DOGRAH_SIP_ENDPOINTS=json.dumps([endpoint("a", "8.8.8.8")]),
    )
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    assert not deployment().inbound and not deployment().outbound
    assert local != approval_key({}, "test")
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_READY", "1")
    assert deployment().inbound and not deployment().outbound
    monkeypatch.setenv("DOGRAH_DIDWW_OUTBOUND_READY", "1")
    assert deployment().outbound


@pytest.mark.parametrize(
    "key,value",
    [
        ("MODE", "public"),
        ("MODE", "unknown"),
        ("BIND", "0.0.0.0"),
        ("NODE", "missing"),
        ("SIGNAL_SOURCES", "0.0.0.0/0"),
        ("MEDIA_SOURCES", "8.8.8.8/32"),
        ("MEDIA_SOURCES", ""),
        ("PEER", "10.1.0.5"),
        ("PEER_PORT", "0"),
        ("CAPACITY", "10"),
        ("RTP_START", "20001"),
        ("RTP_END", "20003"),
        ("ENDPOINTS", json.dumps([endpoint("a", "10.1.0.2")] * 2)),
    ],
)
def test_bad_network(key, value):
    env = isolated()
    env["DOGRAH_SIP_" + key] = value
    with pytest.raises(ValueError):
        deployment(env).worker(env)


@pytest.mark.parametrize("loss", ["stop", "helper"])
async def test_no_claim_after_hold_race(monkeypatch, loss):
    ready = asyncio.Event()
    ready.set()
    worker = SimpleNamespace(ready=ready)
    manager = calls.Manager(worker, 5070)

    async def request(op, key):
        if loss == "stop":
            manager.stop.set()
        else:
            ready.clear()
        return True

    worker.request = AsyncMock(side_effect=request)
    monkeypatch.setattr(db_client, "sip_waiting", AsyncMock(return_value=True))
    monkeypatch.setattr(db_client, "claim_sip", AsyncMock())
    assert not await manager.place()
    db_client.claim_sip.assert_not_awaited()
    if loss == "stop":
        assert worker.request.await_args.args[0] == "release"


async def test_endpoint_fencing_and_maintenance():
    from dataclasses import replace
    from uuid import uuid4

    from api.services.telephony.providers.didww import presence
    from api.tasks.arq import get_arq_redis

    redis = await get_arq_redis()
    config = deployment(isolated())
    endpoint = replace(config.endpoints[0], id=uuid4().hex)
    config = replace(config, endpoints=(endpoint,))
    key = presence.key(config, endpoint)
    try:
        assert await presence.renew(redis, config, endpoint, "one", 2, False) == 1
        assert await presence.renew(redis, config, endpoint, "two", 2, False) == 0
        assert 0 < await redis.ttl(key) <= presence.TTL
        live = await presence.available(redis, config)
        assert live[endpoint.id]["owner"] == "one"
        assert not await presence.available(redis, replace(config, outbound=False))
        await redis.set(key + ":drain", "1")
        assert not await presence.available(redis, config)
        assert await presence.renew(redis, config, endpoint, "one", 2, False) == 2
        await redis.delete(key, key + ":drain")
        assert await presence.renew(redis, config, endpoint, "two", 2, False) == 1
        assert not await presence.renew(redis, config, endpoint, "one", 2, False)
    finally:
        await redis.delete(key, key + ":drain")


async def test_drain_preserves_active_call(monkeypatch):
    ready = asyncio.Event()
    ready.set()
    worker = SimpleNamespace(ready=ready, incoming=asyncio.Event().wait)
    manager = calls.Manager(worker, 5070, endpoint=object(), drain=5)
    manager.heartbeat = AsyncMock()
    monkeypatch.setattr(calls, "beat", lambda _: None)
    stop = asyncio.Event()
    stop.set()

    async def active():
        await asyncio.sleep(0.1)
        assert not manager.stopping

    manager.spawn(active())
    task = next(iter(manager.tasks))
    await manager.serve(stop)
    assert task.done() and not task.cancelled() and manager.stopping
