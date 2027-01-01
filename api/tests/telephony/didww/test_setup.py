import asyncio
import json
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from loguru import logger
from sqlalchemy import delete, text, update
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from api.db import db_client
from api.db.models import (
    OrganizationModel,
    TelephonyConfigurationModel,
    TelephonyPhoneNumberModel,
    WorkflowModel,
    WorkflowRunModel,
)
from api.db.telephony_setup import TelephonySetup
from api.routes import organization
from api.services.auth.depends import ORGANIZATION_ROLE_ATTR, get_user
from api.services.telephony.providers.didww import routes
from api.services.telephony.providers.didww.client import VERSION, Client, DidwwError
from api.services.telephony.providers.didww.provider import DidwwProvider
from api.services.telephony.providers.didww.provisioning import IN, OUT, public_ip
from api.tests.telephony.didww.test_deployment import endpoint

pytestmark = pytest.mark.asyncio
KEY = "private-api-key"
SECRET = "private-password"
CONFIGS = "/organizations/telephony-configs"


def did(index):
    return {
        "id": str(uuid4()),
        "type": "dids",
        "attributes": {
            "number": str(14155550100 + index),
            "description": SECRET,
            "terminated": False,
            "blocked": False,
            "awaiting_registration": False,
        },
        "relationships": {
            "voice_in_trunk": {"data": None},
            "voice_in_trunk_group": {"data": None},
        },
    }


class Carrier:
    def __init__(self):
        self.rows = {"dids": [did(0), did(1)], IN: [], OUT: []}
        self.writes = []
        self.tokens = []
        self.denied = set()
        self.lose = None
        self.fail = {}
        self.create_error = None
        self.patch_error = None
        self.malformed = None

    def send(self, request):
        path = request.url.path
        body = json.loads(request.content) if request.content else None
        if path in self.fail:
            return httpx.Response(
                self.fail[path], json={"detail": SECRET}, headers={"Retry-After": "42"}
            )
        if path == "/token":
            assert (
                request.url.host == "auth.didww.com"
                and request.headers["Api-Key"] == KEY
            )
            scope = body["scope"]
            assert body == {
                "scope": scope,
                "aud": "api.didww.com",
                "api_version": VERSION,
            }
            self.tokens.append(scope)
            return httpx.Response(
                200,
                json={
                    **body,
                    "aud": [body["aud"]],
                    "token_type": "Bearer",
                    "access_token": "private-token-" + scope,
                    "expires_in": 900,
                },
            )
        assert request.url.host == "api.didww.com" and "Api-Key" not in request.headers
        scope = "read" if request.method == "GET" else "full"
        assert request.headers["Authorization"] == "Bearer private-token-" + scope
        _, version, kind, *rest = path.split("/")
        assert version == "v3"
        if kind in self.denied:
            return httpx.Response(403, json={"error": SECRET})
        rows = self.rows[kind]
        meta = {"api_version": VERSION}
        params = request.url.params
        if request.method == "POST":
            if isinstance(self.create_error, Exception):
                raise self.create_error
            self.writes.append(body)
            if self.create_error:
                return httpx.Response(self.create_error, json={"detail": SECRET})
            data = dict(body["data"], id=str(uuid4()))
            if kind == OUT:
                data["attributes"]["status"] = "active"
                data["attributes"]["authentication_method"]["attributes"].update(
                    username="user***", password="pwd***"
                )
            rows.append(deepcopy(data))
        elif rest:
            data = next((row for row in rows if row["id"] == rest[0]), None)
            if data is None:
                return httpx.Response(404)
            if request.method == "PATCH":
                self.writes.append(body)
                if self.patch_error:
                    return httpx.Response(self.patch_error, json={"detail": SECRET})
                if kind == OUT:
                    data["attributes"].update(body["data"]["attributes"])
                else:
                    data["relationships"].update(body["data"]["relationships"])
        else:
            if "filter[id]" in params:
                assert params["filter[did_group.features]"] == "voice_out"
                rows = [r for r in rows if r["id"] == params["filter[id]"]]
            if "filter[external_reference_id]" in params:
                rows = [
                    r
                    for r in rows
                    if r["attributes"]["external_reference_id"]
                    == params["filter[external_reference_id]"]
                ]
            size = int(params["page[size]"])
            start = (int(params.get("page[number]", 1)) - 1) * size
            data = rows[start : start + size]
            meta["total_records"] = len(rows)
            if self.malformed == "repeat" and start:
                data = rows[:1]
            elif self.malformed == "truncate":
                data = []
            elif self.malformed == "version":
                meta["api_version"] = "old"
            elif self.malformed == "links":
                return httpx.Response(
                    200,
                    json={
                        "data": data,
                        "meta": meta,
                        "links": {"next": "https://example.org/stale"},
                    },
                )
        if request.method == self.lose:
            self.lose = None
            raise httpx.ReadTimeout(SECRET)
        return httpx.Response(200, json={"data": data, "meta": meta})


@pytest.fixture
def carrier(monkeypatch):
    fake = Carrier()
    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda: original(transport=httpx.MockTransport(fake.send))
    )
    return fake


async def test_pages_tokens_and_redaction(carrier):
    carrier.rows["dids"] = [did(i) for i in range(101)]
    provider = DidwwProvider({"api_key": KEY})
    numbers = await provider.list_provider_phone_numbers()
    assert len(numbers) == 101 and numbers[0].address == "+14155550100"
    assert numbers[0].metadata == {"did_id": carrier.rows["dids"][0]["id"]}
    assert SECRET not in str(numbers)
    assert carrier.tokens == ["read"]
    async with httpx.AsyncClient() as http:
        client = Client(KEY, http)
        await client.token("read")
        client.tokens["read"] = ("expired", 0)
        await client.token("read")
        await client.token("full")
        assert carrier.tokens == ["read", "read", "read", "full"]
        for malformed in ("version", "repeat", "truncate", "links"):
            carrier.malformed = malformed
            with pytest.raises(DidwwError):
                await client.listing("dids")
        for code in (401, 403, 429, 503, 302):
            carrier.fail["/v3/dids"] = code
            with pytest.raises(DidwwError) as error:
                await client.listing("dids")
            assert SECRET not in str(error.value)
            if code == 429:
                assert "42 seconds" in str(error.value)
    assert not provider.can_handle_webhook({}, {})
    assert not provider.validate_config()
    with pytest.raises(RuntimeError):
        await provider.initiate_call()


@pytest.fixture
async def world(monkeypatch, async_session, db_session):
    org = OrganizationModel(provider_id=str(uuid4()))
    other = OrganizationModel(provider_id=str(uuid4()))
    async_session.add_all([org, other])
    await async_session.flush()
    agent = WorkflowModel(organization_id=org.id, name="Agent")
    async_session.add(agent)
    await async_session.flush()
    user = SimpleNamespace(id=1, provider_id="test", selected_organization_id=org.id)
    app = FastAPI()
    app.include_router(organization.router)
    app.include_router(routes.router)
    app.dependency_overrides[get_user] = lambda: user
    monkeypatch.setattr(organization, "capture_tenant_event", AsyncMock())
    monkeypatch.setattr(
        organization,
        "get_backend_endpoints",
        AsyncMock(return_value=("https://example.org", None)),
    )
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_IP", "8.8.8.8")
    monkeypatch.setenv("DOGRAH_DIDWW_SOURCE_IP", "8.8.4.4")
    monkeypatch.delenv("DOGRAH_DIDWW_RECEIVER_READY", raising=False)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as api:
        yield SimpleNamespace(
            api=api, user=user, org=org, other=other, agent=agent, db=db_session
        )


async def create(world, **fields):
    response = await world.api.post(
        CONFIGS, json={"name": "Test", "config": {"provider": "didww", **fields}}
    )
    assert (
        KEY not in response.text
        and SECRET not in response.text
        and "didww_setup" not in response.text
    )
    return response


async def test_manual_edit_and_invalid_keys(world, carrier):
    carrier.fail["/token"] = 401
    assert (await create(world, api_key=KEY)).status_code == 422
    assert (await create(world, api_key={"key": SECRET})).status_code == 422
    assert (await create(world, inbound_password=SECRET)).status_code == 422
    response = await create(world, inbound_user="test-user", inbound_password=SECRET)
    assert response.status_code == 200, response.text
    config = response.json()
    path = CONFIGS + "/" + str(config["id"])
    masked = config["credentials"]["inbound_password"]
    for fields, code in [
        ({}, 200),
        ({"inbound_password": masked}, 200),
        ({"inbound_password": "******old"}, 422),
        ({"inbound_user": "new-user"}, 422),
    ]:
        result = await world.api.put(
            path, json={"config": {"provider": "didww", **fields}}
        )
        assert result.status_code == code and SECRET not in result.text
    saved = await world.db.get_telephony_configuration_for_org(
        config["id"], world.org.id
    )
    assert saved.credentials["inbound_password"] == SECRET
    assert (
        await world.api.post(path + "/phone-numbers", json={"address": "+14155550199"})
    ).status_code == 200
    assert not carrier.writes


@pytest.fixture
async def account(world, carrier):
    response = await create(world, api_key=KEY)
    assert response.status_code == 200, response.text
    config = response.json()
    assert config["setup_checklist"]["ready_for_inbound"] is False
    assert config["setup_checklist"]["ready_for_outbound"] is False
    world.id = config["id"]
    world.path = CONFIGS + "/" + str(world.id)
    world.setup = f"/didww/{world.id}/setup"
    sync = await world.api.post(world.path + "/phone-numbers/sync")
    assert sync.status_code == 200, sync.text
    assert SECRET not in sync.text
    world.number = sync.json()["created"][0]["id"]
    world.other_number = sync.json()["created"][1]["id"]
    world.phone = f"{world.path}/phone-numbers/{world.number}"
    assigned = await world.api.put(
        world.phone, json={"inbound_workflow_id": world.agent.id}
    )
    assert assigned.status_code == 200, assigned.text
    assert not carrier.writes

    async def act(action, expected=200, **fields):
        result = await world.api.post(
            world.setup, json={"action": action, "number_id": world.number, **fields}
        )
        assert result.status_code == expected, result.text
        assert not any(
            secret in result.text for secret in (KEY, SECRET, "private-token", "pwd***")
        )
        return result.json()

    world.act = act
    return world


async def test_approval_is_local_explicit_scoped_and_bound_to_managed_did(
    account, carrier, monkeypatch
):
    await account.act("outbound")
    response = await account.api.put(
        account.path,
        json={
            "config": {
                "provider": "didww",
                "outbound_user": "test",
                "outbound_password": SECRET,
            }
        },
    )
    assert response.status_code == 200
    writes = len(carrier.writes)
    address = "+14155550100"
    await account.act("approve", 409, confirmation=address)
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "1")
    monkeypatch.setenv("DOGRAH_DIDWW_LOOPBACK_PORT", "5070")
    setattr(account.user, ORGANIZATION_ROLE_ATTR, "viewer")
    await account.act("approve", 403, confirmation=address)
    policy = {"destinations": ["+1415*"], "daily_seconds": 600}
    await account.act("transfer_policy", 403, transfer_policy=policy)
    setattr(account.user, ORGANIZATION_ROLE_ATTR, "owner")
    await account.act("approve", 409, confirmation="+14155550101")
    await account.act("transfer_policy", 409, transfer_policy=policy)
    await account.act("approve", 200, confirmation=address)
    saved = await account.act("transfer_policy", transfer_policy=policy)
    assert saved["status"]["transfer_policy"] == {**policy, "max_seconds": 600}
    for invalid in (
        {"destinations": []},
        {"destinations": ["+12"]},
        {"daily_seconds": 599},
        {"max_seconds": 901},
        {"daily_seconds": True},
    ):
        await account.act("transfer_policy", 422, transfer_policy={**policy, **invalid})
    assert (await account.act("transfer_policy", transfer_policy=None))["status"][
        "transfer_policy"
    ] is None
    result = (await account.api.get(CONFIGS)).json()["configurations"][0]
    assert not result["is_ready_for_outbound"]
    assert result["ready_for_outbound_test"]
    assert result["required_caller_id"] == account.number
    assert len(carrier.writes) == writes
    assert (
        await account.api.put(account.phone, json={"is_active": False})
    ).status_code == 200
    assert not (await account.api.get(CONFIGS)).json()["configurations"][0][
        "ready_for_outbound_test"
    ]


async def test_access_and_tenant_fences(account, carrier, monkeypatch):
    world = account
    setattr(world.user, ORGANIZATION_ROLE_ATTR, "viewer")
    await world.act("inbound", 403)
    assert (await world.api.get(world.setup)).status_code == 200
    setattr(world.user, ORGANIZATION_ROLE_ATTR, "owner")
    world.user.selected_organization_id = world.other.id
    await world.act("check", 404)
    world.user.selected_organization_id = world.org.id
    await world.act("outbound", 409, number_id=-1)
    result = await world.api.put(
        world.path, json={"config": {"provider": "didww", "api_key": "other"}}
    )
    assert result.status_code == 409
    key = f"didww-setup-{world.id}"
    owner = await world.db.claim_configuration_lease(
        world.org.id, key, timedelta(minutes=2)
    )
    await world.act("inbound", 409)
    await world.db.release_configuration_lease(world.org.id, key, owner)
    carrier.denied.add(OUT)
    result = await world.act("check")
    assert result["status"]["access"] == {IN: True, OUT: False, "dids": True}
    await world.act("outbound", 403)
    stale = deepcopy((await world.db.get_telephony_configuration(world.id)).credentials)
    await world.act("inbound")
    assert (
        await world.db.update_telephony_configuration(
            world.id, world.org.id, credentials=stale, expected_credentials=stale
        )
        is None
    )
    assert len(carrier.writes) == 1


async def test_selection_permits_new_runs_but_fences_edits(test_engine, monkeypatch):
    # The usual rollback-only fixture hides rows from independent connections.
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    async with sessions.begin() as seed:
        org = OrganizationModel(provider_id=str(uuid4()))
        seed.add(org)
        await seed.flush()
        agent = WorkflowModel(organization_id=org.id, name="Agent")
        config = TelephonyConfigurationModel(
            organization_id=org.id, name="Carrier", provider="didww"
        )
        phone = TelephonyPhoneNumberModel(
            organization_id=org.id,
            configuration=config,
            inbound_workflow=agent,
            address="+14155550100",
            address_normalized="+14155550100",
            address_type="phone",
        )
        seed.add(phone)

    monkeypatch.setattr(db_client, "async_session", sessions)
    action = routes.DidwwAction(action="preview", number_id=phone.id)
    try:
        async with (
            db_client.telephony_setup(
                org.id,
                config.id,
                provider="didww",
                scope=action.scope,
                number_id=action.number_id,
            ),
            sessions() as caller,
        ):
            await caller.execute(text("SET LOCAL lock_timeout = '500ms'"))
            caller.add(
                WorkflowRunModel(workflow_id=agent.id, name="Run", mode="textchat")
            )
            await caller.flush()
            with pytest.raises(DBAPIError) as error:
                await caller.execute(
                    update(WorkflowModel)
                    .where(WorkflowModel.id == agent.id)
                    .values(name="Changed")
                )
            assert error.value.orig.sqlstate == "55P03"
    finally:
        async with sessions.begin() as cleanup:
            for row in (config, agent, org):
                model = type(row)
                await cleanup.execute(delete(model).where(model.id == row.id))


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 422, 429])
async def test_rejected_create_releases_caller_id(account, carrier, status):
    carrier.create_error = status
    await account.act("outbound", 422 if status == 401 else status)
    assert (await account.api.get(account.setup)).json()["outbound_did"] is None
    carrier.create_error = None
    result = await account.act("outbound", number_id=account.other_number)
    assert result["status"]["outbound_did"] == carrier.rows["dids"][1]["id"]
    await account.act("outbound", 409)
    assert len(carrier.rows[OUT]) == 1


@pytest.mark.parametrize(
    "error", [422, httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout]
)
async def test_retry_with_corrected_receiver(account, carrier, monkeypatch, error):
    carrier.create_error = error if error == 422 else error(SECRET)
    await account.act("inbound", 422 if error == 422 else 502)
    assert not carrier.rows[IN]
    carrier.create_error = None
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_IP", "8.8.4.4")
    await account.act("inbound")
    attrs = carrier.rows[IN][0]["attributes"]["configuration"]["attributes"]
    assert attrs["host"] == "8.8.4.4"
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_IP", "8.8.8.8")
    await account.act("inbound", 409)
    assert len(carrier.rows[IN]) == 1


async def test_token_refresh_failure_before_create_allows_retry(
    account, carrier, monkeypatch
):
    token = Client.token

    async def expire_full_token(client, scope):
        if scope == "full" and scope in client.tokens:
            client.tokens.clear()
            carrier.fail["/token"] = 503
        return await token(client, scope)

    with monkeypatch.context() as patch:
        patch.setattr(Client, "token", expire_full_token)
        await account.act("outbound", 502)
    assert not carrier.writes
    carrier.fail.clear()
    await account.act("outbound", number_id=account.other_number)
    assert len(carrier.writes) == 1


async def test_server_error_keeps_pending_caller_id(account, carrier):
    carrier.create_error = 503
    result = await account.act("outbound", 502)
    assert "will not create another" in result["detail"]
    carrier.create_error = None
    status = (await account.api.get(account.setup)).json()
    assert status["outbound_did"] == carrier.rows["dids"][0]["id"]
    await account.act("outbound", 409)
    await account.act("outbound", 409, number_id=account.other_number)
    assert len(carrier.writes) == 1


@pytest.mark.parametrize("disable_phone", [True, False])
async def test_pre_send_recheck_preserves_concurrent_edits(
    account, carrier, async_session, monkeypatch, disable_phone
):
    original = TelephonySetup.lock_selection
    calls = 0

    async def edit_before_recheck(selection):
        nonlocal calls
        calls += 1
        if calls == 2:
            config = await async_session.get(TelephonyConfigurationModel, account.id)
            assert config.credentials["didww_setup"]["outbound"]["pending"]
            config.credentials = dict(
                config.credentials, inbound_user="other", inbound_password=SECRET
            )
            if disable_phone:
                phone = await async_session.get(
                    TelephonyPhoneNumberModel, account.number
                )
                phone.is_active = False
            await async_session.commit()
        return await original(selection)

    monkeypatch.setattr(TelephonySetup, "lock_selection", edit_before_recheck)
    await account.act("outbound", 409)
    assert not carrier.writes
    config = await async_session.get(TelephonyConfigurationModel, account.id)
    assert config.credentials["inbound_password"] == SECRET
    assert "outbound" not in config.credentials["didww_setup"]
    await account.act("outbound", number_id=account.other_number)
    assert len(carrier.writes) == 1


@pytest.fixture
def isolated_setup_sessions(account, db_connection, monkeypatch):
    # Give setup real transaction boundaries without rolling back fixture data.
    sessions = async_sessionmaker(
        db_connection, join_transaction_mode="create_savepoint"
    )
    monkeypatch.setattr(account.db, "async_session", sessions)


@pytest.mark.usefixtures("isolated_setup_sessions")
@pytest.mark.parametrize("cancel", [True, False])
async def test_interrupted_recheck_releases_unsent_intent(
    account, carrier, db_connection, monkeypatch, cancel
):
    original = TelephonySetup.lock_selection

    async def interrupt_recheck(selection):
        await original(selection)
        state = selection.config.credentials["didww_setup"]
        if state.get("outbound", {}).get("pending"):
            if cancel:
                raise asyncio.CancelledError
            # Abort the transaction: cleanup cannot query again until rollback.
            await db_connection.execute(text("SELECT 1 / 0"))

    with monkeypatch.context() as patch:
        patch.setattr(TelephonySetup, "lock_selection", interrupt_recheck)
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await account.act("outbound")
        else:
            await account.act("outbound", 503)

    assert not carrier.writes
    assert (await account.api.get(account.setup)).json()["outbound_did"] is None
    await account.act("outbound", number_id=account.other_number)
    assert len(carrier.writes) == 1


async def test_provision_retry_and_scoped_route(account, carrier, monkeypatch):
    act = account.act
    other = deepcopy(carrier.rows["dids"][1])
    carrier.lose = "POST"
    await act("inbound", 502)
    result = await act("inbound")
    trunk = result["status"]["inbound_id"]
    assert trunk and len(carrier.rows[IN]) == 1
    assert (await act("inbound"))["status"]["inbound_id"] == trunk
    preview = (await act("preview"))["preview"]
    assert preview["previous"] is None
    token = preview["confirmation"]
    await act("confirm", 409, confirmation=token)
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_READY", "1")
    route = carrier.rows["dids"][0]["relationships"]
    previous = {"type": IN, "id": str(uuid4())}
    carrier.rows[IN].append({**previous, "attributes": {"external_reference_id": None}})
    route["voice_in_trunk"]["data"] = previous
    await act("confirm", 409, confirmation=token)
    route["voice_in_trunk_group"]["data"] = {
        "type": "voice_in_trunk_groups",
        "id": str(uuid4()),
    }
    await act("preview", 409)
    route["voice_in_trunk_group"]["data"] = None
    assert len(carrier.writes) == 1
    carrier.rows[IN][-1]["attributes"]["external_reference_id"] = "dograh-foreign"
    await act("preview", 409)
    carrier.rows[IN][-1]["attributes"]["external_reference_id"] = None
    token = (await act("preview"))["preview"]["confirmation"]
    carrier.lose = "PATCH"
    await act("confirm", confirmation=token)
    await act("confirm", 409, confirmation=token)
    assert carrier.writes[-1] == {
        "data": {
            "type": "dids",
            "id": carrier.rows["dids"][0]["id"],
            "relationships": {"voice_in_trunk": {"data": {"type": IN, "id": trunk}}},
        }
    }
    assert carrier.rows["dids"][1] == other
    assert len(carrier.writes) == 2
    assert (await account.api.delete(account.phone)).status_code == 200
    assert len(carrier.writes) == 2


async def test_manual_transfer_limits_require_new_approval(account, monkeypatch):
    result = await account.api.put(
        account.path,
        json={
            "config": {
                "provider": "didww",
                "outbound_user": "test",
                "outbound_password": SECRET,
            }
        },
    )
    assert result.status_code == 200
    assert (
        await account.api.post(account.phone + "/set-default-caller")
    ).status_code == 200
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "1")
    monkeypatch.setenv("DOGRAH_DIDWW_LOOPBACK_PORT", "5070")
    address = "+14155550100"
    await account.act("approve", confirmation=address)
    policy = {"destinations": ["+1415*"], "daily_seconds": 600}
    for ip in ("8.8.8.8", "8.8.4.4"):
        await account.act("transfer_policy", transfer_policy=policy)
        monkeypatch.delenv("DOGRAH_DIDWW_LOOPBACK_PORT", raising=False)
        monkeypatch.setenv("DOGRAH_SIP_MODE", "public")
        monkeypatch.setenv("DOGRAH_SIP_PEER_PORT", "5060")
        monkeypatch.setenv("DOGRAH_DIDWW_OUTBOUND_READY", "1")
        monkeypatch.setenv("DOGRAH_SIP_ENDPOINTS", json.dumps([endpoint("a", ip)]))
        result = await account.act("approve", confirmation=address, egress=[ip])
        assert result["status"]["attested_number"] == address
        assert result["status"]["transfer_policy"] is None


@pytest.mark.parametrize("error", [422, 429, 503, "applied", "drift"])
async def test_egress_recovery_after_revert(account, carrier, monkeypatch, error):
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "1")
    monkeypatch.setenv("DOGRAH_SIP_MODE", "public")
    monkeypatch.setenv("DOGRAH_SIP_PEER_PORT", "5060")

    def select(ip):
        monkeypatch.setenv("DOGRAH_SIP_ENDPOINTS", json.dumps([endpoint("a", ip)]))

    old, new = "8.8.8.8", "8.8.4.4"
    select(old)
    initial = (await account.act("outbound"))["status"]
    confirm = initial["outbound_id"] + ":" + old
    select(new)
    carrier.patch_error = error if isinstance(error, int) else 503
    definite = error in (422, 429)
    await account.act(
        "sync_egress", error if definite else 409, confirmation=confirm, egress=[new]
    )
    carrier.patch_error = None
    select(old)
    status = (await account.api.get(account.setup)).json()
    assert status["pending_egress"] == (None if definite else [new])
    attrs = carrier.rows[OUT][0]["attributes"]
    if error == "drift":
        attrs["allowed_rtp_ips"] = ["1.1.1.1/32"]
        await account.act("sync_egress", 409, confirmation=confirm, egress=[old])
        assert (await account.api.get(account.setup)).json()["pending_egress"] == [new]
        assert len(carrier.writes) == 2
        return
    if error == "applied":
        attrs.update(carrier.writes[-1]["data"]["attributes"])
    result = await account.act("sync_egress", confirmation=confirm, egress=[old])
    assert result["status"]["pending_egress"] is None
    assert attrs["allowed_rtp_ips"] == [old + "/32"]
    assert len(carrier.writes) == (3 if error == "applied" else 2)


async def test_endpoint_changes_and_lost_patch(account, carrier, monkeypatch):
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "1")
    monkeypatch.setenv("DOGRAH_SIP_MODE", "public")
    monkeypatch.setenv("DOGRAH_SIP_PEER_PORT", "5060")
    endpoints = [endpoint("a", "8.8.8.8")]
    monkeypatch.setenv("DOGRAH_SIP_ENDPOINTS", json.dumps(endpoints))
    initial = (await account.act("outbound"))["status"]
    endpoints.append(endpoint("b", "8.8.4.4"))
    monkeypatch.setenv("DOGRAH_SIP_ENDPOINTS", json.dumps(endpoints))
    ips = ["8.8.4.4", "8.8.8.8"]
    confirm = initial["outbound_id"] + ":8.8.8.8"
    await account.act("sync_egress", 409, confirmation=confirm, egress=ips[:1])
    carrier.lose = "PATCH"
    updated = await account.act("sync_egress", confirmation=confirm, egress=ips)
    assert updated["status"]["previous_egress"] == ips
    assert carrier.rows[OUT][0]["attributes"]["allowed_rtp_ips"] == [
        ip + "/32" for ip in ips
    ]
    await account.act("inbound", endpoint="a")
    status = (await account.act("inbound", endpoint="b"))["status"]
    assert status["trunks"]["a"] != status["trunks"]["b"]
    assert not status["routing_enabled"]
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_READY", "1")
    live = AsyncMock(return_value={"a": {}, "b": {}})
    monkeypatch.setattr(routes.presence, "available", live)
    monkeypatch.setattr("api.tasks.arq.get_arq_redis", AsyncMock())
    for target in ("a", "b"):
        preview = (await account.act("preview", endpoint=target))["preview"]
        if target == "b":
            assert preview["previous"] == status["trunks"]["a"]
            live.return_value = {"a": {}}
            await account.act(
                "confirm", 409, endpoint=target, confirmation=preview["confirmation"]
            )
            await account.act("preview", 409, endpoint=target)
            live.return_value["b"] = {}
            preview = (await account.act("preview", endpoint=target))["preview"]
        await account.act(
            "confirm", endpoint=target, confirmation=preview["confirmation"]
        )
        assert preview["target"] == status["trunks"][target]
    before = len(carrier.writes)
    monkeypatch.setenv("DOGRAH_SIP_MODE", "isolated")
    monkeypatch.setenv("DOGRAH_SIP_ENDPOINTS", json.dumps([endpoint("a", "10.1.0.2")]))
    await account.act("inbound", 409, endpoint="a")
    assert len(carrier.writes) == before


async def test_outbound_masked_and_limited(account, carrier):
    result = await account.act("outbound")
    assert not result["status"]["outbound_credentials"]
    attrs = carrier.writes[0]["data"]["attributes"]
    assert (
        attrs["allowed_rtp_ips"]
        == attrs["authentication_method"]["attributes"]["allowed_sip_ips"]
        == ["8.8.4.4/32"]
    )
    assert (
        not attrs["allow_any_did_as_cli"]
        and attrs["on_cli_mismatch_action"] == "reject_call"
    )
    assert (await account.act("outbound"))["status"]["outbound_id"]
    duplicate = deepcopy(carrier.rows[OUT][0])
    duplicate["id"] = str(uuid4())
    carrier.rows[OUT].append(duplicate)
    await account.act("outbound", 409)
    assert len(carrier.writes) == 1


@pytest.mark.usefixtures("isolated_setup_sessions")
async def test_db_failure_after_post_keeps_intent_and_never_blindly_retries(
    account, carrier, monkeypatch
):
    commit = AsyncSession.commit
    failed = False

    async def fail_once(session):
        nonlocal failed
        if carrier.writes and not failed:
            failed = True
            raise SQLAlchemyError(SECRET)
        await commit(session)

    monkeypatch.setattr(AsyncSession, "commit", fail_once)
    await account.act("inbound", 503)
    created = carrier.rows[IN].pop()
    await account.act("inbound", 409)
    carrier.rows[IN].append(created)
    assert (await account.act("inbound"))["status"]["inbound_id"] == created["id"]
    assert len(carrier.writes) == 1


async def test_agent_or_remote_edits_block_confirmation(account, carrier, monkeypatch):
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_READY", "1")
    await account.act("inbound")
    token = (await account.act("preview"))["preview"]["confirmation"]
    cleared = await account.api.put(
        account.phone, json={"clear_inbound_workflow": True}
    )
    assert cleared.status_code == 200
    await account.act("confirm", 409, confirmation=token)
    carrier.rows[IN][0]["attributes"]["configuration"]["attributes"]["host"] = (
        "127.0.0.1"
    )
    await account.act("inbound", 409)
    assert len(carrier.writes) == 1


async def test_secrets_and_implicit_writes(account, carrier, caplog):
    logs = []
    sink = logger.add(logs.append)
    try:
        await account.act("inbound")
        auth = carrier.rows[IN][0]["attributes"]["configuration"]["attributes"]
        detail = await account.api.get(account.path)
        edited = await account.api.put(
            account.path,
            json={"config": {"provider": "didww", **detail.json()["credentials"]}},
        )
        assert edited.status_code == 200
        assert (await account.act("inbound"))["status"]["inbound_id"]
        carrier.fail["/v3/dids"] = 401
        sync = await account.api.post(account.path + "/phone-numbers/sync")
        assert sync.status_code == 502
        for secret in (
            KEY,
            SECRET,
            "private-token",
            auth["auth_password"],
            auth["auth_user"],
        ):
            assert (
                secret
                not in detail.text
                + edited.text
                + sync.text
                + caplog.text
                + "".join(logs)
            )
        assert len(carrier.writes) == 1
    finally:
        logger.remove(sink)


async def test_safety_gates(account, carrier, monkeypatch):
    for ip in ("0.0.0.0/0", "127.0.0.1", "localhost", "10.0.0.2", "224.0.0.1", None):
        assert not public_ip(ip)
    monkeypatch.setenv("DOGRAH_DIDWW_RECEIVER_IP", "127.0.0.1")
    await account.act("inbound", 409)
    carrier.rows["dids"][0]["attributes"]["awaiting_registration"] = True
    await account.act("outbound", 409)
    carrier.rows["dids"][0]["attributes"].update(
        awaiting_registration=False, number="14155550143"
    )
    await account.act("outbound", 409)
    assert not carrier.writes
