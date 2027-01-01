"""Fenced native call lifecycle with PostgreSQL and offline peers."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import delete, update

from api.db import db_client
from api.db.models import (
    CampaignModel,
    OrganizationModel,
    QueuedRunModel,
    SipCallAttemptModel,
    TelephonyConfigurationModel,
    TelephonyPhoneNumberModel,
    WorkflowModel,
    WorkflowRunModel,
)
from api.db.workflow_run_client import DuplicateInboundCall
from api.services.sip_runtime.worker import Route, Settings, Worker, executable
from api.services.telephony import inbound_call, status_processor
from api.services.telephony.base import (
    CallInitiationUncertainError,
    CallNotSubmittedError,
)
from api.services.telephony.factory import get_telephony_provider_by_id
from api.services.telephony.outbound_call import OutboundAttempt
from api.services.telephony.providers.didww import calls
from api.services.telephony.providers.didww.outcomes import report, status_for
from api.services.telephony.providers.didww.setup import approval_key
from api.tests.test_campaign_call_dispatcher import campaign_data as campaign_data  # noqa: PLC0414
from api.tests.test_campaign_call_dispatcher import sessions as sessions  # noqa: PLC0414

CLI = "+14155550100"
TO = "+14155550101"


async def local_config(sessions, org, workflow_id):
    credentials = {
        "outbound_user": "alice",
        "outbound_password": "out",
        "inbound_user": "bob",
        "inbound_password": "in",
        "didww_setup": {},
    }
    async with sessions.begin() as s:
        cfg = TelephonyConfigurationModel(
            organization_id=org, name="local", provider="didww", credentials=credentials
        )
        number = TelephonyPhoneNumberModel(
            organization_id=org,
            configuration=cfg,
            inbound_workflow_id=workflow_id,
            address=CLI,
            address_normalized=CLI,
            address_type="phone",
        )
        s.add(number)
        await s.flush()
        cfg.credentials = {
            **credentials,
            "didww_setup": {
                "approval": {
                    "number_id": number.id,
                    "address": CLI,
                    "key": approval_key(credentials, CLI),
                }
            },
        }
    return cfg, number


@pytest.fixture
async def world(sessions, campaign_data, monkeypatch):
    org = campaign_data.org.id
    campaign = campaign_data.campaign
    contact = campaign_data.rows[0]
    cfg, number = await local_config(sessions, org, campaign.workflow_id)
    async with sessions.begin() as s:
        await s.execute(
            update(CampaignModel)
            .where(CampaignModel.id == campaign.id)
            .values(telephony_configuration_id=cfg.id)
        )
        await s.execute(
            update(QueuedRunModel)
            .where(QueuedRunModel.id == contact.id)
            .values(state="processing")
        )
    monkeypatch.setenv("DOGRAH_SIP_ENABLED", "1")
    monkeypatch.setenv("DOGRAH_DIDWW_LOOPBACK_PORT", "5070")
    redis = AsyncMock()
    redis.get.return_value = b"2"
    monkeypatch.setattr("api.tasks.arq.get_arq_redis", AsyncMock(return_value=redis))
    release = AsyncMock()
    enqueue = AsyncMock()
    monkeypatch.setattr(
        status_processor.campaign_call_dispatcher, "release_call_slot", release
    )
    monkeypatch.setattr(status_processor, "enqueue_job", enqueue)
    monkeypatch.setattr(status_processor, "notify_campaign_call_completed", AsyncMock())
    provider = await get_telephony_provider_by_id(cfg.id, org)
    assert provider.from_numbers == [CLI] and provider.validate_config()
    attempt = OutboundAttempt()
    run = await db_client.create_workflow_run(
        "test",
        campaign.workflow_id,
        "didww",
        user_id=campaign.created_by,
        organization_id=org,
        initial_context={"called_number": TO, "telephony_configuration_id": cfg.id},
        outbound_attempt_digest=attempt.digest,
        recoverable_voice=True,
    )

    async def place(**kwargs):
        return await attempt.place(
            provider,
            workflow_run_id=run.id,
            organization_id=org,
            to_number=kwargs.pop("to_number", TO),
            **kwargs,
        )

    try:
        yield SimpleNamespace(
            org=org,
            cfg=cfg.id,
            run=run.id,
            place=place,
            provider=provider,
            redis=redis,
            release=release,
            enqueue=enqueue,
            campaign=campaign,
            contact=contact,
            number=number.id,
        )
    finally:
        async with sessions.begin() as s:
            await s.execute(
                delete(WorkflowRunModel).where(
                    WorkflowRunModel.workflow_id == campaign.workflow_id
                )
            )


async def submit_for(org, workflow, user, cfg, campaign=None, contact=None):
    attempt = OutboundAttempt()
    run = await db_client.create_workflow_run(
        "additional",
        workflow,
        "didww",
        user_id=user,
        organization_id=org,
        campaign_id=campaign,
        queued_run_id=contact,
        initial_context={"called_number": TO, "telephony_configuration_id": cfg},
        outbound_attempt_digest=attempt.digest,
    )
    provider = await get_telephony_provider_by_id(cfg, org)
    return await attempt.place(
        provider, workflow_run_id=run.id, organization_id=org, to_number=TO
    )


@pytest.mark.parametrize("lock_config", [True, False])
async def test_locked_setup_skips_entire_workspace(world, sessions, lock_config):
    w = world
    first = (await w.place()).call_id
    async with sessions.begin() as s:
        org = OrganizationModel(provider_id=uuid4().hex)
        s.add(org)
        await s.flush()
        workflow = WorkflowModel(
            name="second", user_id=w.campaign.created_by, organization_id=org.id
        )
        s.add(workflow)
        await s.flush()
    try:
        cfg, _ = await local_config(sessions, org.id, workflow.id)
        second = await submit_for(org.id, workflow.id, workflow.user_id, cfg.id)
        async with sessions.begin() as s, asyncio.timeout(2):
            if lock_config:
                await s.get(TelephonyConfigurationModel, w.cfg, with_for_update=True)
            else:
                await s.get(TelephonyPhoneNumberModel, w.number, with_for_update=True)
            claim = await db_client.claim_sip("b", "didww", calls.outbound_route)
            assert claim[0] == second.call_id
            assert not await db_client.claim_sip("a", "didww", calls.outbound_route)
        claim = await db_client.claim_sip("a", "didww", calls.outbound_route)
        assert claim[0] == first
    finally:
        async with sessions.begin() as s:
            await s.execute(
                delete(WorkflowRunModel).where(
                    WorkflowRunModel.workflow_id == workflow.id
                )
            )
            await s.execute(
                delete(TelephonyConfigurationModel).where(
                    TelephonyConfigurationModel.organization_id == org.id
                )
            )
            await s.execute(
                delete(WorkflowModel).where(WorkflowModel.id == workflow.id)
            )
            await s.execute(
                delete(OrganizationModel).where(OrganizationModel.id == org.id)
            )


@pytest.mark.parametrize("lookup", ["get", "mget"])
async def test_cancel_during_presence_lookup(world, monkeypatch, lookup):
    from api.services.telephony.outbound_call import PlacementCancelled
    from api.tests.telephony.didww.test_deployment import isolated

    if lookup == "mget":
        monkeypatch.delenv("DOGRAH_DIDWW_LOOPBACK_PORT")
        for key, value in isolated().items():
            monkeypatch.setenv(key, value)
    getattr(world.redis, lookup).side_effect = asyncio.CancelledError
    monkeypatch.setattr(db_client, "submit_sip", AsyncMock())
    with pytest.raises(PlacementCancelled):
        await world.place()
    db_client.submit_sip.assert_not_awaited()


async def test_cancel_during_definite_deferral(world, monkeypatch):
    from api.db.sip_attempt_client import SipAdmissionDeferred
    from api.services.telephony.outbound_call import PlacementCancelled

    submitting = asyncio.Event()
    release = asyncio.Event()

    async def defer(*args):
        submitting.set()
        await release.wait()
        raise SipAdmissionDeferred

    monkeypatch.setattr(db_client, "submit_sip", defer)
    placing = asyncio.create_task(world.place())
    await asyncio.wait_for(submitting.wait(), 2)
    placing.cancel()
    release.set()
    with pytest.raises(PlacementCancelled):
        await placing


async def test_burst_reserves_queued_and_live_capacity(world):
    w = world
    w.redis.get.return_value = b"1"

    async def additional():
        return await submit_for(
            w.org, w.campaign.workflow_id, w.campaign.created_by, w.cfg
        )

    results = await asyncio.gather(w.place(), additional(), return_exceptions=True)
    assert sum(isinstance(r, CallNotSubmittedError) for r in results) == 1
    assert await db_client.claim_sip("a", "didww", calls.outbound_route)
    with pytest.raises(CallNotSubmittedError):
        await additional()


@pytest.mark.parametrize("stage", ["before", "paused", "expired", "invalid"])
async def test_undialed_contact_deferral(world, sessions, stage):
    w = world
    async with sessions.begin() as s:
        run = await s.get(WorkflowRunModel, w.run)
        run.campaign_id = w.campaign.id
        run.queued_run_id = w.contact.id
        if stage == "before":
            (await s.get(CampaignModel, w.campaign.id)).state = "paused"
    if stage == "before":
        with pytest.raises(CallNotSubmittedError):
            await w.place()
        return
    key = (await w.place()).call_id
    if stage != "paused":
        assert await db_client.mark_campaign_run_dispatched(
            w.contact.id, w.run, w.campaign.id, w.org
        )
    async with sessions.begin() as s:
        if stage == "paused":
            (await s.get(CampaignModel, w.campaign.id)).state = "paused"
        else:
            row = await s.get(SipCallAttemptModel, key)
            row.dial_before = datetime.now(UTC) - timedelta(minutes=1)
            if stage == "invalid":
                (await s.get(QueuedRunModel, w.contact.id)).state = "failed"
    await db_client.recover_sip()
    assert not await db_client.claim_sip("a", "didww", calls.outbound_route)
    assert await report(key)
    assert not await report(key)
    w.release.assert_awaited_once()
    async with sessions.begin() as s:
        contact = await s.get(QueuedRunModel, w.contact.id)
        if stage == "invalid":
            assert contact.state == "failed"
            return
        assert contact.state == "queued"
        campaign = await s.get(CampaignModel, w.campaign.id)
        assert campaign.processed_rows == 0
        campaign.state = "running"
        contact.state = "processing"
    w.enqueue.assert_not_awaited()
    assert not await db_client.mark_campaign_run_dispatched(
        w.contact.id, w.run, w.campaign.id, w.org
    )
    await submit_for(
        w.org, campaign.workflow_id, campaign.created_by, w.cfg, campaign.id, contact.id
    )
    assert await db_client.claim_sip("b", "didww", calls.outbound_route)


async def test_other_deployment_cannot_consume_or_retire_queued_call(world):
    key = (await world.place()).call_id
    incompatible = "didww-out-" + "0" * 32 + "-"
    assert not await db_client.sip_waiting(incompatible)
    assert not await db_client.claim_sip(
        "other", "didww", calls.outbound_route, incompatible
    )
    assert await db_client.sip_waiting("didww-out-") == key
    claim = await db_client.claim_sip(
        "owner", "didww", calls.outbound_route, "didww-out-"
    )
    assert claim[0] == key


async def test_stop_after_claim_defers_before_dial_write(world, sessions):
    w = world
    async with sessions.begin() as s:
        run = await s.get(WorkflowRunModel, w.run)
        run.campaign_id = w.campaign.id
        run.queued_run_id = w.contact.id
    key = (await w.place()).call_id
    worker = AsyncMock()
    worker.ready = asyncio.Event()
    worker.ready.set()
    manager = calls.Manager(worker, 5070)
    claim = await db_client.claim_sip(manager.owner, "didww", calls.outbound_route)
    assert claim[0] == key
    manager.stop.set()
    await manager.outgoing(claim, calls.cutoff(), "out-hold")
    worker.start_dial.assert_not_awaited()
    worker.request.assert_awaited_once_with("release", "out-hold")
    w.release.assert_awaited_once()
    async with sessions.begin() as s:
        assert (await s.get(QueuedRunModel, w.contact.id)).state == "queued"
        assert (await s.get(SipCallAttemptModel, key)).end_reason == "deferred"


async def test_single_dial_and_report_under_contention(world, monkeypatch):
    w = world
    for kwargs in (
        {"from_number": TO},
        {"to_number": "123"},
        {"to_number": TO + "@elsewhere"},
    ):
        with pytest.raises(ValueError):
            await w.place(**kwargs)
    w.redis.get.return_value = None
    with pytest.raises(CallNotSubmittedError):
        await w.place()
    w.redis.get.return_value = b"2"
    original = db_client.submit_sip

    async def lost(*args):
        await original(*args)
        raise ConnectionError

    monkeypatch.setattr(db_client, "submit_sip", lost)
    key = (await w.place()).call_id
    with pytest.raises(ValueError):
        await w.place()
    claims = await asyncio.gather(
        *(db_client.claim_sip(o, "didww", calls.outbound_route) for o in ("a", "b"))
    )
    assert sum(c is not None for c in claims) == 1
    owner = "a" if claims[0] else "b"
    assert not await db_client.cancel_sip(key, w.org + 1, w.cfg)
    assert not await db_client.cancel_sip(key, w.org, w.cfg + 1)
    assert await db_client.sip_attempt(key, w.org + 1, w.cfg) is None
    assert await db_client.sip_control(key, "old", renew=True) is None
    assert await db_client.sip_control(key, owner, renew=True) is False
    assert not await db_client.end_sip(key, "old", "failed")
    assert await db_client.end_sip(key, owner, "failed", 603)
    assert not await db_client.end_sip(key, owner, "busy", 486)
    assert sum(await asyncio.gather(report(key), report(key))) == 1
    assert await w.provider.call_has_ended(key)
    w.release.assert_awaited_once_with(w.run)
    w.enqueue.assert_awaited_once()
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert run.gathered_context["telephony_sip_code"] == "603"
    assert run.gathered_context["call_disposition"] == "failed"
    assert await db_client.get_workflow_run(w.run, organization_id=w.org + 1) is None


@pytest.mark.parametrize("connected", [False, True])
async def test_terminal_replay_preserves_pending_webhook(world, sessions, connected):
    w = world
    key = (await w.place()).call_id
    assert await db_client.claim_sip("a", "didww", calls.outbound_route)
    if connected:
        assert await db_client.connect_sip(key, "a", "local")
    assert await db_client.end_sip(key, "a", "remote" if connected else "failed")
    w.enqueue.side_effect = ConnectionError
    assert await report(key)
    async with sessions.begin() as s:
        row = await s.get(SipCallAttemptModel, key)
        row.reported_at = None
        row.report_after = datetime.now(UTC) - timedelta(minutes=1)
    assert await report(key)
    w.enqueue.assert_awaited_once()
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert run.is_completed
    assert run.gathered_context["call_disposition"] == (
        "agent_not_started" if connected else "failed"
    )
    assert run.extra["workflow_completion"]["status"] == "pending"
    claim = await db_client.claim_workflow_completion(w.run, w.org, "one")
    assert claim["integrations_only"]
    assert not await db_client.claim_workflow_completion(w.run, w.org, "two")


async def test_connected_loss_respects_pipeline_then_recovers(
    world, sessions, monkeypatch
):
    from api.tasks import voice_recovery

    w = world
    key = (await w.place()).call_id
    assert await db_client.claim_sip("a", "didww", calls.outbound_route)
    assert await db_client.connect_sip(key, "a", "local")
    deadline = datetime.now(UTC) - timedelta(minutes=1)
    async with sessions.begin() as s:
        run = await s.get(WorkflowRunModel, w.run)
        run.state = "running"
        run.voice_recovery_at = deadline
        run.gathered_context = {**run.gathered_context, "call_tags": ["user_speech"]}
    assert await db_client.end_sip(key, "a", "owner-lost")
    assert await report(key)
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert not run.is_completed and run.logs["terminal_call"]["connected"]
    assert "call_disposition" not in run.gathered_context
    monkeypatch.setattr(
        voice_recovery.rate_limiter, "has_workflow_slot", AsyncMock(return_value=False)
    )
    monkeypatch.setattr("api.tasks.arq.enqueue_job", w.enqueue)
    assert await voice_recovery._recover(w.run, w.org, deadline)
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert run.is_completed and run.gathered_context["call_disposition"] == "error"
    assert run.gathered_context["call_tags"] == ["user_speech"]
    w.enqueue.assert_awaited_once()
    w.release.assert_awaited_once()


async def test_uncertain_commit_is_not_resubmitted(world, monkeypatch):
    submit = AsyncMock(side_effect=ConnectionError)
    monkeypatch.setattr(db_client, "submit_sip", submit)
    with pytest.raises(CallInitiationUncertainError):
        await world.place()
    submit.assert_awaited_once()


@pytest.mark.parametrize("stage", ["queued", "dialing", "connected", "ended"])
async def test_orphan_never_redials(world, sessions, stage):
    w = world
    key = (await w.place()).call_id
    if stage != "queued":
        assert await db_client.claim_sip("a", "didww", calls.outbound_route)
    if stage == "connected":
        assert await db_client.connect_sip(key, "a", "local")
    if stage == "ended":
        assert await db_client.end_sip(key, "a", "busy", 486)
        assert await db_client.claim_sip_report(key)
    past = datetime.now(UTC) - timedelta(minutes=1)
    async with sessions.begin() as s:
        await s.execute(
            update(SipCallAttemptModel)
            .where(SipCallAttemptModel.id == key)
            .values(dial_before=past, lease_expires_at=past, report_after=past)
        )
    assert await db_client.sip_control(key, "a", renew=True) is None
    await db_client.recover_sip()
    assert not await db_client.claim_sip("b", "didww", calls.outbound_route)
    assert await report(key)
    assert not await report(key)
    assert (await w.provider.get_call_status(key))["status"] == {
        "queued": "failed",
        "dialing": "error",
        "connected": "error",
        "ended": "busy",
    }[stage]
    if stage == "connected":
        run = await db_client.get_workflow_run(w.run, organization_id=w.org)
        assert run.gathered_context["call_tags"] == ["call_interrupted"]
        assert run.gathered_context["call_disposition"] == "error"
        assert run.logs["sip_local_loss"] is True
        assert not run.logs.get("provider_terminated")
    w.release.assert_awaited_once()


@pytest.mark.parametrize("invalidate", ["campaign", "number", "none"])
async def test_campaign_claim_rechecks_authorization(world, sessions, invalidate):
    w = world
    async with sessions.begin() as s:
        await s.execute(
            update(WorkflowRunModel)
            .where(WorkflowRunModel.id == w.run)
            .values(campaign_id=w.campaign.id, queued_run_id=w.contact.id)
        )
    key = (await w.place(from_number=CLI)).call_id
    async with sessions.begin() as s:
        if invalidate == "campaign":
            await s.execute(
                update(CampaignModel)
                .where(CampaignModel.id == w.campaign.id)
                .values(state="paused")
            )
        if invalidate == "number":
            await s.execute(
                update(TelephonyPhoneNumberModel)
                .where(TelephonyPhoneNumberModel.id == w.number)
                .values(is_active=False)
            )
    claim = await db_client.claim_sip("worker", "didww", calls.outbound_route)
    assert bool(claim) == (invalidate == "none")
    if claim:
        assert claim[0] == key and claim[-1].did == CLI
        assert await w.provider.hangup(key)
        assert await db_client.sip_control(key, "worker")
    assert not await db_client.claim_sip("another", "didww", calls.outbound_route)


@pytest.mark.parametrize(
    ("code", "reason", "expected"),
    [
        (486, "busy", "busy"),
        (600, "busy", "busy"),
        (408, "failed", "no-answer"),
        (480, "failed", "no-answer"),
        (603, "failed", "failed"),
        (None, "timeout", "no-answer"),
        (None, "unconfirmed-timeout", "error"),
        (None, "capacity", "failed"),
        (None, "shutdown", "canceled"),
        (None, "canceled", "canceled"),
        (None, "cleanup-failed", "error"),
        (None, "disconnected", "error"),
        (None, "remote", "completed"),
    ],
)
def test_outcome(code, reason, expected):
    assert (
        status_for(
            SimpleNamespace(
                state="ended",
                sip_status=code,
                end_reason=reason,
                connected_at=reason == "remote",
            )
        )
        == expected
    )


async def test_inbound_quota_dedup_revocation(world, sessions, monkeypatch):
    w = world
    manager = calls.Manager(AsyncMock(), 5070)
    await manager.refresh()
    key = next(r.id for r in manager.routes.values() if r.did == CLI)
    call = SimpleNamespace(
        route=key,
        sip_call_id=uuid4().hex,
        number=TO,
        ended=asyncio.Event(),
        accept=AsyncMock(),
        reject=AsyncMock(),
    )
    slots = AsyncMock()
    monkeypatch.setattr(inbound_call, "call_concurrency", slots)
    monkeypatch.setattr(
        inbound_call,
        "authorize_workflow_run_start",
        AsyncMock(
            return_value=SimpleNamespace(has_quota=False, error_message="denied")
        ),
    )
    monkeypatch.setattr(inbound_call, "mark_workflow_run_failed", AsyncMock())
    with pytest.raises(inbound_call.InboundQuotaExceeded):
        await manager.incoming(call)
    slots.unregister_active_call.assert_awaited_once()
    with pytest.raises(DuplicateInboundCall):
        await manager.incoming(call)
    slots.release_slot.assert_awaited_once()
    async with sessions.begin() as s:
        await s.execute(
            update(TelephonyPhoneNumberModel)
            .where(TelephonyPhoneNumberModel.id == w.number)
            .values(inbound_workflow_id=None)
        )
    await manager.incoming(call)
    assert slots.acquire_org_slot.await_count == 2
    call.accept.assert_not_awaited()
    assert call.reject.await_count == 3


async def test_reject_ambiguous_or_reassigned_credentials(world, monkeypatch):
    manager = calls.Manager(AsyncMock(), 5070)
    await manager.refresh()
    key = next(r.id for r in manager.routes.values() if r.did == CLI)
    call = SimpleNamespace(route=key, sip_call_id="local")
    candidates = await db_client.sip_routes("didww", address=CLI)
    config, number, workflow = candidates[0]
    other = SimpleNamespace(
        id=config.id + 1,
        organization_id=config.organization_id + 1,
        credentials=config.credentials,
    )
    monkeypatch.setattr(
        db_client,
        "sip_routes",
        AsyncMock(return_value=[*candidates, (other, number, workflow)]),
    )
    assert await manager.resolve(call) is None
    config.credentials = {**config.credentials, "inbound_password": "rotated"}
    monkeypatch.setattr(db_client, "sip_routes", AsyncMock(return_value=candidates))
    assert await manager.resolve(call) is None


async def test_ipc_loss_never_reports_a_cancellation_or_reopens_dial(world):
    w = world
    key = (await w.place()).call_id
    worker = AsyncMock()
    worker.start_dial.side_effect = ConnectionError
    worker.ready = asyncio.Event()
    worker.ready.set()
    manager = calls.Manager(worker, 5070)
    claim = await db_client.claim_sip(manager.owner, "didww", calls.outbound_route)
    with pytest.raises(ConnectionError):
        await manager.outgoing(claim, calls.cutoff())
    assert not await db_client.claim_sip("b", "didww", calls.outbound_route)
    assert not await w.provider.call_has_ended(key)
    w.release.assert_not_awaited()


async def test_manager_hangup_during_ringing(world, monkeypatch):
    from api.services.sip_runtime.worker import Call

    w = world
    key = (await w.place()).call_id
    worker = AsyncMock()
    call = Call(worker, "out", "a", TO)
    worker.ready = asyncio.Event()
    worker.ready.set()
    manager = calls.Manager(worker, 5070)
    claim = await db_client.claim_sip(manager.owner, "didww", calls.outbound_route)

    async def dial(*args, **kwargs):
        assert await w.provider.hangup(key)
        return call

    async def stop(op, *args, **kwargs):
        if op == "hangup":
            call.finish("canceled")

    worker.start_dial.side_effect = dial
    worker.send.side_effect = stop
    worker.timeout = 1
    await manager.outgoing(claim, calls.cutoff())
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert run.gathered_context["call_disposition"] == "canceled"
    w.release.assert_awaited_once()


@pytest.mark.parametrize(
    ("reason", "expected"), [("remote", "user_hangup"), ("hangup", "system_cancelled")]
)
async def test_native_disconnect_uses_shared_disposition(reason, expected):
    from unittest.mock import Mock

    from api.services.pipecat.event_handlers import register_event_handlers
    from api.services.pipecat.termination_funnel_processor import (
        TerminationFunnelProcessor,
    )
    from api.services.sip_runtime.bridge import CallTransport
    from api.services.sip_runtime.worker import Call

    call = Call(None, "local", "route", TO)
    transport = CallTransport(call, 8000)
    engine = Mock()
    engine.is_call_disposed.return_value = False
    engine.get_gathered_context = AsyncMock(return_value={})
    engine.end_call_with_reason = AsyncMock()
    audio = AsyncMock()
    register_event_handlers(
        task=Mock(),
        transport=transport,
        workflow_run_id=88,
        engine=engine,
        audio_buffer=audio,
        in_memory_logs_buffer=Mock(),
        transcript_log_coordinator=Mock(),
        pipeline_metrics_aggregator=Mock(),
        termination_funnel=TerminationFunnelProcessor(),
        audio_config=SimpleNamespace(pipeline_sample_rate=8000),
    )
    await transport._call_event_handler("on_client_connected", None)
    audio.start_recording.assert_awaited_once()
    call.finish(reason)
    await transport.input()._receive()
    audio.stop_recording.assert_awaited_once()
    engine.end_call_with_reason.assert_awaited_once_with(
        expected, abort_immediately=True
    )


async def test_real_native_worker_both_directions(world, monkeypatch):
    import os

    if not executable().is_file() and os.getenv("DOGRAH_SIP_ENABLED") != "1":
        pytest.skip("Optional helper unavailable")
    w = world
    monkeypatch.setattr(inbound_call, "call_concurrency", AsyncMock())
    monkeypatch.setattr(
        inbound_call,
        "authorize_workflow_run_start",
        AsyncMock(return_value=SimpleNamespace(has_quota=True)),
    )
    from api.services.pipecat.audio_config import create_audio_config
    from api.services.sip_runtime.bridge import CallTransport
    from api.services.telephony import registry

    async def attach(socket, **kwargs):
        config = create_audio_config(kwargs["provider_name"])
        transport = await registry.get("didww").transport_factory(
            socket,
            kwargs["workflow_run_id"],
            config,
            kwargs["organization_id"],
            telephony_configuration_id=w.cfg,
            is_realtime=True,
            **kwargs["transport_kwargs"],
        )
        assert isinstance(transport, CallTransport)
        assert transport.output()._params.audio_out_sample_rate == 8000
        assert transport.output()._params.bot_vad_stop_secs == 0.5
        assert transport.output()._params.audio_out_mixer is not None

    pipeline = AsyncMock(side_effect=attach)
    monkeypatch.setattr(calls, "run_pipeline_telephony", pipeline)
    async with (
        Worker(Settings()) as worker,
        Worker(Settings((Route("a", TO, "alice", "out"),))) as peer,
        asyncio.timeout(10),
    ):
        manager = calls.Manager(worker, peer.port)
        await manager.refresh()
        await w.place()
        claim = await db_client.claim_sip(manager.owner, "didww", calls.outbound_route)
        async with asyncio.TaskGroup() as group:
            group.create_task(manager.outgoing(claim, calls.cutoff()))
            inc = await peer.incoming()
            assert inc.number == CLI
            await inc.accept()
            await inc.ended.wait()
        out = await peer.start_dial(
            "b",
            CLI,
            worker.port,
            credentials=Route("b", TO, "bob", "in"),
            until=calls.cutoff(),
        )
        await manager.incoming(await worker.incoming())
        await out.ended.wait()
    assert pipeline.await_count == 2
    for invocation in pipeline.await_args_list:
        kwargs = invocation.kwargs
        assert (
            kwargs["organization_id"] == w.org
            and kwargs["workflow_id"] == w.campaign.workflow_id
        )
        run = await db_client.get_workflow_run(
            kwargs["workflow_run_id"], organization_id=w.org
        )
        assert run.initial_context["telephony_configuration_id"] == w.cfg
        assert run.gathered_context["call_id"] == kwargs["call_id"]
        assert run.is_completed
