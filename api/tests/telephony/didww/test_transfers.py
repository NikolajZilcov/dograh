"""Real loopback dialogs with the pipeline's model and extraction stubbed."""

import asyncio
import base64
import os
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import numpy as np
import pytest
from pipecat.frames.frames import EndFrame
from pipecat.utils.enums import EndTaskReason
from sqlalchemy import func, update

from api.db import db_client
from api.db.models import SipTransferLegModel as Leg
from api.db.models import TelephonyConfigurationModel as Config
from api.db.models import WorkflowRunModel as Run
from api.services.call_concurrency import call_concurrency
from api.services.call_concurrency.rate_limiter import rate_limiter
from api.services.pipecat import run_pipeline
from api.services.pipecat.audio_playback import HoldAudio
from api.services.pipecat.pipeline_metrics_aggregator import PipelineMetricsAggregator
from api.services.sip_runtime.bridge import CallTransport
from api.services.sip_runtime.worker import Route, Settings, Worker, executable
from api.services.telephony import inbound_call
from api.services.telephony.base import transfer_tool_enabled
from api.services.telephony.factory import get_telephony_provider_by_id
from api.services.telephony.providers.didww import calls, transfers
from api.services.telephony.providers.didww.outcomes import UNCERTAIN, status_for
from api.services.telephony.providers.didww.setup import DidwwTransferPolicy
from api.services.workflow.pipecat_engine import PipecatEngine
from api.services.workflow.pipecat_engine_custom_tools import CustomToolManager
from api.tasks import run_integrations
from api.tests.telephony.didww.test_calls import CLI, TO
from api.tests.telephony.didww.test_calls import campaign_data as campaign_data  # noqa: PLC0414
from api.tests.telephony.didww.test_calls import sessions as sessions  # noqa: PLC0414
from api.tests.telephony.didww.test_calls import world as world  # noqa: PLC0414
from api.tests.test_transfer_message_playback import RecordingEngine, TransferToolModel

TARGET = "+14155550102"


async def enable(w, sessions, maximum=15, budget=60):
    async with sessions.begin() as s:
        cfg = await s.get(Config, w.cfg)
        cfg.credentials = {
            **cfg.credentials,
            "didww_setup": {
                **cfg.credentials["didww_setup"],
                "transfer_policy": {
                    "destinations": [TARGET],
                    "max_seconds": maximum,
                    "daily_seconds": budget,
                },
            },
        }
    return await get_telephony_provider_by_id(w.cfg, w.org)


async def active(w):
    key = (await w.place()).call_id
    assert await db_client.claim_sip("owner", "didww", calls.outbound_route)
    assert await db_client.connect_sip(key, "owner", "dialog")
    assert await db_client.mark_workflow_run_running(w.run, w.org)
    return key


def reserve(w, parent, key, *, org=None, owner="owner", destination=TARGET):
    return db_client.reserve_sip_transfer(
        key,
        parent,
        owner,
        w.run,
        org or w.org,
        w.cfg,
        destination,
        transfers.authorize,
        UNCERTAIN,
    )


async def test_policy_and_hidden_tools(world, sessions, monkeypatch):
    assert not world.provider.supports_transfers()
    policy = DidwwTransferPolicy(destinations=[CLI, "+442*"], daily_seconds=600)
    assert policy.allows(CLI) and policy.allows("+442000000")
    for bad in (CLI + "1", "442000000", "+442", "+442000000\n", TO, "sip:" + CLI):
        assert not policy.allows(bad)
    manager = CustomToolManager(RecordingEngine())
    tool = TransferToolModel()
    monkeypatch.setattr(db_client, "get_tools_by_uuids", AsyncMock(return_value=[tool]))
    token = transfer_tool_enabled.set(False)
    try:
        assert not await manager.get_tool_schemas([tool.tool_uuid])
        await manager.register_handlers([tool.tool_uuid])
    finally:
        transfer_tool_enabled.reset(token)
    provider = await enable(world, sessions)
    assert provider.supports_transfers()
    denied = await provider.transfer_call(
        TARGET,
        "outside",
        "",
        workflow_run_id=world.run,
        original_call_sid="other",
    )
    assert denied["reason"] == "not_authorized"


async def test_reservations_are_fenced_and_never_replay(world, sessions):
    w = world
    await enable(w, sessions)
    key = await active(w)
    assert not await reserve(w, key, "wrong", org=w.org + 1)
    assert not await reserve(w, key, "wrong", owner="not-owner")
    assert not await reserve(w, key, "wrong", destination=TO)
    assert not await reserve(w, key, "wrong", destination=TARGET + "@bad")
    route, maximum, _ = await reserve(w, key, "first")
    assert (route.did, route.login, route.password, maximum) == (
        CLI,
        "alice",
        "out",
        15,
    )
    assert not await reserve(w, key, "other")
    assert not await reserve(w, key, "first")
    await db_client.end_sip_transfer("first", "owner", "busy", 486, 0)
    assert not await reserve(w, key, "first")
    assert await reserve(w, key, "second")
    assert not await db_client.connect_sip_transfer("second", "wrong", key, "sid")
    assert await db_client.connect_sip_transfer("second", "owner", key, "sid")
    assert await db_client.sip_transfer_control("second", "owner", renew=True) is False
    await db_client.end_sip_transfer("second", "owner", "cleanup-failed", None, None)
    assert not await reserve(w, key, "third")
    await db_client.recover_sip_transfers(status_for)
    w.release.assert_not_awaited()
    w.enqueue.assert_not_awaited()
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert not run.is_completed and not run.usage_info


async def test_redis_failure_before_reservation(world, monkeypatch):
    worker = AsyncMock()
    parent = SimpleNamespace(ended=asyncio.Event(), handed_off=False)
    session = transfers.TransferSession(
        calls.Manager(worker, 5070), parent, world.org, world.cfg, world.run, "parent"
    )
    monkeypatch.setattr(
        call_concurrency, "acquire_org_slot", AsyncMock(return_value="slot")
    )
    monkeypatch.setattr(
        call_concurrency,
        "refresh_workflow_slot",
        AsyncMock(side_effect=ConnectionError),
    )
    release = AsyncMock()
    monkeypatch.setattr(call_concurrency, "release_slot", release)
    result = await session.transfer("test", TARGET, 30)
    assert result["action"] == "transfer_failed"
    await session.close()
    worker.start_dial.assert_not_awaited()
    release.assert_awaited_once_with("slot")


async def test_cancel_during_answer_fences_late_success_and_duplicate(monkeypatch):
    manager = calls.Manager(AsyncMock(), 5070)
    manager.watch = AsyncMock()
    parent = SimpleNamespace(ended=asyncio.Event(), handed_off=False, detach=Mock())
    child = AsyncMock(
        ended=asyncio.Event(),
        connected_at=asyncio.get_running_loop().time(),
        reason="hangup",
        status=200,
        sip_call_id="sip",
    )
    child.hangup.side_effect = child.ended.set
    manager.worker.start_dial.return_value = child
    session = transfers.TransferSession(manager, parent, 1, 2, 3, "parent")
    answering = asyncio.Event()

    async def delayed_answer(*args):
        answering.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            # The transaction returned successfully as cancellation arrived.
            return True

    grant = (Route("2", CLI, "alice", "out"), 15, 60)
    monkeypatch.setattr(
        call_concurrency, "acquire_org_slot", AsyncMock(return_value="slot")
    )
    monkeypatch.setattr(
        call_concurrency, "refresh_workflow_slot", AsyncMock(return_value=True)
    )
    release = AsyncMock()
    monkeypatch.setattr(call_concurrency, "release_slot", release)
    monkeypatch.setattr(
        db_client, "reserve_sip_transfer", AsyncMock(return_value=grant)
    )
    monkeypatch.setattr(db_client, "connect_sip_transfer", delayed_answer)
    monkeypatch.setattr(db_client, "end_sip_transfer", AsyncMock())
    async with asyncio.timeout(3):
        first = asyncio.create_task(session.transfer("same", TARGET, 120))
        await answering.wait()
        duplicate = await session.transfer("same", TARGET, 120)
        assert duplicate["reason"] == "unavailable"
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        await session.close()
    assert manager.worker.start_dial.await_count == 1
    assert manager.worker.start_dial.await_args.kwargs["ring_ms"] == 45000
    parent.detach.assert_not_called()
    child.hangup.assert_awaited_once()
    release.assert_awaited_once_with("slot")


async def test_cancelling_owner_waits_for_bridge_shutdown():
    finished = asyncio.Event()
    parent = SimpleNamespace(
        handed_off=True, hangup=AsyncMock(side_effect=finished.set)
    )
    session = transfers.TransferSession(None, parent, 1, 2, 3, "original")
    session.task = asyncio.create_task(finished.wait())
    closing = asyncio.create_task(session.close())
    await asyncio.sleep(0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(closing, 2)
    assert session.task.done()


async def test_budget_and_recovery(world, sessions):
    w = world
    await enable(w, sessions, budget=15)
    key = await active(w)
    assert await reserve(w, key, "charged")
    assert await db_client.connect_sip_transfer("charged", "owner", key, "dialog-2")
    await db_client.end_sip_transfer("charged", "owner", "remote", 200, 4)
    assert not await reserve(w, key, "over")
    await enable(w, sessions, budget=30)
    assert await reserve(w, key, "lost")
    async with sessions.begin() as s:
        leg = await s.get(Leg, "lost")
        leg.lease_expires_at = func.now() - timedelta(minutes=1)
        run = await s.get(Run, w.run)
        run.is_completed = True
        run.usage_info = {"call_duration_seconds": 9}
    for _ in range(2):
        await db_client.recover_sip_transfers(status_for)
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert run.usage_info["call_duration_seconds"] == 9
    legs = run.usage_info["transfer_legs"]
    assert len(legs) == 2 and legs["charged"]["charged_seconds"] == 4
    assert legs["charged"]["status"] == "completed"
    assert legs["lost"]["status"] == "error" and legs["lost"]["charged_seconds"] == 15


async def test_qa_preserves_transfers_reported_during_analysis(
    world, sessions, monkeypatch
):
    w = world
    await enable(w, sessions)
    key = await active(w)
    assert await reserve(w, key, "busy")
    await db_client.end_sip_transfer("busy", "owner", "busy", 486, 0)
    async with sessions.begin() as s:
        run = await s.get(Run, w.run)
        run.is_completed = True
        run.usage_info = {
            "call_duration_seconds": 9,
            "llm": {"QAAnalysis|||model": {"total_tokens": 2}},
        }

    load_context = db_client.get_workflow_run_with_context

    async def load_run(run_id):
        run, org = await load_context(run_id)
        return SimpleNamespace(
            workflow=run.workflow,
            definition=SimpleNamespace(id=1, workflow_json={"nodes": [{"type": "qa"}]}),
            campaign_id=None,
            usage_info=run.usage_info,
        ), org

    async def analyze(nodes, snapshot, *args):
        assert "transfer_legs" not in snapshot.usage_info
        await db_client.recover_sip_transfers(status_for)
        return {
            "a": {"model": "model", "token_usage": {"total_tokens": 3}},
            "b": {"model": "model", "token_usage": {"total_tokens": 4}},
            "skipped": {"error": "validation_failed"},
        }

    monkeypatch.setattr(run_integrations, "_run_qa_nodes", analyze)
    monkeypatch.setattr(
        run_integrations, "refresh_org_langfuse_credentials", AsyncMock()
    )
    monkeypatch.setattr(
        run_integrations, "run_completion_handlers", AsyncMock(return_value={})
    )
    monkeypatch.setattr(db_client, "get_workflow_run_with_context", load_run)
    await run_integrations.run_integrations_post_workflow_run({}, w.run)
    async with sessions() as s:
        assert (await s.get(Leg, "busy")).reported_at is not None
    await db_client.recover_sip_transfers(status_for)
    run = await db_client.get_workflow_run(w.run, organization_id=w.org)
    assert run.usage_info["llm"] == {"QAAnalysis|||model": {"total_tokens": 9}}
    assert run.usage_info["call_duration_seconds"] == 9
    assert list(run.usage_info["transfer_legs"]) == ["busy"]
    assert run.usage_info["transfer_legs"]["busy"]["status"] == "busy"
    assert run.annotations["a"]["token_usage"]["total_tokens"] == 3


async def test_revocation_and_attempt_limit(world, sessions):
    w = world
    await enable(w, sessions)
    key = await active(w)
    async with sessions.begin() as s:
        cfg = await s.get(Config, w.cfg)
        original = cfg.credentials
        cfg.credentials = {**original, "outbound_password": "rotated"}
    assert not await reserve(w, key, "revoked")
    async with sessions.begin() as s:
        cfg = await s.get(Config, w.cfg)
        cfg.credentials = original
    for attempt in ("one", "two", "three"):
        assert await reserve(w, key, attempt)
        await db_client.end_sip_transfer(attempt, "owner", "failed", 403, 0)
    assert not await reserve(w, key, "four")


async def test_slot_refresh_cannot_resurrect_stale_scope(world, monkeypatch):
    w = world
    monkeypatch.setattr(
        call_concurrency, "get_org_concurrent_limit", AsyncMock(return_value=2)
    )
    slot = await call_concurrency.register_active_call(
        w.org,
        w.run,
        source="test",
        scope_key=f"campaign:{w.campaign.id}",
        scope_max_concurrent=1,
    )
    try:
        assert not await call_concurrency.refresh_workflow_slot(w.run, w.org + 1)
        assert await call_concurrency.refresh_workflow_slot(w.run, w.org)
        redis = await rate_limiter._get_redis()
        await redis.zadd(f"concurrent_calls:{slot.scope_key}", {slot.slot_id: 1})
        assert not await call_concurrency.refresh_workflow_slot(w.run, w.org)
    finally:
        await call_concurrency.unregister_active_call(w.run)


def test_slow_extraction_is_not_agent_time():
    metrics = PipelineMetricsAggregator()
    metrics._start_time = 100.0
    metrics._stop_time = 119.0
    metrics.cap_duration_at(109.0)
    metrics.cap_duration_at(114.0)
    assert metrics.get_all_usage_metrics_serialized()["call_duration_seconds"] == 9


def tone(hz):
    samples = np.sin(np.arange(160) * 2 * np.pi * hz / 8000) * 10000
    return base64.b64encode(samples.astype(np.int16)).decode()


async def exchange(source, target, hz, digit):
    for _ in range(5):
        await source.send_media("audio", PCM=tone(hz))
        await asyncio.sleep(0.02)
    await source.send_media("digit", Digit=digit)
    heard = 0
    while isinstance(packet := await target.receive(), bytes):
        spectrum = np.abs(np.fft.rfft(np.frombuffer(packet, dtype=np.int16)))
        assert spectrum.argmax() * 50 == hz
        heard += 1
    assert packet == digit and heard >= 2


async def test_failed_bye_after_rtp_loss(world, sessions, monkeypatch):
    if not executable().is_file() and os.getenv("DOGRAH_SIP_ENABLED") != "1":
        pytest.skip("Optional helper unavailable")
    w = world
    await enable(w, sessions)
    key = await active(w)
    monkeypatch.setattr(
        call_concurrency, "get_org_concurrent_limit", AsyncMock(return_value=2)
    )
    async with (
        Worker(Settings((Route("a", CLI, "alice", "out"),), idle_ms=1000)) as worker,
        Worker(Settings((Route("b", TO, "alice", "out"),))) as original,
        Worker(Settings((Route("c", TARGET, "alice", "out"),))) as peer,
        asyncio.timeout(10),
        asyncio.TaskGroup() as group,
    ):
        parent = await worker.start_dial("a", TO, original.port)
        caller = await original.incoming()
        await caller.accept()
        await parent.connected()
        manager = calls.Manager(worker, peer.port)
        manager.owner = "owner"
        session = transfers.TransferSession(manager, parent, w.org, w.cfg, w.run, key)
        await call_concurrency.register_active_call(w.org, w.run, source="test")
        try:
            dial = group.create_task(session.transfer("lost", TARGET, 5))
            target = await peer.incoming()
            await target.accept()
            assert (await dial)["status"] == "answered"
            await target.send_media("audio", PCM=tone(950))
            assert isinstance(await caller.receive(), bytes)
            # Lose both RTP and BYE responses, but keep the parent media alive.
            peer._process.kill()
            while not session.task.done():
                await caller.send_media("audio", PCM=tone(450))
                await asyncio.sleep(0.1)
            await session.close()
            async with sessions() as s:
                leg = await s.get(Leg, "lost")
                assert leg.end_reason == "cleanup-failed"
                assert status_for(leg) == "error"
                assert leg.charged_seconds == leg.reserved_seconds == 15
            assert not await reserve(w, key, "retry")
        finally:
            await call_concurrency.unregister_active_call(w.run)
        assert await call_concurrency.get_org_active_calls(w.org) == 0

        # The same loss on an ordinary call retains its media failure reason.
        root = await worker.start_dial("a", TO, original.port)
        await (await original.incoming()).accept()
        await root.connected()
        original._process.kill()
        await root.ended.wait()
        assert root.reason == "missing-rtp"


@pytest.mark.parametrize(
    "direction,ending",
    [
        ("inbound", "caller"),
        ("outbound", "target"),
        ("outbound", "cancel_after_answer"),
        ("inbound", "cancel_during_hold_stop"),
        ("outbound", "deadline"),
        ("inbound", "shutdown"),
        ("outbound", "ownership"),
        ("outbound", "busy"),
        ("inbound", "reject"),
        ("outbound", "timeout"),
        ("inbound", "cancel"),
        ("outbound", "caller_ringing"),
        ("outbound", "full"),
    ],
)
async def test_worker_handoff(
    world, sessions, simple_workflow, monkeypatch, direction, ending
):
    if not executable().is_file() and os.getenv("DOGRAH_SIP_ENABLED") != "1":
        pytest.skip("Optional helper unavailable")
    w = world
    await enable(w, sessions, maximum=2 if ending == "deadline" else 15)
    limit = 1 if ending == "full" else 2
    monkeypatch.setattr(
        call_concurrency, "get_org_concurrent_limit", AsyncMock(return_value=limit)
    )
    monkeypatch.setattr(call_concurrency, "_notify_limit_reached", AsyncMock())
    monkeypatch.setattr(
        inbound_call,
        "authorize_workflow_run_start",
        AsyncMock(return_value=SimpleNamespace(has_quota=True)),
    )
    cancelled_handoff = ending in ("cancel_after_answer", "cancel_during_hold_stop")
    success = cancelled_handoff or ending in (
        "caller",
        "target",
        "deadline",
        "shutdown",
        "ownership",
    )
    answered = asyncio.Event()
    extraction = asyncio.Event()
    outcome = {}

    retiring = asyncio.Event()

    async def pipeline(socket, **kwargs):
        run_id = kwargs["workflow_run_id"]
        parent = kwargs["transport_kwargs"]["native_call"]
        assert await db_client.mark_workflow_run_running(run_id, w.org)
        assert transfer_tool_enabled.get()
        engine = PipecatEngine(
            task=AsyncMock(),
            workflow=simple_workflow,
            call_context_vars={},
            workflow_run_id=run_id,
        )
        engine.set_transport_output(AsyncMock())
        engine.perform_final_variable_extraction = AsyncMock()
        if ending == "cancel_after_answer":
            outcome["engine"] = engine
            detached = asyncio.Event()
            detach = parent.detach
            cancel_tools = engine.active_agent.cancel_tools

            def signal_detach():
                detach()
                detached.set()

            async def cancel_after_commit():
                # Resume retirement between result publication and the tool's
                # next turn. Shutdown now gathers the very task it cancels.
                retiring.set()
                await detached.wait()
                await cancel_tools()

            monkeypatch.setattr(parent, "detach", signal_detach)
            monkeypatch.setattr(
                engine.active_agent, "cancel_tools", cancel_after_commit
            )
        elif ending == "cancel_during_hold_stop":
            stop = HoldAudio.stop
            stopping = asyncio.Event()

            async def slow_stop(hold):
                stopping.set()
                try:
                    # Engine retirement must cancel this waiter, not await it.
                    await asyncio.Future()
                finally:
                    await stop(hold)

            monkeypatch.setattr(HoldAudio, "stop", slow_stop)
        tool = TransferToolModel(custom_message="")
        tool.definition["config"] = {"destination": TARGET, "call_disposition": "sent"}
        handler = CustomToolManager(engine)._create_transfer_call_handler(
            tool, "transfer_call"
        )
        params = SimpleNamespace(
            arguments={}, tool_call_id="command", result_callback=AsyncMock()
        )
        bound = engine.active_agent.bind_tool(engine, handler, is_node_transition=True)
        task = asyncio.create_task(bound(params))
        if ending == "cancel":
            await extraction.wait()
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        if cancelled_handoff or ending == "cancel":
            assert task.cancelled()
        elif not task.cancelled():
            task.result()
        if ending == "cancel":
            await transfers.current_session.get().task
        elif ending == "cancel_after_answer":
            params.result_callback.assert_not_awaited()
        else:
            if ending == "cancel_during_hold_stop":
                assert stopping.is_set()
            result = params.result_callback.await_args.args[0]
            assert result["status"] == (
                "transfer_success" if success else "transfer_failed"
            ), result
            outcome.update(result)
        assert engine._mute_pipeline == success
        assert parent.handed_off == success
        outcome.update(parent=parent, run=run_id)
        if success:
            await engine.wait_for_call_shutdown()
            assert not engine.active_agent.tool_tasks
            frame = engine.call_worker.queue_frame.await_args.args[0]
            assert isinstance(frame, EndFrame)
            assert frame.reason == (
                EndTaskReason.END_CALL.value
                if ending == "cancel_after_answer"
                else EndTaskReason.TRANSFER_CALL.value
            )
            assert engine._gathered_context["transfer_result"]["status"] == "success"
            assert engine._gathered_context["call_disposition"] == "sent"
            answered.set()
            await extraction.wait()
            await CallTransport(parent, 8000).input().cleanup()
        elif ending != "caller_ringing":
            assert await call_concurrency.get_org_active_calls(w.org) == 1
            assert not parent.ended.is_set()
            answered.set()
            await extraction.wait()
        async with sessions.begin() as s:
            await s.execute(
                update(Run)
                .where(Run.id == run_id)
                .values(
                    state="completed",
                    is_completed=True,
                    usage_info={"call_duration_seconds": 7},
                )
            )

    monkeypatch.setattr(run_pipeline, "_run_pipeline_telephony_impl", pipeline)
    routes = (
        Route("original", TO, "alice", "out"),
        Route("target", TARGET, "alice", "out"),
    )
    async with (
        Worker(
            Settings(capacity=1, ring_ms=500 if ending == "timeout" else 5000)
        ) as worker,
        Worker(Settings(routes, capacity=1 if ending == "busy" else 2)) as peer,
        asyncio.timeout(12),
        asyncio.TaskGroup() as group,
    ):
        manager = calls.Manager(worker, peer.port)
        await manager.refresh()
        if direction == "outbound":
            await call_concurrency.register_active_call(w.org, w.run, source="test")
            await w.place()
            claim = await db_client.claim_sip(
                manager.owner, "didww", calls.outbound_route
            )
            group.create_task(manager.outgoing(claim, calls.cutoff()))
            caller = await peer.incoming()
            await caller.accept()
        else:
            caller = await peer.start_dial(
                "b",
                CLI,
                worker.port,
                credentials=Route("b", TO, "bob", "in"),
                until=calls.cutoff(),
            )
            group.create_task(manager.incoming(await worker.incoming()))
            await caller.connected()
        if ending not in ("busy", "full"):
            target = await peer.incoming()
            assert target.number == CLI
            if ending == "cancel_after_answer":
                outcome["engine"].start_call_shutdown(EndTaskReason.END_CALL.value)
                await retiring.wait()
            if success:
                await target.accept()
            elif ending == "reject":
                await target.reject()
            elif ending == "cancel":
                extraction.set()
            elif ending == "caller_ringing":
                await caller.hangup()
        if ending != "caller_ringing":
            await answered.wait()
            parent = outcome["parent"]
            if success:
                assert await call_concurrency.get_org_active_calls(w.org) == 2
                listener = group.create_task(parent.receive())
                assert await parent.send_media("audio", PCM=tone(1300))
                await asyncio.gather(
                    exchange(caller, target, 450, "5"),
                    exchange(target, caller, 950, "#"),
                )
                assert not listener.done()
                listener.cancel()
                extraction.set()
                await asyncio.sleep(0.1)
                assert await call_concurrency.get_org_active_calls(w.org) == 2
                if ending == "shutdown":
                    manager.stopping = True
                elif ending == "ownership":
                    monkeypatch.setattr(
                        db_client, "sip_transfer_control", AsyncMock(return_value=True)
                    )
                elif ending != "deadline":
                    await (caller if ending == "caller" else target).hangup()
            else:
                if ending != "cancel":
                    assert (
                        outcome["reason"]
                        == {
                            "busy": "busy",
                            "reject": "no-answer",
                            "timeout": "timeout",
                            "full": "capacity",
                        }[ending]
                    )
                    await caller.send_media("audio", PCM=tone(450))
                    assert isinstance(await parent.receive(), bytes)
                    await parent.send_media("audio", PCM=tone(950))
                    assert isinstance(await caller.receive(), bytes)
                extraction.set()
        await caller.ended.wait()
        if ending not in ("busy", "full"):
            await target.ended.wait()
    assert await call_concurrency.get_org_active_calls(w.org) == 0
    await db_client.recover_sip_transfers(status_for)
    run = await db_client.get_workflow_run(outcome["run"], organization_id=w.org)
    assert run.is_completed
    assert run.usage_info["call_duration_seconds"] == 7
    legs = run.usage_info.get("transfer_legs", {})
    assert len(legs) == (0 if ending == "full" else 1)
    if success:
        leg = next(iter(legs.values()))
        assert leg["status"] == "completed" and leg["charged_seconds"] > 0
