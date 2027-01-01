"""One worker-local transfer at a time; the pipeline never owns the second leg."""

import asyncio
import math
import time
from contextvars import ContextVar

from loguru import logger

from api.db import db_client
from api.schemas.workflow_configurations import DEFAULT_MAX_CALL_DURATION_SECONDS
from api.services.call_concurrency import CallConcurrencyLimitError, call_concurrency
from api.services.sip_runtime.bridge import bridge_calls
from api.services.sip_runtime.worker import Route
from api.services.workflow.share_links import cap_call_seconds

from .outcomes import UNCERTAIN
from .setup import approved_address, calling_enabled, sip_pair, transfer_policy

current_session = ContextVar("didww_transfer_session", default=None)


def authorize(
    credentials, numbers, config_id, destination, settings, annotations, elapsed
):
    policy = transfer_policy(credentials)
    caller = approved_address(credentials, numbers)
    if (
        not calling_enabled()
        or not caller
        or not policy
        or not policy.allows(destination)
    ):
        return None
    limit = cap_call_seconds(
        settings.get("max_call_duration", DEFAULT_MAX_CALL_DURATION_SECONDS),
        annotations,
    )
    remaining = math.floor(limit - elapsed)
    if remaining <= 0:
        return None
    route = Route(str(config_id), caller, *sip_pair(credentials, "outbound"))
    return route, min(policy.max_seconds, remaining), policy.daily_seconds, remaining


def failed(reason):
    return {"status": "failed", "action": "transfer_failed", "reason": reason}


class TransferSession:
    def __init__(self, manager, parent, org, config_id, run_id, key):
        self.manager = manager
        self.parent = parent
        self.identity = org, config_id, run_id, key
        self.parent_key = key
        self.task = None
        self.closed = False
        self.pending = None

    def live(self):
        return not (self.closed or self.manager.stopping or self.parent.ended.is_set())

    async def transfer(self, key, destination, timeout, *, on_handoff=None):
        if (
            not self.live()
            or self.parent.handed_off
            or (self.task and not self.task.done())
        ):
            return failed("unavailable")
        leg = TransferLeg(self, key, destination, on_handoff)
        self.task = asyncio.create_task(self._supervise(leg, timeout))
        try:
            return await asyncio.shield(leg.result)
        except asyncio.CancelledError:
            if not self.parent.handed_off:
                leg.result.cancel()
                self.cancel_pending()
            raise

    def cancel_pending(self):
        if self.pending and not self.pending.done():
            self.pending.cancel()

    async def close(self):
        self.closed = True
        self.cancel_pending()
        if self.task:
            try:
                await asyncio.shield(self.task)
            except asyncio.CancelledError:
                # The pipeline releases its original slot when this hook exits.
                # A cancelled owner must not leave a live, uncounted bridge.
                if self.parent.handed_off and not self.task.done():
                    await asyncio.gather(self.parent.hangup(), return_exceptions=True)
                await asyncio.shield(self.task)
                raise

    async def _supervise(self, leg, timeout):
        result = leg.result
        org, _, run_id, _ = self.identity
        failure = "unavailable"
        try:
            async with call_concurrency.transfer_slot(org, run_id) as active:
                if active and self.live() and not result.cancelled():
                    failure = await self._place(leg, timeout)
        except CallConcurrencyLimitError:
            failure = "capacity"
        except Exception as exc:  # noqa: BLE001 - never expose credentials or DB parameters
            logger.warning("Transfer stopped ({})", type(exc).__name__)
        finally:
            if not result.done():
                result.set_result(failed(failure))

    async def _place(self, leg, timeout):
        org, config, run_id, parent = self.identity
        async with asyncio.timeout(5):
            started = time.time()
            grant = await db_client.reserve_sip_transfer(
                leg.key,
                parent,
                self.manager.owner,
                run_id,
                org,
                config,
                leg.destination,
                authorize,
                UNCERTAIN,
            )
        if not grant:
            return "not_authorized"
        try:
            if self.live() and not leg.result.cancelled():
                self.pending = asyncio.create_task(leg.dial(grant, started, timeout))
                try:
                    await self.pending
                except asyncio.CancelledError:
                    if not self.pending.cancelled():
                        raise
                finally:
                    self.pending = None
            if self.parent.handed_off:
                await bridge_calls(self.parent, leg.call)
        finally:
            failure = await leg.finish()
        return failure


class TransferLeg:
    def __init__(self, session, key, destination, on_handoff):
        self.session = session
        self.key = key
        self.destination = destination
        self.result = asyncio.get_running_loop().create_future()
        self.on_handoff = on_handoff
        self.call = None
        self.watcher = None
        self.reason = "canceled"

    async def dial(self, grant, started, timeout):
        route, maximum, remaining = grant
        deadline = int((started + remaining) * 1000)
        until = min(deadline, int((started + 20) * 1000))
        manager = self.session.manager
        parent = self.session.parent
        ring_ms = min(45000, int(timeout * 1000))
        if ring_ms <= 0 or self.result.cancelled() or not self.session.live():
            return
        # A failed write may have launched the INVITE. Never try another leg.
        self.reason = "unconfirmed-timeout"
        self.call = await manager.worker.start_dial(
            route.id,
            self.destination,
            manager.port,
            parent=parent,
            credentials=route,
            until=until,
            ring_ms=ring_ms,
            max_seconds=maximum,
        )
        self.watcher = asyncio.create_task(
            manager.watch(
                self.call,
                self.key,
                until,
                control=db_client.sip_transfer_control,
                deadline=deadline,
            )
        )
        try:
            async with asyncio.timeout(ring_ms / 1000 + 2):
                await self.call.connected()
        except (ConnectionError, TimeoutError):
            return
        async with asyncio.timeout(3):
            connected = await db_client.connect_sip_transfer(
                self.key,
                manager.owner,
                self.session.parent_key,
                self.call.sip_call_id,
            )
        if (
            not connected
            or self.result.cancelled()
            or not self.session.live()
            or self.call.ended.is_set()
            or time.time() * 1000 >= deadline
            or asyncio.get_running_loop().time() >= self.call.connected_at + maximum
        ):
            return
        # No suspension between deciding the winner, isolating AI and notifying
        # the handler. From here on even pipeline cancellation leaves the bridge up.
        parent.detach()
        result = {
            "status": "answered",
            "action": "destination_answered",
            "transfer_call_sid": self.call.sip_call_id,
        }
        self.result.set_result(result)
        if self.on_handoff is not None:
            # The tool can be cancelled before it ever observes this result.
            try:
                self.on_handoff(result)
            except Exception as exc:  # noqa: BLE001 - never undo the bridge
                logger.warning("Transfer notification failed ({})", type(exc).__name__)
            finally:
                self.on_handoff = None

    async def finish(self):
        parent = self.session.parent
        call = self.call
        status = None
        seconds = 0
        if self.watcher:
            self.watcher.cancel()
            await asyncio.gather(self.watcher, return_exceptions=True)
        if call:
            stops = [call.hangup()]
            if parent.handed_off:
                stops.append(parent.hangup())
            await asyncio.gather(*stops, return_exceptions=True)
            try:
                await asyncio.wait_for(call.ended.wait(), 3)
            except TimeoutError:
                pass
            if call.ended.is_set():
                self.reason, status = call.reason, call.status
            if call.connected_at is not None:
                seconds = math.ceil(
                    asyncio.get_running_loop().time() - call.connected_at
                )
            elif status == 200:
                # A crossing answer was ACKed and cleared before media setup.
                seconds = 1
        async with asyncio.timeout(3):
            await db_client.end_sip_transfer(
                self.key,
                self.session.manager.owner,
                self.reason,
                status,
                None if self.reason in UNCERTAIN else seconds,
            )
        if status in (408, 480):
            return "no-answer"
        return self.reason
