"""One loopback helper owns signaling, media and the workflow for each claim."""

import asyncio
import hashlib
import time
from contextlib import suppress
from uuid import uuid4

from loguru import logger

from api.db import db_client
from api.services.pipecat.run_pipeline import run_pipeline_telephony
from api.services.sip_runtime.worker import Route
from api.services.telephony.base import transfer_tool_enabled
from api.services.telephony.factory import get_telephony_provider_by_id
from api.services.telephony.inbound_call import (
    InboundCall,
    InboundCallEnded,
    admit_inbound_call,
)
from api.tasks.arq import get_arq_redis

from .outcomes import report
from .setup import E164, approved_address, sip_pair
from .transfers import TransferSession, current_session


def cutoff():
    return int(time.time() * 1000) + 20000


def outbound_route(credentials, numbers, row):
    caller = approved_address(credentials, numbers)
    if caller and caller == row.from_number and E164.fullmatch(row.to_number):
        return Route(
            str(row.telephony_configuration_id),
            caller,
            *sip_pair(credentials, "outbound"),
        )
    return None


def inbound_routes(candidates):
    for config, number, workflow in candidates:
        pair = sip_pair(config.credentials, "inbound")
        did = number.address_normalized
        if not pair or not E164.fullmatch(did or ""):
            continue
        # The opaque handle changes with every security-relevant assignment.
        binding = (config.organization_id, config.id, number.id, did, workflow.id, pair)
        key = hashlib.sha256(repr(binding).encode()).hexdigest()
        yield Route(key, did, *pair), config, workflow.id


class Manager:
    def __init__(self, worker, port):
        self.worker = worker
        self.port = port
        self.owner = uuid4().hex
        self.routes = {}
        self.tasks = set()
        self.stopping = False

    async def refresh(self):
        candidates = await db_client.sip_routes("didww")
        routes = {route.id: route for route, _, _ in inbound_routes(candidates)}
        if routes != self.routes:
            # Keep the helper command bounded. Admission checks all current
            # candidates even if a duplicate falls beyond this test limit.
            routes = dict(list(routes.items())[:64])
            await self.worker.refresh(list(routes.values()))
            self.routes = routes

    async def resolve(self, call):
        route = self.routes.get(call.route)
        if not route or not call.sip_call_id or not call.sip_call_id.strip():
            return None
        current = await db_client.sip_routes("didww", address=route.did)
        matches = [
            (r, config, workflow_id)
            for r, config, workflow_id in inbound_routes(current)
            if (r.login, r.password) == (route.login, route.password)
        ]
        if len(matches) != 1 or matches[0][0] != route:
            return None
        _, config, workflow_id = matches[0]
        return config.id, config.organization_id, workflow_id, route.did

    async def incoming(self, call):
        registered = False
        try:
            binding = await self.resolve(call)
            if not binding or self.stopping:
                return
            config_id, org, workflow_id, did = binding
            workflow = await db_client.get_workflow(workflow_id, organization_id=org)
            if not workflow or call.ended.is_set():
                return
            key = (
                "didww-in-"
                + hashlib.sha256(f"{config_id}:{call.sip_call_id}".encode()).hexdigest()
            )
            metadata = InboundCall(
                "didww",
                key,
                {
                    "telephony_configuration_id": config_id,
                    "caller_number": call.number,
                    "called_number": did,
                },
                gathered_context={"sip_call_id": call.sip_call_id},
                config_scoped_id=True,
            )
            async with admit_inbound_call(db_client, workflow, org, metadata) as run:
                if (
                    call.ended.is_set()
                    or self.stopping
                    or await self.resolve(call) != binding
                ):
                    raise InboundCallEnded("SIP invitation withdrawn")
                until = cutoff()
                await db_client.register_inbound_sip(
                    key,
                    run.id,
                    org,
                    config_id,
                    self.owner,
                    call.number,
                    did,
                    call.sip_call_id,
                )
                registered = True
                try:
                    await call.accept(until=until)
                except ConnectionError:
                    raise InboundCallEnded("SIP caller disconnected") from None
            await self.media(call, key, run.id, workflow_id, org, until, config_id)
        finally:
            if registered:
                await self.finish(call, key)
            elif not call.ended.is_set():
                await call.reject()

    async def outgoing(self, claim, until):
        key, run_id, workflow_id, org, number, route = claim
        if self.stopping or await db_client.sip_control(key, self.owner) is not False:
            if await db_client.end_sip(key, self.owner, "canceled"):
                await report(key)
            return
        # A failed pipe write may already have launched the INVITE. Without
        # a call handle, leave recovery to the lease and helper watchdog.
        call = await self.worker.start_dial(
            route.id, number, self.port, credentials=route, until=until
        )
        try:
            await self.media(call, key, run_id, workflow_id, org, until, int(route.id))
        finally:
            await self.finish(call, key)

    async def watch(self, call, key, until, *, control=None, deadline=None):
        control = control or db_client.sip_control
        while not call.ended.is_set() and not self.stopping:
            remaining = until / 1000 - time.time()
            if remaining <= 0:
                break
            renew = remaining <= 10
            candidate = min(cutoff(), deadline) if deadline else cutoff()
            try:
                async with asyncio.timeout(min(3, remaining)):
                    cancel = await control(key, self.owner, renew=renew)
                    if cancel is not False:
                        break
                    if renew:
                        await self.worker.send("alive", call.id, Until=candidate)
                        until = candidate
            except Exception as exc:  # noqa: BLE001 - never extend on failed polls
                logger.warning("SIP control unavailable ({})", type(exc).__name__)
            await asyncio.sleep(min(0.5, max(0, until / 1000 - time.time())))
        await call.hangup()

    async def media(self, call, key, run_id, workflow_id, org, until, config_id):
        watcher = asyncio.create_task(self.watch(call, key, until))
        try:
            try:
                await call.connected()
            except ConnectionError:
                return
            if (
                self.stopping
                or call.ended.is_set()
                or not await db_client.connect_sip(key, self.owner, call.sip_call_id)
            ):
                return
            provider = await get_telephony_provider_by_id(config_id, org)
            session = TransferSession(self, call, org, config_id, run_id, key)
            token = current_session.set(session)
            enabled = transfer_tool_enabled.set(provider.supports_transfers())
            try:
                await run_pipeline_telephony(
                    None,
                    provider_name="didww",
                    workflow_id=workflow_id,
                    workflow_run_id=run_id,
                    organization_id=org,
                    call_id=key,
                    transport_kwargs={"native_call": call},
                    after_pipeline=session.close,
                )
            finally:
                transfer_tool_enabled.reset(enabled)
                current_session.reset(token)
                await session.close()
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)

    async def finish(self, call, key):
        try:
            await call.hangup()
            await asyncio.wait_for(call.ended.wait(), 3)
        except (TimeoutError, ConnectionError):
            if not call.ended.is_set():
                return
        reason = call.reason
        if self.stopping and reason in ("hangup", "canceled"):
            reason = "shutdown"
        if await db_client.end_sip(key, self.owner, reason, call.status):
            await report(key)

    def spawn(self, coro):
        async def supervise():
            try:
                await coro
            except Exception as exc:  # noqa: BLE001 - isolate calls; never log SIP credentials
                logger.warning("SIP call stopped: {}", type(exc).__name__)

        task = asyncio.create_task(supervise())
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def listen(self):
        while not self.stopping:
            call = await self.worker.incoming()
            self.spawn(self.incoming(call))

    async def serve(self, stop):
        backoff = 0.25
        listener = asyncio.create_task(self.listen())
        refresh_at = 0
        try:
            while not stop.is_set() and self.worker.ready.is_set():
                if listener.done():
                    await listener
                    return
                if time.monotonic() >= refresh_at:
                    try:
                        async with asyncio.timeout(3):
                            await self.refresh()
                    except Exception as exc:  # noqa: BLE001 - retain last snapshot
                        logger.warning("SIP refresh failed ({})", type(exc).__name__)
                        refresh_at = time.monotonic() + 2
                    else:
                        refresh_at = time.monotonic() + 10
                capacity = self.worker.settings.capacity
                delay = 0.5
                if len(self.tasks) < capacity:
                    try:
                        async with asyncio.timeout(3):
                            redis = await get_arq_redis()
                            await redis.set(
                                f"sip:didww:loopback:{self.port}", capacity, ex=4
                            )
                            until = cutoff()
                            claim = await db_client.claim_sip(
                                self.owner, "didww", outbound_route
                            )
                    except Exception as exc:  # noqa: BLE001 - isolate dependencies
                        logger.warning("SIP polling failed ({})", type(exc).__name__)
                        delay = backoff
                        backoff = min(2, backoff * 2)
                    else:
                        backoff = 0.25
                        if claim:
                            self.spawn(self.outgoing(claim, until))
                            continue
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), delay)
            if not stop.is_set():
                raise ConnectionError("SIP helper lost")
        finally:
            self.stopping = True
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)
            if self.tasks:
                _, pending = await asyncio.wait(self.tasks, timeout=8)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
