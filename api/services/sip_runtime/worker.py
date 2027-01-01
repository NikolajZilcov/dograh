"""One supervised helper per worker. Only inherited pipes carry credentials and PCM."""

import asyncio
import base64
import json
import os
import sys
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path
from uuid import uuid4


@dataclass(frozen=True)
class Route:
    id: str
    did: str
    login: str
    password: str = field(repr=False)


@dataclass(frozen=True)
class Settings:
    routes: tuple[Route, ...] = ()
    port: int = 0
    codec: str = "pcmu"
    capacity: int = 2
    timeout_ms: int = 5000
    proxy: bool = False
    ring_ms: int = 0
    idle_ms: int = 0
    ack_ms: int = 0
    network: dict | None = None


class Call:
    def __init__(self, worker, call_id, route, number):
        self.worker = worker
        self.id = call_id
        self.route = route
        self.number = number
        self.sip_call_id = None
        self.connected_at = None
        self.handoff_at = None
        self.rtp_port = None
        self.reason = None
        self.status = None
        self._setup = asyncio.Event()
        self.ended = asyncio.Event()
        self._frames: deque[bytes | str] = deque(maxlen=32)
        self._readable = asyncio.Event()
        self._writer = asyncio.Lock()
        self._digit_sent = asyncio.Event()
        self._digit_sent.set()

    async def accept(self, *, until=0):
        await self.worker.send("accept", self.id, Until=until)
        return await self.connected()

    async def reject(self):
        await self.worker.send("reject", self.id)

    async def connected(self):
        try:
            # Allow the helper to drain a crossing INVITE final and BYE.
            await asyncio.wait_for(self._setup.wait(), self.worker.timeout + 3)
        except (TimeoutError, asyncio.CancelledError):
            if self.worker.ready.is_set():
                await self.hangup()
            raise
        if self.reason:
            raise ConnectionError(self.reason)
        return self

    async def hangup(self):
        if not self.ended.is_set():
            await self.worker.send("hangup", self.id)

    async def send_media(self, op, **data) -> bool:
        # Urgent DTMF and normal output may arrive from different tasks. Wait
        # for the actual RTP write, including after a cancelled digit sender.
        async with self._writer:
            await asyncio.wait_for(self._digit_sent.wait(), 2)
            if self.handed_off and not data.get("Bridged"):
                return True
            if self.ended.is_set():
                return False
            if op == "digit":
                self._digit_sent.clear()
            await self.worker.send(op, self.id, **data)
            if op == "digit":
                await asyncio.wait_for(self._digit_sent.wait(), 2)
            return not self.ended.is_set()

    def _enqueue(self, value: bytes | str) -> bool:
        if len(self._frames) == self._frames.maxlen:
            for index, frame in enumerate(self._frames):
                if isinstance(frame, bytes):
                    del self._frames[index]
                    break
            else:
                # A digit-only backlog cannot be evicted safely. Ignore PCM;
                # refuse a further digit rather than silently corrupt the input.
                return isinstance(value, bytes)
        self._frames.append(value)
        self._readable.set()
        return True

    @property
    def handed_off(self):
        return self.handoff_at is not None

    def detach(self):
        self.handoff_at = time.time()
        self._frames.clear()

    async def receive(self, *, bridged=False):
        while not self._frames or (self.handed_off and not bridged):
            if self.handed_off and not bridged:
                # The pipeline cancels its reader during teardown. Do not send
                # a second disconnect/disposition while extraction is running.
                await asyncio.Future()
            if self.ended.is_set():
                raise EOFError(self.reason)
            self._readable.clear()
            await self._readable.wait()
        if bridged:
            while len(self._frames) > 3 and isinstance(self._frames[0], bytes):
                self._frames.popleft()
        return self._frames.popleft()

    def finish(self, reason):
        self.reason = reason
        self._setup.set()
        self.ended.set()
        self._digit_sent.set()
        self._frames = deque(f for f in self._frames if isinstance(f, str))
        self._readable.set()


def executable() -> Path:
    return Path(sys.executable).with_name(
        "dograh-sip.exe" if os.name == "nt" else "dograh-sip"
    )


class Worker:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.timeout = (
            max(settings.ring_ms, settings.timeout_ms, settings.ack_ms) / 1000
        )
        self._updates = {}
        self.port = None
        self.ready = asyncio.Event()
        self.stopped = asyncio.Event()
        self._calls: dict[str, Call] = {}
        self._incoming: asyncio.Queue[Call | None] = asyncio.Queue(maxsize=32)
        self._process = None
        self._closing = False

    async def __aenter__(self):
        if self._process is not None:
            raise RuntimeError("Worker is single-use")
        self._process = await asyncio.create_subprocess_exec(
            executable(),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            env={k: os.environ[k] for k in ("SystemRoot", "WINDIR") if k in os.environ},
        )
        self._reader = asyncio.create_task(self._read())
        try:
            await self._write(
                {
                    "Routes": [asdict(r) for r in self.settings.routes],
                    "Port": self.settings.port,
                    "Codec": self.settings.codec,
                    "Capacity": self.settings.capacity,
                    "TimeoutMS": self.settings.timeout_ms,
                    "Proxy": self.settings.proxy,
                    "RingMS": self.settings.ring_ms,
                    "IdleMS": self.settings.idle_ms,
                    "AckMS": self.settings.ack_ms,
                    "Network": self.settings.network,
                }
            )
            async with asyncio.timeout(5):
                await self._started()
        except BaseException:
            await self.close()
            raise
        return self

    async def _started(self):
        ready = asyncio.create_task(self.ready.wait())
        try:
            await asyncio.wait(
                (ready, self._reader), return_when=asyncio.FIRST_COMPLETED
            )
            if not self.ready.is_set():
                raise ConnectionError("SIP helper failed to start")
        finally:
            ready.cancel()

    async def __aexit__(self, *exc):
        await self.close()

    async def close(self):
        self._closing = True
        self.ready.clear()
        if not self._process:
            return
        self._process.stdin.close()
        try:
            await asyncio.wait_for(self._process.wait(), 3)
        except TimeoutError:
            self._process.kill()
            await self._process.wait()
        finally:
            await asyncio.gather(self._reader, return_exceptions=True)

    async def _write(self, obj):
        line = json.dumps(obj, separators=(",", ":")).encode()
        if len(line) > 60000:
            raise ValueError("SIP command too large")
        try:
            self._process.stdin.write(line + b"\n")
            await asyncio.wait_for(self._process.stdin.drain(), 1)
        except (ConnectionError, TimeoutError):
            self.ready.clear()
            self._process.stdin.close()
            raise

    async def send(self, op, call_id, **data):
        if not self.ready.is_set():
            raise ConnectionError("SIP helper unavailable")
        await self._write({"Op": op, "ID": call_id, **data})

    async def dial(self, route, number, port, *, parent: Call | None = None):
        call = await self.start_dial(route, number, port, parent=parent)
        return await call.connected()

    async def refresh(self, routes):
        if not await self.request("routes", Routes=[asdict(r) for r in routes]):
            raise ValueError("Invalid SIP routes")

    async def request(self, op, key=None, **data):
        key = key or uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self._updates[key] = future
        try:
            await self.send(op, key, **data)
            return await asyncio.wait_for(future, 2)
        finally:
            del self._updates[key]

    async def start_dial(
        self,
        route,
        number,
        port,
        *,
        parent=None,
        credentials=None,
        until=0,
        ring_ms=0,
        max_seconds=0,
        reservation=None,
    ):
        if parent is not None and parent.worker is not self:
            raise ValueError("Transfer belongs to a different worker")
        if len(self._calls) >= self.settings.capacity + 1:
            raise ConnectionError("busy")
        call = Call(self, reservation or "out-" + uuid4().hex, route, number)
        self._calls[call.id] = call
        try:
            await self.send(
                "dial",
                call.id,
                Route=route,
                Credentials=asdict(credentials) if credentials else None,
                Until=until,
                Number=number,
                Port=port,
                Parent=parent.id if parent else "",
                RingMS=ring_ms,
                MaxSeconds=max_seconds,
            )
            return call
        except BaseException:
            if self.ready.is_set():
                await call.hangup()
            raise

    async def incoming(self):
        while True:
            call = await self._incoming.get()
            if call is None:
                self._incoming.put_nowait(None)
                raise EOFError("SIP helper unavailable")
            if not call.ended.is_set():
                return call

    async def _read(self):
        try:
            stream = self._process.stdout
            line = await stream.readline()
            if not line:
                return
            first = json.loads(line)
            if self._closing or first["Op"] != "ready":
                return
            self.port = first["Port"]
            self.ready.set()
            while line := await stream.readline():
                event = json.loads(line)
                op, key = event["Op"], event["ID"]
                if op in ("invalid", "updated"):
                    pending = self._updates.get(key)
                    if pending and not pending.done():
                        pending.set_result(op == "updated")
                    continue
                if op == "incoming":
                    if self._incoming.full() or not self.ready.is_set():
                        if self.ready.is_set():
                            await self.send("reject", key)
                        continue
                    call = Call(self, key, event["Route"], event["Number"])
                    call.sip_call_id = event["CallID"]
                    self._calls[key] = call
                    self._incoming.put_nowait(call)
                    continue
                call = self._calls.get(key)
                if call is None:
                    continue
                if op == "connected":
                    call.connected_at = asyncio.get_running_loop().time()
                    call.sip_call_id = event["CallID"]
                    call.rtp_port = event["Port"]
                    call._setup.set()
                elif op == "ended":
                    call.status = event.get("Status")
                    self._calls.pop(key).finish(event["Reason"])
                elif op == "digit-sent":
                    call._digit_sent.set()
                elif op == "audio":
                    call._enqueue(base64.b64decode(event["PCM"], validate=True))
                elif op == "digit" and not call._enqueue(event["Digit"]):
                    self._calls.pop(key).finish("backpressure")
                    await self.send("hangup", key)
        finally:
            self.ready.clear()
            for call in self._calls.values():
                call.finish("disconnected")
            self._calls.clear()
            while not self._incoming.empty():
                self._incoming.get_nowait()
            self._incoming.put_nowait(None)
            self._process.stdin.close()
            self.stopped.set()
