"""Two real helper processes, synthetic credentials, no carrier or model."""

import asyncio
import os
import socket
import subprocess
import sys
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest

from api.services.sip_runtime.worker import Call, Route, Settings, Worker, executable


def test_disabled_startup():
    result = subprocess.run(
        [sys.executable, "-S", "-m", "api.services.sip_runtime"],
        env={**os.environ, "DOGRAH_SIP_ENABLED": "0"},
        timeout=5,
        check=True,
        capture_output=True,
    )
    assert not result.stdout


@pytest.fixture
def helper():
    if not executable().is_file():
        if os.getenv("DOGRAH_SIP_ENABLED") == "1":
            pytest.fail("Missing required SIP helper")
        pytest.skip("SIP helper not installed")


def route(did, secret="test", id="a", login="login"):
    return Route(id, did, login, secret)


@asynccontextmanager
async def pair(codec="pcmu", capacity=2, timeout=2000, proxy=False):
    secret = uuid4().hex
    async with (
        Worker(
            Settings(
                (route("1001", secret),),
                codec=codec,
                capacity=capacity,
                timeout_ms=timeout,
            )
        ) as caller,
        Worker(
            Settings(
                (route("1002", secret), route("1003", "other", "b", "bob")),
                codec=codec,
                capacity=4,
                timeout_ms=timeout,
                proxy=proxy,
            )
        ) as callee,
    ):
        assert caller.port != callee.port
        yield caller, callee


async def connect(caller, callee, parent=None):
    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        task = group.create_task(caller.dial("a", "1002", callee.port, parent=parent))
        inbound = await callee.incoming()
        assert (inbound.route, inbound.number) == ("a", "1001")
        await inbound.accept()
    outbound = task.result()
    assert outbound.sip_call_id and outbound.sip_call_id == inbound.sip_call_id
    return outbound, inbound


def assert_free(*ports):
    for port in ports:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", port))


@pytest.mark.parametrize("codec", ["pcmu", "pcma"])
@pytest.mark.parametrize("caller_ends", [True, False])
async def test_frames(helper, codec, caller_ends):
    import numpy as np
    from pipecat.frames.frames import (
        InputAudioRawFrame,
        InputDTMFFrame,
        OutputAudioRawFrame,
        OutputDTMFFrame,
    )

    from api.services.sip_runtime.bridge import FrameBridge

    async def send(bridge, hz, key):
        t = np.arange(320) / 16000
        audio = (10000 * np.sin(2 * np.pi * hz * t)).astype(np.int16).tobytes()
        for i in range(12):
            if i == 6:
                await bridge.write_frame(OutputDTMFFrame.from_string(key))
            for part in (audio[:320], audio[320:]):
                await bridge.write_frame(
                    OutputAudioRawFrame(audio=part, sample_rate=16000, num_channels=1)
                )

    async def receive(bridge, hz, key):
        matches = 0
        digit = None
        warming_up = True
        while matches < 8 or digit is None:
            frame = await bridge.read_frame()
            if isinstance(frame, InputDTMFFrame):
                digit = frame.button.value
                assert digit == key
                continue
            assert isinstance(frame, InputAudioRawFrame)
            assert frame.sample_rate == 16000 and frame.num_channels == 1
            samples = np.frombuffer(frame.audio, dtype=np.int16)
            assert len(samples) == 320
            if warming_up:
                # The two streaming resamplers introduce a startup transient.
                warming_up = False
                continue
            spectrum = np.abs(np.fft.rfft(samples)) / len(samples)
            assert spectrum.argmax() * 50 == hz and spectrum.max() > 3500
            matches += 1

    async with pair(codec, proxy=caller_ends) as (caller, callee):
        out, inc = await connect(caller, callee)
        a, b = FrameBridge(out), FrameBridge(inc)
        async with asyncio.timeout(4), asyncio.TaskGroup() as group:
            group.create_task(send(a, 450, "5"))
            group.create_task(send(b, 950, "#"))
            group.create_task(receive(b, 450, "5"))
            group.create_task(receive(a, 950, "#"))
        async with asyncio.timeout(3):
            await (out if caller_ends else inc).hangup()
            await out.ended.wait()
            await inc.ended.wait()
        assert (out if caller_ends else inc).reason == "hangup"
        assert (inc if caller_ends else out).reason == "remote"
        for call in (inc, out):
            assert_free(call.rtp_port, call.rtp_port + 1)
    assert_free(caller.port, callee.port)


async def test_backlog_keeps_digits_and_fresh_audio():
    call = Call(None, "test", "a", "1001")
    assert call._enqueue("1")
    for i in range(100):
        assert call._enqueue(bytes([i]))
    assert call._enqueue("#")
    assert await call.receive() == "1"
    assert await call.receive() == bytes([70])
    call.finish("remote")
    assert await call.receive() == "#"
    with pytest.raises(EOFError, match="remote"):
        await call.receive()


async def test_digit_only_backlog_is_bounded():
    call = Call(None, "test", "a", "1001")
    for _ in range(32):
        assert call._enqueue("1")
    assert call._enqueue(b"discarded")
    assert not call._enqueue("#")
    assert [await call.receive() for _ in range(32)] == ["1"] * 32


async def test_cancelled_digit_keeps_its_slot_until_ack_or_disconnect():
    sent = asyncio.Queue()

    class Sender:
        async def send(self, op, key, **data):
            await sent.put(data["Digit"])

    call = Call(Sender(), "test", "a", "1001")
    async with asyncio.timeout(1), asyncio.TaskGroup() as group:
        first = group.create_task(call.send_media("digit", Digit="1"))
        assert await sent.get() == "1"
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = group.create_task(call.send_media("digit", Digit="2"))
        await asyncio.sleep(0)
        assert sent.empty()
        call._digit_sent.set()
        assert await sent.get() == "2"
        call.finish("remote")
        assert not await second


async def test_interruption_drops_partial_packet():
    from unittest.mock import AsyncMock

    from pipecat.frames.frames import OutputAudioRawFrame

    from api.services.sip_runtime.bridge import FrameBridge

    call = AsyncMock()
    bridge = FrameBridge(call, 8000)
    half = OutputAudioRawFrame(audio=bytes(160), sample_rate=8000, num_channels=1)
    await bridge.write_frame(half)
    bridge.interrupt()
    await bridge.write_frame(half)
    call.send_media.assert_not_awaited()
    await bridge.write_frame(half)
    call.send_media.assert_awaited_once()


async def test_keypad_sequence_during_speech(helper):
    from pipecat.frames.frames import OutputAudioRawFrame, OutputDTMFUrgentFrame

    from api.services.sip_runtime.bridge import FrameBridge

    keys = "1234567890*#1234567890*#"

    async with pair(timeout=10000) as (caller, callee):
        out, inc = await connect(caller, callee)
        peer = FrameBridge(out, sample_rate=8000)
        speech = OutputAudioRawFrame(
            audio=b"\x00\x10" * 160 * 40, sample_rate=8000, num_channels=1
        )
        async with asyncio.timeout(8), asyncio.TaskGroup() as group:
            digits = group.create_task(
                peer.write_frame(OutputDTMFUrgentFrame.from_string(keys))
            )
            audio = group.create_task(peer.write_frame(speech))
            received = ""
            packets = 0
            interleaved = False
            while len(received) < len(keys) or packets < 40:
                value = await inc.receive()
                if isinstance(value, str):
                    received += value
                else:
                    assert len(value) == 320 and any(value)  # mono int16
                    packets += 1
                    if 0 < len(received) < len(keys):
                        interleaved = True
        assert digits.result() and audio.result() and interleaved
        assert received == keys
        assert not out.ended.is_set() and not inc.ended.is_set()


@pytest.mark.parametrize("disconnect", ["remote", "cancel", "end"])
async def test_call_pipeline(helper, disconnect):
    import numpy as np
    from pipecat.frames.frames import (
        EndFrame,
        InputAudioRawFrame,
        InputDTMFFrame,
        OutputAudioRawFrame,
        OutputDTMFFrame,
    )
    from pipecat.pipeline.pipeline import Pipeline
    from pipecat.pipeline.worker import PipelineWorker
    from pipecat.processors.frame_processor import FrameProcessor

    from api.services.pipecat.worker_runner import (
        run_pipeline_worker,
        wait_for_pipeline_worker_started,
    )
    from api.services.sip_runtime.bridge import CallTransport, FrameBridge

    def tone(hz):
        t = np.arange(320) / 16000
        pcm = (10000 * np.sin(2 * np.pi * hz * t)).astype(np.int16)
        return OutputAudioRawFrame(
            audio=pcm.tobytes(), sample_rate=16000, num_channels=1
        )

    def hears(frame, hz):
        if frame.sample_rate != 16000 or frame.num_channels != 1:
            return False
        samples = np.frombuffer(frame.audio, dtype=np.int16)
        spectrum = np.abs(np.fft.rfft(samples)) / len(samples)
        return spectrum.argmax() * 16000 == hz * len(samples) and spectrum.max() > 3500

    class Responder(FrameProcessor):
        async def process_frame(self, frame, direction):
            await super().process_frame(frame, direction)
            if isinstance(frame, InputAudioRawFrame):
                if hears(frame, 450):
                    await self.push_frame(tone(950))
            elif isinstance(frame, InputDTMFFrame) and frame.button.value == "5":
                await self.push_frame(OutputDTMFFrame.from_string("#"))
            else:
                await self.push_frame(frame, direction)

    async with pair(timeout=5000) as (caller, callee):
        out, inc = await connect(caller, callee)
        peer = FrameBridge(out)
        if disconnect == "remote":
            # Send keypad and >640 ms of audio before the pipeline attaches.
            for digit in "ABCD":
                assert await out.send_media("digit", Digit=digit)
            await peer.write_frame(OutputDTMFFrame.from_string("5"))
            for _ in range(48):
                await peer.write_frame(tone(450))
            assert not inc.ended.is_set()
        transport = CallTransport(inc)
        worker = PipelineWorker(
            Pipeline([transport.input(), Responder(), transport.output()]),
            enable_rtvi=False,
        )

        @transport.event_handler("on_client_disconnected")
        async def disconnected(*_):
            await worker.cancel()

        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            runner = group.create_task(run_pipeline_worker(worker))
            await wait_for_pipeline_worker_started(worker, run_task=runner)
            for _ in range(12):
                await peer.write_frame(tone(450))
            if disconnect != "remote":
                await peer.write_frame(OutputDTMFFrame.from_string("5"))
            matches = 0
            digit = None
            while matches < 5 or digit is None:
                reply = await peer.read_frame()
                if isinstance(reply, InputDTMFFrame):
                    digit = reply.button.value
                    assert digit == "#"
                elif hears(reply, 950):
                    matches += 1
            if disconnect == "remote":
                await out.hangup()
            elif disconnect == "cancel":
                await worker.cancel()
            else:
                await worker.queue_frame(EndFrame())
            await inc.ended.wait()
            await out.ended.wait()
        assert worker.has_finished()
        assert inc.reason == ("remote" if disconnect == "remote" else "hangup")
        for call in (inc, out):
            assert_free(call.rtp_port, call.rtp_port + 1)


async def test_capacity_transfer_and_shutdown(helper):
    async with pair(timeout=5000) as (caller, callee):
        first, peer = await connect(caller, callee)
        second, other = await connect(caller, callee)
        with pytest.raises(ConnectionError, match="capacity"):
            await caller.dial("a", "1002", callee.port)
        transfer, extra = await connect(caller, callee, parent=first)
        with pytest.raises(ConnectionError, match="busy"):
            await caller.dial("a", "1002", callee.port, parent=second)
        calls = (first, second, transfer, peer, other, extra)
        assert len({c.rtp_port for c in calls}) == len(calls)
        assert not any(c.ended.is_set() for c in calls)
        async with asyncio.timeout(4):
            await caller.close()
            assert not caller.ready.is_set()
            for call in calls:
                await call.ended.wait()
                assert_free(call.rtp_port, call.rtp_port + 1)
            assert all(c.reason == "remote" for c in (peer, other, extra))
    assert_free(caller.port, callee.port)


async def test_wrong_config_unknown_destination_and_missing_rtp(helper):
    async with pair(timeout=600) as (caller, callee):
        with pytest.raises(ConnectionError, match="failed"):
            await caller.dial("a", "1003", callee.port)
        with pytest.raises(ConnectionError, match="unconfirmed-timeout"):
            await caller.dial("a", "9999", callee.port)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(callee.incoming(), 0.1)
        out, inc = await connect(caller, callee)
        async with asyncio.timeout(3):
            await out.ended.wait()
            await inc.ended.wait()
        assert "missing-rtp" in (out.reason, inc.reason)
        for call in (inc, out):
            assert_free(call.rtp_port, call.rtp_port + 1)
        await connect(caller, callee)


async def test_reject_before_answer_and_remote_busy(helper):
    async with pair() as (caller, callee):
        attempt = asyncio.create_task(caller.dial("a", "1002", callee.port))
        inc = await asyncio.wait_for(callee.incoming(), 2)
        assert inc.rtp_port is None
        await inc.reject()
        with pytest.raises(ConnectionError, match="failed"):
            await attempt
        assert inc.rtp_port is None
        async with Worker(Settings(callee.settings.routes, capacity=1)) as single:
            await connect(caller, single)
            with pytest.raises(ConnectionError, match="busy"):
                await caller.dial("a", "1002", single.port)


async def test_routing_refresh_ambiguity_and_ringing_cancel(helper):
    async with pair() as (caller, callee), asyncio.timeout(6):
        original = callee.settings.routes[0]
        shared = route("1004", original.password, "shared")
        other = route("1002", "another", "other")
        await callee.refresh([original, shared, other])
        out = await caller.start_dial("a", "1002", callee.port)
        inc = await callee.incoming()
        assert inc.route == original.id
        await callee.refresh(
            [shared, original, route("1002", original.password, "duplicate")]
        )
        denied = await caller.start_dial("a", "1002", callee.port)
        await denied.ended.wait()
        assert denied.status == 403
        await out.hangup()
        await out.ended.wait()
        assert out.reason == "canceled"
        await inc.ended.wait()
        next_call = await caller.start_dial("a", "1004", callee.port)
        inbound = await callee.incoming()
        assert inbound.route == "shared"
        await inbound.reject()
        await next_call.ended.wait()
        assert next_call.status == 480


async def test_ring_timeout_cancels_the_invitation(helper):
    async with pair() as (caller, callee), asyncio.timeout(5):
        out = await caller.start_dial("a", "1002", callee.port)
        inc = await callee.incoming()
        await out.ended.wait()
        await inc.ended.wait()
        assert out.reason == "timeout"


async def test_answer_crossing_cancel_does_not_leave_a_live_dialog(helper):
    async with pair() as (caller, callee), asyncio.timeout(6):
        out = await caller.start_dial("a", "1002", callee.port)
        inc = await callee.incoming()
        await asyncio.gather(out.hangup(), inc.accept(), return_exceptions=True)
        await out.ended.wait()
        await inc.ended.wait()
        assert out.reason in {"hangup", "canceled"}
        await connect(caller, callee)


@pytest.mark.parametrize("inbound", [False, True])
async def test_dialog_uses_listener_for_alternate_contact(helper, inbound):
    import hashlib
    import re

    loop = asyncio.get_running_loop()
    host = "127.0.0.1"
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as contact,
    ):
        for sock in (peer, contact):
            sock.setblocking(False)
            sock.bind((host, 0))
        remote = f"{host}:{peer.getsockname()[1]}"
        alternate = f"{host}:{contact.getsockname()[1]}"
        sdp = (
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\n"
            "t=0 0\r\nm=audio 4000 RTP/AVP 0 101\r\na=rtpmap:0 PCMU/8000\r\n"
            "a=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-16\r\n"
        )

        async def receive(sock, prefix):
            data, source = await loop.sock_recvfrom(sock, 8192)
            assert source == listener
            assert data.startswith(prefix)
            return data.decode().split("\r\n")

        def respond(sock, request, body=""):
            headers = ["SIP/2.0 200 OK"]
            for line in request:
                if line.startswith(("Via:", "From:", "Call-ID:", "CSeq:", "To:")):
                    if line.startswith("To:") and ";tag=" not in line:
                        line += ";tag=peer"
                    headers.append(line)
            if body:
                headers.extend(
                    [
                        f"Contact: <sip:1002@{alternate}>",
                        "Content-Type: application/sdp",
                    ]
                )
            headers.extend([f"Content-Length: {len(body)}", "", body])
            sock.sendto("\r\n".join(headers).encode(), listener)

        async with Worker(Settings((route("1001"),))) as worker, asyncio.timeout(5):
            listener = (host, worker.port)
            if inbound:
                uri = f"sip:1001@{host}:{worker.port}"

                def send(method, seq, to, auth="", body=""):
                    peer.sendto(
                        (
                            f"{method} {uri} SIP/2.0\r\n"
                            f"Via: SIP/2.0/UDP {remote};branch=z9hG4bK{uuid4().hex};rport\r\n"
                            f"From: <sip:1002@{remote}>;tag=peer\r\n{to}\r\n"
                            f"Call-ID: inbound\r\nCSeq: {seq} {method}\r\n"
                            f"Contact: <sip:1002@{alternate}>\r\n{auth}"
                            f"Content-Type: application/sdp\r\nContent-Length: {len(body)}\r\n\r\n{body}"
                        ).encode(),
                        listener,
                    )

                def digest(value):
                    return hashlib.md5(
                        value.encode(), usedforsecurity=False
                    ).hexdigest()

                to = f"To: <{uri}>"
                send("INVITE", 1, to, body=sdp)
                challenge = await receive(peer, b"SIP/2.0 401")
                nonce = re.search(r'nonce="([^"]+)"', "\n".join(challenge))[1]
                response = digest(
                    f"{digest('login:dograh:test')}:{nonce}:00000001:abc:auth:{digest('INVITE:' + uri)}"
                )
                auth = (
                    f'Authorization: Digest username="login", realm="dograh", nonce="{nonce}", '
                    f'uri="{uri}", algorithm=MD5, cnonce="abc", qop=auth, nc=00000001, response="{response}"\r\n'
                )
                send("INVITE", 2, to, auth, sdp)
                call = await worker.incoming()
                await receive(peer, b"SIP/2.0 180")
                async with asyncio.TaskGroup() as group:
                    group.create_task(call.accept())
                    answer = await receive(peer, b"SIP/2.0 200")
                    send(
                        "ACK",
                        2,
                        next(line for line in answer if line.startswith("To:")),
                    )
            else:
                call = await worker.start_dial("a", "1002", peer.getsockname()[1])
                respond(peer, await receive(peer, b"INVITE "), sdp)
                await receive(contact, b"ACK ")
                await call.connected()
            await call.hangup()
            respond(contact, await receive(contact, b"BYE "))
            await call.ended.wait()
            assert call.reason == "hangup"


@pytest.mark.parametrize("final", ["crossing", "hangup", "missing", "early", "bad-sdp"])
async def test_raw_cancel_requires_invite_final(helper, final):
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.setblocking(False)
        peer.bind(("127.0.0.1", 0))
        port = peer.getsockname()[1]

        async def receive(method):
            data, addr = await loop.sock_recvfrom(peer, 8192)
            assert data.startswith(method + b" ")
            return data.decode().split("\r\n"), addr

        def respond(request, code, body=""):
            lines, addr = request
            headers = [f"SIP/2.0 {code}"]
            for line in lines:
                if line.startswith(("Via:", "From:", "Call-ID:", "CSeq:", "To:")):
                    if line.startswith("To:") and ";tag=" not in line:
                        line += ";tag=peer"
                    headers.append(line)
            headers.append(f"Contact: <sip:1002@127.0.0.1:{port}>")
            headers.extend([f"Content-Length: {len(body)}", "", body])
            peer.sendto("\r\n".join(headers).encode(), addr)

        settings = Settings((route("1001"),), ring_ms=350)
        async with Worker(settings) as caller, asyncio.timeout(4):
            call = await caller.start_dial("a", "1002", port)
            invite = await receive(b"INVITE")
            if final == "bad-sdp":
                respond(
                    invite, "200 OK", "c=IN IP4 192.0.2.1\r\nm=audio 4000 RTP/AVP 0\r\n"
                )
                await receive(b"ACK")
                respond(await receive(b"BYE"), "200 OK")
                await call.ended.wait()
                assert call.reason == "failed"
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(loop.sock_recvfrom(peer, 8192), 0.1)
                return
            if final == "early":
                await call.hangup()
            else:
                respond(invite, "180 Ringing")
                if final == "hangup":
                    await call.hangup()
                cancel = await receive(b"CANCEL")
                if final in ("crossing", "hangup"):
                    respond(invite, "200 OK")
                respond(cancel, "481 No Transaction")
                if final in ("crossing", "hangup"):
                    await receive(b"ACK")
                    respond(await receive(b"BYE"), "200 OK")
            await call.ended.wait()
            if final == "crossing":
                assert call.reason == "failed"
            elif final == "hangup":
                assert call.reason == "canceled"
            else:
                assert call.reason == "unconfirmed-timeout"


async def test_watchdog_and_independent_media_timeout(helper):
    import time

    async with (
        Worker(Settings(timeout_ms=350, idle_ms=4000)) as caller,
        Worker(Settings((route("1002"),), timeout_ms=350, idle_ms=4000)) as callee,
        asyncio.timeout(4),
    ):
        out = await caller.start_dial(
            "a",
            "1002",
            callee.port,
            credentials=route("1001"),
            until=int(time.time() * 1000) + 1200,
        )
        inc = await callee.incoming()
        await inc.accept()
        await out.connected()
        await asyncio.sleep(0.6)
        assert not out.ended.is_set()
        await out.ended.wait()
        assert out.reason == "hangup"
        await inc.ended.wait()
        assert inc.reason == "remote"


async def test_real_sender_long_repeated_digits(helper):
    from pipecat.frames.frames import OutputDTMFFrame
    from pipecat.pipeline.pipeline import Pipeline
    from pipecat.pipeline.worker import PipelineWorker
    from pipecat.processors.frame_processor import FrameDirection

    from api.services.pipecat.worker_runner import (
        run_pipeline_worker,
        wait_for_pipeline_worker_started,
    )
    from api.services.sip_runtime.bridge import CallTransport

    async with pair(timeout=20000) as (caller, callee):
        out, inc = await connect(caller, callee)
        transport = CallTransport(out, write_timeout_secs=1)
        keys = "5500#" * 12 + "5500"
        with pytest.raises(ValueError):
            await transport.output().process_frame(
                OutputDTMFFrame.from_string(keys + "5"), FrameDirection.DOWNSTREAM
            )
        connected = asyncio.Event()

        @transport.event_handler("on_client_connected")
        async def ready(*_):
            connected.set()

        worker = PipelineWorker(
            Pipeline([transport.input(), transport.output()]), enable_rtvi=False
        )
        async with asyncio.timeout(18), asyncio.TaskGroup() as group:
            runner = group.create_task(run_pipeline_worker(worker))
            await wait_for_pipeline_worker_started(worker, run_task=runner)
            assert connected.is_set()
            await worker.queue_frame(OutputDTMFFrame.from_string(keys))
            received = ""
            while len(received) < len(keys):
                frame = await inc.receive()
                if isinstance(frame, str):
                    received += frame
            assert received == keys
            await worker.cancel()


async def test_second_route_and_parent_cleanup(helper):
    async with pair() as (_, callee):
        settings = Settings((route("1004", "other", login="bob"),), capacity=1)
        async with (
            Worker(settings) as sender,
            asyncio.timeout(4),
            asyncio.TaskGroup() as group,
        ):
            original = group.create_task(sender.dial("a", "1003", callee.port))
            peer = await callee.incoming()
            assert peer.number == "1004" and peer.route == "b"
            await peer.accept()
            parent = await original
            child = group.create_task(
                sender.dial("a", "1003", callee.port, parent=parent)
            )
            extra = await callee.incoming()
            await extra.accept()
            leg = await child
            await peer.hangup()
            for call in (parent, peer, leg, extra):
                await call.ended.wait()
            assert leg.reason == "hangup" and extra.reason == "remote"


async def test_helper_death_clears_readiness(helper):
    async with pair() as (caller, callee):
        call, _ = await connect(caller, callee)
        caller._process.kill()
        await asyncio.wait_for(caller.stopped.wait(), 2)
        assert not caller.ready.is_set()
        assert call.ended.is_set() and call.reason == "disconnected"
        with pytest.raises(EOFError):
            await call.receive()


def test_dev_worker_is_opt_in():
    from scripts.dev import build_procs

    ident = {"ui_port": 3000, "api_port": 8000}
    assert "sip" not in {p.name for p in build_procs(ident, {}, {})}
    procs = build_procs(ident, {"DOGRAH_SIP_ENABLED": "1"}, {})
    sip = [p for p in procs if p.name == "sip"]
    assert len(sip) == 1 and sip[0].cmd[1:] == ["-m", "api.services.sip_runtime"]


async def test_invalid_settings_and_port_conflict(helper):
    first = route("1001")
    assert first.password not in repr(first)
    for invalid in (
        Settings((first, route("1002", login="bob"))),
        Settings((route("1002@other.invalid"),)),
        Settings(codec="invalid"),
        Settings(capacity=0),
    ):
        with pytest.raises(ConnectionError):
            async with Worker(invalid):
                pytest.fail("accepted invalid configuration")
    async with Worker(Settings()) as worker:
        with pytest.raises(ConnectionError):
            async with Worker(Settings(port=worker.port)):
                pytest.fail("reused a live listener")


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal semantics")
async def test_worker_entrypoint_sigterm(helper):
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "api.services.sip_runtime",
        env={**os.environ, "DOGRAH_SIP_ENABLED": "1"},
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert b"ready" in await asyncio.wait_for(proc.stdout.readline(), 5)
        proc.terminate()
        assert await asyncio.wait_for(proc.wait(), 4) == 0
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
