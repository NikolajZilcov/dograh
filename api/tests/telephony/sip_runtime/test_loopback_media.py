"""Native media integration: one Pipecat stack per process, no carrier or model.

Calls target loopback; baresip can still bind RTP sockets on all interfaces.
Use only synthetic audio and run on an isolated host.
"""

import asyncio
import json
import socket
import subprocess
import sys
from contextlib import contextmanager
from uuid import uuid4

import pytest

HOST = "127.0.0.1"
APP_RATE = 16000
WIRE_RATE = 8000
TEST_HEADER = "X-Loopback-Test"


async def _send_tone(conn, send_hz):
    import numpy as np
    from pipecat.audio.utils import create_stream_resampler

    tx = create_stream_resampler()
    # Both tones have an integer number of cycles per 20 ms packet.
    t = np.arange(APP_RATE // 50) / APP_RATE
    tone = (10000 * np.sin(2 * np.pi * send_hz * t)).astype(np.int16).tobytes()
    pending = b""
    packet_bytes = WIRE_RATE // 50 * 2
    while True:
        await asyncio.sleep(0.01)
        assert conn.has_active_call
        info = conn.audio_info()
        if not info or not info.tx_ready:
            continue
        assert info.tx_sample_rate == WIRE_RATE and info.tx_channels == 1
        if info.tx_buffered < 3 * packet_bytes:
            if not pending:
                pending = await tx.resample(tone, APP_RATE, WIRE_RATE)
                assert len(pending) == packet_bytes
            pending = pending[conn.write_audio(pending) :]


async def _receive_tone(conn, receive_hz):
    import numpy as np
    from pipecat.audio.utils import create_stream_resampler

    rx = create_stream_resampler()
    received = bytearray()
    matches = 0
    window = APP_RATE // 10
    while matches < 3:
        await asyncio.sleep(0.01)
        assert conn.has_active_call
        info = conn.audio_info()
        if not info or not info.rx_ready:
            continue
        assert info.rx_sample_rate == WIRE_RATE and info.rx_channels == 1
        pcm = conn.read_audio(WIRE_RATE // 10 * 2)
        if not pcm:
            continue
        converted = await rx.resample(pcm, WIRE_RATE, APP_RATE)
        assert len(converted) == 2 * len(pcm)
        received.extend(converted)
        # 100 ms gives 10 Hz bins. Require sustained remote signal, not
        # silence, a local echo, or a single transient during startup.
        while len(received) >= 2 * window:
            samples = np.frombuffer(received[: 2 * window], dtype=np.int16)
            del received[: 2 * window]
            spectrum = np.abs(np.fft.rfft(samples)) * 2 / window
            if spectrum.argmax() == receive_hz // 10 and spectrum.max() > 4000:
                matches += 1
            else:
                matches = 0


async def _endpoint(control, port, codec, token, target_port):
    from pipecat.transports.sip.connection import SIPConnection

    caller = target_port is not None
    conn = SIPConnection(
        user="1001" if caller else "1002",
        domain=HOST,
        reg_interval=0,
        net_interface=HOST,
        sip_port=port,
        audio_codecs=(codec,),
        dtmf_mode="rtpevent",
        expose_headers=(TEST_HEADER,),
        route_inbound=not caller,
        extra_config=("rtp_ports 20000-20998" if caller else "rtp_ports 21000-21998",),
    )
    established = asyncio.Queue()
    digits = asyncio.Queue()
    closed = asyncio.Queue()

    @conn.event_handler("incoming")
    async def incoming(connection, data):
        # Test fixture only: don't answer unrelated traffic on the test port.
        if data["sipHeaders"].get(TEST_HEADER) != token:
            await connection.reject(403)
            return
        await connection.answer()

    @conn.event_handler("call_established")
    async def connected(connection, data):
        established.put_nowait(data)

    @conn.event_handler("dtmf")
    async def digit(connection, event, session_id):
        digits.put_nowait((event.digit, session_id))

    @conn.event_handler("call_closed")
    async def ended(connection, data):
        closed.put_nowait(data)

    loop = asyncio.get_running_loop()
    control.setblocking(False)
    await conn.connect()
    try:
        await loop.sock_sendall(control, b"ready\n")
        if caller:
            await conn.dial(
                f"sip:1002@{HOST}:{target_port}", headers={TEST_HEADER: token}
            )
        data = await asyncio.wait_for(established.get(), 10)
        assert data["direction"] == ("out" if caller else "in")
        assert data["sessionId"] == conn.session_id
        assert data["sipCallId"]
        send_hz, receive_hz = (450, 950) if caller else (950, 450)
        # Keep transmitting until both sides have verified the other tone.
        async with asyncio.timeout(10), asyncio.TaskGroup() as group:
            sender = group.create_task(_send_tone(conn, send_hz))
            await _receive_tone(conn, receive_hz)
            await loop.sock_sendall(control, data["sipCallId"].encode() + b"\n")
            command = await loop.sock_recv(control, 1)
            assert command == b"d"
            sender.cancel()

        await conn.send_dtmf("5" if caller else "#")
        assert await asyncio.wait_for(digits.get(), 5) == (
            "#" if caller else "5",
            data["sessionId"],
        )
        await loop.sock_sendall(control, b"digit\n")
        command = await loop.sock_recv(control, 1)
        assert command in (b"h", b"w")
        if command == b"h":
            await conn.hangup()
        end = await asyncio.wait_for(closed.get(), 5)
        assert end["established"] and end["sessionId"] == data["sessionId"]
        assert end["sipCallId"] == data["sipCallId"]
        assert not conn.has_active_call
        assert conn.final_stats.tx_packets > 0 and conn.final_stats.rx_packets > 0
    finally:
        await conn.disconnect()
    assert not conn.is_connected
    # Check before process exit, which would otherwise mask socket leaks.
    for kind in (socket.SOCK_DGRAM, socket.SOCK_STREAM):
        with socket.socket(socket.AF_INET, kind) as check:
            check.bind((HOST, port))


@contextmanager
def _start(codec, token, target_port=None):
    from api.tests.telephony.sip_runtime.ports import sip_port

    port = sip_port()
    parent, child = socket.socketpair()
    with parent, child, parent.makefile("rb") as events:
        parent.settimeout(20)
        args = [child.fileno(), port, codec, token, target_port]
        with subprocess.Popen(
            [sys.executable, "-I", __file__, json.dumps(args)],
            pass_fds=(child.fileno(),),
        ) as process:
            child.close()
            try:
                assert events.readline() == b"ready\n"
                yield port, parent, events
                assert process.wait(timeout=10) == 0
            finally:
                if process.poll() is None:
                    process.kill()


@pytest.mark.sip
@pytest.mark.parametrize("codec", ["pcmu", "pcma"])
@pytest.mark.parametrize("hangup", ["caller", "callee"])
def test_two_way_media(codec, hangup):
    pytest.importorskip("baresip")
    token = uuid4().hex
    with (
        _start(codec, token) as (port, callee, inbound),
        _start(codec, token, port) as (other_port, caller, outbound),
    ):
        assert port != other_port
        call_id = inbound.readline().strip()
        assert call_id and outbound.readline().strip() == call_id
        for endpoint in (caller, callee):
            endpoint.sendall(b"d")
        assert inbound.readline() == outbound.readline() == b"digit\n"
        caller.sendall(b"h" if hangup == "caller" else b"w")
        callee.sendall(b"h" if hangup == "callee" else b"w")


if __name__ == "__main__":
    fd, *args = json.loads(sys.argv[1])
    with socket.socket(fileno=fd) as control:
        asyncio.run(_endpoint(control, *args))
