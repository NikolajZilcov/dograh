"""Pipecat frame adapter for one call. Import only when attaching media."""

import asyncio
import base64

from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import (
    InputAudioRawFrame,
    InputDTMFFrame,
    InterruptionFrame,
    OutputAudioRawFrame,
    OutputDTMFFrame,
    OutputDTMFUrgentFrame,
)
from pipecat.transports.base_input import BaseInputTransport
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transports.base_transport import BaseTransport, TransportParams

from .worker import Call

PACKET_BYTES = 320  # 20 ms of mono 8 kHz int16 PCM


async def _forward(source: Call, target: Call):
    while True:
        value = await source.receive(bridged=True)
        if isinstance(value, bytes):
            sent = await target.send_media(
                "audio", PCM=base64.b64encode(value).decode("ascii"), Bridged=True
            )
        else:
            sent = await target.send_media("digit", Digit=value, Bridged=True)
        if not sent:
            return


async def bridge_calls(parent: Call, child: Call):
    """Use native 8 kHz packets; the Pipecat reader no longer owns the FIFO."""
    await parent.worker.send("detach", parent.id)
    pumps = [
        asyncio.create_task(_forward(parent, child)),
        asyncio.create_task(_forward(child, parent)),
    ]
    try:
        done, _ = await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    except EOFError:
        pass
    finally:
        for task in pumps:
            task.cancel()
        await asyncio.gather(*pumps, return_exceptions=True)


class FrameBridge:
    def __init__(self, call: Call, sample_rate: int = 16000):
        self.call = call
        self.sample_rate = sample_rate
        self._rx = create_stream_resampler()
        self._tx = create_stream_resampler()
        self._pending = bytearray()
        self._next_packet = 0.0
        self._digits = asyncio.Lock()

    def interrupt(self):
        self._pending.clear()
        self._tx = create_stream_resampler()
        self._next_packet = 0.0

    async def read_frame(self):
        while isinstance(value := await self.call.receive(), str):
            try:
                button = KeypadEntry(value)
            except ValueError:
                # RFC 4733 also supports A-D, unlike Pipecat's phone keypad.
                continue
            return InputDTMFFrame(button=button)
        audio = await self._rx.resample(value, 8000, self.sample_rate)
        return InputAudioRawFrame(
            audio=audio, sample_rate=self.sample_rate, num_channels=1
        )

    async def write_frame(self, frame) -> bool:
        if isinstance(frame, (OutputDTMFFrame, OutputDTMFUrgentFrame)):
            async with self._digits:
                for digit in frame.to_string():
                    if not await self.call.send_media("digit", Digit=digit):
                        return False
            return True
        if not isinstance(frame, OutputAudioRawFrame):
            return False
        if frame.num_channels != 1 or len(frame.audio) % 2:
            raise ValueError("Expected mono int16 PCM")
        self._pending.extend(
            await self._tx.resample(frame.audio, frame.sample_rate, 8000)
        )
        while len(self._pending) >= PACKET_BYTES:
            # Keep large TTS frames from overflowing the bounded RTP writer.
            loop = asyncio.get_running_loop()
            await asyncio.sleep(max(0, self._next_packet - loop.time()))
            self._next_packet = max(loop.time(), self._next_packet) + 0.02
            if len(self._pending) < PACKET_BYTES:
                break
            payload = base64.b64encode(self._pending[:PACKET_BYTES]).decode("ascii")
            del self._pending[:PACKET_BYTES]
            if not await self.call.send_media("audio", PCM=payload):
                return False
        return True


class _CallInput(BaseInputTransport):
    def __init__(self, params: TransportParams, bridge: FrameBridge, transport):
        super().__init__(params)
        self._bridge = bridge
        self._transport = transport
        self._reader: asyncio.Task | None = None

    async def start(self, frame):
        await super().start(frame)
        await self.set_transport_ready(frame)
        if self._reader is None:
            await self._transport._call_event_handler("on_client_connected", None)
            self._reader = self.create_task(self._receive())

    async def _receive(self):
        try:
            while True:
                frame = await self._bridge.read_frame()
                if isinstance(frame, InputAudioRawFrame):
                    await self.push_audio_frame(frame)
                else:
                    await self.push_frame(frame)
        except EOFError:
            reason = self._bridge.call.reason
            if reason == "hangup":
                await self._transport._call_event_handler(
                    "on_client_disconnected", None, local_stop=True
                )
            elif reason == "remote":
                await self._transport._call_event_handler(
                    "on_client_disconnected", None
                )
            else:
                await self.push_error(
                    f"SIP terminated: {reason}", force_treat_as_permanent=True
                )
        except (ValueError, RuntimeError, OSError) as exc:
            await self.push_error(
                "SIP input failed", exception=exc, force_treat_as_permanent=True
            )

    async def cleanup(self):
        try:
            if self._reader is not None:
                await self.cancel_task(self._reader)
            # One owner, after graceful output drain or immediate cancellation.
            if not self._bridge.call.handed_off:
                await self._bridge.call.hangup()
        finally:
            await super().cleanup()


class _CallOutput(BaseOutputTransport):
    def __init__(self, params: TransportParams, bridge: FrameBridge):
        super().__init__(params)
        self._bridge = bridge

    async def start(self, frame):
        await super().start(frame)
        await self.set_transport_ready(frame)

    async def process_frame(self, frame, direction):
        if isinstance(frame, InterruptionFrame):
            self._bridge.interrupt()
        if isinstance(frame, (OutputDTMFFrame, OutputDTMFUrgentFrame)):
            digits = frame.to_string()
            if len(digits) > 64:
                raise ValueError("At most 64 digits per SIP frame")
            # Pipecat bounds each sender write, not the whole sequence.
            for digit in digits:
                part = type(frame).from_string(digit)
                part.transport_destination = frame.transport_destination
                await super().process_frame(part, direction)
            return
        await super().process_frame(frame, direction)

    def _supports_native_dtmf(self) -> bool:
        return True

    async def write_frame(self, frame) -> bool:
        return await self._bridge.write_frame(frame)


class CallTransport(BaseTransport):
    """Attach an already connected helper call to a single Pipecat pipeline."""

    def __init__(self, call: Call, sample_rate: int = 16000, **options):
        super().__init__()
        self._register_event_handler("on_client_connected", sync=True)
        self._register_event_handler("on_client_disconnected", sync=True)
        self._call = call
        bridge = FrameBridge(call, sample_rate)
        params = TransportParams(
            audio_in_enabled=True,
            audio_in_sample_rate=sample_rate,
            audio_out_enabled=True,
            audio_out_sample_rate=sample_rate,
            audio_out_10ms_chunks=2,
            audio_out_end_silence_secs=0,
            **options,
        )
        self._input = _CallInput(params, bridge, self)
        self._output = _CallOutput(params, bridge)

    @property
    def handoff_at(self):
        return self._call.handoff_at

    def input(self) -> BaseInputTransport:
        return self._input

    def output(self) -> BaseOutputTransport:
        return self._output
