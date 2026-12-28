"""Pipecat frame adapter for one call. Import only when attaching media."""

import asyncio
import base64

from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import (
    CancelWorkerFrame,
    InputAudioRawFrame,
    InputDTMFFrame,
    OutputAudioRawFrame,
    OutputDTMFFrame,
    OutputDTMFUrgentFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.transports.base_input import BaseInputTransport
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transports.base_transport import BaseTransport, TransportParams

from .worker import Call

PACKET_BYTES = 320  # 20 ms of mono 8 kHz int16 PCM


class FrameBridge:
    def __init__(self, call: Call, sample_rate: int = 16000):
        self.call = call
        self.sample_rate = sample_rate
        self._rx = create_stream_resampler()
        self._tx = create_stream_resampler()
        self._pending = bytearray()
        self._next_packet = 0.0
        self._digits = asyncio.Lock()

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
            payload = base64.b64encode(self._pending[:PACKET_BYTES]).decode("ascii")
            del self._pending[:PACKET_BYTES]
            if not await self.call.send_media("audio", PCM=payload):
                return False
        return True


class _CallInput(BaseInputTransport):
    def __init__(self, params: TransportParams, bridge: FrameBridge):
        super().__init__(params)
        self._bridge = bridge
        self._reader: asyncio.Task | None = None

    async def start(self, frame):
        await super().start(frame)
        await self.set_transport_ready(frame)
        if self._reader is None:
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
            await self.push_frame(CancelWorkerFrame(), FrameDirection.UPSTREAM)
        except (ValueError, RuntimeError, OSError) as exc:
            await self.push_error("SIP input failed", exception=exc, fatal=True)

    async def cleanup(self):
        try:
            if self._reader is not None:
                await self.cancel_task(self._reader)
            # One owner, after graceful output drain or immediate cancellation.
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

    def _supports_native_dtmf(self) -> bool:
        return True

    async def write_frame(self, frame) -> bool:
        return await self._bridge.write_frame(frame)


class CallTransport(BaseTransport):
    """Attach an already connected helper call to a single Pipecat pipeline."""

    def __init__(self, call: Call, sample_rate: int = 16000):
        super().__init__()
        bridge = FrameBridge(call, sample_rate)
        params = TransportParams(
            audio_in_enabled=True,
            audio_in_sample_rate=sample_rate,
            audio_out_enabled=True,
            audio_out_sample_rate=sample_rate,
            audio_out_10ms_chunks=2,
            audio_out_end_silence_secs=0,
        )
        self._input = _CallInput(params, bridge)
        self._output = _CallOutput(params, bridge)

    def input(self) -> BaseInputTransport:
        return self._input

    def output(self) -> BaseOutputTransport:
        return self._output
