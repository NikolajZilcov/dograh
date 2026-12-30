"""Optional worker entry point. No carrier routes until live admission is verified."""

import asyncio
import os
import signal

from .worker import Settings, Worker


async def serve():
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    if os.getenv("DOGRAH_DIDWW_LOOPBACK_PORT"):
        from api.services.pipecat.runtime import voice_runtime
        from api.services.telephony.providers.didww.calls import Manager
        from api.services.telephony.providers.didww.setup import loopback_port

        port = loopback_port()
        if not port:
            raise SystemExit("Invalid test peer port")
        settings = Settings(timeout_ms=10000, ring_ms=45000, ack_ms=5000, idle_ms=30000)
        async with voice_runtime(), Worker(settings) as worker:
            print(f"SIP loopback listener: {worker.port}", flush=True)
            await Manager(worker, port).serve(stop)
        return
    async with Worker(Settings()) as worker:
        print("SIP worker ready (loopback only)", flush=True)
        requested = asyncio.create_task(stop.wait())
        failed = asyncio.create_task(worker.stopped.wait())
        try:
            await asyncio.wait((requested, failed), return_when=asyncio.FIRST_COMPLETED)
            if failed.done():
                raise SystemExit("SIP helper exited unexpectedly")
        finally:
            requested.cancel()
            failed.cancel()


if __name__ == "__main__" and os.getenv("DOGRAH_SIP_ENABLED") == "1":
    asyncio.run(serve())
