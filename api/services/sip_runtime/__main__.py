"""Optional worker entry point. No carrier routes until live admission is verified."""

import asyncio
import os
import signal
import sys

from .config import deployment
from .health import beat, healthy
from .worker import Settings, Worker


async def serve():
    config = deployment()
    if len(sys.argv) > 1:
        op = sys.argv[1]
        if op in ("live", "ready"):
            raise SystemExit(0 if healthy(op == "ready") else 1)
        if op not in ("drain", "resume") or len(sys.argv) != 3:
            raise SystemExit("Expected live | ready | drain ID | resume ID")
        from api.services.telephony.providers.didww.presence import key
        from api.tasks.arq import get_arq_redis

        target = config.select(sys.argv[2])
        if not target:
            raise SystemExit("Unknown endpoint")
        redis = await get_arq_redis()
        flag = key(config, target) + ":drain"
        if op == "drain":
            await redis.set(flag, "1")
        else:
            await redis.delete(flag)
        return
    stop = asyncio.Event()
    force = asyncio.Event()
    loop = asyncio.get_running_loop()

    def shutdown():
        (force if stop.is_set() else stop).set()
        if config.endpoints:
            beat(False)

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: loop.call_soon_threadsafe(shutdown))
    if config.port:
        from api.services.pipecat.runtime import voice_runtime
        from api.services.telephony.providers.didww.calls import Manager

        endpoint, network, capacity, drain = None, None, 2, 0
        if config.endpoints:
            endpoint, network, capacity, drain = config.worker(os.environ)
        settings = Settings(
            timeout_ms=10000,
            ring_ms=45000,
            ack_ms=5000,
            idle_ms=30000,
            capacity=capacity,
            network=network,
            port=endpoint.port if endpoint else 0,
        )
        async with voice_runtime(), Worker(settings) as worker:
            print(f"SIP {config.mode} listener: {worker.port}", flush=True)
            await Manager(worker, config.port, endpoint=endpoint, drain=drain).serve(
                stop, force
            )
        return
    async with Worker(Settings()) as worker:
        print("SIP worker ready (loopback only)", flush=True)
        beat(True)
        requested = asyncio.create_task(stop.wait())
        failed = asyncio.create_task(worker.stopped.wait())
        try:
            while not requested.done() and not failed.done():
                beat(True)
                await asyncio.wait(
                    (requested, failed), timeout=3, return_when=asyncio.FIRST_COMPLETED
                )
            if failed.done():
                raise SystemExit("SIP helper exited unexpectedly")
        finally:
            requested.cancel()
            failed.cancel()


if __name__ == "__main__" and os.getenv("DOGRAH_SIP_ENABLED") == "1":
    try:
        asyncio.run(serve())
    except ValueError:
        raise SystemExit("Invalid SIP settings") from None
