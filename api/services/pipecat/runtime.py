"""Shared process services for API and native voice workers."""

from contextlib import asynccontextmanager

from loguru import logger

from api.constants import REDIS_URL
from api.services.pipecat.prompt_cache import close_prompt_cache
from api.services.pipecat.recording_audio_cache import handle_recording_cache_sync
from api.services.pipecat.tracing_config import (
    handle_langfuse_sync,
    load_all_org_langfuse_credentials,
)
from api.services.pipecat.tts_cache.runtime import close_speech_cache
from api.services.worker_sync.manager import (
    WorkerSyncManager,
    set_worker_sync_manager,
)
from api.services.worker_sync.protocol import WorkerSyncEventType
from api.tasks.arq import get_arq_redis


@asynccontextmanager
async def voice_runtime(finish_pending=None):
    from api.services import account_policy

    # warmup arq pool
    await get_arq_redis()

    # Subscribe before the initial snapshot so changes during startup are heard.
    sync_manager = WorkerSyncManager(REDIS_URL)
    sync_manager.register(
        WorkerSyncEventType.LANGFUSE_CREDENTIALS, handle_langfuse_sync
    )
    sync_manager.register(WorkerSyncEventType.RECORDINGS, handle_recording_cache_sync)
    await sync_manager.start()
    try:
        await load_all_org_langfuse_credentials()
    except BaseException:
        await sync_manager.stop()
        raise
    set_worker_sync_manager(sync_manager)

    from api.services.observability import (
        loop_exceptions,
        loop_lag,
        metrics,
        mps_voice,
    )
    from api.services.observability.call_events import (
        delivery as call_event_delivery,
    )

    call_event_delivery.start()

    # Event-loop lag gauge — per-pod saturation signal read off
    # /health/active-calls during autoscaling load tests.
    mps_voice.start()
    metrics.start()
    runtime = metrics.get_runtime()
    if runtime is not None:
        from api.db import db_client

        database_metrics = db_client.instrument_database(
            runtime.provider.get_meter("dograh.database")
        )
    loop_lag.start()
    # Routes exceptions that escape tasks and timer callbacks; demotes one
    # known aioice teardown race and leaves everything else at ERROR.
    loop_exceptions.install()

    try:
        await account_policy.start()
        yield  # Run app
    finally:
        logger.info("Starting graceful shutdown...")
        await account_policy.stop()
        if finish_pending:
            await finish_pending()
        await call_event_delivery.shutdown()
        await mps_voice.shutdown()
        try:
            await sync_manager.stop()
        finally:
            try:
                try:
                    await close_speech_cache()
                finally:
                    await close_prompt_cache()
            finally:
                await loop_lag.stop()
                if runtime is not None:
                    database_metrics.close()
                metrics.stop()
