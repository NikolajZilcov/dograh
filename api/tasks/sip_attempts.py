"""Recover stale submissions and replay unacknowledged terminal reports."""


async def sweep_sip_attempts(ctx):
    from api.db import db_client
    from api.services.telephony.providers.didww.outcomes import report, status_for

    await db_client.recover_sip()
    for _ in range(100):
        if not await report():
            break
    await db_client.recover_sip_transfers(status_for)
