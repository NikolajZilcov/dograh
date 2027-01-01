"""Normalize local leg evidence, never inferring carrier success from worker loss."""

UNCERTAIN = {
    "owner-lost",
    "unconfirmed-timeout",
    "disconnected",
    "cleanup-failed",
    "backpressure",
}


def status_for(row):
    if row.state != "ended":
        return "in-progress" if row.connected_at else row.state
    if row.end_reason in UNCERTAIN:
        return "error"
    if row.connected_at:
        return "completed"
    if row.end_reason in ("canceled", "hangup", "shutdown"):
        return "canceled"
    if row.sip_status in (486, 600):
        return "busy"
    if row.sip_status in (408, 480) or row.end_reason == "timeout":
        return "no-answer"
    return "failed"


async def report(key=None):
    from api.db import db_client
    from api.services.telephony.status_processor import (
        StatusCallbackRequest,
        _process_status_update,
    )

    row = await db_client.claim_sip_report(key)
    if not row:
        return False
    if row.end_reason in (
        "expired",
        "paused",
        "unplaced",
        "deferred",
    ) and await db_client.defer_undialed_sip(row.id):
        from api.services.campaign.campaign_call_dispatcher import (
            campaign_call_dispatcher,
        )

        await campaign_call_dispatcher.release_call_slot(row.workflow_run_id)
        await db_client.reported_sip(row.id)
        return True
    duration = (
        (row.ended_at - row.connected_at).total_seconds() if row.connected_at else 0
    )
    await _process_status_update(
        row.workflow_run_id,
        StatusCallbackRequest(
            call_id=row.id,
            status=status_for(row),
            duration=str(max(0, int(duration))),
            extra={"SipResponseCode": row.sip_status, "sip_end_reason": row.end_reason},
        ),
        local_loss=row.end_reason in UNCERTAIN,
        connected_interruption=bool(row.connected_at and row.end_reason in UNCERTAIN),
    )
    await db_client.reported_sip(row.id)
    return True
