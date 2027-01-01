"""One durable submission per run/contact. A dial claim never returns to the queue."""

from datetime import timedelta

from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import DBAPIError

from api.db.base_client import BaseDBClient
from api.db.models import (
    CampaignModel,
    OrganizationModel,
    QueuedRunModel,
)
from api.db.models import SipCallAttemptModel as Attempt
from api.db.models import TelephonyConfigurationModel as Config
from api.db.models import TelephonyPhoneNumberModel as Number
from api.db.models import WorkflowModel as Workflow
from api.db.models import WorkflowRunModel as Run
from api.db.workflow_run_client import WorkflowRunClient, matches_outbound_attempt

LEASE = timedelta(seconds=30)
LIVE = ("ringing", "dialing", "connected")


def _owned(key, owner):
    return (
        Attempt.id == key,
        Attempt.worker_id == owner,
        Attempt.lease_expires_at > func.clock_timestamp(),
        Attempt.state.in_(LIVE),
    )


async def lock_sip_config(session, org, config_id, provider):
    config = await session.scalar(
        select(Config)
        .where(
            Config.id == config_id,
            Config.organization_id == org,
            Config.organization_id.in_(OrganizationModel.active_ids()),
            Config.inactive.is_(False),
            Config.provider == provider,
        )
        .with_for_update(nowait=True)
    )
    numbers = (
        await session.scalars(
            select(Number)
            .where(
                Number.organization_id == org,
                Number.telephony_configuration_id == config_id,
                Number.is_active.is_(True),
            )
            .with_for_update(nowait=True)
        )
    ).all()
    return config, numbers


class SipAdmissionDeferred(Exception):
    """The transaction has not submitted a call."""


async def _dispatch_state(session, run, config_id, org, *, nowait=False):
    if not run.campaign_id:
        return "running" if run.queued_run_id is None else None
    return await session.scalar(
        select(CampaignModel.state)
        .join(QueuedRunModel, QueuedRunModel.campaign_id == CampaignModel.id)
        .where(
            QueuedRunModel.id == run.queued_run_id,
            QueuedRunModel.state.in_(("processing", "processed")),
            CampaignModel.id == run.campaign_id,
            CampaignModel.organization_id == org,
            CampaignModel.state.in_(("running", "paused")),
            CampaignModel.telephony_configuration_id == config_id,
        )
        .with_for_update(nowait=nowait)
    )


def _end(row, reason):
    row.state = "ended"
    row.end_reason = reason
    row.ended_at = func.clock_timestamp()
    row.report_after = func.clock_timestamp()


class SipAttemptClient(BaseDBClient):
    async def sip_routes(self, provider, *, address=None):
        """Authenticated receiver candidates across tenants, never a public lookup."""
        query = (
            select(Config, Number, Workflow)
            .join(Number, Number.telephony_configuration_id == Config.id)
            .join(Workflow, Workflow.id == Number.inbound_workflow_id)
            .where(
                Config.provider == provider,
                Config.organization_id.in_(OrganizationModel.active_ids()),
                Config.inactive.is_(False),
                Number.organization_id == Config.organization_id,
                Number.is_active.is_(True),
                Workflow.organization_id == Config.organization_id,
                Workflow.status == "active",
            )
            .order_by(Number.id)
        )
        if address:
            query = query.where(Number.address_normalized == address)
        async with self.async_session() as session:
            return (await session.execute(query)).all()

    async def submit_sip(
        self,
        key,
        run_id,
        org,
        config_id,
        provider,
        token,
        caller,
        destination,
        capacity,
        owners=None,
    ):
        async with self.async_session() as session:
            run = await WorkflowRunClient._lock_outbound_start(
                session, run_id, org, provider, config_id
            )
            if (
                not run
                or not matches_outbound_attempt(run, token)
                or run.initial_context.get("called_number", destination) != destination
            ):
                raise ValueError("Invalid or stale SIP attempt")
            state = await _dispatch_state(session, run, config_id, org)
            if not state:
                raise ValueError("Invalid campaign dispatch")
            if state == "paused":
                raise SipAdmissionDeferred

            # Serialize the count and
            # reservation; a presence heartbeat alone cannot bound a burst.
            await session.execute(
                select(func.pg_advisory_xact_lock(func.hashtext("sip:admission")))
            )
            live = Attempt.state.in_(LIVE)
            if owners is not None:
                live = live & Attempt.worker_id.in_(owners)
            reserved = await session.scalar(
                select(func.count())
                .select_from(Attempt)
                .where(or_(Attempt.state == "queued", live))
            )
            if reserved >= capacity:
                raise SipAdmissionDeferred
            run.gathered_context = {**run.gathered_context, "call_id": key}
            run.initial_context = {
                **run.initial_context,
                "caller_number": caller,
                "called_number": destination,
            }
            session.add(
                Attempt(
                    id=key,
                    workflow_run_id=run_id,
                    organization_id=org,
                    telephony_configuration_id=config_id,
                    direction="outbound",
                    state="queued",
                    queued_run_id=run.queued_run_id,
                    from_number=caller,
                    to_number=destination,
                    dial_before=func.clock_timestamp() + LEASE,
                )
            )
            await session.commit()

    async def register_inbound_sip(
        self, key, run_id, org, config_id, owner, caller, destination, sip_id
    ):
        async with self.async_session() as session:
            session.add(
                Attempt(
                    id=key,
                    workflow_run_id=run_id,
                    organization_id=org,
                    telephony_configuration_id=config_id,
                    direction="inbound",
                    state="ringing",
                    worker_id=owner,
                    lease_expires_at=func.clock_timestamp() + LEASE,
                    from_number=caller,
                    to_number=destination,
                    sip_call_id=sip_id,
                )
            )
            await session.commit()

    async def sip_attempt(self, key, org, config_id):
        async with self.async_session() as session:
            return await session.scalar(
                select(Attempt).where(
                    Attempt.id == key,
                    Attempt.organization_id == org,
                    Attempt.telephony_configuration_id == config_id,
                )
            )

    async def cancel_sip(self, key, org, config_id):
        async with self.async_session() as session:
            result = await session.execute(
                update(Attempt)
                .where(
                    Attempt.id == key,
                    Attempt.organization_id == org,
                    Attempt.telephony_configuration_id == config_id,
                    Attempt.state != "ended",
                )
                .values(cancel_requested=True)
            )
            await session.commit()
            return bool(result.rowcount)

    async def sip_waiting(self, prefix):
        async with self.async_session() as session:
            return await session.scalar(
                select(Attempt.id)
                .where(
                    Attempt.state == "queued",
                    Attempt.id.startswith(prefix),
                    func.length(Attempt.id) == len(prefix) + 32,
                )
                .limit(1)
            )

    async def claim_sip(self, owner, provider, authorize, prefix=None):
        """Validate under lock; return private credentials only to the winner."""
        async with self.async_session() as session:
            skipped = []
            while True:
                row = await session.scalar(
                    select(Attempt)
                    .join(Run)
                    .where(
                        Attempt.state == "queued",
                        Run.mode == provider,
                        Attempt.id.not_in(skipped),
                        *(
                            [
                                Attempt.id.startswith(prefix),
                                func.length(Attempt.id) == len(prefix) + 32,
                            ]
                            if prefix
                            else []
                        ),
                    )
                    .order_by(Attempt.dial_before)
                    .limit(1)
                    .with_for_update(skip_locked=True, of=Attempt)
                )
                if not row:
                    return None
                skipped.append(row.id)
                try:
                    return await self._claim_candidate(
                        session, row, owner, provider, authorize
                    )
                except DBAPIError as exc:
                    # NOWAIT fails the entire candidate (never authorize a
                    # partial number pool). Release its locks and try the next.
                    if getattr(exc.orig, "sqlstate", None) != "55P03":
                        raise
                    await session.rollback()

    @staticmethod
    async def _claim_candidate(session, row, owner, provider, authorize):
        org, config_id = row.organization_id, row.telephony_configuration_id
        run = await session.scalar(
            select(Run)
            .join(Workflow)
            .where(
                Run.id == row.workflow_run_id,
                Workflow.organization_id == org,
                Workflow.status == "active",
                Run.state == "initialized",
                Run.is_completed.is_(False),
                Run.call_type == "outbound",
            )
            .with_for_update(of=Run, nowait=True)
        )
        config, numbers = await lock_sip_config(session, org, config_id, provider)
        route = authorize(config.credentials, numbers, row) if config else None
        if row.cancel_requested:
            _end(row, "canceled")
        elif (
            not route
            or not run
            or run.gathered_context.get("call_id") != row.id
            or run.initial_context.get("telephony_configuration_id") != config_id
            or run.initial_context.get("called_number") != row.to_number
            or run.initial_context.get("caller_number") != row.from_number
            or run.queued_run_id != row.queued_run_id
            or not (
                state := await _dispatch_state(
                    session, run, config_id, org, nowait=True
                )
            )
        ):
            _end(row, "stale")
        elif state == "paused":
            _end(row, "paused")
        elif row.dial_before <= await session.scalar(select(func.clock_timestamp())):
            _end(row, "expired")
        else:
            row.worker_id = owner
            row.state = "dialing"
            row.lease_expires_at = func.clock_timestamp() + LEASE
            result = row.id, run.id, run.workflow_id, org, row.to_number, route
            await session.commit()
            return result
        await session.commit()
        return None

    async def sip_control(self, key, owner, *, renew=False):
        async with self.async_session() as session:
            if renew:
                query = (
                    update(Attempt)
                    .where(*_owned(key, owner))
                    .values(lease_expires_at=func.clock_timestamp() + LEASE)
                    .returning(Attempt.cancel_requested)
                )
            else:
                query = select(Attempt.cancel_requested).where(*_owned(key, owner))
            result = await session.scalar(query)
            if renew:
                await session.commit()
            return result

    async def connect_sip(self, key, owner, sip_id):
        async with self.async_session() as session:
            result = await session.execute(
                update(Attempt)
                .where(
                    *_owned(key, owner),
                    Attempt.state.in_(("ringing", "dialing")),
                    Attempt.cancel_requested.is_(False),
                )
                .values(
                    state="connected",
                    connected_at=func.clock_timestamp(),
                    sip_call_id=sip_id,
                )
            )
            await session.commit()
            return bool(result.rowcount)

    async def end_sip(self, key, owner, reason, status=None):
        async with self.async_session() as session:
            row = await session.scalar(
                select(Attempt).where(*_owned(key, owner)).with_for_update()
            )
            if not row:
                return False
            _end(row, reason)
            row.sip_status = status
            await session.commit()
            return True

    async def recover_sip(self):
        # Even with the extra watchdog grace, owner loss is not evidence
        # of carrier completion. Never turn it into a retryable disposition.
        async with self.async_session() as session:
            rows = await session.scalars(
                select(Attempt)
                .where(
                    or_(
                        (Attempt.state == "queued")
                        & (Attempt.dial_before <= func.now()),
                        Attempt.state.in_(LIVE)
                        & (
                            Attempt.lease_expires_at
                            <= func.now() - timedelta(seconds=15)
                        ),
                    )
                )
                .limit(100)
                .with_for_update(skip_locked=True)
            )
            for row in rows:
                if row.state == "queued":
                    _end(row, "canceled" if row.cancel_requested else "expired")
                else:
                    _end(row, "owner-lost")
            await session.commit()

    async def claim_sip_report(self, key=None):
        async with self.async_session() as session:
            query = select(Attempt).where(
                Attempt.state == "ended",
                Attempt.reported_at.is_(None),
                Attempt.report_after <= func.now(),
            )
            if key:
                query = query.where(Attempt.id == key)
            row = await session.scalar(
                query.order_by(Attempt.report_after)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if row:
                row.report_after = func.clock_timestamp() + LEASE
                await session.flush()
                session.expunge(row)
                await session.commit()
            return row

    async def defer_undialed_sip(self, key):
        """Return a still-valid contact only on definite pre-INVITE evidence."""
        async with self.async_session() as session:
            row = await session.scalar(
                select(Attempt)
                .where(
                    Attempt.id == key,
                    Attempt.state == "ended",
                    or_(
                        Attempt.worker_id.is_(None)
                        & Attempt.end_reason.in_(("expired", "paused")),
                        Attempt.end_reason.in_(("unplaced", "deferred")),
                    ),
                    Attempt.cancel_requested.is_(False),
                )
                .with_for_update()
            )
            if not row:
                return False
            if row.end_reason == "deferred":
                return True
            if not row.queued_run_id:
                return False
            run = await session.scalar(
                select(Run)
                .join(Workflow)
                .where(
                    Run.id == row.workflow_run_id,
                    Run.queued_run_id == row.queued_run_id,
                    Run.is_completed.is_(False),
                    Run.state == "initialized",
                    Workflow.organization_id == row.organization_id,
                    Workflow.status == "active",
                )
                .with_for_update(of=Run)
            )
            config_id = row.telephony_configuration_id
            if (
                not run
                or run.gathered_context.get("call_id") != key
                or run.initial_context.get("telephony_configuration_id") != config_id
                or run.initial_context.get("called_number") != row.to_number
                or run.initial_context.get("caller_number") != row.from_number
                or not await _dispatch_state(
                    session, run, config_id, row.organization_id
                )
            ):
                return False
            contact = await session.get(QueuedRunModel, row.queued_run_id)
            if contact.state == "processed":
                campaign = await session.get(CampaignModel, run.campaign_id)
                campaign.processed_rows = max(0, campaign.processed_rows - 1)
            contact.state = "queued"
            contact.processed_at = contact.claimed_at = None
            contact.scheduled_for = func.clock_timestamp() + LEASE
            run.is_completed = True
            run.state = "completed"
            run.logs = {
                **run.logs,
                "campaign_dispatch": {
                    "outcome": "not_started",
                    "reason": row.end_reason,
                    "queued_run_id": contact.id,
                },
            }
            # Retire both dispatch bindings before the contact is reusable.
            # A delayed mark_campaign_run_dispatched must no longer match.
            run.queued_run_id = row.queued_run_id = None
            row.end_reason = "deferred"
            await session.commit()
            return True

    async def reported_sip(self, key):
        async with self.async_session() as session:
            await session.execute(
                update(Attempt)
                .where(
                    Attempt.id == key,
                    Attempt.state == "ended",
                    Attempt.reported_at.is_(None),
                )
                .values(reported_at=func.now())
            )
            await session.commit()
