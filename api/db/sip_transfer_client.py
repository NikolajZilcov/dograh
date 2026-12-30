"""A child is never queued, claimed again or reported as a workflow outcome."""

from datetime import timedelta

from sqlalchemy import func, or_, select, update

from api.db.base_client import BaseDBClient
from api.db.models import SipCallAttemptModel as Parent
from api.db.models import SipTransferLegModel as Leg
from api.db.models import WorkflowDefinitionModel as Definition
from api.db.models import WorkflowModel as Workflow
from api.db.models import WorkflowRunModel as Run
from api.db.sip_attempt_client import LEASE, _owned, lock_sip_config


def _live(key, owner):
    return (
        Leg.id == key,
        Leg.worker_id == owner,
        Leg.ended_at.is_(None),
        Leg.lease_expires_at > func.clock_timestamp(),
    )


class SipTransferClient(BaseDBClient):
    async def reserve_sip_transfer(
        self,
        key,
        parent,
        owner,
        run_id,
        org,
        config_id,
        destination,
        authorize,
        uncertain,
    ):
        async with self.async_session() as session:
            source = await session.scalar(
                select(Parent)
                .where(
                    *_owned(parent, owner),
                    Parent.workflow_run_id == run_id,
                    Parent.organization_id == org,
                    Parent.telephony_configuration_id == config_id,
                    Parent.state == "connected",
                    Parent.cancel_requested.is_(False),
                )
                .with_for_update(nowait=True)
            )
            if not source:
                return None
            run = await session.scalar(
                select(Run)
                .join(Workflow)
                .where(
                    Run.id == run_id,
                    Workflow.organization_id == org,
                    Workflow.status == "active",
                    Run.mode == "didww",
                    Run.is_completed.is_(False),
                    Run.state == "running",
                )
                .with_for_update(of=Run, nowait=True)
            )
            if (
                not run
                or run.gathered_context.get("call_id") != parent
                or run.initial_context.get("telephony_configuration_id") != config_id
            ):
                return None
            previous = (
                await session.scalars(select(Leg).where(Leg.parent_id == parent))
            ).all()
            if len(previous) >= 3 or any(
                not leg.ended_at or leg.id == key or leg.end_reason in uncertain
                for leg in previous
            ):
                return None

            # The configuration row serializes reservations across workers.
            config, numbers = await lock_sip_config(session, org, config_id, run.mode)
            if not config:
                return None
            settings = await session.scalar(
                select(Definition.workflow_configurations).where(
                    Definition.id == run.definition_id,
                    Definition.workflow_id == run.workflow_id,
                )
            )
            now = await session.scalar(select(func.clock_timestamp()))
            grant = authorize(
                config.credentials,
                numbers,
                config_id,
                destination,
                settings or {},
                run.annotations,
                (now - source.connected_at).total_seconds(),
            )
            if not grant:
                return None
            route, maximum, budget, remaining = grant
            used = await session.scalar(
                select(
                    func.sum(func.coalesce(Leg.charged_seconds, Leg.reserved_seconds))
                ).where(
                    Leg.organization_id == org,
                    Leg.telephony_configuration_id == config_id,
                    or_(Leg.ended_at.is_(None), Leg.ended_at > now - timedelta(days=1)),
                )
            )
            if (used or 0) + maximum > budget:
                return None
            session.add(
                Leg(
                    id=key,
                    parent_id=parent,
                    organization_id=org,
                    telephony_configuration_id=config_id,
                    worker_id=owner,
                    from_number=route.did,
                    to_number=destination,
                    state="dialing",
                    reserved_seconds=maximum,
                    created_at=now,
                    lease_expires_at=now + LEASE,
                )
            )
            await session.commit()
            return route, maximum, remaining

    async def connect_sip_transfer(self, key, owner, parent, sip_id):
        async with self.async_session() as session:
            active = await session.scalar(
                select(Parent.id)
                .where(
                    *_owned(parent, owner),
                    Parent.state == "connected",
                    Parent.cancel_requested.is_(False),
                )
                .with_for_update()
            )
            if not active:
                return False
            result = await session.execute(
                update(Leg)
                .where(
                    *_live(key, owner), Leg.parent_id == parent, Leg.state == "dialing"
                )
                .values(
                    state="connected",
                    connected_at=func.clock_timestamp(),
                    sip_call_id=sip_id,
                )
            )
            await session.commit()
            return bool(result.rowcount)

    async def sip_transfer_control(self, key, owner, *, renew):
        async with self.async_session() as session:
            owned = select(Leg.id).where(*_live(key, owner))
            if renew:
                owned = (
                    update(Leg)
                    .where(*_live(key, owner))
                    .values(lease_expires_at=func.clock_timestamp() + LEASE)
                    .returning(Leg.id)
                )
            found = await session.scalar(owned)
            if renew:
                await session.commit()
            return found is None

    async def end_sip_transfer(self, key, owner, reason, status, seconds):
        async with self.async_session() as session:
            leg = await session.scalar(
                select(Leg).where(*_live(key, owner)).with_for_update()
            )
            if not leg:
                return
            leg.state = "ended"
            leg.ended_at = func.clock_timestamp()
            leg.end_reason = reason
            leg.sip_status = status
            leg.charged_seconds = (
                leg.reserved_seconds
                if seconds is None
                else min(leg.reserved_seconds, seconds)
            )
            await session.commit()

    async def recover_sip_transfers(self, status_for):
        """Replay after completion, which otherwise replaces the entire usage dict."""
        async with self.async_session() as session:
            await session.execute(
                update(Leg)
                .where(
                    Leg.ended_at.is_(None),
                    Leg.lease_expires_at <= func.now() - timedelta(seconds=15),
                )
                .values(
                    state="ended",
                    ended_at=func.now(),
                    end_reason="owner-lost",
                    charged_seconds=Leg.reserved_seconds,
                )
            )
            rows = await session.execute(
                select(Leg, Run)
                .select_from(Leg)
                .join(Parent, Parent.id == Leg.parent_id)
                .join(Run, Run.id == Parent.workflow_run_id)
                .join(Workflow, Workflow.id == Run.workflow_id)
                .where(
                    Leg.reported_at.is_(None),
                    Leg.ended_at.is_not(None),
                    Run.is_completed.is_(True),
                    Workflow.organization_id == Leg.organization_id,
                )
                .order_by(Leg.created_at)
                .limit(100)
                .with_for_update(of=[Leg, Run], skip_locked=True)
            )
            for leg, run in rows:
                usage = dict(run.usage_info or {})
                usage["transfer_legs"] = {
                    **usage.get("transfer_legs", {}),
                    leg.id: {
                        "status": status_for(leg),
                        "reason": leg.end_reason,
                        "sip_status": leg.sip_status,
                        "charged_seconds": leg.charged_seconds,
                        "reserved_seconds": leg.reserved_seconds,
                    },
                }
                run.usage_info = usage
                leg.reported_at = func.now()
            await session.commit()
