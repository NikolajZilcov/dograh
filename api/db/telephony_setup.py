"""Locked, organization-scoped selection for multi-step telephony setup."""

import asyncio
from copy import deepcopy
from typing import Literal

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from api.db.models import (
    TelephonyConfigurationModel,
    TelephonyPhoneNumberModel,
    WorkflowModel,
)

SetupScope = Literal["configuration", "number", "workflow"]


class TelephonySetupConflict(Exception):
    """The selected configuration, number or agent is no longer valid."""


class TelephonySetupUnavailable(Exception):
    """The setup transaction could not be completed."""


class TelephonySetup:
    def __init__(
        self,
        session: AsyncSession,
        organization_id: int,
        config_id: int,
        provider: str,
        scope: SetupScope,
        number_id: int | None,
    ):
        self._session = session
        self._org = organization_id
        self._config_id = config_id
        self._provider = provider
        self._scope = scope
        self._number_id = number_id
        self.config: TelephonyConfigurationModel
        self.number: TelephonyPhoneNumberModel | None = None

    async def _lock(self, model, **fields):
        query = (
            select(model)
            .filter_by(organization_id=self._org, **fields)
            # FOR NO KEY UPDATE fences edits but permits foreign-key checks on
            # new workflow runs while the carrier responds.
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        return (await self._session.execute(query)).scalar_one_or_none()

    async def _configuration(self, **filters):
        return await self._lock(
            TelephonyConfigurationModel,
            id=self._config_id,
            provider=self._provider,
            **filters,
        )

    async def lock_selection(self) -> None:
        config = await self._configuration(inactive=False)
        if config is None:
            raise TelephonySetupConflict("Configuration changed. Refresh and retry.")
        self.config = config
        if self._scope == "configuration":
            return
        self.number = await self._lock(
            TelephonyPhoneNumberModel,
            id=self._number_id,
            telephony_configuration_id=config.id,
            is_active=True,
        )
        if self.number is None:
            raise TelephonySetupConflict(
                "Choose an active number on this configuration."
            )
        if self._scope == "workflow":
            workflow = await self._lock(
                WorkflowModel,
                id=self.number.inbound_workflow_id,
                status="active",
            )
            if workflow is None:
                raise TelephonySetupConflict(
                    "Assign a workspace agent to this number first."
                )

    def _number_state(self):
        if self.number is None:
            return None
        return (
            self.number.address_normalized,
            self.number.extra_metadata,
            self.number.inbound_workflow_id,
        )

    async def save_credentials(self, credentials: dict) -> None:
        self.config.credentials = deepcopy(credentials)
        await self._session.commit()

    async def checkpoint(self, credentials: dict) -> None:
        """Make intent durable before external I/O, then fence intervening edits."""
        selection = self._number_state()
        try:
            await self.save_credentials(credentials)
            await self.lock_selection()
        except (SQLAlchemyError, asyncio.CancelledError):
            # An interrupted transaction must be reset before intent cleanup.
            async with asyncio.timeout(5):
                await self._session.rollback()
            raise
        if self.config.credentials != credentials or self._number_state() != selection:
            raise TelephonySetupConflict("Selection changed. Refresh and retry.")

    async def credentials_for_cleanup(self) -> dict | None:
        """Re-lock only the account; it may have been parked since the checkpoint."""
        config = await self._configuration()
        if config is None:
            return None
        self.config = config
        return deepcopy(config.credentials)
