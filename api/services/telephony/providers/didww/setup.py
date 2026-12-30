"""Report setup progress, never inferred approval or live calling readiness."""

import hashlib
import json
import os
import re
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from api.services.telephony.registry import ProviderSetupChecklist, SetupStep

E164 = re.compile(r"\+[1-9][0-9]{6,14}")


class DidwwTransferPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    destinations: list[
        Annotated[str, Field(pattern=r"^\+[1-9]([0-9]{6,14}|[0-9]{0,13}\*)$")]
    ] = Field(min_length=1, max_length=100)
    max_seconds: int = Field(default=600, ge=1, le=900)
    daily_seconds: int = Field(ge=1, le=86400 * 32)

    @model_validator(mode="after")
    def check_budget(self):
        if self.daily_seconds < self.max_seconds:
            raise ValueError("Budget must cover at least one full transfer.")
        return self

    def allows(self, number):
        return bool(
            isinstance(number, str)
            and E164.fullmatch(number)
            and any(
                number.startswith(rule[:-1]) if rule.endswith("*") else number == rule
                for rule in self.destinations
            )
        )


def transfer_policy(credentials):
    raw = credentials.get("didww_setup", {}).get("transfer_policy")
    if raw is not None:
        try:
            return DidwwTransferPolicy.model_validate(raw)
        except ValidationError:
            return None
    return None


def loopback_port():
    value = os.getenv("DOGRAH_DIDWW_LOOPBACK_PORT", "")
    if (
        os.getenv("DOGRAH_SIP_ENABLED") == "1"
        and re.fullmatch("[0-9]{1,5}", value)
        and 0 < int(value) <= 65535
    ):
        return int(value)
    return None


def sip_pair(credentials, direction):
    if not isinstance(credentials, dict):
        return None
    setup = credentials.get("didww_setup", {})
    if not isinstance(setup, dict):
        return None
    trunk = setup.get(direction, {})
    if not isinstance(trunk, dict) or (trunk and not trunk.get("verified")):
        return None
    user = credentials.get(direction + "_user")
    password = credentials.get(direction + "_password")
    if not user:
        user, password = trunk.get("user"), trunk.get("password")
    if (
        isinstance(user, str)
        and re.fullmatch("[a-zA-Z0-9_-]{1,64}", user)
        and isinstance(password, str)
        and 0 < len(password.encode()) <= 256
    ):
        return user, password
    return None


def eligible_number(credentials, numbers):
    if not sip_pair(credentials, "outbound"):
        return None
    trunk = credentials.get("didww_setup", {}).get("outbound", {})
    for number in numbers:
        if not E164.fullmatch(number.address_normalized):
            continue
        if trunk:
            did = (number.extra_metadata or {}).get("provider", {}).get("did_id")
            if (
                did
                and did == trunk.get("did")
                and number.address_normalized == trunk.get("address")
            ):
                return number
        elif len(numbers) == 1 or number.is_default_caller_id:
            return number
    return None


def approval_key(credentials, address):
    binding = [
        credentials.get("didww_setup", {}).get("outbound"),
        sip_pair(credentials, "outbound"),
        address,
    ]
    return hashlib.sha256(json.dumps(binding, sort_keys=True).encode()).hexdigest()


def approved_address(credentials, numbers=None):
    state = credentials.get("didww_setup", {})
    approval = state.get("approval", {})
    address = approval.get("address")
    if (
        not address
        or not sip_pair(credentials, "outbound")
        or approval.get("key") != approval_key(credentials, address)
    ):
        return None
    if numbers is not None:
        selected = eligible_number(credentials, numbers)
        if (
            not selected
            or selected.id != approval.get("number_id")
            or selected.address_normalized != address
        ):
            return None
    return address


def checklist(credentials, local):
    state = credentials.get("didww_setup", {})
    inbound = state.get("inbound", {})
    approved = approved_address(credentials, local.active_numbers)
    return ProviderSetupChecklist.from_steps(
        [
            SetupStep(
                "inbound_trunk",
                "Inbound · SIP credentials",
                "Prepare a trunk below or enter your inbound digest credentials in Edit.",
                bool(inbound.get("verified") or credentials.get("inbound_password")),
            ),
            SetupStep(
                "agent",
                "Inbound · Assign an agent",
                "Refresh numbers or add one manually, then edit the number to assign an agent.",
                bool(local.inbound_routed_phone_number_count),
            ),
            SetupStep(
                "inbound_runtime",
                "Inbound · Not connected",
                "Wait for a public Dograh SIP receiver before routing any DID.",
                False,
            ),
            SetupStep(
                "caller_id",
                "Outbound · Caller ID",
                "Choose an active DIDWW number authorized for voice out.",
                bool(local.active_phone_number_count),
                True,
            ),
            SetupStep(
                "outbound_trunk",
                "Outbound · SIP credentials",
                "Prepare a trunk below. If DIDWW masks credentials, enter the original SIP pair in Edit.",
                bool(sip_pair(credentials, "outbound")),
                True,
            ),
            SetupStep(
                "approval",
                "Outbound · Owner approval",
                "The account owner must verify calling approval in DIDWW. Outbound API access alone is not approval.",
                bool(approved),
                True,
            ),
            SetupStep(
                "outbound_runtime",
                "Outbound · Local test peer only",
                "Enable an isolated loopback peer for testing. Live calling is not connected.",
                bool(loopback_port()),
                True,
            ),
        ],
        ready_for_inbound=False,
        test_only=True,
        required_caller_id=state["approval"]["number_id"] if approved else None,
    )
