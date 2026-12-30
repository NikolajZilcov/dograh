"""Explicit, tenant-scoped DIDWW actions. Ordinary number CRUD never routes calls."""

import asyncio
import os
import secrets
import time
from copy import deepcopy
from datetime import timedelta
from typing import Annotated, Literal

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict

from api.db import db_client
from api.db.models import UserModel
from api.db.telephony_setup import (
    SetupScope,
    TelephonySetup,
    TelephonySetupConflict,
    TelephonySetupUnavailable,
)
from api.routes.secret_safe import SecretSafeRoute
from api.services.authz.context import require
from api.services.authz.permissions import Perm

from .client import Client, DidwwError, check_access
from .provisioning import (
    IN,
    OUT,
    apply_route,
    check,
    intent,
    owned_did,
    provision,
    public_ip,
    route_snapshot,
)
from .setup import (
    DidwwTransferPolicy,
    approval_key,
    approved_address,
    eligible_number,
    loopback_port,
    transfer_policy,
)

router = APIRouter(prefix="/didww/{config_id}", route_class=SecretSafeRoute)


class DidwwStatus(BaseModel):
    has_key: bool
    access: dict[str, bool]
    receiver: str | None
    source: str | None
    routing_enabled: bool
    inbound_id: str | None
    outbound_id: str | None
    outbound_credentials: bool
    outbound_did: str | None
    verified_routes: list[str]
    local_testing: bool
    attested_number: str | None
    transfer_policy: DidwwTransferPolicy | None = None


class DidwwAction(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal[
        "check",
        "inbound",
        "outbound",
        "preview",
        "confirm",
        "approve",
        "transfer_policy",
    ]
    transfer_policy: DidwwTransferPolicy | None = None
    number_id: int | None = None
    confirmation: str | None = None

    @property
    def scope(self) -> SetupScope:
        if self.action in ("inbound", "check", "transfer_policy"):
            return "configuration"
        if self.action in ("outbound", "approve"):
            return "number"
        return "workflow"


class DidwwPreview(BaseModel):
    address: str
    workflow: int
    previous: str | None
    target: str
    ip: str
    confirmation: str


class DidwwResult(BaseModel):
    status: DidwwStatus
    preview: DidwwPreview | None = None


def status(credentials):
    setup = credentials["didww_setup"]
    inbound = setup.get("inbound", {})
    outbound = setup.get("outbound", {})
    receiver = public_ip(os.getenv("DOGRAH_DIDWW_RECEIVER_IP"))
    return DidwwStatus(
        local_testing=bool(loopback_port()),
        transfer_policy=transfer_policy(credentials),
        attested_number=setup.get("approval", {}).get("address"),
        has_key=bool(credentials.get("api_key")),
        access=setup.get("access", {}),
        receiver=receiver,
        source=public_ip(os.getenv("DOGRAH_DIDWW_SOURCE_IP")),
        routing_enabled=bool(
            receiver and os.getenv("DOGRAH_DIDWW_RECEIVER_READY") == "1"
        ),
        inbound_id=inbound.get("id") if inbound.get("verified") else None,
        outbound_id=outbound.get("id") if outbound.get("verified") else None,
        outbound_credentials=bool(
            credentials.get("outbound_password") or outbound.get("password")
        ),
        outbound_did=outbound.get("did"),
        verified_routes=list(setup.get("receipts", {})),
    )


async def configuration(config_id, org):
    if not org:
        raise HTTPException(400, "Select a workspace.")
    config = await db_client.get_telephony_configuration_for_org(config_id, org)
    if not config or config.provider != "didww":
        raise HTTPException(404, "Active DIDWW configuration not found.")
    return config


@router.get("/setup", operation_id="didwwSetupStatus")
async def didww_setup_status(
    config_id: int, user: Annotated[UserModel, Depends(require(Perm.SETTINGS_READ))]
) -> DidwwStatus:
    return status(
        (await configuration(config_id, user.selected_organization_id)).credentials
    )


async def execute(selection: TelephonySetup, http, action: DidwwAction):
    credentials = deepcopy(selection.config.credentials)
    setup = credentials["didww_setup"]
    current = status(credentials)
    check(current.has_key, "Add a DIDWW API key or use manual SIP setup.")
    client = Client(credentials["api_key"], http)
    direction = action.action

    async def persist():
        await selection.checkpoint(credentials)

    async def discard(item):
        # Remove only this exact unbound intent from the latest configuration.
        async with asyncio.timeout(5):
            latest = await selection.credentials_for_cleanup()
            if latest is None or item.get("id") or not item.get("pending"):
                return
            state = latest.get("didww_setup", {})
            if state.get(direction) == item:
                del state[direction]
                await selection.save_credentials(latest)

    preview = None
    if direction == "check":
        setup["access"] = await check_access(client)
    elif direction in ("inbound", "outbound"):
        ip = current.receiver if direction == "inbound" else current.source
        check(ip, "Ask the operator to configure a public Dograh SIP IP first.")
        kind = IN if direction == "inbound" else OUT
        did = (
            (await owned_did(client, selection.number, outbound=True))["id"]
            if kind == OUT
            else None
        )
        if direction not in setup:
            check(
                not credentials.get(direction + "_user"),
                "Manual SIP settings already exist for this direction.",
            )
            setup[direction] = intent(kind, ip, did)
        item = setup[direction]
        check(
            item["ip"] == ip and item.get("did") == did,
            "The original trunk has different IP or caller ID settings. Review it in DIDWW.",
        )
        await provision(client, kind, item, persist, discard)
        if kind == OUT:
            item["address"] = selection.number.address_normalized
    else:
        if direction == "confirm":
            check(
                current.routing_enabled,
                "Public SIP receiver is not ready. No route changed.",
            )
            pending = setup.pop("preview", None)
            check(
                pending
                and pending["expires"] > time.time()
                and pending["token"] == action.confirmation,
                "Preview missing or expired. Preview this route again.",
            )
            await persist()
            await client.token("full")
        snapshot = await route_snapshot(
            client,
            selection.config,
            selection.number,
            setup.get("inbound", {}),
            current.receiver,
        )
        if direction == "preview":
            token = secrets.token_urlsafe(24)
            setup["preview"] = {
                "snapshot": snapshot,
                "token": token,
                "expires": time.time() + 300,
            }
            preview = DidwwPreview(**snapshot, confirmation=token)
        else:
            check(
                snapshot == pending["snapshot"],
                "Route or agent changed. Preview this route again.",
            )
            await apply_route(client, snapshot, selection.number)
            setup.setdefault("receipts", {})[snapshot["address"]] = snapshot
    await selection.save_credentials(credentials)
    return DidwwResult(status=status(credentials), preview=preview)


@router.post("/setup", operation_id="didwwSetupAction")
async def didww_setup_action(
    config_id: int,
    action: DidwwAction,
    user: Annotated[UserModel, Depends(require(Perm.TELEPHONY_MANAGE))],
) -> DidwwResult:
    org = user.selected_organization_id
    await configuration(config_id, org)
    key = f"didww-setup-{config_id}"
    owner = await db_client.claim_configuration_lease(org, key, timedelta(minutes=2))
    if not owner:
        raise HTTPException(409, "DIDWW setup is already in progress.")
    try:
        async with (
            asyncio.timeout(45),
            db_client.telephony_setup(
                org,
                config_id,
                provider="didww",
                scope=action.scope,
                number_id=action.number_id,
            ) as selection,
            httpx.AsyncClient() as http,
        ):
            if action.action == "transfer_policy":
                credentials = deepcopy(selection.config.credentials)
                setup = credentials["didww_setup"]
                if action.transfer_policy:
                    numbers = await db_client.list_phone_numbers_for_config(config_id)
                    check(
                        loopback_port()
                        and approved_address(
                            credentials, [n for n in numbers if n.is_active]
                        ),
                        "Confirm local test caller ID approval first.",
                    )
                    setup["transfer_policy"] = action.transfer_policy.model_dump()
                else:
                    setup.pop("transfer_policy", None)
                await selection.save_credentials(credentials)
                return DidwwResult(status=status(credentials))
            if action.action == "approve":
                credentials = deepcopy(selection.config.credentials)
                numbers = await db_client.list_phone_numbers_for_config(config_id)
                number = eligible_number(
                    credentials, [n for n in numbers if n.is_active]
                )
                check(
                    loopback_port()
                    and number
                    and number.id == selection.number.id
                    and action.confirmation == number.address_normalized,
                    "Choose the permitted caller ID and confirm local test approval.",
                )
                credentials["didww_setup"]["approval"] = {
                    "user_id": user.id,
                    "at": time.time(),
                    "address": number.address_normalized,
                    "number_id": number.id,
                    "key": approval_key(credentials, number.address_normalized),
                }
                await selection.save_credentials(credentials)
                return DidwwResult(status=status(credentials))
            return await execute(selection, http, action)
    except TelephonySetupConflict as exc:
        raise HTTPException(409, str(exc)) from None
    except DidwwError as exc:
        raise HTTPException(
            422 if exc.status == 401 else exc.status, str(exc)
        ) from None
    except (TimeoutError, TelephonySetupUnavailable):
        raise HTTPException(
            503, "Setup incomplete. Verify changes in DIDWW before retrying."
        ) from None
    finally:
        await db_client.release_configuration_lease(org, key, owner)
