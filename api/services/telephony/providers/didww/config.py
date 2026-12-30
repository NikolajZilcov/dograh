import asyncio
import re
from typing import Literal

import httpx
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field

from .client import Client, DidwwError, check_access


class DidwwConfigurationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: Literal["didww"]
    api_key: str | None = Field(None, max_length=512, repr=False)
    inbound_user: str | None = Field(None, max_length=128, repr=False)
    inbound_password: str | None = Field(None, max_length=256, repr=False)
    outbound_user: str | None = Field(None, max_length=128, repr=False)
    outbound_password: str | None = Field(None, max_length=256, repr=False)


async def preprocess(credentials, existing=None):
    old = existing or {}
    for field in DidwwConfigurationRequest.model_fields:
        if field == "provider":
            continue
        value = credentials.setdefault(field, old.get(field))
        if value and (not re.fullmatch(r"[!-~]+", value) or "*" in value):
            raise HTTPException(
                422, "Re-enter unmasked DIDWW credentials without spaces or asterisks."
            )
    key = credentials["api_key"]
    if old.get("api_key") and key != old["api_key"]:
        # DIDWW has no stable account identifier with which to prove continuity.
        raise HTTPException(
            409, "Use a new configuration for a different DIDWW API key."
        )
    for direction in ("inbound", "outbound"):
        user = credentials[f"{direction}_user"]
        password = credentials[f"{direction}_password"]
        if bool(user) != bool(password):
            raise HTTPException(
                422, f"Enter both the {direction} SIP username and password."
            )
        if (
            user
            and old.get(f"{direction}_user") not in (None, "", user)
            and password == old.get(f"{direction}_password")
        ):
            raise HTTPException(
                422, "Enter a new password when changing the SIP username."
            )
    if not (key or credentials["inbound_user"] or credentials["outbound_user"]):
        raise HTTPException(
            422, "Enter a DIDWW API key or at least one pair of SIP credentials."
        )
    state = dict(old.get("didww_setup", {}))
    if any(
        credentials.get(k) != old.get(k) for k in DidwwConfigurationRequest.model_fields
    ):
        state.pop("preview", None)
        state.pop("approval", None)
        state.pop("transfer_policy", None)
    if key and not old.get("api_key"):
        try:
            async with asyncio.timeout(25), httpx.AsyncClient() as http:
                state["access"] = await check_access(Client(key, http))
        except DidwwError as exc:
            raise HTTPException(
                422 if exc.status == 401 else exc.status, str(exc)
            ) from None
        except TimeoutError:
            raise HTTPException(504, "DIDWW access check timed out.") from None
    credentials["didww_setup"] = state
    return credentials
