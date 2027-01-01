import asyncio
import re
from uuid import uuid4

import httpx

from api.services.sip_runtime.config import deployment
from api.services.telephony.base import (
    CallInitiationResult,
    CallInitiationUncertainError,
    CallNotSubmittedError,
    ProviderPhoneNumber,
    ProviderPhoneNumberLookupError,
    ProviderSyncResult,
    TelephonyProvider,
)

from . import presence
from .client import Client, DidwwError, address, require_valid
from .setup import E164, approved_address, calling_enabled, transfer_policy


async def unavailable(*args, **kwargs):
    raise RuntimeError("DIDWW calling is not connected yet.")


class DidwwProvider(TelephonyProvider):
    PROVIDER_NAME = "didww"
    SUPPORTS_ATTEMPT_ID = True

    def __init__(self, config):
        self.config = config
        self.org = config.get("organization_id")
        self.config_id = config.get("telephony_configuration_id")
        address = approved_address(config)
        self.from_numbers = (
            [address]
            if address
            and address in config.get("from_numbers", [])
            and (
                config.get("didww_setup", {}).get("outbound")
                or address == config.get("default_from_number")
                or len(config["from_numbers"]) == 1
            )
            else []
        )

    async def list_provider_phone_numbers(self):
        key = self.config.get("api_key")
        if not key:
            raise ProviderPhoneNumberLookupError(
                "Add a DIDWW API key to refresh numbers."
            )
        try:
            async with asyncio.timeout(60), httpx.AsyncClient() as http:
                dids = await Client(key, http).listing("dids")
            numbers = [
                ProviderPhoneNumber(
                    address=address(did),
                    external_id=did["id"],
                    metadata={"did_id": did["id"]},
                )
                for did in dids
                if did["attributes"].get("terminated") is not True
            ]
            require_valid(len({n.address for n in numbers}) == len(numbers))
            return numbers
        except DidwwError as exc:
            raise ProviderPhoneNumberLookupError(
                str(exc), status_code=exc.status
            ) from None
        except TimeoutError:
            raise ProviderPhoneNumberLookupError("DIDWW inventory timed out.") from None

    async def get_available_phone_numbers(self):
        return [n.address for n in await self.list_provider_phone_numbers()]

    async def validate_phone_number(self, address):
        if not re.fullmatch(r"\+[1-9][0-9]{6,14}", address):
            return ProviderSyncResult(False, "Enter an E.164 phone number.")
        if (
            self.config.get("api_key")
            and self.config["didww_setup"]["access"]["dids"]
            and address not in await self.get_available_phone_numbers()
        ):
            return ProviderSyncResult(False, "Number not found on this DIDWW account.")
        # Manual entries lack provider metadata and cannot be routed by API.
        return ProviderSyncResult(True)

    def validate_config(self):
        return bool(
            self.org and self.config_id and calling_enabled() and self.from_numbers
        )

    async def initiate_call(
        self,
        to_number=None,
        webhook_url=None,
        workflow_run_id=None,
        from_number=None,
        *,
        organization_id=None,
        attempt_id=None,
        **kwargs,
    ):
        from api.db import db_client
        from api.db.sip_attempt_client import SipAdmissionDeferred
        from api.services.telephony.outbound_call import PlacementCancelled
        from api.tasks.arq import get_arq_redis

        if not self.validate_config():
            raise CallNotSubmittedError("DIDWW calling is unavailable.")
        if (
            not attempt_id
            or not workflow_run_id
            or organization_id != self.org
            or not E164.fullmatch(to_number or "")
            or (from_number is not None and from_number not in self.from_numbers)
        ):
            raise ValueError(
                "Invalid DIDWW call configuration, destination or caller ID"
            )
        config = deployment()
        owners = None
        try:
            async with asyncio.timeout(2):
                redis = await get_arq_redis()
                if config.endpoints:
                    live = await presence.available(redis, config)
                    owners = {r["owner"] for r in live.values()}
                    capacity = sum(r["capacity"] for r in live.values())
                    online = capacity > 0
                else:
                    capacity = int(await redis.get(f"sip:didww:loopback:{config.port}"))
                    online = 1 <= capacity <= 32
        except asyncio.CancelledError:
            raise PlacementCancelled from None
        except Exception:  # noqa: BLE001 - no submission occurred
            online = False
        if not online:
            raise CallNotSubmittedError("DIDWW worker unavailable")
        key = config.prefix + uuid4().hex
        caller = self.from_numbers[0]
        submission = asyncio.create_task(
            db_client.submit_sip(
                key,
                workflow_run_id,
                self.org,
                self.config_id,
                self.PROVIDER_NAME,
                attempt_id,
                caller,
                to_number,
                capacity,
                owners,
            )
        )
        try:
            await asyncio.shield(submission)
        except asyncio.CancelledError:
            (result,) = await asyncio.gather(submission, return_exceptions=True)
            if isinstance(result, SipAdmissionDeferred):
                raise PlacementCancelled from None
            raise
        except SipAdmissionDeferred:
            raise CallNotSubmittedError("SIP admission deferred") from None
        except ValueError:
            raise
        except Exception:  # noqa: BLE001 - resolve a possibly committed submission
            try:
                row = await db_client.sip_attempt(key, self.org, self.config_id)
            except Exception:  # noqa: BLE001 - readback unavailable
                raise CallInitiationUncertainError(
                    "SIP submission not confirmed"
                ) from None
            if row is None:
                raise CallInitiationUncertainError(
                    "SIP submission not confirmed"
                ) from None
        return CallInitiationResult(key, "queued", caller)

    async def get_call_status(self, call_id):
        from api.db import db_client

        from .outcomes import status_for

        row = await db_client.sip_attempt(call_id, self.org, self.config_id)
        return {"status": status_for(row) if row else None}

    async def call_has_ended(self, call_id):
        from api.db import db_client

        from .outcomes import UNCERTAIN

        row = await db_client.sip_attempt(call_id, self.org, self.config_id)
        return bool(row and row.reported_at and row.end_reason not in UNCERTAIN)

    async def hangup(self, call_id):
        from api.db import db_client

        return await db_client.cancel_sip(call_id, self.org, self.config_id)

    async def get_call_cost(self, call_id):
        return {}

    LOCAL_TRANSFER = True

    def supports_transfers(self):
        return self.validate_config() and transfer_policy(self.config) is not None

    async def transfer_call(
        self,
        destination,
        transfer_id,
        conference_name,
        timeout=30,
        *,
        workflow_run_id,
        original_call_sid,
        on_handoff=None,
    ):
        from .transfers import current_session, failed

        session = current_session.get()
        if (
            not session
            or not self.supports_transfers()
            or session.identity
            != (self.org, self.config_id, workflow_run_id, original_call_sid)
            or not transfer_policy(self.config).allows(destination)
        ):
            return failed("not_authorized")
        return await session.transfer(
            transfer_id, destination, timeout, on_handoff=on_handoff
        )

    @classmethod
    def can_handle_webhook(cls, webhook_data, headers):
        return False

    @staticmethod
    def validate_account_id(config_data, webhook_account_id):
        return False

    @staticmethod
    def parse_inbound_webhook(webhook_data):
        raise ValueError("DIDWW does not use webhooks.")

    def parse_status_callback(self, data):
        raise ValueError("DIDWW does not use webhooks.")

    @staticmethod
    def generate_error_response(error_type, message):
        return "Unsupported", "text/plain"

    async def verify_webhook_signature(self, *args, **kwargs):
        return False

    verify_inbound_signature = verify_webhook_signature
    get_webhook_response = handle_websocket = start_inbound_stream = unavailable
