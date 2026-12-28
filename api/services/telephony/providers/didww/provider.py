import asyncio
import re

import httpx

from api.services.telephony.base import (
    ProviderPhoneNumber,
    ProviderPhoneNumberLookupError,
    ProviderSyncResult,
    TelephonyProvider,
)

from .client import Client, DidwwError, address, require_valid


async def unavailable(*args, **kwargs):
    raise RuntimeError("DIDWW calling is not connected yet.")


class DidwwProvider(TelephonyProvider):
    PROVIDER_NAME = "didww"

    def __init__(self, config):
        self.config = config
        self.from_numbers = config.get("from_numbers", [])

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
        return False

    def supports_transfers(self):
        return False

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
    initiate_call = get_call_status = get_call_cost = transfer_call = unavailable
    get_webhook_response = handle_websocket = start_inbound_stream = unavailable
