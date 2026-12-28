"""DIDWW account setup; no webhook or media path."""

from api.services.telephony.registry import (
    ProviderSpec,
    ProviderUIField,
    ProviderUIMetadata,
    register,
)

from .config import DidwwConfigurationRequest, preprocess
from .provider import DidwwProvider
from .setup import checklist
from .transport import create_transport


def secret(name, label, description=None, section=None):
    return ProviderUIField(
        name=name,
        label=label,
        type="password",
        sensitive=True,
        required=False,
        description=description,
        section=section,
    )


register(
    ProviderSpec(
        name="didww",
        provider_cls=DidwwProvider,
        config_loader=lambda value: {**value, "provider": "didww"},
        transport_factory=create_transport,
        transport_sample_rate=8000,
        config_request_cls=DidwwConfigurationRequest,
        needs_configuration_identity=True,
        server_managed_credential_fields=("didww_setup",),
        preprocess_credentials_on_save=preprocess,
        supports_phone_number_sync=True,
        setup_checklist_resolver=checklist,
        setup_actions="didww",
        ui_metadata=ProviderUIMetadata(
            display_name="DIDWW",
            docs_url="https://doc.didww.com/api3/configuration.html",
            fields=[
                secret(
                    "api_key",
                    "Production API key",
                    "Start here to sync existing numbers, or enter one manual SIP pair below. A different API key requires a new configuration.",
                ),
                secret(
                    "inbound_user",
                    "Inbound authentication user",
                    "Match the digest user on your DIDWW inbound SIP trunk. Do not route numbers until Dograh is receiving calls.",
                    "Manual inbound",
                ),
                secret(
                    "inbound_password",
                    "Inbound authentication password",
                    section="Manual inbound",
                ),
                secret(
                    "outbound_user",
                    "Outbound SIP username",
                    "Use your DIDWW credentials-and-IP trunk with any.out.didww.com (UDP 5060). Restrict signaling and RTP to Dograh’s public source IP.",
                    "Manual outbound",
                ),
                secret(
                    "outbound_password",
                    "Outbound SIP password",
                    "Use the original password, not a masked value. Do not rotate a shared trunk.",
                    "Manual outbound",
                ),
            ],
        ),
    )
)
