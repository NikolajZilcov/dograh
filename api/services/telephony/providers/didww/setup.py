"""Report setup progress, never inferred approval or live calling readiness."""

from api.services.telephony.registry import ProviderSetupChecklist, SetupStep


def checklist(credentials, local):
    state = credentials.get("didww_setup", {})
    inbound = state.get("inbound", {})
    outbound = state.get("outbound", {})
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
                bool(outbound.get("password") or credentials.get("outbound_password")),
                True,
            ),
            SetupStep(
                "approval",
                "Outbound · Approval unconfirmed",
                "The account owner must verify calling approval in DIDWW. Outbound API access alone is not approval.",
                False,
                True,
            ),
            SetupStep(
                "outbound_runtime",
                "Outbound · Not connected",
                "Dograh SIP calling is not connected yet.",
                False,
                True,
            ),
        ],
        ready_for_inbound=False,
    )
