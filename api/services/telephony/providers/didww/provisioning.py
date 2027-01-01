"""Reconcile only trunks created for this configuration, never by display name."""

import asyncio
import secrets
from ipaddress import IPv4Address

from .client import (
    Client,
    DidwwError,
    RequestNotSent,
    address,
    require_valid,
    resource_id,
)

IN = "voice_in_trunks"
OUT = "voice_out_trunks"


def public_ip(value):
    try:
        ip = IPv4Address(value)
    except ValueError:
        return None
    return (
        str(ip) if ip.is_global and not ip.is_multicast and not ip.is_reserved else None
    )


def check(condition, message):
    if not condition:
        raise DidwwError(message, 409)


def relation(row, name):
    links = row.get("relationships")
    require_valid(isinstance(links, dict))
    rel = links.get(name)
    require_valid(isinstance(rel, dict) and "data" in rel)
    return rel["data"]


async def owned_did(client, number, *, outbound=False):
    identifier = (number.extra_metadata or {}).get("provider", {}).get("did_id")
    check(identifier, "Refresh numbers to verify ownership before setup.")
    if outbound:
        rows = await client.listing(
            "dids", id=identifier, **{"did_group.features": "voice_out"}
        )
        check(
            len(rows) == 1 and rows[0]["id"] == identifier,
            "Select a DID eligible for voice out.",
        )
        did = rows[0]
    else:
        did = await client.get(
            "dids", identifier, include="voice_in_trunk,voice_in_trunk_group"
        )
    attrs = did["attributes"]
    check(
        address(did) == number.address_normalized
        and all(
            attrs.get(flag) is False
            for flag in ("blocked", "terminated", "awaiting_registration")
        ),
        "DID unavailable or changed. Check registration and refresh numbers.",
    )
    return did


def intent(kind, ip, did_id=None):
    item = {"marker": "dograh-" + secrets.token_hex(16), "ip": ip}
    if kind == IN:
        item.update(user="dg" + secrets.token_hex(8), password=secrets.token_hex(16))
    else:
        item["did"] = did_id
    return item


def payload(kind, item):
    marker = item["marker"]
    attrs = {"external_reference_id": marker, "name": marker}
    data = {"type": kind, "attributes": attrs}
    if kind == IN:
        attrs["configuration"] = {
            "type": "sip_configurations",
            "attributes": {
                "host": item["ip"],
                "port": item.get("port", 5060),
                "transport_protocol_id": 1,
                "username": "+{DID}",
                "enabled_sip_registration": False,
                "auth_enabled": True,
                "auth_user": item["user"],
                "auth_password": item["password"],
                "codecs": ["pcmu", "pcma"],
                "max_30x_redirects": 0,
            },
        }
    else:
        ips = [ip + "/32" for ip in item.get("egress", [item["ip"]])]
        attrs.update(
            authentication_method={
                "type": "credentials_and_ip",
                "attributes": {"allowed_sip_ips": ips},
            },
            allowed_rtp_ips=ips,
            on_cli_mismatch_action="reject_call",
            allow_any_did_as_cli=False,
        )
        data["relationships"] = {
            "dids": {"data": [{"type": "dids", "id": item["did"]}]}
        }
    return data


def matches(actual, expected):
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            matches(actual.get(k), v) for k, v in expected.items()
        )
    return type(actual) is type(expected) and actual == expected


def validate_trunk(row, kind, item):
    expected = payload(kind, item)
    if kind == OUT:
        check(
            row["attributes"].get("status") == "active",
            "Outbound trunk blocked. Check DIDWW.",
        )
        check(
            relation(row, "dids") == expected.pop("relationships")["dids"]["data"],
            "The allowed caller IDs changed. Check DIDWW.",
        )
    check(
        matches(row, expected),
        "DIDWW trunk settings changed or are masked. Check the original trunk or use manual SIP details.",
    )


async def reconcile(client: Client, kind, item, *, pending=None):
    identifier = item.get("id")
    params = {"include": "dids"} if kind == OUT else {}
    row = await client.get(kind, identifier, **params) if identifier else None
    found = await client.listing(kind, external_reference_id=item["marker"])
    if not found and not identifier:
        return None
    check(
        len(found) == 1
        and found[0]["attributes"].get("external_reference_id") == item["marker"]
        and (not identifier or found[0]["id"] == identifier),
        "Ambiguous or missing DIDWW trunk. Check the account before retrying.",
    )
    if not row:
        row = await client.get(kind, found[0]["id"], **params)
    try:
        validate_trunk(row, kind, item)
    except DidwwError:
        if not pending:
            raise
        validate_trunk(row, kind, pending)
    return row


REJECTIONS = (400, 401, 403, 404, 409, 422, 429)


async def sync_egress(client, setup, addresses, persist):
    item = setup["outbound"]
    pending = item.pop("pending_egress", None)
    alternative = dict(item, ip=pending[0], egress=pending) if pending else None
    actual = await reconcile(client, OUT, item, pending=alternative)
    if alternative:
        # A previous PATCH may have committed even if the operator has
        # since changed or reverted the requested addresses.
        try:
            validate_trunk(actual, OUT, item)
        except DidwwError:
            setup["outbound"] = item = alternative
        await persist()

    if item.get("egress", [item["ip"]]) == addresses:
        return
    await client.token("full")
    target = dict(item, ip=addresses[0], egress=addresses)
    item["pending_egress"] = addresses
    setup.pop("approval", None)
    setup.pop("transfer_policy", None)
    await persist()
    attrs = payload(OUT, target)["attributes"]
    patch = {
        "type": OUT,
        "id": item["id"],
        "attributes": {
            k: attrs[k] for k in ("authentication_method", "allowed_rtp_ips")
        },
    }
    try:
        await client.request("PATCH", OUT + "/" + item["id"], data=patch)
    except DidwwError as exc:
        if isinstance(exc, RequestNotSent) or exc.status in REJECTIONS:
            del item["pending_egress"]
            await persist()
            raise
        # On an uncertain response only verified readback can commit.
    await reconcile(client, OUT, target)
    setup["outbound"] = target


UNCERTAIN_CREATE = (
    "Creation is uncertain. Check the trunk in DIDWW. Retrying only looks for "
    "the original trunk; it will not create another. If missing, contact DIDWW "
    "support before setting up a replacement."
)


async def provision(client, kind, item, persist, discard):
    row = await reconcile(client, kind, item)
    if row is None:
        check(not item.get("pending"), UNCERTAIN_CREATE)
        await client.token("full")
        item["pending"] = True
        # Commit before the non-idempotent POST. A lost response or DB failure
        # leaves only reconciliation possible, even if the listing is delayed.
        data = payload(kind, item)
        try:
            await persist()
        except (Exception, asyncio.CancelledError):
            # Even cancellation during the post-commit recheck precedes the POST.
            await discard(item)
            raise
        try:
            created = (await client.request("POST", kind, data=data))["data"]
        except DidwwError as exc:
            # Not found and conflict reject this first POST, unlike a missing
            # readback after an earlier, possibly successful create.
            if isinstance(exc, RequestNotSent) or exc.status in REJECTIONS:
                await discard(item)
                raise
            raise DidwwError(UNCERTAIN_CREATE, exc.status) from None
        item["id"] = resource_id(created, kind)
        if kind == OUT:
            require_valid(isinstance(created.get("attributes"), dict))
            remember_credentials(created, item)
        await persist()
        row = await reconcile(client, kind, item)
    item["id"] = row["id"]
    item.pop("pending", None)
    if kind == OUT:
        remember_credentials(row, item)
    item["verified"] = True


def remember_credentials(row, item):
    method = row["attributes"].get("authentication_method")
    auth = method.get("attributes") if isinstance(method, dict) else None
    if isinstance(auth, dict) and all(
        isinstance(auth.get(k), str) and auth[k] and "*" not in auth[k]
        for k in ("username", "password")
    ):
        item.setdefault("user", auth["username"])
        item.setdefault("password", auth["password"])


async def route_snapshot(client, config, number, item, ip, receivers=()):
    check(
        ip and item.get("verified") and item["ip"] == ip,
        "Prepare and verify the inbound trunk for the public receiver first.",
    )
    await reconcile(client, IN, item)
    did = await owned_did(client, number)
    check(
        relation(did, "voice_in_trunk_group") is None,
        "Grouped DIDs must be managed in DIDWW.",
    )
    current = relation(did, "voice_in_trunk")
    previous = resource_id(current, IN) if current is not None else None
    if previous and previous != item["id"]:
        old = await client.get(IN, previous)
        attrs = old["attributes"]
        owned = next(
            (r for r in receivers if r.get("verified") and r.get("id") == previous),
            None,
        )
        if owned:
            await reconcile(client, IN, owned)
        else:
            check(
                "external_reference_id" in attrs
                and not str(attrs["external_reference_id"]).startswith("dograh-"),
                "Cannot replace another Dograh configuration’s route. Review it in DIDWW.",
            )
    return {
        "organization": config.organization_id,
        "configuration": config.id,
        "number": number.id,
        "workflow": number.inbound_workflow_id,
        "did": did["id"],
        "address": address(did),
        "previous": previous,
        "target": item["id"],
        "ip": ip,
        "port": item.get("port", 5060),
    }


async def apply_route(client, snapshot, number):
    if snapshot["previous"] == snapshot["target"]:
        return
    target = {"type": IN, "id": snapshot["target"]}
    data = {
        "type": "dids",
        "id": snapshot["did"],
        "relationships": {"voice_in_trunk": {"data": target}},
    }
    try:
        await client.request("PATCH", "dids/" + snapshot["did"], data=data)
    except DidwwError as exc:
        if exc.status in (401, 403, 429):
            raise
        # A transport error may hide a successful PATCH. Never replay it.
    try:
        did = await owned_did(client, number)
        require_valid(
            relation(did, "voice_in_trunk") == target
            and relation(did, "voice_in_trunk_group") is None
        )
    except DidwwError:
        raise DidwwError(
            "Route not verified. Check DIDWW and preview again before retrying."
        ) from None
