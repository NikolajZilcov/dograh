"""Offline wire probes for the pinned Pipecat SIP connection.

Run with pytest --noconftest to avoid loading Dograh's DB fixtures. Only the
child process loads the native stack. Its incoming handler never answers.
"""

import asyncio
import hashlib
import hmac
import json
import socket
import subprocess
import sys
from contextlib import AsyncExitStack, contextmanager
from email.parser import BytesParser
from urllib.request import parse_http_list, parse_keqv_list
from uuid import uuid4

import pytest

pytestmark = pytest.mark.sip

HOST = "127.0.0.1"
CLI = "12025550100"
LOGIN = "loopback-login"
PASSWORD = "test-only"
FIRST = "12025550101"
SECOND = "12025550102"
UNKNOWN = "12025550199"


def _md5(value):
    return hashlib.md5(value.encode(), usedforsecurity=False).hexdigest()


def _verify_retry(data, nonce, uri, login, password):
    """Test fixture for one fixed digest profile, not a general SIP parser."""
    headers = data["sipHeaders"]
    if not nonce or headers.get("To") != f"<{uri}>":
        return False
    auth = headers["Authorization"]
    if not auth.startswith("Digest "):
        return False
    fields = parse_keqv_list(parse_http_list(auth.removeprefix("Digest ")))
    response = fields.pop("response", "")
    if fields != {
        "username": login,
        "realm": "probe",
        "nonce": nonce,
        "uri": uri,
        "algorithm": "MD5",
        "qop": "auth",
        "nc": "00000001",
        "cnonce": "local",
    }:
        return False
    ha1 = _md5(f"{login}:probe:{password}")
    ha2 = _md5(f"INVITE:{uri}")
    expected = _md5(f"{ha1}:{nonce}:00000001:local:auth:{ha2}")
    return hmac.compare_digest(response, expected)


async def _endpoint(control, port, accounts, target, catchall, challenge):
    from pipecat.transports.sip.connection import SIPConnection

    issued = {}
    routes = {}

    async def incoming(connection, data):
        if not challenge:
            control.sendall(json.dumps(data).encode() + b"\n")
            await connection.reject(480)
            return

        user = routes[connection]
        key = (user, data["sipCallId"])
        if "Authorization" not in data["sipHeaders"]:
            nonce = issued[key] = uuid4().hex
            value = f'Digest realm="probe", nonce="{nonce}", algorithm=MD5, qop="auth"'
            await connection.reject(401, headers={"WWW-Authenticate": value})
            return

        verified = _verify_retry(
            data,
            issued.pop(key, None),
            f"sip:{user}@{HOST}:{port}",
            f"login-{user}",
            f"test-only-{user}",
        )
        # Even a verified retry ends before answer. Never forward credentials.
        await connection.reject(480 if verified else 403)

    async with AsyncExitStack() as stack:
        for user in accounts:
            conn = SIPConnection(
                user=user,
                domain=HOST,
                auth_user=LOGIN if target else f"login-{user}",
                password=PASSWORD if target else f"test-only-{user}",
                extra_params=("catchall=yes",) if catchall else None,
                reg_interval=0,
                net_interface=HOST,
                sip_port=port,
                expose_headers=(
                    "To",
                    "P-Called-Party-ID",
                    "Diversion",
                    "Contact",
                    "Authorization",
                ),
            )
            routes[conn] = user
            conn.event_handler("incoming")(incoming)
            await conn.connect()
            stack.push_async_callback(conn.disconnect)
        control.sendall(b"ready\n")
        if target:
            await conn.dial(target)
        await asyncio.to_thread(control.recv, 1)


@contextmanager
def _probe(accounts, *, outbound=False, catchall=False, challenge=False):
    from api.tests.telephony.sip_runtime.ports import sip_port

    pytest.importorskip("baresip")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind((HOST, 0))
        peer.settimeout(5)
        address = (HOST, sip_port())
        target = f"sip:{FIRST}@{HOST}:{peer.getsockname()[1]}" if outbound else ""
        parent, child = socket.socketpair()
        with parent, child:
            parent.settimeout(15)
            args = [child.fileno(), address[1], accounts, target, catchall, challenge]
            with subprocess.Popen(
                [sys.executable, "-I", __file__, json.dumps(args)],
                pass_fds=(child.fileno(),),
            ) as process:
                child.close()
                try:
                    with parent.makefile("rb") as events:
                        assert events.readline() == b"ready\n"
                        yield peer, address, events
                    parent.sendall(b"q")
                    assert process.wait(timeout=10) == 0
                finally:
                    if process.poll() is None:
                        process.kill()


def _receive(peer):
    packet, source = peer.recvfrom(65535)
    start, body = packet.split(b"\r\n", 1)
    return start.decode(), BytesParser().parsebytes(body), source


def _reply(peer, address, headers, status, extra=""):
    response = (
        f"SIP/2.0 {status}\r\n"
        f"Via: {headers['Via']}\r\n"
        f"From: {headers['From']}\r\n"
        f"To: {headers['To']};tag=probe\r\n"
        f"Call-ID: {headers['Call-ID']}\r\n"
        f"CSeq: {headers['CSeq']}\r\n"
        f"{extra}Content-Length: 0\r\n\r\n"
    )
    peer.sendto(response.encode(), address)


def test_cli_is_not_digest_username():
    with _probe([CLI], outbound=True) as (peer, address, _):
        start, first, source = _receive(peer)
        assert source == address
        uri = f"sip:{FIRST}@{HOST}:{peer.getsockname()[1]};transport=udp"
        assert start == f"INVITE {uri} SIP/2.0"
        assert f"sip:{CLI}@" in first["From"]
        assert "Proxy-Authorization" not in first
        nonce = uuid4().hex
        _reply(
            peer,
            address,
            first,
            "407 Proxy Authentication Required",
            f'Proxy-Authenticate: Digest realm="probe", nonce="{nonce}", '
            'algorithm=MD5, qop="auth"\r\n',
        )
        ack, _, _ = _receive(peer)
        assert ack.startswith("ACK ")
        retry, headers, source = _receive(peer)
        assert source == address and retry == start
        assert headers["From"] == first["From"]
        assert headers["Call-ID"] == first["Call-ID"]
        auth = headers["Proxy-Authorization"].removeprefix("Digest ")
        fields = parse_keqv_list(parse_http_list(auth))
        assert fields["username"] == LOGIN
        assert fields["uri"] == uri
        assert fields["realm"] == "probe" and fields["nonce"] == nonce
        assert fields["qop"] == "auth"
        ha1 = _md5(f"{LOGIN}:probe:{PASSWORD}")
        ha2 = _md5(f"INVITE:{uri}")
        assert fields["response"] == _md5(
            f"{ha1}:{nonce}:{fields['nc']}:{fields['cnonce']}:auth:{ha2}"
        )
        # End the challenge-only transaction without establishing media.
        _reply(peer, address, headers, "486 Busy Here")
        assert _receive(peer)[0].startswith("ACK ")


@pytest.mark.parametrize(
    "accounts, destination, to, catchall, selected",
    [
        ([FIRST], FIRST, FIRST, False, FIRST),
        ([FIRST], UNKNOWN, FIRST, False, None),
        ([FIRST], UNKNOWN, FIRST, True, FIRST),
        ([FIRST, SECOND], FIRST, FIRST, False, FIRST),
        ([FIRST, SECOND], SECOND, SECOND, False, SECOND),
        ([FIRST, SECOND], SECOND, FIRST, False, SECOND),
        ([FIRST, SECOND], UNKNOWN, SECOND, False, None),
    ],
)
def test_incoming_evidence(accounts, destination, to, catchall, selected):
    """Characterize selection and untrusted input, not successful admission."""
    with _probe(accounts, catchall=catchall) as (peer, address, events):
        local = f"{HOST}:{peer.getsockname()[1]}"
        remote = f"{HOST}:{address[1]}"
        call_id = uuid4().hex
        sdp = (
            f"v=0\r\no=- 1 1 IN IP4 {HOST}\r\ns=probe\r\nc=IN IP4 {HOST}\r\n"
            "t=0 0\r\nm=audio 20000 RTP/AVP 0\r\na=rtpmap:0 PCMU/8000\r\n"
        )
        request = (
            f"INVITE sip:{destination}@{remote} SIP/2.0\r\n"
            f"Via: SIP/2.0/UDP {local};branch=z9hG4bK{call_id};rport\r\n"
            f"From: <sip:{CLI}@claimed.invalid>;tag=probe\r\n"
            f"To: <sip:{to}@{remote}>\r\n"
            f"Contact: <sip:{CLI}@{local}>\r\n"
            f"P-Called-Party-ID: <sip:{to}@{remote}>\r\n"
            f"Diversion: <sip:{FIRST}@{remote}>\r\n"
            f"Call-ID: {call_id}\r\nCSeq: 1 INVITE\r\nMax-Forwards: 1\r\n"
            f"Content-Type: application/sdp\r\nContent-Length: {len(sdp)}\r\n\r\n{sdp}"
        )
        peer.sendto(request.encode(), address)
        for _ in range(5):
            status, headers, source = _receive(peer)
            assert source == address and headers["Call-ID"] == call_id
            if not status.startswith("SIP/2.0 1"):
                break
        if selected is None:
            assert status.startswith("SIP/2.0 404 ")
            return

        # No credentials were sent. Even with account passwords configured,
        # the INVITE reaches our handler, which is the one sending the 480.
        assert status.startswith("SIP/2.0 480 ")
        data = json.loads(events.readline())
        assert data["sipCallId"] == call_id
        assert data["direction"] == "in"
        assert data["sipFrom"] == f"sip:{CLI}@claimed.invalid"
        assert data["sipTo"] == f"sip:{selected}@{HOST}"
        assert data["sipHeaders"] == {
            "To": f"<sip:{to}@{remote}>",
            "P-Called-Party-ID": f"<sip:{to}@{remote}>",
            "Diversion": f"<sip:{FIRST}@{remote}>",
            "Contact": f"<sip:{CLI}@{local}>",
        }
        if catchall:
            assert destination not in json.dumps(data)


def _invite(peer, address, uri, call_id, seq, extra_headers="", to=None):
    local = f"{HOST}:{peer.getsockname()[1]}"
    via = f"SIP/2.0/UDP {local};branch=z9hG4bK{uuid4().hex};rport"
    common = (
        f"Via: {via}\r\nFrom: <sip:{CLI}@{local}>;tag=probe\r\n"
        f"Call-ID: {call_id}\r\nMax-Forwards: 1\r\n"
    )
    request = (
        f"INVITE {uri} SIP/2.0\r\n{common}To: <{to or uri}>\r\n"
        f"Contact: <sip:{CLI}@{local}>\r\nCSeq: {seq} INVITE\r\n"
        f"{extra_headers}Content-Length: 0\r\n\r\n"
    )
    peer.sendto(request.encode(), address)
    for _ in range(5):
        status, headers, source = _receive(peer)
        assert source == address and headers["Call-ID"] == call_id
        if not status.startswith("SIP/2.0 1"):
            break
    assert int(status.split()[1]) >= 300
    ack = (
        f"ACK {uri} SIP/2.0\r\n{common}To: {headers['To']}\r\n"
        f"CSeq: {seq} ACK\r\nContent-Length: 0\r\n\r\n"
    )
    peer.sendto(ack.encode(), address)
    return status, headers


def test_incoming_destination_evidence_loss():
    """Characterize this pin, not an admission policy: all calls must be refused."""
    with _probe([FIRST, SECOND]) as (peer, address, events):
        uri = f"sip:{FIRST}@{HOST}:{address[1]}"
        other = f"sip:{SECOND}@{HOST}:{address[1]}"

        def observe(target, extra_headers=""):
            call_id = uuid4().hex
            status, _ = _invite(
                peer, address, target, call_id, 1, extra_headers, to=uri
            )
            assert status.startswith("SIP/2.0 480 ")
            data = json.loads(events.readline())
            assert data.pop("sipCallId") == call_id
            assert data.pop("sessionId")
            return data

        baseline = observe(uri)
        assert baseline["sipHeaders"]["To"] == f"<{uri}>"
        assert baseline["sipTo"] == f"sip:{FIRST}@{HOST}"
        # If a newer binding rejects these or exposes the difference, revisit
        # the admission gate rather than teaching the worker to trust sipTo.
        assert observe(uri.replace(HOST, "other.invalid")) == baseline
        assert observe(uri, f"To: <{other}>\r\n") == baseline
        assert observe(uri, f"t: <{other}>\r\n") == baseline


@pytest.mark.parametrize(
    "destination, signer, fault",
    [
        (FIRST, FIRST, None),
        (SECOND, SECOND, None),
        (SECOND, FIRST, "other-account"),
        (FIRST, FIRST, "wrong-password"),
        (FIRST, FIRST, "wrong-uri"),
        (SECOND, SECOND, "conflicting-to"),
        (FIRST, FIRST, "wrong-call"),
    ],
)
def test_inbound_digest(destination, signer, fault):
    with _probe([FIRST, SECOND], challenge=True) as (peer, address, _):
        call_id = uuid4().hex
        uri = f"sip:{destination}@{HOST}:{address[1]}"
        status, headers = _invite(peer, address, uri, call_id, 1)
        assert status.startswith("SIP/2.0 401 ")
        challenge = headers["WWW-Authenticate"]
        assert challenge.startswith("Digest ")
        fields = parse_keqv_list(parse_http_list(challenge.removeprefix("Digest ")))
        nonce = fields.pop("nonce")
        assert nonce and fields == {"realm": "probe", "algorithm": "MD5", "qop": "auth"}

        secret = "incorrect" if fault == "wrong-password" else f"test-only-{signer}"
        signed_uri = uri.replace(FIRST, SECOND) if fault == "wrong-uri" else uri
        ha1 = _md5(f"login-{signer}:probe:{secret}")
        ha2 = _md5(f"INVITE:{signed_uri}")
        response = _md5(f"{ha1}:{nonce}:00000001:local:auth:{ha2}")
        auth = (
            f'Authorization: Digest username="login-{signer}", realm="probe", '
            f'nonce="{nonce}", uri="{signed_uri}", response="{response}", '
            'algorithm=MD5, qop=auth, nc=00000001, cnonce="local"\r\n'
        )
        to = uri.replace(SECOND, FIRST) if fault == "conflicting-to" else uri
        if fault == "wrong-call":
            call_id = uuid4().hex
        status, _ = _invite(peer, address, uri, call_id, 2, auth, to)
        if fault:
            assert status.startswith("SIP/2.0 403 ")
        else:
            assert status.startswith("SIP/2.0 480 ")
            replay, _ = _invite(peer, address, uri, call_id, 3, auth)
            assert replay.startswith("SIP/2.0 403 ")


if __name__ == "__main__":
    fd, *args = json.loads(sys.argv[1])
    with socket.socket(fileno=fd) as control:
        asyncio.run(_endpoint(control, *args))
