"""Non-secret deployment contract shared by API, dispatchers and SIP workers."""

import hashlib
import json
import os
import re
from dataclasses import dataclass
from ipaddress import IPv4Address, IPv4Network

PRIVATE = tuple(
    IPv4Network(value) for value in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
)


def require(condition):
    if not condition:
        raise ValueError("Invalid SIP deployment settings")


def integer(value, low=1, high=65535):
    require(type(value) in (str, int) and re.fullmatch("[0-9]{1,5}", str(value)))
    require(low <= int(value) <= high)
    return int(value)


def private(ip):
    return any(ip in block for block in PRIVATE)


def address(value, mode):
    require(isinstance(value, str))
    ip = IPv4Address(value)
    require(private(ip) if mode == "isolated" else ip.is_global and not ip.is_multicast)
    return str(ip)


def sources(value, mode):
    blocks = [IPv4Network(v.strip()) for v in value.split(",")]
    for block in blocks:
        require(block.prefixlen >= 8)
        if mode == "isolated":
            require(any(block.subnet_of(p) for p in PRIVATE))
        else:
            for ip in (block.network_address, block.broadcast_address):
                address(str(ip), mode)
    return tuple(str(block) for block in blocks)


@dataclass(frozen=True)
class Endpoint:
    id: str
    node: str
    address: str
    media: str
    egress: str
    port: int
    bind: str = ""

    def validate(self, mode):
        for label in (self.id, self.node):
            require(
                isinstance(label, str)
                and re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,62}", label)
            )
        for ip in (self.address, self.media, self.egress):
            address(ip, mode)
        require(type(self.port) is int)
        integer(self.port)
        require(isinstance(self.bind, str))
        if self.bind and not private(IPv4Address(self.bind)):
            address(self.bind, mode)


@dataclass(frozen=True)
class Deployment:
    mode: str = "loopback"
    endpoints: tuple[Endpoint, ...] = ()
    port: int | None = None
    inbound: bool = False
    outbound: bool = False

    @property
    def egress(self):
        return sorted({e.egress for e in self.endpoints})

    @property
    def prefix(self):
        if not self.endpoints:
            return "didww-out-"
        context = json.dumps([self.mode, self.egress])
        return "didww-out-" + hashlib.sha256(context.encode()).hexdigest()[:32] + "-"

    def select(self, endpoint_id):
        return next((e for e in self.endpoints if e.id == endpoint_id), None)

    def worker(self, env):
        node = env.get("DOGRAH_SIP_NODE")
        endpoint = next((e for e in self.endpoints if e.node == node), None)
        require(endpoint is not None)
        bind = endpoint.bind or env.get("DOGRAH_SIP_BIND")
        require(isinstance(bind, str))
        if not private(IPv4Address(bind)):
            address(bind, self.mode)
        capacity = integer(env.get("DOGRAH_SIP_CAPACITY", "2"), 1, 32)
        start = integer(env.get("DOGRAH_SIP_RTP_START", "20000"), 1024)
        end = integer(env.get("DOGRAH_SIP_RTP_END", "20019"))
        require(
            start % 2 == 0 and end % 2 == 1 and end - start + 1 >= 2 * (capacity + 1)
        )
        require(not start <= endpoint.port <= end)
        peer = address(env.get("DOGRAH_SIP_PEER"), self.mode)
        signal = sources(env.get("DOGRAH_SIP_SIGNAL_SOURCES", ""), self.mode)
        require(any(IPv4Address(peer) in IPv4Network(block) for block in signal))
        network = {
            "Bind": bind,
            "Address": endpoint.address,
            "Media": endpoint.media,
            "Peer": peer,
            "SignalSources": signal,
            "MediaSources": sources(env.get("DOGRAH_SIP_MEDIA_SOURCES", ""), self.mode),
            "Start": start,
            "End": end,
        }
        drain = integer(env.get("DOGRAH_SIP_DRAIN_SECONDS", "1200"), 0, 3600)
        return endpoint, network, capacity, drain


def deployment(env=None):
    if env is None:
        env = os.environ
    if env.get("DOGRAH_SIP_ENABLED") != "1":
        return Deployment()
    mode = env.get("DOGRAH_SIP_MODE", "loopback")
    legacy = env.get("DOGRAH_DIDWW_LOOPBACK_PORT")
    if mode == "loopback":
        if not legacy:
            return Deployment()
        return Deployment(port=integer(legacy), inbound=True, outbound=True)
    require(mode in ("public", "isolated") and not legacy)
    raw = json.loads(env.get("DOGRAH_SIP_ENDPOINTS", "[]"))
    require(isinstance(raw, list) and 1 <= len(raw) <= 128)
    try:
        endpoints = tuple(Endpoint(**entry) for entry in raw)
    except TypeError:
        raise ValueError("Invalid SIP endpoint map") from None
    for endpoint in endpoints:
        endpoint.validate(mode)
    for field in ("id", "node", "address", "media"):
        require(len({getattr(e, field) for e in endpoints}) == len(endpoints))
    return Deployment(
        mode,
        endpoints,
        integer(env.get("DOGRAH_SIP_PEER_PORT")),
        mode == "isolated" or env.get("DOGRAH_DIDWW_RECEIVER_READY") == "1",
        mode == "isolated" or env.get("DOGRAH_DIDWW_OUTBOUND_READY") == "1",
    )
