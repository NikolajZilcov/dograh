"""Socket selection for the optional native binding probes."""

import socket

import pytest

HOST = "127.0.0.1"


def sip_port():
    # The stack wants UDP and TCP on the same port, plus TCP on the next.
    for _ in range(20):
        with (
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp,
            socket.socket() as tcp,
            socket.socket() as tls,
        ):
            udp.bind((HOST, 0))
            port = udp.getsockname()[1]
            if port == 65535:
                continue
            try:
                tcp.bind((HOST, port))
                tls.bind((HOST, port + 1))
            except OSError:
                continue
            return port
    pytest.fail("No free loopback SIP port pair")
