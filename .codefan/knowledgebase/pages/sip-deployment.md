---
title: SIP deployment modes
summary: Loopback, isolated and public SIP modes, endpoint map and network settings, Compose override, Helm DaemonSet, health probes, worker presence and draining.
category: telephony
---

# SIP deployment modes

SIP calling is off by default. When enabled, one worker per node owns both the
signaling and the media of its calls. **Public mode has not been tested with a
carrier or on public host networking**; keep both readiness flags off until the
operator checks are done. The helper itself is in [[sip-runtime]].

## Where things live

| Part | Source |
| --- | --- |
| Settings contract and validation | `api/services/sip_runtime/config.py` |
| Worker entry point, probe and drain commands | `api/services/sip_runtime/__main__.py` |
| Heartbeat file | `api/services/sip_runtime/health.py` |
| Worker presence in Redis | `api/services/telephony/providers/didww/presence.py` |
| Socket binding and source filters | `sipworker/sockets.go` |
| Compose override | `docker-compose.sip.yaml` |
| Helm workload, example | `deploy/helm/dograh/templates/sip-daemonset.yaml`, `examples/values-sip-isolated.yaml` |

## Modes

`DOGRAH_SIP_MODE` applies only when `DOGRAH_SIP_ENABLED=1`.

| Mode | Addresses | Carrier setup actions | Calls |
| --- | --- | --- | --- |
| `loopback` (default) | `127.0.0.1` | Allowed | Only if `DOGRAH_DIDWW_LOOPBACK_PORT` names a local peer |
| `isolated` | RFC 1918 only | Refused | Both directions, against synthetic peers |
| `public` | Global IPv4 | Allowed | Per direction, each with its own flag |

`DOGRAH_DIDWW_RECEIVER_READY=1` opens inbound and `DOGRAH_DIDWW_OUTBOUND_READY=1`
opens outbound in public mode. `DOGRAH_DIDWW_LOOPBACK_PORT` must be unset in
isolated and public modes.

## Endpoint map

The API and every worker must get the same `DOGRAH_SIP_ENDPOINTS`, a JSON list of
1–128 entries without secrets:

- `id`: stable name used by setup, presence and maintenance. `node`: the machine
  that runs it.
- `address` and `port`: advertised SIP address. `media`: advertised RTP address.
- `egress`: source address the carrier sees.
- `bind` (optional): local IPv4, which may be private even in public mode. Otherwise
  the worker uses `DOGRAH_SIP_BIND` (the node IP on Helm).

`id`, `node`, `address` and `media` must each be unique. `DOGRAH_SIP_PEER_PORT` is
also shared. The API refuses to start on invalid shared settings, and its error
names the variables without printing their values.

Worker-only settings:

| Variable | Rule |
| --- | --- |
| `DOGRAH_SIP_NODE` | Must match one endpoint's `node` |
| `DOGRAH_SIP_PEER` | Carrier address, inside the signal sources |
| `DOGRAH_SIP_SIGNAL_SOURCES`, `DOGRAH_SIP_MEDIA_SOURCES` | Comma-separated CIDRs, `/8` or narrower |
| `DOGRAH_SIP_CAPACITY` | 1–32, default 2 |
| `DOGRAH_SIP_RTP_START`, `DOGRAH_SIP_RTP_END` | Even start, odd end, at least capacity + 1 port pairs, not containing the SIP port. Default 20000–20019 |
| `DOGRAH_SIP_DRAIN_SECONDS` | 0–3600, default 1200 |

NAT must preserve ports. Do not load-balance SIP and RTP separately.

## Presence and placement

Each endpoint worker renews `sip:didww:<mode>:<id>` in Redis with a 10-second
expiry, even when full. The key holds its random owner ID, capacity and settings.
A second process for the same endpoint cannot take the key while it is live, and
stays not ready.

Placement uses only workers whose settings match the API's and that are not
draining. Presence controls new calls only; live calls are protected by their
database lease, described in [[didww-calls]].

## Draining and stopping

- `python -m api.services.sip_runtime drain <id>` stops new calls on an endpoint.
  The flag does not expire; use `resume <id>` to clear it.
- SIGTERM starts a drain. Existing calls continue, including transfers, until they
  finish or the drain limit passes. A second signal forces the stop.
- The Go helper ignores SIGTERM and SIGINT, so a signal to the whole process group
  cannot cut calls. It stops when Python closes its stdin.
- Active calls never move to another worker. If a worker dies, its leases expire
  and other workers can take new calls. DIDs routed to a lost endpoint stay
  unreachable until it returns or each DID is moved in [[didww-setup]].

## Health

The worker writes `/tmp/dograh-sip-heartbeat`; there is no HTTP port. `live` checks
that it is under 10 seconds old; `ready` also checks that it says `ready`.
Neither probe verifies carrier routing or authorizes public calls. Polling failures
clear readiness but keep liveness current while the loop and helper respond.
The loopback manager with a configured peer does not write this file; the
standalone loopback helper without a peer does.

## Docker Compose

`--profile sip` alone starts a worker with no network. For real traffic on Linux,
add the override:

```bash
docker compose -f docker-compose.yaml -f docker-compose.sip.yaml --profile sip up -d
```

It needs Compose 2.24.4 or later. It uses host networking, limits the published
Postgres and Redis ports to `127.0.0.1`, passes the API's storage settings to the
worker and allows 1275 s to stop. The host firewall must restrict the SIP and RTP
ports.

## Helm

Set `sip.enabled=true`. The chart adds a DaemonSet with host networking, one pod per
listed node, and replaces at most one pod at a time without surge. The shared
settings go in the backend ConfigMap.

- `sip.endpoints`, `peer`, `signalSources` and `mediaSources` are required.
- `terminationGracePeriodSeconds` must be at least `drainSeconds` + 75.
- Use the host firewall for source filtering. Do not rely on NetworkPolicy for
  pods on the host network.
- Releases upgraded with `--reuse-values` and no `sip` values render without SIP.

## Known gaps

- `sip.tolerations` is not supported. Select nodes that do not require custom tolerations.
- Readiness can flap during a database-only outage, mainly in outbound-only mode.
- `scripts/dev.py` supports loopback only, and may reject another mode only after
  opening tunnels.
- Public host networking, a live Helm upgrade and carrier behavior are untested.

## Tests

`scripts/test_sip_deployment.py` renders Compose and Helm, including invalid
settings; it needs no cluster. `api/tests/telephony/didww/test_deployment.py` covers
modes, endpoint ownership and draining. Go socket tests are in
`sipworker/sockets_test.go`. A two-worker private cluster run passed during
development, but its harness is not in the repository.
