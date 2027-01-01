---
title: SIP runtime worker
summary: Opt-in Go SIP helper supervised by Python, covering admission, stdio IPC, backpressure, keypad pacing, Pipecat attachment and known limits.
category: telephony
---

# SIP runtime worker

Direct SIP trunk calling without a PBX. It is off by default. Without network
settings, signaling and media stay on `127.0.0.1`; isolated and public modes are in
[[sip-deployment]]. **It has not been used with a carrier.** When a peer port is
configured, the entry point runs the DIDWW call manager described in
[[didww-calls]]; otherwise it starts with no routes. Building and packaging:
[[sip-helper-build]].

This is unrelated to the "Dograh Managed SIP" product documented in
`docs/integrations/telephony/dograh-sip.mdx`, which uses Cloudonix. The helper
binary merely has a similar name, `dograh-sip`.

## Ownership

| Part | Source | Owns |
| --- | --- | --- |
| Go helper | `sipworker/` (sipgo, Diago) | SIP over UDP, authentication, call slots, RTP, G.711 |
| Supervisor | `api/services/sip_runtime/worker.py` | Child process, IPC, `Worker` and `Call` |
| Pipecat adapter, call relay | `api/services/sip_runtime/bridge.py` | `FrameBridge`, `CallTransport`, `bridge_calls` |
| Entry point | `api/services/sip_runtime/__main__.py` | Runs only when `DOGRAH_SIP_ENABLED=1` |

The package sits outside `api/services/telephony` because importing that package
registers every provider. The entry point loads the voice runtime and DIDWW
manager only when a peer port is set.

The Go helper exists because Pipecat's native SIP binding (baresip) does not
expose enough evidence of the called destination: a changed Request-URI host or
conflicting `To` headers looked the same to the handler. The optional
`test_binding_probe.py` records this. `test_loopback_media.py` covers the
binding's two-way audio, keypad and hang-up.

## IPC

Newline-delimited JSON over the child's stdin and stdout. The first line sent is
the configuration, including route credentials; a `dial` can carry credentials
for that call only. Nothing goes through arguments or the environment, and stderr
is discarded.

- Commands: `dial`, `accept`, `reject`, `hangup`, `detach`, `audio`, `digit`,
  `routes`, `alive`, `hold`, `release`, `drain`, `resume`, `stop`.
- `dial` can shorten ringing with `RingMS` (at most 45 s) and cap time after
  answer with `MaxSeconds` (at most 900). The helper enforces both.
- Events: `ready`, `incoming`, `connected`, `audio`, `digit`, `digit-sent`,
  `updated`, `invalid`, `ended` (with the SIP status when known).
- `routes` replaces all inbound routes at once. `hold` reserves an ordinary slot for
  5 s and a `dial` with the same ID uses it; `release` gives it back. `drain` refuses
  new ordinary calls until `resume`. The helper answers these with `updated` or
  `invalid`.
- `Until` on `dial`, `accept` and `alive` sets an absolute watchdog cutoff, at most
  20 s ahead. The helper ends the call if it is not renewed.
- Audio is 320 bytes per message: 20 ms of mono 8 kHz int16 PCM.
- The helper ignores SIGTERM and SIGINT. Closing stdin stops it. It drains for up to 2 s; Python kills it after 3 s.
- If the helper dies, readiness clears and every call ends as `disconnected`.

## Admission

`sipworker/admission.go` checks the original datagram before sipgo creates a
transaction:

- The source must be in the allowed signal ranges, as must `Via` on requests and
  any `Contact`. Replies must carry the helper's own advertised `Via`.
- The Request-URI must match a configured route exactly, with one identical `To`.
  Redirect and routing headers such as `Diversion` and `Route` are refused.
  Datagrams that fail are dropped without a SIP response.
- Request SDP must describe one audio stream in the allowed media ranges. SDP in an
  answer is checked by the dialer instead, which sends ACK and BYE if it is unusable.
- The caller number comes from `From` and is separate from the trunk login. It is
  caller-asserted, not proof of identity.

After the datagram passes the filter, request middleware challenges the INVITE
with 401 (407 in proxy mode). Digest nonces are single-use, expire after 5 s,
and are bound to the URI and Call-ID. Routes may share a login or number, but the
credentials must match exactly one route for the dialed number. Only canonical
MD5 `qop=auth` is accepted. Python must then call `accept()` before
the call is answered.

## Sockets

`sipworker/sockets.go` opens an even RTP port and the next odd port for RTCP from a
fixed range, 20000–20999 on loopback. After negotiation each socket accepts packets
only from the negotiated address and port. Requests within a call, such as ACK and
BYE, always leave from the listening SIP port (`boundRequester` in `main.go`), even
if the peer's Contact uses another port.

## Capacity

`capacity` limits ordinary calls (1–32, default 2). One extra slot per helper is
reserved for a transfer leg, which needs a connected parent. The leg must use the
parent's route unless the `dial` carries its own credentials, which also requires
`MaxSeconds`. Ending the parent ends the leg. A dial without a free slot ends with reason
`capacity`.

## Timeouts

`Settings` has separate limits. The last three fall back to `timeout_ms` when 0.

| Setting | Covers | With the DIDWW manager |
| --- | --- | --- |
| `timeout_ms` | Waiting for Python to accept an inbound call | 10 s |
| `ring_ms` | Outbound ringing | 45 s |
| `ack_ms` | Waiting for ACK after answering | 5 s |
| `idle_ms` | No incoming audio or keypad input (`missing-rtp`) | 30 s |

## Cancelling a ringing call

The helper sends CANCEL itself and keeps reading INVITE responses for up to 1 s.
If an answer crosses the CANCEL, it sends ACK and BYE. Without a final INVITE
response it reports `unconfirmed-timeout`, never a confirmed cancellation.

## Backpressure

Stale audio is dropped; control events and keypad input are kept.

- **Helper to Python:** one ordered queue. Each call may have 8 audio events
  outstanding (`audioWindow`); excess PCM is dropped. Control events wait for
  stdout or shutdown, so a slow reader does not end other calls.
- **Python receive queue:** 32 entries per call. The oldest audio is evicted
  first, so a pipeline may attach late. Only a 33rd unread digit ends the call,
  with reason `backpressure`.
- **Outbound:** audio is dropped when the send queue is nearly full, leaving a
  slot for a digit. Each digit waits for `digit-sent` before the next, and
  speech can continue between digits.
- Incoming A–D keys are skipped because Pipecat's `KeypadEntry` lacks them.

## Pipecat attachment

`CallTransport(call)` attaches one connected call to one pipeline, resampling
between 8 kHz and the pipeline rate (16 kHz by default). It raises
`on_client_connected` and, for a remote or local hang-up,
`on_client_disconnected`; a local one passes `local_stop=True`, recorded as system
cancelled. Any other end reason is a permanent pipeline error. An interruption
drops buffered audio. Input cleanup hangs up the SIP call.

Keypad frames are sent one digit at a time, up to 64 digits per frame.

## Bridging two calls

Transfers ([[didww-transfers]]) take a call away from its pipeline:

- `Call.detach()` clears received audio and digits. Pipeline reads then wait
  instead of raising a disconnect, pipeline writes are discarded, and input
  cleanup no longer hangs up the call.
- `bridge_calls` sends `detach`, so the helper drops agent audio it has already
  queued. It then relays 8 kHz audio and digits marked `Bridged` until either
  call ends. The caller of `bridge_calls` must hang up both calls.
- If a transfer leg's BYE fails, its reason is always `cleanup-failed`, even
  after a media error. Ordinary calls keep the media error, such as `missing-rtp`.

## Known limits

Resolve these before carrier use:

- Inbound G.711 packets must be exactly 160 bytes (20 ms).
- The Digest and header rules match the offline test peer, not a verified carrier
  profile.

## Tests

`api/tests/telephony/sip_runtime/test_worker.py` runs two real helpers on
loopback, including a Pipecat pipeline. Its helper tests skip if the binary is
missing, but fail when `DOGRAH_SIP_ENABLED=1`. Go tests are in
`sipworker/*_test.go`. The baresip probes skip unless that binding is installed;
a skip is not evidence that they pass. Run the optional native media probes in
an isolated environment: unlike the Go helper, baresip can bind RTP and RTCP
sockets on all interfaces even when its peer is on loopback.
