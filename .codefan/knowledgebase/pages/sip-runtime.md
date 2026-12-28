---
title: SIP runtime worker
summary: Opt-in, loopback-only Go SIP helper supervised by Python, covering admission, stdio IPC, backpressure, keypad pacing, Pipecat attachment and known limits.
category: telephony
---

# SIP runtime worker

Groundwork for direct SIP trunk calling without a PBX. It is off by default and
**cannot reach a carrier**: signaling and media are restricted to `127.0.0.1`,
and the packaged entry point starts with no routes. No telephony provider or
workflow uses it yet; [[didww-setup]] only prepares accounts and trunks.
Building and packaging: [[sip-helper-build]].

This is unrelated to the "Dograh Managed SIP" product documented in
`docs/integrations/telephony/dograh-sip.mdx`, which uses Cloudonix. The helper
binary merely has a similar name, `dograh-sip`.

## Ownership

| Part | Source | Owns |
| --- | --- | --- |
| Go helper | `sipworker/` (sipgo, Diago) | SIP over UDP, authentication, call slots, RTP, G.711 |
| Supervisor | `api/services/sip_runtime/worker.py` | Child process, IPC, `Worker` and `Call` |
| Pipecat adapter | `api/services/sip_runtime/bridge.py` | `FrameBridge`, `CallTransport` |
| Entry point | `api/services/sip_runtime/__main__.py` | Runs only when `DOGRAH_SIP_ENABLED=1` |

The package sits outside `api/services/telephony` because importing that package
registers every provider. Pipecat is imported only by `bridge.py`.

The Go helper exists because Pipecat's native SIP binding (baresip) does not
expose enough evidence of the called destination: a changed Request-URI host or
conflicting `To` headers looked the same to the handler. The optional
`test_binding_probe.py` records this. `test_loopback_media.py` covers the
binding's two-way audio, keypad and hang-up.

## IPC

Newline-delimited JSON over the child's stdin and stdout. The first line sent is
the configuration, including route credentials; nothing goes through arguments
or the environment, and stderr is discarded.

- Commands: `dial`, `accept`, `reject`, `hangup`, `audio`, `digit`, `stop`.
- Events: `ready`, `incoming`, `connected`, `audio`, `digit`, `digit-sent`, `ended`.
- Audio is 320 bytes per message: 20 ms of mono 8 kHz int16 PCM.
- Closing stdin stops the helper. It drains for up to 2 s; Python kills it after 3 s.
- If the helper dies, readiness clears and every call ends as `disconnected`.

## Admission

`sipworker/admission.go` checks the original datagram before sipgo creates a
transaction:

- The Request-URI must match a configured route exactly, with one identical `To`.
  Redirect and routing headers such as `Diversion` and `Route` are refused.
  Datagrams that fail are dropped without a SIP response.
- SDP must describe one audio stream on loopback.
- The caller number comes from `From` and is separate from the trunk login. It is
  caller-asserted, not proof of identity.

After the datagram passes the filter, request middleware challenges the INVITE
with 401 (407 in proxy mode). Digest nonces are single-use, expire after 5 s,
and are bound to the URI and Call-ID. Credentials belong to one route. Only
canonical MD5 `qop=auth` is accepted. Python must then call `accept()` before
the call is answered.

## Capacity

`capacity` limits ordinary calls (1–32, default 2). One extra slot per helper is
reserved for a transfer leg, which needs a connected parent on the same route.
Ending the parent ends the leg.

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
between 8 kHz and the pipeline rate (16 kHz by default). Remote hang-up pushes
`CancelWorkerFrame` upstream. Input cleanup hangs up the SIP call.

## Known limits

Resolve these before carrier use:

- `timeout_ms` covers admission, ringing, ACK and media idle. Only decoded audio
  resets the idle timer (`missing-rtp`).
- Inbound G.711 packets must be exactly 160 bytes (20 ms).
- Repeated digits with no audio between them can share an RTP timestamp, so a
  receiver may merge them.
- A very long digit sequence in one frame may exceed Pipecat's write timeout.
- End reasons can be lost or imprecise: cancelling while ringing reports
  `timeout`, shutdown can lose `ended` events, a failed hang-up can mask a setup
  error, and `CancelWorkerFrame` carries no reason.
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
