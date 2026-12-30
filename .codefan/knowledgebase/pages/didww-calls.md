---
title: DIDWW call lifecycle
summary: How local-test DIDWW calls are admitted, queued, claimed once, supervised, ended and reported, including leases, uncertain outcomes, campaign deferral and known gaps.
category: telephony
---

# DIDWW call lifecycle

Inbound, individual and campaign calls run through the normal agent pipeline,
**but only against a SIP peer on `127.0.0.1`**. No live carrier call has been
made. Account setup and caller-ID approval are in [[didww-setup]]; the SIP
helper and media bridge are in [[sip-runtime]].

## Where things live

| Part | Source |
| --- | --- |
| Outbound submission, status, hang-up | `api/services/telephony/providers/didww/provider.py` |
| `Manager`: routes, claims, supervision | `calls.py` in that package |
| Status mapping and reporting | `outcomes.py` |
| Pipeline transport | `transport.py`, accepts only a worker-owned call |
| Durable attempts | `api/db/sip_attempt_client.py`, table `sip_call_attempts` |
| Recovery job | `api/tasks/sip_attempts.py`, every 15 s in ARQ |
| Shared process services | `voice_runtime` in `api/services/pipecat/runtime.py`, used by the API and the SIP worker |

## Enabling local tests

On an isolated installation, apply Alembic revision `a9431a7582df` before
starting the updated processes. Use synthetic credentials and a local peer.
Set `DOGRAH_SIP_ENABLED=1` and `DOGRAH_DIDWW_LOOPBACK_PORT` (the peer's UDP
port, 1–65535) for the API, campaign and SIP processes. The SIP worker prints
its own listener port at startup. Leave the peer port unset to disable DIDWW
test calls. The Compose `sip-worker` cannot run these calls: it has no network and does not set
the port.

The worker announces itself in Redis under `sip:didww:loopback:<port>` with a
4-second expiry. Without that key, a call is refused before submission.

## Attempt states

Outbound attempts start `queued` → `dialing`; inbound attempts start `ringing`.
Both can become `connected` before reaching `ended`, or end without connecting.
There is at most one attempt per workflow run. Rows hold no SIP passwords or
attempt tokens.

## Outbound

1. `submit_sip` verifies the attempt token and campaign dispatch under lock,
   counts queued and live attempts against helper capacity, binds the call ID and
   inserts the row. `initiate_call` returns once this commits, not on answer.
2. The worker polls with `claim_sip`, which rechecks the run, campaign,
   configuration, numbers and approval. Locked candidates are skipped whole, so
   one busy workspace does not block another.
3. The claim commits `queued` → `dialing` before the INVITE. **A claimed attempt
   never returns to the queue**, so it cannot be dialed twice.

A queued attempt expires after 30 s.

| Failure | Exception | Interactive and public API | Campaign |
| --- | --- | --- | --- |
| Not submitted (worker offline, full, paused) | `CallNotSubmittedError` | 503 | Contact deferred 30 s, attempt not consumed |
| Invalid input or caller ID | `ValueError` | 400 | Failure |
| Commit unconfirmed after readback | `CallInitiationUncertainError` | 502 | Never redialed as unsubmitted |

`defer_undialed_sip` also returns a campaign contact when its attempt expired or
was paused without ever being claimed. It retires the old run first.

## Inbound

The helper authenticates the caller against a route snapshot refreshed every
10 s (at most 64 routes). `Manager.resolve` then rechecks the database and
requires exactly one current number, configuration and workflow for that
login. Ambiguous or revoked matches are rejected.

The call ID is a hash of configuration and SIP Call-ID, so a repeated INVITE is a
duplicate. Inside `admit_inbound_call`, after quota, the route is checked again
and the attempt is saved before the call is answered.

## Ownership and timing

Every worker process has a random owner ID. Updates to a live attempt require
that owner, an unexpired lease and an expected state.

| Limit | Value |
| --- | --- |
| Database lease | 30 s |
| Helper watchdog | 20 s, an absolute cutoff computed before the database write |
| Renewal | When 10 s or less remain; control is polled about every 0.5 s |
| Recovery grace | 15 s after the lease expires |

Failed polls are retried but never extend the cutoff. Hang-up requests set
`cancel_requested`; the owning worker acts on it, including while ringing.

## Outcomes

`status_for` maps the end evidence:

- 486 or 600: `busy`. 408, 480 or a confirmed ring timeout: `no-answer`.
- Local cancel, hang-up or shutdown before answer: `canceled`.
- Answered and ended normally: `completed`. Other rejections: `failed`.
- `UNCERTAIN` reasons, such as `owner-lost` and `unconfirmed-timeout`: `error`,
  which is not retried. An expired lease does not prove the carrier hung up.

The end is stored first, then reported through `status_processor.py`. A report
not acknowledged within 30 s is replayed. If an answered call is interrupted, a
running pipeline keeps its own disposition; otherwise voice recovery records it.

Shared behavior for all providers: when a call ends before its pipeline starts,
the run is saved with an `integrations_only` completion marker. The completion
sweep can then recover a lost webhook job without billing the call.

## Known gaps

- `Manager.serve` does not recheck helper readiness or a stop request immediately
  before claiming, so shutdown can use up a contact that was not dialed.
- Inbound calls share helper slots with outbound. One can take the last slot
  after an outbound claim, which then fails with `capacity`.
- Cancelling `initiate_call` during submission can hide a definite deferral.
- `call_has_ended` excludes uncertain endings, but the status processor still
  records `provider_terminated` for them.
- After a 2xx with unusable SDP, Diago may already have sent ACK and BYE.
  Repeating cleanup can change `failed` to `cleanup-failed`; neither triggers a retry.
- Capacity counts attempts across the whole installation, not per worker.
- Transfers are off by default and have their own gaps; see [[didww-transfers]].

## Tests

`api/tests/telephony/didww/test_calls.py` covers claims, deferral, replay and
both directions with a real helper and a mocked pipeline. `test_supervision.py`
covers outages and lost ownership. A complete agent conversation over this path
has not been tested.
