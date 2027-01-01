---
title: DIDWW call lifecycle
summary: How DIDWW calls are admitted, queued, claimed once, supervised, ended and reported, including leases, uncertain outcomes, campaign deferral and known gaps.
category: telephony
---

# DIDWW call lifecycle

Inbound, individual and campaign calls run through the normal agent pipeline.
They work against a local peer, synthetic private peers or, behind readiness
flags, a public carrier; see [[sip-deployment]]. **No live carrier call has been
made.** Account setup and caller-ID approval are in [[didww-setup]]; the SIP
helper and media bridge are in [[sip-runtime]].

## Where things live

| Part | Source |
| --- | --- |
| Outbound submission, status, hang-up | `api/services/telephony/providers/didww/provider.py` |
| `Manager`: routes, claims, supervision | `calls.py` in that package |
| Worker presence | `presence.py` |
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
test calls. Without its override file, the Compose `sip-worker` cannot run these
calls: it has no network and does not set the port.

The loopback worker announces itself in Redis under `sip:didww:loopback:<port>`
with a 4-second expiry. Endpoint workers use the keys in [[sip-deployment]].
Without an available worker, a call is refused before submission.

## Attempt states

Outbound attempts start `queued` → `dialing`; inbound attempts start `ringing`.
Both can become `connected` before reaching `ended`, or end without connecting.
There is at most one attempt per workflow run. Rows hold no SIP passwords or
attempt tokens.

## Outbound

1. `submit_sip` verifies the attempt token and campaign dispatch under lock,
   counts all queued attempts plus live attempts on available workers against
   their combined capacity, binds the call ID and inserts the row.
   `initiate_call` returns once this commits, not on answer.
2. A worker with a waiting attempt reserves a helper slot for 5 s (`hold`), then
   rechecks that it may still accept calls.
3. `claim_sip` rechecks the run, campaign, configuration, numbers and approval.
   Locked candidates are skipped whole, so one busy workspace does not block
   another.
4. The claim commits `queued` → `dialing` before the INVITE. **A claimed attempt
   never returns to the queue**, so it cannot be dialed twice. If the worker
   starts draining before the dial is written, the attempt ends as `unplaced`.

Call IDs carry a prefix derived from the mode and egress list. A worker claims
only attempts with its own prefix, so another deployment's queue is left alone.

A queued attempt expires after 30 s.

| Failure | Exception | Interactive and public API | Campaign |
| --- | --- | --- | --- |
| Not submitted (worker offline, full, paused) | `CallNotSubmittedError` | 503 | Contact deferred 30 s, attempt not consumed |
| Invalid input or caller ID | `ValueError` | 400 | Failure |
| Cancelled before submission | `PlacementCancelled` | Run failed, slot released, cancellation continues | Attempt not consumed |
| Commit unconfirmed after readback | `CallInitiationUncertainError` | 502 | Never redialed as unsubmitted |

`defer_undialed_sip` also returns a campaign contact when its attempt expired or
was paused without ever being claimed, or ended as `unplaced` or `deferred`. It
retires the old run first.

## Inbound

The helper authenticates the caller against a route snapshot refreshed every
10 s (at most 64 routes). `Manager.resolve` then rechecks the database and
requires exactly one current number, configuration and workflow for that
login. Ambiguous or revoked matches are rejected. On an endpoint worker, a
configuration with a managed inbound trunk also needs a confirmed route for that
number on that endpoint. Saved manual inbound credentials still take precedence
over the trunk's own.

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
  which is not retried. An expired lease does not prove the carrier hung up, so
  the run is marked `sip_local_loss` instead of `provider_terminated`. Recovery
  can still finish the run and its campaign without redialing.

The end is stored first, then reported through `status_processor.py`. A report
not acknowledged within 30 s is replayed. If an answered call is interrupted, a
running pipeline keeps its own disposition; otherwise voice recovery records it.

Shared behavior for all providers: when a call ends before its pipeline starts,
the run is saved with an `integrations_only` completion marker. The completion
sweep can then recover a lost webhook job without billing the call.

## Known gaps

- If the first database check after a claim fails, the attempt expires as
  `owner-lost`. A campaign contact that was never dialed is then not retried.
- An answer whose Contact is outside the allowed signal sources is dropped without
  ACK or BYE, so the carrier may keep the call open until it times out.
- Transfers are off by default and have their own gaps; see [[didww-transfers]].

## Tests

`api/tests/telephony/didww/test_calls.py` covers claims, deferral, replay and
both directions with a real helper and a mocked pipeline. `test_supervision.py`
covers outages and lost ownership. `test_deployment.py` covers the claim and
drain races. A complete agent conversation over this path
has not been tested.
