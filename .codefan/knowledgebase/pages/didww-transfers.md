---
title: DIDWW phone transfers
summary: How DIDWW calls are handed to another phone number, covering authorization, the leg ledger, atomic handoff, the bridge, capacity, charging and known gaps.
category: telephony
---

# DIDWW phone transfers

An agent can hand an inbound or outbound DIDWW call to an authorized phone
number. The SIP worker dials a second leg and relays audio between the two
parties; it does not use carrier REFER. It needs outbound calling enabled in one of
the modes in [[sip-deployment]], as for any outbound call in [[didww-calls]].
**No live transfer has been made.**

## Where things live

| Part | Source |
| --- | --- |
| `authorize`, `TransferSession`, `TransferLeg` | `api/services/telephony/providers/didww/transfers.py` |
| `DidwwTransferPolicy` | `setup.py` in that package; edited as described in [[didww-setup]] |
| Leg ledger | `api/db/sip_transfer_client.py`, table `sip_transfer_legs` |
| Second concurrency slot | `transfer_slot` in `api/services/call_concurrency/service.py` |
| Audio and digit relay | `bridge_calls` in `api/services/sip_runtime/bridge.py`, see [[sip-runtime]] |
| Tool handling | `LOCAL_TRANSFER` branch in `api/services/workflow/pipecat_engine_custom_tools.py` |

Apply Alembic revision `f37b50ea9a64`, then rebuild the SIP helper and restart
the API, task and SIP workers together. The updated worker and sweep need the
table, and the Python worker needs the helper's new commands.

## Authorization

Transfers are off until a policy is saved, and a new approval after a mode, egress
or credential change clears it. Without one, `transfer_tool_enabled`
hides transfer tools from the agent for that call. The policy is checked again
when the tool runs and when the leg is reserved.

`reserve_sip_transfer` locks the parent attempt, run, configuration and numbers,
then requires:

- a connected, uncancelled parent owned by this worker, and a running run;
- an allowed destination, an approved caller ID and outbound SIP credentials
  from the same configuration (inbound credentials are never used);
- no open leg, repeated transfer ID or uncertain earlier leg for this parent,
  and fewer than three earlier legs;
- enough budget for the full reservation.

The reservation commits before the INVITE. With a nonempty string `tool_call_id`,
the handler derives the transfer ID from that ID and the original call ID, so
replaying the same command cannot dial twice. Without one, the handler generates
a fresh UUID for each invocation. Partial unique indexes allow one open leg per
parent and per worker.

## Limits and charging

Spend is limited in connected seconds, not currency.

- The reservation is the shorter of the policy's `max_seconds` and the whole
  seconds left in the workflow's call duration limit, including any stricter
  share-link or share-card cap. Ringing also uses up the remaining call time.
- The budget covers a configuration over a rolling 24 hours: charged seconds of
  ended legs plus the reservations of open ones.
- The Go helper enforces the maximum from answer, independently of Python. The
  worker also stops at the workflow's deadline.
- Ringing is limited by the tool timeout, at most 45 s.

| Outcome | Charge |
| --- | --- |
| Confirmed unanswered | 0 |
| Answer crossed a cancel and was cleared before media started | 1 second |
| Ended after answer | Elapsed seconds, rounded up, at most the reservation |
| `UNCERTAIN` reason, including an unconfirmed BYE or a lost worker | Full reservation |

## Handoff

`TransferLeg.dial` owns the outcome, not the tool. After the leg connects and the
ledger confirms both legs, these steps run without an `await`:

1. `parent.detach()` stops agent audio in both directions.
2. The result future is set.
3. `on_handoff` records the result and disposition, then calls
   `PipecatEngine.start_call_shutdown`.

Before that point, cancelling the tool cancels the pending dial. After it,
cancelling the tool leaves the bridge running and the agent muted.
`on_handoff` must not wait for shutdown, because shutdown can cancel the tool and
wait for it.

If the transfer fails while the caller is connected, the pipeline is unmuted and
the agent gets a `transfer_failed` result with a reason. There is no Redis
notification; other providers still use `call_transfer_manager.py`.

## After handoff

- Either party hanging up, a limit, shutdown or lost ownership ends both legs.
  The agent never rejoins.
- `run_pipeline_telephony` waits in its `after_pipeline` hook before releasing the
  original slot, so both slots stay counted until the bridge ends.
- Agent duration stops at `handoff_at`, even while final extraction runs. Bridge
  time is not billed as agent time.
- The bridged conversation is not recorded or transcribed.
- A draining worker can still start a transfer for a call it already owns.

## Usage and recovery

The 15-second `sweep_sip_attempts` job ends legs whose lease expired more than
15 s ago as `owner-lost`. Once the run is complete, it copies each ended leg into
`usage_info.transfer_legs`, keyed by leg ID, and sets `reported_at`. Completion
webhooks can be sent before that. A leg never changes the parent's outcome or
triggers a campaign retry.

Other late writers must merge into `usage_info` under the run row lock. QA does
this with `add_qa_usage`; writing back an older copy would erase the legs.

## Known gaps

- Cancelling a still-ringing transfer during graceful shutdown can briefly reopen
  caller input.
- Reservation locks use `NOWAIT`, so brief contention fails the transfer without
  dialing.
- A Redis error while releasing the transfer slot may go unlogged there; the slot
  then counts until it expires.
- The run detail API does not expose transfer legs.
- The setup card does not say that the workflow duration limit can shorten a
  transfer.

## Tests

`api/tests/telephony/didww/test_transfers.py` covers both directions with real
helpers, tones and digits, plus failures, cancellation, deadlines, lost
ownership, budgets and usage replay. The model, final extraction and run
persistence are stubbed.
