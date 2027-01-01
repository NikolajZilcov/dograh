---
title: DIDWW account setup
summary: DIDWW credentials, number sync, trunk provisioning, confirmed DID routing, caller-ID approval, egress changes, setup locking, readiness and operator settings.
category: telephony
---

# DIDWW account setup

The `didww` provider connects an account, syncs numbers and prepares SIP trunks.
Calls are described in [[didww-calls]], and the modes that allow them in
[[sip-deployment]]. It uses no webhooks. **Setup has been tested against a fake
carrier, not a live account.**

## Where things live

| Part | Source |
| --- | --- |
| Registration and form fields | `api/services/telephony/providers/didww/__init__.py` |
| Credential save rules | `config.py` in that package |
| Carrier HTTP client, pinned API version | `client.py` |
| Trunk and route logic | `provisioning.py` |
| Status and action endpoints | `routes.py`, `GET`/`POST /api/v1/telephony/didww/{config_id}/setup` |
| Readiness checklist, caller-ID approval, transfer policy | `setup.py` |
| Locks, transactions, checkpoints | `api/db/telephony_setup.py`, opened by `TelephonyConfigurationClient.telephony_setup` |
| Setup card | `ui/src/components/telephony/DidwwSetupCard.tsx` |

## Credentials

- Save an API key, or one complete manual SIP username and password pair for
  either direction. On edit, omit unchanged secrets or return their existing
  Dograh masks. New values must not contain spaces or asterisks. If DIDWW
  masks an outbound password, enter the original SIP pair in **Edit**.
- Replacing a saved API key requires a new configuration. Dograh cannot
  verify that a replacement key belongs to the same account.
- `didww_setup` inside the credentials JSON is server-managed. It holds access
  results, trunk intents, generated secrets, the pending preview, the caller-ID
  approval, the transfer policy and receipts of verified routes. Trunks for
  individual endpoints are under `receivers`. Clients cannot
  set it directly. Changing any credential clears the preview, approval and
  transfer policy.
- Configuration create and update, and the DIDWW routes, use `SecretSafeRoute`.
- Number sync stores the DID's UUID as provider metadata. Carrier routing and
  managed outbound trunk setup require that UUID. Manual SIP credentials can
  use an approved default or sole active number for local tests without a sync.

## Actions

Status needs `SETTINGS_READ`; actions need `TELEPHONY_MANAGE`. Isolated mode
refuses every action that contacts DIDWW.

| Action | Effect at DIDWW |
| --- | --- |
| `check` | Reads which resources the key can list |
| `inbound`, `outbound` | Creates the trunk once, or verifies the existing one. Inbound trunks are per endpoint in public mode |
| `sync_egress` | Updates the outbound trunk's allowed SIP and RTP addresses. Public mode only |
| `preview` | Reads only; stores a five-minute confirmation token locally |
| `confirm` | Updates only the previewed DID’s inbound trunk, and only if it differs from the target |
| `approve` | None; records the owner's caller-ID approval locally. Needs outbound calling enabled and, in public mode, the current egress list |
| `transfer_policy` | None; saves or removes the phone transfer policy locally. Saving needs outbound calling enabled and an approved caller ID |

Nothing else writes to DIDWW. Assigning an agent, syncing or deleting in Dograh
leaves carrier routes and trunks in place.

`confirm` consumes the single-use preview, then rechecks the selected number,
assigned agent, receiver and carrier route against the preview before writing.
Grouped DIDs are refused, as are DIDs routed to a Dograh-created trunk outside this
configuration. A DID can move between this configuration's own endpoints. In public
mode, the target worker must be online and not draining for both steps.
The change is verified by reading it back. A simultaneous edit in DIDWW can still
race it, because the write is not conditional.

The outbound trunk allows one caller ID. SIP and RTP are limited to one source IP,
or in public mode to the egress addresses of all endpoints.

## Changing egress addresses

`sync_egress` in `provisioning.py` handles a changed egress list:

1. Read the trunk. It must match the saved list or an earlier pending one;
   anything else is refused as unknown drift.
2. Save the new list as `pending_egress`, and clear the approval and transfer policy.
3. Send the update and verify it by reading back.

A definite rejection clears the pending list and is reported. After an uncertain
reply the list stays pending; running the action again settles it, even if the
operator has reverted the setting. Outbound calls stay blocked while a change is
pending or the saved list differs from the deployment.

## Transfer policy

Phone transfers are off until a policy is saved. It holds:

- `destinations`: 1–100 exact E.164 numbers or prefixes ending in `*`.
- `max_seconds`: per transfer, 1–900, default 600.
- `daily_seconds`: rolling 24-hour budget, at least `max_seconds`.

An invalid stored policy counts as off. Approving again after the trunk,
credentials, mode or egress list changed also clears it, so limits set for local
tests do not carry over to paid calls. [[didww-transfers]] explains how the
limits are applied.

## Create once, then reconcile

Creating a trunk is not idempotent, so the order in `provision()` matters:

1. Look for a trunk with this configuration's random `external_reference_id`.
2. Commit the intent as `pending`, re-lock the selection and recheck it.
3. Send the `POST`, save the ID, then read the trunk back.

An intent is discarded only if the request was never sent or DIDWW clearly
rejected it (`REJECTIONS`). If the POST might have succeeded (for example,
a lost reply, 5xx or subsequent database failure), retries only search for the
original trunk. If none is found,
the user is told to contact DIDWW support. A crash or database outage during
cleanup can leave the same state even when no trunk was created.

## Locking

- A lease per configuration (two minutes) serializes actions; each action has
  a 45-second limit.
- Selected rows are locked with `FOR NO KEY UPDATE`. This blocks edits but still
  lets new workflow runs reference the agent while DIDWW responds. Plain
  `FOR UPDATE` would block those inserts.
- `checkpoint()` commits, which releases the locks, so it re-locks and compares
  credentials and number state before continuing.
- For providers with `setup_actions`, a credential edit passes
  `expected_credentials` and returns 409 if the stored value changed meanwhile.
- Sessions and SQLAlchemy errors must stay in `api/db/`;
  `api/tests/test_db_layer_boundary.py` enforces this.

## Readiness

API access to outbound trunks does not mean DIDWW approved calling. An account
manager must confirm it with `approve` for one number: the trunk's DID, or for
manual credentials the default or only active number. The approval is bound to
the trunk, SIP credentials and number, plus the mode and egress list when endpoints
are configured. It stops applying when any of them changes. It records what the
owner confirmed; Dograh does not verify it with DIDWW.

Only public mode can report live readiness, and each direction needs its flag. In
other modes, completing the outbound steps sets `ready_for_outbound_test` instead. Such a configuration works
only when selected explicitly; the API, campaign form and call dialog never choose
it by default.

`ready_for_inbound` needs an assigned number with a confirmed route to a current
endpoint. Neither value shows whether a worker is online. Purely manual inbound
credentials have no confirmed route, so they never report inbound readiness.

Shared registry fields support this:

- `ProviderSpec.setup_actions` marks a provider with its own setup flow. The UI
  uses it to replace webhook guidance and leave the provider out of the
  suggested accounts in the call dialog. Call and campaign choices depend on
  readiness instead (`ui/src/components/telephony/outbound.ts`).
- `from_steps(test_only=True)` turns completed steps into test readiness, and
  `required_caller_id` limits the call dialog to the approved number.
- `ProviderSetupChecklist.ready_for_inbound` is optional. `None` means not
  reported; `False` stops MCP telephony status from calling an agent reachable.

## Operator settings

Read from the API environment. Addresses must be public IPv4. In public mode the
endpoint map in [[sip-deployment]] replaces the first two. Local test settings are
in [[didww-calls]].

| Variable | Purpose |
| --- | --- |
| `DOGRAH_DIDWW_RECEIVER_IP` | Inbound SIP target, UDP 5060. Required to prepare an inbound trunk |
| `DOGRAH_DIDWW_SOURCE_IP` | Single SIP and RTP egress address. Required for an outbound trunk |
| `DOGRAH_DIDWW_RECEIVER_READY` | `1` allows `confirm` with a valid receiver and opens inbound calls in public mode. Keep unset until the operator has verified public inbound routing |
| `DOGRAH_DIDWW_OUTBOUND_READY` | `1` enables public outbound setup and calling. Verify trunk restrictions and permission in DIDWW first, then enable this flag for guided checks and record caller-ID and egress approval in Dograh |

An inbound trunk is tied to the address and port it was created with. To change
either, add an endpoint with a new ID and move the DIDs. An older single-receiver
trunk is reused if its address and port match the endpoint. Outbound addresses
change through `sync_egress` in public mode.

## Known UI gaps

- The selected number resets when the page refreshes after a successful action.
- Outbound verification can be disabled without naming the number the trunk uses.
- Default caller-ID controls still appear on numbers, but an API-managed trunk
  always uses its own number.
- After a failed `sync_egress`, the card can show old status until it is reloaded.
  The server still enforces the change.
- The transfer section is titled "Local phone transfers" in public mode too.

## Tests

`api/tests/telephony/didww/test_setup.py` covers the API against a stateful fake
carrier. UI tests sit beside the setup card and the telephony, campaign and phone
call pages.
