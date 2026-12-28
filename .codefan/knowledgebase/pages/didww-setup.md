---
title: DIDWW account setup
summary: Setup-only DIDWW provider covering credentials, number sync, trunk provisioning, confirmed DID routing, setup locking, readiness and operator settings. No calls yet.
category: telephony
---

# DIDWW account setup

The `didww` provider connects an account, syncs numbers and prepares SIP trunks.
**It cannot place or receive calls yet**: `provider.py` and `transport.py` raise
on every call and media path, and nothing connects it to [[sip-runtime]]. It uses
no webhooks. Behavior has been tested against a fake carrier, not a live account.

## Where things live

| Part | Source |
| --- | --- |
| Registration and form fields | `api/services/telephony/providers/didww/__init__.py` |
| Credential save rules | `config.py` in that package |
| Carrier HTTP client, pinned API version | `client.py` |
| Trunk and route logic | `provisioning.py` |
| Status and action endpoints | `routes.py`, `GET`/`POST /api/v1/telephony/didww/{config_id}/setup` |
| Readiness checklist | `setup.py` |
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
  results, trunk intents, generated secrets, the pending preview and receipts of
  verified routes. Clients cannot set it.
- Configuration create and update, and the DIDWW routes, use `SecretSafeRoute`.
- Number sync stores the DID's UUID as provider metadata. A manually added number
  has none, so it cannot be routed or used as an outbound trunk's caller ID until
  a sync finds it.

## Actions

Status needs `SETTINGS_READ`; actions need `TELEPHONY_MANAGE`.

| Action | Effect at DIDWW |
| --- | --- |
| `check` | Reads which resources the key can list |
| `inbound`, `outbound` | Creates the trunk once, or verifies the existing one |
| `preview` | Reads only; stores a five-minute confirmation token locally |
| `confirm` | Updates only the previewed DID’s inbound trunk, and only if it differs from the target |

Nothing else writes to DIDWW. Assigning an agent, syncing or deleting in Dograh
leaves carrier routes and trunks in place.

`confirm` consumes the single-use preview, then rechecks the selected number,
assigned agent, receiver and carrier route against the preview before writing. Grouped DIDs and DIDs routed to another Dograh-created trunk are refused.
The change is verified by reading it back. A simultaneous edit in DIDWW can still
race it, because the write is not conditional.

The outbound trunk allows one caller ID and one source IP for SIP and RTP.

## Create once, then reconcile

Creating a trunk is not idempotent, so the order in `provision()` matters:

1. Look for a trunk with this configuration's random `external_reference_id`.
2. Commit the intent as `pending`, re-lock the selection and recheck it.
3. Send the `POST`, save the ID, then read the trunk back.

An intent is discarded only if the request was never sent or DIDWW clearly
rejected it (`CREATE_REJECTIONS`). If the POST might have succeeded (for example,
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

API access to outbound trunks does not mean DIDWW approved calling. The checklist
shows approval as unconfirmed and both directions as not connected, so neither
direction ever reports ready.

Two shared registry additions support this:

- `ProviderSpec.setup_actions` marks a provider with its own setup flow. The UI
  uses it to replace webhook guidance and, in
  `ui/src/components/telephony/outbound.ts`, to exclude the provider from call and
  campaign choices. Revisit that exclusion when calling is connected.
- `ProviderSetupChecklist.ready_for_inbound` is optional. `None` means not
  reported; `False` stops MCP telephony status from calling an agent reachable.

## Operator settings

Read from the API environment. Addresses must be public IPv4.

| Variable | Purpose |
| --- | --- |
| `DOGRAH_DIDWW_RECEIVER_IP` | Inbound SIP target, UDP 5060. Required to prepare an inbound trunk |
| `DOGRAH_DIDWW_SOURCE_IP` | Single SIP and RTP egress address. Required for an outbound trunk |
| `DOGRAH_DIDWW_RECEIVER_READY` | `1` allows `confirm` with a valid receiver IP. Keep unset until authenticated public inbound routing and the call lifecycle are deployed and verified |

An existing trunk is tied to the IP it was created with; changing the setting
makes later setup actions for that trunk fail rather than move it.

## Known UI gaps

- The selected number resets when the page refreshes after a successful action.
- Outbound verification can be disabled without naming the number the trunk uses.
- Default caller-ID controls still appear on numbers although calling is not
  connected.

## Tests

`api/tests/telephony/didww/test_setup.py` covers the API against a stateful fake
carrier. UI tests sit beside the setup card and the telephony, campaign and phone
call pages.
