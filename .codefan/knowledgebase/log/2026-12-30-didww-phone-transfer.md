## [2026-12-30] ingest | DIDWW phone transfers between local test peers

Task: `h-didww-phone-transfer`.

- Added [[didww-transfers]]: authorization, leg ledger, handoff ownership,
  capacity, charging, usage replay and known gaps.
- Updated [[didww-setup]]: transfer policy action, limits and when it is cleared.
- Updated [[sip-runtime]]: `detach`, per-dial limits, credentialed transfer legs,
  call relay and failed BYE reporting.
- Updated [[didww-calls]]: transfers are no longer listed as unsupported.

Transfers remain loopback-only and off by default. No live transfer has been made.
