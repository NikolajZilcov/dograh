## [2026-12-30] ingest | DIDWW call lifecycle on a local test peer

Task: `h-didww-call-lifecycle`.

- Added [[didww-calls]]: outbound submission and single claim, inbound admission,
  leases, outcomes, campaign deferral, recovery and known gaps.
- Updated [[didww-setup]]: caller-ID approval, test-only readiness and explicit
  selection replace the setup-only description.
- Updated [[sip-runtime]]: new IPC commands, shared logins, separate timeouts,
  cancellation and disconnect events. Removed limits that no longer apply.

Calls remain loopback-only. No live carrier call has been made.
