## [2026-12-28] ingest | Loopback SIP runtime and helper packaging

Task: `h-didww-sip-runtime`.

- Added [[sip-runtime]]: ownership, IPC, admission, capacity, backpressure,
  Pipecat attachment and known limits.
- Added [[sip-helper-build]]: verified build, retries, and where the helper is
  built or enabled.
- Updated `AGENTS.md`, `docs/contribution/setup.mdx` and
  `docs/contribution/reference.mdx` for the new directory, the opt-in setting and
  devcontainer rebuilds.

The runtime is loopback-only. No carrier calls have been made with it.
