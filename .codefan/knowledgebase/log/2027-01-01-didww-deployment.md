## [2027-01-01] ingest | SIP deployment on Compose and multi-node Helm

Task: `h-didww-deployment`.

- Added [[sip-deployment]]: modes, endpoint map, network settings, presence,
  draining, health probes, Compose override, Helm DaemonSet and known gaps.
- Updated [[didww-calls]]: slot reservation before claiming, deployment-specific
  call IDs, `unplaced` and `PlacementCancelled` handling, `sip_local_loss`, and
  removal of gaps that are now fixed.
- Updated [[didww-setup]]: per-endpoint inbound trunks, DID moves, egress changes,
  approval binding, transfer policy resets and public readiness.
- Updated [[sip-runtime]]: source filters, RTP port pairs, listener pinning and the
  `hold`, `release`, `drain` and `resume` commands.
- Updated [[didww-transfers]] and [[sip-helper-build]] for the new modes.

Public networking and carrier behavior have not been tested. Both public readiness
flags stay off by default.
