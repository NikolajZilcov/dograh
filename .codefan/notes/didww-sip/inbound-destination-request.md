# Draft only — Preserve inbound INVITE Request-URI and reject ambiguous To headers

For baresip-python maintainers, with a related Pipecat transport request. Not submitted.

**Use case:** A registration-free SIP endpoint needs to check an authenticated destination against the initial INVITE before answering. The selected account is not the original request target, and a To header is not a substitute for it.

**Observed:** Python 3.13.7, macOS 15 Intel, baresip-python 0.8.4 with pipecat-ai 1.19.0. Two registration-free accounts, no catchall, UDP loopback only, To allowlisted. The incoming handler unconditionally rejects with 480. No carrier credentials, calls to external systems or media required.

**Reproduction:** Bind to 127.0.0.1 on a free port P. Configure users 1001 and 1002. Send independent initial INVITEs to that socket with fresh Call-IDs and transaction branches. Use target sip:1001@127.0.0.1:P and To: <sip:1001@127.0.0.1:P> as the control. Keep the same socket and original To; vary one item per request:

- Replace only the Request-URI host with other.invalid, change only its port, or append ;transport=udp.
- Append a second To: <sip:1002@127.0.0.1:P>.
- Repeat with compact t: instead of the second To:.

All variants reached the handler. Except for call/session IDs, the incoming data was identical. It contained the account address as sipTo and only the first To in sipHeaders. The 480 was issued by the handler, not by conflict detection.

**Requested behavior:**
1. In the native binding, expose the complete initial request target before answer, preserving port, URI parameters and escaping. Keep it distinct from the account address and To. Reject an invalid or truncated target or explicitly flag it as unusable.
2. Reject a missing or duplicated To before dispatch (including mixed case, compact aliases and reversed order), or expose unambiguous occurrence counts and completeness so the application can reject before answer.
3. Pass the target and any ambiguity flags through StackEvent and Call to Pipecat's incoming callback without changing sipTo semantics. No raw message dumps, credentials or SIP tracing required.

**Regression checks:** A valid request exposes its exact target. Changes to host, port and parameters are distinguishable or rejected. Duplicate To forms never appear as an ordinary single destination. Account selection and outbound behavior remain unchanged. The application still owns authentication and destination authorization.

Is there an existing supported API for this evidence before answer? If not, would you accept this change?
