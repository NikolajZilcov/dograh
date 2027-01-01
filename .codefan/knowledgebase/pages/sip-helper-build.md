---
title: SIP helper build and packaging
summary: How scripts/build_sip.py builds and verifies the Go SIP helper, and how dev setup, Docker images, Compose and CI include or enable it.
category: telephony
---

# SIP helper build and packaging

`scripts/build_sip.py` builds the `dograh-sip` binary used by [[sip-runtime]].
No system Go installation is needed.

## Build steps

1. Download the pinned Go SDK (`VERSION`) into the ignored `run/` directory and
   check it against the `SHA256` table. An existing SDK there is reused.
2. Run `go mod download`, then `go mod verify`.
3. Build with `GOPROXY=off`, `CGO_ENABLED=0` and `-mod=readonly`.
4. Write the binary and `dograh-sip-sources.tar.gz` (dependency sources and
   license notices) next to the Python executable, or to the directory given as
   the first argument.

`executable()` in `api/services/sip_runtime/worker.py` looks for the binary next
to the running Python.

Each download gets three attempts with 1 s and 2 s waits, for transient errors
only. Checksum, security and certificate failures are never retried. Some
transient DNS, network and HTTP/2 module errors are not recognized and fail on
the first attempt.

A cold build needs access to `go.dev` and the Go module proxy.

## Where it is built and enabled

| Place | Built | Started |
| --- | --- | --- |
| `scripts/dev.py setup` / `up` | When `DOGRAH_SIP_ENABLED=1` in the environment or `api/.env` | `up` adds a `sip` process, without reload on save |
| `scripts/setup_requirements.sh` / `.ps1` | When `DOGRAH_SIP_ENABLED=1` in the shell | No |
| `api/Dockerfile` | Always, in the `sip-builder` stage | No |
| `.devcontainer/Dockerfile` | Always, into the venv template | No |
| `docker-compose.yaml` | Uses the API image | Only with `--profile sip`; `network_mode: none` unless `docker-compose.sip.yaml` is added |
| `deploy/helm/dograh` | Uses the API image | Only with `sip.enabled=true`; see [[sip-deployment]] |
| `.github/workflows/api-tests.yml` | Yes | Go format, vet and race checks, then pytest |

Set `DOGRAH_SIP_ENABLED=1` for both `dev.py setup` (build) and `dev.py up`
(start). `dev.py` supports loopback mode only. `api/.env` overrides the shell in `dev.py`. Both image builds share
BuildKit caches for the SDK, modules and build output. The final API image
contains the binary and source archive, not the Go toolchain.

## Changing the Go version

Update `VERSION` and every digest in `SHA256` together, plus the toolchain path
in `.github/workflows/api-tests.yml`, which repeats the version.
