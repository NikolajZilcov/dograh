"""Build the optional SIP helper without requiring a system Go installation."""

import hashlib
import http.client
import os
import platform
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VERSION = "1.26.12"
# Official go.dev/dl archive digests. Update with VERSION.
SHA256 = {
    "darwin-amd64": "2fe7122cfcb50fd1e41e804402900c9ff142bd00aa9e4ffaa0de4f0340b0b5e6",
    "darwin-arm64": "8b4ad658d0e26c675a8ea1577dd19720e0abaa71d1b74745fb780e271889674d",
    "linux-amd64": "625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f",
    "linux-arm64": "f9d17b1a3568a74cf5ff519f43de64dd6b90460fb0fc875324b3df8aba991428",
    "windows-amd64": "9c7ccefaccc9865cc5493fb02f6eddc053d45acbc6e86f30ab6c400613d7fcf4",
    "windows-arm64": "c197d382c02a4f74f1d693fd055d8901d485457f8509c3ddd07a445635d86ef3",
}


def _transient(error: Exception) -> bool:
    if isinstance(error, urllib.error.HTTPError):
        return error.code in (408, 429, 500, 502, 503, 504)
    if isinstance(error, urllib.error.URLError):
        return not isinstance(error.reason, ssl.SSLError)
    if isinstance(error, subprocess.CalledProcessError):
        detail = (error.stderr or "").lower()
        if any(s in detail for s in ("checksum", "security error", "certificate")):
            return False
        return any(
            s in detail
            for s in (
                "408 ",
                "429 ",
                "500 ",
                "502 ",
                "503 ",
                "504 ",
                "timeout",
                "connection reset",
                "connection refused",
                "temporary failure",
                "unexpected eof",
            )
        )
    return isinstance(
        error,
        (
            TimeoutError,
            ConnectionError,
            http.client.IncompleteRead,
            subprocess.TimeoutExpired,
        ),
    )


def _fetch(operation):
    for delay in (1, 2, 0):
        try:
            operation()
            return
        except (OSError, http.client.HTTPException, subprocess.SubprocessError) as exc:
            if not delay or not _transient(exc):
                if isinstance(exc, subprocess.CalledProcessError):
                    print(exc.stderr, file=sys.stderr)
                raise
            time.sleep(delay)


def _download(archive: Path) -> None:
    with (
        urllib.request.urlopen(
            f"https://go.dev/dl/{archive.name}", timeout=120
        ) as response,
        archive.open("wb") as stream,
    ):
        shutil.copyfileobj(response, stream)
        length = response.headers.get("Content-Length")
        if length and stream.tell() < int(length):
            raise http.client.IncompleteRead(b"", int(length) - stream.tell())


def toolchain() -> Path:
    machine = platform.machine().lower()
    arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(machine, machine)
    target = f"{platform.system().lower()}-{arch}"
    if target not in SHA256:
        raise SystemExit(f"Unsupported SIP build platform: {target}")
    cache = ROOT / "run" / f"go{VERSION}.{target}"
    binary = cache / "bin" / ("go.exe" if os.name == "nt" else "go")
    if binary.exists():
        return binary
    cache.parent.mkdir(exist_ok=True)
    suffix = "zip" if os.name == "nt" else "tar.gz"
    with tempfile.TemporaryDirectory(dir=cache.parent) as tmp:
        archive = Path(tmp) / f"go{VERSION}.{target}.{suffix}"
        _fetch(lambda: _download(archive))
        with archive.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != SHA256[target]:
                raise SystemExit("Incorrect SIP toolchain checksum")
        if suffix == "zip":
            with zipfile.ZipFile(archive) as sdk:
                sdk.extractall(tmp)
        else:
            with tarfile.open(archive) as sdk:
                sdk.extractall(tmp, filter="data")
        (Path(tmp) / "go").rename(cache)
    return binary


def build(dest: Path) -> None:
    go = toolchain()
    env = dict(
        os.environ, GOWORK="off", GOENV="off", GOTOOLCHAIN="local", CGO_ENABLED="0"
    )
    dest.mkdir(parents=True, exist_ok=True)
    name = "dograh-sip.exe" if os.name == "nt" else "dograh-sip"

    def run(*args, **kwargs):
        subprocess.run(
            [go, *args], cwd=ROOT / "sipworker", env=env, check=True, **kwargs
        )

    _fetch(
        lambda: run("mod", "download", timeout=180, stderr=subprocess.PIPE, text=True)
    )
    env["GOPROXY"] = "off"
    run("mod", "verify")
    with tempfile.TemporaryDirectory(dir=dest) as tmp:
        binary = Path(tmp) / name
        run("build", "-mod=readonly", "-trimpath", "-o", binary, ".")
        # Ship the dependency sources and their notices alongside the executable.
        vendor = Path(tmp) / "vendor"
        run("mod", "vendor", "-o", vendor)
        shutil.copy(go.parents[1] / "LICENSE", vendor / "GO-LICENSE")
        sources = "dograh-sip-sources.tar.gz"
        with tarfile.open(Path(tmp) / sources, "w:gz") as archive:
            archive.add(vendor, arcname="vendor")
        (Path(tmp) / sources).replace(dest / sources)
        binary.replace(dest / name)


if __name__ == "__main__":
    build(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(sys.executable).parent)
