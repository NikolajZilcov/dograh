"""Exercise cold SIP build failures without downloading an SDK or modules."""

import io
import subprocess
import urllib.error
from unittest.mock import Mock, call

import pytest

from scripts import build_sip


def response(payload, length):
    stream = Mock(wraps=io.BytesIO(payload))
    stream.headers = {"Content-Length": str(length)}
    return stream


def test_sdk_retry_replaces_partial_file(monkeypatch, tmp_path):
    from contextlib import nullcontext

    sleep = Mock()
    fetch = Mock(
        side_effect=[
            urllib.error.HTTPError("url", 503, "busy", {}, None),
            nullcontext(response(b"partial", 10)),
            nullcontext(response(b"ok", 2)),
        ]
    )
    monkeypatch.setattr(build_sip.time, "sleep", sleep)
    monkeypatch.setattr(build_sip.urllib.request, "urlopen", fetch)
    path = tmp_path / "sdk"
    build_sip._fetch(lambda: build_sip._download(path))
    assert path.read_bytes() == b"ok"
    assert sleep.call_args_list == [call(1), call(2)]


def test_bad_sdk_checksum_is_terminal(monkeypatch, tmp_path):
    monkeypatch.setattr(build_sip, "ROOT", tmp_path)
    monkeypatch.setattr(build_sip.platform, "system", lambda: "Linux")
    monkeypatch.setattr(build_sip.platform, "machine", lambda: "x86_64")
    download = Mock(side_effect=lambda path: path.write_bytes(b"bad"))
    monkeypatch.setattr(build_sip, "_download", download)
    with pytest.raises(SystemExit, match="checksum"):
        build_sip.toolchain()
    download.assert_called_once()
    assert not list((tmp_path / "run").iterdir())


def module_failure(detail):
    return subprocess.CalledProcessError(1, ["go", "mod", "download"], stderr=detail)


@pytest.mark.parametrize(
    "errors, attempts",
    [
        (["503 Service Unavailable"] * 3, 3),
        (["checksum mismatch", "unexpected EOF"], 1),
        (["SECURITY ERROR: checksum mismatch; 503 Service Unavailable"], 1),
        (["unknown revision"], 1),
    ],
)
def test_module_failure_is_bounded(monkeypatch, tmp_path, errors, attempts):
    monkeypatch.setattr(build_sip, "toolchain", lambda: tmp_path / "go")
    monkeypatch.setattr(build_sip.time, "sleep", Mock())
    run = Mock(side_effect=[module_failure(s) for s in errors])
    monkeypatch.setattr(build_sip.subprocess, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        build_sip.build(tmp_path)
    assert run.call_count == attempts
    assert not list(tmp_path.iterdir())


def test_module_recovery_still_requires_verification(monkeypatch, tmp_path):
    monkeypatch.setattr(build_sip, "toolchain", lambda: tmp_path / "go")
    monkeypatch.setattr(build_sip.time, "sleep", Mock())
    run = Mock(
        side_effect=[
            module_failure("connection reset by peer"),
            None,
            subprocess.CalledProcessError(1, ["go", "mod", "verify"]),
        ]
    )
    monkeypatch.setattr(build_sip.subprocess, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        build_sip.build(tmp_path)
    assert [c.args[0][1:] for c in run.call_args_list] == [
        ["mod", "download"],
        ["mod", "download"],
        ["mod", "verify"],
    ]
    assert not list(tmp_path.iterdir())
