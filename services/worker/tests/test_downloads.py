"""Downloads of cube sources: pooch's wait and new tries after network errors."""
from __future__ import annotations

import hashlib
import http.server
import threading
import time
from pathlib import Path

import pooch
import pooch.downloaders
import pytest
import requests

from worker import downloads
from worker.downloads import download_timeout, fetch_with_retries, is_network_error


def test_download_timeout_sets_and_restores_pooch_default(monkeypatch):
    monkeypatch.setenv("DISSMODEL_FETCH_TIMEOUT", "450")
    before = pooch.downloaders.DEFAULT_TIMEOUT
    with download_timeout():
        assert pooch.downloaders.DEFAULT_TIMEOUT == 450
    assert pooch.downloaders.DEFAULT_TIMEOUT == before


def test_default_wait_is_longer_than_pooch(monkeypatch):
    monkeypatch.delenv("DISSMODEL_FETCH_TIMEOUT", raising=False)
    with download_timeout():
        assert pooch.downloaders.DEFAULT_TIMEOUT == downloads.DEFAULT_TIMEOUT > 30


def test_bad_setting_falls_back(monkeypatch):
    monkeypatch.setenv("DISSMODEL_FETCH_TIMEOUT", "a lot")
    monkeypatch.setenv("DISSMODEL_FETCH_RETRIES", "-3")
    assert downloads.fetch_timeout() == downloads.DEFAULT_TIMEOUT
    assert downloads.fetch_retries() == 0


def _failing(errors, result="ok"):
    calls = []

    def fetch():
        calls.append(1)
        if errors:
            raise errors.pop(0)
        return result

    return fetch, calls


def test_tries_again_after_a_read_timeout_with_growing_waits():
    errors = [requests.exceptions.ReadTimeout("Read timed out. (read timeout=30)"),
              requests.exceptions.ConnectionError("reset")]
    fetch, calls = _failing(errors)
    waits: list[float] = []
    assert fetch_with_retries(fetch, retries=4, wait=10, sleep=waits.append) == "ok"
    assert len(calls) == 3
    assert waits == [10, 20]


def test_gives_up_after_the_last_try():
    errors = [requests.exceptions.ReadTimeout("slow")] * 3
    fetch, calls = _failing(list(errors))
    with pytest.raises(requests.exceptions.ReadTimeout):
        fetch_with_retries(fetch, retries=2, wait=0, sleep=lambda s: None)
    assert len(calls) == 3


def test_a_wrong_checksum_is_not_tried_again():
    fetch, calls = _failing([ValueError("SHA256 hash of downloaded file does not match")])
    with pytest.raises(ValueError):
        fetch_with_retries(fetch, retries=4, wait=0, sleep=lambda s: None)
    assert len(calls) == 1


@pytest.mark.parametrize("status,retry", [(404, False), (403, False), (429, True), (503, True)])
def test_http_errors(status, retry):
    response = requests.Response()
    response.status_code = status
    assert is_network_error(requests.exceptions.HTTPError(response=response)) is retry


def test_run_pipeline_retries_fetch_with_the_longer_wait(monkeypatch, tmp_path):
    from worker import cubes

    monkeypatch.setenv("DISSMODEL_FETCH_TIMEOUT", "321")
    monkeypatch.setenv("DISSMODEL_FETCH_RETRY_WAIT", "0")
    monkeypatch.setattr(cubes, "check_pipeline", lambda text: None)
    seen: list[tuple[str, float]] = []
    failures = [requests.exceptions.ReadTimeout("Read timed out. (read timeout=30)")]

    def fake_cli(*args):
        seen.append((args[0], pooch.downloaders.DEFAULT_TIMEOUT))
        if args[0] == "fetch" and failures:
            raise failures.pop(0)

    monkeypatch.setattr(cubes, "_cli", fake_cli)
    cubes.run_pipeline("pipeline", "sources", tmp_path / "work")
    assert [c for c, _ in seen] == ["fetch", "fetch", "run", "fetch", "run", "export"]
    assert all(t == 321 for c, t in seen if c in ("fetch", "run"))


class _SlowOnce(http.server.BaseHTTPRequestHandler):
    """Answers the first GET after 3 s, the next ones at once."""

    body = b"settlements" * 100
    gets = 0

    def do_GET(self):
        type(self).gets += 1
        if type(self).gets == 1:
            time.sleep(3)
        self.send_response(200)
        self.send_header("Content-Length", str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, *args):
        pass


def test_pooch_download_after_a_real_timeout(tmp_path):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SlowOnce)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/Assentamento_Brasil.zip"
        sha = hashlib.sha256(_SlowOnce.body).hexdigest()

        def fetch():
            return pooch.retrieve(url, known_hash=f"sha256:{sha}", path=tmp_path,
                                  fname="a.zip", progressbar=False)

        with download_timeout(1):
            path = fetch_with_retries(fetch, retries=2, wait=0, sleep=lambda s: None)
        assert _SlowOnce.gets == 2
        assert Path(path).read_bytes() == _SlowOnce.body
    finally:
        server.shutdown()
