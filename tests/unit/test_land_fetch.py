"""A download that ends early must be retried or fail, never land as if it were whole."""

import http.server
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src" / "jobs"))

import land_ghcn  # noqa: E402

BODY = b"ET000063450,20260101,PRCP,12\n" * 100


@pytest.fixture
def server(monkeypatch):
    """Announces the full length, but closes early for the first `cut` requests."""
    state = {"cut": 0, "requests": 0}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 (name set by http.server)
            state["requests"] += 1
            body = BODY[:500] if state["requests"] <= state["cut"] else BODY
            self.send_response(200)
            self.send_header("Content-Length", str(len(BODY)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    httpd = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    monkeypatch.setattr(land_ghcn.time, "sleep", lambda _: None)
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    yield f"http://127.0.0.1:{httpd.server_port}/x.csv.gz", state
    httpd.shutdown()


def test_cut_off_download_is_retried_until_whole(server, tmp_path):
    url, state = server
    state["cut"] = 2
    target = tmp_path / "batch" / "x.csv.gz"
    assert land_ghcn.fetch(url, str(target)) == len(BODY)
    assert target.read_bytes() == BODY and state["requests"] == 3


def test_download_that_never_completes_fails_and_lands_nothing(server, tmp_path):
    url, state = server
    state["cut"] = 99
    target = tmp_path / "batch" / "x.csv.gz"
    with pytest.raises(OSError, match="got 500 of"):
        land_ghcn.fetch(url, str(target))
    assert not target.exists()
