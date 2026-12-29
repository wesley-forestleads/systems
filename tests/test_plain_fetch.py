"""Unit tests for fast-fail TCP connect timeouts and HTTP-skip behavior in plain_fetch.py and plain_fetch_split.py."""
from __future__ import annotations

import pathlib
import sys
from unittest.mock import patch

import pytest
import requests

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import plain_fetch as pf  # noqa: E402
import plain_fetch_split as pfs  # noqa: E402


class DummyResponse:
    def __init__(self, url: str, status_code: int = 200, html: str = "<html><body>ok</body></html>"):
        self.url = url
        self.status_code = status_code
        self._body = html.encode("utf-8")
        self.headers = {"content-type": "text/html; charset=utf-8"}
        self.encoding = "utf-8"

    def iter_content(self, chunk_size: int = 65536):
        yield self._body

    def close(self):
        pass


def test_connect_timeout_is_not_retried_and_skips_http_same_host():
    calls: list[str] = []

    def fake_get(url, **kwargs):
        calls.append(url)
        raise requests.exceptions.ConnectTimeout("TCP SYN dropped / connect timed out")

    with patch.object(pf, "sess") as mock_sess, patch("time.sleep", return_value=None):
        mock_sess.return_value.get.side_effect = fake_get

        # 1. fetch_retry must NOT retry a ConnectTimeout
        r = pf.fetch_retry("https://deadhost.example")
        assert r["ok"] is False
        assert r["err"].startswith("connect_timeout"), f"Expected connect_timeout err, got {r['err']!r}"
        assert calls == ["https://deadhost.example"], f"ConnectTimeout should make 1 attempt, got {calls}"

        # 2. plain_fetch.do_site must skip http://deadhost.example after https:// connect_timeout
        calls.clear()
        res_site = pf.do_site("deadhost.example")
        assert res_site["outcome"] == "FALLBACK"
        assert calls == ["https://deadhost.example", "https://www.deadhost.example"], (
            f"do_site should skip http:// and make only 2 attempts total, got {calls}"
        )

        # 3. plain_fetch_split.do_home must also skip http://deadhost.example after https:// connect_timeout
        calls.clear()
        res_home = pfs.do_home("deadhost.example", [])
        assert res_home["outcome"] == "FALLBACK"
        assert calls == ["https://deadhost.example", "https://www.deadhost.example"], (
            f"do_home should skip http:// and make only 2 attempts total, got {calls}"
        )


def test_read_timeout_and_503_still_retry_once():
    # ReadTimeout on attempt 1 -> 200 on attempt 2
    rt_calls = []

    def flaky_read(url, **kwargs):
        rt_calls.append(url)
        if len(rt_calls) == 1:
            raise requests.exceptions.ReadTimeout("server stalled mid-response")
        return DummyResponse(url, 200, "<html><body>Recovered content</body></html>")

    with patch.object(pf, "sess") as mock_sess, patch("time.sleep", return_value=None):
        mock_sess.return_value.get.side_effect = flaky_read
        r = pf.fetch_retry("https://flaky-read.example")
        assert r["ok"] is True
        assert r["status"] == 200
        assert len(rt_calls) == 2

    # HTTP 503 on attempt 1 -> 200 on attempt 2
    s503_calls = []

    def flaky_503(url, **kwargs):
        s503_calls.append(url)
        if len(s503_calls) == 1:
            return DummyResponse(url, 503, "<html><body>Service Unavailable</body></html>")
        return DummyResponse(url, 200, "<html><body>Recovered 200</body></html>")

    with patch.object(pf, "sess") as mock_sess, patch("time.sleep", return_value=None):
        mock_sess.return_value.get.side_effect = flaky_503
        r2 = pf.fetch_retry("https://flaky-503.example")
        assert r2["ok"] is True
        assert r2["status"] == 200
        assert len(s503_calls) == 2


def test_site_budget_and_page_timeouts_tightened():
    assert pf.PAGE_TIMEOUT[0] <= 5, f"Connect timeout should be <= 5s, got {pf.PAGE_TIMEOUT}"
    assert pf.PAGE_TIMEOUT[1] <= 12, f"Read timeout should be <= 12s, got {pf.PAGE_TIMEOUT}"
    assert pf.FETCH_SECONDS <= 20, f"FETCH_SECONDS should be <= 20s, got {pf.FETCH_SECONDS}"
    assert pf.SITE_BUDGET <= 45, f"SITE_BUDGET should be <= 45s, got {pf.SITE_BUDGET}"


def test_nxdomain_dns_dead_helper_prevents_plain_fetch_split_crash():
    assert callable(getattr(pf, "dns_dead", None)), "pf.dns_dead must exist for plain_fetch_split.py NXDOMAIN path"

    def fake_nxdomain(url, **kwargs):
        raise requests.exceptions.ConnectionError("Name or service not known")

    with patch.object(pf, "sess") as mock_sess, patch.object(pf, "dns_dead", return_value=True):
        mock_sess.return_value.get.side_effect = fake_nxdomain
        res = pfs.do_home("definitely-nonexistent-domain.invalid", [])
        assert res["outcome"] == "DEAD"
        assert "no DNS record" in res["reason"]
