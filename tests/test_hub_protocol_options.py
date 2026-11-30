# SPDX-License-Identifier: BSD-3-Clause
"""The selected hub transport applies to its own origin and server mode only."""

import pytest
from requests.adapters import HTTPAdapter
from requests.exceptions import InvalidURL
from typer.testing import CliRunner

from hsync_client.cli import app
from hsync_client.config import CONFIG
from hsync_client.hub_http2 import HubAdapter
from hsync_client.hub_http3 import HubHttp3Adapter
from hsync_client.utils.http import get_http_session


def test_cli_rejects_both_transports():
    result = CliRunner().invoke(app, ["server", "-b", "photos", "--http2", "--http3"])
    assert result.exit_code == 2
    assert "mutually exclusive" in result.output


def test_http3_requires_https(monkeypatch):
    monkeypatch.setitem(CONFIG, "HTTP3_HUB", "http://example.test:9753")
    with pytest.raises(InvalidURL, match="HTTPS"):
        get_http_session(None)


def test_switching_transports_keeps_each_adapter_on_the_hub_origin(monkeypatch):
    address = "https://example.test:9753"
    url = address + "/api/v1/health"
    unrelated = "https://elsewhere.test/api/v1/health"
    monkeypatch.setitem(CONFIG, "HTTP2_HUB", None)
    monkeypatch.setitem(CONFIG, "HTTP3_HUB", None)
    h1 = get_http_session(None)
    assert type(h1.get_adapter(url)) is HTTPAdapter
    monkeypatch.setitem(CONFIG, "HTTP2_HUB", address)
    h2 = get_http_session(None)
    assert isinstance(h2.get_adapter(url), HubAdapter)
    monkeypatch.setitem(CONFIG, "HTTP2_HUB", None)
    monkeypatch.setitem(CONFIG, "HTTP3_HUB", address)
    h3 = get_http_session(None)
    assert isinstance(h3.get_adapter(url), HubHttp3Adapter)
    assert h3 is get_http_session(None)
    assert h3 is not h2 and h3 is not h1
    assert type(h3.get_adapter(unrelated)) is HTTPAdapter
    assert type(h3.get_adapter("https://example.test:9754/")) is HTTPAdapter
