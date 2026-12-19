"""Proxy/CA settings from the environment, resolved without httpx's ``trust_env``.

httpx's NO_PROXY parser crashes (``InvalidURL: Invalid port``) on bare IPv6 entries such as
``::1``, which this environment sets. We therefore resolve the proxy ourselves and hand httpx an
explicit transport: when a transport is given, httpx never parses the proxy env variables.
"""

from __future__ import annotations

import os
import ssl
from pathlib import Path
from typing import Any

import httpx


def _env(*names: str) -> str | None:
    for n in names:
        if os.environ.get(n):
            return os.environ[n]
    return None


def http_env_kwargs(base_url: str) -> dict[str, Any]:
    """``httpx.Client`` kwargs: ``trust_env=False`` plus proxy/verify taken from the env.

    Proxy is HTTPS_PROXY/ALL_PROXY, skipped when the host is listed in NO_PROXY.
    """
    host = httpx.URL(base_url).host
    no_proxy = [h.strip().lstrip(".") for h in (_env("NO_PROXY", "no_proxy") or "").split(",")]
    bypass = "*" in no_proxy or any(h and (host == h or host.endswith("." + h)) for h in no_proxy)
    kwargs: dict[str, Any] = {"trust_env": False}
    proxy = None if bypass else _env("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
    if proxy:
        kwargs["proxy"] = proxy
    ca = _env("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")
    if ca and Path(ca).is_file():
        kwargs["verify"] = ssl.create_default_context(cafile=ca)
    return kwargs


def env_transport(base_url: str) -> httpx.HTTPTransport:
    """An ``httpx.HTTPTransport`` carrying the env's proxy/CA settings (see module docstring)."""
    kwargs = http_env_kwargs(base_url)
    kwargs.pop("trust_env")
    return httpx.HTTPTransport(**kwargs)
