"""Resilient HTTP client for public exchange REST APIs and archive downloads.

Uses ``httpx.Client`` when installed and falls back transparently to Python's
standard-library ``urllib.request`` so the module stays runnable in minimal
Python 3.11 environments.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional

try:
    import httpx  # type: ignore
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore

USER_AGENT = "crypto-perp-quant/2.0 (quantitative-research)"


class HttpNotFoundError(FileNotFoundError):
    """Raised when a remote resource returns HTTP 404."""


class HttpRequestError(RuntimeError):
    """Raised when an HTTP request fails after exhausting retries."""


class PublicHttpClient:
    """Synchronous HTTP client with retry/backoff for 429 and 5xx responses."""

    def __init__(self, timeout_s: float = 30.0, max_retries: int = 5) -> None:
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self._client = (
            httpx.Client(
                timeout=timeout_s,
                headers={"User-Agent": USER_AGENT},
                follow_redirects=True,
            )
            if httpx is not None
            else None
        )

    def close(self) -> None:
        if self._client is not None:
            self._client.close()

    def __enter__(self) -> "PublicHttpClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def get_bytes(self, url: str, params: Optional[Dict[str, Any]] = None) -> bytes:
        full_url = _encode_url(url, params)
        last_err: Optional[Exception] = None

        for attempt in range(1, self.max_retries + 1):
            try:
                status, body = self._request_once(full_url)
                if status == 200:
                    return body
                if status == 404:
                    raise HttpNotFoundError(f"HTTP 404: {full_url}")
                if status in (429, 500, 502, 503, 504):
                    delay = min(15.0, 0.75 * (2 ** (attempt - 1)))
                    time.sleep(delay)
                    last_err = HttpRequestError(f"HTTP {status} for {full_url}")
                    continue
                raise HttpRequestError(
                    f"HTTP {status} for {full_url}: {body[:200]!r}"
                )
            except HttpNotFoundError:
                raise
            except Exception as exc:
                last_err = exc
                if attempt == self.max_retries:
                    break
                time.sleep(min(15.0, 0.75 * (2 ** (attempt - 1))))

        raise HttpRequestError(
            f"Failed after {self.max_retries} attempts for {full_url}: {last_err}"
        )

    def get_json(self, url: str, params: Optional[Dict[str, Any]] = None) -> Any:
        raw = self.get_bytes(url, params=params)
        return json.loads(raw.decode("utf-8"))

    def _request_once(self, full_url: str) -> tuple[int, bytes]:
        if self._client is not None:
            resp = self._client.get(full_url)
            return resp.status_code, resp.content

        req = urllib.request.Request(full_url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                return int(resp.status), resp.read()
        except urllib.error.HTTPError as err:
            body = err.read() if err.fp is not None else b""
            return int(err.code), body


def _encode_url(url: str, params: Optional[Dict[str, Any]]) -> str:
    if not params:
        return url
    filtered = {k: v for k, v in params.items() if v is not None}
    if not filtered:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}{urllib.parse.urlencode(filtered)}"
