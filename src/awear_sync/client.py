"""Thin AWEAR research API client with rate limiting."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from typing import Any
from urllib.parse import urljoin

import httpx

from awear_sync.config import Settings

logger = logging.getLogger("awear_sync.client")

# Transient server-side failures. Anything else is a real answer.
RETRY_STATUSES = frozenset({500, 502, 503, 504})


def _error_code(body: str) -> str | None:
    """Pull `error.code` out of an API error body, if it is JSON."""
    try:
        payload = json.loads(body)
    except (ValueError, TypeError):
        return None
    if isinstance(payload, dict):
        err = payload.get("error")
        if isinstance(err, dict):
            code = err.get("code")
            if isinstance(code, str):
                return code
    return None


def _backoff(attempt: int) -> float:
    """Exponential backoff with jitter, capped at 60s."""
    base = min(2**attempt, 60)
    return base + random.uniform(0, min(base * 0.3, 5.0))


class RateLimiter:
    """Simple token-bucket style spacing between requests."""

    def __init__(self, rpm: float) -> None:
        self._min_interval = 60.0 / rpm if rpm > 0 else 0.0
        self._lock = asyncio.Lock()
        self._next_ok = 0.0

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            wait = self._next_ok - now
            if wait > 0:
                await asyncio.sleep(wait)
                now = time.monotonic()
            self._next_ok = now + self._min_interval


class AwearClient:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._base = settings.awear_base_url.rstrip("/") + "/"
        self._general = RateLimiter(settings.general_rpm)
        self._raw = RateLimiter(settings.raw_data_rpm)
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(settings.request_timeout_seconds),
            headers={
                "Authorization": f"Bearer {settings.awear_api_key}",
                "Accept": "application/json",
                "User-Agent": "awear-data-sync/0.1",
            },
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        bucket: str,
        params: dict[str, Any] | None = None,
    ) -> Any:
        limiter = self._raw if bucket == "raw_data" else self._general
        url = urljoin(self._base, path.lstrip("/"))
        attempts = max(1, self._settings.max_retries)
        last_status = 0
        last_body = ""
        for attempt in range(attempts):
            await limiter.acquire()
            try:
                resp = await self._http.request(method, url, params=params)
            except httpx.TransportError as exc:
                # Connect resets, read timeouts, DNS blips — retrying these is
                # the difference between losing a chunk and losing a second.
                last_status, last_body = 0, repr(exc)
                delay = _backoff(attempt)
                logger.warning(
                    "transport error path=%s attempt=%s/%s sleep=%.1fs err=%r",
                    path,
                    attempt + 1,
                    attempts,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)
                continue

            if resp.status_code == 429:
                body = resp.text[:300]
                # QUOTA_EXCEEDED is the monthly GB quota, not request pacing.
                # Backing off eight times just stalls the cycle for minutes.
                if _error_code(resp.text) == "QUOTA_EXCEEDED":
                    raise AwearAPIError(resp.status_code, resp.text)
                retry_after = resp.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else _backoff(attempt)
                except ValueError:
                    delay = _backoff(attempt)
                logger.warning(
                    "rate limited path=%s attempt=%s/%s sleep=%.1fs body=%s",
                    path,
                    attempt + 1,
                    attempts,
                    delay,
                    body,
                )
                last_status, last_body = resp.status_code, body
                await asyncio.sleep(delay)
                continue
            if resp.status_code in RETRY_STATUSES:
                body = resp.text[:300]
                delay = _backoff(attempt)
                logger.warning(
                    "server error path=%s status=%s attempt=%s/%s sleep=%.1fs body=%s",
                    path,
                    resp.status_code,
                    attempt + 1,
                    attempts,
                    delay,
                    body,
                )
                last_status, last_body = resp.status_code, body
                await asyncio.sleep(delay)
                continue
            if resp.status_code == 402:
                # NO_PLAN or billing — surface clearly
                raise AwearAPIError(resp.status_code, resp.text)
            if resp.status_code >= 400:
                raise AwearAPIError(resp.status_code, resp.text)
            if resp.status_code == 204 or not resp.content:
                return None
            return resp.json()
        raise AwearAPIError(
            last_status or 429,
            f"exhausted {attempts} retries for {path}: {last_body}",
        )

    async def list_members(self) -> dict[str, Any]:
        return await self._request("GET", "members", bucket="general")

    async def get_stats(
        self,
        participant_id: str,
        *,
        start: str | None = None,
        end: str | None = None,
        tz: str = "UTC",
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"tz": tz}
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        return await self._request(
            "GET",
            f"members/{participant_id}/stats",
            bucket="general",
            params=params,
        )

    async def list_sessions(
        self,
        participant_id: str,
        *,
        start: str | None = None,
        end: str | None = None,
        tz: str = "UTC",
        limit: int = 500,
        offset: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "tz": tz,
            "limit": limit,
            "offset": offset,
        }
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        return await self._request(
            "GET",
            f"members/{participant_id}/sessions",
            bucket="general",
            params=params,
        )

    async def get_data(
        self,
        participant_id: str,
        *,
        start: str,
        end: str,
        tz: str = "UTC",
        limit: int = 5000,
        offset: int = 0,
        sort: str = "asc",
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "start": start,
            "end": end,
            "tz": tz,
            "limit": limit,
            "offset": offset,
            "sort": sort,
            "format": "json",
        }
        return await self._request(
            "GET",
            f"members/{participant_id}/data",
            bucket="raw_data",
            params=params,
        )

    async def get_usage(self) -> dict[str, Any]:
        return await self._request("GET", "usage", bucket="general")


class AwearAPIError(RuntimeError):
    def __init__(self, status_code: int, body: str) -> None:
        self.status_code = status_code
        self.body = body
        super().__init__(f"AWEAR API {status_code}: {body[:500]}")
