from __future__ import annotations

import json
import os
import re
import time
from typing import Callable

import requests

ELO_OFFSET = 1300
TRANSIENT_HTTP_CODES = {429, 502, 503, 504}


def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except Exception:
        return default


class EloMaxApiError(RuntimeError):
    pass


class EloMaxApiClient:
    """Client for the `/get-elo-max` endpoint used by getMaxElo.gs."""

    def __init__(
        self,
        *,
        base_url: str,
        token: str,
        timeout_seconds: int = 180,
        min_interval_ms: int = 1000,
        max_attempts: int = 3,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.url = f"{str(base_url).rstrip('/')}/get-elo-max"
        self.token = str(token)
        self.timeout_seconds = max(1, int(timeout_seconds))
        self.min_interval_seconds = max(0, int(min_interval_ms)) / 1000
        self.max_attempts = max(1, int(max_attempts))
        self._session = session or requests.Session()
        self._sleep = sleep
        self._last_request_ts = 0.0

    @classmethod
    def from_env(cls) -> "EloMaxApiClient":
        base_url = str(os.getenv("BGA_STATS_API_BASE_URL") or "").strip()
        token = str(os.getenv("BGA_STATS_API_TOKEN") or "").strip()
        if not base_url:
            raise EloMaxApiError("BGA_STATS_API_BASE_URL is not configured in auth-server .env")
        if not token:
            raise EloMaxApiError("BGA_STATS_API_TOKEN is not configured in auth-server .env")
        return cls(
            base_url=base_url,
            token=token,
            timeout_seconds=env_int("BGA_PEAK_ELO_HTTP_TIMEOUT_SECONDS", 180),
            min_interval_ms=env_int("BGA_PEAK_ELO_MIN_INTERVAL_MS", 1000),
            max_attempts=env_int("BGA_PEAK_ELO_FETCH_ATTEMPTS", 3),
        )

    def fetch_max_elo(self, bga_player_id: int, start_date: int, end_date: int) -> float | None:
        """Returns the best `elo_after - 1300` in the period, or None if there were no games."""
        payload = {"id": int(bga_player_id), "start_date": int(start_date), "end_date": int(end_date)}
        last_error = "no attempts made"

        for attempt in range(1, self.max_attempts + 1):
            self._throttle()
            try:
                response = self._session.post(
                    self.url,
                    json=payload,
                    headers={"Authorization": f"Bearer {self.token}"},
                    timeout=self.timeout_seconds,
                )
            except requests.RequestException as exc:
                last_error = f"HTTP request failed: {exc}"
                if attempt < self.max_attempts:
                    self._sleep(2 * attempt)
                    continue
                raise EloMaxApiError(last_error) from exc

            code = int(response.status_code)
            body = response.text or ""
            if code == 200:
                return parse_elo_max_response(body)

            last_error = f"API HTTP {code}: {body[:300]}"
            if code in TRANSIENT_HTTP_CODES and attempt < self.max_attempts:
                self._sleep(retry_delay_seconds(body, attempt))
                continue
            raise EloMaxApiError(last_error)

        raise EloMaxApiError(last_error)

    def _throttle(self) -> None:
        if self.min_interval_seconds <= 0:
            self._last_request_ts = time.monotonic()
            return
        elapsed = time.monotonic() - self._last_request_ts
        if self._last_request_ts and elapsed < self.min_interval_seconds:
            self._sleep(self.min_interval_seconds - elapsed)
        self._last_request_ts = time.monotonic()


def parse_elo_max_response(body: str) -> float | None:
    try:
        data = json.loads(body)
    except ValueError as exc:
        raise EloMaxApiError(f"API returned invalid JSON: {body[:300]}") from exc
    if not isinstance(data, dict):
        raise EloMaxApiError(f"API returned unexpected payload: {body[:300]}")
    if str(data.get("status") or "").lower() == "error":
        raise EloMaxApiError(f"API error: {data.get('message') or body[:300]}")

    best = data.get("best_table")
    if not isinstance(best, dict) or best.get("elo_after") is None:
        return None
    try:
        return float(best["elo_after"]) - ELO_OFFSET
    except (TypeError, ValueError) as exc:
        raise EloMaxApiError(f"Invalid elo_after value: {best.get('elo_after')!r}") from exc


def retry_delay_seconds(body: str, attempt: int) -> float:
    match = re.search(r'"retry_after"\s*:\s*(\d+)', body or "")
    seconds = int(match.group(1)) if match else 5 * attempt
    return float(max(5, min(seconds, 60)))
