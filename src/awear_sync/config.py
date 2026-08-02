"""Runtime configuration from environment."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = ""
    awear_api_key: str = ""
    awear_base_url: str = "https://researchawear.com/api/v1"

    # Loop
    sync_interval_seconds: float = 300.0  # sleep between full cycles
    once: bool = False  # if true, one cycle then exit (useful for debugging)

    # Fetch pacing (raw_data bucket is 60/min; stay under it)
    raw_data_rpm: float = 50.0
    general_rpm: float = 200.0
    page_limit: int = 5000  # API max 50000; 5k is a safe default
    chunk_hours: float = 1.0  # max wall time per /data query window
    request_timeout_seconds: float = 60.0
    max_retries: int = 8  # per request, across 429/5xx/transport errors

    # Upload lag. The wearable uploads in batches, so recent wall-clock time has
    # no data server-side yet. Coverage is never finalized inside this trailing
    # window; it is re-planned every cycle until it settles.
    settle_seconds: float = 21600.0  # 6h

    # Inside the unsettled tail we only re-fetch where the cached session
    # sampleCount exceeds the rows we hold (re-scanning is metered in GB). This
    # is the slice we always re-scan anyway, since the freshest data may not
    # have a session row yet.
    min_tail_scan_seconds: float = 900.0  # 15m

    # Backstop against a /data pagination loop that never terminates.
    max_pages_per_window: int = 500
    insert_batch_size: int = 500  # readings per INSERT round trip

    # If true, fail the page when sample_count != 256; else log and store
    strict_waveform_len: bool = False


@lru_cache
def get_settings() -> Settings:
    return Settings()
