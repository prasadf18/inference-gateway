"""Tiny ClickHouse HTTP helper shared by the scripts (no extra dependencies)."""

import os

import httpx

CH_URL = os.environ.get("CLICKHOUSE_URL", "http://localhost:8124")
CH_USER = os.environ.get("CLICKHOUSE_USER", "gateway")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "gateway")


def query(sql: str, fmt: str = "TSVWithNames", timeout: float = 600) -> str:
    resp = httpx.post(
        CH_URL,
        params={"default_format": fmt},
        content=sql.encode(),
        auth=(CH_USER, CH_PASSWORD),
        timeout=timeout,
    )
    if resp.status_code != 200:
        raise RuntimeError(resp.text)
    return resp.text
