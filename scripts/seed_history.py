"""Load 10M synthetic historical request logs into ClickHouse.

    python scripts/seed_history.py            # adds 10,000,000 rows
    python scripts/seed_history.py --reset    # truncates first
"""

import argparse
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from ch import query  # noqa: E402

SQL = pathlib.Path(__file__).parent.parent / "sql" / "clickhouse" / "seed_history.sql"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true")
    args = ap.parse_args()

    if args.reset:
        query("TRUNCATE TABLE gateway.request_logs")
        query("TRUNCATE TABLE gateway.request_stats_hourly")
    t = time.perf_counter()
    query(SQL.read_text())
    dt = time.perf_counter() - t
    print(f"inserted 10,000,000 rows in {dt:.1f}s")
    print(query("SELECT sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS on_disk "
                "FROM system.parts WHERE database='gateway' AND table='request_logs' AND active"))


if __name__ == "__main__":
    main()
