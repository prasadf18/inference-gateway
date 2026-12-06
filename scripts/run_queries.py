"""Run the analytics queries in sql/queries.sql and time each one."""

import pathlib
import re
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from ch import query  # noqa: E402

SQL = pathlib.Path(__file__).parent.parent / "sql" / "queries.sql"


def main() -> None:
    total = query("SELECT count() FROM gateway.request_logs", "TSV").strip()
    print(f"request_logs rows: {total}\n")
    blocks = re.split(r"^-- name: ", SQL.read_text(), flags=re.M)[1:]
    for block in blocks:
        title, _, sql = block.partition("\n")
        query(sql)  # warm up the OS cache so timings are steady-state
        best = float("inf")
        for _ in range(3):
            t = time.perf_counter()
            out = query(sql)
            best = min(best, time.perf_counter() - t)
        print(f"### {title}   [{best * 1000:.0f} ms, best of 3]")
        print(out)


if __name__ == "__main__":
    main()
