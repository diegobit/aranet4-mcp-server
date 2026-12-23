"""Benchmark the indexed reads on a temporary snapshot of the real archive.

The archive is opened read-only and copied with SQLite's backup API into a private
temporary directory, which is removed at the end. The server queries are compared with
the original unfiltered query; only timings and row counts are printed.

usage: uv run cli/bench.py [ARCHIVE]   (default: $DB_PATH or ~/aranet4.db)
"""
import json
import os
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parent / "src"))
from aranet import Aranet4Manager  # noqa: E402

source = Path(sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser(os.getenv("DB_PATH", "~/aranet4.db")))
PY_RUNS, CLI_RUNS = 50, 15


def median_ms(samples):
    return round(statistics.median(samples) * 1000, 3)


def timed(fn, runs):
    out, samples = None, []
    for _ in range(runs + 1):  # first call is a warm-up
        start = time.perf_counter()
        out = fn()
        samples.append(time.perf_counter() - start)
    return out, samples[1:]


with tempfile.TemporaryDirectory() as tmp:
    db = Path(tmp) / "snapshot.db"
    src = sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)
    dst = sqlite3.connect(db)
    src.backup(dst)
    src.close()
    rows, devices = dst.execute("SELECT count(*), count(DISTINCT device) FROM measurements").fetchone()
    last = dst.execute("SELECT max(timestamp) FROM measurements").fetchone()[0]
    dst.close()
    before = db.read_bytes()

    indexed = Aranet4Manager("x", "x", str(db), True)
    original = Aranet4Manager("x", "x", str(db), True)
    original._single_device = lambda cur: None  # the unfiltered SQL the server ran before

    end = datetime.fromtimestamp(last, timezone.utc)
    python_cases = {
        "get_recent_data(limit=20)": lambda m: m.get_recent_data(limit=20),
        "get_recent_data(limit=1000)": lambda m: m.get_recent_data(limit=1000),
        "get_data_by_timerange(1 day)": lambda m: m.get_data_by_timerange(end - timedelta(days=1), end),
        "get_data_by_timerange(30 days)": lambda m: m.get_data_by_timerange(end - timedelta(days=30), end),
    }
    python = {}
    for name, call in python_cases.items():
        new_out, new_t = timed(lambda: call(indexed), PY_RUNS)
        old_out, old_t = timed(lambda: call(original), PY_RUNS)
        assert new_out == old_out and new_out, name
        python[name] = {"original_ms": median_ms(old_t), "indexed_ms": median_ms(new_t)}

    # Whole processes: start, query, format, print to a pipe.
    through_server_code = ("import sys; sys.path.insert(0, sys.argv[1]); from aranet import Aranet4Manager; "
                           "print(Aranet4Manager('x', 'x', sys.argv[2], True).get_recent_data(limit=20))")
    programs = {
        "aranet4 latest": [here / "aranet4", "latest", "--db", db],
        "aranet4 latest -n 1000": [here / "aranet4", "latest", "-n", "1000", "--db", db],
        "aranet4 range, 1 day": [here / "aranet4", "range", "--from", (end - timedelta(days=1)).isoformat(), "--db", db],
        "aranet4 range --summary, 30 days": [here / "aranet4", "range", "--from", (end - timedelta(days=30)).isoformat(), "--summary", "--db", db],
        "aranet4 stats": [here / "aranet4", "stats", "--db", db],
        "python process, get_recent_data(limit=20)": [sys.executable, "-c", through_server_code, here.parent / "src", db],
    }
    cli = {}
    for name, command in programs.items():
        cli[name] = median_ms(timed(lambda: subprocess.run(command, stdout=subprocess.PIPE, check=True), CLI_RUNS)[1])

    assert db.read_bytes() == before, "snapshot changed"

print(json.dumps({"rows": rows, "devices": devices, "sqlite": sqlite3.sqlite_version,
                  "python_in_process_median_ms": python, "cli_process_median_ms": cli}, indent=2))
