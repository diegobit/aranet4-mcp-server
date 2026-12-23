"""Benchmark the indexed reads on a temporary snapshot of the real archive.

The archive is opened read-only and copied with SQLite's backup API into a private
temporary directory, which is removed at the end. Every timed output is compared
with the original unfiltered query; only timings and row counts are printed.

usage: ../.venv/bin/python bench.py [ARCHIVE]   (default: $DB_PATH or ~/aranet4.db)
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
from itertools import permutations
from pathlib import Path

here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parent / "src"))
from aranet import Aranet4Manager  # noqa: E402

source = Path(sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser(os.getenv("DB_PATH", "~/aranet4.db")))
PY_RUNS, CLI_ROUNDS = 50, 4  # CLI: every ordering of the programs, 4 times, plus a warm-up round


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
    current = ("import sys; sys.path.insert(0, sys.argv[1]); from aranet import Aranet4Manager; "
               "print(Aranet4Manager('x', 'x', sys.argv[2], True).get_recent_data(limit=int(sys.argv[3])))")
    cli = {}
    for n, oldest in ((20, False), (20, True), (1000, False)):
        flags = ["-n", str(n)] + ["--oldest"] * oldest
        programs = {
            "aranet4-read": [here / "aranet4-read", *flags, db],
            "aranet4-read-noprobe": [here / "aranet4-read-noprobe", *flags, db],
        }
        if not oldest:  # the server has no "oldest" query
            programs["python get_recent_data"] = [sys.executable, "-c", current, here.parent / "src", db, str(n)]
        order = "ASC" if oldest else "DESC"
        ref = original._format_data_as_markdown(
            (["timestamp", "temperature", "humidity", "pressure", "CO2"],
             sqlite3.connect(db).execute(
                 f"SELECT timestamp, temperature, humidity, pressure, CO2 FROM measurements "
                 f"WHERE timestamp <= ? ORDER BY timestamp {order} LIMIT ?", (int(time.time()), n)).fetchall()),
            timestamp_idx=0) + "\n"
        samples = {k: [] for k in programs}
        for seq in [tuple(programs)] + list(permutations(programs)) * CLI_ROUNDS:
            for name in seq:
                start = time.perf_counter()
                out = subprocess.run(programs[name], capture_output=True, text=True, check=True).stdout
                samples[name].append(time.perf_counter() - start)
                assert out == ref, name
        cli[f"{'oldest' if oldest else 'latest'} {n}"] = {k: median_ms(v[1:]) for k, v in samples.items()}

    assert db.read_bytes() == before, "snapshot changed"

print(json.dumps({"rows": rows, "devices": devices, "sqlite": sqlite3.sqlite_version,
                  "python_in_process_median_ms": python, "cli_process_median_ms": cli}, indent=2))
