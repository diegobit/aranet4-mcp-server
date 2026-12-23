"""Parity tests for aranet4-read and the indexed Python queries, on small fixtures.

Every case compares three outputs on the same temporary database:
  - aranet4-read (C),
  - Aranet4Manager.get_recent_data / get_data_by_timerange (current Python code),
  - the original unfiltered SQL formatted by Aranet4Manager._format_data_as_markdown.
Run with the project's virtualenv: make test
"""
import os
import random
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parent / "src"))
import tzlocal  # noqa: E402
from aranet import Aranet4Manager  # noqa: E402

exe = here / "aranet4-read"
COLUMNS = "timestamp, temperature, humidity, pressure, CO2"
SCHEMA = """CREATE TABLE measurements(device TEXT, timestamp INTEGER, temperature REAL,
            humidity INTEGER, pressure REAL, CO2 INTEGER, PRIMARY KEY(device, timestamp))"""
checks = 0


def c_read(db, *args, env=None):
    return subprocess.run([exe, *args, str(db)], capture_output=True, text=True, env=env)


def reference(db, manager, n, oldest):
    """The original get_recent_data SQL, no device filter, same formatter."""
    order = "ASC" if oldest else "DESC"
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as con:
        rows = con.execute(
            f"SELECT {COLUMNS} FROM measurements WHERE timestamp <= ? ORDER BY timestamp {order} LIMIT ?",
            (int(time.time()), n),
        ).fetchall()
    if not rows:
        return None
    return manager._format_data_as_markdown((COLUMNS.split(", "), rows), timestamp_idx=0)


def reference_range(db, manager, start, end, limit):
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as con:
        rows = con.execute(
            f"SELECT {COLUMNS} FROM measurements WHERE timestamp >= ? AND timestamp <= ? ORDER BY timestamp",
            (int(start.timestamp()), int(end.timestamp())),
        ).fetchall()
    if not rows:
        return None
    while len(rows) > limit:
        rows = rows[::2]
    return manager._format_data_as_markdown((COLUMNS.split(", "), rows), timestamp_idx=0)


def check(db, utc=False, tz=None):
    """tz: a TZ value for both the C process and this process's tzlocal."""
    global checks
    env, saved = None, os.environ.get("TZ")
    if tz:
        env = dict(os.environ, TZ=tz)
        os.environ["TZ"] = tz
        tzlocal.reload_localzone()
    manager = Aranet4Manager("x", "x", str(db), not utc)
    try:
        _check(db, manager, utc, env)
    finally:
        if tz:
            if saved is None:
                os.environ.pop("TZ")
            else:
                os.environ["TZ"] = saved
            tzlocal.reload_localzone()


def _check(db, manager, utc, env):
    global checks
    before = db.read_bytes()
    for n in (1, 2, 3, 20, 10000):
        for oldest in (False, True):
            ref = reference(db, manager, n, oldest)
            args = ["-n", str(n)] + ["--oldest"] * oldest + ["--utc"] * utc
            got = c_read(db, *args, env=env)
            assert got.returncode == 0, got.stderr
            assert got.stdout == (ref or "No data found") + "\n", (n, oldest, got.stdout, ref)
            if not oldest:
                assert manager.get_recent_data(limit=n) == ref
            checks += 1
    now = datetime.now(timezone.utc)
    for start, end, limit in [(now - timedelta(days=4000), now + timedelta(days=4000), 100),
                              (now - timedelta(days=4000), now + timedelta(days=4000), 3),
                              (now - timedelta(days=1), now, 100)]:
        assert manager.get_data_by_timerange(start, end, limit=limit) == reference_range(db, manager, start, end, limit)
        checks += 1
    assert db.read_bytes() == before, "database changed"


def python_repr_values():
    rng = random.Random(4)
    values = [0.0, -0.0, 21.0, 21.05, 1020.9, 0.1 + 0.2, 1e15, 1e16, 123456789012345678.0,
              0.0001, 0.00001, 1.5e-5, -3.25, 5e-324, 1.7976931348623157e308, float("inf"), float("-inf")]
    values += [rng.uniform(-50, 50) for _ in range(300)]
    values += [round(rng.uniform(-40, 60), 2) for _ in range(300)]
    while len(values) < 1200:
        v = struct.unpack("d", rng.getrandbits(64).to_bytes(8, "little"))[0]
        if v == v:
            values.append(v)
    return values


with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    db = tmp / "fixture.db"
    con = sqlite3.connect(db)
    con.execute(SCHEMA)
    con.commit()

    check(db)  # empty table: "No data found"

    # One device, 5-minute readings across the Rome autumn clock change, with NULLs,
    # a fractional REAL timestamp and a reading in the future (excluded, like the MCP tool).
    t0 = int(datetime(2026, 10, 24, 23, 0, tzinfo=timezone.utc).timestamp())
    rows = [("caffè", t0 + 300 * i, 20 + i / 20, 40 + i % 7, 1000 + i / 10, 400 + i) for i in range(48)]
    rows[5] = ("caffè", rows[5][1], None, 41, None, 600)
    rows[6] = ("caffè", rows[6][1], 18.3, None, 999.0, None)
    rows.append(("caffè", t0 + 300 * 48 + 0.9999996, 21.0, 30, 980.1, 150))
    rows.append(("caffè", t0 + 300 * 49 + 0.4, 21.0, 30, 980.1, 151))
    rows.append(("caffè", int(time.time()) + 86400 * 365, 25.0, 50, 1000.0, 500))
    con.executemany("INSERT INTO measurements VALUES(?,?,?,?,?,?)", rows)
    con.commit()
    check(db)
    check(db, utc=True)
    check(db, tz="America/New_York")

    # Float formatting must match Python's str(float) for any stored REAL.
    floats = tmp / "floats.db"
    fcon = sqlite3.connect(floats)
    fcon.execute(SCHEMA)
    fcon.executemany("INSERT INTO measurements VALUES(?,?,?,?,?,?)",
                     [("caffè", t0 + i, v, i, -v, i) for i, v in enumerate(python_repr_values())])
    fcon.commit()
    stored = fcon.execute("SELECT temperature, humidity, pressure FROM measurements ORDER BY timestamp").fetchall()
    fcon.close()
    got = c_read(floats, "-n", "10000", "--oldest")
    assert got.returncode == 0, got.stderr
    assert [" | ".join(line.split(" | ")[1:4]) for line in got.stdout.splitlines()[2:]] == \
        [" | ".join(map(str, r)) for r in stored]
    checks += 1
    check(floats)

    # A text value in a numeric column prints as text, like str() in Python.
    t1 = t0 + 86400
    con.execute("INSERT INTO measurements VALUES('caffè', ?, 'n/a', 1, 2.5, 3)", (t1 + 5000,))
    con.commit()
    check(db)

    # A second device with tied timestamps: the probe falls back to the unfiltered query.
    con.executemany("INSERT INTO measurements VALUES(?,?,?,?,?,?)",
                    [("studio", r[1], 19.5, 33, 990.0, 700) for r in rows[:10]] + [("studio", t1 + 9000, 19.0, 30, 990.5, 650)])
    con.commit()
    check(db)

    # A NULL device alone, then next to a named one: both fall back too.
    con.execute("DELETE FROM measurements WHERE device = 'studio'")
    con.execute("INSERT INTO measurements VALUES(NULL, ?, 22.0, 35, 1001.0, 800)", (t1 + 9500,))
    con.commit()
    check(db)
    con.execute("DELETE FROM measurements WHERE device IS NOT NULL")
    con.commit()
    check(db)
    con.close()

    # Invalid arguments exit 2; nothing is created for a missing path or table.
    for bad in (["-n", "0"], ["-n", "10000001"], ["-n", "-1"], ["-n", "1;DELETE FROM measurements"],
                ["-n", ""], ["--bogus"], ["-n"]):
        assert c_read(db, *bad).returncode == 2, bad
    assert subprocess.run([exe], capture_output=True, env={"PATH": os.environ["PATH"]}).returncode == 2
    missing = tmp / "missing.db"
    assert c_read(missing).returncode == 1 and not missing.exists()
    notable = tmp / "notable.db"
    sqlite3.connect(notable).close()
    assert c_read(notable).returncode == 1 and notable.stat().st_size == 0
    env_db = subprocess.run([exe, "-n", "1"], capture_output=True, text=True, env=dict(os.environ, DB_PATH=str(db)))
    assert env_db.returncode == 0 and env_db.stdout == c_read(db, "-n", "1").stdout
    assert sorted(p.name for p in tmp.iterdir()) == ["fixture.db", "floats.db", "notable.db"], list(tmp.iterdir())
    checks += 1

print(f"ok: {checks} parity checks")
