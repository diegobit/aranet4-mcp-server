"""Tests for the aranet4 command, on temporary fixtures. No Bluetooth and no real database.

Run with the project's virtualenv, which provides matplotlib and bleak:

    uv run cli/test_aranet4.py

ARANET4_TEST_PYTHON selects the interpreter that runs the command itself, for example
/usr/bin/python3 on macOS (3.9), while the parity checks keep using the virtualenv.
"""
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import unittest.mock
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
from aranet import GAP_LOOKBACK, Aranet4Manager  # noqa: E402

PYTHON = os.environ.get("ARANET4_TEST_PYTHON", sys.executable)
SCHEMA = """CREATE TABLE measurements(device TEXT, timestamp INTEGER, temperature REAL,
            humidity INTEGER, pressure REAL, CO2 INTEGER, PRIMARY KEY(device, timestamp))"""
ROME = {"TZ": "Europe/Rome"}
# Loaded at startup by the virtualenv's interpreter: replaces the Bluetooth calls with canned answers.
FAKE_BLUETOOTH = '''
import importlib.util, os
if os.environ.get("FAKE_BLE") and importlib.util.find_spec("aranet4"):
    import datetime, types
    import aranet4, bleak
    mode = os.environ["FAKE_BLE"]
    calls = []

    async def records(address, entry_filter, remove_empty):
        print("library noise on stdout")
        calls.append(address)
        if mode == "fail" or (mode == "flaky" and len(calls) < 3):
            raise OSError("device not found")
        at = datetime.datetime(2026, 12, 1, 10, tzinfo=datetime.timezone.utc)
        rows = [types.SimpleNamespace(date=at + datetime.timedelta(minutes=5 * i), temperature=20.5,
                                      humidity=50, pressure=1000.5, co2=co2) for i, co2 in enumerate((600, -1, 610))]
        return types.SimpleNamespace(value=rows)
    aranet4.client._all_records = records

    class Scanner:
        def __init__(self, detection_callback):
            self.found = detection_callback
        async def start(self):
            calls.append("scan")
            if mode == "fail":
                raise OSError("Bluetooth is off")
            if mode == "none" or (mode == "flaky" and len(calls) < 3):
                return
            device = types.SimpleNamespace(name="Aranet4 TEST", address="AA:BB")
            # flags 0x20: Smart Home integration on; then CO2, temperature, pressure, humidity...
            import struct
            raw = bytes([0x21, 19, 4, 1, 0, 0, 0, 0]) + struct.pack("<HHHBBBHH", 777, 410, 10105, 48, 90, 1, 300, 12) + bytes(1)
            self.found(device, types.SimpleNamespace(rssi=-50, manufacturer_data={aranet4.Aranet4.MANUFACTURER_ID: raw}))
        async def stop(self):
            pass
    bleak.BleakScanner = Scanner

    # Modes that start with "live": a sensor that measures every 4 seconds and broadcasts 10 times a second.
    if mode.startswith("live"):
        import asyncio, struct, time
        STEP = 4

        async def records(address, entry_filter, remove_empty):
            with open(os.environ["FAKE_LOG"], "a") as log:
                log.write("connected\\n")
            if mode == "live-refuse":
                raise OSError("device not found")
            newest = int(time.time()) // STEP * STEP
            first = 40 if mode == "live" else 0  # how many past measurements are in its memory
            start = entry_filter["start"].timestamp()
            return types.SimpleNamespace(value=[types.SimpleNamespace(
                date=datetime.datetime.fromtimestamp(newest - STEP * i, datetime.timezone.utc),
                temperature=20.5, humidity=48, pressure=1010.5,
                co2=700 if newest - STEP * i >= start else -1) for i in range(first, -1, -1)])
        aranet4.client._all_records = records

        class Live(Scanner):
            async def start(self):
                self.task = asyncio.create_task(self.broadcast())
            async def stop(self):
                self.task.cancel()
            async def broadcast(self):
                started = time.time()
                while True:
                    now = time.time()
                    age = int(now) % STEP
                    if mode == "live-stale" and now - started < 1.5:
                        age = 1  # a remembered broadcast, repeated: its age stays the same
                    flags = 0x01 if mode == "live-mute" else 0x21
                    co2 = 9999 if mode == "live-stale" and now - started < 1.5 else 800
                    raw = bytes([flags, 19, 4, 1, 0, 0, 0, 0]) + struct.pack("<HHHBBBHH", co2, 410, 10105, 48, 90, 1, STEP, age) + bytes(1)
                    for address in ("CC:DD", "aa:bb"):
                        if address == "CC:DD":
                            other = raw.replace(struct.pack("<H", co2), struct.pack("<H", 5555), 1)
                        self.found(types.SimpleNamespace(name="Aranet4 TEST", address=address), types.SimpleNamespace(
                            rssi=-50, manufacturer_data={aranet4.Aranet4.MANUFACTURER_ID: other if address == "CC:DD" else raw}))
                    await asyncio.sleep(0.1)
        bleak.BleakScanner = Live
'''


# A matplotlib backend that records the call instead of opening a window.
FAKE_WINDOW = '''
import os
from matplotlib.backends.backend_agg import FigureCanvasAgg as FigureCanvas, FigureManagerBase as FigureManager
from matplotlib import pyplot

def show(*args, **kwargs):
    points = [len(line.get_xdata()) for ax in pyplot.gcf().axes for line in ax.lines]
    with open(os.environ["SHOWN"], "a") as f:
        f.write(f"{points}\\n")
'''


def at(*parts):
    return int(datetime(*parts, tzinfo=timezone.utc).timestamp())


class Case(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.db = self.tmp / "fixture.db"

    def make(self, rows, path=None):
        with sqlite3.connect(path or self.db) as con:
            con.execute(SCHEMA)
            con.executemany("INSERT INTO measurements VALUES(?,?,?,?,?,?)", rows)
        con.close()

    def run_cli(self, *args, env=None, cwd=None, exe=HERE / "aranet4", db=True):
        clean = {k: v for k, v in os.environ.items()
                 if k not in ("DB_PATH", "DEVICE_NAME", "DEVICE_MAC", "USE_LOCAL_TZ", "ARANET4_CONFIG")}
        clean.update({**ROME, "PYTHONDONTWRITEBYTECODE": "1", **({"DB_PATH": str(self.db)} if db else {}), **(env or {})})
        return subprocess.run([PYTHON, str(exe), *map(str, args)], capture_output=True, encoding="utf-8",
                              env=clean, cwd=cwd or self.tmp)

    def window(self):
        """Environment that replaces the plot window; its calls end in the file `shown`."""
        (self.tmp / "window").mkdir()
        (self.tmp / "window" / "fake_window.py").write_text(FAKE_WINDOW)
        return {"PYTHONPATH": str(self.tmp / "window"), "MPLBACKEND": "module://fake_window", "SHOWN": str(self.tmp / "shown")}

    def ok(self, *args, **kwargs):
        done = self.run_cli(*args, "--json", **kwargs)
        self.assertEqual((done.returncode, done.stderr), (0, ""), args)
        return json.loads(done.stdout)

    def fails(self, code, kind, *args, **kwargs):
        done = self.run_cli(*args, "--json", **kwargs)
        self.assertEqual((done.returncode, done.stdout), (code, ""), (args, done.stderr))
        error = json.loads(done.stderr)
        self.assertEqual(error["error"], kind)
        plain = self.run_cli(*args, **kwargs)
        self.assertEqual((plain.returncode, plain.stdout), (code, ""))
        self.assertIn("aranet4: ", plain.stderr)
        self.assertNotIn("Traceback", plain.stderr)
        return error["message"]


class Reads(Case):
    def setUp(self):
        super().setUp()
        self.t0 = at(2026, 10, 24, 22, 0)  # 00:00 in Rome, on the day the clocks go back
        self.rows = [("caffè", self.t0 + 300 * i, 20 + i / 20, 40 + i % 7, 1000 + i / 10, 400 + i) for i in range(400)]
        self.rows[5] = ("caffè", self.rows[5][1], None, 41, None, None)
        self.future = ("caffè", int(time.time()) + 86400 * 365, 25.0, 50, 1000.0, 5000)

    def test_http_latest(self):
        import _listen
        from urllib.error import HTTPError
        from urllib.request import urlopen

        self.make(self.rows)
        request = {"db": str(self.db), "utc": False}
        with self.assertRaises(_listen.Stop):
            _listen.serve_latest(request, "0.0.0.0:8765")
        server = _listen.serve_latest(request, "127.0.0.1:0")
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}/latest"
        with urlopen(url, timeout=3) as response:
            self.assertEqual(json.load(response)["count"], 1)
        result = self.ok("latest", "--db", url, "-n", 2)
        self.assertEqual([row["co2"] for row in result["readings"]], [799, 798])
        with self.assertRaises(HTTPError) as error:
            urlopen(url + "?n=101", timeout=3)
        self.assertEqual(error.exception.code, 404)

    def test_latest_and_oldest(self):
        self.make([*self.rows, self.future])
        before = self.db.read_bytes()
        latest = self.ok("latest", "-n", 3)
        self.assertEqual([r["co2"] for r in latest["readings"]], [799, 798, 797])  # not the future one
        self.assertEqual(latest["count"], 3)
        self.assertEqual(latest["newest"], latest["readings"][0]["timestamp"])
        self.assertAlmostEqual(latest["newest_age_seconds"], time.time() - self.rows[-1][1], delta=30)
        self.assertEqual(self.ok("latest")["count"], 20)
        oldest = self.ok("oldest", "-n", 6)["readings"]
        self.assertEqual(oldest[0], {"timestamp": "2026-10-25T00:00:00+02:00", "device": "caffè", "co2": 400,
                                     "temperature": 20.0, "humidity": 40, "pressure": 1000.0})
        self.assertIsNone(oldest[5]["co2"])
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual([p.name for p in self.tmp.iterdir()], ["fixture.db"])

    def test_sensors(self):
        self.make(self.rows)
        row = self.ok("latest", "-n", 1, "--sensors", "CO2, humidity")["readings"][0]
        self.assertEqual(list(row), ["timestamp", "device", "co2", "humidity"])
        self.assertIn("unknown sensor", self.fails(2, "usage", "latest", "--sensors", "co2,radon"))

    def test_same_rows_as_the_server(self):
        """One device (index shortcut), several devices and a NULL device, against Aranet4Manager."""
        extra = {"one": [], "several": [("studio", r[1] + 7, 19.5, 33, 990.0, 700) for r in self.rows[:50]],
                 "null": [(None, self.rows[-1][1] + 60, 22.0, 35, 1001.0, 800)]}
        columns = ("co2", "temperature", "humidity", "pressure")
        for name, more in extra.items():
            path = self.tmp / f"{name}.db"
            self.make([*self.rows, self.future, *more], path)
            manager = Aranet4Manager("", "", str(path), True)
            original = Aranet4Manager("", "", str(path), True)
            original._single_device = lambda cur: None  # the query without the shortcut
            start, end = self.t0 + 1000, self.t0 + 90000

            def plain(data):
                return [(r["timestamp"], *(r[c] for c in columns)) for r in data["readings"]]

            def server(rows):
                return [(datetime.fromtimestamp(r[0], timezone.utc), r[4], *r[1:4]) for r in rows]

            def parsed(rows):
                return [(datetime.fromisoformat(r[0]).astimezone(timezone.utc), *r[1:]) for r in rows]

            for n in (1, 20, 10000):
                want = original.get_recent_data(limit=n, format="column_data")[1]
                self.assertEqual(manager.get_recent_data(limit=n, format="column_data")[1], want)
                self.assertEqual(parsed(plain(self.ok("latest", "-n", n, "--db", path))), server(want), (name, n))
            moments = [datetime.fromtimestamp(t, timezone.utc).isoformat() for t in (start, end)]
            want = original.get_data_by_timerange(*moments, limit=10**6, format="column_data")[1]
            self.assertEqual(manager.get_data_by_timerange(*moments, limit=10**6, format="column_data")[1], want)
            got = self.ok("range", "--from", moments[0], "--to", moments[1], "--all", "--db", path)
            self.assertEqual(sorted(parsed(plain(got)), key=str), sorted(server(want), key=str), name)

    def test_day_with_clock_change(self):
        self.make(self.rows)
        day = self.ok("range", "--day", "2026-10-25", "--summary")
        self.assertEqual((day["from"], day["to"]), ("2026-10-25T00:00:00+02:00", "2026-10-25T23:59:59+01:00"))
        self.assertEqual(day["count"], 300)  # 25 hours
        self.assertNotIn("readings", day)
        self.assertEqual(self.ok("range", "--day", "2026-10-25", "--utc")["from"], "2026-10-25T00:00:00+00:00")
        self.assertEqual(self.ok("range", "--day", "2026-10-25", env={"USE_LOCAL_TZ": "false"})["count"], 288)

    def test_summary(self):
        self.make([("a", self.t0, 20.0, 40, 1000.0, 500), ("a", self.t0 + 300, 21.0, None, 1001.0, 900),
                   ("a", self.t0 + 600, 22.0, 42, "n/a", 700)])
        item = self.ok("range", "--from", "2026-10-25", "--to", "2026-10-25")["summary"][0]
        self.assertEqual(item["co2"], {"min": 500, "min_at": "2026-10-25T00:00:00+02:00",
                                       "max": 900, "max_at": "2026-10-25T00:05:00+02:00", "mean": 700.0})
        self.assertEqual((item["humidity"]["mean"], item["pressure"]["mean"]), (41.0, 1000.5))

    def test_range_limits(self):
        self.make(self.rows)
        span = ("range", "--from", "2026-10-25", "--to", "2026-10-27")
        default = self.ok(*span)
        self.assertEqual((default["count"], default["returned"], default["step"]), (400, 100, 4))
        self.assertEqual(default["summary"][0]["co2"]["max"], 799)  # the summary ignores the limit
        self.assertEqual(self.ok(*span, "--limit", 7)["returned"], 7)
        self.assertEqual(self.ok(*span, "--all")["returned"], 400)

    def test_thinning_keeps_every_device(self):
        self.make([(d, self.t0 + 300 * i, 20.0, 40, 1000.0, 500) for i in range(100) for d in ("a", "b")])
        got = self.ok("range", "--day", "2026-10-25", "--limit", 20)
        self.assertEqual([r["device"] for r in got["readings"]].count("a"), 10)
        self.assertEqual([(s["device"], s["count"]) for s in got["summary"]], [("a", 100), ("b", 100)])
        only = self.ok("range", "--day", "2026-10-25", "--device", "b", "--limit", 20)
        self.assertEqual({r["device"] for r in only["readings"]}, {"b"})
        self.assertIn("'a', 'b'", self.fails(2, "usage", "latest", "--device", "c"))

    def test_time_forms(self):
        now = int(time.time())
        self.make([("a", now - 60 * m, 20.0, 40, 1000.0, m) for m in (1, 30, 90, 60 * 50)])
        self.assertEqual(self.ok("range", "--last", "2h")["count"], 3)
        self.assertEqual(self.ok("range", "--last", "3d")["count"], 4)
        self.assertEqual(self.ok("range", "--from", "2020-01-01", "--to", "now")["count"], 4)
        for text in ("2026-12-22T10:00", "2026-12-22 10:00:00", "2026-12-22T09:00Z", "2026-12-22T10:00+0100", "2026-12-22T10:00:00+01:00"):
            self.assertEqual(self.ok("range", "--from", text)["from"], "2026-12-22T10:00:00+01:00", text)
        self.ok("range", "--day", "today")
        self.ok("range", "--from", "yesterday", "--to", "today")

    def test_empty_results_succeed(self):
        self.make([])
        for command in (("latest",), ("oldest",), ("range", "--day", "today"), ("stats",), ("plot", "x.png", "--day", "today"),
                        ("latest", "--device", "a")):
            data = self.ok(*command)
            self.assertEqual((data["count"], data["newest"], data["newest_age_seconds"]), (0, None, None), command)
            self.assertEqual(self.run_cli(*command).returncode, 0)
        self.assertEqual([p.name for p in self.tmp.iterdir()], ["fixture.db"])

    def test_stats(self):
        self.make([*self.rows, ("studio", self.t0 - 300, 19.0, 30, 990.0, 500)])
        stats = self.ok("stats")
        self.assertEqual((stats["count"], stats["first"], stats["database"]), (401, "2026-10-24T23:55:00+02:00", str(self.db)))
        self.assertEqual([(d["device"], d["count"]) for d in stats["devices"]], [("caffè", 400), ("studio", 1)])

    def test_text(self):
        self.make(self.rows)
        out = self.run_cli("latest", "-n", 2).stdout
        self.assertEqual(out.splitlines()[0].split(), "Time CO2 ppm Temp °C Humidity % Pressure hPa".split())
        self.assertIn("Newest reading in the database: 2026-10-26 08:15:00+01:00", out)
        self.assertIn("400 readings, 100 shown", self.run_cli("range", "--from", "2026-10-25").stdout)

    def test_usage_errors(self):
        self.make(self.rows)
        for args in ([], ["bogus"], ["latest", "-n", "0"], ["latest", "-n", "1;DROP"], ["range"], ["range", "--to", "now"],
                     ["range", "--day", "today", "--last", "2h"], ["range", "--day", "today", "--to", "now"], ["range", "--day", "2026-13-01"],
                     ["range", "--last", "2x"], ["range", "--from", "noon"], ["range", "--from", "now", "--to", "2020-01-01"],
                     ["plot", "x.jpg", "--day", "today"], ["plot", "no/such/x.png", "--day", "today"], ["scan", "--duration", "0"]):
            self.fails(2, "usage", *args)

    def test_database_errors(self):
        self.assertIn(str(self.db), self.fails(3, "no_database", "latest"))
        self.assertFalse(self.db.exists())
        sqlite3.connect(self.db).close()
        self.db.touch()
        self.fails(3, "no_database", "stats")
        self.db.write_bytes(b"not a database, just text" * 100)
        self.fails(5, "database", "latest")

    def test_odd_path(self):
        path = self.tmp / "a b?c#d%20.db"
        self.make(self.rows, path)
        self.assertEqual(self.ok("latest", "--db", path)["count"], 20)


class Config(Case):
    def install(self, text):
        """A checkout elsewhere, reached through a symlink on PATH."""
        (self.tmp / "repo" / "cli").mkdir(parents=True)
        shutil.copy(HERE / "aranet4", self.tmp / "repo" / "cli" / "aranet4")
        (self.tmp / "repo" / "config.yaml").write_text(text, encoding="utf-8")
        (self.tmp / "bin").mkdir()
        (self.tmp / "bin" / "aranet4").symlink_to(self.tmp / "repo" / "cli" / "aranet4")
        self.make([("a", at(2026, 1, 1), 20.0, 40, 1000.0, 500)], self.tmp / "repo" / "my data.db")

    def stats(self, **kwargs):
        return self.ok("stats", exe=self.tmp / "bin" / "aranet4", db=False, cwd="/", **kwargs)

    def test_found_from_any_directory(self):
        self.install("# comment\ndevice_name: 'it''s'  # note\ndevice_mac: \"XXX\"\ndb_path: my data.db\nuse_local_tz: false\n")
        stats = self.stats()
        self.assertEqual(stats["database"], str((self.tmp / "repo").resolve() / "my data.db"))
        self.assertEqual((stats["configured_device"], stats["first"]), ("it's", "2026-01-01T00:00:00+00:00"))
        self.assertEqual(self.stats(env={"USE_LOCAL_TZ": "true", "DEVICE_NAME": "x"})["configured_device"], "x")

    def test_written_by_set_configuration(self):
        import yaml
        for name in ("caffè", "a: b # c", "yes", "12:30", "it's", 'quo"te', "back\\slash"):
            shutil.rmtree(self.tmp / "repo", ignore_errors=True)
            shutil.rmtree(self.tmp / "bin", ignore_errors=True)
            self.install(yaml.dump({"db_path": "my data.db", "device_name": name, "device_mac": None, "use_local_tz": True}))
            self.assertEqual(self.stats()["configured_device"], name)

    def test_explicit_file_and_errors(self):
        self.make([])
        other = self.tmp / "other.yaml"
        other.write_text("db_path: fixture.db\n")
        self.assertEqual(self.ok("stats", db=False, env={"ARANET4_CONFIG": str(other)})["database"], str(self.db))
        other.write_text("db_path:\n  - a\n")
        self.assertIn("line 2", self.fails(3, "config", "stats", env={"ARANET4_CONFIG": str(other)}))
        self.fails(3, "config", "stats", env={"ARANET4_CONFIG": str(self.tmp / "none.yaml")})
        other.write_text("device_mac: XXX\n")
        self.assertIn("device_name and device_mac", self.fails(3, "config", "fetch", env={"ARANET4_CONFIG": str(other)}))


class Remote(Case):
    """db_path: ssh://HOST, with an ssh that runs the script on this machine in a clean environment."""

    def setUp(self):
        super().setUp()
        for name in ("bin", "home/.local/bin"):
            (self.tmp / name).mkdir(parents=True)
        self.script(self.tmp / "bin" / "ssh", f"""
            echo "$@" >> {self.tmp}/ssh.log
            [ -e {self.tmp}/down ] && {{ echo "connect: timed out" >&2; exit 255; }}
            exec env -i HOME={self.tmp}/home PATH=/usr/bin:/bin PYTHONDONTWRITEBYTECODE=1 sh -s""")
        self.installed = self.tmp / "home/.local/bin/aranet4"
        self.config = self.tmp / "there.yaml"
        self.config.write_text("device_name: a\ndb_path: fixture.db\n")
        self.script(self.installed, f"""
            export ARANET4_CONFIG={self.config}
            exec {PYTHON} {HERE}/aranet4 "$@" """)
        self.make([("a", at(2026, 12, 1) + 300 * i, 20.0, 40, 1000.0, 500 + i) for i in range(50)])
        self.env = {"DB_PATH": "ssh://me@box:2222", "PATH": f"{self.tmp}/bin:{os.environ['PATH']}"}

    def script(self, path, text):
        path.write_text("#!/bin/sh\n" + text)
        path.chmod(0o755)

    def test_same_output_as_there(self):
        for args in (("latest", "-n", 3), ("oldest", "--sensors", "co2"), ("range", "--day", "2026-12-01"),
                     ("range", "--day", "2020-01-01"), ("latest", "--device", "it's \\ $HOME `x`"), ("latest", "-n", "0")):
            here, there = self.run_cli(*args), self.run_cli(*args, env=self.env)
            self.assertEqual((there.returncode, there.stderr), (here.returncode, here.stderr), args)
            self.assertEqual(there.stdout.split("Newest")[0], here.stdout.split("Newest")[0], args)
        self.assertIn("-p 2222 me@box sh -s", (self.tmp / "ssh.log").read_text())
        self.assertIn("BatchMode=yes", (self.tmp / "ssh.log").read_text())

    def test_json_errors_and_host(self):
        stats = self.ok("stats", env=self.env)
        self.assertEqual((stats["host"], stats["database"], stats["count"]), ("me@box", str(self.db), 50))
        self.assertIsNone(self.ok("stats")["host"])
        self.assertEqual(self.ok("stats", "--db", "ssh://box", db=False, env={"PATH": self.env["PATH"]})["host"], "box")
        self.assertIn("No device 'b'", self.fails(2, "usage", "latest", "--device", "b", env=self.env))
        self.db.unlink()
        self.assertIn("On me@box: No database", self.fails(3, "no_database", "latest", env=self.env))

    def test_times_follow_this_machine(self):
        for zone, offset in (("Asia/Tokyo", "+09:00"), ("America/New_York", "-05:00")):
            self.assertIn(offset, self.ok("latest", env={**self.env, "TZ": zone})["newest"])
        self.assertIn("+00:00", self.ok("latest", env={**self.env, "USE_LOCAL_TZ": "false"})["newest"])
        self.assertIn("+00:00", self.ok("latest", "--utc", env=self.env)["newest"])

    def test_plot_arrives_here(self):
        got = self.ok("plot", "co2.png", "--day", "2026-12-01", "--sensors", "co2", env=self.env)
        self.assertEqual((got["file"], got["count"]), (str((self.tmp / "co2.png").resolve()), 50))
        image = (self.tmp / "co2.png").read_bytes()
        self.assertEqual((image[:4], image[-8:-4]), (b"\x89PNG", b"IEND"))
        self.assertIsNone(self.ok("plot", "no.png", "--day", "2020-01-01", env=self.env)["file"])
        self.assertFalse((self.tmp / "no.png").exists())
        self.fails(2, "usage", "plot", "x.png", "--day", "noon", env=self.env)

    def test_plot_window_opens_here(self):
        env = {**self.env, **self.window()}
        args = ("plot", "--show", "--day", "2026-12-01", "--sensors", "co2,humidity")
        self.assertEqual(self.ok(*args, env=env), {**self.ok(*args, env={k: v for k, v in env.items() if k != "DB_PATH"}), "newest_age_seconds": unittest.mock.ANY})
        self.assertEqual((self.tmp / "shown").read_text(), "[50, 50]\n" * 2)
        self.assertEqual(self.ok("plot", "--show", "--day", "2020-01-01", env=env)["count"], 0)
        with sqlite3.connect(self.db) as con:
            con.execute("INSERT INTO measurements VALUES('b', ?, 20, 40, 1000, 500)", [at(2026, 12, 1)])
        con.close()
        self.assertIn("--device", self.fails(2, "usage", *args, env=env))

    def test_failures(self):
        (self.tmp / "down").touch()
        for args in (("latest",), ("plot", "x.png", "--day", "today")):
            self.assertIn("No answer from me@box", self.fails(6, "remote", *args, env=self.env))
        (self.tmp / "down").unlink()
        self.config.write_text("db_path: ssh://elsewhere\n")
        self.assertIn("ssh://elsewhere", self.fails(3, "config", "latest", env=self.env))
        self.installed.unlink()
        self.assertIn("not installed on me@box", self.fails(3, "setup", "latest", env=self.env))
        for bad in ("ssh://", "ssh://-oProxyCommand=x", "ssh://box/data.db", "ssh://a b"):
            self.fails(3, "config", "latest", env={**self.env, "DB_PATH": bad})

    def test_server_creates_nothing(self):
        """The MCP server and fetch-job.py cannot open such a path, so they never start a second archive."""
        before = sorted(self.tmp.iterdir())
        cwd = os.getcwd()
        os.chdir(self.tmp)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                Aranet4Manager("", "", "ssh://box", True)
        finally:
            os.chdir(cwd)
        self.assertEqual(sorted(self.tmp.iterdir()), before)


class Worker(Case):
    """fetch, scan and plot through the real worker process, with Bluetooth replaced."""

    def setUp(self):
        super().setUp()
        fake = self.tmp / "fake"
        fake.mkdir()
        (fake / "sitecustomize.py").write_text(FAKE_BLUETOOTH)
        self.env = {"PYTHONPATH": str(fake), "DEVICE_NAME": "a", "DEVICE_MAC": "AA:BB", "FAKE_BLE": "good"}

    def test_fetch(self):
        got = self.ok("fetch", env=self.env)  # creates the database, like the server does
        self.assertEqual((got["added"], got["device"], got["reading"]["co2"]), (2, "a", 610))
        self.assertEqual(got["newest"], "2026-12-01T11:10:00+01:00")
        self.assertEqual(self.ok("fetch", env={**self.env, "FAKE_BLE": "flaky"})["added"], 0)
        text = self.run_cli("fetch", env=self.env)
        self.assertIn("Added 0 readings", text.stdout)
        self.assertNotIn("noise", text.stdout)

    def test_fetch_failure_leaves_the_database(self):
        self.make([("a", at(2026, 1, 1), 20.0, 40, 1000.0, 500)])
        before = self.db.read_bytes()
        self.assertIn("device not found", self.fails(4, "bluetooth", "fetch", env={**self.env, "FAKE_BLE": "fail"}))
        self.assertEqual(self.db.read_bytes(), before)

    def test_server_fetch_tool_text(self):
        """fetch_new_data shares its code with the command but keeps the text the MCP tool returns."""
        script = ("import asyncio, sys; sys.path.insert(0, sys.argv[1]); from aranet import Aranet4Manager; "
                  "print(asyncio.run(Aranet4Manager('a', 'AA:BB', sys.argv[2], True).fetch_new_data()))")

        def fetched(mode):
            env = {**os.environ, **ROME, **self.env, "FAKE_BLE": mode}
            return subprocess.run([sys.executable, "-c", script, HERE.parent / "src", self.db], capture_output=True,
                                  encoding="utf-8", env=env, check=True).stdout
        good = fetched("good")
        self.assertIn("Fetched 2 measurements in range: (beginning, ", good)
        self.assertIn("# Fetched data\ndevice | timestamp | temperature | humidity | pressure | co2\n", good)
        self.assertIn("a | 2026-12-01 11:10:00 +0100 | 20.5 | 50 | 1000.5 | 610", good)
        failed = fetched("fail")
        self.assertIn("Failed to fetch measurements from 'a' with mac 'AA:BB in range: (2026-12-01T11:10:00+01:00, ", failed)
        self.assertIn("# Errors\ndevice not found\n\ndevice not found\n\ndevice not found", failed)

    def test_scan(self):
        got = self.ok("scan", "--duration", 1, env={**self.env, "FAKE_BLE": "flaky"})["devices"]
        self.assertEqual((got[0]["address"], got[0]["reading"]["co2"], got[0]["reading"]["temperature"]), ("AA:BB", 777, 20.5))
        self.assertEqual(self.ok("scan", "--duration", 1, "--attempts", 1, env={**self.env, "FAKE_BLE": "none"}), {"devices": []})
        self.fails(4, "bluetooth", "scan", env={**self.env, "FAKE_BLE": "fail"})
        self.assertFalse(self.db.exists())

    def test_scan_stays_local(self):
        self.assertEqual(len(self.ok("scan", "--duration", 1, env={**self.env, "DB_PATH": "ssh://box"})["devices"]), 1)

    def test_plot(self):
        rows = [("a", at(2026, 12, 1) + 300 * i, 20.0, 40, 1000.0, 500 + i) for i in range(50)]
        self.make(rows)
        out = self.tmp / "co2.png"
        got = self.ok("plot", "co2.png", "--day", "2026-12-01", "--sensors", "co2")
        self.assertEqual((got["file"], got["count"]), (str(out.resolve()), 50))
        self.assertEqual(out.read_bytes()[:4], b"\x89PNG")

    def test_plot_window(self):
        self.make([("a", at(2026, 12, 1) + 300 * i, 20.0, 40, 1000.0, 500 + i) for i in range(50)])
        env = self.window()
        self.assertIsNone(self.ok("plot", "--show", "--day", "2026-12-01", "--sensors", "co2", env=env)["file"])
        self.assertTrue(self.ok("plot", "--day", "2026-12-01", "x.png", "--show", env=env)["file"])
        self.assertTrue((self.tmp / "x.png").exists())
        self.assertEqual((self.tmp / "shown").read_text(), "[50]\n[50, 50, 50, 50]\n")
        self.fails(2, "usage", "plot", "--day", "2026-12-01", env=env)
        self.assertIn("window", self.fails(3, "setup", "plot", "--show", "--day", "2026-12-01", env={"MPLBACKEND": "agg"}))

    def test_plot_needs_one_device(self):
        self.make([(d, at(2026, 12, 1), 20.0, 40, 1000.0, 500) for d in ("a", "b")])
        self.assertIn("--device", self.fails(2, "usage", "plot", "x.png", "--day", "2026-12-01"))


class Gaps(Case):
    """Which stored readings a fetch asks for again, and which ones it adds."""

    def setUp(self):
        super().setUp()
        self.now = int(time.time())
        self.manager = Aranet4Manager("a", "AA:BB", str(self.db), True)  # creates the table

    def save(self, *minutes_ago, device="a"):
        rows = [(device, self.now - 60 * m, 20.0, 40, 1000.0, 500) for m in minutes_ago]
        return len(self.manager.save_readings(rows, 300))

    def gaps(self, interval=None):
        return [((self.now - a) // 60, (self.now - b) // 60) for a, b in self.manager.find_gaps(interval)]

    def test_find(self):
        self.assertEqual(self.gaps(), [])
        self.save(60)
        self.assertEqual(self.gaps(), [])
        self.save(*range(0, 60, 5), *range(75, 100, 5))
        self.save(*range(60, 76), device="another")
        self.assertEqual(self.gaps(), [(75, 60)])
        self.assertEqual(self.gaps(1000), [])
        self.save(65, 70)
        self.assertEqual(self.gaps(), [])

    def test_only_the_last_week(self):
        week = GAP_LOOKBACK // 60
        self.save(week + 500, week + 100, week + 95, 10, 5, 0)  # only the gap that reaches into the week counts
        self.assertEqual(self.gaps(300), [(week + 95, 10)])

    def test_same_measurement_is_saved_once(self):
        self.save(10, 5)
        rows = [("a", self.now - 300 + shift, 20.0, 40, 1000.0, 500) for shift in (-2, -1, 0, 1, 2)]
        self.assertEqual(self.manager.save_readings(rows, 300), [])
        self.assertEqual(self.manager.save_readings([("a", self.now, 20.0, 40, 1000.0, 500)] * 2, 300)[0][1], self.now)
        self.assertEqual(self.save(5, device="b"), 1)
        self.assertEqual(self.manager.save_readings([("a", self.now + 60, 20.0, 40, 1000.0, 500)], 60)[0][1], self.now + 60)


class Listen(Case):
    """aranet4 listen, with a sensor that measures every 4 seconds."""

    def start(self, mode="live", rows=(), *args, env=None):
        fake = self.tmp / "fake"
        fake.mkdir()
        (fake / "sitecustomize.py").write_text(FAKE_BLUETOOTH)
        self.log = self.tmp / "connections.log"
        self.log.touch()
        self.make(rows)
        env = {**os.environ, **ROME, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": str(fake), "FAKE_LOG": str(self.log), "FAKE_BLE": mode,
               "DB_PATH": str(self.db), "DEVICE_NAME": "a", "DEVICE_MAC": "AA:BB", **(env or {})}
        process = subprocess.Popen([PYTHON, str(HERE / "aranet4"), "listen", "--json", *args], env=env,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8")
        self.addCleanup(lambda: (process.kill(), process.communicate()))
        return process

    def stop(self, process):
        process.send_signal(signal.SIGINT)
        _, notes = process.communicate(timeout=20)
        self.assertEqual(process.returncode, 130, notes)
        self.assertNotIn("Traceback", notes)
        return [json.loads(line)["note"] for line in notes.splitlines()]

    def stored(self):
        with sqlite3.connect(self.db) as con:
            return con.execute("SELECT timestamp, CO2, temperature, humidity, pressure FROM measurements ORDER BY timestamp").fetchall()

    def test_saves_every_measurement(self):
        process = self.start()
        lines = [json.loads(process.stdout.readline()) for _ in range(3)]
        self.assertEqual(self.stop(process), [])
        times = [int(datetime.fromisoformat(line["timestamp"]).timestamp()) for line in lines]
        self.assertEqual([b - a for a, b in zip(times, times[1:])], [4, 4])
        self.assertEqual({t % 4 for t in times}, {0})
        self.assertEqual({k: lines[0][k] for k in ("device", "co2", "temperature", "humidity", "pressure", "battery", "rssi", "added")},
                         {"device": "a", "co2": 800, "temperature": 20.5, "humidity": 48, "pressure": 1010.5, "battery": 90, "rssi": -50, "added": True})
        self.assertEqual(self.stored(), [(t, 800, 20.5, 48, 1010.5) for t in times])
        self.assertEqual(self.log.read_text(), "")  # it never connected to the sensor

    def test_saves_without_the_http_address(self):
        process = self.start(env={"ARANET4_HTTP": "100.64.0.1:8765"})  # a Tailscale address of no machine here
        self.assertTrue(all(json.loads(process.stdout.readline())["added"] for _ in range(2)))
        notes = self.stop(process)
        self.assertEqual(len(notes), 1, notes)
        self.assertIn("HTTP is not available on 100.64.0.1:8765", notes[0])
        self.assertEqual(len(self.stored()), 2)

    def test_http_starts_when_the_address_is_available(self):
        import contextlib
        import io
        import socket
        from unittest import mock
        from urllib.request import urlopen

        import _listen
        self.make([("a", int(time.time()), 20.0, 40, 1000.0, 500)])
        servers, serve = [], _listen.serve_latest
        notes = io.StringIO()
        with socket.socket() as busy, mock.patch.object(_listen, "HTTP_AGAIN", 0.1), contextlib.redirect_stderr(notes), \
                mock.patch.object(_listen, "serve_latest", lambda *args: servers.append(serve(*args))):
            busy.bind(("127.0.0.1", 0))
            busy.listen()
            address = f"127.0.0.1:{busy.getsockname()[1]}"
            _listen.keep_serving({"db": str(self.db), "utc": False, "json": False}, address)
            time.sleep(0.5)
            self.assertEqual(servers, [])
            busy.close()
            limit = time.monotonic() + 10
            while "now available" not in notes.getvalue() and time.monotonic() < limit:
                time.sleep(0.05)
        self.addCleanup(servers[0].server_close)
        self.addCleanup(servers[0].shutdown)
        with urlopen(f"http://{address}/latest", timeout=3) as response:
            self.assertEqual(json.load(response)["readings"][0]["co2"], 500)
        self.assertEqual(len(notes.getvalue().splitlines()), 2)

    def test_ignores_a_repeated_broadcast(self):
        process = self.start("live-stale")
        self.assertEqual([json.loads(process.stdout.readline())["co2"] for _ in range(2)], [800, 800])
        self.stop(process)

    def test_recovers_missing_readings(self):
        old = int(time.time()) // 4 * 4 - 80
        process = self.start(rows=[("a", old + 1, 20.0, 40, 1000.0, 500)])  # one second off, like real readings
        for _ in range(3):
            process.stdout.readline()
        notes = self.stop(process)
        self.assertEqual(self.log.read_text(), "connected\n")
        self.assertIn("Readings are missing after", notes[0])
        times = [row[0] for row in self.stored()]
        self.assertEqual(times[0], old + 1)
        self.assertEqual({b - a for a, b in zip(times[1:], times[2:])}, {4})
        self.assertEqual(times[1], old + 4)

    def test_asks_once_for_readings_that_are_gone(self):
        for mode, note in (("live-forgot", "no longer has"), ("live-refuse", "trying again in 60 minutes: ")):
            with self.subTest(mode):
                self.tmp = Path(tempfile.mkdtemp())
                self.addCleanup(shutil.rmtree, self.tmp)
                self.db = self.tmp / "fixture.db"
                process = self.start(mode, [("a", int(time.time()) - 80, 20.0, 40, 1000.0, 500)])
                self.assertTrue(all(json.loads(process.stdout.readline())["added"] for _ in range(3)))
                notes = self.stop(process)
                self.assertEqual(len(notes), 2, notes)
                self.assertIn(note, notes[1])

    def test_stops_with_an_explanation(self):
        process = self.start("live", ())
        process.stdout.readline()
        self.stop(process)
        env = {"DEVICE_NAME": "a", "DEVICE_MAC": "AA:BB"}
        self.assertIn("has to run there", self.fails(3, "config", "listen", env={**env, "DB_PATH": "ssh://box"}))
        empty = self.tmp / "empty.yaml"
        empty.touch()
        self.assertIn("device_name", self.fails(3, "config", "listen", env={"ARANET4_CONFIG": str(empty)}))
        self.db.write_bytes(b"not a database, just text" * 100)
        self.fails(5, "database", "listen", env=env)

    def test_smart_home_integration_off(self):
        out, notes = self.start("live-mute").communicate(timeout=40)
        self.assertEqual((out, json.loads(notes)["error"]), ("", "setup"))
        self.assertIn("Smart Home", notes)


class Job(Case):
    def test_fetch_job_reports_failure(self):
        """fetch-job.py runs from the checkout and must tell systemd or cron that it failed."""
        root = self.tmp / "repo"
        (root / "src").mkdir(parents=True)
        for name in ("fetch-job.py", "src/aranet.py"):
            shutil.copy(HERE.parent / name, root / name)
        (root / "config.yaml").write_text(f"device_name: a\ndevice_mac: AA:BB\ndb_path: {self.db}\nuse_local_tz: true\n")
        (root / "sitecustomize.py").write_text(FAKE_BLUETOOTH)
        for mode, code in (("good", 0), ("fail", 1)):
            done = subprocess.run([sys.executable, "fetch-job.py"], cwd=root, capture_output=True, encoding="utf-8",
                                  env={**os.environ, "PYTHONPATH": str(root), "FAKE_BLE": mode})
            self.assertEqual(done.returncode, code, done.stderr)
        self.assertIn("device not found", done.stderr)
        self.assertNotIn("Traceback", done.stderr)


if __name__ == "__main__":
    unittest.main()
