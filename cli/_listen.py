"""The loop behind `aranet4 listen`: save each measurement when the sensor broadcasts it.

The sensor repeats its current values about once a second, with their age and the measurement interval,
whether or not anyone listens ("Smart Home integration" in the Aranet app). So the radio is on for a few
seconds around each measurement and nothing connects to the sensor. Only missing readings need a
connection: they come from the sensor's memory, through the `fetch` job of _worker.py.

`aranet4` starts this file with the project's virtualenv and one JSON argument.
"""
import asyncio
import json
import os
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
SETUP, BLUETOOTH, DATABASE = 3, 4, 5  # exit codes of aranet4
LEAD = 2            # start listening this many seconds before a measurement is due
WINDOW = 20         # and stop after this many without it
SILENCE = 15 * 60   # give up when nothing arrives for this long
FETCH_TIMEOUT = 10 * 60
FETCH_AGAIN = 3600  # after a failed connection
HTTP_AGAIN = 30     # after the HTTP address was not available


class Stop(Exception):
    def __init__(self, exit_code, kind, message):
        super().__init__(message)
        self.exit_code, self.kind = exit_code, kind


async def hear(address, after):
    """The first measurement later than `after`, as (timestamp, reading, rssi), or None.

    Two broadcasts of different ages must agree on its time. Bluetooth stacks can repeat a broadcast
    they remember: its age has stopped growing, so it would look like a measurement taken just now.
    """
    from aranet4.client import Aranet4, Aranet4Advertisement
    from bleak import BleakScanner

    found = asyncio.get_running_loop().create_future()
    previous = None
    seen = readable = False

    def on_broadcast(device, data):
        nonlocal previous, seen, readable
        if device.address.upper() != address.upper() or Aranet4.MANUFACTURER_ID not in data.manufacturer_data:
            return
        seen = True
        reading = Aranet4Advertisement(device, data).readings
        if not reading or reading.interval <= 0 or reading.ago < 0:
            return
        readable = True
        at = int(time.time() - reading.ago)
        if at <= after or found.done():
            return
        if previous and previous[1] != reading.ago and abs(previous[0] - at) <= 2:
            found.set_result((at, reading, data.rssi))
        elif not previous or previous[1] != reading.ago:
            previous = at, reading.ago

    scanner = BleakScanner(detection_callback=on_broadcast)
    await scanner.start()
    try:
        await asyncio.wait([found], timeout=WINDOW)
    finally:
        await asyncio.wait_for(scanner.stop(), 10)
    if seen and not readable:
        raise Stop(SETUP, "setup", "The sensor does not broadcast its measurements. Turn on \"Smart Home integration\" in the Aranet app.")
    return found.result() if found.done() else None


async def fetch(request, interval):
    """Save what the sensor remembers since the first gap. Returns how many readings, or raises OSError.

    In a separate process, because the aranet4 library closes its connection for certain only when the process ends.
    """
    job = {"job": "fetch", "device": request["device"], "address": request["address"], "db": request["db"], "interval": interval}
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(HERE / "_worker.py"),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    try:
        out, _ = await asyncio.wait_for(process.communicate(json.dumps(job).encode()), FETCH_TIMEOUT)
        reply = json.loads(out)
    except TimeoutError:
        raise OSError(f"no answer in {FETCH_TIMEOUT} seconds")
    except ValueError:
        raise OSError(f"the fetch job stopped with status {process.returncode}")
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    if "error" in reply:
        raise OSError(" ".join(reply["message"].split()))
    return reply["ok"]["added"]


async def listen(request):
    from _worker import known
    from aranet import Aranet4Manager

    def show(timestamp):
        moment = datetime.fromtimestamp(timestamp, timezone.utc)
        return (moment if request["utc"] else moment.astimezone()).isoformat()

    def note(message):
        print(json.dumps({"note": message}, ensure_ascii=False) if request["json"] else message, file=sys.stderr, flush=True)

    manager = Aranet4Manager(request["device"], request["address"], request["db"], True)
    after = misses = fetch_from = 0
    gone = set()  # gaps that the sensor's memory could not fill
    heard = time.monotonic()
    while True:
        try:
            got = await asyncio.wait_for(hear(request["address"], after), WINDOW + 20)
            problem = "No new measurement heard"
        except (Stop, sqlite3.Error):
            raise
        except Exception as e:  # each Bluetooth stack has its own exceptions
            got, problem = None, f"Bluetooth failed: {type(e).__name__}: {e}"
        if not got:
            if time.monotonic() - heard > SILENCE:
                raise Stop(BLUETOOTH, "bluetooth", f"{problem}, for {SILENCE // 60} minutes. The sensor is out of range or its battery is empty, or Bluetooth is off.")
            wait = min(30 * 2 ** misses, 300)
            misses += 1
            note(f"{problem}. Trying again in {wait} seconds.")
            await asyncio.sleep(wait)
            continue

        at, reading, rssi = got
        heard, misses, after = time.monotonic(), 0, at + reading.interval / 2
        added = False
        if reading.co2 >= 0:
            row = (request["device"], at, reading.temperature, reading.humidity, reading.pressure, reading.co2)
            added = bool(manager.save_readings([row], reading.interval))
        line = {"timestamp": show(at), "device": request["device"], "co2": known(reading.co2),
                "temperature": known(reading.temperature), "humidity": known(reading.humidity),
                "pressure": known(reading.pressure), "battery": known(reading.battery), "rssi": rssi, "added": added}
        print(json.dumps(line, ensure_ascii=False) if request["json"] else
              f"{line['timestamp'].replace('T', ' ')}  CO2 {line['co2']} ppm  {line['temperature']} °C  {line['humidity']} %  "
              f"{line['pressure']} hPa  battery {line['battery']} %  signal {rssi} dBm{'' if added else '  (not added)'}", flush=True)

        gaps = [gap for gap in manager.find_gaps(reading.interval) if gap not in gone]
        if gaps and time.monotonic() >= fetch_from:
            note(f"Readings are missing after {show(gaps[0][0])}. Reading the sensor's memory.")
            try:
                recovered = await fetch(request, reading.interval)
            except OSError as e:
                fetch_from = time.monotonic() + FETCH_AGAIN
                note(f"That failed, trying again in {FETCH_AGAIN // 60} minutes: {e}")
            else:
                gone = set(manager.find_gaps(reading.interval))
                note(f"Recovered {recovered} readings." + (" The sensor no longer has the others." if gone else ""))
        await asyncio.sleep(min(max(at + reading.interval - LEAD - time.time(), 0), reading.interval))


def serve_latest(request, address):
    from argparse import Namespace
    import ipaddress
    import re
    import runpy
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    host, _, port = address.partition(":")
    try:
        ip = ipaddress.IPv4Address(host)
        if not (ip.is_loopback or ip in ipaddress.ip_network("100.64.0.0/10")) or not 0 <= int(port) <= 65535:
            raise ValueError
    except ValueError:
        raise Stop(SETUP, "config", "ARANET4_HTTP requires a loopback or Tailscale IPv4 address and port")

    cli = runpy.run_path(str(HERE / "aranet4"))
    config = {"db": Path(request["db"]), "file": None}

    class Handler(BaseHTTPRequestHandler):
        timeout = 5

        def do_GET(self):
            match = re.fullmatch(r"/latest(?:\?n=([1-9][0-9]?|100))?", self.path)
            if not match:
                self.send_error(404)
                return
            args = Namespace(command="latest", device=None, sensors=list(cli["SENSORS"]), n=int(match[1] or 1))
            try:
                result, _ = cli["cmd_latest"](args, config, cli["Clock"](request["utc"]))
            except (sqlite3.Error, cli["CLIError"]):
                self.send_error(503, "Archive unavailable")
                return
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_request(self, *args):
            pass

    server = ThreadingHTTPServer((host, int(port)), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def keep_serving(request, address):
    """Start serve_latest, now or as soon as the address is available.

    Tailscale can start after this process, or stay off. Saving measurements must not depend on it.
    """
    def note(message):
        print(json.dumps({"note": message}, ensure_ascii=False) if request["json"] else message, file=sys.stderr, flush=True)

    def retry():
        while True:
            time.sleep(HTTP_AGAIN)
            try:
                serve_latest(request, address)
            except OSError:
                continue
            return note(f"HTTP is now available on {address}.")

    try:
        serve_latest(request, address)
    except OSError as e:
        note(f"HTTP is not available on {address}: {e.strerror}. Measurements are saved anyway. Trying again every {HTTP_AGAIN} seconds.")
        threading.Thread(target=retry, daemon=True).start()


def main():
    request = json.loads(sys.argv[1])
    sys.path.insert(0, str(HERE.parent / "src"))
    try:
        if address := os.environ.get("ARANET4_HTTP"):
            keep_serving(request, address)
        asyncio.run(listen(request))
    except ImportError as e:
        error = Stop(SETUP, "setup", f"The project virtualenv is incomplete: {e}. Run `uv sync` in the checkout.")
    except sqlite3.Error as e:
        error = Stop(DATABASE, "database", f"{request['db']}: {e}")
    except Stop as e:
        error = e
    print(json.dumps({"error": error.kind, "message": str(error)}, ensure_ascii=False) if request["json"] else f"aranet4: {error}",
          file=sys.stderr)
    return error.exit_code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
    except BrokenPipeError:  # for example `aranet4 listen | head -1`
        os.dup2(os.open(os.devnull, os.O_WRONLY), 1)
        sys.exit(0)
