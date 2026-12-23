"""Bluetooth and plot jobs for the aranet4 command.

`aranet4` runs this file with the project's virtualenv, because these jobs need bleak,
matplotlib and pandas. Reads never come through here. One JSON request arrives on stdin
and one JSON object, {"ok": ...} or {"error": kind, "message": ...}, leaves on stdout.
"""
import json
import os
import sqlite3
import sys
from pathlib import Path


class NoWindow(Exception):
    pass


def known(value):
    """The aranet4 library uses -1 for a value the device did not send."""
    return None if value == -1 else round(value, 2)


def scan(req):
    import asyncio

    from aranet import Aranet4Manager

    # The in-memory path keeps the manager away from the real database.
    manager = Aranet4Manager("", "", ":memory:", True)
    found = {}
    for _ in range(req["attempts"]):  # one scan sometimes misses a device in range
        found = asyncio.run(manager.scan_devices(req["duration"]))
        if found:
            break
    devices = []
    for address, adv in found.items():
        r = adv.readings  # None unless "Smart Home integration" is on in the Aranet app
        devices.append({
            "name": adv.device.name, "address": address, "rssi": adv.rssi,
            "reading": r and {
                "co2": known(r.co2), "temperature": known(r.temperature),
                "humidity": known(r.humidity), "pressure": known(r.pressure),
                "battery": known(r.battery), "age_seconds": known(r.ago),
                "interval_seconds": known(r.interval),
            },
        })
    return {"devices": devices}


def fetch(req):
    import asyncio

    from aranet import Aranet4Manager

    manager = Aranet4Manager(req["device"], req["address"], req["db"], True)
    result = asyncio.run(manager.store_new_data())
    return {"fetched": len(result["column_data"][1]), "added": result["added"]}


def plot(req):
    from aranet import Aranet4Manager

    if req["show"]:
        import matplotlib.pyplot as plt

        if plt.get_backend().lower() == "agg":  # matplotlib falls back to it when it cannot open windows
            raise NoWindow("matplotlib cannot open a window here. Without --show, the plot is saved in a file.")
    manager = Aranet4Manager("", "", ":memory:", not req["utc"])
    out = manager._generate_plot((req["columns"], req["rows"]), req["file"], req["show"])
    if out != req["file"]:
        raise RuntimeError(out)
    return {"file": out}


def main():
    # Libraries print to stdout; keep it for the reply and send everything else to stderr.
    reply = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)
    req = json.load(sys.stdin)
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
    if not req.get("show"):
        os.environ["MPLBACKEND"] = "Agg"  # no window system needed
    try:
        import aranet
    except ImportError as e:
        out = {"error": "setup", "message": f"The project virtualenv is incomplete: {e}. Run `uv sync` in the checkout."}
    else:
        try:
            out = {"ok": {"scan": scan, "fetch": fetch, "plot": plot}[req["job"]](req)}
        except sqlite3.Error as e:
            out = {"error": "database", "message": f"{req.get('db')}: {e}"}
        except NoWindow as e:
            out = {"error": "setup", "message": str(e)}
        except aranet.FetchError as e:
            out = {"error": "bluetooth", "message": str(e)}
        except Exception as e:
            kind = "bluetooth" if req["job"] == "scan" else "internal"
            out = {"error": kind, "message": f"{type(e).__name__}: {e}"}
    json.dump(out, reply)
    reply.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
