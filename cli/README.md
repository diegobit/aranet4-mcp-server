# aranet4 command

Reads the local archive and talks to the sensor, without the MCP server.
It uses the same `config.yaml` and database as the server.

## Install

```bash
uv sync                                       # only needed by fetch, listen, scan and plot
mkdir -p ~/.local/bin
ln -s "$PWD/cli/aranet4" ~/.local/bin/aranet4   # run it from the root of the checkout
aranet4 stats
```

It needs Python 3.9 or newer on `PATH` and nothing to build. Keep it a symlink, not a copy: the command
finds `config.yaml`, `src/` and `.venv` through it, and `git pull` updates it.

To let a coding agent use it, link the skill too, in the directory your agent reads:

```bash
ln -s "$PWD/skills/aranet4-cli" ~/.claude/skills/aranet4-cli   # Claude Code
ln -s "$PWD/skills/aranet4-cli" ~/.agents/skills/aranet4-cli   # Codex and others
```

## Commands

```bash
aranet4 latest -n 5                                  # newest first, default 20
aranet4 oldest -n 5 --sensors co2,temperature
aranet4 range --day yesterday                        # readings, then minimum, mean and maximum
aranet4 range --last 7d --summary
aranet4 range --from 2026-12-20T22:00 --to 2026-12-21T08:00 --all
aranet4 plot co2.png --last 24h --sensors co2
aranet4 plot --show --last 3d                        # interactive window, to zoom and pan
aranet4 stats
aranet4 scan                                         # Bluetooth, writes nothing
aranet4 fetch                                        # Bluetooth, saves new readings
aranet4 listen                                       # Bluetooth, saves each measurement until you stop it
```

- `range` and `plot` take `--day`, `--last` or `--from` with an optional `--to`. A date alone is the start of
  the day in `--from` and the end of the day in `--to`.
- `range` prints at most about 100 evenly spaced readings; change it with `--limit N` or `--all`. The summary
  always uses every reading.
- With several devices, readings and summaries cover all of them unless you pass `--device NAME`.
- Reads open the database read-only and never create it. Only `fetch` and `listen` write to it, and they skip readings already stored.
- `fetch` starts from the first gap of the last week, or from the newest stored reading if there is none.
- `scan` tries 3 times, because a 5-second scan sometimes misses a sensor in range. Measurements appear only if
  "Smart Home integration" is on in the Aranet app.
- On macOS, the app that runs `fetch`, `listen` or `scan` needs the Bluetooth permission.

### listen

```console
$ aranet4 listen
2026-12-23 22:56:55+01:00  CO2 1284 ppm  20.5 °C  53 %  1022.9 hPa  battery 31 %  signal -63 dBm
2026-12-23 23:01:55+01:00  CO2 1251 ppm  20.5 °C  53 %  1022.9 hPa  battery 31 %  signal -58 dBm
```

About once a second the sensor broadcasts its current values, their age and the measurement interval, whether or not anyone
listens. `listen` turns the radio on 2 seconds before the next measurement is due, saves it, and sleeps until the next one.
Every broadcast corrects the timing, so it follows the sensor's clock and a changed interval.

- **Missing readings:** at the start, and whenever a measurement was missed, it connects once and runs a `fetch` to fill the gap from the
  sensor's memory. It does not ask again for readings the sensor no longer has. If the connection fails, it waits an hour.
- **Sensor not heard:** it tries again after 30 seconds, then less and less often, and stops with exit code 4 after 15 minutes. The
  [systemd service](../README.md#keep-the-database-up-to-date) then starts it again.
- With `--json` it prints one object per measurement, with `battery`, `rssi` and `added`. Notes go to stderr as `{"note": "..."}`.
- It has to run on the machine that has the database, so it refuses `ssh://`.
- `Smart Home integration` must be on in the Aranet app.

## Configuration

| Setting | Environment variable, wins over the file | `config.yaml` |
|---|---|---|
| Database | `DB_PATH` (or `--db PATH`, which wins over both) | `db_path` |
| Device name, used by `fetch` and `listen` | `DEVICE_NAME` | `device_name` |
| Bluetooth address, used by `fetch` and `listen` | `DEVICE_MAC` | `device_mac` |
| Local or UTC times | `USE_LOCAL_TZ` (or `--utc`) | `use_local_tz` |

The file is `config.yaml` in the checkout that the symlink points to, from any working directory.
`ARANET4_CONFIG=/path/to/file.yaml` selects another one. A relative `db_path` is relative to the file.

### Database on another machine

If one machine collects the data, the others can use its database over SSH:

```yaml
db_path: ssh://HOST        # or ssh://USER@HOST:PORT
```

The command then runs on `HOST`, with the database and configuration there, and its output, errors and exit code come back
unchanged. No second archive is created here.

- `HOST` needs `aranet4` in `~/.local/bin` or on its `PATH`. `ssh HOST` must work without a password prompt; aliases in
  `~/.ssh/config` are fine.
- `fetch` uses the Bluetooth of `HOST` and saves there. `scan` always uses the Bluetooth of this machine, so current values
  are available even when `HOST` is off.
- `plot` draws on `HOST` and saves the PNG here. With `--show` it draws here, so this machine needs `uv sync`.
- Times follow the time zone and `use_local_tz` of this machine. `stats` shows `host`, and its paths are on that machine.
- The MCP server and `fetch-job.py` do not support `ssh://`: they stop with an error and create nothing.

## Latest readings over HTTP

Set `ARANET4_HTTP=TAILSCALE_IP:8765` on the machine running `aranet4 listen`, using its own Tailscale IPv4
address. For systemd, put `Environment=ARANET4_HTTP=TAILSCALE_IP:8765` under `[Service]` in a drop-in and
restart the service. If the address is not available, for example because Tailscale is off, `listen` keeps saving
measurements and tries again every 30 seconds. HTTP is off by default. Only loopback and 100.64.0.0/10 addresses are accepted.
Anyone who can reach the port can read the data. Restrict access with Tailscale policies.

`curl --noproxy '*' -fsS http://TAILSCALE_IP:8765/latest` returns the JSON of `latest -n 1 --json`.
Use `/latest?n=20` for more rows (maximum 100). Times follow the listener's configuration.
Each request reads SQLite without contacting the sensor.

On the client, keep `db_path: ssh://HOST` and add `latest_url: http://TAILSCALE_IP:8765/latest`.
The CLI uses curl for unfiltered `latest` up to 100 rows. Filters, UTC, larger queries and other archive
commands still use the configured database. An explicit `--db` or `DB_PATH` overrides both settings.
Use `aranet4 latest --db http://TAILSCALE_IP:8765 -n 1` for a single HTTP query.

## Output

Text by default. With `--json`, one JSON object on stdout (`listen` prints one per measurement); errors are `{"error": "...", "message": "..."}` on stderr.

```console
$ aranet4 range --day 2026-12-01 --sensors co2 --limit 2 --json
{"from": "2026-12-01T00:00:00+01:00", "to": "2026-12-01T23:59:59+01:00",
 "newest": "2026-12-23T20:55:00+01:00", "newest_age_seconds": 312, "count": 288,
 "summary": [{"device": "office", "count": 288, "first": "2026-12-01T00:02:00+01:00", "last": "2026-12-01T23:57:00+01:00",
   "co2": {"min": 480, "min_at": "2026-12-01T06:12:00+01:00", "max": 1310, "max_at": "2026-12-01T16:42:00+01:00", "mean": 812.4}}],
 "returned": 2, "step": 144,
 "readings": [{"timestamp": "2026-12-01T00:02:00+01:00", "device": "office", "co2": 620},
              {"timestamp": "2026-12-01T12:02:00+01:00", "device": "office", "co2": 905}]}
```

(Line breaks added here.) `newest` and `newest_age_seconds` describe the whole archive, so they tell whether the data is stale.
`latest` and `oldest` return them with `count` and `readings`; `stats`, `plot` and `fetch` return them with their own fields.

| Exit code | `error` | Meaning |
|---|---|---|
| `0` | | Success, including no readings or no devices found |
| `1` | `internal` | Unexpected error |
| `2` | `usage` | Wrong arguments |
| `3` | `config`, `no_database`, `setup` | Configuration file, database path or virtualenv to fix |
| `4` | `bluetooth` | The sensor or the Bluetooth adapter did not answer; `fetch` wrote nothing |
| `5` | `database` | SQLite error, for example a locked or damaged file |
| `6` | `remote` | The machine in `db_path: ssh://HOST` did not answer |

## Speed

`aranet4` is one file that reads with Python's standard library. bleak loads only for `fetch`, `listen` and
`scan`, pandas and matplotlib only for `plot`, in a separate process (`_worker.py`, `_listen.py`) that runs in the project's virtualenv.

With one device, reads filter on it so SQLite takes N rows straight from the `(device, timestamp)` primary key instead of
sorting the whole table. The server's `get_recent_data` and `get_data_by_timerange` do the same.

Medians in milliseconds on 183,726 readings from one device (Intel Core Ultra 9 185H, Arch Linux, Python 3.14).
`uv run cli/bench.py` reproduces them on a temporary snapshot. With `ssh://HOST`, add the time of an SSH connection.

| Whole process | ms |
|---|---:|
| `aranet4 latest` | 60 |
| `aranet4 range`, 1 day | 64 |
| `aranet4 range --summary`, 30 days | 79 |
| `aranet4 stats` | 77 |
| Python process calling the server's `get_recent_data` | 558 |

| In the MCP server | without the filter | with it |
|---|---:|---:|
| `get_recent_data(limit=20)` | 36.4 | 0.25 |
| `get_data_by_timerange`, 1 day | 7.2 | 1.6 |

## Tests

```bash
uv run cli/test_aranet4.py    # fixtures only: no Bluetooth, no real database, no SSH connection
```
