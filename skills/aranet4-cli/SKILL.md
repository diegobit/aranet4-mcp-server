---
name: aranet4-cli
description: Answer questions about room air (CO2, temperature, humidity, pressure) from the user's Aranet4 sensor with the `aranet4` command. Use for current values, a past day or period, minimums, averages and peaks, plots, database statistics, or saving new sensor data. Replaces the Aranet4 MCP server tools.
---

# Aranet4 CLI

`aranet4` reads a SQLite archive of sensor readings. There is no server. Pass `--json`: one
JSON object on stdout, errors as `{"error", "message"}` on stderr. `aranet4 COMMAND --help` lists
every option.

| Command | Bluetooth | Writes |
|---|---|---|
| `latest`, `oldest`, `range`, `stats` | no | nothing, safe to run at any time |
| `plot FILE.png` | no | the PNG only, replacing an existing file |
| `scan` | yes, 5-15 s | nothing |
| `fetch` | yes, 10-20 s, longer after a long gap | new readings in the database |
| `listen` | yes, never ends | each new measurement, until stopped |

Do not run `listen` to answer a question: it is the background service that keeps the archive current.

The archive can be on another machine (`db_path: ssh://HOST`). Commands and output are the same; `host` in `stats` names
that machine, and database and configuration paths are there. `scan` still uses the Bluetooth of the machine you are on.

## Which command answers the question

```sh
aranet4 latest -n 1 --json                                        # what's the CO2 now? (check the age, see below)
aranet4 range --day yesterday --sensors co2 --summary --json      # how was the CO2 yesterday?
aranet4 range --from 2026-12-20T22:00 --to 2026-12-21T08:00 --json   # one night, with readings
aranet4 range --last 7d --summary --json
aranet4 plot /tmp/co2.png --day yesterday --sensors co2 --json
aranet4 stats --json                                              # database path, devices, count, first and newest
```

- Start with `--summary`: per device it gives `count`, `first`, `last` and, per sensor, `min`, `max`
  (with `min_at`, `max_at`) and `mean`. Drop it when you need the course of the values.
- `range` prints about 100 evenly spaced readings. When `step` is above 1 some were skipped, and
  peaks between them show only in `summary`. Use `--all` for every reading.
- Times are local unless the output offset says otherwise. A date alone in `--to` includes that whole day.
- Units: `co2` ppm, `temperature` °C, `humidity` %, `pressure` hPa. `null` means not recorded.

## Is the data fresh?

The archive grows while `aranet4 listen` runs as a service, a few seconds after each measurement (usually every 5 minutes), or
when `fetch` runs, by hand or on a schedule.
Every read returns `newest` and `newest_age_seconds` for the whole archive.

- **Current value:** if `newest_age_seconds` is above 900, run `aranet4 scan --json` and use
  `devices[].reading`, measured `age_seconds` ago. If `reading` is `null` or no device is found, answer with the newest
  stored reading and say how old it is.
- **Past period:** if `newest` is earlier than the end of the period, the answer covers only part of it. Say so.
- **`fetch`:** run it when the user asks to update or save data. Otherwise offer it, because some
  databases are archives kept unchanged on purpose. Repeating it is safe: it never duplicates or changes stored readings.
  The sensor remembers only recent weeks, so a longer gap in the archive cannot be filled completely.

## Exit codes

| Code | Meaning | What to do |
|---|---|---|
| `0` | Success | An empty result is a success too: `count` is 0 or `devices` is empty. Check `newest` before saying that nothing was recorded. |
| `1` | Unexpected error | Report the message. |
| `2` | Wrong arguments | Fix them using the message. An unknown `--device` lists the valid names. |
| `3` | Configuration or setup | Report the message, which names the file or path to fix. Do not edit the configuration or point `--db` elsewhere unless asked. |
| `4` | Bluetooth failed after the built-in retries | Nothing was written. Retry once. Then say that the sensor is out of range, busy or Bluetooth is off, and use stored data. |
| `5` | Database error | If it is locked, a fetch is probably saving: retry once. Otherwise report it. Never repair or delete the database. |
| `6` | The machine with the archive did not answer | Retry once. Then say that history is unavailable because that machine is unreachable. `scan` still works for current values. If this happened during `fetch`, the data may have been saved; repeating it is safe. |

If `aranet4` is not found, try `~/.local/bin/aranet4`, then `cli/aranet4` in the checkout.
