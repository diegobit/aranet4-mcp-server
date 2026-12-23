# aranet4-read

A small C reader for the local Aranet4 archive. It prints the latest or oldest N
measurements as the same markdown table the `get_recent_data` MCP tool returns,
without starting Python. It opens the database read-only: it never creates or
changes the database file, and it does not need the MCP server or `config.yaml`.

## Build

Needs a C17 compiler and the SQLite 3 development library
(`sqlite` on Arch, `libsqlite3-dev` on Debian/Ubuntu, already present on macOS).

```bash
cd cli
make            # builds ./aranet4-read
make test       # parity tests against the Python code, on fixtures
make bench      # timings on a temporary snapshot of ~/aranet4.db (or $DB_PATH)
```

## Use

```bash
./aranet4-read ~/aranet4.db              # latest 20, newest first
./aranet4-read -n 100 ~/aranet4.db       # latest 100
./aranet4-read -n 10 --oldest ~/aranet4.db
DB_PATH=~/aranet4.db ./aranet4-read --utc
```

- `-n N`: 1 to 10,000,000, default 20 like the MCP tool.
- `--oldest`: the first N measurements, oldest first.
- `--utc`: UTC times, like `use_local_tz: false`. Otherwise the local zone is used,
  from `TZ` or `/etc/localtime`, as tzlocal does for the server.
- Only measurements up to the current time are shown, as in `get_recent_data`.
- With no rows it prints `No data found`, the tool's text, and exits 0.
  Invalid arguments exit 2; a missing database, table or unreadable value exits 1.

## Why it is fast

The primary key `(device, timestamp)` is an index sorted by device, then time.
A plain `ORDER BY timestamp LIMIT N` cannot use it, so SQLite scans and sorts the
whole table. Inside one read transaction the reader first looks up the smallest
and largest device in that index. If they are the same non-NULL value, it adds
`device = ?` and SQLite reads N rows straight from the index. With several
devices, a NULL device or an empty table it runs the original query. The server's
`get_recent_data` and `get_data_by_timerange` use the same check in-process
(`Aranet4Manager._single_device`), with unchanged output.

## Results

Intel Core Ultra 9 185H, Arch Linux, snapshot of 183,690 measurements from one
device, medians in milliseconds. `make bench` reproduces them; output is checked
against the original query on every run.

| Python in the MCP server | before | after |
|---|---:|---:|
| `get_recent_data(limit=20)` | 36.7 | 0.25 |
| `get_recent_data(limit=1000)` | 102.3 | 5.2 |
| `get_data_by_timerange`, 1 day | 7.1 | 1.6 |
| `get_data_by_timerange`, 30 days | 17.2 | 11.5 |

| Whole process, output to a pipe | latest 20 | oldest 20 | latest 1000 |
|---|---:|---:|---:|
| `aranet4-read` | 1.9 | 1.6 | 5.0 |
| same C without the index check | 37.6 | 11.2 | 92.2 |
| Python process calling `get_recent_data` | 566 | – | 568 |

The Python process time is almost all imports (pandas, matplotlib, bleak). A
running MCP server pays them once, so for MCP clients the in-process query is
what changes; the C reader is for scripts and shells.

## Limits

- If you switch the archive to WAL mode (the server does not), SQLite itself creates
  `-wal` and `-shm` files next to it on any read, including this one.
- Output columns are fixed to all sensors; there is no `--sensors` option.
- A BLOB value, or a timestamp that is not a number, is an error instead of the
  server's silent "No data found".
- Ties between devices sharing a timestamp follow SQLite's scan order, as in the
  server's query.
