# aranet4-archiver
[![Verified on MseeP](https://mseep.ai/badge.svg)](https://mseep.ai/app/3beee758-1666-4c1f-a702-bf278a1874b1)

Command line tool and MCP server to archive and explore the data of your Aranet4 CO2 sensor. Built upon [Aranet4-Python](https://github.com/Anrijs/Aranet4-Python).

> [!TIP]
> You don't need MCP to use it: see [Command line, without the server](#command-line-without-the-server).

![Example screenshot of the Aranet4 MCP Server running](img/claude-example-1.jpg)

## Features:
- Scan for nearby devices.
- Fetch new data from embedded device memory and save to a local sqlite db for tracking and later viewing. For automatic updates, see at the bottom.
- Ask questions about recent measurements or about a specific past date.
- *[For MCP clients that support images]* Ask data to be plotted to also have a nice visualization!
- **Assisted configuration!** 💫 After installation, just ask `init aranet4` in your client to set up everything for the mcp server to work with your device.

## Requirements

An Aranet4 device already paired. The device uses BLE, so it won't be shown in regular bluetooth search. On MacOS, one way is to install LightBlue from the App Store.

## Installation

1. Clone repo:

    ```
    git clone git@github.com:diegobit/aranet4-archiver.git
    cd aranet4-archiver
    ```

2. Prepare environment:

    - **Recommended (with [uv](https://docs.astral.sh/uv/))**: Nothing to do. The provided `pyproject.toml` handles dependencied and virtual environments.
    - **Alternative (with pip)**: install with `pip install .`

3. Add to MCP client configuration:

    ```json
    "aranet4": {
      "command": "{{PATH_TO_UV}}", // run `which uv`
        "args": [
          "--directory",
          "{{PATH_TO_SRC}}/aranet4-archiver/",
          "run",
          "src/server.py"
        ]
    }
    ```

    - Claude Desktop MacOS config file path: `~/Library/Application Support/Claude/claude_desktop_config.json`
    - Cursor MacOS config file path: `~/.cursor/mcp.json`

4. Configure:

    - **Recommended (AI assisted config!):** start your client and ask `init aranet4` to get a guided configuration.
    - **Alternative (manual):** edit file `config.yaml`. You need to provide the mac address and the device name. You can get the mac address with `aranetctl --scan` from [Aranet4-Python](https://github.com/Anrijs/Aranet4-Python) (installed with this repo dependencies).

## Dockerfile

Dockerfile is available. Remember to pass env variables or update `config.yaml`.

## List of tools

**Configuration and utils**:
- `init_aranet4_config`: assisted configuration of device.
- `scan_devices`: scan nearby bluetooth aranet4 devices.
- `get_configuration_and_db_stats`: get current config.yaml and general stats from the local sqlite3 db.
- `set_configuration`: set values in config.yaml.

**To update historical data**:
- `fetch_new_data`: fetch new data from configured nearby aranet4 device and save to local db.

**To query historical data**:
- `get_recent_data`: get recent data from local db. Can specify how many measurements. 
- `get_data_by_timerange`: get data in specific timerange from local db. Can specify how many measurements (careful, if the range is big and the limit is low, datapoints will be skipped).

  For both, ask to receive a plot to have it generated and displayed.

## Command line, without the server

[`cli/aranet4`](cli/README.md) does the same from a shell or a script: no MCP server, and nothing to build. It uses the same `config.yaml` and database.

```bash
uv sync                                         # only needed by fetch, listen, scan and plot
ln -s "$PWD/cli/aranet4" ~/.local/bin/aranet4   # from the root of the checkout

aranet4 latest -n 5
aranet4 range --day yesterday --summary
aranet4 plot co2.png --last 24h --sensors co2
aranet4 plot --show --last 3d                   # interactive window
aranet4 scan                                    # current values over Bluetooth, writes nothing
aranet4 fetch                                   # saves new readings in the database
aranet4 listen                                  # keeps running and saves each measurement as it is taken
```

Add `--json` for machine-readable output. Options, JSON fields and exit codes are in [cli/README.md](cli/README.md).

Coding agents can use it through the skill in [`skills/aranet4-cli`](skills/aranet4-cli/SKILL.md). Link it where your agent looks for skills, for example:

```bash
ln -s "$PWD/skills/aranet4-cli" ~/.claude/skills/aranet4-cli
```

## Keep the database up to date

There are two ways. One is enough.

- **Listen:** `aranet4 listen` keeps running and saves each measurement a second or two after the sensor takes it. It only listens to what the sensor already broadcasts, and connects to it only to recover missing readings. It needs "Smart Home integration" on in the Aranet app.
- **Fetch:** a job connects to the sensor every few hours and downloads the new readings, so the database is up to a few hours behind.

### Listen, on Linux (systemd user service)

With `aranet4` linked in `~/.local/bin` as [above](#command-line-without-the-server):

```bash
mkdir -p ~/.config/systemd/user
cp systemd/aranet4-listen.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now aranet4-listen.service
journalctl --user -u aranet4-listen.service -f    # one line per measurement
```

To keep it running without an open login session, enable lingering with `loginctl enable-linger $USER`.

### Fetch, on macOS (launchd)

1. Configure absolute paths in `com.diegobit.aranet4-fetch.plist`.
2. Install LaunchAgent:
   ```bash
   cp com.diegobit.aranet4-fetch.plist ~/Library/LaunchAgents/
   launchctl load ~/Library/LaunchAgents/com.diegobit.aranet4-fetch.plist
   ```

### Fetch, on Linux (systemd user timer)

1. Configure absolute paths in `systemd/aranet4-fetch.service`.
2. Install and enable the timer:
   ```bash
   mkdir -p ~/.config/systemd/user
   cp systemd/aranet4-fetch.service systemd/aranet4-fetch.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
   systemctl --user enable --now aranet4-fetch.timer
   ```
   The fetch runs once on activation and then every 3 hours, catching up on runs missed while the machine was off. To keep it running without an open login session, enable lingering with `loginctl enable-linger $USER`.

### Fetch, on Linux (cron)

Alternatively, add this line to your crontab (`crontab -e`):

```
0 */3 * * * cd /home/diego/code/aranet4-archiver && /home/diego/.local/share/mise/shims/uv run fetch-job.py
```

