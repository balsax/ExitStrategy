# Exit Strategy Dashboard

A self-hosted monitoring and control dashboard for the sailboat **Exit Strategy**, running on a Raspberry Pi aboard. Flask backend, single-file vanilla JS frontend (no build step), reading/writing live boat systems over MQTT.

This repo is the **dev copy**. Production runs from `/home/mikemc/dashboard_api.py` (systemd service `dashboard-api.service`, port 5001) and `/var/www/dashboard/index.html` (served by Nginx on port 8080) — separate files, deployed manually from this repo when ready. See [`CLAUDE.md`](./CLAUDE.md) for the exact rules around that boundary.

## Architecture

- **Backend** (`dashboard_api.py`) — Flask app. Maintains a live in-memory snapshot of every MQTT topic (`boat/#`, `N/#`) via a background paho-mqtt subscriber thread, exposed at `/api/mqtt/topics` for the frontend to poll. Also runs a couple of always-on background threads independent of any browser tab (anchor drag/depth/GPS-staleness alarms with push+GPIO dispatch, AIS track recording) — see `DEBUG_MODE` in `dashboard_api.py` for why that gating matters if you ever run this outside `python3 dashboard_api.py`.
- **Frontend** (`static-src/index.html`) — everything (HTML/CSS/JS) in one file, served directly by Flask via `send_from_directory`. No build step, no bundler.
- **MQTT** (Mosquitto, `localhost:1883`) — the real-time bus. Real hardware and the dev simulators both publish to the same topic namespace, so the frontend never needs to know which it's talking to.
- **MariaDB** (`boat_monitoring` db) — a separate, pre-existing logging pipeline (`mqtt_logger.py`, this repo, symlinked from `~/python/mqtt_logger.py` where its systemd service expects it) subscribes to everything under `boat/#`/`N/#` and logs time-series readings. The dashboard only *reads* from it for trend charts; it never writes here directly, and `mqtt_logger.py` explicitly ignores `boat/ais/*` (synthetic simulator MMSIs would otherwise register as permanent fake "devices").
- **NMEA2000 → MQTT bridge** (`n2k_mqtt_bridge.py`) — decodes canboat's `analyzer -json` output off the CAN bus into the same `boat/nav/*` / `boat/ais/*` topics the simulators use. Runs as `n2k-mqtt-bridge.service` from `~/n2k_mqtt_bridge.py`, a symlink to this repo's file, so edits here go live on the next service restart.

## Running it

```
sudo systemctl restart dashboard-api   # runs this file: 127.0.0.1:5001, DEBUG_MODE = False
```

Secrets (MQTT/DB credentials, VRM token, ntfy topic) are read from `/etc/dashboard/secrets.env` — never hardcoded. See `get_secrets()` in `dashboard_api.py` for the expected key names.

## Pages

| Tab | What it does | Data source |
|---|---|---|
| Overview | Cabin temp/humidity/pressure/air quality, system status, smart relay control | BME680 sensor (MQTT `boat/env/bme680/*`), `boat/power/relay1/*` |
| Electrical | Live power flow diagram (shore/solar/battery/loads, diesel + thruster shunts, Orion 12\|48, alternator) | Victron VRM; `victron_simulator.py` for not-yet-installed DC devices |
| Watermaker | RO system gauges, start/stop/flush, manual device control, trend history | `boat/watermaker/*`, MariaDB |
| Engine | Compartment temp/humidity, cooling fan control (mode/setpoints/timeout) in a modal, engine telemetry placeholders | `boat/engine/fan/*` (real), `boat/nav/engine/*` (not yet wired) |
| Anchor Watch | Click-to-place drop point, live distance/bearing, drag/depth/GPS-staleness alarms (ntfy push + GPIO buzzer, works with no tab open), 15-min server-recorded trail | `boat/nav/gps/*`, `boat/nav/depth` |
| Chart | NOAA nautical chart — pre-rendered NCDS base tiles (real paper-chart symbology, served straight out of NOAA's own MBTiles, switchable to O-Charts/Streets/Dark) + a clickable ENC vector overlay (soundings, buoys/beacons/lights, bridges, wrecks/obstructions), zoom-gated layer toggles, AIS traffic (target plotting, heading vectors, server-recorded tracks — replaces the old standalone AIS tab), and a "My Vessel & Autopilot" info panel (heading/COG/SOG; autopilot not wired) | `chart_data/ncds/` (MBTiles), `~/ocharts/exported/` (O-Charts), `chart_data/processed/` (GeoJSON), `boat/ais/<mmsi>/*` |
| Weather | Local conditions (BME680) + NWS forecast + active marine alert banner (Small Craft Advisory, Gale Warning, etc.) sub-tab; live Windy.com wind map sub-tab (re-centers on GPS on open) | BME680, api.weather.gov, embed.windy.com |
| MQTT Diagnostics | Collapsible tree of every live MQTT topic, search, connection status | `boat/#`, `N/#` |

## Dev/test tools

> **Archived 2026-10-29** (Pi moving aboard): the `*_simulator.py` scripts and `victron-simulator.service` now live in `archive/simulators/`, and the Diagnostics → Simulators tab is hidden. Run them from there (`cd archive/simulators`) if needed; the commands below otherwise still apply.

- **`gps_simulator.py`** — simulates a boat swinging at anchor (optionally dragging) on `boat/nav/gps/*`, `boat/nav/heading`, `boat/nav/depth`. Unblocks anchor watch / AIS / weather dev without real GPS hardware.
  ```
  python3 gps_simulator.py --swing-radius 25
  python3 gps_simulator.py --drag-after 30 --drag-rate 0.3   # trigger the drag alarm
  python3 gps_simulator.py --depth-ft 4                       # trigger the depth alarm
  ```
- **`ais_simulator.py`** — publishes N synthetic AIS targets (`boat/ais/<mmsi>/*`, MMSIs ≥ 990000001 so they can never collide with a real vessel) that wander, drift out of range, and get replaced.
  ```
  python3 ais_simulator.py --num-targets 5 --radius-nm 2
  ```

Both publish to the exact same topics the real hardware (NMEA2000 GPS/depth, AIS receiver) will eventually use via `n2k_mqtt_bridge.py`, so no frontend code needs to change once that's wired up.

- **`garmin_1243_simulator.py`** — simulates a Garmin GPSMAP 1243 chartplotter's NMEA2000 output one layer lower than the two simulators above: canboat `analyzer -json` lines (position/COG/SOG/heading/GNSS-fix PGNs) on stdout, piped into the real, unmodified `n2k_mqtt_bridge.py` instead of publishing MQTT directly. Stands in for `candump can0 | analyzer -json`, so it exercises (and helped verify) the bridge's actual PGN-to-MQTT mapping, not just the dashboard. Heading and COG deliberately drift apart a little, matching real leeway/current behavior — visible as two distinct lines on the Chart tab's "My Vessel" overlay.
  ```
  python3 garmin_1243_simulator.py | python3 n2k_mqtt_bridge.py
  python3 garmin_1243_simulator.py --swing-radius 25 | python3 n2k_mqtt_bridge.py
  ```

- **`victron_simulator.py`** — stands in for DC-side Victron gear that isn't installed yet: SmartShunt 500A (diesel start battery), SmartShunt 1000A (bow thruster battery), SmartSolar MPPT 150/35 (48V bank), an Orion 12|48 charging the 48V bank off the diesel alternator, and the two existing Orion-Tr Smart 48/12 chargers (same fields `victron_ble_bridge.py` will publish, until the Pi is aboard to pair with them). Models engine starts, alternator charging, thruster bursts and time-of-day solar. Publishes to `boat/sim/victron/<device>/<field>` (ignored by `mqtt_logger.py`); `/api/victron/sim` feeds it to the Electrical tab, and it drops out on its own ~30s after the script stops. Real units will report through VRM instead.

  Runs as the systemd user service `victron-simulator` (unit file `victron-simulator.service` in this repo, linked into `~/.config/systemd/user`; lingering is on, so it starts at boot without a login). Turn it on/off from **Diagnostics → Simulators → Victron (Electrical)**: ON is `enable --now`, OFF is `disable --now`, so the choice survives reboots. The routes behind that button are a siloed block in `dashboard_api.py`. `disable` also removes the linked unit's symlink, so re-enable it by full path:
  ```
  systemctl --user enable --now ~/dashboard-dev/victron-simulator.service   # on (and at boot)
  systemctl --user disable --now victron-simulator                           # off (and at boot)
  journalctl --user -u victron-simulator -f                                  # logs
  ```
  For one-off runs with options, turn the service off first so two copies don't publish at once:
  ```
  python3 victron_simulator.py                       # engine runs every so often, solar follows the clock
  python3 victron_simulator.py --engine on --daylight
  ```

- **`victron_ble_bridge.py`** (real hardware, not a simulator) — reads the Orion-Tr Smart 48/12 chargers' Bluetooth "Instant Readout" broadcasts (state, input/output voltage, off reason, error — no current) and publishes `boat/victron/<name>/<field>`; `/api/victron/ble` feeds the Electrical tab's Orion nodes. Needs BlueZ (`sudo apt install bluez`), the `.venv-ble` venv (`victron-ble`), and each Orion's MAC + Instant Readout key in `~/.config/victron-ble/devices.json` (names `orion_house`, `orion_thruster`). Runs as the systemd user service `victron-ble-bridge.user.service`.
  ```
  .venv-ble/bin/python victron_ble_bridge.py --discover   # list Victron devices in range
  .venv-ble/bin/python victron_ble_bridge.py --print      # decode without publishing
  ```

- **`electrical_history.py`** — started by `dashboard_api.py`; every 20s records the Electrical-tab values VRM doesn't keep (simulated shunts/MPPTs/alternator, Bluetooth Orions, derived DC loads) into `electrical_history.db` (SQLite, gitignored): 20s detail for 2 days, 5-minute averages for 30 days. Served to the node pop-up charts by `/api/electrical/history`. Delete the .db file to reset it.

- **`chart_tools.py`** — downloads chart data for the Chart tab. The base layer is NOAA's own pre-rendered Chart Display Service (NCDS) tiles, one MBTiles file per coastal region — no local rendering needed, dashboard_api.py scans every downloaded region and queries the SQLite file that actually has the requested tile. The clickable overlay (soundings, aids to navigation, bridges, hazards) is ENC vector data converted to GeoJSON via `ogr2ogr`, same as any ENC pipeline requires. Requires `gdal-bin` (`ogr2ogr`).
  ```
  python3 chart_tools.py download-ncds ncds_10                        # one region (large — several hundred MB each)
  python3 chart_tools.py sync US5TPAEF US5TPAFG US4FL1PQ US3FL1EE     # vector overlay cells (home port area)
  ```
  Currently downloaded: US East Coast (Maine–South Florida), the full Gulf of Mexico, and the Caribbean/Puerto Rico/USVI region (`ncds_01a` through `ncds_14`, `ncds_09`) — 17 regions, ~8.1GB in `chart_data/ncds/` (gitignored, not in version control). See the docstring at the top of the file for how to look up the NCDS region or ENC cell(s) covering a different location.

- **`ochart_tiles.py`** (+ `osenc_parse.py`) — the Chart tab's **O-Charts** base source. Draws map tiles on demand from the decrypted O-charts Caribbean set in `~/ocharts/exported` (338 `.oesu` charts, OSENC v201): depth-shaded water, land, contours, buildings, roads. Aids to navigation, lights, bridges, hazards (wrecks, obstructions, underwater rocks), fairway/restricted/caution areas and soundings are *not* drawn into the tiles: while O-Charts is the base, `/api/charts/ocharts/features` serves them as GeoJSON into the Chart tab's normal overlay checkboxes (clickable, same icons as the NOAA overlay; soundings from zoom 14, thinned to one per screen cell, shallowest kept). For each tile the most detailed charts that fit the zoom are layered over coarser ones, each clipped to its own coverage. Nothing to pre-build: a new tile takes about a second and is then cached in `chart_data/ocharts_cache/v<N>/` (delete it, or bump `RENDER_VERSION`, after changing the look); parsed charts are cached in `chart_data/ocharts_cache/parsed/`. Routes are the siloed `/api/charts/ocharts/*` block in `dashboard_api.py`.
  ```
  python3 ochart_tiles.py index                     # list charts: scale, name, extent
  python3 ochart_tiles.py tile 15 10503 14677 t.png # draw one tile (Road Town)
  nice -n 19 python3 ochart_prerender.py            # pre-draw zooms 6-11 (~24k tiles; skips cached ones, safe to stop/re-run)
  ```
  After bumping `RENDER_VERSION`, re-run `ochart_prerender.py` so zoomed-out panning stays instant.

## Database logging & trend rollups

`mqtt_logger.py` writes to `mqtt_readings` (75M+ rows). Three pieces keep that cheap; install/revert steps are in [`ops/README.md`](./ops/README.md).

- **Write reduction** (`mqtt_logger.py` + `logger_policy.py`, tests in `test_logger_policy.py`): unchanged values are skipped (with a 5s heartbeat so chart buckets never go empty), fast streams are capped to one row per 2s, `last_value`/`last_seen` updates are throttled to ~1/s, and each message commits once. Simulated `boat/nav/*` topics that nothing reads back from the DB are not stored (`NAV_IS_SIMULATED` — flip to `False` once real N2K data is live). Sparse state topics (e.g. the bilge pump) never lose a change.
- **Trend rollup** (`mqtt_rollup.py`, run every minute by `ops/mqtt-rollup.timer`): keeps `mqtt_readings_1m` (n/sum/min/max per numeric topic per minute). `query_bucketed_series` in `dashboard_api.py` reads it for the 6h/24h/7d/30d ranges and falls back to the raw table for the un-rolled-up tail or if the rollup doesn't cover the range.
- **MariaDB tuning** (`ops/99-boat-tuning.cnf`): 768MB InnoDB buffer pool (the 128MB default missed on ~12% of page reads against a 6.6GB table).

## Hardware status

| System | Status |
|---|---|
| Watermaker, smart relay, engine fan controller | **Real**, live on MQTT |
| BME680 (cabin sensor), Victron VRM | **Real** |
| GPS, depth, speed through water, AIS | **Real** since 2026-11-08 — the CAN HAT (`can0`) is on the N2K backbone; `n2k-mqtt-bridge.service` publishes `boat/nav/*` / `boat/ais/*`, and `mqtt_logger.py` stores nav readings (`NAV_IS_SIMULATED = False`). Heading: not seen on the bus yet. Sea temperature from the depth/speed unit reads 8 °C (suspect sensor) |
| Engine telemetry (RPM, oil, coolant, alternator, fuel) | Not wired — PGN mapping exists in `n2k_mqtt_bridge.py`, unverified against real hardware |
| Wind transducer | Not wired — Weather tab's live "Wind" card is a placeholder; the Windy map is an independent forecast source, not this instrument |

## Single environment

Since 2026-12-13 there is one environment: `dashboard-api.service` runs `dashboard_api.py` from this repo on 127.0.0.1:5001, and Nginx (:8080 for the Cloudflare tunnel, :443 on the boat) proxies the page, `/square.html`, `/assets/` and `/api/` to it; only `/static/` (PWA icons + manifest) is still served from `/var/www/dashboard`. Frontend edits are live on the next page load; backend edits need `sudo systemctl restart dashboard-api`. The cutover backup and rollback steps are in `~/prod_backups/*-single-env/ROLLBACK.txt`.
