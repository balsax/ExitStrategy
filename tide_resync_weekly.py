#!/usr/bin/env python3
"""
Weekly tide/current re-sync around the boat (added 2026-11-24).

tide_tools.py caches 60 days of NOAA predictions per station, and nothing
re-ran it, so the Chart tab's Tides & Currents layer went blank once the
cache ran out (2026-11-08). This runs weekly from the user timer
ops/tide-resync.timer and re-syncs every station within RADIUS_NM of the
boat's current GPS position (from MQTT boat/nav/gps/*), so the stations
near the boat always have 50+ days of data ahead.

If no GPS fix arrives within GPS_WAIT_S, it uses the position saved by the
last successful run (chart_data/tides/last_resync_pos.json). Stations
further away are left as they are; run tide_tools.py sync by hand for
those.

To back out: systemctl --user disable --now tide-resync.timer, then delete
this file, ops/tide-resync.{service,timer} and
~/.config/systemd/user/tide-resync.{service,timer}.
"""
import json
import os
import sys
import threading
import time
from argparse import Namespace

import paho.mqtt.client as mqtt

import tide_tools

RADIUS_NM = 60
GPS_WAIT_S = 30
POS_FILE = os.path.join(tide_tools.OUT_DIR, 'last_resync_pos.json')
LAT_TOPIC, LON_TOPIC = 'boat/nav/gps/latitude', 'boat/nav/gps/longitude'


def read_secrets():
    secrets = {}
    with open('/etc/dashboard/secrets.env') as f:
        for line in f:
            line = line.strip()
            if '=' in line and not line.startswith('#'):
                k, v = line.split('=', 1)
                secrets[k.strip()] = v.strip()
    return secrets


def gps_from_mqtt():
    got, done = {}, threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties):
        client.subscribe([(LAT_TOPIC, 0), (LON_TOPIC, 0)])

    def on_message(client, userdata, msg):
        try:
            v = float(msg.payload.decode())
        except ValueError:
            return
        if v == 0 or abs(v) > 180:  # no-fix placeholders
            return
        got[msg.topic] = v
        if LAT_TOPIC in got and LON_TOPIC in got:
            done.set()

    try:
        s = read_secrets()
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='tide-resync')
        c.username_pw_set(s['MQTT_USER'], s['MQTT_PASS'])
        c.on_connect, c.on_message = on_connect, on_message
        c.connect('localhost', 1883, 30)
        c.loop_start()
        done.wait(GPS_WAIT_S)
        c.loop_stop()
        c.disconnect()
    except Exception as e:
        print(f"MQTT error: {e}")
    if LAT_TOPIC in got and LON_TOPIC in got and abs(got[LAT_TOPIC]) <= 90:
        return got[LAT_TOPIC], got[LON_TOPIC]
    return None


def main():
    pos = gps_from_mqtt()
    source = 'GPS'
    if pos is None:
        try:
            with open(POS_FILE) as f:
                p = json.load(f)
            pos, source = (p['lat'], p['lon']), f"last saved position ({p.get('saved', '?')})"
        except Exception:
            sys.exit("No GPS fix and no saved position -- nothing synced.")
    lat, lon = pos
    print(f"Re-syncing tides within {RADIUS_NM} nm of {lat:.4f}, {lon:.4f} (from {source})")
    tide_tools.cmd_sync(Namespace(bbox=None, near=(lat, lon), radius_nm=RADIUS_NM,
                                  station_ids=[], days=tide_tools.DEFAULT_SYNC_DAYS))
    if source == 'GPS':
        with open(POS_FILE, 'w') as f:
            json.dump({'lat': lat, 'lon': lon, 'saved': time.strftime('%Y-%m-%d %H:%M')}, f)


if __name__ == '__main__':
    main()
