from flask import Flask, jsonify, request, send_from_directory, Response
import requests
import os
import glob
import io
import time
import json
import math
import shutil
import subprocess
import signal
import re
import sqlite3
from PIL import Image
from collections import Counter
import threading
import uuid
import paho.mqtt.client as mqtt
import mysql.connector
from datetime import datetime, timedelta, timezone

app = Flask(__name__)

# ─── Access log (Diagnostics tab) ───────────────────────────────────────────
# Page loads only, not every API poll -- the SPA hits a dozen+ endpoints
# every few seconds once open, which would drown out "who's actually opened
# the dashboard" in noise from a single already-open tab. In-memory only
# (same tradeoff as the anchor trail / AIS trails above -- recent activity,
# not indefinite history), capped so a long-uptime Pi doesn't grow this
# without bound.
ACCESS_LOG_MAX = 500
_access_log = []
_access_log_lock = threading.Lock()

def _client_ip():
    # Real traffic here comes through the Cloudflare Tunnel (cloudflared),
    # which sets CF-Connecting-IP to the actual visitor's IP -- request.
    # remote_addr would just be the tunnel's own local connection.
    # X-Forwarded-For is the fallback for any other reverse-proxy path;
    # remote_addr covers direct LAN access with neither header set.
    return (request.headers.get('CF-Connecting-IP')
            or (request.headers.get('X-Forwarded-For') or '').split(',')[0].strip()
            or request.remote_addr)

def record_access():
    with _access_log_lock:
        _access_log.append({
            'time': datetime.now(timezone.utc).isoformat(),
            'ip': _client_ip(),
            # Only present when the request actually came through Cloudflare
            # -- None for LAN access on the same WiFi, which is correct/
            # expected rather than a missing-data bug.
            'country': request.headers.get('CF-IPCountry'),
            'user_agent': request.headers.get('User-Agent', ''),
        })
        if len(_access_log) > ACCESS_LOG_MAX:
            del _access_log[:len(_access_log) - ACCESS_LOG_MAX]

@app.route('/api/access_log')
def access_log():
    with _access_log_lock:
        return jsonify({'entries': list(reversed(_access_log))})

@app.route('/api/access_log/clear', methods=['POST'])
def clear_access_log():
    with _access_log_lock:
        _access_log.clear()
    return jsonify({'status': 'ok'})

@app.route('/')
def index():
    record_access()
    return send_from_directory('static-src', 'index.html')

# ─── Boat Radio proxy for the square nav-station display (siloed addition) ──
# square.html is served from this origin and pianobar-web (:5010) sends no CORS
# headers, so the few calls the Radio page needs are passed through here.
# Only this allowlist is forwarded; station editing etc. stay in the Media tab.
RADIO_URL = 'http://127.0.0.1:5010'
RADIO_ALLOWED = {('GET', 'api/state'), ('POST', 'api/cmd'), ('POST', 'api/station'),
                 ('POST', 'api/player/start'), ('POST', 'api/airplay/volume')}

@app.route('/api/radio/<path:sub>', methods=['GET', 'POST'])
def radio_proxy(sub):
    if (request.method, sub) not in RADIO_ALLOWED:
        return jsonify({'error': 'not allowed'}), 404
    try:
        r = requests.request(request.method, f'{RADIO_URL}/{sub}', json=request.get_json(silent=True),
                             timeout=12)
    except requests.RequestException:
        return jsonify({'error': 'Boat Radio is not running'}), 503
    return Response(r.content, status=r.status_code, mimetype='application/json',
                    headers={'Cache-Control': 'no-store'})
# ─── end Boat Radio proxy ───────────────────────────────────────────────────

# Square nav-station display (siloed addition); nginx proxies /square.html here
@app.route('/square.html')
def square_page():
    return send_from_directory('static-src', 'square.html')

@app.route('/assets/<path:filename>')
def assets(filename):
    return send_from_directory('static-src/assets', filename)

def get_secrets():
    secrets = {}
    with open('/etc/dashboard/secrets.env') as f:
        for line in f:
            line = line.strip()
            if '=' in line and not line.startswith('#'):
                k, v = line.split('=', 1)
                secrets[k.strip()] = v.strip()
    return secrets

# ─── MQTT diagnostics ────────────────────────────────────────────────────────
# Background subscriber that mirrors every retained/live topic on the broker
# into memory so the dashboard can poll a REST snapshot of it.
mqtt_state = {
    'connected': False,
    'topics': {},       # topic -> {value, time, qos, retain}
    'message_count': 0,
}
mqtt_lock = threading.Lock()
mqtt_client = None  # set once the background client connects; used to publish commands

def start_mqtt_listener():
    def on_connect(client, userdata, flags, reason_code, properties=None):
        mqtt_state['connected'] = (str(reason_code) == 'Success' or reason_code == 0)
        client.subscribe('#')

    def on_disconnect(client, userdata, flags, reason_code=None, properties=None):
        mqtt_state['connected'] = False

    def on_message(client, userdata, msg):
        try:
            value = msg.payload.decode('utf-8')
        except UnicodeDecodeError:
            value = repr(msg.payload)
        with mqtt_lock:
            mqtt_state['topics'][msg.topic] = {
                'value': value,
                'time': datetime.now(timezone.utc).isoformat(),
                'qos': msg.qos,
                'retain': msg.retain,
            }
            mqtt_state['message_count'] += 1

    def run():
        global mqtt_client
        s = get_secrets()
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        if s.get('MQTT_USER'):
            client.username_pw_set(s['MQTT_USER'], s.get('MQTT_PASS', ''))
        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        client.on_message = on_message
        mqtt_client = client
        while True:
            try:
                client.connect('localhost', 1883, keepalive=30)
                client.loop_forever(retry_first_connection=True)
            except Exception:
                mqtt_state['connected'] = False
                time.sleep(5)

    threading.Thread(target=run, daemon=True).start()

# ─── Cerbo local (siloed addition 2026-11-12) ───────────────────────────────
# Read the Victron values straight from the Cerbo GX's MQTT on the boat LAN
# (cerbo_local.py) and only fall back to the VRM cloud API when the Cerbo
# hasn't been heard for 30 s. Produces the same keys get_vrm_data() returns
# (plus the MultiPlus AC in/out V/A, which VRM's diagnostics never had).
# VRM history graphs and the /api/victron/diagnostics code list stay on VRM.
# To back out: delete this block, the 3 marked lines at the top of
# get_vrm_data(), the force_cloud arg in victron_diagnostics(), and cerbo_local.py.
import cerbo_local

CERBO_BANK48_INSTANCE = 512      # fallback if system/0/ActiveBatteryService is missing
CERBO_12V_INSTANCE = 279         # 12V house SmartShunt
VEBUS_STATES = {0: 'Off', 1: 'Low Power', 2: 'Fault', 3: 'Bulk', 4: 'Absorption', 5: 'Float',
                6: 'Storage', 7: 'Equalize', 8: 'Passthru', 9: 'Inverting', 10: 'Power assist',
                11: 'Power supply', 244: 'Sustain', 252: 'External control'}

def _cerbo_local_result():
    v = cerbo_local.snapshot()
    if v is None:
        return None
    def f(path, nd=2):
        x = v.get(path)
        return round(float(x), nd) if isinstance(x, (int, float)) else None
    result = {}
    def put(key, path, nd=2):
        x = f(path, nd)
        if x is not None:
            result[key] = x
    # 48V bank: the active battery service (the BMS)
    try:
        b48 = int(str(v.get('system/0/ActiveBatteryService', '')).rsplit('/', 1)[1])
    except (IndexError, ValueError):
        b48 = CERBO_BANK48_INSTANCE
    b = f'battery/{b48}'
    put('soc', f'{b}/Soc', 1); put('voltage', f'{b}/Dc/0/Voltage'); put('current', f'{b}/Dc/0/Current', 1)
    put('temp', f'{b}/Dc/0/Temperature', 1); put('soh', f'{b}/Soh', 1)
    put('cell_min', f'{b}/System/MinCellVoltage'); put('cell_max', f'{b}/System/MaxCellVoltage')
    put('state', 'system/0/Dc/Battery/State', 0)          # 0 idle, 1 charging, 2 discharging (VRM 'bst')
    if 'voltage' in result and 'current' in result:
        result['power'] = round(result['voltage'] * result['current'], 1)
    # 12V house SmartShunt
    s12 = f'battery/{CERBO_12V_INSTANCE}'
    put('v_12v', f'{s12}/Dc/0/Voltage'); put('i_12v', f'{s12}/Dc/0/Current', 1); put('soc_12v', f'{s12}/Soc', 1)
    put('cah_12v', f'{s12}/ConsumedAmphours', 1); put('temp_12v', f'{s12}/Dc/0/Temperature', 1)
    ttg = f(f'{s12}/TimeToGo', 0)                           # seconds; null while charging
    if ttg is not None:
        result['ttg_12v'] = round(ttg / 60)
    if 'v_12v' not in result:                               # House SmartShunt Bluetooth fallback (siloed 2026-11-16)
        _ble_house_shunt(result)                            # House SmartShunt Bluetooth fallback
    # MultiPlus (VE.Bus)
    vb = next((k.split('/')[1] for k in v if k.startswith('vebus/') and k.endswith('/State')), None)
    if vb is not None:
        m = f'vebus/{vb}'
        put('mp_voltage_in', f'{m}/Ac/ActiveIn/L1/V', 1); put('mp_current_in', f'{m}/Ac/ActiveIn/L1/I')
        put('mp_voltage_out', f'{m}/Ac/Out/L1/V', 1); put('mp_current_out', f'{m}/Ac/Out/L1/I')
        put('mp_dc_voltage', f'{m}/Dc/0/Voltage'); put('mp_dc_current', f'{m}/Dc/0/Current', 1)
        st = v.get(f'{m}/State')
        if isinstance(st, (int, float)):
            result['mp_state'] = VEBUS_STATES.get(int(st), f'State {int(st)}')
        if v.get(f'{m}/Ac/ActiveIn/Connected') == 0:
            result['grid'] = 0.0                            # shore unplugged / input open
        else:
            put('grid', f'{m}/Ac/ActiveIn/L1/P', 0)
    put('ac_load', 'system/0/Ac/Consumption/L1/Power', 0)
    if 'mp_dc_voltage' in result and 'mp_dc_current' in result:
        result['mp_dc_power'] = round(result['mp_dc_voltage'] * result['mp_dc_current'], 1)
    # Same derived values as the VRM path (see the 48V / 12V time-to-go blocks there)
    BANK48_AH = 200
    result['bank48_ah'] = BANK48_AH
    soc48, cur48 = result.get('soc'), result.get('current')
    if soc48 is not None:
        result['consumed_ah'] = round(-(100 - soc48) / 100 * BANK48_AH, 1)
        if cur48 is not None and abs(cur48) >= 0.5:
            charging48 = cur48 > 0
            ah_left = (100 - soc48 if charging48 else soc48) / 100 * BANK48_AH
            result['time_to_go'] = round(ah_left / abs(cur48) * 60)
            result['ttg_mode'] = 'charge' if charging48 else 'discharge'
    cap12 = f(f'{s12}/Capacity', 1) or 150.0
    result['cap_12v'] = cap12
    soc12, cur12 = result.get('soc_12v'), result.get('i_12v')
    if soc12 is not None and cur12 is not None and abs(cur12) >= 0.5:
        if cur12 > 0:
            result['ttg_12v'] = round((100 - soc12) / 100 * cap12 / cur12 * 60)
            result['ttg_mode_12v'] = 'charge'
        else:
            if not result.get('ttg_12v'):
                result['ttg_12v'] = round(soc12 / 100 * cap12 / -cur12 * 60)
            result['ttg_mode_12v'] = 'discharge'
    else:
        result.pop('ttg_12v', None)
    _cerbo_diesel_shunt(v, result)                          # Diesel start SmartShunt (siloed addition 2026-11-16)
    _cerbo_thruster_shunt(v, result)                        # Bow thruster SmartShunt (siloed addition 2026-12-05)
    _cerbo_mppt(v, result)                                  # SmartSolar MPPT 150/35 (siloed addition 2026-11-18)
    result['source'] = 'cerbo'
    result['source_age_s'] = v.get('age_s')
    return result

@app.route('/api/victron/source')
def victron_source():
    """Where /api/victron is reading from right now (Cerbo LAN or VRM cloud)."""
    st = cerbo_local.status()
    st['in_use'] = cerbo_local.snapshot() is not None
    return jsonify(st)
# ─── end Cerbo local siloed addition ────────────────────────────────────────

# ─── Diesel start SmartShunt (siloed addition 2026-11-16) ───────────────────
# SmartShunt 500A/50mV on the diesel start battery's negative lug (so it sees
# the starter motor and the alternator charge), VE.Direct into the Cerbo
# (ttyS6, instance 278). Publishes the shunt_diesel_* keys the Electrical tab's
# 12V Diesel node, popup, flow lines, header alerts and electrical_history
# already read. Found by serial so a VE.Direct port swap (new instance) still
# works. To back out: delete this block, its call line in _cerbo_local_result,
# the matching VRM block in get_vrm_data, and the 'batdiesel' CRIT_BATTERIES row.
DIESEL_SHUNT_SERIAL = 'HQ2549VENMA'
DIESEL_SHUNT_INSTANCE = 278       # fallback (and the VRM instance)
DIESEL_SHUNT_ALARMS = {'LowVoltage': 'Low voltage', 'HighVoltage': 'High voltage', 'LowSoc': 'Low SOC',
                       'LowStarterVoltage': 'Low starter voltage', 'HighStarterVoltage': 'High starter voltage',
                       'LowTemperature': 'Low temperature', 'HighTemperature': 'High temperature',
                       'MidVoltage': 'Midpoint deviation'}

def _cerbo_diesel_shunt(v, result):
    inst = next((k.split('/')[1] for k, x in v.items()
                 if k.startswith('battery/') and k.endswith('/Serial') and x == DIESEL_SHUNT_SERIAL),
                str(DIESEL_SHUNT_INSTANCE))
    s = f'battery/{inst}'
    def num(path, nd):
        x = v.get(f'{s}/{path}')
        return round(float(x), nd) if isinstance(x, (int, float)) else None
    for key, path, nd in (('voltage', 'Dc/0/Voltage', 2), ('current', 'Dc/0/Current', 1),
                          ('power', 'Dc/0/Power', 0), ('soc', 'Soc', 1),
                          ('consumed_ah', 'ConsumedAmphours', 1), ('capacity', 'Capacity', 0)):
        x = num(path, nd)
        if x is not None:
            result[f'shunt_diesel_{key}'] = x
    ttg = num('TimeToGo', 0)                                # seconds; null while charging / idle
    if ttg is not None:
        result['shunt_diesel_ttg'] = round(ttg / 60)
    if 'shunt_diesel_voltage' in result:
        alarms = [label for name, label in DIESEL_SHUNT_ALARMS.items()
                  if isinstance(v.get(f'{s}/Alarms/{name}'), (int, float)) and v[f'{s}/Alarms/{name}'] >= 2]
        result['shunt_diesel_alarm'] = ', '.join(alarms) if alarms else 'None'
        result['shunt_diesel_source'] = 'cerbo'
    else:
        _ble_diesel_shunt(result)    # no VE.Direct cable to the Cerbo: use the Bluetooth readout

# Bluetooth fallback: victron_ble_bridge.py publishes the shunt's Instant
# Readout as boat/victron/smartshunt_diesel/* (the cable to the Cerbo is hard
# to run). Used when the Cerbo doesn't have the shunt, and over VRM's copy
# (VRM can keep serving a disconnected device's last values).
DIESEL_SHUNT_BLE_NAME = 'smartshunt_diesel'
DIESEL_SHUNT_BLE_STALE_S = 120

def _ble_diesel_shunt(result):
    prefix = f'boat/victron/{DIESEL_SHUNT_BLE_NAME}/'
    cutoff = time.time() - DIESEL_SHUNT_BLE_STALE_S
    with mqtt_lock:
        items = [(t[len(prefix):], dict(e)) for t, e in mqtt_state['topics'].items() if t.startswith(prefix)]
    vals = {}
    for field, entry in items:
        try:
            if datetime.fromisoformat(entry['time']).timestamp() < cutoff:
                continue
        except (KeyError, ValueError, TypeError):
            continue
        vals[field] = entry.get('value')
    if 'voltage' not in vals:
        return False
    for k in [k for k in result if k.startswith('shunt_diesel_') and k != 'shunt_diesel_capacity']:
        result.pop(k)
    for field, nd in (('voltage', 2), ('current', 1), ('soc', 1), ('consumed_ah', 1), ('ttg', 0)):
        try:
            result[f'shunt_diesel_{field}'] = round(float(vals[field]), nd)
        except (KeyError, TypeError, ValueError):
            pass
    if 'shunt_diesel_current' in result:
        result['shunt_diesel_power'] = round(result['shunt_diesel_voltage'] * result['shunt_diesel_current'])
    result['shunt_diesel_alarm'] = str(vals.get('alarm') or 'None')
    result['shunt_diesel_source'] = 'bluetooth'
    return True
# ─── end Diesel start SmartShunt siloed addition ────────────────────────────

# ─── Bow thruster SmartShunt (siloed addition 2026-12-05) ───────────────────
# SmartShunt 500A/50mV "Thruster Shunt" on the bow thruster battery, VE.Direct
# into the Cerbo (instance 277). Publishes the shunt_thruster_* keys the
# Electrical tab's 12V Thruster node, popup, flow lines, BATTERY_ALERTS chip and
# electrical_history already read. Same pattern as the diesel shunt above
# (found by serial; VRM fallback in get_vrm_data). No Bluetooth fallback yet.
# To back out: delete this block, its call line in _cerbo_local_result, the
# matching VRM block in get_vrm_data and the 'batthrust' CRIT_BATTERIES row.
THRUSTER_SHUNT_SERIAL = 'HQ2540FYYVK'
THRUSTER_SHUNT_INSTANCE = 277     # fallback (and the VRM instance)

def _cerbo_thruster_shunt(v, result):
    inst = next((k.split('/')[1] for k, x in v.items()
                 if k.startswith('battery/') and k.endswith('/Serial') and x == THRUSTER_SHUNT_SERIAL),
                str(THRUSTER_SHUNT_INSTANCE))
    s = f'battery/{inst}'
    def num(path, nd):
        x = v.get(f'{s}/{path}')
        return round(float(x), nd) if isinstance(x, (int, float)) else None
    for key, path, nd in (('voltage', 'Dc/0/Voltage', 2), ('current', 'Dc/0/Current', 1),
                          ('power', 'Dc/0/Power', 0), ('soc', 'Soc', 1),
                          ('consumed_ah', 'ConsumedAmphours', 1), ('capacity', 'Capacity', 0)):
        x = num(path, nd)
        if x is not None:
            result[f'shunt_thruster_{key}'] = x
    ttg = num('TimeToGo', 0)                                # seconds; null while charging / idle
    if ttg is not None:
        result['shunt_thruster_ttg'] = round(ttg / 60)
    if 'shunt_thruster_voltage' in result:
        alarms = [label for name, label in DIESEL_SHUNT_ALARMS.items()
                  if isinstance(v.get(f'{s}/Alarms/{name}'), (int, float)) and v[f'{s}/Alarms/{name}'] >= 2]
        result['shunt_thruster_alarm'] = ', '.join(alarms) if alarms else 'None'
        result['shunt_thruster_source'] = 'cerbo'
# ─── end Bow thruster SmartShunt siloed addition ────────────────────────────

# ─── SmartSolar MPPT 150/35 (siloed addition 2026-11-18) ────────────────────
# Arch solar (1200 W) charger, VE.Direct into the Cerbo (ttyS7, instance 279),
# charging the 48V bank under DVCC. Publishes the mppt_* keys the Electrical
# tab's "Solar Arch" + "MPPT 150/35" nodes/popups, the 48V sign guard and
# electrical_history's energy balance already read. Found by serial so a
# VE.Direct port swap still works. To back out: delete this block, its call
# line in _cerbo_local_result, and the matching VRM block in get_vrm_data.
MPPT_SERIAL = 'HQ2443PQEX9'
MPPT_INSTANCE = 279               # fallback (and the VRM instance)
MPPT_STATES = {0: 'Off', 2: 'Fault', 3: 'Bulk', 4: 'Absorption', 5: 'Float', 6: 'Storage',
               7: 'Equalize', 245: 'Starting up', 247: 'Auto equalize', 252: 'External control'}
MPPT_OPMODES = {0: 'Off', 1: 'Limited', 2: 'MPPT'}   # MppOperationMode; shown while DVCC controls it (252)
MPPT_ERRORS = {0: 'None', 2: 'Battery voltage too high', 17: 'Charger temperature too high',
               18: 'Charger over-current', 19: 'Charger current reversed', 20: 'Bulk time limit exceeded',
               21: 'Current sensor issue', 26: 'Terminals overheated', 28: 'Power stage issue',
               33: 'PV voltage too high', 34: 'PV current too high', 38: 'Input shutdown (battery voltage)',
               39: 'Input shutdown (current while off)', 65: 'Lost communication', 66: 'Synchronised charging config',
               67: 'BMS connection lost', 68: 'Network misconfigured', 114: 'CPU temperature too high',
               116: 'Calibration data lost', 119: 'Settings data lost'}

def _cerbo_mppt(v, result):
    inst = next((k.split('/')[1] for k, x in v.items()
                 if k.startswith('solarcharger/') and k.endswith('/Serial') and x == MPPT_SERIAL),
                str(MPPT_INSTANCE))
    s = f'solarcharger/{inst}'
    def num(path, nd):
        x = v.get(f'{s}/{path}')
        return round(float(x), nd) if isinstance(x, (int, float)) else None
    for key, path, nd in (('pv_voltage', 'Pv/V', 1), ('pv_power', 'Yield/Power', 0),
                          ('bat_voltage', 'Dc/0/Voltage', 2), ('bat_current', 'Dc/0/Current', 1),
                          ('yield_today', 'History/Daily/0/Yield', 2),
                          ('max_power_today', 'History/Daily/0/MaxPower', 0),
                          ('yield_total', 'Yield/System', 1)):
        x = num(path, nd)
        if x is not None:
            result[f'mppt_{key}'] = x
    if 'mppt_bat_voltage' not in result:
        return
    pv_v, pv_w = result.get('mppt_pv_voltage'), result.get('mppt_pv_power')
    if pv_v and pv_w is not None and pv_v > 5:
        result['mppt_pv_current'] = round(pv_w / pv_v, 2)
    st = num('State', 0)
    if st is not None:
        st = int(st)
        mode = num('MppOperationMode', 0)
        result['mppt_state'] = (MPPT_OPMODES.get(int(mode), 'External control')
                                if st == 252 and mode is not None else MPPT_STATES.get(st, f'State {st}'))
    err = num('ErrorCode', 0)
    if err is not None:
        result['mppt_error'] = MPPT_ERRORS.get(int(err), f'Error #{int(err)}')
    _mppt_limited_flag(num, result)                         # Solar limited indicator (siloed addition 2026-11-19)
    result['mppt_source'] = 'cerbo'
# ─── end SmartSolar MPPT 150/35 siloed addition ─────────────────────────────

# ─── Solar limited indicator (siloed addition 2026-11-19) ───────────────────
# MppOperationMode 1 = the MPPT is holding back below what the panels could
# give (battery nearly full / BMS CCL, ESS feed-in 0, loads below PV). That is
# spare solar that a load (AC, watermaker) could use. mppt_limited is only set
# with PV voltage clearly above the battery (daylight), so night = False.
# Cerbo path only; VRM has no MppOperationMode. The header chip in index.html
# reads it. To back out: delete this block and its call line in _cerbo_mppt.
def _mppt_limited_flag(num, result):
    mode, pv_v, bat_v = num('MppOperationMode', 0), result.get('mppt_pv_voltage'), result.get('mppt_bat_voltage')
    if mode is None or pv_v is None or bat_v is None:
        return
    result['mppt_limited'] = bool(int(mode) == 1 and pv_v > bat_v + 5)
# ─── end Solar limited indicator siloed addition ────────────────────────────

# ─── House SmartShunt Bluetooth fallback (siloed addition 2026-11-16) ───────
# The 12V house SmartShunt 300A (HQ2546RJRF3) is cabled to the Cerbo (battery/
# 279); victron_ble_bridge.py also reads its Instant Readout as
# boat/victron/smartshunt_house/*. Fills the v_12v/i_12v/soc_12v/cah_12v/
# ttg_12v keys when the Cerbo doesn't have the shunt, and on the VRM path only
# when fresh (over_vrm: VRM can keep a disconnected device's last values).
# Runs before the 12V time-to-charged logic, which then works the same.
# To back out: delete this block and its two call lines (Cerbo + VRM paths).
HOUSE_SHUNT_BLE_NAME = 'smartshunt_house'

def _ble_house_shunt(result, over_vrm=False):
    prefix = f'boat/victron/{HOUSE_SHUNT_BLE_NAME}/'
    cutoff = time.time() - DIESEL_SHUNT_BLE_STALE_S
    with mqtt_lock:
        items = [(t[len(prefix):], dict(e)) for t, e in mqtt_state['topics'].items() if t.startswith(prefix)]
    vals = {}
    for field, entry in items:
        try:
            if datetime.fromisoformat(entry['time']).timestamp() < cutoff:
                continue
        except (KeyError, ValueError, TypeError):
            continue
        vals[field] = entry.get('value')
    if 'voltage' not in vals:
        return False
    if over_vrm:
        for k in ('v_12v', 'i_12v', 'soc_12v', 'cah_12v', 'ttg_12v'):
            result.pop(k, None)
    for field, key, nd in (('voltage', 'v_12v', 2), ('current', 'i_12v', 1), ('soc', 'soc_12v', 1),
                           ('consumed_ah', 'cah_12v', 1), ('ttg', 'ttg_12v', 0)):
        try:
            result[key] = round(float(vals[field]), nd)
        except (KeyError, TypeError, ValueError):
            pass
    result['source_12v'] = 'bluetooth'
    return True
# ─── end House SmartShunt Bluetooth fallback siloed addition ────────────────

def get_vrm_data(force_cloud=False):
    if not force_cloud:                                    # Cerbo local (siloed addition 2026-11-12)
        _local = _cerbo_local_result()                     # Cerbo local
        if _local is not None: return _local               # Cerbo local
    s = get_secrets()
    res = requests.get(
        f"https://vrmapi.victronenergy.com/v2/installations/{s['VRM_INSTALL_ID']}/diagnostics?count=500",
        headers={'x-authorization': f"Token {s['VRM_TOKEN']}"},
        timeout=10
    )
    data = res.json()
    if not data.get('success'):
        return {}

    # Extended attribute map - covers all cards
    want = {
        # 48V Battery / BMS
        'bs':  'soc',
        'bv':  'voltage',
        'bc':  'current',
        'bp':  'power',
        'bst': 'state',
        'bT':  'temp',
        'SOH': 'soh',
        'mcV': 'cell_min',
        'McV': 'cell_max',
        'tTTG': 'time_to_go',
        'bAC': 'consumed_ah',
        # Multiplus / AC
        'a1':  'ac_load',
        'g1':  'grid',
        'mV':  'mp_voltage_in',
        'mA':  'mp_current_in',
        'mVO': 'mp_voltage_out',
        'mAO': 'mp_current_out',
        'ms':  'mp_state',
        # 12V House SmartShunt
        'Bv':  'v_12v',
        'Bc':  'i_12v',
        'Bs':  'soc_12v',
        'BT':  'temp_12v',
        'BTTG':'ttg_12v',
        'BAh': 'cah_12v',
        # Orion DC-DC (may appear as separate devices)
        'o1s': 'orion1_state',
        'o2s': 'orion2_state',
    }

    result = {}
    for r in data.get('records', []):
        code = r.get('code')
        if code in want:
            key = want[code]
            raw = r.get('rawValue')
            fmt = r.get('formattedValue', '')
            try:
                result[key] = float(raw)
            except:
                result[key] = fmt

    # ─── VRM battery monitors by instance (siloed addition) ──────────────────
    # Every battery monitor (the 48V BMS and each SmartShunt) reports under
    # the same generic codes (V, I, SOC, ...), told apart only by VRM device
    # instance. The 'Bv'/'Bs'/... codes mapped above never appear, and 'Bc'
    # (Battery to consumers, kWh) / 'BT' (the 48V battery's temperature) were
    # being read as the 12V house current/temperature. Add the new diesel and
    # thruster SmartShunts here by instance once they're on the Cerbo.
    VRM_BATTERY_INSTANCES = {
        279: '12v',   # 12V house SmartShunt (150Ah)
    }
    per_instance = {'V': 'v', 'I': 'i', 'SOC': 'soc', 'CE': 'cah', 'TTG': 'ttg'}
    for suffix in VRM_BATTERY_INSTANCES.values():
        for k in ('v', 'i', 'soc', 'cah', 'ttg', 'temp'):
            result.pop(f'{k}_{suffix}', None)
    for r in data.get('records', []):
        suffix = VRM_BATTERY_INSTANCES.get(r.get('instance'))
        if suffix and r.get('Device') == 'Battery Monitor' and r.get('code') in per_instance:
            try:
                val = float(r.get('rawValue'))
            except (TypeError, ValueError):
                continue
            if r['code'] == 'TTG':
                val = round(val * 60)  # hours -> minutes, the unit the Electrical tab shows
            result[f"{per_instance[r['code']]}_{suffix}"] = val
    # ─── 48V time to go / consumed Ah (siloed addition) ──────────────────────
    # The 48V BMS (VRM instance 512) reports TTG 0 h, CE 0 Ah and a capacity of
    # 20 Ah, and 'tTTG'/'bAC' never appear -- so derive both from SOC + current.
    # time_to_go is minutes: to 100% while charging, to 0% while discharging.
    BANK48_AH = 200
    result['bank48_ah'] = BANK48_AH   # for the Energy balance time remaining
    result.pop('time_to_go', None)
    result.pop('consumed_ah', None)
    soc48, cur48 = result.get('soc'), result.get('current')
    if isinstance(soc48, float):
        result['consumed_ah'] = round(-(100 - soc48) / 100 * BANK48_AH, 1)
        if isinstance(cur48, float) and abs(cur48) >= 0.5:
            charging48 = cur48 > 0
            ah_left = (100 - soc48 if charging48 else soc48) / 100 * BANK48_AH
            result['time_to_go'] = round(ah_left / abs(cur48) * 60)
            result['ttg_mode'] = 'charge' if charging48 else 'discharge'
    # ─── end 48V time to go siloed addition ──────────────────────────────────
    _ble_house_shunt(result, over_vrm=True)   # House SmartShunt Bluetooth fallback (siloed 2026-11-16)
    # ─── 12V time to charged (siloed addition) ───────────────────────────────
    # The 12V SmartShunt (instance 279) reports real CE and TTG, but TTG is 0 h
    # while charging. Keep its TTG when discharging (it counts to the shunt's
    # discharge floor); while charging, derive time to 100% from SOC, current
    # and the shunt's capacity ('ca'). ttg_12v stays in minutes.
    cap12 = 150.0
    for r in data.get('records', []):
        if r.get('instance') == 279 and r.get('code') == 'ca':
            try:
                cap12 = float(r.get('rawValue'))
            except (TypeError, ValueError):
                pass
    result['cap_12v'] = cap12         # for the Energy balance time remaining
    soc12, cur12 = result.get('soc_12v'), result.get('i_12v')
    result.pop('ttg_mode_12v', None)
    if isinstance(soc12, float) and isinstance(cur12, float) and abs(cur12) >= 0.5:
        if cur12 > 0:
            result['ttg_12v'] = round((100 - soc12) / 100 * cap12 / cur12 * 60)
            result['ttg_mode_12v'] = 'charge'
        else:
            if not result.get('ttg_12v'):
                result['ttg_12v'] = round(soc12 / 100 * cap12 / -cur12 * 60)
            result['ttg_mode_12v'] = 'discharge'
    else:
        result.pop('ttg_12v', None)
    # ─── end 12V time to charged siloed addition ─────────────────────────────
    # ─── Diesel start SmartShunt, VRM fallback (siloed addition 2026-11-16) ──
    # Same shunt_diesel_* keys as _cerbo_diesel_shunt, from VRM's generic
    # Battery Monitor codes for instance DIESEL_SHUNT_INSTANCE (TTG in hours).
    _dsl = {'V': ('voltage', 2), 'I': ('current', 1), 'SOC': ('soc', 1), 'CE': ('consumed_ah', 1),
            'TTG': ('ttg', 0), 'ca': ('capacity', 0)}
    for r in data.get('records', []):
        if r.get('instance') == DIESEL_SHUNT_INSTANCE and r.get('Device') == 'Battery Monitor' and r.get('code') in _dsl:
            key, nd = _dsl[r['code']]
            try:
                val = float(r.get('rawValue'))
            except (TypeError, ValueError):
                continue
            result[f'shunt_diesel_{key}'] = round(val * 60) if key == 'ttg' else round(val, nd)
    if isinstance(result.get('shunt_diesel_voltage'), float) and isinstance(result.get('shunt_diesel_current'), float):
        result['shunt_diesel_power'] = round(result['shunt_diesel_voltage'] * result['shunt_diesel_current'])
    _ble_diesel_shunt(result)   # fresh Bluetooth readout wins over VRM's (possibly stale) copy
    # ─── end Diesel start SmartShunt VRM fallback ────────────────────────────
    # ─── Bow thruster SmartShunt, VRM fallback (siloed addition 2026-12-05) ──
    # Same shunt_thruster_* keys as _cerbo_thruster_shunt, from VRM's Battery
    # Monitor codes for instance THRUSTER_SHUNT_INSTANCE (TTG in hours).
    for r in data.get('records', []):
        if r.get('instance') == THRUSTER_SHUNT_INSTANCE and r.get('Device') == 'Battery Monitor' and r.get('code') in _dsl:
            key, nd = _dsl[r['code']]
            try:
                val = float(r.get('rawValue'))
            except (TypeError, ValueError):
                continue
            result[f'shunt_thruster_{key}'] = round(val * 60) if key == 'ttg' else round(val, nd)
    if isinstance(result.get('shunt_thruster_voltage'), float) and isinstance(result.get('shunt_thruster_current'), float):
        result['shunt_thruster_power'] = round(result['shunt_thruster_voltage'] * result['shunt_thruster_current'])
    # ─── end Bow thruster SmartShunt VRM fallback ────────────────────────────
    # ─── SmartSolar MPPT 150/35, VRM fallback (siloed addition 2026-11-18) ──
    # Same mppt_* keys as _cerbo_mppt, from VRM's Solar Charger codes.
    _mp = {'PVV': ('pv_voltage', 1), 'PVP': ('pv_power', 0), 'ScV': ('bat_voltage', 2), 'ScI': ('bat_current', 1),
           'YT': ('yield_today', 2), 'MCPT': ('max_power_today', 0)}
    for r in data.get('records', []):
        if r.get('Device') != 'Solar Charger' or r.get('instance') not in (None, MPPT_INSTANCE):
            continue
        c = r.get('code')
        if c in _mp:
            key, nd = _mp[c]
            try:
                result[f'mppt_{key}'] = round(float(r.get('rawValue')), nd)
            except (TypeError, ValueError):
                pass
        elif c == 'ScS':
            result['mppt_state'] = r.get('formattedValue', '')
        elif c == 'ScERR':
            e = r.get('formattedValue', '')
            result['mppt_error'] = 'None' if e in ('', 'No error') else e
    if 'mppt_bat_voltage' in result:
        result['mppt_source'] = 'vrm'
    # ─── end SmartSolar MPPT 150/35 VRM fallback ─────────────────────────────
    # 'ms' (mapped to mp_state above) is the Cerbo GX's serial number, not the
    # MultiPlus -- the VE.Bus state (Bulk / Absorption / Float / Inverting ...) is 'S'.
    # MultiPlus DC side on its own (the battery's current is the net of every
    # charger/load on the 48V bus): CI/CV from the VE.Bus device, vp = signed
    # VE.Bus charge power (negative = inverting from the battery).
    mp_dc = {('VE.Bus System', 'CI'): 'mp_dc_current', ('VE.Bus System', 'CV'): 'mp_dc_voltage'}
    for r in data.get('records', []):
        if r.get('code') == 'S' and r.get('Device') == 'VE.Bus System':
            result['mp_state'] = r.get('formattedValue', '')
        key = mp_dc.get((r.get('Device'), r.get('code')))
        if key:
            try:
                result[key] = float(r.get('rawValue'))
            except (TypeError, ValueError):
                pass

    # Read each value from the device that measures it. The "System overview"
    # totals (g1 grid, bc/bv/bs battery, vp VE.Bus charge power) can go stale in
    # the diagnostics snapshot -- e.g. still showing 724W of shore and the bank
    # charging after shore was unplugged and the MultiPlus was inverting.
    def rec(device, code, instance=None):
        for r in data.get('records', []):
            if r.get('Device') == device and r.get('code') == code and (instance is None or r.get('instance') == instance):
                return r
        return None
    def num(r):
        try:
            return float(r.get('rawValue')) if r else None
        except (TypeError, ValueError):
            return None
    if 'mp_dc_voltage' in result and 'mp_dc_current' in result:
        result['mp_dc_power'] = round(result['mp_dc_voltage'] * result['mp_dc_current'], 1)  # + charging / - inverting
    # Shore: the MultiPlus's own AC input power; 0 when its input is disconnected.
    ip1, ai = rec('VE.Bus System', 'IP1'), rec('VE.Bus System', 'AI')
    if ip1 is not None:
        disconnected = ai is not None and 'disconnect' in str(ai.get('formattedValue', '')).lower()
        result['grid'] = 0.0 if disconnected else num(ip1)
    # 48V bank: the active battery service's own monitor (the BMS), e.g.
    # 'com.victronenergy.battery/512' -> instance 512.
    abs_rec = rec('Gateway', 'abs') or next((r for r in data.get('records', []) if r.get('code') == 'abs'), None)
    try:
        bank = int(str(abs_rec.get('formattedValue', '')).rsplit('/', 1)[1]) if abs_rec else None
    except (IndexError, ValueError):
        bank = None
    if bank is not None:
        v, i, soc = (num(rec('Battery Monitor', c, bank)) for c in ('V', 'I', 'SOC'))
        if v is not None: result['voltage'] = v
        if i is not None: result['current'] = i
        if soc is not None: result['soc'] = soc
        if v is not None and i is not None: result['power'] = round(v * i, 1)
    # ─── end VRM battery monitors by instance ───────────────────────────────
    # ─── 48V current sign guard (siloed addition 2026-11-08) ─────────────────
    # VRM intermittently serves the BMS current (instance 512) with the wrong
    # sign (seen 22:42 and 22:52: +17.9 A while the MultiPlus drew -18.8 A
    # inverting, no shore, no solar), which flipped the bank and Energy balance
    # to "charging". With the MultiPlus inverting and nothing else able to
    # charge the 48V bank, a positive current can only be that glitch.
    _i48, _mpi = result.get('current'), result.get('mp_dc_current')
    _pv = sum(p for p in (result.get('mppt_pv_power'), result.get('mppt_bimini_pv_power')) if isinstance(p, (int, float)))
    if (isinstance(_i48, (int, float)) and isinstance(_mpi, (int, float)) and _i48 > 0 and _mpi < -2
            and not result.get('grid') and _pv < 20):
        result['current'] = -_i48
        if isinstance(result.get('voltage'), (int, float)):
            result['power'] = round(result['voltage'] * -_i48, 1)
        result['current_sign_fixed'] = True
        if isinstance(result.get('soc'), (int, float)) and _i48 >= 0.5:   # redo the 48V time to go above
            result['time_to_go'] = round(result['soc'] / 100 * BANK48_AH / _i48 * 60)
            result['ttg_mode'] = 'discharge'
    # ─── end 48V current sign guard ──────────────────────────────────────────

    # Stash raw records for diagnostics endpoint
    result['_raw_codes'] = [
        {'code': r.get('code'), 'desc': r.get('description', ''), 'val': r.get('formattedValue', '')}
        for r in data.get('records', [])
    ]

    return result

@app.route('/api/sensor')
def sensor():
    return _bme_mqtt_sensor()

# ─── BME680 last-seen ───────────────────────────────────────────────────────
# /api/sensor only reports readings from the last hour, so a sensor that has
# dropped off just shows "--". This says when the BME680 last reported so the
# Overview/Weather cards can show "offline, last reading ...".
@app.route('/api/sensor/last_seen')
def sensor_last_seen():
    return _bme_mqtt_last_seen()
# ─── end BME680 last-seen ───────────────────────────────────────────────────

# ─── BME680 via MQTT (2026-11-12; InfluxDB Cloud code removed 2026-11-13) ───
# The BME680 board publishes to the Pi's mosquitto (boat/env/bme680/<field>,
# firmware ~/bme680_mqtt). mqtt_logger.py stores those topics in mqtt_readings
# like everything else, so live values come from mqtt_state and history from
# MariaDB. Backs /api/sensor, /api/sensor/last_seen and /api/trend.
BME_TOPIC = 'boat/env/bme680/'
BME_FIELDS = ['temp_f', 'humidity', 'pressure', 'iaq', 'co2_ppm', 'voc_ppm']
BME_LIVE_MAX_AGE_S = 3600   # readings older than 1 h count as gone

def _bme_mqtt_live():
    """{field: (value, aware datetime)} for boat/env/bme680/* currently in mqtt_state."""
    out = {}
    with mqtt_lock:
        items = [(t, dict(v)) for t, v in mqtt_state['topics'].items() if t.startswith(BME_TOPIC)]
    for topic, v in items:
        try:
            out[topic[len(BME_TOPIC):]] = (float(v['value']), datetime.fromisoformat(v['time']))
        except (ValueError, KeyError, TypeError):
            continue
    return out

def _bme_mqtt_sensor():
    now = datetime.now(timezone.utc)
    live = _bme_mqtt_live()
    data = {}
    for field in BME_FIELDS:
        if field in live and (now - live[field][1]).total_seconds() <= BME_LIVE_MAX_AGE_S:
            data[field] = round(live[field][0], 2)
    # 3 h barometric tendency, same 1 h window centred on -3 h as before
    if 'pressure' in data:
        try:
            conn = get_boat_db()
            cur = conn.cursor()
            cur.execute("""
                SELECT r.value FROM mqtt_readings r JOIN mqtt_topics t ON t.id = r.topic_id
                WHERE t.topic = %s AND r.ts >= %s AND r.ts < %s
                ORDER BY r.ts LIMIT 1
            """, (BME_TOPIC + 'pressure', datetime.now() - timedelta(hours=3, minutes=30),
                  datetime.now() - timedelta(hours=2, minutes=30)))
            row = cur.fetchone()
            conn.close()
            if row:
                delta = data['pressure'] - float(row[0])
                data['pressure_delta_3h'] = round(delta, 2)
                data['pressure_trend'] = 'rising' if delta > 1.0 else 'falling' if delta < -1.0 else 'steady'
        except Exception:
            pass
    return jsonify(data)

def _bme_mqtt_last_seen():
    live = _bme_mqtt_live()
    last = live['temp_f'][1] if 'temp_f' in live else None
    if last is None:   # nothing since the dashboard started: ask the database
        try:
            conn = get_boat_db()
            cur = conn.cursor()
            cur.execute("""
                SELECT MAX(r.ts) FROM mqtt_readings r JOIN mqtt_topics t ON t.id = r.topic_id
                WHERE t.topic = %s
            """, (BME_TOPIC + 'temp_f',))
            row = cur.fetchone()
            conn.close()
            if row and row[0]:
                last = row[0].astimezone()   # logger stores naive local time
        except Exception as e:
            return jsonify({'last_seen': None, 'error': str(e)})
    if last is None:
        return jsonify({'last_seen': None})
    return jsonify({'last_seen': last.isoformat(),
                    'age_s': round(time.time() - last.timestamp())})

def _bme_mqtt_trend(field, range_val):
    if field not in BME_FIELDS + ['temp_c', 'gas_kohm', 'iaq_accuracy']:
        return jsonify({'times': [], 'values': [], 'error': 'unknown field'})
    bucket = TREND_RANGE_BUCKET.get(range_val, 30)
    start_dt = datetime.now() - timedelta(seconds=TREND_RANGE_SECONDS.get(range_val, 3600))
    try:
        conn = get_boat_db()
        series = query_bucketed_series(conn.cursor(), BME_TOPIC + field, start_dt, bucket)
        conn.close()
    except Exception as e:
        return jsonify({'times': [], 'values': [], 'error': str(e)})
    keys = sorted(series.keys())
    return jsonify({'times': [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys],
                    'values': [round(series[k], 2) for k in keys]})
# ─── end BME680 via MQTT ────────────────────────────────────

@app.route('/api/victron')
def victron():
    data = get_vrm_data()
    # Don't send raw codes to the main dashboard
    data.pop('_raw_codes', None)
    return jsonify(data)

@app.route('/api/victron/diagnostics')
def victron_diagnostics():
    """Returns all available VRM attribute codes — useful for discovery"""
    data = get_vrm_data(force_cloud=True)   # Cerbo local: this list is VRM's own codes
    return jsonify(data.get('_raw_codes', []))

@app.route('/api/victron/history')
def victron_history():
    """
    Fetches time-series data for a VRM attribute from the Graph widget endpoint.
    Query params:
      code  - VRM attribute code (e.g. 'bs' for SOC, 'bv' for voltage)
      range - 1h | 6h | 24h | 7d | 30d
    """
    s = get_secrets()
    code = request.args.get('code', 'bs')
    range_val = request.args.get('range', '1h')
    # 'CODE@INSTANCE' picks one battery monitor (they all share codes like SOC/V/I)
    code, _, vrm_instance = code.partition('@')

    range_seconds = {
        '10m': 600,
        '1h':  3600,
        '6h':  21600,
        '24h': 86400,
        '7d':  604800,
        '30d': 2592000,
    }
    seconds = range_seconds.get(range_val, 3600)

    now = int(datetime.now(timezone.utc).timestamp())
    start = now - seconds

    try:
        res = requests.get(
            f"https://vrmapi.victronenergy.com/v2/installations/{s['VRM_INSTALL_ID']}/widgets/Graph",
            headers={'x-authorization': f"Token {s['VRM_TOKEN']}"},
            params={
                'attributeCodes[]': code,
                'start': start,
                'end': now,
                'type': 'custom',
                **({'instance': int(vrm_instance)} if vrm_instance.isdigit() else {}),
            },
            timeout=15
        )
        data = res.json()

        if not data.get('success'):
            return jsonify({'times': [], 'values': [], 'error': 'VRM API error'})

        # VRM's Graph widget nests the actual [[timestamp, value], ...] list
        # two levels deep -- records -> some category key (observed: "data",
        # not the attribute code) -> a stringified instance id -> the point
        # list -- rather than the flat records->{code: [...]} shape this was
        # originally written against. That flat assumption meant
        # `isinstance(val, list)` never matched (val was always a dict one
        # level too shallow), so this silently returned empty for every
        # request regardless of whether VRM actually had data. Recursing to
        # find the first real point list sidesteps needing to know the exact
        # intermediate key names, which appear to vary by installation/code.
        def _first_point_series(obj):
            if isinstance(obj, list):
                return obj if obj and isinstance(obj[0], list) else None
            if isinstance(obj, dict):
                for v in obj.values():
                    found = _first_point_series(v)
                    if found is not None:
                        return found
            return None

        series = _first_point_series(data.get('records', {}))
        if not series:
            return jsonify({'times': [], 'values': []})

        times = []
        values = []
        for point in series:
            if len(point) >= 2 and point[1] is not None:
                # Also seconds, not milliseconds, despite the original ts_ms
                # name -- verified against a live response (a timestamp that
                # decoded to the correct current date only as whole seconds).
                dt = datetime.fromtimestamp(point[0], tz=timezone.utc)
                times.append(dt.isoformat())
                values.append(float(point[1]))

        return jsonify({'times': times, 'values': values})

    except Exception as e:
        return jsonify({'times': [], 'values': [], 'error': str(e)})

@app.route('/api/trend')
def trend():
    return _bme_mqtt_trend(request.args.get('field', 'temp_f'), request.args.get('range', '1h'))

@app.route('/api/mqtt/topics')
def mqtt_topics():
    with mqtt_lock:
        topics = dict(mqtt_state['topics'])
    return jsonify({
        'connected': mqtt_state['connected'],
        'count': len(topics),
        'message_count': mqtt_state['message_count'],
        'topics': topics,
    })

# ─── Garmin GHP 12 autopilot control (siloed addition 2026-11-12) ───────────
# Replaces the old autopilot_simulator.py MQTT stand-in. Sends the same
# proprietary PGN 61184 frames the GHC 20 sends (decoded 2026-11-11 and used by
# ~/ap_wheel_cycle.py): to the GHP 12 CCU at N2K address 1, from 0xF9 (the
# address the bridge and Boat Radio already use; the pilot accepts it).
# Mode comes back from the pilot's own status (Garmin 0x04d8 byte 58), which
# n2k_mqtt_bridge.py publishes as boat/nav/autopilot/mode about once a second;
# every command is checked against it. Safety rules:
#   - Standby is always allowed and sent twice.
#   - Engage needs {"confirm": true} (the page asks first) and a live pilot.
#   - +/-1 and +/-10 only while the pilot reports Engaged; +/-10 = ten 1 deg presses.
#   - one command at a time.
# To back out: delete this block and the marked "Autopilot control" JS block.
AP_CAN_IF = 'can0'
AP_PILOT_ADDR = 1
AP_SRC_ADDR = 0xF9
_AP_HDR = bytes.fromhex('e598da040404')
AP_FRAMES = {
    'engage':  [_AP_HDR + b'\x20\x05'],
    'standby': [_AP_HDR + b'\x20\x04', bytes.fromhex('e598230504040000')],
    'plus':    [_AP_HDR + b'\x29\x00', _AP_HDR + b'\x38\x01', _AP_HDR + b'\x20\x0e'],
    'minus':   [_AP_HDR + b'\x29\x01', _AP_HDR + b'\x38\x01', _AP_HDR + b'\x20\x0e'],
}
AP_MODE_FRESH_S = 15          # pilot status older than this = pilot not on the bus
AP_CONFIRM_TIMEOUT_S = 8      # status can come as slowly as every ~2 s
AP_PRESS_GAP_S = 0.12
AP_COURSE_DELTAS = {-10, -1, 1, 10}
_ap_lock = threading.Lock()

def _ap_mode():
    """(mode, age_s, time) from the bridge's boat/nav/autopilot/mode topic."""
    with mqtt_lock:
        rec = mqtt_state['topics'].get('boat/nav/autopilot/mode')
    if not rec:
        return None, None, None
    try:
        t = datetime.fromisoformat(rec['time']).timestamp()
    except (KeyError, ValueError):
        return None, None, None
    return rec.get('value'), time.time() - t, t

def _ap_send(frames):
    can_id = (7 << 26) | (0xEF << 16) | (AP_PILOT_ADDR << 8) | AP_SRC_ADDR | 0x80000000
    with socket.socket(socket.AF_CAN, socket.SOCK_RAW, socket.CAN_RAW) as sk:
        sk.bind((AP_CAN_IF,))
        for payload in frames:
            sk.send(struct.pack('=IB3x8s', can_id, 8, payload))
            time.sleep(0.002)

def _ap_wait_mode(want, since):
    deadline = time.time() + AP_CONFIRM_TIMEOUT_S
    while time.time() < deadline:
        mode, _, t = _ap_mode()
        if t is not None and t > since and mode == want:
            return True
        time.sleep(0.2)
    return False

@app.route('/api/autopilot/status')
def autopilot_status():
    mode, age, _ = _ap_mode()
    return jsonify({'mode': mode, 'age_s': round(age, 1) if age is not None else None,
                    'online': age is not None and age < AP_MODE_FRESH_S})

@app.route('/api/autopilot/control', methods=['POST'])
def autopilot_control():
    data = request.get_json(silent=True) or {}
    mode = data.get('mode')
    if mode not in ('engage', 'standby'):
        return jsonify({'error': 'mode must be engage or standby'}), 400
    cur, age, _ = _ap_mode()
    if mode == 'engage':
        if data.get('confirm') is not True:
            return jsonify({'error': 'engage needs confirmation'}), 400
        if age is None or age > AP_MODE_FRESH_S:
            return jsonify({'error': 'autopilot not heard on the NMEA 2000 bus'}), 503
    if not _ap_lock.acquire(blocking=False):
        return jsonify({'error': 'another autopilot command is in progress'}), 409
    try:
        since = time.time()
        _ap_send(AP_FRAMES[mode])
        if mode == 'standby':
            time.sleep(0.3)
            _ap_send(AP_FRAMES['standby'])
        want = 'Engaged' if mode == 'engage' else 'Standby'
        if not _ap_wait_mode(want, since):
            return jsonify({'error': f'sent, but the pilot did not report {want}', 'mode': _ap_mode()[0]}), 504
        return jsonify({'status': 'ok', 'mode': want})
    except OSError as e:
        return jsonify({'error': f'CAN bus: {e}'}), 503
    finally:
        _ap_lock.release()

@app.route('/api/autopilot/course_change', methods=['POST'])
def autopilot_course_change():
    data = request.get_json(silent=True) or {}
    try:
        delta = int(data.get('delta'))
    except (TypeError, ValueError):
        return jsonify({'error': 'delta must be an integer'}), 400
    if delta not in AP_COURSE_DELTAS:
        return jsonify({'error': f'delta must be one of {sorted(AP_COURSE_DELTAS)}'}), 400
    cur, age, _ = _ap_mode()
    if cur != 'Engaged' or age is None or age > AP_MODE_FRESH_S:
        return jsonify({'error': 'autopilot is not engaged'}), 409
    if not _ap_lock.acquire(blocking=False):
        return jsonify({'error': 'another autopilot command is in progress'}), 409
    try:
        frames = AP_FRAMES['plus' if delta > 0 else 'minus']
        for i in range(abs(delta)):
            if i and _ap_mode()[0] != 'Engaged':      # pilot dropped out mid-way: stop pressing
                return jsonify({'error': f'pilot left Engaged after {i} presses'}), 409
            _ap_send(frames)
            time.sleep(AP_PRESS_GAP_S)
        return jsonify({'status': 'ok', 'delta': delta})
    except OSError as e:
        return jsonify({'error': f'CAN bus: {e}'}), 503
    finally:
        _ap_lock.release()
# ─── end Garmin GHP 12 autopilot control ────────────────────────────────────

WATERMAKER_MODES = {'start', 'stop', 'flush', 'auto', 'manual', 'reset'}  # 'reset' clears an active fault -- the device won't accept other manual commands until it's sent
WATERMAKER_DEVICES = {'pump', 'boost_pump', 'divert', 'flush'}
# The rest of the hardware-protection faults (HP current) can still only be
# overridden by going into full manual mode.
WATERMAKER_BYPASSABLE_FAULTS = {'product_sensor', 'postfilter', 'tank_level', 'hp_pressure_low', 'feed_starvation'}

@app.route('/api/watermaker/control', methods=['POST'])
def watermaker_control():
    data = request.get_json(silent=True) or {}
    mode = data.get('mode')
    if mode not in WATERMAKER_MODES:
        return jsonify({'error': f'mode must be one of {sorted(WATERMAKER_MODES)}'}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/watermaker/cmd/mode', mode)
    return jsonify({'status': 'sent', 'topic': 'boat/watermaker/cmd/mode', 'mode': mode})

@app.route('/api/watermaker/device', methods=['POST'])
def watermaker_device():
    data = request.get_json(silent=True) or {}
    device = data.get('device')
    state = data.get('state')
    if device not in WATERMAKER_DEVICES:
        return jsonify({'error': f'device must be one of {sorted(WATERMAKER_DEVICES)}'}), 400
    if str(state) not in ('0', '1'):
        return jsonify({'error': 'state must be 0 or 1'}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    payload = str(state)
    topic = f'boat/watermaker/cmd/{device}'
    mqtt_client.publish(topic, payload)
    return jsonify({'status': 'sent', 'topic': topic, 'state': payload})

@app.route('/api/watermaker/pump_speed', methods=['POST'])
def watermaker_pump_speed():
    data = request.get_json(silent=True) or {}
    try:
        speed = int(data.get('speed'))
    except (TypeError, ValueError):
        return jsonify({'error': 'speed must be an integer 0-100'}), 400
    if not (0 <= speed <= 100):
        return jsonify({'error': 'speed must be between 0 and 100'}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/watermaker/cmd/pump_speed', str(speed))
    return jsonify({'status': 'sent', 'topic': 'boat/watermaker/cmd/pump_speed', 'speed': speed})

@app.route('/api/watermaker/fault_bypass', methods=['POST'])
def watermaker_fault_bypass():
    data = request.get_json(silent=True) or {}
    fault = data.get('fault')
    state = data.get('state')
    if fault not in WATERMAKER_BYPASSABLE_FAULTS:
        return jsonify({'error': f'fault must be one of {sorted(WATERMAKER_BYPASSABLE_FAULTS)}'}), 400
    if str(state) not in ('0', '1'):
        return jsonify({'error': 'state must be 0 or 1'}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    payload = f'{fault}:{state}'
    mqtt_client.publish('boat/watermaker/cmd/fault_bypass', payload)
    return jsonify({'status': 'sent', 'topic': 'boat/watermaker/cmd/fault_bypass', 'payload': payload})

@app.route('/api/watermaker/production_reset', methods=['POST'])
def watermaker_production_reset():
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/watermaker/cmd/production_reset', '1')
    return jsonify({'status': 'sent', 'topic': 'boat/watermaker/cmd/production_reset', 'payload': '1'})

# ─── Smart relay (boat/power/relay1) ───────────────────────────────────────────
# Command payloads ('1' for on, 'o' for off) match this relay's firmware exactly
# as given. Status is read by the frontend from boat/power/relay1/0/get (value
# '0'/'1') — confirmed live on the broker, a different topic and vocabulary
# than the /set command side.
@app.route('/api/relay/set', methods=['POST'])
def relay_set():
    data = request.get_json(silent=True) or {}
    state = data.get('state')
    if state not in ('on', 'off'):
        return jsonify({'error': "state must be 'on' or 'off'"}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    payload = '1' if state == 'on' else 'o'
    topic = 'boat/power/relay1/0/set'
    mqtt_client.publish(topic, payload)
    return jsonify({'status': 'sent', 'topic': topic, 'state': state, 'payload': payload})

@app.route('/api/relay/query', methods=['POST'])
def relay_query():
    # boat/power/relay1/0/get isn't retained, so a dashboard that just loaded
    # has no way to know current state until something happens to trigger a
    # fresh publish. Confirmed live: publishing an empty payload to that same
    # /get topic (not /set — never touches the command side) makes the device
    # report its real status right back on it.
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/power/relay1/0/get', payload=None)
    return jsonify({'status': 'queried', 'topic': 'boat/power/relay1/0/get'})

# ─── Engine compartment fan control (boat/engine/fan) ──────────────────────────
# Setpoint/timeout topics are both the status and the config channel — this
# device reads back its own accepted value on the same topic it's set on
# (confirmed live: relay/command already echoes 'AUTO' after being set).
@app.route('/api/engine_fan/command', methods=['POST'])
def engine_fan_command():
    data = request.get_json(silent=True) or {}
    command = data.get('command')
    if command not in ('AUTO', 'MANUAL_ON', 'MANUAL_OFF'):
        return jsonify({'error': "command must be 'AUTO', 'MANUAL_ON', or 'MANUAL_OFF'"}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/engine/fan/relay/command', command)
    return jsonify({'status': 'sent', 'topic': 'boat/engine/fan/relay/command', 'command': command})

@app.route('/api/engine_fan/setpoints', methods=['POST'])
def engine_fan_setpoints():
    data = request.get_json(silent=True) or {}
    try:
        on_f = float(data.get('on_f'))
        off_f = float(data.get('off_f'))
    except (TypeError, ValueError):
        return jsonify({'error': 'on_f and off_f must be numbers'}), 400
    if off_f >= on_f:
        return jsonify({'error': 'off_f must be less than on_f'}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/engine/fan/setpoint/on', str(on_f))
    mqtt_client.publish('boat/engine/fan/setpoint/off', str(off_f))
    return jsonify({'status': 'sent', 'on_f': on_f, 'off_f': off_f})

@app.route('/api/engine_fan/timeout', methods=['POST'])
def engine_fan_timeout():
    data = request.get_json(silent=True) or {}
    try:
        minutes = int(data.get('minutes'))
    except (TypeError, ValueError):
        return jsonify({'error': 'minutes must be an integer'}), 400
    if minutes < 0:
        return jsonify({'error': 'minutes must be 0 or positive'}), 400
    if not mqtt_client or not mqtt_state['connected']:
        return jsonify({'error': 'MQTT broker not connected'}), 503
    mqtt_client.publish('boat/engine/fan/manual/timeout', str(minutes))
    return jsonify({'status': 'sent', 'minutes': minutes})

# ─── Watermaker trend history (reads from the existing MariaDB MQTT logger) ────
# boat_monitoring.mqtt_readings is populated by a pre-existing logger service —
# this dashboard only reads from it, it does not write.
WATERMAKER_METRIC_TOPICS = {
    'membrane':   'boat/watermaker/pressure/hp',
    'feed':       'boat/watermaker/pressure/postfilter',
    'flow':       'boat/watermaker/flow/rate',          # mL/min, converted to gph below
    'feed_rate':  'boat/watermaker/flow/feed_rate',     # same units as flow/rate -- converted to gph below
    'cond':       'boat/watermaker/flow/conductivity_comp',
    'pump_speed': 'boat/watermaker/pump/speed_pct',  # pump/rpm has no sensor installed and always reads 0 -- speed_pct (commanded duty) is what's real
    'current':    'boat/watermaker/pump/current',
    'efficiency': 'boat/watermaker/efficiency',
    'tank':       'boat/watermaker/tank/level',
    'product_temp': 'boat/watermaker/flow/temperature',  # same Digmesa flow sensor as flow/rate, reports product water temp
}
TREND_RANGE_SECONDS = {'10m': 600, '1h': 3600, '6h': 21600, '24h': 86400, '7d': 604800, '30d': 2592000}
TREND_RANGE_BUCKET = {'10m': 5, '1h': 30, '6h': 120, '24h': 600, '7d': 3600, '30d': 14400}

def get_boat_db():
    s = get_secrets()
    return mysql.connector.connect(
        host='localhost', user='mikemc', password=s.get('DB_PASS', ''),
        database='boat_monitoring', connection_timeout=5,
    )

# ─── Trend rollup read path (siloed addition) ──────────────────────────────
# Wide trend ranges (6h/24h/7d/30d) used to AVG() raw mqtt_readings per topic;
# one topic's rows are scattered across the whole table (every row a random page
# read), so 24h took ~6s, 7d ~30s and 30d minutes. mqtt_rollup.py keeps
# mqtt_readings_1m (n/sum per topic per minute); a whole-minute bucket's average
# is exactly SUM(sum_value)/SUM(n). The rollup only covers *closed* minutes, so
# the not-yet-rolled-up tail is read raw and combined. Anything the rollup can't
# answer completely (table missing, range starts before its coverage, non-numeric
# topic) returns None and the caller falls back to the original raw query.
ROLLUP_MIN_BUCKET_SECONDS = 120   # the 10m (5s) and 1h (30s) ranges are finer than a 1-minute rollup

def _query_bucketed_from_rollup(cursor, topic_id, start_dt, bucket_seconds):
    try:
        cursor.execute("SELECT covered_from, covered_to FROM mqtt_rollup_state WHERE id = 1")
        state = cursor.fetchone()
        if not state:
            return None
        covered_from, covered_to = state
        start_minute = start_dt.replace(second=0, microsecond=0)
        if covered_from > start_minute:
            return None
        cursor.execute("SELECT data_type FROM mqtt_topics WHERE id = %s", (topic_id,))
        dt_row = cursor.fetchone()
        if not dt_row or dt_row[0] not in ('int', 'float'):
            return None
        cursor.execute("""
            SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(t)/%s)*%s) AS bucket_ts, SUM(s)/SUM(n) AS avg_value
            FROM (
                SELECT minute_ts AS t, sum_value AS s, n FROM mqtt_readings_1m
                WHERE topic_id = %s AND minute_ts >= %s AND minute_ts < %s
                UNION ALL
                SELECT ts, CAST(value AS DECIMAL(20,4)), 1 FROM mqtt_readings
                WHERE topic_id = %s AND ts >= %s
            ) u
            GROUP BY bucket_ts
            ORDER BY bucket_ts
        """, (bucket_seconds, bucket_seconds, topic_id, start_minute, covered_to,
              # Raw tail never starts before the requested range: with a stale
              # rollup (timer not running) covered_to can be days old, and
              # reading raw from there returned days of extra points.
              topic_id, max(covered_to, start_minute)))
        return {r[0]: float(r[1]) for r in cursor.fetchall() if r[1] is not None}
    except mysql.connector.Error:
        return None
# ─── end trend rollup siloed addition ───────────────────────────────────────

def query_bucketed_series(cursor, topic, start_dt, bucket_seconds):
    cursor.execute("SELECT id FROM mqtt_topics WHERE topic = %s", (topic,))
    row = cursor.fetchone()
    if not row:
        return {}
    topic_id = row[0]
    if bucket_seconds >= ROLLUP_MIN_BUCKET_SECONDS and bucket_seconds % 60 == 0:
        rolled = _query_bucketed_from_rollup(cursor, topic_id, start_dt, bucket_seconds)
        if rolled is not None:
            return rolled
    cursor.execute("""
        SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(ts)/%s)*%s) AS bucket_ts,
               AVG(CAST(value AS DECIMAL(20,4))) AS avg_value
        FROM mqtt_readings
        WHERE topic_id = %s AND ts >= %s
        GROUP BY bucket_ts
        ORDER BY bucket_ts
    """, (bucket_seconds, bucket_seconds, topic_id, start_dt))
    return {r[0]: float(r[1]) for r in cursor.fetchall() if r[1] is not None}

def query_watermaker_metric(cur, metric, start_dt, bucket):
    """Returns {times: [...], values: [...]} for one watermaker metric (or an error)."""
    if metric == 'filterdp':
        pre = query_bucketed_series(cur, 'boat/watermaker/pressure/prefilter', start_dt, bucket)
        post = query_bucketed_series(cur, 'boat/watermaker/pressure/postfilter', start_dt, bucket)
        keys = sorted(set(pre.keys()) & set(post.keys()))
        times = [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys]
        values = [round(pre[k] - post[k], 2) for k in keys]
    else:
        series = query_bucketed_series(cur, WATERMAKER_METRIC_TOPICS[metric], start_dt, bucket)
        keys = sorted(series.keys())
        times = [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys]
        values = [round(series[k], 2) for k in keys]
        if metric in ('flow', 'feed_rate'):
            values = [round(v * 60 / 3785.411784, 2) for v in values]  # mL/min -> gph
    return {'times': times, 'values': values}

@app.route('/api/watermaker/history')
def watermaker_history():
    # 'metrics' (comma-separated, for multi-pen trending) takes priority; 'metric'
    # (singular) is kept for older callers and just becomes a one-item list.
    metrics_param = request.args.get('metrics') or request.args.get('metric', 'membrane')
    metrics = [m.strip() for m in metrics_param.split(',') if m.strip()]
    range_val = request.args.get('range', '1h')

    bucket = TREND_RANGE_BUCKET.get(range_val, 30)
    seconds = TREND_RANGE_SECONDS.get(range_val, 3600)
    start_dt = datetime.now() - timedelta(seconds=seconds)  # mqtt_readings.ts is local time, not UTC

    series = {}
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        for metric in metrics:
            if metric != 'filterdp' and metric not in WATERMAKER_METRIC_TOPICS:
                series[metric] = {'times': [], 'values': [], 'error': 'unknown metric'}
                continue
            series[metric] = query_watermaker_metric(cur, metric, start_dt, bucket)
        conn.close()
    except Exception as e:
        for metric in metrics:
            series.setdefault(metric, {'times': [], 'values': [], 'error': str(e)})

    return jsonify({'series': series})

@app.route('/api/wind/history')
def wind_history():
    """Single-metric trend for the Weather tab's True Wind Speed chart --
    same bucketed-average approach as watermaker/system history above, just
    one topic. boat/nav/wind/speed gets logged into mqtt_readings for free
    by mqtt_logger.py's blanket boat/# subscription, same as everything
    else, so no new logging setup needed for this to work."""
    range_val = request.args.get('range', '1h')
    bucket = TREND_RANGE_BUCKET.get(range_val, 30)
    seconds = TREND_RANGE_SECONDS.get(range_val, 3600)
    start_dt = datetime.now() - timedelta(seconds=seconds)

    try:
        conn = get_boat_db()
        cur = conn.cursor()
        series = query_bucketed_series(cur, 'boat/nav/wind/speed', start_dt, bucket)
        conn.close()
        keys = sorted(series.keys())
        return jsonify({
            'times': [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys],
            'values': [round(series[k], 2) for k in keys],
        })
    except Exception as e:
        return jsonify({'times': [], 'values': [], 'error': str(e)})

@app.route('/api/wind/direction_history')
def wind_direction_history():
    """Recent apparent wind + SOG, aligned by time bucket, for the Weather
    tab's compass shading to rebuild itself from whenever that tab is opened
    -- not just picking up where an in-memory buffer left off. True wind
    angle is a client-side-derived quantity (from AWS/AWA/SOG together,
    see trueWindFromApparent() in the frontend), never logged directly, so
    there's no single topic to query the way /api/wind/history does for
    speed -- the frontend recomputes TWA per sample from these three series
    once it has them. Fixed 10-minute window/5s bucket, matching the
    shading's own rolling window (WIND_HISTORY_WINDOW_MS in the frontend);
    intersecting all three series' bucket keys so a sample only comes back
    where every input actually exists, rather than computing a bogus TWA
    against a missing SOG defaulting to something wrong."""
    seconds, bucket = 600, 5
    start_dt = datetime.now() - timedelta(seconds=seconds)

    try:
        conn = get_boat_db()
        cur = conn.cursor()
        aws_series = query_bucketed_series(cur, 'boat/nav/wind/speed', start_dt, bucket)
        awa_series = query_bucketed_series(cur, 'boat/nav/wind/angle', start_dt, bucket)
        sog_series = query_bucketed_series(cur, 'boat/nav/gps/sog', start_dt, bucket)
        conn.close()
        keys = sorted(set(aws_series) & set(awa_series) & set(sog_series))
        return jsonify({
            'times': [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys],
            'aws': [round(aws_series[k], 2) for k in keys],
            'awa': [round(awa_series[k], 1) for k in keys],
            'sog': [round(sog_series[k], 2) for k in keys],
        })
    except Exception as e:
        return jsonify({'times': [], 'aws': [], 'awa': [], 'sog': [], 'error': str(e)})

# ─── Tanks (Overview tab trend modal) ───────────────────────────────────────
# Same multi-pen bucketed-average approach as watermaker/system health above.
# boat/nav/tanks/<name>/level gets logged into mqtt_readings for free by
# mqtt_logger.py's blanket boat/# subscription -- published by
# n2k_mqtt_bridge.py's handle_fluid_level() once real senders are wired, or
# tank_simulator.py's dev stand-in until then.
TANK_METRIC_TOPICS = {
    'fresh_1': 'boat/nav/tanks/fresh_1/level',
    'fresh_2': 'boat/nav/tanks/fresh_2/level',
    'diesel':  'boat/nav/tanks/diesel/level',
    'black':   'boat/nav/tanks/black/level',
}

@app.route('/api/tanks/history')
def tanks_history():
    metrics_param = request.args.get('metrics') or request.args.get('metric', 'fresh_1')
    metrics = [m.strip() for m in metrics_param.split(',') if m.strip()]
    range_val = request.args.get('range', '1h')

    bucket = TREND_RANGE_BUCKET.get(range_val, 30)
    seconds = TREND_RANGE_SECONDS.get(range_val, 3600)
    start_dt = datetime.now() - timedelta(seconds=seconds)

    series = {}
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        for metric in metrics:
            if metric not in TANK_METRIC_TOPICS:
                series[metric] = {'times': [], 'values': [], 'error': 'unknown metric'}
                continue
            s = query_bucketed_series(cur, TANK_METRIC_TOPICS[metric], start_dt, bucket)
            keys = sorted(s.keys())
            series[metric] = {
                'times': [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys],
                'values': [round(s[k], 2) for k in keys],
            }
        conn.close()
    except Exception as e:
        for metric in metrics:
            series.setdefault(metric, {'times': [], 'values': [], 'error': str(e)})

    return jsonify({'series': series})

# ─── Engine compartment (Engine tab trend modal) ────────────────────────────
# Same multi-pen bucketed-average approach as tanks/watermaker above.
# boat/engine/fan/temp and /humidity are the BME680-backed compartment
# readings that already drive the live cards on the Engine tab -- logged into
# mqtt_readings for free by mqtt_logger.py's blanket boat/# subscription, same
# as everything else. Engine Telemetry (RPM/oil/coolant/etc.) isn't wired to
# real hardware yet (see the Engine tab's own warning banner), so there's
# nothing to trend there until that's live.
ENGINE_METRIC_TOPICS = {
    'temp':     'boat/engine/fan/temp',
    'humidity': 'boat/engine/fan/humidity',
}

@app.route('/api/engine/history')
def engine_history():
    metrics_param = request.args.get('metrics') or request.args.get('metric', 'temp')
    metrics = [m.strip() for m in metrics_param.split(',') if m.strip()]
    range_val = request.args.get('range', '1h')

    bucket = TREND_RANGE_BUCKET.get(range_val, 30)
    seconds = TREND_RANGE_SECONDS.get(range_val, 3600)
    start_dt = datetime.now() - timedelta(seconds=seconds)

    series = {}
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        for metric in metrics:
            if metric not in ENGINE_METRIC_TOPICS:
                series[metric] = {'times': [], 'values': [], 'error': 'unknown metric'}
                continue
            s = query_bucketed_series(cur, ENGINE_METRIC_TOPICS[metric], start_dt, bucket)
            keys = sorted(s.keys())
            series[metric] = {
                'times': [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys],
                'values': [round(s[k], 2) for k in keys],
            }
        conn.close()
    except Exception as e:
        for metric in metrics:
            series.setdefault(metric, {'times': [], 'values': [], 'error': str(e)})

    return jsonify({'series': series})

# ─── Server health (Pi CPU/memory/disk/temp/WiFi, logged the same way as
# watermaker telemetry) ─────────────────────────────────────────────────────
# A background thread (system_health_loop, started below) samples the Pi
# itself and publishes to boat/system/* on the same MQTT broker everything
# else uses -- the existing mqtt_logger.py service already subscribes
# broadly to boat/#, so these get logged into MariaDB for free, and trend
# queries reuse the exact same bucketed-average approach as watermaker
# history above. No new dependency (no psutil) -- CPU/memory come from
# /proc, disk from shutil, temp from the Pi's thermal zone, WiFi from `iw`.
SYSTEM_METRIC_TOPICS = {
    'cpu':        'boat/system/cpu_percent',
    'mem':        'boat/system/mem_percent',
    'disk':       'boat/system/disk_percent',
    'temp':       'boat/system/cpu_temp_c',
    'wifi':       'boat/system/wifi_signal_dbm',
    'load1':      'boat/system/load1',
    'net_rx':     'boat/system/net_rx_kbps',
    'net_tx':     'boat/system/net_tx_kbps',
    'throttled':  'boat/system/throttled_active',
    'disk_io':    'boat/system/disk_io_kbps',
    'boot_disk':  'boat/system/boot_disk_percent',
}
SYSTEM_HEALTH_INTERVAL_S = 20

@app.route('/api/system/history')
def system_history():
    metrics_param = request.args.get('metrics') or request.args.get('metric', 'cpu')
    metrics = [m.strip() for m in metrics_param.split(',') if m.strip()]
    range_val = request.args.get('range', '1h')

    bucket = TREND_RANGE_BUCKET.get(range_val, 30)
    seconds = TREND_RANGE_SECONDS.get(range_val, 3600)
    start_dt = datetime.now() - timedelta(seconds=seconds)

    series = {}
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        for metric in metrics:
            if metric not in SYSTEM_METRIC_TOPICS:
                series[metric] = {'times': [], 'values': [], 'error': 'unknown metric'}
                continue
            s = query_bucketed_series(cur, SYSTEM_METRIC_TOPICS[metric], start_dt, bucket)
            keys = sorted(s.keys())
            series[metric] = {
                'times': [k.strftime('%Y-%m-%dT%H:%M:%S') for k in keys],
                'values': [round(s[k], 2) for k in keys],
            }
        conn.close()
    except Exception as e:
        for metric in metrics:
            series.setdefault(metric, {'times': [], 'values': [], 'error': str(e)})

    return jsonify({'series': series})

# A rare/mostly-constant status like throttle state doesn't suit a trend line --
# what's actually useful is "when did this last change", not a chart of a flag
# sampled every 20s. Reuses the same logged samples (no new storage), just
# collapses consecutive identical readings into change events via LAG().
# bilge_pump is the same idea applied to boat/nav/bilge/pump_on (0/1) -- "how
# often has it run" wants a list of on/off transitions, not a trend line of
# a flag either.
SYSTEM_EVENT_TOPICS = {
    'throttled': 'boat/system/throttled_detail',
    'bilge_pump': 'boat/nav/bilge/pump_on',
}

# ─── System events: incremental change cache (siloed addition) ──────────────
# /api/system/events used to run LAG() over a topic's *entire* history on every
# poll just to return the last few value changes. mqtt_readings is tens of
# millions of rows and each row is a random lookup, so one call took over a
# minute -- and since the System tab re-polls every 30s, calls overlapped and
# stacked up until MariaDB was saturated. Instead, keep the list of value
# changes per topic in memory: the first call folds the full history once,
# later calls only read rows newer than the last one already seen.
_SYSTEM_EVENTS_CACHE = {}          # topic_id -> entry dict (see _system_events_entry)
_SYSTEM_EVENTS_CACHE_GUARD = threading.Lock()
_SYSTEM_EVENTS_MIN_REFRESH_S = 5   # concurrent pollers within this window share one refresh
_SYSTEM_EVENTS_KEEP = 200          # endpoint caps limit at 100; keep headroom, bound memory
_SYSTEM_EVENTS_UNSET = object()

def _system_events_entry(topic_id):
    with _SYSTEM_EVENTS_CACHE_GUARD:
        entry = _SYSTEM_EVENTS_CACHE.get(topic_id)
        if entry is None:
            entry = _SYSTEM_EVENTS_CACHE[topic_id] = {
                'lock': threading.Lock(),
                'events': [],                          # [(ts, value)] oldest -> newest, value changes only
                'last_ts': None,                       # newest reading folded in so far
                'last_value': _SYSTEM_EVENTS_UNSET,
                'checked_at': 0.0,
            }
        return entry

def system_events_recent(topic_id, limit):
    """Newest-first [(ts, value)] of the most recent value changes for one topic."""
    entry = _system_events_entry(topic_id)
    # Blocking lock on purpose: a second poller arriving mid-refresh just waits
    # for the same result instead of launching a second query against the DB.
    with entry['lock']:
        if time.monotonic() - entry['checked_at'] >= _SYSTEM_EVENTS_MIN_REFRESH_S:
            conn = get_boat_db()
            try:
                cur = conn.cursor()
                if entry['last_ts'] is None:
                    cur.execute("SELECT ts, value FROM mqtt_readings WHERE topic_id = %s ORDER BY ts",
                                (topic_id,))
                else:
                    cur.execute("SELECT ts, value FROM mqtt_readings WHERE topic_id = %s AND ts > %s ORDER BY ts",
                                (topic_id, entry['last_ts']))
                while True:
                    rows = cur.fetchmany(5000)
                    if not rows:
                        break
                    for ts, value in rows:
                        if entry['last_value'] is _SYSTEM_EVENTS_UNSET or value != entry['last_value']:
                            entry['events'].append((ts, value))
                        entry['last_value'] = value
                        entry['last_ts'] = ts
                    del entry['events'][:-_SYSTEM_EVENTS_KEEP]
            finally:
                conn.close()
            entry['checked_at'] = time.monotonic()
        return list(reversed(entry['events'][-limit:]))
# ─── end system events siloed addition ──────────────────────────────────────

@app.route('/api/system/events')
def system_events():
    metric = request.args.get('metric', 'throttled')
    try:
        limit = min(int(request.args.get('limit', 15)), 100)
    except ValueError:
        limit = 15
    if metric not in SYSTEM_EVENT_TOPICS:
        return jsonify({'events': [], 'error': 'unknown metric'}), 400

    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT id FROM mqtt_topics WHERE topic = %s", (SYSTEM_EVENT_TOPICS[metric],))
        row = cur.fetchone()
        if not row:
            conn.close()
            return jsonify({'events': []})
        conn.close()
        events = [{'time': ts.strftime('%Y-%m-%dT%H:%M:%S'), 'value': value}
                  for ts, value in system_events_recent(row[0], limit)]
        return jsonify({'events': events})
    except Exception as e:
        return jsonify({'events': [], 'error': str(e)})

_prev_cpu_times = None  # (idle, total) from the last /proc/stat sample, for the CPU% delta below

def sample_cpu_percent():
    global _prev_cpu_times
    try:
        with open('/proc/stat') as f:
            fields = f.readline().split()[1:]  # first line: "cpu  <user> <nice> <system> <idle> <iowait> ..."
        values = [int(v) for v in fields]
        idle = values[3] + (values[4] if len(values) > 4 else 0)  # idle + iowait
        total = sum(values)
    except (OSError, ValueError, IndexError):
        return None
    prev = _prev_cpu_times
    _prev_cpu_times = (idle, total)
    if prev is None:
        return None  # need two samples to compute a delta -- nothing to report yet on the very first tick
    prev_idle, prev_total = prev
    d_total = total - prev_total
    if d_total <= 0:
        return None
    return round(100.0 * (1 - (idle - prev_idle) / d_total), 1)

def sample_mem_percent():
    try:
        info = {}
        with open('/proc/meminfo') as f:
            for line in f:
                k, v = line.split(':', 1)
                info[k.strip()] = int(v.strip().split()[0])  # kB
        total = info.get('MemTotal')
        available = info.get('MemAvailable')
        if not total or available is None:
            return None
        return round(100.0 * (total - available) / total, 1)
    except (OSError, ValueError):
        return None

def sample_disk_percent(path='/'):
    try:
        usage = shutil.disk_usage(path)
        return round(100.0 * usage.used / usage.total, 1)
    except OSError:
        return None

def sample_cpu_temp_c():
    try:
        with open('/sys/class/thermal/thermal_zone0/temp') as f:
            return round(int(f.read().strip()) / 1000.0, 1)
    except (OSError, ValueError):
        return None

def sample_wifi_signal_dbm():
    # wlan0 may simply not be the boat's active connection (this Pi mainly
    # runs on eth0) -- returning None here just means the trend chart shows
    # no data for that period, same as any other not-currently-available metric.
    try:
        state = subprocess.run(['ip', '-br', 'addr', 'show', 'wlan0'], capture_output=True, text=True, timeout=3)
        if 'UP' not in state.stdout:
            return None
        link = subprocess.run(['iw', 'dev', 'wlan0', 'link'], capture_output=True, text=True, timeout=3)
        for line in link.stdout.splitlines():
            line = line.strip()
            if line.startswith('signal:'):
                return float(line.split()[1])  # "signal: -58 dBm"
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        pass
    return None

def sample_bluetooth_active():
    try:
        result = subprocess.run(['systemctl', 'is-active', 'bluetooth'], capture_output=True, text=True, timeout=3)
        return result.stdout.strip() == 'active'
    except (OSError, subprocess.SubprocessError):
        return None  # not installed/managed by systemd on this Pi -- distinct from "installed but off"

def sample_load1():
    try:
        return round(os.getloadavg()[0], 2)
    except OSError:
        return None

# vcgencmd's throttled bitmask packs both "is this happening right now" (bits
# 0-3: under-voltage / arm freq capped / throttled / soft temp limit) and
# "has this happened since boot" (bits 16-19, same order) into one value --
# only the low nibble matters for a live health flag; a one-time boot-time
# brownout showing as "currently throttled" forever would just be noise.
THROTTLE_BITS = [
    (0, 'Under-voltage'),
    (1, 'Frequency capped'),
    (2, 'Throttled'),
    (3, 'Soft temp limit'),
]  # bit+16 is the same condition's "has this happened since boot" flag

def sample_throttled_raw():
    try:
        result = subprocess.run(['vcgencmd', 'get_throttled'], capture_output=True, text=True, timeout=3)
        return int(result.stdout.strip().split('=')[1], 16)
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return None  # not a Pi, or vcgencmd unavailable

def describe_throttled(value):
    """A bare OK/THROTTLED flag throws away exactly the detail that matters --
    which condition (under-voltage/freq cap/active throttle/soft temp limit)
    and whether it happened at some point since boot even if it's clear right
    now, which is a real event worth surfacing (e.g. an intermittent power
    sag) rather than silently clearing itself from view."""
    now = [label for bit, label in THROTTLE_BITS if value & (1 << bit)]
    past = [label for bit, label in THROTTLE_BITS if (value & (1 << (bit + 16))) and label not in now]
    if now:
        return ' + '.join(now)
    if past:
        return f"OK (past: {' + '.join(past)})"
    return 'OK'

_prev_net_bytes = None  # (rx, tx, timestamp) from the last sample, for the KB/s delta below

def sample_net_rates():
    try:
        with open('/sys/class/net/eth0/statistics/rx_bytes') as f:
            rx = int(f.read().strip())
        with open('/sys/class/net/eth0/statistics/tx_bytes') as f:
            tx = int(f.read().strip())
    except (OSError, ValueError):
        return None, None
    global _prev_net_bytes
    now = time.time()
    prev = _prev_net_bytes
    _prev_net_bytes = (rx, tx, now)
    if prev is None:
        return None, None  # need two samples to compute a rate -- nothing to report on the first tick
    prev_rx, prev_tx, prev_t = prev
    dt = now - prev_t
    if dt <= 0:
        return None, None
    return round((rx - prev_rx) / dt / 1024.0, 2), round((tx - prev_tx) / dt / 1024.0, 2)

def _root_disk_name():
    # Whole disk holding `/` (e.g. 'sdb' for /dev/sdb2). Looked up at startup
    # because USB drive letters can swap between boots.
    try:
        st = os.stat('/')
        dev = os.path.realpath('/sys/dev/block/%d:%d' % (os.major(st.st_dev), os.minor(st.st_dev)))
        if os.path.exists(os.path.join(dev, 'partition')):
            dev = os.path.dirname(dev)
        return os.path.basename(dev)
    except OSError:
        return 'sda'

DISK_DEVICE = _root_disk_name()
_prev_disk_sectors = None  # (read, write, timestamp) from the last sample, for the KB/s delta below

def sample_disk_io_kbps():
    try:
        with open('/proc/diskstats') as f:
            for line in f:
                fields = line.split()
                if fields[2] == DISK_DEVICE:
                    read_sectors, write_sectors = int(fields[5]), int(fields[9])
                    break
            else:
                return None
    except (OSError, ValueError, IndexError):
        return None
    global _prev_disk_sectors
    now = time.time()
    prev = _prev_disk_sectors
    _prev_disk_sectors = (read_sectors, write_sectors, now)
    if prev is None:
        return None  # need two samples to compute a rate -- nothing to report on the first tick
    prev_read, prev_write, prev_t = prev
    dt = now - prev_t
    if dt <= 0:
        return None
    # /proc/diskstats sectors are always 512 bytes regardless of the drive's
    # actual physical sector size -- combined read+write, same as net rates above.
    delta_sectors = (read_sectors - prev_read) + (write_sectors - prev_write)
    return round(delta_sectors * 512 / dt / 1024.0, 2)

def system_health_loop():
    while True:
        time.sleep(SYSTEM_HEALTH_INTERVAL_S)
        try:
            if not mqtt_client or not mqtt_state['connected']:
                continue
            rx_kbps, tx_kbps = sample_net_rates()
            readings = {
                'boat/system/cpu_percent':      sample_cpu_percent(),
                'boat/system/mem_percent':      sample_mem_percent(),
                'boat/system/disk_percent':     sample_disk_percent(),
                'boat/system/cpu_temp_c':       sample_cpu_temp_c(),
                'boat/system/wifi_signal_dbm':  sample_wifi_signal_dbm(),
                'boat/system/load1':            sample_load1(),
                'boat/system/net_rx_kbps':      rx_kbps,
                'boat/system/net_tx_kbps':      tx_kbps,
                'boat/system/disk_io_kbps':     sample_disk_io_kbps(),
                'boat/system/boot_disk_percent': sample_disk_percent('/boot/firmware'),
            }
            for topic, value in readings.items():
                if value is not None:
                    mqtt_client.publish(topic, str(value), retain=False)
            bt = sample_bluetooth_active()
            mqtt_client.publish('boat/system/bluetooth_active', '1' if bt else '0' if bt is not None else '', retain=False)
            throttled_raw = sample_throttled_raw()
            if throttled_raw is not None:
                mqtt_client.publish('boat/system/throttled_active', '1' if (throttled_raw & 0xF) else '0', retain=False)
                mqtt_client.publish('boat/system/throttled_detail', describe_throttled(throttled_raw), retain=False)
            else:
                mqtt_client.publish('boat/system/throttled_active', '', retain=False)
                mqtt_client.publish('boat/system/throttled_detail', '', retain=False)
        except Exception:
            pass  # a bad sample this tick shouldn't kill the loop -- just try again next interval

# ─── Anchor watch ────────────────────────────────────────────────────────────
# Anchor position/radius is persisted to a small JSON file (not a DB — this is
# a single current value, not a time series) so it survives page reloads,
# different devices, and API restarts while the boat is actually anchored.
ANCHOR_STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'anchor_state.json')
ANCHOR_STATE_LOCK = threading.Lock()

def load_anchor_state():
    with ANCHOR_STATE_LOCK:
        if os.path.exists(ANCHOR_STATE_FILE):
            with open(ANCHOR_STATE_FILE) as f:
                return json.load(f)
    return {'active': False, 'anchor_lat': None, 'anchor_lon': None, 'radius_m': 30,
            'dropped_at': None, 'depth_alarm_m': 1.8288}

def save_anchor_state(state):
    with ANCHOR_STATE_LOCK:
        with open(ANCHOR_STATE_FILE, 'w') as f:
            json.dump(state, f)

GPS_STALE_THRESHOLD_S = 30  # GPS publishes ~1/s — this is a generous margin before treating it as lost
# GPS startup grace (siloed addition 2026-12-09): right after this process starts
# it has no fix yet (MQTT/N2K bridge may be restarting too, e.g. needrestart after
# an apt upgrade), which used to fire 'GPS signal lost' at once. For the first
# GPS_STARTUP_GRACE_S, "no fix received yet" is not treated as lost; a fix that
# arrives and then goes stale still alerts as before. To back out: delete these
# lines and the two `and not _gps_startup_grace(...)` checks.
GPS_STARTUP_GRACE_S = 60
_GPS_PROCESS_START = time.time()

def _gps_startup_grace(age_s):
    return age_s is None and time.time() - _GPS_PROCESS_START < GPS_STARTUP_GRACE_S

def get_gps_age_s():
    """Seconds since the last GPS fix was received, or None if one has never been seen."""
    with mqtt_lock:
        lat_rec = mqtt_state['topics'].get('boat/nav/gps/latitude')
        lon_rec = mqtt_state['topics'].get('boat/nav/gps/longitude')
    if not lat_rec or not lon_rec:
        return None
    try:
        newest = min(datetime.fromisoformat(lat_rec['time']), datetime.fromisoformat(lon_rec['time']))
    except (KeyError, ValueError):
        return None
    return (datetime.now(timezone.utc) - newest).total_seconds()

def get_gps_position(max_age_s=None):
    with mqtt_lock:
        lat_rec = mqtt_state['topics'].get('boat/nav/gps/latitude')
        lon_rec = mqtt_state['topics'].get('boat/nav/gps/longitude')
    if not lat_rec or not lon_rec:
        return None
    if max_age_s is not None:
        age_s = get_gps_age_s()
        if age_s is None or age_s > max_age_s:
            return None  # stale — refuse to hand back a frozen position as if it were current
    return float(lat_rec['value']), float(lon_rec['value'])

# In-memory breadcrumb trail, recorded by the background monitor thread every
# ANCHOR_MONITOR_INTERVAL_S regardless of whether a browser tab is open, so the
# track doesn't skip straight from wherever it was when a tab was last closed
# to wherever the boat is now. Not persisted to disk — it's only meaningful
# for the current anchoring session, and gets cleared on drop/raise.
ANCHOR_TRAIL_MAX_POINTS = 5000  # ~7 hours of history at the 5s monitor interval
ANCHOR_TRAIL_LOCK = threading.Lock()
_anchor_trail = []

def clear_anchor_trail():
    with ANCHOR_TRAIL_LOCK:
        _anchor_trail.clear()

def record_anchor_trail_point(lat, lon):
    with ANCHOR_TRAIL_LOCK:
        _anchor_trail.append({'lat': lat, 'lon': lon, 't': datetime.now(timezone.utc).isoformat()})
        if len(_anchor_trail) > ANCHOR_TRAIL_MAX_POINTS:
            del _anchor_trail[:len(_anchor_trail) - ANCHOR_TRAIL_MAX_POINTS]

@app.route('/api/anchor/state')
def anchor_state():
    return jsonify(load_anchor_state())

@app.route('/api/anchor/trail')
def anchor_trail_route():
    with ANCHOR_TRAIL_LOCK:
        return jsonify(list(_anchor_trail))

# Recent slice of the anchor trail for the square nav-station display (siloed
# addition): last `minutes` (default 60), thinned to at most `max` points so a
# Pi Zero kiosk isn't pulling the whole ~7 h trail every poll.
@app.route('/api/anchor/trail_recent')
def anchor_trail_recent():
    minutes = max(1, min(request.args.get('minutes', 60, type=int), 600))
    max_pts = max(10, min(request.args.get('max', 360, type=int), 2000))
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
    with ANCHOR_TRAIL_LOCK:
        pts = [p for p in _anchor_trail if p['t'] >= cutoff]
    step = max(1, math.ceil(len(pts) / max_pts))
    out = pts[::step]
    if pts and out[-1] is not pts[-1]:
        out.append(pts[-1])
    return jsonify([[p['lat'], p['lon']] for p in out])

@app.route('/api/anchor/drop', methods=['POST'])
def anchor_drop():
    data = request.get_json(silent=True) or {}
    try:
        radius_m = float(data.get('radius_m', 30))
    except (TypeError, ValueError):
        return jsonify({'error': 'radius_m must be a number'}), 400
    if radius_m <= 0:
        return jsonify({'error': 'radius_m must be positive'}), 400

    # An explicit anchor_lat/anchor_lon (e.g. the user clicked a spot ~100ft
    # ahead of the boat on the overhead view, since that's where the anchor
    # actually ends up, not at the boat's own GPS position) overrides the
    # boat's current position.
    anchor_lat = data.get('anchor_lat')
    anchor_lon = data.get('anchor_lon')
    if anchor_lat is not None or anchor_lon is not None:
        try:
            anchor_lat = float(anchor_lat)
            anchor_lon = float(anchor_lon)
        except (TypeError, ValueError):
            return jsonify({'error': 'anchor_lat/anchor_lon must both be numbers'}), 400
        if not (-90 <= anchor_lat <= 90 and -180 <= anchor_lon <= 180):
            return jsonify({'error': 'anchor_lat/anchor_lon out of range'}), 400
    else:
        pos = get_gps_position(max_age_s=GPS_STALE_THRESHOLD_S)
        if pos is None:
            return jsonify({'error': 'No live GPS position available (missing or stale)'}), 503
        anchor_lat, anchor_lon = pos

    prior = load_anchor_state()
    state = {
        'active': True,
        'anchor_lat': anchor_lat,
        'anchor_lon': anchor_lon,
        'radius_m': radius_m,
        'dropped_at': datetime.now(timezone.utc).isoformat(),
        'depth_alarm_m': prior.get('depth_alarm_m', 1.8288),
    }
    save_anchor_state(state)
    clear_anchor_trail()
    return jsonify(state)

@app.route('/api/anchor/radius', methods=['POST'])
def anchor_set_radius():
    data = request.get_json(silent=True) or {}
    try:
        radius_m = float(data.get('radius_m'))
    except (TypeError, ValueError):
        return jsonify({'error': 'radius_m must be a number'}), 400
    if radius_m <= 0:
        return jsonify({'error': 'radius_m must be positive'}), 400
    state = load_anchor_state()
    state['radius_m'] = radius_m
    save_anchor_state(state)
    return jsonify(state)

@app.route('/api/anchor/depth_alarm', methods=['POST'])
def anchor_set_depth_alarm():
    data = request.get_json(silent=True) or {}
    try:
        depth_alarm_m = float(data.get('depth_alarm_m'))
    except (TypeError, ValueError):
        return jsonify({'error': 'depth_alarm_m must be a number'}), 400
    if depth_alarm_m <= 0:
        return jsonify({'error': 'depth_alarm_m must be positive'}), 400
    state = load_anchor_state()
    state['depth_alarm_m'] = depth_alarm_m
    save_anchor_state(state)
    return jsonify(state)

@app.route('/api/anchor/raise', methods=['POST'])
def anchor_raise():
    state = load_anchor_state()
    state['active'] = False
    save_anchor_state(state)
    clear_anchor_trail()
    return jsonify(state)

# ─── Anchor alarm dispatch (ntfy push + optional GPIO buzzer) ──────────────────
# Runs in a background thread independent of any browser tab, so drag/depth
# alarms still fire with no dashboard open. Notifies immediately on a state
# transition, then re-notifies every ANCHOR_NOTIFY_REPEAT_S while still
# tripped, rather than either spamming every poll or going silent.
ANCHOR_MONITOR_INTERVAL_S = 5
ANCHOR_NOTIFY_REPEAT_S = 180
DEPTH_CLEAR_MARGIN_M = 0.15  # ~0.5 ft hysteresis for the shallow-water alarm (2026-11-25)
DEPTH_SUSTAIN_S = 60  # shallow must hold this long before alarming -- filters false echoes (2026-12-01)
M_PER_FT = 0.3048
ANCHOR_GPIO_PIN = int(os.environ.get('ANCHOR_GPIO_PIN', 17))  # BCM numbering — GPIO7-11 and GPIO25 are used by the CAN HAT (SPI0 + interrupt), avoid those

_anchor_monitor = {'drag_notified_at': 0, 'depth_notified_at': 0, 'gps_notified_at': 0, 'gpio_device': None}

try:
    from gpiozero import DigitalOutputDevice
    GPIO_AVAILABLE = True
except ImportError:
    GPIO_AVAILABLE = False

def send_ntfy(title, message, priority='urgent', tags='warning', alert_key=None):
    if alert_key and not alert_should_send(alert_key, title, message):
        return False  # acknowledged in Diagnostics > Alerts (siloed addition below)
    # Header values must be Latin-1 (HTTP spec) — emoji/non-ASCII in the Title
    # header raises UnicodeEncodeError in requests, so keep the title plain
    # ASCII and let ntfy's Tags header supply the icon instead.
    topic = get_secrets().get('NTFY_TOPIC')
    if not topic:
        return False
    try:
        r = requests.post(
            f'https://ntfy.sh/{topic}',
            data=message.encode('utf-8'),
            headers={'Title': title, 'Priority': priority, 'Tags': tags, **alert_ntfy_actions(alert_key, topic)},
            timeout=5,
        )
        r.raise_for_status()
        return True
    except Exception as e:
        print(f'send_ntfy failed: {e}', flush=True)  # best-effort — a failed push must never take down the monitor loop
        return False

# ─── Alert acknowledge (siloed addition) ────────────────────────────────────
# Diagnostics > Alerts lists active push alerts with an Ack button. An
# acknowledged alert sends no more pushes until its condition has been clear
# for ALERT_CLEAR_GRACE_S (so a reading hovering at a threshold can't undo the
# ack); after that the next trip alerts again. Acks live in one file shared by
# prod and dev, so one ack silences both servers' duplicate pushes.
# Prod and dev can disagree (e.g. separate anchor_state.json files), so a
# server only lifts an ack for an alert it raised itself, and only once no
# server has re-raised it for ALERT_CLEAR_GRACE_S ('last' in the ack file).
# An ack nobody has raised for ALERT_ORPHAN_ACK_S (both servers restarted
# while it cleared) is lifted too, so it can't silence a later trip.
ALERT_ACKS_FILE = '/home/mikemc/alert_acks.json'
ALERT_CLEAR_GRACE_S = 300
ALERT_ORPHAN_ACK_S = 3600
_alerts_lock = threading.Lock()
_alerts_active = {}    # key -> {'title', 'message', 'since', 'last'}
_alerts_clearing = {}  # key -> first time the condition was seen clear

def _alert_acks_load():
    try:
        with open(ALERT_ACKS_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}

def _alert_acks_save(acks):
    tmp = ALERT_ACKS_FILE + f'.{os.getpid()}.tmp'
    with open(tmp, 'w') as f:
        json.dump(acks, f)
    os.replace(tmp, ALERT_ACKS_FILE)

def alert_should_send(key, title, message):
    """Record the alert as active; False once it has been acknowledged."""
    now = time.time()
    with _alerts_lock:
        _alerts_clearing.pop(key, None)
        a = _alerts_active.setdefault(key, {'since': now})
        a.update(title=title, message=message, last=now)
        acks = _alert_acks_load()
        if key not in acks:
            return True
        acks[key]['last'] = now  # still tripped somewhere: no server may lift this ack yet
        _alert_acks_save(acks)
        return False

def alert_clear(key):
    now = time.time()
    with _alerts_lock:
        raised_here = _alerts_active.pop(key, None) is not None or key in _alerts_clearing
        if raised_here:
            _alerts_clearing.setdefault(key, now)
        acks = _alert_acks_load()
        if key not in acks:
            return
        last = acks[key].get('last') or acks[key].get('at') or 0
        if raised_here:
            lift = now - _alerts_clearing[key] >= ALERT_CLEAR_GRACE_S and now - last >= ALERT_CLEAR_GRACE_S
        else:
            lift = now - last >= ALERT_ORPHAN_ACK_S
        if lift:
            del acks[key]
            _alert_acks_save(acks)

@app.route('/api/alerts')
def alerts_list():
    with _alerts_lock:
        acks = _alert_acks_load()
        out = [dict(a, key=k, acked_at=acks.get(k, {}).get('at')) for k, a in _alerts_active.items()]
        # acked alerts this server hasn't re-raised (e.g. since a restart) still show, so they can be un-acked
        out += [{'key': k, 'title': v.get('title', k), 'message': v.get('message', ''), 'since': v.get('since'),
                 'last': None, 'acked_at': v.get('at')} for k, v in acks.items() if k not in _alerts_active]
    return jsonify({'alerts': sorted(out, key=lambda a: a.get('since') or 0)})

@app.route('/api/alerts/<key>/ack', methods=['POST'])
def alerts_ack(key):
    with _alerts_lock:
        a = _alerts_active.get(key)
        if a is None:
            return jsonify({'error': 'no such active alert'}), 404
        acks = _alert_acks_load()
        acks[key] = {'at': time.time(), 'title': a['title'], 'message': a['message'], 'since': a['since']}
        _alert_acks_save(acks)
    return jsonify({'ok': True})

@app.route('/api/alerts/<key>/unack', methods=['POST'])
def alerts_unack(key):
    with _alerts_lock:
        acks = _alert_acks_load()
        if acks.pop(key, None) is not None:
            _alert_acks_save(acks)
    return jsonify({'ok': True})
# ─── end Alert acknowledge siloed addition ──────────────────────────────────

# ─── Phone ack via ntfy action button (siloed addition) ─────────────────────
# Keyed pushes carry an "Acknowledge" button. Tapping it makes the ntfy app
# POST "ack <key> <token>" to the side topic <NTFY_TOPIC>-ack (the phone never
# has to reach the dashboard, so Cloudflare Access isn't in the way);
# alert_ntfy_ack_loop() listens there and records the ack exactly like the
# Diagnostics / banner Ack. token = HMAC of the key with a secret that stays on
# the Pi, so someone who only guesses the side topic can't ack anything.
import hmac, hashlib
ALERT_ACK_SECRET_FILE = '/home/mikemc/.alert_ack_secret'

def _alert_ack_secret():
    try:
        fd = os.open(ALERT_ACK_SECRET_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w') as f:
            f.write(os.urandom(32).hex())
    except FileExistsError:
        pass
    with open(ALERT_ACK_SECRET_FILE) as f:
        return f.read().strip().encode()

def _alert_ack_token(key):
    return hmac.new(_alert_ack_secret(), key.encode(), hashlib.sha256).hexdigest()[:16]

def alert_ntfy_actions(alert_key, topic):
    if not alert_key:
        return {}
    return {'Actions': f'http, Acknowledge, https://ntfy.sh/{topic}-ack, method=POST, '
                       f'body=ack {alert_key} {_alert_ack_token(alert_key)}, clear=true'}

def _alert_ntfy_ack(text):
    parts = text.split()
    if len(parts) != 3 or parts[0] != 'ack' or not hmac.compare_digest(_alert_ack_token(parts[1]), parts[2]):
        print(f'alert ntfy ack: ignored {text[:60]!r}', flush=True)
        return
    key = parts[1]
    with _alerts_lock:
        acks = _alert_acks_load()
        if key in acks:
            return  # already acked (the other server got there first)
        a = _alerts_active.get(key, {})
        acks[key] = {'at': time.time(), 'title': a.get('title', key), 'message': a.get('message', ''),
                     'since': a.get('since'), 'via': 'phone'}
        _alert_acks_save(acks)
    print(f'alert ntfy ack: {key} acknowledged from phone', flush=True)

def alert_ntfy_ack_loop():
    since = None
    while True:
        topic = get_secrets().get('NTFY_TOPIC')
        if not topic:
            time.sleep(300)
            continue
        try:
            url = f'https://ntfy.sh/{topic}-ack/json' + (f'?since={since}' if since else '')
            with requests.get(url, stream=True, timeout=(10, 120)) as r:  # ntfy keepalives every ~45 s
                r.raise_for_status()
                for line in r.iter_lines():
                    if not line:
                        continue
                    m = json.loads(line)
                    if m.get('event') == 'message':
                        since = m.get('id')
                        _alert_ntfy_ack(m.get('message', ''))
        except Exception as e:
            print(f'alert_ntfy_ack_loop: {e}', flush=True)
            time.sleep(30)
# ─── end Phone ack siloed addition ──────────────────────────────────────────

def set_alarm_gpio(active):
    if not GPIO_AVAILABLE:
        return
    try:
        if _anchor_monitor['gpio_device'] is None:
            _anchor_monitor['gpio_device'] = DigitalOutputDevice(ANCHOR_GPIO_PIN)
        _anchor_monitor['gpio_device'].value = 1 if active else 0
    except Exception:
        pass

def anchor_monitor_loop():
    while True:
        time.sleep(ANCHOR_MONITOR_INTERVAL_S)
        try:
            state = load_anchor_state()
            gps_age_s = get_gps_age_s()
            # A stale/missing fix must never be treated as a valid current position —
            # get_gps_position() returns None here rather than handing back a frozen
            # lat/lon that would silently look "not dragging" forever.
            pos = get_gps_position(max_age_s=GPS_STALE_THRESHOLD_S)
            gps_lost = state.get('active') and (gps_age_s is None or gps_age_s > GPS_STALE_THRESHOLD_S) and not _gps_startup_grace(gps_age_s)
            with mqtt_lock:
                depth_rec = mqtt_state['topics'].get('boat/nav/depth')
            depth_m = float(depth_rec['value']) if depth_rec else None
            # Depth below keel (2026-11-25): apply the transducer offset the sounder
            # sends with PGN 128267 (negative = keel below the transducer), the same
            # figure the Garmin shows, so the shallow alarm compares keel clearance.
            # To back out: delete these lines.
            with mqtt_lock:
                off_rec = mqtt_state['topics'].get('boat/nav/depth_offset')
            if depth_m is not None and off_rec:
                try:
                    depth_m += float(off_rec['value'])
                except (TypeError, ValueError):
                    pass

            dragging = False
            if state.get('active') and pos is not None and state.get('anchor_lat') is not None:
                record_anchor_trail_point(pos[0], pos[1])
                m_per_deg_lat = 111320.0
                m_per_deg_lon = 111320.0 * math.cos(math.radians(state['anchor_lat']))
                dx = (pos[1] - state['anchor_lon']) * m_per_deg_lon
                dy = (pos[0] - state['anchor_lat']) * m_per_deg_lat
                dist_m = math.hypot(dx, dy)
                dragging = dist_m > state['radius_m']

            depth_alarm_m = state.get('depth_alarm_m', 1.8288)
            shallow = depth_m is not None and depth_m < depth_alarm_m
            # Depth alarm only while anchor watch is on, with hysteresis (2026-11-25):
            # it used to fire with the anchor up, and a depth hovering at the threshold
            # reset the repeat timer on every dip (~150 pushes in 3 h). Once tripped it
            # now stays tripped until depth is DEPTH_CLEAR_MARGIN_M above the threshold.
            # To back out: delete these lines through the _anchor_monitor assignment.
            if not state.get('active') or depth_m is None:
                shallow = False
            elif _anchor_monitor.get('shallow_latched') and depth_m < depth_alarm_m + DEPTH_CLEAR_MARGIN_M:
                shallow = True
            _anchor_monitor['shallow_latched'] = shallow
            # Sustained-shallow gate (2026-12-01): the sounder throws few-second false
            # echoes (e.g. 2.7 m -> 0.8 m -> 2.7 m, keel 'below the bottom'), and each
            # one tripped a push. Alarm only once shallow has held DEPTH_SUSTAIN_S
            # continuously; a real shoaling (tide, drag) builds over minutes.
            # To back out: delete these lines.
            if shallow:
                if not _anchor_monitor.get('shallow_since'):
                    _anchor_monitor['shallow_since'] = time.time()
                if time.time() - _anchor_monitor['shallow_since'] < DEPTH_SUSTAIN_S:
                    shallow = False
            else:
                _anchor_monitor['shallow_since'] = None

            now = time.time()
            if dragging:
                if now - _anchor_monitor['drag_notified_at'] > ANCHOR_NOTIFY_REPEAT_S:
                    dist_ft = dist_m / M_PER_FT
                    radius_ft = state['radius_m'] / M_PER_FT
                    send_ntfy('Anchor dragging', f"⚓ Exit Strategy is {dist_ft:.0f} ft from the anchor — outside its {radius_ft:.0f} ft swing radius.", tags='anchor,warning', alert_key='anchor_drag')
                    _anchor_monitor['drag_notified_at'] = now
            else:
                _anchor_monitor['drag_notified_at'] = 0
                alert_clear('anchor_drag')

            if shallow:
                if now - _anchor_monitor['depth_notified_at'] > ANCHOR_NOTIFY_REPEAT_S:
                    depth_ft = depth_m / M_PER_FT
                    depth_alarm_ft = depth_alarm_m / M_PER_FT
                    send_ntfy('Shallow water', f'🌊 Depth under the keel is {depth_ft:.1f} ft, below the {depth_alarm_ft:.1f} ft alarm threshold.', tags='ocean,warning', alert_key='anchor_depth')
                    _anchor_monitor['depth_notified_at'] = now
            else:
                _anchor_monitor['depth_notified_at'] = 0
                alert_clear('anchor_depth')

            if gps_lost:
                if now - _anchor_monitor['gps_notified_at'] > ANCHOR_NOTIFY_REPEAT_S:
                    if gps_age_s is None:
                        send_ntfy('GPS signal lost', '📡 No GPS fix has been received — anchor watch cannot verify position.', tags='satellite,warning', alert_key='anchor_gps')
                    else:
                        send_ntfy('GPS signal lost', f'📡 Last GPS fix was {gps_age_s:.0f}s ago — anchor watch cannot verify position.', tags='satellite,warning', alert_key='anchor_gps')
                    _anchor_monitor['gps_notified_at'] = now
            else:
                _anchor_monitor['gps_notified_at'] = 0
                alert_clear('anchor_gps')

            set_alarm_gpio(dragging or shallow or gps_lost)
        except Exception:
            pass  # never let one bad reading kill the monitor thread

@app.route('/api/anchor/test_alert', methods=['POST'])
def anchor_test_alert():
    ntfy_sent = send_ntfy('Test alert', '🔔 This is a test notification from the Exit Strategy anchor watch.', priority='default', tags='bell')

    def pulse():
        set_alarm_gpio(True)
        time.sleep(1)
        set_alarm_gpio(False)
    threading.Thread(target=pulse, daemon=True).start()

    return jsonify({
        'sent': ntfy_sent,
        'gpio_available': GPIO_AVAILABLE,
        'ntfy_configured': bool(get_secrets().get('NTFY_TOPIC')),
    })

# ─── Tank / battery low-level alarms ────────────────────────────────────────
# Same ntfy push mechanism and notify-on-transition + repeat-while-tripped
# pattern as the anchor watch alarms above (send_ntfy, a per-condition
# *_notified_at timestamp reset to 0 once clear so the next trip notifies
# immediately rather than waiting out a stale repeat window) -- just no GPIO
# buzzer, since that's specifically the anchor watch's own physical alarm
# and there's no way to tell which condition tripped it from a buzzer alone.
#
# Runs on its own, much slower cadence than anchor watch's 5s: tank/battery
# levels change over hours, not seconds, so there's no reason to poll that
# often, and it also means far fewer extra background calls to the Victron
# VRM API (SOC has no MQTT topic to read locally the way tank levels do --
# get_vrm_data() is the same live call /api/victron makes) on top of
# whatever the frontend itself is already polling.
TANK_BATTERY_MONITOR_INTERVAL_S = 120
# 30 min, not anchor watch's 180s -- these conditions can stay tripped for
# hours (e.g. low diesel until the next fuel dock), and repeating every 3
# minutes for that whole stretch would just be naggy.
TANK_BATTERY_NOTIFY_REPEAT_S = 1800

BATTERY_SOC_WARNING_PCT = 30.0
BATTERY_SOC_ALARM_PCT = 20.0
LOW_TANK_ALARM_PCT = 20.0    # diesel + fresh water
BLACK_TANK_ALARM_PCT = 75.0  # high, not low -- needs a pump-out

_tank_battery_monitor = {
    'soc_level': 'normal',  # normal | warning | alarm
    'soc_notified_at': 0,
    'diesel_notified_at': 0,
    'fresh_1_notified_at': 0,
    'fresh_2_notified_at': 0,
    'black_notified_at': 0,
}

def _check_low_tank(key, value, threshold, title, label, emoji):
    tripped = value is not None and value < threshold
    if tripped and time.time() - _tank_battery_monitor[key] > TANK_BATTERY_NOTIFY_REPEAT_S:
        send_ntfy(title, f'{emoji} {label} is at {value:.0f}% -- below the {threshold:.0f}% alarm threshold.', tags='warning',
                  alert_key=key.replace('_notified_at', ''))
        _tank_battery_monitor[key] = time.time()
    elif not tripped:
        _tank_battery_monitor[key] = 0
        alert_clear(key.replace('_notified_at', ''))

def tank_battery_monitor_loop():
    while True:
        time.sleep(TANK_BATTERY_MONITOR_INTERVAL_S)
        try:
            now = time.time()

            # Battery SOC has two severity levels, unlike the single-
            # threshold tank checks below, so it needs its own small state
            # machine: notify immediately on entering a WORSE level, then
            # keep repeating on the shared timer while still at warning or
            # alarm, and reset (so the next drop notifies right away)
            # once it's back to normal.
            soc = get_vrm_data().get('soc')
            if soc is not None:
                level = ('alarm' if soc < BATTERY_SOC_ALARM_PCT
                         else 'warning' if soc < BATTERY_SOC_WARNING_PCT else 'normal')
                prev = _tank_battery_monitor['soc_level']
                entered_worse = (level == 'alarm' and prev != 'alarm') or (level == 'warning' and prev == 'normal')
                repeat_due = now - _tank_battery_monitor['soc_notified_at'] > TANK_BATTERY_NOTIFY_REPEAT_S
                if level != 'normal' and (entered_worse or repeat_due):
                    if level == 'alarm':
                        send_ntfy('Battery critically low',
                                  f'🔋 House battery SOC is {soc:.0f}% -- below the {BATTERY_SOC_ALARM_PCT:.0f}% alarm threshold.',
                                  tags='warning', alert_key='house_soc_alarm')
                    else:
                        send_ntfy('Battery low',
                                  f'🔋 House battery SOC is {soc:.0f}% -- below the {BATTERY_SOC_WARNING_PCT:.0f}% warning threshold.',
                                  priority='high', tags='warning', alert_key='house_soc_warning')
                    _tank_battery_monitor['soc_notified_at'] = now
                if level != 'alarm':
                    alert_clear('house_soc_alarm')
                if level == 'normal':
                    _tank_battery_monitor['soc_notified_at'] = 0
                    alert_clear('house_soc_warning')
                _tank_battery_monitor['soc_level'] = level

            with mqtt_lock:
                topics = mqtt_state['topics']
            def tank_pct(name):
                rec = topics.get(f'boat/nav/tanks/{name}/level')
                return float(rec['value']) if rec else None

            _check_low_tank('diesel_notified_at', tank_pct('diesel'), LOW_TANK_ALARM_PCT, 'Diesel low', 'Diesel tank', '⛽')
            _check_low_tank('fresh_1_notified_at', tank_pct('fresh_1'), LOW_TANK_ALARM_PCT, 'Fresh water low', 'Fresh Bow tank', '🚰')
            _check_low_tank('fresh_2_notified_at', tank_pct('fresh_2'), LOW_TANK_ALARM_PCT, 'Fresh water low', 'Fresh Stern tank', '🚰')

            black = tank_pct('black')
            black_full = black is not None and black >= BLACK_TANK_ALARM_PCT
            if black_full and now - _tank_battery_monitor['black_notified_at'] > TANK_BATTERY_NOTIFY_REPEAT_S:
                send_ntfy('Black water tank full', f'🚽 Black water tank is at {black:.0f}% -- consider a pump-out.', tags='warning', alert_key='black')
                _tank_battery_monitor['black_notified_at'] = now
            elif not black_full:
                _tank_battery_monitor['black_notified_at'] = 0
                alert_clear('black')
        except Exception:
            pass  # never let one bad reading kill the monitor thread

# ─── AIS targets ────────────────────────────────────────────────────────────
# Unlike single-value nav topics, AIS is many independent vessels publishing
# under boat/ais/<mmsi>/<field> — this groups that flat topic dict back into
# a per-vessel list and drops any target whose position hasn't been heard
# from recently. A real vessel that's sailed out of AIS range never sends an
# explicit "gone" message, so staleness (via the timestamp dashboard_api.py
# already records on every MQTT message) is the only signal it has left —
# same reasoning as the GPS staleness check on the anchor watch page.
AIS_TARGET_STALE_S = 600  # 10 min — well past typical Class A/B position report intervals

def group_ais_topics():
    by_mmsi = {}
    with mqtt_lock:
        for topic, rec in mqtt_state['topics'].items():
            if not topic.startswith('boat/ais/'):
                continue
            parts = topic.split('/')
            if len(parts) != 4:
                continue
            _, _, mmsi, field = parts
            by_mmsi.setdefault(mmsi, {})[field] = rec
    return by_mmsi

def active_ais_targets(now):
    """Non-stale AIS targets as a list of full detail dicts (used by /api/ais/targets)."""
    targets = []
    for mmsi, fields in group_ais_topics().items():
        lat_rec = fields.get('lat')
        lon_rec = fields.get('lon')
        if not lat_rec or not lon_rec:
            continue
        try:
            age_s = (now - datetime.fromisoformat(lat_rec['time'])).total_seconds()
        except (KeyError, ValueError):
            continue
        if age_s > AIS_TARGET_STALE_S:
            continue  # not heard from recently — treat as out of range
        try:
            targets.append({
                'mmsi': mmsi,
                'lat': float(lat_rec['value']),
                'lon': float(lon_rec['value']),
                'sog': float(fields['sog']['value']) if 'sog' in fields else None,
                'cog': float(fields['cog']['value']) if 'cog' in fields else None,
                'heading': float(fields['heading']['value']) if 'heading' in fields else None,
                'nav_status': fields['nav_status']['value'] if 'nav_status' in fields else None,
                'name': fields['name']['value'] if 'name' in fields else None,
                'type': fields['type']['value'] if 'type' in fields else None,
                'class': fields['class']['value'] if 'class' in fields else None,
                'age_s': round(age_s, 1),
            })
        except (TypeError, ValueError):
            continue
    return targets

@app.route('/api/ais/targets')
def ais_targets():
    targets = active_ais_targets(datetime.now(timezone.utc))
    return jsonify({'targets': targets, 'count': len(targets)})

# ─── AIS tracks (own ship + per-target) ─────────────────────────────────────
# Recorded by a background thread every AIS_TRAIL_INTERVAL_S regardless of
# whether the AIS tab is open, same reasoning as the anchor-watch trail: without
# this, reopening the tab after it's been closed would draw a straight line from
# wherever things were last seen to wherever they are now instead of a real track.
# record_ais_trails() also doubles as the only place that purges stale AIS
# MQTT topics from mqtt_state['topics'] -- see the comment down there.
AIS_TRAIL_WINDOW_S = 15 * 60  # matches AIS_TRAIL_WINDOW_MS on the frontend
AIS_TRAIL_INTERVAL_S = 5
AIS_TRAIL_LOCK = threading.Lock()
_ais_own_trail = []
_ais_target_trails = {}  # mmsi -> [{'lat':, 'lon':, 't':}, ...]

def _trim_trail(trail, now):
    while trail and (now - datetime.fromisoformat(trail[0]['t'])).total_seconds() > AIS_TRAIL_WINDOW_S:
        trail.pop(0)

def record_ais_trails():
    now = datetime.now(timezone.utc)
    with AIS_TRAIL_LOCK:
        pos = get_gps_position()
        if pos is not None:
            _ais_own_trail.append({'lat': pos[0], 'lon': pos[1], 't': now.isoformat()})
            _trim_trail(_ais_own_trail, now)

        active = active_ais_targets(now)
        active_mmsis = {t['mmsi'] for t in active}
        for t in active:
            trail = _ais_target_trails.setdefault(t['mmsi'], [])
            trail.append({'lat': t['lat'], 'lon': t['lon'], 't': now.isoformat()})
            _trim_trail(trail, now)

        for mmsi in list(_ais_target_trails.keys()):
            if mmsi not in active_mmsis:
                del _ais_target_trails[mmsi]  # target's gone — matches marker/vector cleanup on the frontend

    # Also purge the raw boat/ais/<mmsi>/* MQTT topic entries themselves once
    # a target goes stale -- a real AIS transceiver has no way to send a
    # "this vessel is gone" message when a contact sails out of range, and
    # neither does ais_simulator.py: it just stops publishing that MMSI and
    # starts a new one (see AisTarget.expires_at there). Without this,
    # mqtt_state['topics'] -- and the MQTT Diagnostics tree that reads it
    # directly -- keeps every MMSI that has EVER existed for the life of the
    # process, growing without bound (this is what accumulated into the
    # "few hundred AIS items" seen in Diagnostics). Reuses the exact same
    # staleness signal active_ais_targets() already computed above for the
    # Chart tab, so a target disappears from Diagnostics at the same moment
    # it disappears from the map -- not a separate, only-loosely-related TTL.
    with mqtt_lock:
        for topic in list(mqtt_state['topics'].keys()):
            if not topic.startswith('boat/ais/'):
                continue
            parts = topic.split('/')
            if len(parts) == 4 and parts[2] not in active_mmsis:
                del mqtt_state['topics'][topic]

def ais_trail_monitor_loop():
    while True:
        time.sleep(AIS_TRAIL_INTERVAL_S)
        try:
            record_ais_trails()
        except Exception:
            pass  # never let one bad reading kill the monitor thread
        try:
            record_active_trip_point()
        except Exception:
            pass  # ditto -- a trip-recording DB hiccup shouldn't take down AIS trails

@app.route('/api/ais/own_trail')
def ais_own_trail():
    with AIS_TRAIL_LOCK:
        return jsonify(list(_ais_own_trail))

@app.route('/api/ais/trails')
def ais_trails():
    with AIS_TRAIL_LOCK:
        return jsonify({mmsi: list(trail) for mmsi, trail in _ais_target_trails.items()})

# ─── Trip tracks ─────────────────────────────────────────────────────────────
# Named GPS tracks a user starts/stops recording (e.g. at the start/end of a
# passage), stored in their own trips/trip_points tables rather than derived
# from mqtt_readings -- db_downsample.py collapses anything in mqtt_readings
# older than 30 days to one averaged sample per minute, which would silently
# degrade a *saved* track's resolution a month later. "Is a trip active" is
# the trips row with ended_at IS NULL -- a DB fact, not a flag file, so it
# can't drift and a backend restart just resumes sampling into the same row.
#
# Point recording piggybacks on the AIS-trail monitor's tick (above) rather
# than running a second thread on the same ~5s cadence.
def haversine_m(lat1, lon1, lat2, lon2):
    R = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlambda / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))

def _iso_utc(dt):
    return dt.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z' if dt else None

def record_active_trip_point():
    pos = get_gps_position(max_age_s=GPS_STALE_THRESHOLD_S)
    if pos is None:
        return  # stale/missing fix -- skip this tick rather than logging a bad point
    conn = get_boat_db()
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM trips WHERE ended_at IS NULL LIMIT 1")
        row = cur.fetchone()
        if row:
            cur.execute("INSERT INTO trip_points (trip_id, ts, lat, lon) VALUES (%s, %s, %s, %s)",
                        (row[0], datetime.now(timezone.utc), pos[0], pos[1]))
            conn.commit()
    finally:
        conn.close()

@app.route('/api/trips')
def trips_list():
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("""
            SELECT t.id, t.name, t.started_at, t.ended_at, t.distance_m, COUNT(p.id)
            FROM trips t LEFT JOIN trip_points p ON p.trip_id = t.id
            GROUP BY t.id ORDER BY t.started_at DESC
        """)
        rows = cur.fetchall()
        conn.close()
        trips = [{
            'id': r[0], 'name': r[1],
            'started_at': _iso_utc(r[2]), 'ended_at': _iso_utc(r[3]),
            'distance_m': r[4], 'point_count': r[5], 'active': r[3] is None,
        } for r in rows]
        return jsonify({'trips': trips})
    except Exception as e:
        return jsonify({'trips': [], 'error': str(e)})

@app.route('/api/trips/<int:trip_id>/points')
def trip_points_route(trip_id):
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT ts, lat, lon FROM trip_points WHERE trip_id=%s ORDER BY ts", (trip_id,))
        rows = cur.fetchall()
        conn.close()
        return jsonify({'points': [{'t': _iso_utc(r[0]), 'lat': r[1], 'lon': r[2]} for r in rows]})
    except Exception as e:
        return jsonify({'points': [], 'error': str(e)})

# ─── Incremental trip points (siloed addition) ─────────────────────────────
# The Chart tab polls the recording trip every 5 s. Re-sending the whole
# trail each time got slower as the trip grew -- a trip left recording for
# 17 days (250k points) took ~3 minutes per fetch, the polls piled up and
# pegged the Pi. The page now fetches the trail once, then only the points
# after the last timestamp it has, via ?after=<_iso_utc timestamp>.
@app.route('/api/trips/<int:trip_id>/points_after')
def trip_points_after_route(trip_id):
    try:
        after = datetime.strptime(request.args['after'], '%Y-%m-%dT%H:%M:%S.%fZ')
    except (KeyError, ValueError):
        return jsonify({'error': 'after=<YYYY-MM-DDTHH:MM:SS.sssZ> required'}), 400
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT ts, lat, lon FROM trip_points WHERE trip_id=%s AND ts>%s ORDER BY ts",
                    (trip_id, after))
        rows = cur.fetchall()
        conn.close()
        return jsonify({'points': [{'t': _iso_utc(r[0]), 'lat': r[1], 'lon': r[2]} for r in rows]})
    except Exception as e:
        return jsonify({'points': [], 'error': str(e)})
# ─── end incremental trip points siloed addition ───────────────────────────

# ─── Thinned trip points for display (siloed addition) ─────────────────────
# Drawing a track doesn't need every 5-second point: a trip left recording
# for days is hundreds of thousands of rows, and pulling them all through
# Python took minutes. Past TRIP_DISPLAY_MAX_POINTS, MySQL keeps every Nth
# point (plus the last) so only ~that many rows ever leave the database.
# /points still returns the full-resolution track.
TRIP_DISPLAY_MAX_POINTS = 5000

@app.route('/api/trips/<int:trip_id>/points_display')
def trip_points_display_route(trip_id):
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM trip_points WHERE trip_id=%s", (trip_id,))
        total = cur.fetchone()[0]
        step = -(-total // TRIP_DISPLAY_MAX_POINTS)  # ceiling division
        if step <= 1:
            cur.execute("SELECT ts, lat, lon FROM trip_points WHERE trip_id=%s ORDER BY ts", (trip_id,))
        else:
            cur.execute("""
                SELECT ts, lat, lon FROM (
                    SELECT ts, lat, lon, ROW_NUMBER() OVER (ORDER BY ts) AS rn
                    FROM trip_points WHERE trip_id=%s
                ) t WHERE MOD(rn - 1, %s) = 0 OR rn = %s ORDER BY ts""", (trip_id, step, total))
        rows = cur.fetchall()
        conn.close()
        return jsonify({'points': [{'t': _iso_utc(r[0]), 'lat': r[1], 'lon': r[2]} for r in rows],
                        'total': total, 'thinned': step > 1})
    except Exception as e:
        return jsonify({'points': [], 'error': str(e)})
# ─── end thinned trip points siloed addition ───────────────────────────────

@app.route('/api/trips/start', methods=['POST'])
def trip_start():
    data = request.get_json(silent=True) or {}
    name = (data.get('name') or '').strip()
    if not name:
        return jsonify({'error': 'name is required'}), 400
    if len(name) > 120:
        return jsonify({'error': 'name must be 120 characters or fewer'}), 400
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT id FROM trips WHERE ended_at IS NULL LIMIT 1")
        if cur.fetchone():
            conn.close()
            return jsonify({'error': 'A trip is already recording -- stop it first'}), 409
        started_at = datetime.now(timezone.utc)
        cur.execute("INSERT INTO trips (name, started_at) VALUES (%s, %s)", (name, started_at))
        conn.commit()
        trip_id = cur.lastrowid
        conn.close()
        return jsonify({'id': trip_id, 'name': name, 'started_at': _iso_utc(started_at),
                         'ended_at': None, 'active': True})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/trips/stop', methods=['POST'])
def trip_stop():
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT id FROM trips WHERE ended_at IS NULL LIMIT 1")
        row = cur.fetchone()
        if not row:
            conn.close()
            return jsonify({'error': 'No trip is currently recording'}), 404
        trip_id = row[0]
        cur.execute("SELECT lat, lon FROM trip_points WHERE trip_id=%s ORDER BY ts", (trip_id,))
        pts = cur.fetchall()
        distance_m = sum(haversine_m(pts[i][0], pts[i][1], pts[i + 1][0], pts[i + 1][1])
                          for i in range(len(pts) - 1))
        ended_at = datetime.now(timezone.utc)
        cur.execute("UPDATE trips SET ended_at=%s, distance_m=%s WHERE id=%s",
                    (ended_at, distance_m, trip_id))
        conn.commit()
        conn.close()
        return jsonify({'id': trip_id, 'ended_at': _iso_utc(ended_at), 'distance_m': distance_m, 'active': False})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/trips/<int:trip_id>', methods=['DELETE'])
def trip_delete(trip_id):
    try:
        conn = get_boat_db()
        cur = conn.cursor()
        cur.execute("SELECT ended_at FROM trips WHERE id=%s", (trip_id,))
        row = cur.fetchone()
        if row is None:
            conn.close()
            return jsonify({'error': 'Trip not found'}), 404
        if row[0] is None:
            conn.close()
            return jsonify({'error': 'Cannot delete a trip that is currently recording -- stop it first'}), 409
        cur.execute("DELETE FROM trips WHERE id=%s", (trip_id,))  # cascades to trip_points
        conn.commit()
        conn.close()
        return jsonify({'deleted': True})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

# ─── Weather forecast (National Weather Service, api.weather.gov) ──────────────
# Free, no API key, but wants a real User-Agent and shouldn't be hammered — cached
# server-side so every browser poll doesn't trigger a fresh upstream call. Follows
# live GPS (falling back to the home-port default with no fix yet) — cache is
# invalidated early if the boat has moved far enough that the forecast grid box
# is probably stale, not just on a fixed timer. Note NWS only covers US waters/
# territories, so this naturally stops being useful once actually offshore —
# that's a real limitation of the data source, not something to work around here.
WEATHER_LAT, WEATHER_LON = 27.7000, -82.6900  # fallback until a GPS fix exists
WEATHER_CACHE_TTL_S = 1800  # 30 min — forecast periods don't change faster than this
WEATHER_CACHE_MOVE_THRESHOLD_NM = 10  # refresh early if the boat's moved further than this since the cached fetch
_weather_cache = {'data': None, 'fetched_at': 0, 'lat': None, 'lon': None}

def _nm_between(lat1, lon1, lat2, lon2):
    m_per_deg_lat = 111320.0
    m_per_deg_lon = 111320.0 * math.cos(math.radians(lat1))
    dx = (lon2 - lon1) * m_per_deg_lon
    dy = (lat2 - lat1) * m_per_deg_lat
    return math.hypot(dx, dy) / 1852.0

def _nws_grid_url(lat, lon, headers, field):
    """Looks up NWS's /points grid info and returns the requested product
    URL (field is 'forecast' or 'forecastHourly'), or raises RuntimeError
    with a clean explanation if this location has none. Most commonly hit
    offshore: NWS's /points lookup marks open-water locations type=marine
    with gridId/forecast/forecastHourly all null (only coastal & inland
    points fall inside one of their gridded-forecast WFO areas) -- and
    their own API 404s the marine-zone-forecast equivalent product as "not
    yet supported" (confirmed live against a real Gulf marine zone), so
    there's no clean JSON fallback available to reach for instead. Letting
    requests.get(None, ...) run unchecked instead raises a raw
    "Invalid URL 'None': No scheme supplied" requests.exceptions.MissingSchema,
    which is what a caller would otherwise see verbatim -- accurate about
    *why* nothing loaded, but useless as user-facing text."""
    points = requests.get(f'https://api.weather.gov/points/{lat},{lon}', headers=headers, timeout=8).json()
    props = points.get('properties', {})
    url = props.get(field)
    if url:
        return url
    if props.get('type') == 'marine':
        raise RuntimeError('offshore / marine zone -- NWS only publishes gridded forecasts for coastal & inland points, not open water')
    raise RuntimeError('no forecast grid for this location')

@app.route('/api/weather/forecast')
def weather_forecast():
    pos = get_gps_position()
    lat, lon = pos if pos is not None else (WEATHER_LAT, WEATHER_LON)

    now = time.time()
    cache_fresh = bool(_weather_cache['data']) and (now - _weather_cache['fetched_at'] < WEATHER_CACHE_TTL_S)
    if cache_fresh and _weather_cache['lat'] is not None:
        if _nm_between(_weather_cache['lat'], _weather_cache['lon'], lat, lon) > WEATHER_CACHE_MOVE_THRESHOLD_NM:
            cache_fresh = False
    if cache_fresh:
        return jsonify(_weather_cache['data'])
    try:
        headers = {'User-Agent': 'exit-strategy-dashboard (github.com/mikemc)'}
        forecast_url = _nws_grid_url(lat, lon, headers, 'forecast')
        forecast = requests.get(forecast_url, headers=headers, timeout=8).json()
        periods = forecast['properties']['periods'][:6]
        data = {
            'periods': [{
                'name': p['name'],
                'startTime': p['startTime'],
                'temperature': p['temperature'],
                'temperatureUnit': p['temperatureUnit'],
                'shortForecast': p['shortForecast'],
                'windSpeed': p['windSpeed'],
                'windDirection': p['windDirection'],
                'isDaytime': p['isDaytime'],
            } for p in periods],
            'updated': datetime.now(timezone.utc).isoformat(),
        }
        _weather_cache['data'] = data
        _weather_cache['fetched_at'] = now
        _weather_cache['lat'] = lat
        _weather_cache['lon'] = lon
        return jsonify(data)
    except Exception as e:
        if _weather_cache['data']:
            return jsonify(_weather_cache['data'])  # serve stale rather than nothing on a transient failure
        return jsonify({'error': str(e)}), 502

# ─── Hourly forecast (for the per-day drilldown when a forecast card is clicked) ─
# Same points-lookup dance as the daily forecast, just a different NWS product
# (forecastHourly instead of forecast) — ~150hrs out, one calendar-local
# startTime per entry, which the frontend buckets by day.
HOURLY_CACHE_TTL_S = 1800
_hourly_cache = {'data': None, 'fetched_at': 0, 'lat': None, 'lon': None}

@app.route('/api/weather/hourly')
def weather_hourly():
    pos = get_gps_position()
    lat, lon = pos if pos is not None else (WEATHER_LAT, WEATHER_LON)

    now = time.time()
    cache_fresh = bool(_hourly_cache['data']) and (now - _hourly_cache['fetched_at'] < HOURLY_CACHE_TTL_S)
    if cache_fresh and _hourly_cache['lat'] is not None:
        if _nm_between(_hourly_cache['lat'], _hourly_cache['lon'], lat, lon) > WEATHER_CACHE_MOVE_THRESHOLD_NM:
            cache_fresh = False
    if cache_fresh:
        return jsonify(_hourly_cache['data'])
    try:
        headers = {'User-Agent': 'exit-strategy-dashboard (github.com/mikemc)'}
        hourly_url = _nws_grid_url(lat, lon, headers, 'forecastHourly')
        hourly = requests.get(hourly_url, headers=headers, timeout=8).json()
        periods = hourly['properties']['periods']
        data = {
            'periods': [{
                'startTime': p['startTime'],
                'temperature': p['temperature'],
                'temperatureUnit': p['temperatureUnit'],
                'shortForecast': p['shortForecast'],
                'windSpeed': p['windSpeed'],
                'windDirection': p['windDirection'],
                'precipChance': (p.get('probabilityOfPrecipitation') or {}).get('value'),
                'isDaytime': p['isDaytime'],
            } for p in periods],
            'updated': datetime.now(timezone.utc).isoformat(),
        }
        _hourly_cache['data'] = data
        _hourly_cache['fetched_at'] = now
        _hourly_cache['lat'] = lat
        _hourly_cache['lon'] = lon
        return jsonify(data)
    except Exception as e:
        if _hourly_cache['data']:
            return jsonify(_hourly_cache['data'])
        return jsonify({'error': str(e)}), 502

# ─── Marine alerts (Small Craft Advisory, Gale Warning, etc.) ──────────────────
# Same api.weather.gov source as the forecast, but a much shorter cache — these
# need to show up fast, not sit behind a 30-min TTL like forecast text does.
ALERTS_CACHE_TTL_S = 300  # 5 min
_alerts_cache = {'data': None, 'fetched_at': 0, 'lat': None, 'lon': None}

@app.route('/api/weather/alerts')
def weather_alerts():
    pos = get_gps_position()
    lat, lon = pos if pos is not None else (WEATHER_LAT, WEATHER_LON)

    now = time.time()
    cache_fresh = bool(_alerts_cache['data'] is not None) and (now - _alerts_cache['fetched_at'] < ALERTS_CACHE_TTL_S)
    if cache_fresh and _alerts_cache['lat'] is not None:
        if _nm_between(_alerts_cache['lat'], _alerts_cache['lon'], lat, lon) > WEATHER_CACHE_MOVE_THRESHOLD_NM:
            cache_fresh = False
    if cache_fresh:
        return jsonify(_alerts_cache['data'])
    try:
        headers = {'User-Agent': 'exit-strategy-dashboard (github.com/mikemc)'}
        resp = requests.get('https://api.weather.gov/alerts/active', params={'point': f'{lat},{lon}'},
                             headers=headers, timeout=8).json()
        alerts = [{
            'event': f['properties']['event'],
            'severity': f['properties']['severity'],
            'headline': f['properties']['headline'],
            'description': f['properties']['description'],
            'instruction': f['properties'].get('instruction'),
            'area_desc': f['properties'].get('areaDesc'),
            'effective': f['properties']['effective'],
            'expires': f['properties']['expires'],
        } for f in resp.get('features', [])]
        data = {'alerts': alerts, 'updated': datetime.now(timezone.utc).isoformat()}
        _alerts_cache['data'] = data
        _alerts_cache['fetched_at'] = now
        _alerts_cache['lat'] = lat
        _alerts_cache['lon'] = lon
        return jsonify(data)
    except Exception as e:
        if _alerts_cache['data'] is not None:
            return jsonify(_alerts_cache['data'])
        return jsonify({'error': str(e)}), 502

# ─── Chart tab (NOAA NCDS pre-rendered base + ENC vector overlay) ──────────────
# Base chart is NOAA's own Chart Display Service (NCDS) -- a single MBTiles
# (SQLite) file downloaded via chart_tools.py, queried directly per-tile here.
# No server-side rendering for it: NOAA already rendered it. What's still
# vector (soundings, aids to navigation, hazards, bridges) is pre-converted
# to GeoJSON offline by the same tool, same as the base ENC pipeline.
CHART_DATA_DIR = '/home/mikemc/dashboard-dev/chart_data/processed'
NCDS_DIR = '/home/mikemc/dashboard-dev/chart_data/ncds'

def _ncds_files():
    if not os.path.isdir(NCDS_DIR):
        return []
    return sorted(glob.glob(os.path.join(NCDS_DIR, '*.mbtiles')))

@app.route('/api/charts/ncds/meta')
def ncds_meta():
    files = _ncds_files()
    if not files:
        return jsonify({'available': False})
    # NOAA's regions tile the coast without gaps, so a request may land in
    # any one of them -- union everything into one logical base layer rather
    # than making the frontend juggle a tile layer per region.
    bounds = None
    min_zoom = None
    max_zoom_any = None     # highest native zoom in ANY region -- informational only
    maxzoom_values = []      # native max per region -- see max_zoom_native comment below
    fmt = 'png'
    for path in files:
        conn = sqlite3.connect(path)
        try:
            meta = dict(conn.execute('SELECT name, value FROM metadata').fetchall())
        except sqlite3.DatabaseError:
            # A region file mid-download (chart_tools.py now downloads to a
            # .part name and renames atomically, so this shouldn't happen for
            # new downloads) or otherwise corrupt -- skip it rather than
            # taking the whole endpoint down.
            continue
        finally:
            conn.close()
        fmt = meta.get('format', fmt)
        if 'minzoom' in meta:
            mz = int(meta['minzoom'])
            min_zoom = mz if min_zoom is None else min(min_zoom, mz)
        if 'maxzoom' in meta:
            xz = int(meta['maxzoom'])
            max_zoom_any = xz if max_zoom_any is None else max(max_zoom_any, xz)
            maxzoom_values.append(xz)
        if 'bounds' in meta:
            west, south, east, north = (float(v) for v in meta['bounds'].split(','))
            if bounds is None:
                bounds = {'west': west, 'south': south, 'east': east, 'north': north}
            else:
                bounds['west'] = min(bounds['west'], west)
                bounds['south'] = min(bounds['south'], south)
                bounds['east'] = max(bounds['east'], east)
                bounds['north'] = max(bounds['north'], north)
    # The safe ceiling for the layer's maxNativeZoom option -- using the
    # strict minimum across every region broke as soon as coverage grew past
    # the East Coast/Gulf/Caribbean set: one remote, coarser region (a small
    # Pacific NW-adjacent area, native max 13 vs. everyone else's 16-18)
    # dragged the global ceiling down to 13, so home port and everywhere else
    # started rendering an upscaled, blurry z13 tile instead of their own
    # real z16 imagery. The most common native max across regions is a much
    # better ceiling: a lone outlier no longer holds the rest of the country
    # hostage, and it still only 404s past its own real resolution for that
    # one outlier region specifically, exactly like a normal over-zoom would.
    max_zoom_native = Counter(maxzoom_values).most_common(1)[0][0] if maxzoom_values else 16
    return jsonify({
        'available': True,
        'format': fmt,
        'minZoom': min_zoom if min_zoom is not None else 0,
        'maxZoom': max_zoom_any if max_zoom_any is not None else 16,
        'maxNativeZoom': max_zoom_native,
        'bounds': bounds,
        'regionCount': len(files),
    })

# _ncds_lookup_tile used to open a brand-new sqlite3 connection against every
# single region .mbtiles file (47 of them, 22GB total -- well past this Pi's
# 3.7GB RAM, so most of that is cold on disk, not page-cache-resident) for
# EVERY tile request, then throw the connection away. A zoomed-in viewport
# needing a few dozen tiles meant 1000+ fresh SQLite file-opens hitting disk.
#
# _ncds_region_bounds() below caches each file's declared lon/lat bbox (read
# once, from the metadata table also used by ncds_meta()), so a tile whose
# bbox can't possibly overlap a region skips that file's query entirely.
# Bboxes still overlap at low zoom (see _ncds_lookup_tile's docstring), so
# this doesn't shrink the candidate list to one there -- but at the
# city/harbor zoom levels people actually navigate at, a tile's bbox is tiny
# and this cuts dozens of irrelevant multi-hundred-MB files out of every
# single request, which is where nearly all of the real win is.
#
# An earlier version of this also cached one shared, reused sqlite3
# connection per file (check_same_thread=False) to skip the file-open cost
# too. That caused a real production incident: Python's own docs are clear
# that check_same_thread=False only disables sqlite3's OWN safety check, it
# does not add any actual cross-thread locking -- and Flask's threaded=True
# dev server hands every concurrent request its own thread, so a normal
# chart pan (dozens of simultaneous tile requests) meant many threads
# hitting the SAME connection object at once. Observed result: threads
# piling up (16+ stuck at once) and one worker process pegging 2+ CPU cores
# for hours. Reverted to a plain, independent open-query-close per call
# below -- exactly the original's connection lifecycle, just gated by the
# bbox filter so far fewer files ever need to be opened.
_ncds_bounds_cache = {}

def _ncds_region_bounds(path):
    """(west, south, east, north) from this file's metadata, or None if
    unavailable -- cached after the first read since these files are static
    once downloaded. Independent short-lived connection, same as any other
    one-off metadata read (see ncds_meta()) -- deliberately NOT a shared
    connection reused across threads (see the incident note above)."""
    if path in _ncds_bounds_cache:
        return _ncds_bounds_cache[path]
    bounds = None
    conn = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    try:
        meta = dict(conn.execute('SELECT name, value FROM metadata').fetchall())
        if 'bounds' in meta:
            west, south, east, north = (float(v) for v in meta['bounds'].split(','))
            bounds = (west, south, east, north)
    except sqlite3.DatabaseError:
        bounds = None  # mid-download or otherwise corrupt -- treat as "can't tell, don't skip"
    finally:
        conn.close()
    _ncds_bounds_cache[path] = bounds
    return bounds

def _tile_bounds_lonlat(z, x, y):
    """Standard XYZ slippy-map tile -> (west, south, east, north) in degrees."""
    n = 2 ** z
    west = x / n * 360.0 - 180.0
    east = (x + 1) / n * 360.0 - 180.0
    north = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))
    south = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * (y + 1) / n))))
    return (west, south, east, north)

def _ncds_lookup_tile(files, z, x, y):
    """Best real tile at exactly this z/x/y across every region file, or
    None if nothing has a row there.
    Regions' rectangular bounding boxes overlap at low zoom even though
    their real detailed coverage doesn't -- NOAA's own MBTiles fill that
    whole rectangle with tiles, including a blank placeholder (~190 bytes)
    for the parts outside real coverage. So more than one region file can
    have a row at the same z/x/y, and taking the first hit (alphabetical
    file order) can return a neighboring region's blank placeholder instead
    of the real content sitting in the correct one. Checking every match
    and keeping the largest reliably picks the real tile: actual chart
    imagery compresses to KB, blank placeholders don't."""
    tms_row = (2 ** z - 1) - y  # MBTiles stores rows TMS-style; Leaflet requests XYZ
    tile_w, tile_s, tile_e, tile_n = _tile_bounds_lonlat(z, x, y)
    best = None
    for path in files:
        bounds = _ncds_region_bounds(path)
        if bounds is not None:
            west, south, east, north = bounds
            if tile_e < west or tile_w > east or tile_n < south or tile_s > north:
                continue  # this region's own bbox can't contain this tile -- skip the query
        conn = sqlite3.connect(path)
        try:
            row = conn.execute(
                'SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column=? AND tile_row=?',
                (z, x, tms_row)
            ).fetchone()
        except sqlite3.DatabaseError:
            continue  # mid-download or otherwise corrupt file -- skip, don't 500 the tile request
        finally:
            conn.close()
        if row is not None and (best is None or len(row[0]) > len(best)):
            best = row[0]
    return best

NCDS_OVERZOOM_MAX_LEVELS = 8  # how far up the ancestor chain to search before giving up on a missing tile

@app.route('/api/charts/ncds/tiles/<int:z>/<int:x>/<int:y>.png')
def ncds_tile(z, x, y):
    files = _ncds_files()
    if not files:
        return '', 404

    data = _ncds_lookup_tile(files, z, x, y)
    if data is not None:
        return Response(data, mimetype='image/png')

    # No tile at this exact z/x/y -- NOAA's own detailed rendering doesn't
    # cover every square inch of a region even within its own declared
    # maxzoom (spot-checked once: a region with 200k+ real z16 tiles still
    # had none within 150+ tiles of a specific Gulf-coast point that DOES
    # have real z15 coverage). Leaflet's maxNativeZoom already gives
    # "zoom past the edge, see an upscaled blurry tile" for free once a
    # whole REGION tops out at some zoom -- this is the same idea applied
    # per-tile instead of globally, for small gaps inside an otherwise-
    # detailed region. Walk up the pyramid to the nearest ancestor zoom
    # that DOES have a real tile, crop out the sub-square this tile
    # corresponds to, and scale it back up to 256x256.
    for k in range(1, NCDS_OVERZOOM_MAX_LEVELS + 1):
        pz = z - k
        if pz < 0:
            break
        tile_px = 256 >> k
        if tile_px < 1:
            break
        ancestor = _ncds_lookup_tile(files, pz, x >> k, y >> k)
        if ancestor is None:
            continue
        sub_x, sub_y = x & ((1 << k) - 1), y & ((1 << k) - 1)
        left, top = sub_x * tile_px, sub_y * tile_px
        img = Image.open(io.BytesIO(ancestor)).convert('RGBA')
        crop = img.resize((256, 256), Image.LANCZOS, box=(left, top, left + tile_px, top + tile_px))
        buf = io.BytesIO()
        crop.save(buf, format='PNG')
        return Response(buf.getvalue(), mimetype='image/png')

    return '', 404

@app.route('/api/charts/cells')
def chart_cells():
    cells = []
    if os.path.isdir(CHART_DATA_DIR):
        for name in sorted(os.listdir(CHART_DATA_DIR)):
            meta_path = os.path.join(CHART_DATA_DIR, name, 'meta.json')
            if os.path.isfile(meta_path):
                with open(meta_path) as f:
                    cells.append(json.load(f))
    return jsonify({'cells': cells})

@app.route('/api/charts/<cell>/<layer>')
def chart_layer(cell, layer):
    # cell/layer come straight off the URL -- restrict to exactly what
    # chart_tools.py can produce (send_from_directory itself blocks path
    # traversal; this just avoids serving anything that isn't a chart file).
    if not cell.isalnum() or not (layer == 'meta.json' or layer.endswith('.geojson')):
        return jsonify({'error': 'not found'}), 404
    cell_dir = os.path.join(CHART_DATA_DIR, cell)
    if not os.path.isdir(cell_dir):
        return jsonify({'error': 'unknown cell'}), 404
    return send_from_directory(cell_dir, layer)

# ─── O-Charts base layer (siloed addition) ─────────────────────────────────
# Third base source for the Chart tab, drawn on demand from the decrypted
# O-charts files in ~/ocharts/exported by ochart_tiles.py (and cached on disk
# under chart_data/ocharts_cache). Nothing here touches the NCDS code above;
# to back it out, delete this block, ochart_tiles.py and osenc_parse.py.
import ochart_tiles

@app.route('/api/charts/ocharts/meta')
def ocharts_meta():
    return jsonify(ochart_tiles.index_summary())

@app.route('/api/charts/ocharts/tiles/<int:z>/<int:x>/<int:y>.png')
def ocharts_tile(z, x, y):
    data = ochart_tiles.get_tile(z, x, y)
    if data is ochart_tiles.BUSY:
        return '', 503   # waited too long behind other tiles; the page retries it
    if data is None:
        return '', 404
    resp = Response(data, mimetype='image/png')
    resp.headers['Cache-Control'] = 'public, max-age=86400'
    return resp

# Aids/lights/bridges/hazards/areas/soundings for the current view -- fed into
# the Chart tab's existing overlay checkboxes while O-Charts is the base.
@app.route('/api/charts/ocharts/features')
def ocharts_features():
    try:
        z = int(request.args['z'])
        west, south, east, north = (float(request.args[k]) for k in ('west', 'south', 'east', 'north'))
    except (KeyError, ValueError):
        return jsonify({'error': 'z, west, south, east, north required'}), 400
    data = ochart_tiles.features_for_view(z, west, south, east, north)
    if data is None:
        return jsonify({'error': 'view too large'}), 400
    return jsonify(data)
# ─── end O-Charts siloed addition ──────────────────────────────────────────

# ─── Satellite base layer with on-disk tile cache (siloed addition) ────────
# Chart tab "Satellite" source. Tiles come from Esri World Imagery once, are
# kept under chart_data/satellite_cache, and are served from disk from then on
# (also when offline). The cache is shared by dev and prod and capped at
# SAT_CACHE_MAX_BYTES; when it grows past that, the least recently viewed
# tiles are deleted. To back out: delete this block and the frontend block.
SAT_CACHE_DIR = '/home/mikemc/dashboard-dev/chart_data/satellite_cache'
SAT_CACHE_MAX_BYTES = 5 * 1024**3
SAT_UPSTREAM = 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}'
_sat_session = requests.Session()
_sat_session.headers['User-Agent'] = 'ExitStrategy-dashboard/1.0'
_sat_new_tiles = 0
_sat_prune_lock = threading.Lock()

def _sat_prune():
    if not _sat_prune_lock.acquire(blocking=False):
        return
    try:
        files = []
        for root, _dirs, names in os.walk(SAT_CACHE_DIR):
            for n in names:
                p = os.path.join(root, n)
                try:
                    st = os.stat(p)
                except OSError:
                    continue
                files.append((st.st_mtime, st.st_size, p))
        total = sum(f[1] for f in files)
        if total <= SAT_CACHE_MAX_BYTES:
            return
        files.sort()  # oldest mtime (least recently viewed) first
        for _mt, size, p in files:
            if total <= SAT_CACHE_MAX_BYTES * 0.8:
                break
            try:
                os.remove(p)
                total -= size
            except OSError:
                pass
    finally:
        _sat_prune_lock.release()

@app.route('/api/charts/satellite/tiles/<int:z>/<int:x>/<int:y>.jpg')
def satellite_tile(z, x, y):
    global _sat_new_tiles
    if not (0 <= z <= 19 and 0 <= x < 2**z and 0 <= y < 2**z):
        return '', 404
    path = os.path.join(SAT_CACHE_DIR, str(z), str(x), f'{y}.jpg')
    try:
        with open(path, 'rb') as f:
            data = f.read()
        if time.time() - os.path.getmtime(path) > 86400:
            os.utime(path)  # mark as recently viewed so pruning keeps it
    except OSError:
        try:
            r = _sat_session.get(SAT_UPSTREAM.format(z=z, x=x, y=y), timeout=10)
        except requests.RequestException:
            return '', 503, {'Cache-Control': 'no-store'}  # offline and not cached
        if r.status_code != 200 or not r.headers.get('Content-Type', '').startswith('image/'):
            return '', 404, {'Cache-Control': 'no-store'}
        data = r.content
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = f'{path}.{os.getpid()}.{threading.get_ident()}.tmp'
            with open(tmp, 'wb') as f:
                f.write(data)
            os.replace(tmp, path)
            _sat_new_tiles += 1
            if _sat_new_tiles % 500 == 0:
                threading.Thread(target=_sat_prune, daemon=True).start()
        except OSError:
            pass
    resp = Response(data, mimetype='image/jpeg')
    resp.headers['Cache-Control'] = 'public, max-age=2592000'  # browser keeps it 30 days too
    return resp
# ─── end Satellite siloed addition ─────────────────────────────────────────

# ─── Street map tiles with on-disk cache (siloed addition) ─────────────────
# OpenStreetMap tiles for the square nav-station Chart page, fetched once and
# then served from chart_data/streets_cache (also offline), same scheme as the
# satellite cache above (2 GB cap, least recently viewed pruned first).
# OSM's tile policy asks for an identifying User-Agent and allows caching.
STREETS_CACHE_DIR = '/home/mikemc/dashboard-dev/chart_data/streets_cache'
STREETS_CACHE_MAX_BYTES = 2 * 1024**3
STREETS_UPSTREAM = 'https://tile.openstreetmap.org/{z}/{x}/{y}.png'
_streets_session = requests.Session()
_streets_session.headers['User-Agent'] = 'ExitStrategy-boat-dashboard/1.0 (private, single user)'
_streets_new_tiles = 0
_streets_prune_lock = threading.Lock()

def _streets_prune():
    if not _streets_prune_lock.acquire(blocking=False):
        return
    try:
        files = []
        for root, _dirs, names in os.walk(STREETS_CACHE_DIR):
            for n in names:
                p = os.path.join(root, n)
                try:
                    st = os.stat(p)
                except OSError:
                    continue
                files.append((st.st_mtime, st.st_size, p))
        total = sum(f[1] for f in files)
        if total <= STREETS_CACHE_MAX_BYTES:
            return
        files.sort()
        for _mt, size, p in files:
            if total <= STREETS_CACHE_MAX_BYTES * 0.8:
                break
            try:
                os.remove(p)
                total -= size
            except OSError:
                pass
    finally:
        _streets_prune_lock.release()

@app.route('/api/charts/streets/tiles/<int:z>/<int:x>/<int:y>.png')
def streets_tile(z, x, y):
    global _streets_new_tiles
    if not (0 <= z <= 19 and 0 <= x < 2**z and 0 <= y < 2**z):
        return '', 404
    path = os.path.join(STREETS_CACHE_DIR, str(z), str(x), f'{y}.png')
    try:
        with open(path, 'rb') as f:
            data = f.read()
        if time.time() - os.path.getmtime(path) > 86400:
            os.utime(path)
    except OSError:
        try:
            r = _streets_session.get(STREETS_UPSTREAM.format(z=z, x=x, y=y), timeout=10)
        except requests.RequestException:
            return '', 503, {'Cache-Control': 'no-store'}
        if r.status_code != 200 or not r.headers.get('Content-Type', '').startswith('image/'):
            return '', 404, {'Cache-Control': 'no-store'}
        data = r.content
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = f'{path}.{os.getpid()}.{threading.get_ident()}.tmp'
            with open(tmp, 'wb') as f:
                f.write(data)
            os.replace(tmp, path)
            _streets_new_tiles += 1
            if _streets_new_tiles % 500 == 0:
                threading.Thread(target=_streets_prune, daemon=True).start()
        except OSError:
            pass
    resp = Response(data, mimetype='image/png')
    resp.headers['Cache-Control'] = 'public, max-age=604800'
    return resp
# ─── end Street map tiles siloed addition ──────────────────────────────────

# ─── Merged NOAA + O-Charts base (siloed addition) ─────────────────────────
# One base layer for the Chart tab: NOAA NCDS drawn on top of O-Charts. NCDS
# tiles are transparent outside NOAA coverage (e.g. BVI), so wherever NOAA has
# the area it wins and O-Charts only shows through the gaps. Reuses the NCDS
# helpers above and ochart_tiles without changing either; to back it out,
# delete this block and point loadNcdsBase() back at /api/charts/ncds/tiles.
#
# NOAA past its native zoom is only trusted a couple of levels deep: in the
# Bahamas NCDS has nothing but small-scale charts, and a z8 tile blown up to
# z14 is giant lettering -- there the real O-Charts detail is used instead,
# and the deep upscale is only a last resort when O-Charts has nothing.
MERGED_NOAA_OVERZOOM = 2

def _merged_ncds_image(files, z, x, y, max_levels):
    """NCDS tile (RGBA Image) at z/x/y, upscaled from an ancestor at most
    max_levels up -- same crop-and-scale as ncds_tile() -- or None."""
    for k in range(0, max_levels + 1):
        if z - k < 0:
            break
        data = _ncds_lookup_tile(files, z - k, x >> k, y >> k)
        if data is None:
            continue
        img = Image.open(io.BytesIO(data)).convert('RGBA')
        if k == 0:
            return img
        tile_px = 256 >> k
        left, top = (x & ((1 << k) - 1)) * tile_px, (y & ((1 << k) - 1)) * tile_px
        return img.resize((256, 256), Image.LANCZOS, box=(left, top, left + tile_px, top + tile_px))
    return None

def _merged_png(img):
    buf = io.BytesIO()
    img.save(buf, format='PNG')
    resp = Response(buf.getvalue(), mimetype='image/png')
    resp.headers['Cache-Control'] = 'public, max-age=86400'
    return resp

@app.route('/api/charts/merged/tiles/<int:z>/<int:x>/<int:y>.png')
def merged_tile(z, x, y):
    files = _ncds_files()
    noaa = _merged_ncds_image(files, z, x, y, MERGED_NOAA_OVERZOOM) if files else None
    if noaa is not None and noaa.getchannel('A').getextrema()[0] == 255:
        return _merged_png(noaa)   # NOAA covers the whole tile -- no need to draw O-Charts

    oc = ochart_tiles.get_tile(z, x, y) if ochart_tiles.MIN_ZOOM <= z <= ochart_tiles.MAX_ZOOM else None
    if oc is ochart_tiles.BUSY:
        return '', 503   # the page retries it
    if oc is not None:
        base = Image.open(io.BytesIO(oc)).convert('RGBA')
        if noaa is not None:
            base.alpha_composite(noaa)
        return _merged_png(base)
    if noaa is not None:
        return _merged_png(noaa)
    if files:
        deep = _merged_ncds_image(files, z, x, y, NCDS_OVERZOOM_MAX_LEVELS)
        if deep is not None:
            return _merged_png(deep)
    return '', 404

# O-Charts aids/soundings/etc. for the view, minus anything inside a NOAA ENC
# cell -- the page still loads those cells itself, so NOAA wins the overlap.
_merged_cell_bounds = None

def _merged_noaa_cell_bounds():
    global _merged_cell_bounds
    if _merged_cell_bounds is None:
        boxes = []
        if os.path.isdir(CHART_DATA_DIR):
            for name in os.listdir(CHART_DATA_DIR):
                try:
                    with open(os.path.join(CHART_DATA_DIR, name, 'meta.json')) as f:
                        b = json.load(f).get('bounds')
                except (OSError, ValueError):
                    continue
                if b:
                    boxes.append((b['west'], b['south'], b['east'], b['north']))
        _merged_cell_bounds = boxes
    return _merged_cell_bounds

def _merged_feature_point(geom):
    """A representative lon/lat for a feature: the point itself, or the middle
    of a polygon's bounding box."""
    coords = geom.get('coordinates')
    if geom.get('type') == 'Point':
        return coords[0], coords[1]
    pts = []
    def walk(c):
        if c and isinstance(c[0], (int, float)):
            pts.append(c)
        else:
            for sub in c:
                walk(sub)
    walk(coords)
    if not pts:
        return None
    xs, ys = [p[0] for p in pts], [p[1] for p in pts]
    return (min(xs) + max(xs)) / 2, (min(ys) + max(ys)) / 2

@app.route('/api/charts/merged/features')
def merged_features():
    try:
        z = int(request.args['z'])
        west, south, east, north = (float(request.args[k]) for k in ('west', 'south', 'east', 'north'))
    except (KeyError, ValueError):
        return jsonify({'error': 'z, west, south, east, north required'}), 400
    data = ochart_tiles.features_for_view(z, west, south, east, north)
    if data is None:
        return jsonify({'error': 'view too large'}), 400
    noaa = [b for b in _merged_noaa_cell_bounds()
            if not (b[0] > east or b[2] < west or b[1] > north or b[3] < south)]
    if noaa:
        for fc in data['layers'].values():
            kept = []
            for feat in fc['features']:
                p = _merged_feature_point(feat['geometry'])
                if p is None or not any(b[0] <= p[0] <= b[2] and b[1] <= p[1] <= b[3] for b in noaa):
                    kept.append(feat)
            fc['features'] = kept
    return jsonify(data)
# ─── end merged NOAA + O-Charts siloed addition ─────────────────────────────

# ─── MOB / man overboard marks (siloed addition) ───────────────────────────
MOB_MARKS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'mob_marks.json')
MOB_MARKS_LOCK = threading.Lock()

def load_mob_marks():
    with MOB_MARKS_LOCK:
        if os.path.exists(MOB_MARKS_FILE):
            with open(MOB_MARKS_FILE) as f:
                return json.load(f)
    return []

def save_mob_marks(marks):
    with MOB_MARKS_LOCK:
        with open(MOB_MARKS_FILE, 'w') as f:
            json.dump(marks, f)

@app.route('/api/mob/marks')
def mob_marks_route():
    return jsonify(load_mob_marks())

@app.route('/api/mob/mark', methods=['POST'])
def mob_mark():
    # Always the boat's own live GPS fix, not a client-supplied position --
    # a MOB mark is only meaningful if it's the vessel's actual position at
    # the moment of the button press, same reasoning as anchor_drop()'s
    # default (dashboard_api.py's get_gps_position/GPS_STALE_THRESHOLD_S).
    pos = get_gps_position(max_age_s=GPS_STALE_THRESHOLD_S)
    if pos is None:
        return jsonify({'error': 'No live GPS position available (missing or stale)'}), 503
    lat, lon = pos
    mark = {'id': uuid.uuid4().hex, 'lat': lat, 'lon': lon, 't': datetime.now(timezone.utc).isoformat()}
    marks = load_mob_marks()
    marks.append(mark)
    save_mob_marks(marks)
    return jsonify(mark)

@app.route('/api/mob/marks/<mark_id>', methods=['DELETE'])
def mob_clear(mark_id):
    marks = [m for m in load_mob_marks() if m['id'] != mark_id]
    save_mob_marks(marks)
    return jsonify({'ok': True})
# ─── end MOB siloed addition ────────────────────────────────────────────────

# ─── Wind velocity overlay (siloed addition) ────────────────────────────────
# Hardcoded to the dashboard-dev tree, same reasoning as CHART_DATA_DIR/
# NCDS_DIR above -- this file also runs as a deployed copy at
# /home/mikemc/dashboard_api.py, where a path derived from __file__ would
# resolve to the wrong directory (wind_grid.py only exists in dashboard-dev).
# Both the dev and prod copies of this file end up sharing the same cache
# file/script this way, so only one of them actually needs to do the fetch.
WIND_DIR = '/home/mikemc/dashboard-dev'
WIND_DATA_DIR = os.path.join(WIND_DIR, 'chart_data', 'wind')
WIND_MANIFEST_PATH = os.path.join(WIND_DATA_DIR, 'manifest.json')
WIND_SCRIPT_PATH = os.path.join(WIND_DIR, 'wind_grid.py')
WIND_CHECK_INTERVAL_S = 1800  # GFS only updates every 6h -- this just polls for a new run

def wind_monitor_loop():
    while True:
        try:
            subprocess.run(['python3', WIND_SCRIPT_PATH, 'fetch-if-stale', WIND_DATA_DIR],
                            capture_output=True, timeout=180, check=False)
        except Exception:
            pass
        time.sleep(WIND_CHECK_INTERVAL_S)

threading.Thread(target=wind_monitor_loop, daemon=True).start()

def _load_wind_manifest():
    if not os.path.exists(WIND_MANIFEST_PATH):
        return None
    with open(WIND_MANIFEST_PATH) as f:
        return json.load(f)

@app.route('/api/wind/manifest')
def wind_manifest():
    manifest = _load_wind_manifest()
    if manifest is None:
        return jsonify({'error': 'wind data not yet available'}), 503
    return jsonify(manifest)

@app.route('/api/wind/velocity')
def wind_velocity():
    manifest = _load_wind_manifest()
    if manifest is None:
        return jsonify({'error': 'wind data not yet available'}), 503
    try:
        hour = int(request.args.get('hour', 0))
    except (TypeError, ValueError):
        return jsonify({'error': 'hour must be an integer'}), 400
    if hour not in {f['hour'] for f in manifest['forecasts']}:
        return jsonify({'error': f'hour {hour} not in this cycle -- see /api/wind/manifest'}), 404
    filename = f"wind_{manifest['cycle']}_f{hour:03d}.json"
    return send_from_directory(WIND_DATA_DIR, filename)

# On-demand single-hour/single-region fetch for wherever the Chart tab is
# panned to outside wind_grid.py's fixed BBOX (Gulf/Caribbean) -- GFS itself
# is a global model, that box is just what's pre-fetched on a schedule for
# instant loading. Live NOMADS round-trip + GDAL conversion in the request
# path (a few seconds), so this is deliberately single-hour rather than the
# full 5-day sweep fetch() does -- fetching 21 hours live every time someone
# pans somewhere new would feel like a real stall; the frontend re-fetches
# just the currently-selected hour again if the slider moves while away from
# the home region (see setWindHourByIndex() in static-src/index.html).
WIND_REGION_CACHE_DIR = os.path.join(WIND_DATA_DIR, 'regions')
WIND_REGION_ROUND_DEG = 10  # snaps requested bboxes to a coarser grid so nearby pans reuse the same cache entry

def _round_region_bbox(west, east, north, south):
    r = lambda v: round(v / WIND_REGION_ROUND_DEG) * WIND_REGION_ROUND_DEG
    return r(west), r(east), r(north), r(south)

@app.route('/api/wind/velocity_region')
def wind_velocity_region():
    manifest = _load_wind_manifest()
    if manifest is None:
        return jsonify({'error': 'wind data not yet available'}), 503
    try:
        hour = int(request.args.get('hour', 0))
        west = float(request.args.get('west'))
        east = float(request.args.get('east'))
        north = float(request.args.get('north'))
        south = float(request.args.get('south'))
    except (TypeError, ValueError):
        return jsonify({'error': 'hour/west/east/north/south must be numbers'}), 400
    if not (-179 <= west < east <= 179 and -85 <= south < north <= 85):
        return jsonify({'error': 'bbox out of range or invalid'}), 400

    west, east, north, south = _round_region_bbox(west, east, north, south)
    os.makedirs(WIND_REGION_CACHE_DIR, exist_ok=True)
    filename = f"wind_{manifest['cycle']}_f{hour:03d}_{west}_{east}_{north}_{south}.json"
    out_path = os.path.join(WIND_REGION_CACHE_DIR, filename)
    if not os.path.exists(out_path):
        # Cheap self-cleaning -- drop any cached region from an older cycle
        # whenever a new one gets requested, rather than growing forever.
        for path in glob.glob(os.path.join(WIND_REGION_CACHE_DIR, 'wind_*.json')):
            if not os.path.basename(path).startswith(f"wind_{manifest['cycle']}_"):
                os.remove(path)
        result = subprocess.run(
            ['python3', WIND_SCRIPT_PATH, 'fetch-region', out_path, manifest['cycle'], str(hour),
             str(west), str(east), str(north), str(south)],
            capture_output=True, timeout=60, check=False,
        )
        if result.returncode != 0 or not os.path.exists(out_path):
            return jsonify({'error': 'failed to fetch wind data for this region'}), 502
    return send_from_directory(WIND_REGION_CACHE_DIR, filename)
# ─── end wind velocity siloed addition ──────────────────────────────────────

# ─── Reference library (siloed addition) ────────────────────────────────────
# Static reference PDFs (NGA Atlas of Pilot Charts, Pub. 249 Sight Reduction
# Tables) for the Reference tab. Fetched once by hand into ~/reference_docs
# (outside dashboard-dev/chart_data -- these aren't generated/gitignored data,
# just a small fixed set of downloaded documents), not periodically refreshed
# the way live weather data is.
REFERENCE_DOCS_DIR = '/home/mikemc/reference_docs'
REFERENCE_CATEGORIES = {'pilot_charts', 'celestial_navigation', 'sailing_directions', 'navigation_rules', 'list_of_lights', 'chart_no1'}

@app.route('/api/reference/<category>/<filename>')
def reference_file(category, filename):
    if category not in REFERENCE_CATEGORIES or not filename.lower().endswith('.pdf') or '/' in filename or '..' in filename:
        return jsonify({'error': 'not found'}), 404
    category_dir = os.path.join(REFERENCE_DOCS_DIR, category)
    if not os.path.isfile(os.path.join(category_dir, filename)):
        return jsonify({'error': 'not found'}), 404
    return send_from_directory(category_dir, filename)
# ─── end reference library siloed addition ──────────────────────────────────

# ─── Tides & Currents (siloed addition) ─────────────────────────────────────
# Station list + predictions are pre-downloaded by tide_tools.py (harmonic,
# computed in advance -- same "cache once, read locally forever" reasoning as
# the NCDS/ENC chart data above), so /stations and /predictions never touch
# the network themselves. /live is the one exception: a direct proxy to NOAA
# CO-OPS's real-time observation endpoint, deliberately with no stale-data
# fallback (unlike _weather_cache above) -- on any failure (no connection, or
# this particular station just has no real-time sensor) it 502s, and the
# frontend takes that as "hide this," not "show old data."
TIDES_DATA_DIR = '/home/mikemc/dashboard-dev/chart_data/tides'
TIDES_PRED_DIR = os.path.join(TIDES_DATA_DIR, 'predictions')
NOAA_DATAGETTER = 'https://api.tidesandcurrents.noaa.gov/api/prod/datagetter'
TIDES_LIVE_CACHE_TTL_S = 300
_tides_live_cache = {}  # station id -> {'data': {...}, 'fetched_at': epoch seconds}

# tides_stations()/tides_current_directions() used to re-read and JSON-parse
# every one of the ~3,850 prediction files (177MB+) on every single request --
# 40-55s to check the Tides & Currents box. tide_tools.py syncs these in bulk,
# offline, not live, so an in-memory cache is safe: rebuilt only if the
# predictions dir's mtime changes (a resync) or TIDES_STATION_CACHE_TTL_S
# elapses (belt-and-suspenders for a resync that overwrites files in place
# without touching the dir's own mtime).
TIDES_STATION_CACHE_TTL_S = 6 * 3600
_tides_station_cache = {'built_at': 0, 'dir_mtime': None, 'stations': [], 'current_events': {}}
# A cold rebuild reads and JSON-parses all ~3,850 prediction files -- measured
# ~10s on this Pi. Without a lock, every request that lands while the cache is
# stale (at the 6-hour mark, or right after a resync) would independently
# redo that same 10s scan concurrently under Flask's threaded=True -- bounded
# and self-resolving, not the same failure mode as the earlier tile-cache
# incident, but the same class of risk on the same box, so guarding against
# it here too. Double-checked: the cheap freshness check runs lock-free on
# every call (the common case), only the actual rebuild is serialized.
_tides_station_cache_lock = threading.Lock()

def _load_tides_station_cache():
    try:
        dir_mtime = os.path.getmtime(TIDES_PRED_DIR)
    except OSError:
        dir_mtime = None
    now = time.time()
    if (_tides_station_cache['dir_mtime'] == dir_mtime
            and now - _tides_station_cache['built_at'] < TIDES_STATION_CACHE_TTL_S):
        return
    with _tides_station_cache_lock:
        # Re-check: another thread may have already rebuilt while this one
        # was waiting for the lock.
        if (_tides_station_cache['dir_mtime'] == dir_mtime
                and now - _tides_station_cache['built_at'] < TIDES_STATION_CACHE_TTL_S):
            return
        _rebuild_tides_station_cache(dir_mtime, now)

def _rebuild_tides_station_cache(dir_mtime, now):
    stations = []
    current_events = {}
    if dir_mtime is not None:
        for name in os.listdir(TIDES_PRED_DIR):
            if not name.endswith('.json'):
                continue
            try:
                with open(os.path.join(TIDES_PRED_DIR, name)) as f:
                    d = json.load(f)
                station = {'id': d['id'], 'name': d['name'], 'lat': d['lat'], 'lon': d['lon'], 'type': d['type']}
                events = d.get('events')
                # Every event in a station's cp list carries the same
                # meanFloodDir/meanEbbDir (it's a property of the station, not
                # the individual event) -- the first one is as good as any.
                # isinstance guard: tide_tools.py normalizes NOAA's occasional
                # "Currents are weak and variable" string response to [] now, but
                # this stays as a second line of defense against any cache file
                # written before that fix, or any other future shape surprise --
                # one bad file must never take the whole endpoint down again.
                if d['type'] == 'current' and isinstance(events, list) and events and isinstance(events[0], dict):
                    station['flood_dir'] = events[0].get('meanFloodDir')
                    # Keeping the raw event dicts here held ~1GB+ in memory
                    # across ~1,600 current stations (734,827 events total,
                    # each event was a 7-key dict -- Type/meanFloodDir/Bin/
                    # meanEbbDir/Time/Depth/Velocity_Major -- but
                    # _current_phase_direction() below only ever reads Time
                    # and Type per event, plus meanFloodDir/meanEbbDir once
                    # per station, not per event. Down to a (time, type)
                    # tuple per event -- discards Bin/Depth/Velocity_Major
                    # entirely and the per-event flood/ebb dir duplication --
                    # and pre-sorted once here instead of on every request
                    # (_current_phase_direction() used to re-sort on every
                    # single call). NOTE: flood_dir/ebb_dir here deliberately
                    # come from the chronologically-FIRST event (post-sort),
                    # matching _current_phase_direction()'s old `evs[0]` --
                    # NOT the same source as station['flood_dir'] above
                    # (which reads the file's raw, unsorted events[0]). A
                    # station with multiple depth bins can genuinely have
                    # different flood/ebb readings per bin, so those two
                    # fields have always picked different "first" events for
                    # two different features (the static map marker vs. this
                    # live current-direction lookup) -- preserved exactly as
                    # it was, not something this trim should change.
                    events_by_time = sorted(events, key=lambda e: e['Time'])
                    current_events[d['id']] = {
                        'flood_dir': events_by_time[0].get('meanFloodDir'),
                        'ebb_dir': events_by_time[0].get('meanEbbDir'),
                        'events': [(e['Time'], e['Type']) for e in events_by_time],
                    }
                stations.append(station)
            except (json.JSONDecodeError, KeyError, OSError):
                continue
    _tides_station_cache['stations'] = stations
    _tides_station_cache['current_events'] = current_events
    _tides_station_cache['dir_mtime'] = dir_mtime
    _tides_station_cache['built_at'] = now

@app.route('/api/tides/stations')
def tides_stations():
    # Only ever the subset tide_tools.py sync has actually cached predictions
    # for -- a station in NOAA's full index with nothing synced would just be
    # a marker that 404s the moment it's clicked.
    _load_tides_station_cache()
    return jsonify(_tides_station_cache['stations'])

@app.route('/api/tides/predictions')
def tides_predictions():
    station = request.args.get('station', '')
    if not station.isalnum():
        return jsonify({'error': 'invalid station id'}), 400
    path = os.path.join(TIDES_PRED_DIR, f'{station}.json')
    if not os.path.isfile(path):
        return jsonify({'error': 'no cached predictions for this station -- run tide_tools.py sync'}), 404
    with open(path) as f:
        return jsonify(json.load(f))

@app.route('/api/tides/live')
def tides_live():
    station = request.args.get('station', '')
    if not station.isalnum():
        return jsonify({'error': 'invalid station id'}), 400
    cached = _tides_live_cache.get(station)
    if cached and (time.time() - cached['fetched_at'] < TIDES_LIVE_CACHE_TTL_S):
        return jsonify(cached['data'])

    station_type = 'tide'
    pred_path = os.path.join(TIDES_PRED_DIR, f'{station}.json')
    if os.path.isfile(pred_path):
        with open(pred_path) as f:
            station_type = json.load(f).get('type', 'tide')

    params = dict(station=station, application='exit-strategy-dashboard', date='latest',
                  units='english', time_zone='lst_ldt', format='json')
    params.update({'product': 'water_level', 'datum': 'MLLW'} if station_type == 'tide' else {'product': 'currents'})
    try:
        d = requests.get(NOAA_DATAGETTER, params=params, timeout=6).json()
        if 'error' in d or not d.get('data'):
            raise RuntimeError((d.get('error') or {}).get('message', 'no live data'))
        latest = d['data'][-1]
        data = ({'time': latest['t'], 'value': latest.get('v')} if station_type == 'tide'
                else {'time': latest['t'], 'speed': latest.get('s'), 'direction': latest.get('d')})
        _tides_live_cache[station] = {'data': data, 'fetched_at': time.time()}
        return jsonify(data)
    except Exception as e:
        return jsonify({'error': str(e)}), 502

def _current_phase_direction(station_events, now_str):
    """Which way a current station is running right now, derived from its
    cached flood/ebb/slack event list -- NOAA only gives event TIMES (not a
    continuous direction feed), so "now" always falls between two events.
    The direction is whichever of flood/ebb the *most recent past* event
    started, since the current keeps running that way (just decelerating)
    until the next slack; if the most recent event was itself a slack, the
    current has already begun turning into whatever direction comes *next*.
    Timestamps are plain 'YYYY-MM-DD HH:MM' strings (zero-padded, same
    time_zone=lst_ldt convention as everywhere else in this feature), so
    lexical comparison is chronological comparison -- no datetime parsing
    needed.

    station_events is the {'flood_dir', 'ebb_dir', 'events': [(time, type), ...]}
    shape _rebuild_tides_station_cache() builds -- events pre-sorted and
    trimmed to just (time, type) there, since this runs on every request
    for every current station and the full per-event dicts (Bin/Depth/
    Velocity_Major/meanFloodDir/meanEbbDir on every single event, when only
    one station-level flood/ebb dir is ever used) cost ~1GB across ~1,600
    stations' worth of cached predictions for data never read here."""
    if not station_events or not station_events.get('events'):
        return None
    evs = station_events['events']
    prev, nxt = None, None
    for t, typ in evs:
        if t <= now_str:
            prev = typ
        elif nxt is None:
            nxt = typ
    phase = prev if prev in ('flood', 'ebb') else (nxt if nxt in ('flood', 'ebb') else None)
    if phase == 'flood':
        return station_events.get('flood_dir')
    if phase == 'ebb':
        return station_events.get('ebb_dir')
    return None

@app.route('/api/tides/current_directions')
def tides_current_directions():
    # Deliberately not the same lazy-per-popup pattern as predictions/live --
    # a marker's rotation has to be right without opening its popup, so this
    # computes phase for every synced current station in one request. All
    # from the in-memory station cache (see _load_tides_station_cache above),
    # so this never touches the network or disk beyond an occasional resync.
    _load_tides_station_cache()
    now_str = datetime.now().strftime('%Y-%m-%d %H:%M')
    directions = {}
    for station_id, station_events in _tides_station_cache['current_events'].items():
        direction = _current_phase_direction(station_events, now_str)
        if direction is not None:
            directions[station_id] = direction
    return jsonify(directions)
# ─── end tides & currents siloed addition ───────────────────────────────────

# ─── Anchor watch tide + depth trend (siloed addition 2026-11-28) ───────────
# /api/anchor/tide_depth for the Anchor Watch page: the nearest synced NOAA
# tide station to the boat (GPS, else the anchor, else the last tide-resync
# position), its predicted height now (cosine interpolation between the cached
# high/low events, NOAA's usual method), rising/falling, the next highs/lows,
# a predicted-height curve, and the last N hours of depth under the keel from
# mqtt_readings_1m (boat/nav/depth + the sounder's keel offset), plus the depth
# projected forward from the tide (depth now + tide(t) - tide(now)).
# Prediction times are the station's local time (lst_ldt); parsed in the Pi's
# local zone, which matches for Florida stations. To back out: delete this
# block and the "Anchor tide + depth trend" HTML/CSS/JS in index.html.
ANCHOR_TIDE_MAX_NM = 30
ANCHOR_DEPTH_BUCKET_MIN = 5


def _anchor_tide_pos():
    pos = get_gps_position(max_age_s=300)
    if pos:
        return pos, 'GPS'
    st = load_anchor_state()
    if st.get('anchor_lat') is not None:
        return (st['anchor_lat'], st['anchor_lon']), 'anchor'
    try:
        with open(os.path.join(TIDES_DATA_DIR, 'last_resync_pos.json')) as f:
            p = json.load(f)
        return (p['lat'], p['lon']), 'last known position'
    except Exception:
        return None, None


def _tide_ts(s):
    return time.mktime(datetime.strptime(s, '%Y-%m-%d %H:%M').timetuple())


def _tide_height_at(events, ts):
    """Cosine interpolation between the hi/lo events around ts (events: [(ts, ft, 'H'|'L')], sorted)."""
    for (t0, v0, _), (t1, v1, _) in zip(events, events[1:]):
        if t0 <= ts <= t1:
            f = (1 - math.cos(math.pi * (ts - t0) / (t1 - t0))) / 2
            return v0 + (v1 - v0) * f
    return None


@app.route('/api/anchor/tide_depth')
def anchor_tide_depth():
    try:
        hours = max(1, min(72, float(request.args.get('hours', 24))))
    except ValueError:
        hours = 24
    ahead_h = max(6, min(24, hours / 2))
    try:   # explicit look-ahead (2026-11-28, tide panel shows -6 h..+18 h)
        if request.args.get('ahead'):
            ahead_h = max(1, min(48, float(request.args['ahead'])))
    except ValueError:
        pass
    now = time.time()
    out = {'now': now, 'hours': hours, 'ahead_hours': ahead_h}
    pos, src = _anchor_tide_pos()
    # Tide
    if pos:
        _load_tides_station_cache()
        lat, lon = pos
        best = None
        for s in _tides_station_cache['stations']:
            if s.get('type') != 'tide':
                continue
            d = math.hypot((s['lat'] - lat) * 60, (s['lon'] - lon) * 60 * math.cos(math.radians(lat)))
            if d <= ANCHOR_TIDE_MAX_NM and (best is None or d < best[0]):
                best = (d, s)
        if best:
            try:
                with open(os.path.join(TIDES_PRED_DIR, f"{best[1]['id']}.json")) as f:
                    pd = json.load(f)
                evs = sorted((_tide_ts(e['t']), float(e['v']), e.get('type')) for e in pd.get('events') or []
                             if e.get('type') in ('H', 'L'))
                h_now = _tide_height_at(evs, now)
                if h_now is not None:
                    h_soon = _tide_height_at(evs, now + 600)
                    nxt = [e for e in evs if e[0] > now][:4]
                    prev = [e for e in evs if e[0] <= now][-1:]
                    step = 900
                    curve = []
                    t = now - hours * 3600
                    t -= t % step
                    while t <= now + ahead_h * 3600:
                        h = _tide_height_at(evs, t)
                        if h is not None:
                            curve.append([int(t), round(h, 2)])
                        t += step
                    out['tide'] = {
                        'station': {'id': pd['id'], 'name': pd['name'], 'dist_nm': round(best[0], 1)},
                        'position_from': src,
                        'height_ft': round(h_now, 2),
                        'rising': h_soon is not None and h_soon > h_now,
                        'rate_ft_h': round(((h_soon or h_now) - h_now) * 6, 2),
                        'prev': [{'ts': e[0], 'ft': e[1], 'type': e[2]} for e in prev],
                        'next': [{'ts': e[0], 'ft': e[1], 'type': e[2]} for e in nxt],
                        'curve': curve,
                        'data_until': evs[-1][0] if evs else None,
                    }
                else:
                    out['tide_error'] = f"No predictions for now at {pd['name']} -- tide cache needs a resync"
            except Exception as e:
                out['tide_error'] = f'tide predictions unreadable: {e}'
        else:
            out['tide_error'] = f'No synced tide station within {ANCHOR_TIDE_MAX_NM} nm'
    else:
        out['tide_error'] = 'No position'
    if request.args.get('tide_only'):   # radar tide overlay (2026-11-28): skip the depth query
        return jsonify(out)
    # Depth under keel, now and history
    with mqtt_lock:
        drec = mqtt_state['topics'].get('boat/nav/depth')
        orec = mqtt_state['topics'].get('boat/nav/depth_offset')
    try:
        off = float(orec['value']) if orec else 0.0
    except (TypeError, ValueError):
        off = 0.0
    out['depth_offset_m'] = off
    try:
        dnow = float(drec['value']) + off if drec else None
        if drec and now - datetime.fromisoformat(drec['time']).timestamp() > 120:
            dnow = None
    except (TypeError, ValueError, KeyError):
        dnow = None
    out['depth_m'] = dnow
    hist = []
    try:
        db = get_boat_db()
        c = db.cursor()
        c.execute("SELECT id FROM mqtt_topics WHERE topic='boat/nav/depth'")
        row = c.fetchone()
        if row:
            b = ANCHOR_DEPTH_BUCKET_MIN * 60
            c.execute(f"""SELECT FLOOR(UNIX_TIMESTAMP(minute_ts)/{b})*{b} AS bt, SUM(sum_value)/SUM(n), MIN(min_value)
                          FROM mqtt_readings_1m WHERE topic_id=%s AND minute_ts >= FROM_UNIXTIME(%s)
                          GROUP BY bt ORDER BY bt""", (row[0], int(now - hours * 3600)))
            hist = [[int(bt) + b // 2, round(float(avg) + off, 2), round(float(mn) + off, 2)]
                    for bt, avg, mn in c.fetchall() if avg is not None and float(avg) > 0]
        db.close()
    except Exception as e:
        out['depth_error'] = str(e)
    out['depth_history'] = hist
    # Projection from the tide
    tide = out.get('tide')
    if tide and dnow is not None:
        ft2m = 0.3048
        h0 = tide['height_ft']
        out['depth_projection'] = [[t, round(dnow + (h - h0) * ft2m, 2)] for t, h in tide['curve'] if t >= now - 900]
        lows = [e for e in tide['next'] if e['type'] == 'L']
        if lows:
            out['depth_at_next_low_m'] = round(dnow + (lows[0]['ft'] - h0) * ft2m, 2)
            out['next_low_ts'] = lows[0]['ts']
        proj = [d for t, d in out['depth_projection'] if t <= now + 24 * 3600]
        if proj:
            out['depth_min_24h_m'] = min(proj)
    return jsonify(out)
# ─── end Anchor watch tide + depth trend siloed addition ────────────────────

# ─── Garmin watch anchor feed (siloed addition 2026-11-28) ──────────────────
# /api/watch/anchor: one small JSON document for the Quatix "Anchor Watch"
# Connect IQ app (~/garmin-anchor-watch). The watch fetches it through the
# Garmin Connect phone app, so it is kept small (Connect IQ background
# memory is tight): anchor on/off, distance and bearing from the anchor,
# swing radius, alarm flags (same tests as anchor_monitor_loop), depth under
# keel, GPS age, wind speed, tide now / next, and the last ~40 trail points as
# metre offsets from the anchor. Read-only. To back out: delete this block.
WATCH_TRAIL_POINTS = 40
_watch_tide_cache = {'t': 0, 'pos': None, 'data': None}


def _watch_tide(pos):
    now = time.time()
    c = _watch_tide_cache
    if c['data'] is not None and now - c['t'] < 300 and c['pos'] and pos and \
            abs(c['pos'][0] - pos[0]) < 0.05 and abs(c['pos'][1] - pos[1]) < 0.05:
        return c['data']
    data = None
    try:
        _load_tides_station_cache()
        lat, lon = pos
        best = None
        for s in _tides_station_cache['stations']:
            if s.get('type') != 'tide':
                continue
            d = math.hypot((s['lat'] - lat) * 60, (s['lon'] - lon) * 60 * math.cos(math.radians(lat)))
            if d <= ANCHOR_TIDE_MAX_NM and (best is None or d < best[0]):
                best = (d, s)
        if best:
            with open(os.path.join(TIDES_PRED_DIR, f"{best[1]['id']}.json")) as f:
                pd = json.load(f)
            evs = sorted((_tide_ts(e['t']), float(e['v']), e.get('type')) for e in pd.get('events') or []
                         if e.get('type') in ('H', 'L'))
            h = _tide_height_at(evs, now)
            if h is not None:
                h2 = _tide_height_at(evs, now + 600)
                nxt = next((e for e in evs if e[0] > now), None)
                data = {'ft': round(h, 1), 'rising': bool(h2 is not None and h2 > h), 'stn': pd['name'][:24]}
                if nxt:
                    data.update(next_type=nxt[2], next_ts=int(nxt[0]), next_ft=round(nxt[1], 1))
    except Exception as e:
        print(f'_watch_tide: {e}', flush=True)
    c.update(t=now, pos=pos, data=data)
    return data


@app.route('/api/watch/anchor')
def watch_anchor():
    now = time.time()
    state = load_anchor_state()
    gps_age = get_gps_age_s()
    pos = get_gps_position(max_age_s=GPS_STALE_THRESHOLD_S)
    with mqtt_lock:
        t = mqtt_state['topics']
        rec = {k: t.get(k) for k in ('boat/nav/depth', 'boat/nav/depth_offset', 'boat/nav/wind/speed', 'boat/nav/heading')}

    def num(r, max_age=120):
        try:
            if r and now - datetime.fromisoformat(r['time']).timestamp() <= max_age:
                return float(r['value'])
        except (KeyError, TypeError, ValueError):
            pass
        return None
    depth, off = num(rec['boat/nav/depth']), num(rec['boat/nav/depth_offset'], 3600)
    if depth is not None and off is not None:
        depth += off
    active = bool(state.get('active')) and state.get('anchor_lat') is not None
    out = {'ok': True, 'ts': int(now), 'active': active, 'radius_m': round(state.get('radius_m') or 0, 1),
           'depth_m': None if depth is None else round(depth, 2),
           'depth_alarm_m': round(state.get('depth_alarm_m', 1.8288), 2),
           'gps_age_s': None if gps_age is None else int(gps_age),
           'wind_kn': None if num(rec['boat/nav/wind/speed']) is None else round(num(rec['boat/nav/wind/speed']), 1),
           'hdg': num(rec['boat/nav/heading'])}
    out['gps_lost'] = active and (gps_age is None or gps_age > GPS_STALE_THRESHOLD_S) and not _gps_startup_grace(gps_age)
    out['drag'] = False
    out['shallow'] = bool(active and depth is not None and (depth < out['depth_alarm_m'] or _anchor_monitor.get('shallow_latched')))
    if active:
        m_lat = 111320.0
        m_lon = 111320.0 * math.cos(math.radians(state['anchor_lat']))
        if pos:
            dx, dy = (pos[1] - state['anchor_lon']) * m_lon, (pos[0] - state['anchor_lat']) * m_lat
            out['dist_m'] = round(math.hypot(dx, dy), 1)
            out['brg'] = round((math.degrees(math.atan2(dx, dy)) + 360) % 360)
            out['drag'] = out['dist_m'] > state['radius_m']
        with ANCHOR_TRAIL_LOCK:
            pts = list(_anchor_trail)
        step = max(1, len(pts) // WATCH_TRAIL_POINTS)
        out['trail'] = [[round((p['lon'] - state['anchor_lon']) * m_lon), round((p['lat'] - state['anchor_lat']) * m_lat)]
                        for p in pts[::-1][::step][:WATCH_TRAIL_POINTS]]
    tide_pos = pos or ((state['anchor_lat'], state['anchor_lon']) if active else None)
    if tide_pos:
        out['tide'] = _watch_tide(tide_pos)
    out['alarm'] = bool(out['drag'] or out['shallow'] or out['gps_lost'])
    return jsonify(out)
# ─── end Garmin watch anchor feed siloed addition ───────────────────────────

# ─── Critical battery push alerts (12V / diesel / thruster) siloed addition ─
# tank_battery_monitor_loop above already pushes for the 48V house bank
# (VRM 'soc'); this covers the other three batteries, critical level only,
# with the same ntfy notify-on-trip + repeat-every-30-min pattern. Thresholds
# match the header chips in static-src/index.html (BATTERY_ALERTS).
# Diesel/thruster get rows here once their SmartShunts are installed.
CRIT_BATTERY_MONITOR_INTERVAL_S = 60
CRIT_BATTERIES = [
    # key, label, crit %, source, soc field, alarm field
    ('bat12',     '12V house battery',    30.0, 'vrm', 'soc_12v',            None),  # assumed AGM
    ('batdiesel', 'Diesel start battery', 30.0, 'vrm', 'shunt_diesel_soc', 'shunt_diesel_alarm'),  # SmartShunt 500A (siloed 2026-11-16)
    ('batthrust', 'Bow thruster battery', 30.0, 'vrm', 'shunt_thruster_soc', 'shunt_thruster_alarm'),  # SmartShunt 500A (siloed 2026-12-05)
    # Diesel start / bow thruster: add rows here once their SmartShunts are on
    # the Cerbo (source 'vrm' with their keys). The simulated rows were removed
    # 2026-11-12 along with victron_simulator.py's /api/victron/sim.
]
_crit_battery_notified_at = {k[0]: 0 for k in CRIT_BATTERIES}

def crit_battery_monitor_loop():
    while True:
        time.sleep(CRIT_BATTERY_MONITOR_INTERVAL_S)
        try:
            now = time.time()
            vrm = vrm_cached()
            for key, label, crit, source, soc_field, alarm_field in CRIT_BATTERIES:
                soc = vrm.get(soc_field)
                alarm = vrm.get(alarm_field) if alarm_field else None
                try:
                    soc = float(soc) if soc is not None else None
                except ValueError:
                    soc = None
                alarm = alarm if alarm and alarm != 'None' else None
                tripped = alarm is not None or (soc is not None and soc <= crit)
                if not tripped:
                    _crit_battery_notified_at[key] = 0
                    alert_clear(f'crit_{key}')
                    continue
                if now - _crit_battery_notified_at[key] <= TANK_BATTERY_NOTIFY_REPEAT_S:
                    continue
                if alarm:
                    msg = f'🔋 {label}: {alarm}' + (f' ({soc:.0f}% SOC).' if soc is not None else '.')
                else:
                    msg = f'🔋 {label} is at {soc:.0f}% -- at or below the {crit:.0f}% critical threshold.'
                send_ntfy(f'{label} critically low', msg, tags='warning', alert_key=f'crit_{key}')
                _crit_battery_notified_at[key] = now
        except Exception as e:
            print(f'crit_battery_monitor_loop: {e}', flush=True)  # never let one bad reading kill the thread
# ─── end Critical battery push alerts siloed addition ───────────────────────

# ─── Orion charger error push alerts (siloed addition 2026-11-17) ───────────
# victron_ble_bridge.py publishes each Orion-Tr Smart's Bluetooth readout as
# boat/victron/<name>/charger_error ("None" or the error name). Push when one
# reports an error on two checks in a row (a single bad packet won't trip it),
# repeat every TANK_BATTERY_NOTIFY_REPEAT_S while it lasts, clear when it's
# gone. Stale Bluetooth (no reading for ORION_ERROR_STALE_S) leaves the state
# alone. The header chip is the matching block in static-src/index.html.
# To back out: delete this block and its thread line at startup.
ORION_ERROR_MONITOR_INTERVAL_S = 30
ORION_ERROR_STALE_S = 120
ORION_ERROR_DEVICES = [('orion_house', 'Orion house (48|12)'), ('orion_thruster', 'Orion thruster/diesel (48|12)'),
                       ('orion_charger', 'Orion alternator (12|48)')]  # 12|48 added 2026-11-23
_orion_error_state = {n: {'seen': 0, 'notified_at': 0} for n, _ in ORION_ERROR_DEVICES}

def _orion_ble_fields(name):
    prefix = f'boat/victron/{name}/'
    cutoff = time.time() - ORION_ERROR_STALE_S
    with mqtt_lock:
        items = [(t[len(prefix):], dict(e)) for t, e in mqtt_state['topics'].items() if t.startswith(prefix)]
    vals = {}
    for field, entry in items:
        try:
            if datetime.fromisoformat(entry['time']).timestamp() >= cutoff:
                vals[field] = entry.get('value')
        except (KeyError, ValueError, TypeError):
            pass
    return vals

def orion_error_monitor_loop():
    while True:
        time.sleep(ORION_ERROR_MONITOR_INTERVAL_S)
        for name, label in ORION_ERROR_DEVICES:
            try:
                vals = _orion_ble_fields(name)
                err = vals.get('charger_error')
                if err is None:
                    continue                                # no fresh Bluetooth reading: leave as is
                st = _orion_error_state[name]
                if err == 'None':
                    st['seen'], st['notified_at'] = 0, 0
                    alert_clear(f'orion_err_{name}')
                    continue
                st['seen'] += 1
                now = time.time()
                if st['seen'] < 2 or now - st['notified_at'] <= TANK_BATTERY_NOTIFY_REPEAT_S:
                    continue
                msg = f'⚡ {label} reports a charger error: {err}.'
                extra = [f"state {vals['state']}" if vals.get('state') else None,
                         f"in {vals['input_voltage']} V" if vals.get('input_voltage') is not None else None,
                         f"out {vals['output_voltage']} V" if vals.get('output_voltage') is not None else None]
                extra = [x for x in extra if x]
                if extra:
                    msg += f" ({', '.join(extra)})"
                send_ntfy(f'{label} error', msg, tags='warning', alert_key=f'orion_err_{name}')
                st['notified_at'] = now
            except Exception as e:
                print(f'orion_error_monitor_loop: {e}', flush=True)  # never let one bad reading kill the thread
# ─── end Orion charger error push alerts siloed addition ────────────────────

# ─── Maintenance log + engine hours (siloed addition 2026-11-27) ────────────
# Engine run time comes from the alternator's Orion-Tr Smart 12|48 charger
# (Bluetooth, boat/victron/orion_charger/state): it only charges while the
# alternator is turning, so state != Off means the engine is running. The
# ADAM alternator shunt was too noisy (+-2.5 A at rest, 2-10 A running) to use.
# A run ends after ENGINE_OFF_GRACE_S of Off/no data, so short Bluetooth gaps
# or the Orion briefly dropping out don't split a run. Hours = sum of runs,
# plus hour_offset (set from the engine's hour meter in the UI).
# On first start the run list is backfilled from mqtt_readings (Orion state is
# logged since 2026-11-23) and the 2026-11-27 service is pre-logged.
# State in maintenance.json next to this file. Diagnostics > Maintenance tab.
# To back out: delete this block, its thread line in __main__, the
# Maintenance tab button/panel/CSS/JS block in index.html, and maintenance.json.
MAINT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'maintenance.json')
ENGINE_OFF_GRACE_S = 180
ENGINE_POLL_S = 10
ENGINE_RUNS_KEEP = 300
ENGINE_ON_STATES_OFF = ('off', 'fault', '')
MAINT_DEFAULT_TASKS = [
    {'id': 'engine_oil', 'name': 'Engine oil & filter', 'interval_h': 150, 'interval_mo': 12},
    {'id': 'saildrive_oil', 'name': 'Saildrive oil', 'interval_h': 250, 'interval_mo': 12},
    {'id': 'fuel_filter', 'name': 'Fuel filter(s)', 'interval_h': 250, 'interval_mo': 12},
    {'id': 'impeller', 'name': 'Raw-water impeller', 'interval_h': 500, 'interval_mo': 12},
    {'id': 'air_filter', 'name': 'Air filter', 'interval_h': 250, 'interval_mo': 12},
    {'id': 'belt', 'name': 'Alternator belt', 'interval_h': 250, 'interval_mo': 12},
    {'id': 'coolant', 'name': 'Coolant', 'interval_h': 1000, 'interval_mo': 24},
    {'id': 'anodes', 'name': 'Engine & saildrive anodes', 'interval_h': None, 'interval_mo': 12},
]
_maint_lock = threading.RLock()
_maint = None


def _maint_save():
    tmp = MAINT_FILE + f'.{os.getpid()}.tmp'
    with open(tmp, 'w') as f:
        json.dump(_maint, f, indent=1)
    os.replace(tmp, MAINT_FILE)


def _maint_backfill_runs():
    """Engine runs from the logged Orion 12|48 state history (oldest first)."""
    runs = []
    try:
        db = get_boat_db()
        c = db.cursor()
        c.execute("SELECT id FROM mqtt_topics WHERE topic='boat/victron/orion_charger/state'")
        row = c.fetchone()
        if row:
            c.execute("SELECT UNIX_TIMESTAMP(ts), value FROM mqtt_readings WHERE topic_id=%s ORDER BY ts", (row[0],))
            start = last_on = None
            for ts, v in c.fetchall():
                ts = float(ts)
                on = str(v).strip().lower() not in ENGINE_ON_STATES_OFF
                if on:
                    if start is not None and ts - last_on > ENGINE_OFF_GRACE_S:
                        runs.append([start, last_on])
                        start = None
                    if start is None:
                        start = ts
                    last_on = ts
                elif start is not None and ts - last_on > ENGINE_OFF_GRACE_S:
                    runs.append([start, last_on])
                    start = None
            if start is not None and time.time() - last_on > ENGINE_OFF_GRACE_S:
                runs.append([start, last_on])
        db.close()
    except Exception as e:
        print(f'maintenance backfill failed: {e}', flush=True)
    return [r for r in runs if r[1] - r[0] >= 60]


def _maint_load():
    global _maint
    with _maint_lock:
        if _maint is not None:
            return _maint
        try:
            with open(MAINT_FILE) as f:
                _maint = json.load(f)
        except FileNotFoundError:
            runs = _maint_backfill_runs()
            tracked = sum(b - a for a, b in runs)
            _maint = {'hour_offset': 0.0, 'tracked_s': tracked, 'open_run': None,
                      'runs': runs[-ENGINE_RUNS_KEEP:], 'tasks': [dict(t) for t in MAINT_DEFAULT_TASKS],
                      'log': [{'id': uuid.uuid4().hex[:10], 'date': '2026-11-27', 'logged': time.time(),
                               'tracked_h': round(tracked / 3600, 2),
                               'tasks': ['engine_oil', 'saildrive_oil', 'fuel_filter'],
                               'notes': 'Engine oil & filter, saildrive oil, fuel filter changed.'}]}
            _maint_save()
        return _maint


def _maint_tracked_s(m, now=None):
    now = now or time.time()
    s = m['tracked_s']
    if m.get('open_run'):
        s += max(0.0, m['open_run'][1] - m['open_run'][0])
    return s


def engine_hours_loop():
    last_save = 0
    while True:
        try:
            now = time.time()
            vals = _orion_ble_fields('orion_charger')
            st = vals.get('state')
            on = st is not None and str(st).strip().lower() not in ENGINE_ON_STATES_OFF
            with _maint_lock:
                m = _maint_load()
                run = m.get('open_run')
                changed = False
                if on:
                    if run and now - run[1] > ENGINE_OFF_GRACE_S:   # stale open run (e.g. after a restart)
                        m['tracked_s'] += run[1] - run[0]
                        m['runs'].append(run)
                        run = None
                    if run is None:
                        run = [now, now]
                        changed = True
                    run[1] = now
                    m['open_run'] = run
                elif run and now - run[1] > ENGINE_OFF_GRACE_S:
                    m['tracked_s'] += run[1] - run[0]
                    if run[1] - run[0] >= 60:
                        m['runs'].append(run)
                    m['runs'] = m['runs'][-ENGINE_RUNS_KEEP:]
                    m['open_run'] = None
                    changed = True
                if changed or (m.get('open_run') and now - last_save > 60):
                    _maint_save()
                    last_save = now
        except Exception as e:
            print(f'engine_hours_loop: {e}', flush=True)  # never let one bad reading kill the thread
        time.sleep(ENGINE_POLL_S)


def _maint_months_between(d0, d1):
    return (d1.year - d0.year) * 12 + (d1.month - d0.month) + (d1.day - d0.day) / 31.0


def _maint_view():
    now = time.time()
    with _maint_lock:
        m = _maint_load()
        tracked_h = _maint_tracked_s(m, now) / 3600
        off = m.get('hour_offset') or 0.0
        today = datetime.now().date()
        log = sorted(m['log'], key=lambda e: (e['date'], e.get('logged', 0)), reverse=True)
        tasks = []
        for t in m['tasks']:
            last = next((e for e in log if t['id'] in e.get('tasks', [])), None)
            item = dict(t, last_date=None, last_hours=None, hours_since=None, due_in_h=None,
                        due_date=None, due_in_days=None, status='never')
            if last:
                d0 = datetime.strptime(last['date'], '%Y-%m-%d').date()
                item.update(last_date=last['date'], last_hours=round(last['tracked_h'] + off, 1),
                            hours_since=round(tracked_h - last['tracked_h'], 1) or 0.0)
                frac = 0.0
                if t.get('interval_h'):
                    item['due_in_h'] = round(t['interval_h'] - item['hours_since'], 1)
                    frac = max(frac, item['hours_since'] / t['interval_h'])
                if t.get('interval_mo'):
                    mo = int(t['interval_mo'])
                    y, mth = divmod(d0.month - 1 + mo, 12)
                    try:
                        due = d0.replace(year=d0.year + y, month=mth + 1)
                    except ValueError:
                        due = d0.replace(year=d0.year + y, month=mth + 1, day=28)
                    item['due_date'] = due.isoformat()
                    item['due_in_days'] = (due - today).days
                    frac = max(frac, _maint_months_between(d0, today) / mo)
                item['status'] = 'overdue' if frac >= 1 else 'soon' if frac >= 0.85 else 'ok'
            tasks.append(item)
        run = m.get('open_run')
        recent = ([run] if run else []) + m['runs'][::-1][:20]
        return {
            'engine': {'hours': round(tracked_h + off, 1), 'tracked_hours': round(tracked_h, 2), 'hour_offset': off,
                       'running': bool(run and now - run[1] <= ENGINE_OFF_GRACE_S),
                       'running_since': run[0] if run else None,
                       'source': 'Orion 12|48 alternator charger state',
                       'tracking_since': m['runs'][0][0] if m['runs'] else None},
            'runs': [{'start': a, 'end': b, 'minutes': round((b - a) / 60), 'open': bool(run and [a, b] == run)} for a, b in recent],
            'tasks': tasks,
            'log': [dict(e, hours=round(e['tracked_h'] + off, 1),
                         task_names=[next((t['name'] for t in m['tasks'] if t['id'] == k), k) for k in e.get('tasks', [])])
                    for e in log],
        }


@app.route('/api/maintenance')
def maintenance_get():
    return jsonify(_maint_view())


@app.route('/api/maintenance/log', methods=['POST'])
def maintenance_log_add():
    b = request.get_json(silent=True) or {}
    date = str(b.get('date') or datetime.now().date().isoformat())
    try:
        datetime.strptime(date, '%Y-%m-%d')
    except ValueError:
        return jsonify({'error': 'date must be YYYY-MM-DD'}), 400
    notes = str(b.get('notes') or '').strip()[:1000]
    with _maint_lock:
        m = _maint_load()
        ids = {t['id'] for t in m['tasks']}
        task_ids = [t for t in (b.get('tasks') or []) if t in ids]
        if not task_ids and not notes:
            return jsonify({'error': 'Pick at least one item or write a note'}), 400
        off = m.get('hour_offset') or 0.0
        if b.get('hours') not in (None, ''):
            try:
                tracked_h = float(b['hours']) - off
            except (TypeError, ValueError):
                return jsonify({'error': 'hours must be a number'}), 400
        elif date < datetime.now().date().isoformat():
            # Past date, no hours given: engine hours as of the end of that day (local time), from the runs.
            end = datetime.strptime(date, '%Y-%m-%d').timestamp() + 86400
            after = sum(max(0.0, b - max(a, end)) for a, b in m['runs'])
            tracked_h = max(0.0, m['tracked_s'] - after) / 3600
        else:
            tracked_h = _maint_tracked_s(m) / 3600
        m['log'].append({'id': uuid.uuid4().hex[:10], 'date': date, 'logged': time.time(),
                         'tracked_h': round(tracked_h, 2), 'tasks': task_ids, 'notes': notes})
        _maint_save()
    return jsonify(_maint_view())


@app.route('/api/maintenance/log/delete', methods=['POST'])
def maintenance_log_delete():
    eid = (request.get_json(silent=True) or {}).get('id')
    with _maint_lock:
        m = _maint_load()
        n = len(m['log'])
        m['log'] = [e for e in m['log'] if e['id'] != eid]
        if len(m['log']) == n:
            return jsonify({'error': 'entry not found'}), 404
        _maint_save()
    return jsonify(_maint_view())


@app.route('/api/maintenance/hour_meter', methods=['POST'])
def maintenance_hour_meter():
    try:
        hours = float((request.get_json(silent=True) or {}).get('hours'))
        if not 0 <= hours < 100000:
            raise ValueError
    except (TypeError, ValueError):
        return jsonify({'error': 'hours must be a number'}), 400
    with _maint_lock:
        m = _maint_load()
        m['hour_offset'] = round(hours - _maint_tracked_s(m) / 3600, 2)
        _maint_save()
    return jsonify(_maint_view())


@app.route('/api/maintenance/task', methods=['POST'])
def maintenance_task():
    b = request.get_json(silent=True) or {}

    def num(v):
        if v in (None, ''):
            return None
        v = float(v)
        if v <= 0:
            raise ValueError
        return int(v) if v == int(v) else v
    with _maint_lock:
        m = _maint_load()
        tid = b.get('id')
        if b.get('delete'):
            m['tasks'] = [t for t in m['tasks'] if t['id'] != tid]
            _maint_save()
            return jsonify(_maint_view())
        name = str(b.get('name') or '').strip()[:80]
        try:
            ih, im = num(b.get('interval_h')), num(b.get('interval_mo'))
        except (TypeError, ValueError):
            return jsonify({'error': 'intervals must be positive numbers'}), 400
        t = next((t for t in m['tasks'] if t['id'] == tid), None)
        if t is None:
            if not name:
                return jsonify({'error': 'name required'}), 400
            t = {'id': re.sub(r'[^a-z0-9]+', '_', name.lower()).strip('_')[:30] + '_' + uuid.uuid4().hex[:4]}
            m['tasks'].append(t)
        if name:
            t['name'] = name
        t['interval_h'], t['interval_mo'] = ih, im
        _maint_save()
    return jsonify(_maint_view())
# ─── end Maintenance log + engine hours siloed addition ─────────────────────

# ─── Bluetooth device list (Diagnostics > Server Health) siloed addition ───
# Paired/connected devices as bluetoothd knows them, via `bluetoothctl`
# (runs fine as this user, no sudo). Devices that were only seen in a scan
# (never paired, not connected) are counted but not listed.
def _bluetoothctl(*args):
    result = subprocess.run(['bluetoothctl', *args], capture_output=True, text=True, timeout=5)
    return result.stdout

@app.route('/api/system/bluetooth')
def system_bluetooth():
    try:
        known = re.findall(r'^Device ([0-9A-F:]{17}) ?(.*)$', _bluetoothctl('devices'), re.M)
    except (OSError, subprocess.SubprocessError) as e:
        return jsonify({'available': False, 'error': str(e), 'devices': [], 'unpaired_seen': 0})
    devices, unpaired = [], 0
    for mac, name in known:
        try:
            info = _bluetoothctl('info', mac)
        except (OSError, subprocess.SubprocessError):
            continue
        field = lambda k: (re.search(rf'^\s*{k}: (.*)$', info, re.M) or [None, None])[1]
        paired, connected = field('Paired') == 'yes', field('Connected') == 'yes'
        if not (paired or connected):
            unpaired += 1
            continue
        battery = re.search(r'Battery Percentage: 0x[0-9a-f]+ \((\d+)\)', info)
        rssi = re.search(r'RSSI: (?:0x[0-9a-f]+ \()?(-?\d+)', info)  # "-62" or "0xffffffc2 (-62)"
        devices.append({
            'mac': mac,
            'name': field('Alias') or field('Name') or name or mac,
            'type': field('Icon'),
            'paired': paired,
            'connected': connected,
            'trusted': field('Trusted') == 'yes',
            'rssi': int(rssi.group(1)) if rssi else None,
            'battery': int(battery.group(1)) if battery else None,
        })
    devices.sort(key=lambda d: (not d['connected'], d['name'].lower()))
    return jsonify({'available': True, 'devices': devices, 'unpaired_seen': unpaired})
# ─── end Bluetooth device list siloed addition ──────────────────────────────

# ─── Network status: Ethernet + recovery hotspot (siloed addition) ──────────
# The Pi's only uplink is eth0 to the boat router. (A Wi-Fi backup client on
# wlan0 used to live here; removed 2026-10-05 because it joined the same router
# as eth0 and protected nothing. wlan0 is now only the recovery hotspot and the
# scanner for the router's auto-rejoin.) Read-only: `ip`, sysfs, resolvectl.
NETPATH_CACHE_TTL_S = 5
_netpath_cache = {'t': 0.0, 'data': None}

def _netpath_status():
    def run(args, timeout=3):
        try:
            return subprocess.run(args, capture_output=True, text=True, timeout=timeout).stdout
        except Exception:
            return ''
    try:
        routes = json.loads(run(['ip', '-j', '-4', 'route', 'show', 'default']) or '[]')
    except ValueError:
        routes = []
    def sysfs(rel):
        try:
            with open(f'/sys/class/net/eth0/{rel}') as f:
                return f.read().strip()
        except OSError:
            return None
    def num(rel):
        try:
            return int(sysfs(rel))
        except (TypeError, ValueError):
            return None
    try:
        addrs = json.loads(run(['ip', '-j', 'addr', 'show', 'dev', 'eth0']) or '[]')
    except ValueError:
        addrs = []
    default = next((r for r in routes if r.get('dev') == 'eth0'), None)
    gateway = default.get('gateway') if default else None
    carrier = sysfs('carrier') == '1'
    gateway_ok = bool(carrier and gateway) and subprocess.run(
        ['ping', '-n', '-q', '-c', '1', '-W', '1', '-I', 'eth0', gateway], capture_output=True, timeout=3).returncode == 0
    speed = num('speed')
    dns = run(['resolvectl', 'dns', 'eth0']).split(':', 1)
    eth0 = {
        'mac': sysfs('address'), 'operstate': sysfs('operstate'), 'carrier': carrier,
        'ipv4': [f"{a['local']}/{a['prefixlen']}" for x in addrs for a in x.get('addr_info', []) if a.get('family') == 'inet'],
        'ipv6': [f"{a['local']}/{a['prefixlen']}" for x in addrs for a in x.get('addr_info', [])
                 if a.get('family') == 'inet6' and a.get('scope') == 'global'],
        'mtu': num('mtu'), 'speed_mbps': speed if speed and speed > 0 else None, 'duplex': sysfs('duplex'),
        'gateway': gateway, 'gateway_ok': gateway_ok,
        'dns': dns[1].split() if len(dns) == 2 else [],
        'rx_bytes': num('statistics/rx_bytes'), 'tx_bytes': num('statistics/tx_bytes'),
        'rx_errors': num('statistics/rx_errors'), 'tx_errors': num('statistics/tx_errors'),
        'rx_dropped': num('statistics/rx_dropped'), 'tx_dropped': num('statistics/tx_dropped'),
    }
    return {'eth0': eth0,
            # an eth0-config change waiting for Keep (its revert timer is armed)
            'eth0_change_pending': run(['systemctl', 'is-active', 'eth0-config-revert.timer']).strip() == 'active',
            'recovery': _recovery_state()}

# Wi-Fi recovery hotspot (/usr/local/sbin/wifi-recovery, wifi-recovery.service):
# wlan0 becomes an access point (10.42.0.1) for 10 min after boot or after 5 min
# with no reachable network. Its controller writes a world-readable state file.
RECOVERY_HELPER = '/usr/local/sbin/wifi-recovery'
RECOVERY_STATE_FILE = '/run/wifi-recovery/state.json'

def _recovery_state():
    if not os.path.exists(RECOVERY_HELPER):
        return {'installed': False}
    try:
        st = json.load(open(RECOVERY_STATE_FILE))
    except (OSError, ValueError):
        st = {'active': False}
    st['installed'] = True
    st['stale'] = time.time() - st.get('updated', 0) > 120     # controller not running?
    return st

@app.route('/api/system/recovery', methods=['POST'])
def system_recovery():
    action = (request.get_json(silent=True) or {}).get('action')
    if action not in ('on', 'off'):
        return jsonify({'ok': False, 'error': 'action must be on or off'}), 400
    _netpath_cache['data'] = None
    return jsonify(_root_helper(action, timeout=60, helper=RECOVERY_HELPER))

@app.route('/api/system/netpath')
def system_netpath():
    now = time.time()
    if _netpath_cache['data'] is None or now - _netpath_cache['t'] > NETPATH_CACHE_TTL_S:
        _netpath_cache['data'] = _netpath_status()
        _netpath_cache['t'] = now
    return jsonify(_netpath_cache['data'])

# Root helpers (eth0-config, wifi-recovery) are called through narrow sudoers
# rules; JSON goes over stdin, the reply is the helper's last stdout line.
WIFI_SCAN_HELPER = '/usr/local/sbin/wifi-scan'      # scan-only, used by the router auto-rejoin

def _root_helper(cmd, payload=None, timeout=20, helper=None):
    if not os.path.exists(helper):
        return {'ok': False, 'error': f'{helper} is not installed'}
    try:
        r = subprocess.run(['sudo', '-n', helper, cmd], capture_output=True, text=True, timeout=timeout,
                           input=json.dumps(payload) if payload is not None else '')
    except subprocess.TimeoutExpired:
        return {'ok': False, 'error': 'timed out'}
    try:
        return json.loads(r.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        err = r.stderr.strip()
        if 'password is required' in err or 'not allowed' in err:
            err = f'sudo rule for {os.path.basename(helper)} is not installed (/etc/sudoers.d/{os.path.basename(helper)})'
        return {'ok': False, 'error': err[:300] or f'helper exited {r.returncode}'}

# Ethernet (eth0) addressing (Network pop-up). Same pattern: a root helper
# (/usr/local/sbin/eth0-config) via a narrow sudoers rule. `set` applies the
# change ~3 s after replying and reverts it after 3 min unless `confirm`
# arrives -- open the dashboard at the new address and press Keep.
ETH0_HELPER = '/usr/local/sbin/eth0-config'

@app.route('/api/system/eth0/current')
def system_eth0_current():
    return jsonify(_root_helper('current', helper=ETH0_HELPER))

@app.route('/api/system/eth0/config', methods=['POST'])
def system_eth0_config():
    body = request.get_json(silent=True) or {}
    payload = {k: body.get(k) for k in ('mode', 'address', 'gateway', 'dns')}
    _netpath_cache['data'] = None
    return jsonify(_root_helper('set', payload, timeout=60, helper=ETH0_HELPER))

@app.route('/api/system/eth0/confirm', methods=['POST'])
def system_eth0_confirm():
    _netpath_cache['data'] = None
    return jsonify(_root_helper('confirm', helper=ETH0_HELPER))

@app.route('/api/system/eth0/revert', methods=['POST'])
def system_eth0_revert():
    _netpath_cache['data'] = None
    return jsonify(_root_helper('revert', timeout=150, helper=ETH0_HELPER))
# ─── end Internet path siloed addition ──────────────────────────────────────

# ─── Starlink dish status (siloed addition) ─────────────────────────────────
# Reads the Starlink Mini's local API (192.168.100.1) over normal routing (it
# used to go through the Wi-Fi backup, removed 2026-10-05). The boat LAN was
# moved off 192.168.100.0/24 (to 192.168.10.0/24) so the dish address is free.
# Uses the dish's gRPC-web port (9201, plain HTTP) with a tiny protobuf
# decoder instead of adding grpcio. Field numbers were read from the dish via
# gRPC server reflection (api_version 43, software 2026.09.24); a firmware
# change could renumber fields, in which case values just come back missing.
import http.client
import socket
import struct

STARLINK_DISH_HOST = '192.168.100.1'
STARLINK_GRPC_WEB_PORT = 9201
STARLINK_CACHE_TTL_S = 10
STARLINK_HISTORY_WINDOW_S = 900       # averages over the last 15 min (history is 1 sample/s)
_starlink_cache = {'t': 0.0, 'data': None}

# Request{get_status} = field 1004, Request{get_history} = field 1007, each an empty message.
_SL_REQ_STATUS = b'\xe2\x3e\x00'
_SL_REQ_HISTORY = b'\xfa\x3e\x00'

STARLINK_ENUMS = {
    'disablement_code': {0: 'UNKNOWN_STATE', 1: 'OKAY', 2: 'NO_ACTIVE_ACCOUNT', 3: 'TOO_FAR_FROM_SERVICE_ADDRESS',
                         4: 'IN_OCEAN', 6: 'BLOCKED_COUNTRY', 7: 'DATA_OVERAGE_SANDBOX_POLICY', 8: 'CELL_IS_DISABLED',
                         10: 'ROAM_RESTRICTED', 11: 'UNKNOWN_LOCATION', 12: 'ACCOUNT_DISABLED',
                         13: 'UNSUPPORTED_VERSION', 14: 'MOVING_TOO_FAST_FOR_POLICY',
                         15: 'UNDER_AVIATION_FLYOVER_LIMITS', 16: 'BLOCKED_AREA', 17: 'OUTSIDE_HOME_REGION'},
    'rate_limit': {0: 'UNKNOWN', 1: 'NO_LIMIT', 2: 'POLICY_LIMIT', 3: 'USER_CUSTOM_LIMIT',
                   5: 'OVERAGE_LIMIT', 6: 'LOW_SPEED_POLICY_LIMIT'},
    'mobility_class': {0: 'STATIONARY', 1: 'NOMADIC', 2: 'MOBILE'},
    'software_update_state': {0: 'UNKNOWN', 1: 'IDLE', 2: 'FETCHING', 3: 'PRE_CHECK', 4: 'WRITING',
                              5: 'POST_CHECK', 6: 'REBOOT_REQUIRED', 7: 'DISABLED', 8: 'FAULTED'},
}
# DishAlerts field number -> name (all bools)
STARLINK_ALERTS = {1: 'motors_stuck', 2: 'thermal_shutdown', 3: 'thermal_throttle', 4: 'unexpected_location',
                   5: 'mast_not_near_vertical', 6: 'slow_ethernet_speeds', 8: 'install_pending', 9: 'is_heating',
                   10: 'power_supply_thermal_throttle', 11: 'is_power_save_idle', 14: 'dbf_telem_stale',
                   16: 'low_motor_current', 17: 'lower_signal_than_predicted', 18: 'slow_ethernet_speeds_100',
                   19: 'obstruction_map_reset', 20: 'dish_water_detected', 21: 'router_water_detected',
                   22: 'upsu_router_port_slow', 23: 'no_ethernet_link'}

def _pb_decode(buf):
    """Minimal protobuf wire decoder: {field_number: [raw values]} (ints for
    varints, bytes for length-delimited / fixed32 / fixed64)."""
    out, i, n = {}, 0, len(buf)
    def varint():
        nonlocal i
        shift = result = 0
        while True:
            b = buf[i]; i += 1
            result |= (b & 0x7f) << shift
            if not b & 0x80:
                return result
            shift += 7
    while i < n:
        key = varint()
        field, wt = key >> 3, key & 7
        if wt == 0:
            val = varint()
        elif wt == 1:
            val = buf[i:i + 8]; i += 8
        elif wt == 2:
            ln = varint(); val = buf[i:i + ln]; i += ln
        elif wt == 5:
            val = buf[i:i + 4]; i += 4
        else:
            break   # groups (3/4) aren't used by this API
        out.setdefault(field, []).append(val)
    return out

def _pb_float(d, f):
    v = d.get(f)
    if v and isinstance(v[-1], bytes) and len(v[-1]) == 4:
        return struct.unpack('<f', v[-1])[0]
    # proto3 omits fields equal to 0, so a missing float in a message that
    # did arrive means 0.0 (e.g. downlink_bps while idle).
    return 0.0 if d else None

def _pb_int(d, f, signed=False):
    v = d.get(f)
    if not v or not isinstance(v[-1], int):
        return None
    x = v[-1]
    return x - (1 << 64) if signed and x >= 1 << 63 else x

def _pb_str(d, f):
    v = d.get(f)
    return v[-1].decode('utf-8', 'replace') if v and isinstance(v[-1], bytes) else None

def _pb_msg(d, f):
    v = d.get(f)
    return _pb_decode(v[-1]) if v and isinstance(v[-1], bytes) else {}

def _pb_packed_floats(d, f):
    vals = []
    for chunk in d.get(f, []):
        if isinstance(chunk, bytes):
            vals.extend(struct.unpack(f'<{len(chunk) // 4}f', chunk[:len(chunk) // 4 * 4]))
    return vals

def _starlink_call(request_bytes):
    """One gRPC-web Device/Handle call; returns the decoded Response message."""
    conn = http.client.HTTPConnection(STARLINK_DISH_HOST, STARLINK_GRPC_WEB_PORT, timeout=5)
    try:
        body = b'\x00' + struct.pack('>I', len(request_bytes)) + request_bytes
        conn.request('POST', '/SpaceX.API.Device.Device/Handle', body,
                     {'Content-Type': 'application/grpc-web+proto', 'X-Grpc-Web': '1'})
        resp = conn.getresponse()
        data = resp.read()
        if resp.status != 200:
            raise RuntimeError(f'dish HTTP {resp.status}')
    finally:
        conn.close()
    # grpc-web body: frames of [flag:1][len:4][payload]; flag 0x80 = trailers
    i, msg = 0, None
    while i + 5 <= len(data):
        flag, ln = data[i], struct.unpack('>I', data[i + 1:i + 5])[0]
        payload = data[i + 5:i + 5 + ln]; i += 5 + ln
        if flag & 0x80:
            m = re.search(rb'grpc-status:\s*(\d+)', payload)
            if m and m.group(1) != b'0':
                raise RuntimeError('dish grpc-status ' + m.group(1).decode())
        elif msg is None:
            msg = payload
    if msg is None:
        raise RuntimeError('empty reply from dish')
    return _pb_decode(msg)

def _starlink_status():
    st = _pb_msg(_starlink_call(_SL_REQ_STATUS), 2004)          # Response.dish_get_status
    info, state = _pb_msg(st, 1), _pb_msg(st, 2)
    obs, alerts_m, align = _pb_msg(st, 1004), _pb_msg(st, 1005), _pb_msg(st, 1027)
    ready_m, gps = _pb_msg(st, 1019), _pb_msg(st, 1015)
    def enum(kind, f):
        v = _pb_int(st, f)
        return STARLINK_ENUMS[kind].get(v, str(v)) if v is not None else None
    data = {
        'online': True,
        'hardware': _pb_str(info, 2), 'software': _pb_str(info, 3), 'bootcount': _pb_int(info, 8),
        'uptime_s': _pb_int(state, 1),
        'pop_ping_latency_ms': _pb_float(st, 1009),
        'pop_ping_drop_rate': _pb_float(st, 1003),
        'downlink_bps': _pb_float(st, 1007), 'uplink_bps': _pb_float(st, 1008),
        'signal_quality': _pb_float(st, 1057),
        'snr_above_noise_floor': bool(_pb_int(st, 1018)),
        'snr_persistently_low': bool(_pb_int(st, 1022)),
        'fraction_obstructed': _pb_float(obs, 1),
        'currently_obstructed': bool(_pb_int(obs, 5)),
        'tilt_deg': _pb_float(align, 3),
        'azimuth_deg': _pb_float(align, 4), 'elevation_deg': _pb_float(align, 5),
        'desired_azimuth_deg': _pb_float(align, 8), 'desired_elevation_deg': _pb_float(align, 9),
        'gps_valid': bool(_pb_int(gps, 1)), 'gps_sats': _pb_int(gps, 2),
        'disablement': enum('disablement_code', 1024),
        'dl_limit': enum('rate_limit', 1044), 'ul_limit': enum('rate_limit', 1045),
        'mobility': enum('mobility_class', 1017),
        'software_update': enum('software_update_state', 1021),
        'stow_requested': bool(_pb_int(st, 1010)),
        'treat_as_metered': bool(_pb_int(st, 1056)),
        'alerts': sorted(name for f, name in STARLINK_ALERTS.items() if _pb_int(alerts_m, f)),
        'not_ready': sorted(n for f, n in {1: 'cady', 2: 'scp', 3: 'l1l2', 4: 'xphy', 5: 'aap', 6: 'rf'}.items()
                            if f in ready_m and not _pb_int(ready_m, f)),
    }
    try:
        h = _pb_msg(_starlink_call(_SL_REQ_HISTORY), 2006)       # Response.dish_get_history
        current = _pb_int(h, 1) or 0
        def recent(f):
            ring = _pb_packed_floats(h, f)
            if not ring:
                return []
            L = len(ring)
            k = min(STARLINK_HISTORY_WINDOW_S, L, current)
            return [ring[(current - 1 - j) % L] for j in range(k)]
        lat, drop = recent(1002), recent(1001)
        dl, ul, pw = recent(1003), recent(1004), recent(1010)
        avg = lambda a: sum(a) / len(a) if a else None
        lat_ok = [x for x in lat if x > 0]
        data['history_15m'] = {
            'latency_ms_avg': avg(lat_ok),
            'drop_rate_avg': avg(drop),
            'downlink_bps_max': max(dl) if dl else None, 'uplink_bps_max': max(ul) if ul else None,
            'power_w_avg': avg(pw),
            'samples': len(drop),
        }
    except Exception as e:
        data['history_15m'] = {'error': str(e)}
    return data

@app.route('/api/starlink/status')
def starlink_status():
    now = time.time()
    if _starlink_cache['data'] is None or now - _starlink_cache['t'] > STARLINK_CACHE_TTL_S:
        try:
            data = _starlink_status()
        except Exception as e:
            data = {'online': False, 'error': str(e)}
        data['fetched_at'] = datetime.now(timezone.utc).isoformat()
        _starlink_cache['data'] = data
        _starlink_cache['t'] = now
    return jsonify(_starlink_cache['data'])
# ─── end Starlink dish status siloed addition ───────────────────────────────

# ─── Boat router (GL.iNet GL-MT3000) internet source (siloed addition) ──────
# Which uplink the boat router is using right now (Ethernet WAN / Wi-Fi
# repeater / USB tethering), from its firmware-4.x JSON-RPC API at /rpc.
# Login is challenge/response: crypt(password, $alg$salt$), then
# <hash-method>("root:<crypt>:<nonce>") -- the password itself is never sent.
# The admin password is ROUTER_PASS in /etc/dashboard/secrets.env. Read-only:
# this only calls get_* methods. Response shapes checked against firmware 4.11.0.
import hashlib

GLINET_FALLBACK_HOST = '192.168.10.1'

def _glinet_host():
    # the boat router is the Pi's eth0 gateway (follows subnet changes)
    try:
        r = subprocess.run(['ip', '-4', 'route', 'show', 'default', 'dev', 'eth0'], capture_output=True, text=True, timeout=3).stdout.split()
        if 'via' in r:
            return r[r.index('via') + 1]
    except Exception:
        pass
    return GLINET_FALLBACK_HOST
GLINET_CACHE_TTL_S = 15
GLINET_IFACE_LABELS = {'wan': 'Ethernet WAN', 'wwan': 'Wi-Fi repeater', 'tethering': 'USB tethering',
                       'modem': 'Cellular', 'secondwan': 'Second WAN'}
_glinet = {'sid': None, 't': 0.0, 'data': None, 'lock': threading.Lock()}

def _glinet_rpc(method, params, timeout=6):
    r = requests.post(f'http://{_glinet_host()}/rpc', json={'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}, timeout=timeout)
    return r.json()

def _glinet_crypt(password, alg, salt):
    try:
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', DeprecationWarning)
            import crypt as _crypt                 # stdlib until Python 3.13
        return _crypt.crypt(password, f'${alg}${salt}')
    except ImportError:                            # fall back to openssl; password via stdin, not argv
        flag = {1: '-1', 5: '-5', 6: '-6'}[int(alg)]
        r = subprocess.run(['openssl', 'passwd', flag, '-salt', salt, '-stdin'], input=password,
                           capture_output=True, text=True, timeout=5)
        return r.stdout.strip()

def _glinet_login():
    s = get_secrets()
    password = s.get('ROUTER_PASS') or s.get('GLINET_PASSWORD')
    if not password:
        raise RuntimeError('router password not set (ROUTER_PASS in /etc/dashboard/secrets.env)')
    ch = _glinet_rpc('challenge', {'username': 'root'})['result']
    cipher = _glinet_crypt(password, ch['alg'], ch['salt'])
    algo = {'md5': hashlib.md5, 'sha256': hashlib.sha256, 'sha512': hashlib.sha512}.get(ch.get('hash-method', 'md5'), hashlib.md5)
    res = _glinet_rpc('login', {'username': 'root', 'hash': algo(f"root:{cipher}:{ch['nonce']}".encode()).hexdigest()})
    if 'result' not in res:
        raise RuntimeError('router login failed (check ROUTER_PASS)')
    return res['result']['sid']

def _glinet_call(module, method):
    """call with the cached session, logging in again once if it has expired."""
    for attempt in (0, 1):
        if not _glinet['sid']:
            _glinet['sid'] = _glinet_login()
        res = _glinet_rpc('call', [_glinet['sid'], module, method, {}])
        if 'result' in res:
            return res['result']
        if res.get('error', {}).get('code') == -32000 and attempt == 0:      # Access denied: session expired
            _glinet['sid'] = None
            continue
        raise RuntimeError(f"{module}.{method}: {res.get('error', {}).get('message', 'error')}")

def _glinet_status():
    status = _glinet_call('kmwan', 'get_status')
    config = _glinet_call('kmwan', 'get_config')
    metric = {c['interface']: c.get('metric', 99) for c in config.get('interfaces', [])}
    ifaces = []
    for i in status.get('interfaces', []):
        name = i.get('interface')
        ifaces.append({'interface': name, 'label': GLINET_IFACE_LABELS.get(name, name),
                       'online': i.get('status_v4') == 0,      # 0 = online (verified against a working WAN)
                       'status_v4': i.get('status_v4'), 'priority': metric.get(name, 99)})
    ifaces.sort(key=lambda x: x['priority'])
    mode = 'load_balance' if config.get('mode') == 1 else 'failover'
    online = [x for x in ifaces if x['online']]
    active = online[0]['interface'] if online and mode == 'failover' else None
    # Starlink in bypass mode hands the router a CGNAT address (100.64.0.0/10),
    # so label the WAN "Starlink" when that's what is plugged in.
    try:
        import ipaddress as _ip
        _wan_ip = ((_glinet_call('cable', 'get_status') or {}).get('ipv4') or {}).get('ip') or ''
        if _wan_ip and _ip.ip_interface(_wan_ip).ip in _ip.ip_network('100.64.0.0/10'):
            for x in ifaces:
                if x['interface'] == 'wan':
                    x['label'] = 'Starlink'
    except Exception:
        pass
    active_label = next((x['label'] for x in ifaces if x['interface'] == active), None)
    data = {'ok': True, 'mode': mode, 'interfaces': ifaces, 'active': active,
            'active_label': active_label,
            'load_balance_over': [x['label'] for x in online] if mode == 'load_balance' else None}
    try:
        cable = _glinet_call('cable', 'get_status')
        v4 = cable.get('ipv4') or {}
        data['wan'] = {'connected': cable.get('status') == 1, 'protocol': cable.get('protocol'),
                       'ip': v4.get('ip'), 'gateway': v4.get('gateway'), 'dns': v4.get('dns') or []}
    except Exception as e:
        data['wan'] = {'error': str(e)}
    try:
        rep = _glinet_call('repeater', 'get_status')
        rep.pop('portal_info', None)                                       # may hold captive-portal credentials
        cfg = rep.get('config') or {}                                      # target network (key is never passed on)
        # firmware 4.11: 0 idle, 3 failed, 4 retrying (observed); state_s isn't always present
        state = rep.get('state_s') or {0: 'idle', 1: 'connecting', 2: 'connected', 3: 'failed', 4: 'retrying'}.get(rep.get('state'), f"state {rep.get('state')}")
        data['repeater'] = {'state': state, 'running': rep.get('running'),
                            'ssid': rep.get('ssid') or cfg.get('ssid'), 'fail_type': rep.get('fail_type') or None}
    except Exception as e:
        data['repeater'] = {'error': str(e)}
    try:
        teth = _glinet_call('tethering', 'get_status')
        data['tethering'] = {'status': teth.get('status'), 'devices': len(teth.get('devices') or [])}
    except Exception as e:
        data['tethering'] = {'error': str(e)}
    try:
        info = _glinet_call('system', 'get_info')
        data['router'] = {'model': (info.get('board_info') or {}).get('model'), 'firmware': info.get('firmware_version')}
    except Exception:
        data['router'] = {}
    return data

@app.route('/api/router/status')
def router_status():
    now = time.time()
    with _glinet['lock']:
        if _glinet['data'] is None or now - _glinet['t'] > GLINET_CACHE_TTL_S:
            try:
                data = _glinet_status()
            except Exception as e:
                _glinet['sid'] = None
                data = {'ok': False, 'error': str(e)}
            data['fetched_at'] = datetime.now(timezone.utc).isoformat()
            data['autorejoin'] = _rejoin_public_state()
            _glinet['data'], _glinet['t'] = data, now
        return jsonify(_glinet['data'])

# Repeater reconnect + automatic rejoin. GL.iNet firmware stops scanning for
# repeater networks while another uplink (Ethernet/Starlink) has internet, so
# once a hotspot/marina Wi-Fi drops it never comes back on its own. These send
# repeater.connect (WRITE) for a network already saved on the router, using the
# password the router itself returns for it -- it never reaches the browser.
# Auto-rejoin scans with the Pi's own Wi-Fi (wifi-fallback-config scan), not the
# router's radio, so the boat Wi-Fi isn't disturbed just to look. A connect
# attempt does briefly move the router's radio onto the upstream channel.
REJOIN_FIRST_CHECK_S = 30         # first check soon after (re)start
REJOIN_INTERVAL_S = 60             # then check every minute
REJOIN_STUCK_S = 60                # repeater must be down this long before acting
REJOIN_BACKOFF_S = [120, 300, 900] # after 1st/2nd/3rd+ consecutive failure on an SSID
REJOIN_BLIND_RETRY_S = 300         # if the Pi can't see any saved network (other band/channel), let the
                                   # router scan + connect on its own at most this often
REJOIN_STABLE_S = 300              # a reconnect only counts as a success once it has stayed up this long
                                   # (a link that drops sooner counts as a failure, so a flaky
                                   # hotspot doesn't make the router retune its radio every minute)
# Network-feature state (formerly shared by the dev and prod dashboards):
# only one of them runs the usage meter / auto-rejoin (flock), so per-copy files
# would leave the other showing empty usage and default device names.
NETWORK_STATE_DIR = os.path.expanduser('~/.local/share/exit-strategy')
os.makedirs(NETWORK_STATE_DIR, exist_ok=True)
REJOIN_STATE_FILE = os.path.join(NETWORK_STATE_DIR, 'router_autorejoin.json')
REJOIN_LOCK_FILE = os.path.expanduser('~/.cache/router-autorejoin.lock')   # dev + prod both run this loop; one wins
_rejoin = {'enabled': True, 'events': [], 'last_attempt': {}, 'failures': {}, 'last_ok': {}, 'down_since': None, 'runner': False, 'last_blind': 0.0}

def _rejoin_load():
    try:
        _rejoin['enabled'] = bool(json.load(open(REJOIN_STATE_FILE)).get('enabled', True))
    except (OSError, ValueError):
        pass

def _rejoin_public_state():
    return {'enabled': _rejoin['enabled'], 'runner': _rejoin['runner'], 'events': _rejoin['events'][-8:][::-1]}

def _rejoin_event(kind, text):
    _rejoin['events'].append({'time': datetime.now(timezone.utc).isoformat(), 'kind': kind, 'text': text})
    del _rejoin['events'][:-30]
    print(f'[router-rejoin] {kind}: {text}', flush=True)

def _repeater_connect(ssid=None):
    """Reconnect the router's repeater to a saved network (default: its configured target).
    Waits up to ~30 s for it to come up. Returns a result dict."""
    saved = (_glinet_call('repeater', 'get_saved_ap_list') or {}).get('res') or []
    if not saved:
        return {'ok': False, 'error': 'no saved repeater networks on the router'}
    if ssid is None:
        target = ((_glinet_call('repeater', 'get_status') or {}).get('config') or {}).get('ssid')
        ssid = target if any(s.get('ssid') == target for s in saved) else saved[0].get('ssid')
    ap = next((s for s in saved if s.get('ssid') == ssid), None)
    if not ap:
        return {'ok': False, 'error': f'"{ssid}" is not saved on the router'}
    # Same payload the router's own UI sends when a saved network is clicked
    # (gl-sdk4-ui-internet, handleConnetSavedAp): the saved entry as returned by
    # get_saved_ap_list, minus UI-only fields, plus remember=true. Firmware 4.11
    # rejects extra empty fields like bssid/band/channel with "Invalid params".
    params = {k: v for k, v in ap.items() if k not in ('hasDfs', 'signal', 'bssidList')}
    params['remember'] = True
    with _glinet['lock']:
        _glinet['data'] = None                          # force fresh status afterwards
    # Like the router's own UI: refresh the router's scan first (it stops
    # scanning on its own while another uplink has internet, so a bare
    # connect can aim at stale data and fail), then connect.
    try:
        _glinet_call_params('repeater', 'scan', {'refresh': True}, timeout=60)
    except Exception:
        pass                                   # a failed scan shouldn't block the attempt
    try:
        _glinet_call_params('repeater', 'connect', params, timeout=30)
    except Exception as e:
        return {'ok': False, 'ssid': ssid, 'error': str(e)}
    # The router's API can stop answering for a few seconds while its radio
    # retunes, so tolerate errors here and keep polling.
    deadline = time.time() + 60
    while time.time() < deadline:
        time.sleep(3)
        try:
            st = _glinet_call('repeater', 'get_status') or {}
        except Exception:
            continue
        if st.get('state_s') == 'connected' or (st.get('running') and st.get('state') == 2):
            return {'ok': True, 'ssid': ssid}
        if st.get('state') in (3,) and time.time() > deadline - 30:
            break
    return {'ok': False, 'ssid': ssid, 'error': 'the router could not join the network within 60 s'}

def _glinet_call_params(module, method, params, timeout=20):
    for attempt in (0, 1):
        if not _glinet['sid']:
            _glinet['sid'] = _glinet_login()
        res = _glinet_rpc('call', [_glinet['sid'], module, method, params], timeout=timeout)
        if 'result' in res:
            return res['result']
        if res.get('error', {}).get('code') == -32000 and attempt == 0:
            _glinet['sid'] = None
            continue
        raise RuntimeError(f"{module}.{method}: {res.get('error', {}).get('message', 'error')}")

def router_autorejoin_loop():
    import fcntl
    os.makedirs(os.path.dirname(REJOIN_LOCK_FILE), exist_ok=True)
    lock = open(REJOIN_LOCK_FILE, 'w')
    while True:                                          # wait until this process holds the lock
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError:
            time.sleep(60)
    _rejoin['runner'] = True
    _rejoin_load()
    first = True
    while True:
        time.sleep(REJOIN_FIRST_CHECK_S if first else REJOIN_INTERVAL_S)
        first = False
        try:
            _usage_sample()                      # data-usage ledger (same single runner as auto-rejoin)
        except Exception as e:
            print(f'[router-usage] {e}', flush=True)
        if not _rejoin['enabled']:
            continue
        try:
            status = _glinet_call('kmwan', 'get_status')
            config = _glinet_call('kmwan', 'get_config')
            if config.get('mode') != 0:
                continue                                 # load balance: nothing to prefer
            prio = sorted(config.get('interfaces', []), key=lambda c: c.get('metric', 99))
            if not prio or prio[0].get('interface') != 'wwan':
                continue                                 # repeater isn't the preferred uplink
            # judge the link by the repeater's own state: the router's internet check
            # (kmwan) takes a while to mark a fresh connection online
            rep_st = _glinet_call('repeater', 'get_status') or {}
            if rep_st.get('running') and rep_st.get('state') == 2:
                _rejoin['down_since'] = None
                for s_, t_ in list(_rejoin['last_ok'].items()):
                    if time.time() - t_ >= REJOIN_STABLE_S:          # held long enough: a real success
                        _rejoin['failures'].pop(s_, None)
                        _rejoin['last_ok'].pop(s_, None)
                continue                                 # repeater already online
            now = time.time()
            for s_, t_ in list(_rejoin['last_ok'].items()):       # reconnected but dropped again quickly
                if now - t_ < REJOIN_STABLE_S:
                    _rejoin['failures'][s_] = _rejoin['failures'].get(s_, 0) + 1
                    _rejoin_event('unstable', f'"{s_}" dropped {int(now - t_)} s after reconnecting; backing off')
                _rejoin['last_ok'].pop(s_, None)
            _rejoin['down_since'] = _rejoin['down_since'] or now
            if now - _rejoin['down_since'] < REJOIN_STUCK_S:
                continue
            saved = [s.get('ssid') for s in (_glinet_call('repeater', 'get_saved_ap_list') or {}).get('res') or []]
            r = subprocess.run(['sudo', '-n', WIFI_SCAN_HELPER], capture_output=True, text=True, timeout=45)
            visible = {n['ssid']: n.get('signal_dbm') or -999 for n in (json.loads(r.stdout or '{}').get('networks') or [])}
            def backoff(s):
                n = _rejoin['failures'].get(s, 0)
                return 0 if n == 0 else REJOIN_BACKOFF_S[min(n, len(REJOIN_BACKOFF_S)) - 1]
            candidates = sorted((s for s in saved if s in visible and visible[s] > -80
                                 and now - _rejoin['last_attempt'].get(s, 0) > backoff(s)),
                                key=lambda s: -visible[s])
            if not candidates:
                # The Pi's Wi-Fi may not hear the network (e.g. a hotspot that came back on
                # 5/6 GHz or a DFS channel). Let the router look for its saved network itself,
                # but not too often: each attempt briefly retunes the boat's Wi-Fi.
                target = (rep_st.get('config') or {}).get('ssid')
                if target in saved and not any(s in visible for s in saved) \
                        and now - _rejoin['last_blind'] > REJOIN_BLIND_RETRY_S \
                        and now - _rejoin['last_attempt'].get(target, 0) > backoff(target):
                    _rejoin['last_blind'] = now
                    _rejoin['last_attempt'][target] = now
                    _rejoin_event('attempt', f'"{target}" not visible to the Pi; asking the router to look for it')
                    res = _repeater_connect(target)
                    _rejoin_event('connected' if res.get('ok') else 'failed',
                                  f'"{target}" connected' if res.get('ok') else f'"{target}": {res.get("error")}')
                    if res.get('ok'):
                        _rejoin['down_since'] = None
                        _rejoin['last_ok'][target] = time.time()
                continue
            ssid = candidates[0]
            _rejoin['last_attempt'][ssid] = now
            _rejoin_event('attempt', f'"{ssid}" is in range ({visible[ssid]} dBm) but the repeater is down; reconnecting')
            res = _repeater_connect(ssid)
            _rejoin_event('connected' if res.get('ok') else 'failed',
                          f'"{ssid}" connected' if res.get('ok') else f'"{ssid}": {res.get("error")}')
            if res.get('ok'):
                _rejoin['down_since'] = None
                _rejoin['last_ok'][ssid] = time.time()   # success is confirmed after REJOIN_STABLE_S
            else:
                _rejoin['failures'][ssid] = _rejoin['failures'].get(ssid, 0) + 1
        except Exception as e:
            _glinet['sid'] = None
            _rejoin_event('error', str(e)[:200])

# Network map: every device on the boat router, identified by MAC vendor
# (nmap's IEEE OUI table) plus hostname, with live up/down rates. Rates come
# from the router's per-client byte totals between polls -- its own rx/tx
# rate fields update too rarely. Verified 2026-10-05: total_rx is what the
# DEVICE received (download), total_tx what it sent (upload). Read-only.
# Password/key fields from the router are never passed on.
OUI_FILE = '/usr/share/nmap/nmap-mac-prefixes'
_oui = {'map': None}
_map_prev = {}          # mac -> (time, total_rx, total_tx)
_map_cache = {'t': 0.0, 'data': None}
MAP_CACHE_TTL_S = 8

def _oui_vendor(mac):
    if _oui['map'] is None:
        m = {}
        try:
            for line in open(OUI_FILE, encoding='utf-8', errors='replace'):
                if line[:1] != '#' and len(line) > 7:
                    m[line[:6].upper()] = line[7:].strip()
        except OSError:
            pass
        _oui['map'] = m
    hexmac = mac.replace(':', '').replace('-', '').upper()
    if len(hexmac) >= 2 and int(hexmac[1], 16) & 0x2:
        return None, True                     # locally administered = randomized "private" MAC
    return _oui['map'].get(hexmac[:6]), False

_KIND_BY_NAME = [(r'iphone|android|pixel|phone|galaxy-s|sm-[sga]', 'phone'), (r'ipad|tab', 'tablet'),
                 (r'macbook|laptop|desktop|-pc\b|^pc-|windows|thinkpad|surface|imac', 'computer'),
                 (r'cam|doorbell', 'camera'), (r'\btv\b|roku|firetv|chromecast|appletv|shield', 'tv'),
                 (r'echo|alexa|sonos|homepod|speaker', 'speaker'),
                 (r'relay|plug|switch|light|bulb|shelly|tasmota|esp|sonoff|tuya|sensor', 'iot'),
                 (r'raspberry|\bpi\b|rpi', 'pi'), (r'cerbo|victron|venus', 'victron'),
                 (r'garmin|raymarine|axiom|navico|b&g|simrad|furuno', 'marine')]
_KIND_BY_VENDOR = [(r'raspberry', 'pi'), (r'victron', 'victron'), (r'garmin|raymarine|navico|furuno', 'marine'),
                   (r'espressif|tuya|shelly|itead|sonoff|allterco|lumi|signify|philips lighting', 'iot'),
                   (r'hikvision|dahua|reolink|amcrest|axis comm|ezviz|wyze', 'camera'),
                   (r'sonos|bose', 'speaker'), (r'roku|vizio|tcl', 'tv'),
                   (r'gl technologies|tp-link|netgear|ubiquiti|mikrotik|cisco|aruba|starlink|spacex', 'network'),
                   (r'intel|dell|hewlett|hp inc|lenovo|asustek|micro-star|liteon|azurewave|realtek|gigabyte', 'computer')]

def _device_kind(name, vendor, private):
    n = (name or '').lower()
    for pat, kind in _KIND_BY_NAME:
        if re.search(pat, n):
            return kind
    v = (vendor or '').lower()
    for pat, kind in _KIND_BY_VENDOR:
        if re.search(pat, v):
            return kind
    if 'apple' in v or 'samsung' in v or 'google' in v or 'oneplus' in v or 'xiaomi' in v or 'motorola' in v:
        return 'phone'
    return 'phone' if private else 'unknown'      # randomized MACs are almost always phones/tablets

# User-assigned names/types per MAC (Network Map > click a device). Plain JSON
# next to the app; phones with randomized MACs may need re-naming if they rotate.
NETMAP_DEVICES_FILE = os.path.join(NETWORK_STATE_DIR, 'network_devices.json')
NETMAP_KINDS = ['phone', 'tablet', 'computer', 'pi', 'iot', 'camera', 'tv', 'speaker', 'network', 'victron', 'marine', 'unknown']

def _netmap_overrides():
    try:
        d = json.load(open(NETMAP_DEVICES_FILE))
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}

@app.route('/api/router/device', methods=['POST'])
def router_device_set():
    body = request.get_json(silent=True) or {}
    mac = str(body.get('mac') or '').upper()
    if not re.fullmatch(r'([0-9A-F]{2}:){5}[0-9A-F]{2}', mac):
        return jsonify({'ok': False, 'error': 'bad MAC'}), 400
    name = str(body.get('name') or '').strip()[:40]
    kind = body.get('kind') or ''
    if kind and kind not in NETMAP_KINDS:
        return jsonify({'ok': False, 'error': 'unknown type'}), 400
    ov = _netmap_overrides()
    if name or kind:
        ov[mac] = {k: v for k, v in (('name', name), ('kind', kind)) if v}
    else:
        ov.pop(mac, None)                       # both blank = back to automatic
    tmp = NETMAP_DEVICES_FILE + '.new'
    with open(tmp, 'w') as f:
        json.dump(ov, f, indent=1, sort_keys=True)
    os.replace(tmp, NETMAP_DEVICES_FILE)
    with _glinet['lock']:
        _map_cache['data'] = None
    return jsonify({'ok': True})

def _router_map():
    st = _glinet_status()
    overrides = _netmap_overrides()
    clients = (_glinet_call('clients', 'get_list') or {}).get('clients') or []
    try:
        with open('/sys/class/net/eth0/address') as f:
            my_mac = f.read().strip().upper()
    except OSError:
        my_mac = ''
    now = time.time()
    devices = []
    for c in clients:
        mac = (c.get('mac') or '').upper()
        if not mac:
            continue
        vendor, private = _oui_vendor(mac)
        name = c.get('name') or ''
        this_pi = mac == my_mac
        try:
            trx, ttx = int(c.get('total_rx') or 0), int(c.get('total_tx') or 0)
        except ValueError:
            trx = ttx = 0
        down = up = None
        prev = _map_prev.get(mac)
        if prev and now > prev[0] and c.get('online'):
            dt = now - prev[0]
            down = max(0.0, (trx - prev[1]) / dt)
            up = max(0.0, (ttx - prev[2]) / dt)
        _map_prev[mac] = (now, trx, ttx)
        devices.append({
            'mac': mac, 'ip': c.get('ip'), 'name': 'Server' if this_pi else (name or None),
            'hostname': name or None, 'iface': c.get('iface'), 'online': bool(c.get('online')),
            'vendor': vendor, 'private_mac': private, 'this_pi': this_pi,
            'kind': 'pi' if this_pi else _device_kind(name, vendor, private),
            'down_Bps': down, 'up_Bps': up, 'total_down': trx, 'total_up': ttx,
        })
        ov = overrides.get(mac)
        if ov:                                  # user-assigned name / type win over guesses
            devices[-1]['auto_name'], devices[-1]['auto_kind'] = devices[-1]['name'], devices[-1]['kind']
            devices[-1]['name'] = ov.get('name') or devices[-1]['name']
            devices[-1]['kind'] = ov.get('kind') or devices[-1]['kind']
            devices[-1]['custom'] = True
    devices.sort(key=lambda d: (not d['online'], {'cable': 0, '5G': 1, '2.4G': 2}.get(d['iface'], 3),
                                not d['this_pi'], (d['name'] or d['ip'] or '').lower()))
    online = [d for d in devices if d['online']]
    st['devices'] = devices
    st['totals'] = {'down_Bps': sum(d['down_Bps'] or 0 for d in online), 'up_Bps': sum(d['up_Bps'] or 0 for d in online),
                    'online': len(online)}
    return st

@app.route('/api/router/map')
def router_map():
    now = time.time()
    with _glinet['lock']:
        if _map_cache['data'] is None or now - _map_cache['t'] > MAP_CACHE_TTL_S:
            try:
                data = _router_map()
                data['ok'] = True
            except Exception as e:
                _glinet['sid'] = None
                data = {'ok': False, 'error': str(e)}
            data['autorejoin'] = _rejoin_public_state()
            _map_cache['data'], _map_cache['t'] = data, now
        return jsonify(_map_cache['data'])

# Data usage per uplink. The router keeps no WAN counters (only for cellular
# modems), so the Pi meters it: every minute (from the auto-rejoin loop, which
# only one dashboard process runs) it sums the growth of every client's byte
# totals and books it to the uplink that was active. Approximate: traffic
# between boat devices is counted too, and a sample is skipped across counter
# resets. Kept per day (62 days) and per month in network_usage.json.
NETMAP_USAGE_FILE = os.path.join(NETWORK_STATE_DIR, 'network_usage.json')
_usage = {'prev': {}, 'lock': threading.Lock()}

def _usage_load():
    try:
        d = json.load(open(NETMAP_USAGE_FILE))
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}

def _usage_sample():
    clients = (_glinet_call('clients', 'get_list') or {}).get('clients') or []
    st = _glinet_call('kmwan', 'get_status') or {}
    cfg = _glinet_call('kmwan', 'get_config') or {}
    metric = {c['interface']: c.get('metric', 99) for c in cfg.get('interfaces', [])}
    online = sorted((i['interface'] for i in st.get('interfaces', []) if i.get('status_v4') == 0), key=lambda k: metric.get(k, 99))
    active = online[0] if online else None
    down = up = 0
    cur = {}
    for c in clients:
        mac = (c.get('mac') or '').upper()
        try:
            trx, ttx = int(c.get('total_rx') or 0), int(c.get('total_tx') or 0)
        except ValueError:
            continue
        cur[mac] = (trx, ttx)
        prev = _usage['prev'].get(mac)
        if prev and trx >= prev[0] and ttx >= prev[1]:          # skip counter resets
            down += trx - prev[0]
            up += ttx - prev[1]
    _usage['prev'] = cur
    if not active or (down == 0 and up == 0):
        return
    now = datetime.now()
    with _usage['lock']:
        d = _usage_load()
        for bucket, key in (('months', now.strftime('%Y-%m')), ('days', now.strftime('%Y-%m-%d'))):
            e = d.setdefault(bucket, {}).setdefault(key, {}).setdefault(active, {'down': 0, 'up': 0})
            e['down'] += down
            e['up'] += up
        for old in sorted(d.get('days', {}))[:-62]:
            d['days'].pop(old, None)
        d['since'] = d.get('since') or now.isoformat(timespec='seconds')
        tmp = NETMAP_USAGE_FILE + '.new'
        with open(tmp, 'w') as f:
            json.dump(d, f)
        os.replace(tmp, NETMAP_USAGE_FILE)

@app.route('/api/router/uplink/<iface>')
def router_uplink(iface):
    if iface not in ('wan', 'wwan'):
        return jsonify({'ok': False, 'error': 'unknown uplink'}), 404
    try:
        st = _glinet_status()
    except Exception as e:
        _glinet['sid'] = None
        return jsonify({'ok': False, 'error': str(e)})
    up = next((i for i in st.get('interfaces', []) if i['interface'] == iface), {})
    d = _usage_load()
    now = datetime.now()
    month, last_month = now.strftime('%Y-%m'), (now.replace(day=1) - timedelta(days=1)).strftime('%Y-%m')
    pick = lambda bucket, key: (d.get(bucket, {}).get(key, {}) or {}).get(iface, {'down': 0, 'up': 0})
    days = d.get('days', {})
    last30 = {'down': 0, 'up': 0}
    for k in sorted(days)[-30:]:
        e = (days[k] or {}).get(iface) or {}
        last30['down'] += e.get('down', 0); last30['up'] += e.get('up', 0)
    out = {'ok': True, 'iface': iface, 'label': up.get('label'), 'online': up.get('online'),
           'active': st.get('active') == iface, 'priority': [i['interface'] for i in st.get('interfaces', [])].index(iface) + 1 if up else None,
           'usage': {'today': pick('days', now.strftime('%Y-%m-%d')), 'month': pick('months', month),
                     'last_month': pick('months', last_month), 'last_30_days': last30,
                     'month_name': now.strftime('%B'), 'last_month_name': (now.replace(day=1) - timedelta(days=1)).strftime('%B'),
                     'metered_since': d.get('since')},
           'rate': None}
    m = _map_cache.get('data') or {}
    if out['active'] and m.get('totals'):
        out['rate'] = {'down_Bps': m['totals'].get('down_Bps'), 'up_Bps': m['totals'].get('up_Bps')}
    if iface == 'wan':
        out['wan'] = st.get('wan')
        sl = _starlink_cache.get('data')
        if sl is None or time.time() - _starlink_cache['t'] > STARLINK_CACHE_TTL_S:
            try:
                sl = _starlink_status()
            except Exception as e:
                sl = {'online': False, 'error': str(e)}
            sl['fetched_at'] = datetime.now(timezone.utc).isoformat()
            _starlink_cache['data'], _starlink_cache['t'] = sl, time.time()
        out['starlink'] = sl
    else:
        rep_st = _glinet_call('repeater', 'get_status') or {}
        rep_st.pop('portal_info', None)
        cfg = rep_st.pop('config', None) or {}
        out['repeater'] = {k: v for k, v in rep_st.items() if k not in ('key', 'password', 'passwd')}
        out['repeater']['ssid'] = cfg.get('ssid')
        try:   # signal as heard by the Pi's own Wi-Fi (the router doesn't report it)
            r = subprocess.run(['sudo', '-n', WIFI_SCAN_HELPER], capture_output=True, text=True, timeout=45)
            vis = {n['ssid']: n for n in (json.loads(r.stdout or '{}').get('networks') or [])}
            out['pi_sees'] = vis.get(cfg.get('ssid'))
        except Exception:
            out['pi_sees'] = None
        out['autorejoin'] = _rejoin_public_state()
    return jsonify(out)

@app.route('/api/router/repeater/reconnect', methods=['POST'])
def router_repeater_reconnect():
    body = request.get_json(silent=True) or {}
    try:
        res = _repeater_connect(body.get('ssid'))
        if res.get('ok'):
            _rejoin['failures'].pop(res.get('ssid'), None)
    except Exception as e:
        res = {'ok': False, 'error': str(e)}
    _rejoin_event('manual', (f'"{res.get("ssid")}" connected' if res.get('ok') else f'reconnect failed: {res.get("error")}'))
    return jsonify(res)

# Repeater networks saved on the router (Network Map > Repeater networks).
# Same router calls as its own admin page; Wi-Fi passwords go browser ->
# Flask -> router only and are never sent back (saved list strips `key`).
# A router scan or a connect briefly retunes the boat Wi-Fi radio.
def _random_repeater_mac():
    import random
    first = random.choice('0123456789ABCDEF') + random.choice('26AE')      # locally administered, like the router UI
    return ':'.join([first] + [f'{random.randrange(256):02X}' for _ in range(5)])

@app.route('/api/router/repeater/saved')
def router_repeater_saved():
    try:
        saved = (_glinet_call('repeater', 'get_saved_ap_list') or {}).get('res') or []
        st = _glinet_call('repeater', 'get_status') or {}
    except Exception as e:
        _glinet['sid'] = None
        return jsonify({'ok': False, 'error': str(e)})
    target = (st.get('config') or {}).get('ssid')
    return jsonify({'ok': True, 'connected': bool(st.get('running') and st.get('state') == 2), 'target': target,
                    'networks': [{'ssid': a.get('ssid'), 'has_password': bool(a.get('key')), 'protocol': a.get('protocol'),
                                  'current': a.get('ssid') == target} for a in saved]})

@app.route('/api/router/repeater/scan', methods=['POST'])
def router_repeater_scan():
    try:
        res = _glinet_call_params('repeater', 'scan', {'all_band': True, 'refresh': True}, timeout=60)
        saved = {a.get('ssid') for a in ((_glinet_call('repeater', 'get_saved_ap_list') or {}).get('res') or [])}
    except Exception as e:
        _glinet['sid'] = None
        return jsonify({'ok': False, 'error': str(e)})
    best = {}
    for ap in (res or {}).get('res') or []:
        ssid = ap.get('ssid')
        if not ssid or not ssid.strip():
            continue                                    # hidden network
        if ssid not in best or (ap.get('signal') or -999) > (best[ssid].get('signal') or -999):
            best[ssid] = ap
    nets = [{'ssid': s, 'signal': a.get('signal'), 'band': a.get('band'), 'channel': a.get('channel'),
             'secure': bool((a.get('encryption') or {}).get('enabled')), 'saved': s in saved}
            for s, a in best.items()]
    nets.sort(key=lambda n: -(n['signal'] or -999))
    return jsonify({'ok': True, 'networks': nets})

@app.route('/api/router/repeater/add', methods=['POST'])
def router_repeater_add():
    body = request.get_json(silent=True) or {}
    ssid = str(body.get('ssid') or '')
    password = body.get('password') or ''
    if not ssid.strip() or len(ssid.encode('utf-8')) > 32:
        return jsonify({'ok': False, 'error': 'network name must be 1-32 bytes'}), 400
    if password and not (8 <= len(password) <= 63):
        return jsonify({'ok': False, 'error': 'password must be 8-63 characters (or empty for an open network)'}), 400
    # Payload as the router UI builds it for a new network (repeaterFn): DHCP,
    # randomized repeater MAC, remember=true. Joining is how the router saves it.
    params = {'ssid': ssid, 'remember': True, 'protocol': 'dhcp', 'disguise': False, 'manual': False,
              'auto_portal': False, 'macaddr': {'mode': 'random', 'macaddr': _random_repeater_mac(), 'update': 'none'}}
    if password:
        params['key'] = password
    with _glinet['lock']:
        _glinet['data'] = None
        _map_cache['data'] = None
    try:
        _glinet_call_params('repeater', 'scan', {'refresh': True}, timeout=60)
    except Exception:
        pass
    try:
        _glinet_call_params('repeater', 'connect', params, timeout=30)
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)})
    deadline = time.time() + 60
    while time.time() < deadline:
        time.sleep(3)
        try:
            st = _glinet_call('repeater', 'get_status') or {}
        except Exception:
            continue
        if st.get('running') and st.get('state') == 2:
            _rejoin_event('manual', f'"{ssid}" added and connected')
            return jsonify({'ok': True, 'ssid': ssid})
    _rejoin_event('manual', f'"{ssid}" added but did not connect within 60 s')
    return jsonify({'ok': False, 'ssid': ssid, 'saved': True,
                    'error': 'saved on the router, but it did not connect within 60 s (wrong password or out of range?)'})

@app.route('/api/router/repeater/forget', methods=['POST'])
def router_repeater_forget():
    ssid = (request.get_json(silent=True) or {}).get('ssid')
    if not ssid:
        return jsonify({'ok': False, 'error': 'ssid required'}), 400
    disconnected = False
    try:
        # remove_saved_ap only deletes the entry; a live connection to that network
        # keeps running, so disconnect first when it's the network in use.
        st = _glinet_call('repeater', 'get_status') or {}
        if (st.get('config') or {}).get('ssid') == ssid and st.get('running'):
            _glinet_call_params('repeater', 'disconnect', {}, timeout=30)
            disconnected = True
        _glinet_call_params('repeater', 'remove_saved_ap', {'ssid': ssid})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)})
    _rejoin['failures'].pop(ssid, None)
    _rejoin['last_ok'].pop(ssid, None)
    with _glinet['lock']:
        _glinet['data'] = None
        _map_cache['data'] = None
    _rejoin_event('manual', f'"{ssid}" forgotten' + (' (disconnected)' if disconnected else ''))
    return jsonify({'ok': True, 'disconnected': disconnected})

@app.route('/api/router/autorejoin', methods=['POST'])
def router_autorejoin_toggle():
    body = request.get_json(silent=True) or {}
    _rejoin['enabled'] = bool(body.get('enabled'))
    try:
        json.dump({'enabled': _rejoin['enabled']}, open(REJOIN_STATE_FILE, 'w'))
    except OSError:
        pass
    with _glinet['lock']:
        _glinet['data'] = None
    return jsonify({'ok': True, 'enabled': _rejoin['enabled'], 'runner': _rejoin['runner']})
# ─── end boat router siloed addition ────────────────────────────────────────

# ─── Webcams siloed addition ────────────────────────────────────────────────
# The boat's Reolink E1 Outdoor SE PoE (pan/tilt). Snapshots and PTZ go
# through the camera's HTTP API (/cgi-bin/api.cgi, needs HTTP enabled in the
# camera's Network > Advanced > Server settings), logging in with
# REOLINK_USER / REOLINK_PASS from secrets.env, so the browser never sees the
# camera or its password; works through the Cloudflare tunnel too. Recording
# and the full-res live view come from webcam_recorder.py (RTSP). Delete this
# block plus the "Webcams" blocks in static-src/index.html to remove the feature.
# (Replaced the two home Dahua cameras, 192.168.200.200/.201, 2026-11-01.)
WEBCAMS = {
    '1': {'name': 'Boat', 'host': '192.168.10.201', 'ptz': True, 'hd_label': '3840×2160'},
}
REOLINK_PTZ_OPS = {'Left', 'Right', 'Up', 'Down', 'LeftUp', 'LeftDown', 'RightUp', 'RightDown',
                   'ZoomInc', 'ZoomDec', 'Stop'}

# Token login (password in the JSON body, like the camera's own web page):
# user/password as URL parameters fail on this firmware when the password has
# characters such as "!". The token is reused until shortly before its lease
# ends. The camera locks out after 10 bad logins, and the snapshot view polls
# every second, so after a failed login we don't try again for 5 minutes.
REOLINK_LOGIN_BACKOFF_S = 300
_reolink_auth = {}   # host -> {'token', 'expires', 'failed_at'}
_reolink_lock = threading.Lock()

def _reolink_token(cam, renew=False):
    host = cam['host']
    with _reolink_lock:
        a = _reolink_auth.setdefault(host, {'token': None, 'expires': 0, 'failed_at': 0})
        now = time.time()
        if not renew and a['token'] and now < a['expires']:
            return a['token']
        if now - a['failed_at'] < REOLINK_LOGIN_BACKOFF_S:
            raise RuntimeError('login failed recently; check REOLINK_USER / REOLINK_PASS (retrying in a few minutes)')
        s = get_secrets()
        r = requests.post(f"http://{host}/cgi-bin/api.cgi", params={'cmd': 'Login'}, timeout=5,
                          json=[{'cmd': 'Login', 'action': 0, 'param': {'User': {
                              'Version': '0', 'userName': s.get('REOLINK_USER', 'admin'), 'password': s.get('REOLINK_PASS', '')}}}])
        r.raise_for_status()
        body = r.json()[0]
        if body.get('code') != 0:
            a.update(token=None, failed_at=now)
            raise RuntimeError('camera login failed: ' + body.get('error', {}).get('detail', '?'))
        tok = body['value']['Token']
        a.update(token=tok['name'], expires=now + int(tok.get('leaseTime', 3600)) - 60, failed_at=0)
        return a['token']

def _reolink_api(cam, cmd, param=None, timeout=5, raw=False, **query):
    url = f"http://{cam['host']}/cgi-bin/api.cgi"
    for attempt in (0, 1):
        params = {'cmd': cmd, 'token': _reolink_token(cam, renew=attempt == 1), **query}
        if raw:
            r = requests.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            if r.headers.get('Content-Type', '').startswith('image/') or attempt:
                return r
            continue   # a JSON error instead of a picture: token expired, log in again
        r = requests.post(url, params=params, json=[{'cmd': cmd, 'action': 0, 'param': param or {}}], timeout=timeout)
        r.raise_for_status()
        body = r.json()[0]
        if body.get('code') == 0:
            return body.get('value', {})
        if body.get('error', {}).get('rspCode') != -6 or attempt:   # -6 = "please login first"
            raise RuntimeError(body.get('error', {}).get('detail', 'camera refused the command'))

@app.route('/api/webcams')
def webcams_list():
    return jsonify([{'id': k, 'name': v['name'], 'host': v['host'], 'ptz': v.get('ptz', False),
                     'hd_label': v.get('hd_label', '')} for k, v in WEBCAMS.items()])

@app.route('/api/webcams/<cam_id>/snapshot')
def webcam_snapshot(cam_id):
    cam = WEBCAMS.get(cam_id)
    if not cam:
        return jsonify({'error': 'unknown camera'}), 404
    try:
        # 640x360 keeps the 1-per-second low-data view small over Starlink
        r = _reolink_api(cam, 'Snap', raw=True, channel=0, rs=uuid.uuid4().hex[:12], width=640, height=360)
        if not r.headers.get('Content-Type', '').startswith('image/'):
            raise RuntimeError(r.text[:200])
    except (requests.RequestException, RuntimeError) as e:
        return jsonify({'error': f"{cam['name']} unreachable: {e}"}), 502
    return Response(r.content, mimetype=r.headers['Content-Type'], headers={'Cache-Control': 'no-store'})

@app.route('/api/webcams/<cam_id>/ptz', methods=['POST'])
def webcam_ptz(cam_id):
    # {"op": "Left", "speed": 32} starts moving until {"op": "Stop"};
    # {"preset": 1} goes to a preset saved in the Reolink app.
    cam = WEBCAMS.get(cam_id)
    if not cam or not cam.get('ptz'):
        return jsonify({'error': 'unknown camera'}), 404
    d = request.get_json(silent=True) or {}
    if 'nudge_ms' in d and d.get('op') in REOLINK_PTZ_OPS - {'Stop'}:
        # One step: move, wait, stop -- all here, so a slow or dropped
        # connection can't stretch the step or leave the camera turning.
        ms = max(50, min(1500, int(d['nudge_ms'])))
        try:
            _reolink_api(cam, 'PtzCtrl', {'channel': 0, 'op': d['op'], 'speed': max(1, min(64, int(d.get('speed', 32))))})
            time.sleep(ms / 1000)
        except (requests.RequestException, RuntimeError, ValueError) as e:
            return jsonify({'error': f"{cam['name']}: {e}"}), 502
        finally:
            try:
                _reolink_api(cam, 'PtzCtrl', {'channel': 0, 'op': 'Stop'})
            except (requests.RequestException, RuntimeError):
                pass
        return jsonify({'status': 'ok'})
    if 'preset' in d:
        param = {'channel': 0, 'op': 'ToPos', 'id': int(d['preset']), 'speed': 32}
    elif d.get('op') in REOLINK_PTZ_OPS:
        param = {'channel': 0, 'op': d['op'], 'speed': max(1, min(64, int(d.get('speed', 32))))}
    else:
        return jsonify({'error': 'bad op'}), 400
    try:
        _reolink_api(cam, 'PtzCtrl', param)
    except (requests.RequestException, RuntimeError, ValueError) as e:
        return jsonify({'error': f"{cam['name']}: {e}"}), 502
    return jsonify({'status': 'ok'})

# Spotlight (white LED). Switched on from the dashboard it always goes off
# again after WEBCAM_LIGHT_AUTO_OFF_S, timed here on the server so a closed tab
# or dropped connection can't leave it burning (at anchor a bright white light
# bothers neighbours / can be mistaken for a vessel light). Reolink's own smart
# mode (on at night when it sees a person/vehicle/animal) is left as configured.
WEBCAM_LIGHT_AUTO_OFF_S = 600
_webcam_light_timers = {}   # cam_id -> (threading.Timer, off_at epoch)

def _webcam_light_set(cam, on):
    _reolink_api(cam, 'SetWhiteLed', {'WhiteLed': {'channel': 0, 'state': 1 if on else 0}})

def _webcam_light_auto_off(cam_id):
    _webcam_light_timers.pop(cam_id, None)
    try:
        _webcam_light_set(WEBCAMS[cam_id], False)
    except (requests.RequestException, RuntimeError):
        pass

# At startup: light off, and Reolink's automatic mode off (mode 0; the user
# doesn't want it switching itself on), since a restart loses the auto-off
# timer above. Retries for ~5 min because after a power cut the camera may
# boot after the Pi. (With the dev reloader this runs twice; harmless.)
def _webcam_light_startup_off():
    pending = [cid for cid, c in WEBCAMS.items() if c.get('ptz')]
    for _ in range(10):
        for cid in list(pending):
            try:
                _reolink_api(WEBCAMS[cid], 'SetWhiteLed', {'WhiteLed': {'channel': 0, 'state': 0, 'mode': 0}})
                pending.remove(cid)
            except (requests.RequestException, RuntimeError, ValueError):
                pass
        if not pending:
            return
        time.sleep(30)

threading.Thread(target=_webcam_light_startup_off, daemon=True).start()

@app.route('/api/webcams/<cam_id>/light', methods=['GET', 'POST'])
def webcam_light(cam_id):
    cam = WEBCAMS.get(cam_id)
    if not cam or not cam.get('ptz'):
        return jsonify({'error': 'unknown camera'}), 404
    try:
        if request.method == 'POST':
            on = bool((request.get_json(silent=True) or {}).get('on'))
            old = _webcam_light_timers.pop(cam_id, None)
            if old:
                old[0].cancel()
            _webcam_light_set(cam, on)
            if on:
                t = threading.Timer(WEBCAM_LIGHT_AUTO_OFF_S, _webcam_light_auto_off, args=(cam_id,))
                t.daemon = True
                t.start()
                _webcam_light_timers[cam_id] = (t, time.time() + WEBCAM_LIGHT_AUTO_OFF_S)
            state = on   # the camera reports the new state only a second or two later
        else:
            state = _reolink_api(cam, 'GetWhiteLed', {'channel': 0}).get('WhiteLed', {}).get('state') == 1
    except (requests.RequestException, RuntimeError, ValueError) as e:
        return jsonify({'error': f"{cam['name']}: {e}"}), 502
    timer = _webcam_light_timers.get(cam_id)
    return jsonify({'on': state, 'off_in_s': max(0, round(timer[1] - time.time())) if state and timer else None})

# Infrared night vision: normally Auto (the camera switches it by darkness).
# Forcing it On or Off from the dashboard is an override that goes back to
# Auto after WEBCAM_IR_OVERRIDE_S, timed here like the light; dashboard
# startup also puts it back to Auto. (The camera's range only lists Auto/Off,
# but "On" is accepted and works.)
WEBCAM_IR_OVERRIDE_S = 600
WEBCAM_IR_STATES = {'auto': 'Auto', 'on': 'On', 'off': 'Off'}
# 2026-11-29: the user wants the IR kept off at night unless turned on by hand,
# so the resting state is Off instead of Auto. A manual On goes back to this
# after WEBCAM_IR_OVERRIDE_S; set back to 'Auto' to restore the old behaviour.
WEBCAM_IR_DEFAULT = 'Off'
WEBCAM_IR_ENFORCE_S = 300   # re-assert the default this often (camera reboot, Reolink app)
_webcam_ir_timers = {}   # cam_id -> (threading.Timer, back_to_auto_at epoch)

def _webcam_ir_set(cam, state):
    _reolink_api(cam, 'SetIrLights', {'IrLights': {'channel': 0, 'state': state}})

def _webcam_ir_auto(cam_id):
    _webcam_ir_timers.pop(cam_id, None)
    try:
        _webcam_ir_set(WEBCAMS[cam_id], WEBCAM_IR_DEFAULT)
    except (requests.RequestException, RuntimeError):
        pass

def _webcam_ir_startup_auto():
    pending = [cid for cid, c in WEBCAMS.items() if c.get('ptz')]
    for _ in range(10):
        for cid in list(pending):
            try:
                _webcam_ir_set(WEBCAMS[cid], WEBCAM_IR_DEFAULT)
                pending.remove(cid)
            except (requests.RequestException, RuntimeError, ValueError):
                pass
        if not pending:
            break
        time.sleep(30)
    # Keep it there: a camera reboot or the Reolink app could put it back on
    # Auto. Skipped while a manual override from the dashboard is running.
    while True:
        time.sleep(WEBCAM_IR_ENFORCE_S)
        for cid, c in WEBCAMS.items():
            if not c.get('ptz') or cid in _webcam_ir_timers:
                continue
            try:
                st = _reolink_api(c, 'GetIrLights', {'channel': 0}).get('IrLights', {}).get('state')
                if st and st != WEBCAM_IR_DEFAULT and cid not in _webcam_ir_timers:
                    _webcam_ir_set(c, WEBCAM_IR_DEFAULT)
            except (requests.RequestException, RuntimeError, ValueError):
                pass

threading.Thread(target=_webcam_ir_startup_auto, daemon=True).start()

# The camera only reports "Auto", not whether the IR is lit right now. It is
# lit when the camera is in night mode, and night mode is black-and-white, so
# on Auto we look at a small snapshot: no colour = night = IR on. (Cached a few
# seconds; the page polls every 15 s.)
_webcam_bw_cache = {}   # cam_id -> (epoch, is_black_and_white)

def _webcam_is_bw(cam_id):
    t, bw = _webcam_bw_cache.get(cam_id, (0, None))
    if time.time() - t < 8:
        return bw
    r = _reolink_api(WEBCAMS[cam_id], 'Snap', raw=True, channel=0, rs=uuid.uuid4().hex[:12], width=160, height=90)
    img = Image.open(io.BytesIO(r.content)).convert('RGB')
    px = list(img.getdata())
    colour = sum(abs(r_ - g) + abs(g - b) for r_, g, b in px) / len(px)
    bw = colour < 3
    _webcam_bw_cache[cam_id] = (time.time(), bw)
    return bw

@app.route('/api/webcams/<cam_id>/ir', methods=['GET', 'POST'])
def webcam_ir(cam_id):
    cam = WEBCAMS.get(cam_id)
    if not cam or not cam.get('ptz'):
        return jsonify({'error': 'unknown camera'}), 404
    try:
        if request.method == 'POST':
            mode = str((request.get_json(silent=True) or {}).get('mode', '')).lower()
            if mode not in WEBCAM_IR_STATES:
                return jsonify({'error': 'mode must be auto, on or off'}), 400
            old = _webcam_ir_timers.pop(cam_id, None)
            if old:
                old[0].cancel()
            _webcam_ir_set(cam, WEBCAM_IR_STATES[mode])
            if WEBCAM_IR_STATES[mode] != WEBCAM_IR_DEFAULT:
                t = threading.Timer(WEBCAM_IR_OVERRIDE_S, _webcam_ir_auto, args=(cam_id,))
                t.daemon = True
                t.start()
                _webcam_ir_timers[cam_id] = (t, time.time() + WEBCAM_IR_OVERRIDE_S)
        else:
            state = _reolink_api(cam, 'GetIrLights', {'channel': 0}).get('IrLights', {}).get('state', 'Auto')
            mode = state.lower() if state.lower() in WEBCAM_IR_STATES else 'auto'
    except (requests.RequestException, RuntimeError, ValueError) as e:
        return jsonify({'error': f"{cam['name']}: {e}"}), 502
    timer = _webcam_ir_timers.get(cam_id)
    if mode == 'auto':
        try:
            lit = _webcam_is_bw(cam_id)
        except (requests.RequestException, RuntimeError, OSError):
            lit = None
    else:
        lit = mode == 'on'
    return jsonify({'mode': mode, 'on': lit,
                    'auto_in_s': max(0, round(timer[1] - time.time())) if timer else None})

@app.route('/api/webcams/<cam_id>/ptz/presets')
def webcam_ptz_presets(cam_id):
    cam = WEBCAMS.get(cam_id)
    if not cam or not cam.get('ptz'):
        return jsonify({'error': 'unknown camera'}), 404
    try:
        v = _reolink_api(cam, 'GetPtzPreset', {'channel': 0})
    except (requests.RequestException, RuntimeError, ValueError) as e:
        return jsonify({'error': f"{cam['name']}: {e}", 'presets': []}), 502
    presets = [{'id': p['id'], 'name': p.get('name') or f"Preset {p['id']}"}
               for p in v.get('PtzPreset', []) if p.get('enable')]
    return jsonify({'presets': presets})

# Playback of webcam_recorder.py's rolling 24 h recordings. It writes 5-minute
# MP4s named by UTC start time to <recordings_dir>/<cam id>/; the recordings
# dir comes from its config (~/.config/webcams/cameras.json, which also holds
# the camera login and so stays out of this repo).
WEBCAM_REC_NAME = re.compile(r'^\d{8}-\d{6}\.mp4$')

def _webcam_recordings_dir():
    try:
        with open(os.path.expanduser('~/.config/webcams/cameras.json')) as f:
            return json.load(f)['recordings_dir']
    except (OSError, ValueError, KeyError):
        return os.path.expanduser('~/webcam_recordings')

@app.route('/api/webcams/<cam_id>/recordings')
def webcam_recordings(cam_id):
    if cam_id not in WEBCAMS:
        return jsonify({'error': 'unknown camera'}), 404
    cam_dir = os.path.join(_webcam_recordings_dir(), cam_id)
    try:
        names = sorted(f for f in os.listdir(cam_dir) if WEBCAM_REC_NAME.match(f))
    except FileNotFoundError:
        names = []
    out = []
    for i, name in enumerate(names):
        start = datetime.strptime(name[:15], '%Y%m%d-%H%M%S').replace(tzinfo=timezone.utc).timestamp()
        try:
            st = os.stat(os.path.join(cam_dir, name))
        except FileNotFoundError:
            continue    # pruned between listdir and stat
        # a segment ends where the next begins; the one being written ends at its last write
        end = min(st.st_mtime, datetime.strptime(names[i + 1][:15], '%Y%m%d-%H%M%S')
                  .replace(tzinfo=timezone.utc).timestamp()) if i + 1 < len(names) else st.st_mtime
        out.append({'file': name, 'start': start, 'end': max(end, start), 'bytes': st.st_size,
                    'recording': i == len(names) - 1 and time.time() - st.st_mtime < 30})
    return jsonify({'camera': WEBCAMS[cam_id]['name'], 'segments': out})

@app.route('/api/webcams/<cam_id>/recordings/<name>')
def webcam_recording_file(cam_id, name):
    if cam_id not in WEBCAMS or not WEBCAM_REC_NAME.match(name):
        return jsonify({'error': 'not found'}), 404
    # conditional=True gives Range support, which the video player needs to seek
    resp = send_from_directory(os.path.join(_webcam_recordings_dir(), cam_id), name,
                               mimetype='video/mp4', conditional=True)
    # no-store, not no-cache: Cloudflare caches .mp4 by extension and, on a
    # cache miss, ignores the player's Range header and pulls the whole 300 MB
    # file from the boat first -- remote playback sat on "Loading…" for minutes.
    # Uncacheable, the Range requests go straight through (206) and seek fast.
    resp.headers['Cache-Control'] = 'no-store, private'
    return resp

# Keyframe times (seconds) of a finished recording, for fast playback (8x and
# up): the player steps from keyframe to keyframe instead of decoding every 4K
# frame, which no browser keeps up with at 16x. Read from the MP4 index
# (moov: stts = frame durations, stss = keyframe numbers) at the front of the
# finished file -- a few hundred KB, no decoding. The file still being recorded
# has no index yet; it returns [] and the player just seeks by time.
_webcam_kf_cache = {}

def _mp4_keyframe_times(path):
    def boxes(buf, off, end):
        while off + 8 <= end:
            size, typ = struct.unpack('>I4s', buf[off:off + 8])
            head = 8
            if size == 1:
                size, head = struct.unpack('>Q', buf[off + 8:off + 16])[0], 16
            if size < head:
                return
            yield typ, off + head, off + size
            off += size
    with open(path, 'rb') as f:
        moov = None
        off = 0
        while moov is None:
            f.seek(off)
            h = f.read(16)
            if len(h) < 8:
                return []
            size, typ = struct.unpack('>I4s', h[:8])
            if size == 1:
                size = struct.unpack('>Q', h[8:16])[0]
            if typ == b'moov':
                f.seek(off)
                moov = f.read(size)
            elif typ == b'mdat' or size < 8:
                return []          # index at the end or missing (file still being written)
            off += size
    for t, s, e in boxes(moov, 8, len(moov)):
        if t != b'trak':
            continue
        kids = {}
        def collect(b, o, en):
            for tt, ss, ee in boxes(b, o, en):
                kids[tt] = (ss, ee)
                if tt in (b'mdia', b'minf', b'stbl'):
                    collect(b, ss, ee)
        collect(moov, s, e)
        if b'vmhd' not in kids or b'stss' not in kids or b'stts' not in kids:
            continue               # not the video track
        ms = kids[b'mdhd'][0]
        timescale = struct.unpack('>I', moov[ms + (20 if moov[ms] == 1 else 12):][:4])[0]
        ss = kids[b'stts'][0]
        n = struct.unpack('>I', moov[ss + 4:ss + 8])[0]
        starts, t_acc = [], 0      # start time of every frame
        for i in range(n):
            count, delta = struct.unpack('>II', moov[ss + 8 + 8 * i:ss + 16 + 8 * i])
            for _ in range(count):
                starts.append(t_acc)
                t_acc += delta
        ks = kids[b'stss'][0]
        n = struct.unpack('>I', moov[ks + 4:ks + 8])[0]
        nums = struct.unpack('>%dI' % n, moov[ks + 8:ks + 8 + 4 * n])
        return [round(starts[k - 1] / timescale, 3) for k in nums if 0 < k <= len(starts)]
    return []

@app.route('/api/webcams/<cam_id>/recordings/<name>/keyframes')
def webcam_recording_keyframes(cam_id, name):
    if cam_id not in WEBCAMS or not WEBCAM_REC_NAME.match(name):
        return jsonify({'error': 'not found'}), 404
    path = os.path.join(_webcam_recordings_dir(), cam_id, name)
    try:
        key = (path, os.stat(path).st_mtime)
    except FileNotFoundError:
        return jsonify({'error': 'not found'}), 404
    if key not in _webcam_kf_cache:
        try:
            times = _mp4_keyframe_times(path)
        except (OSError, ValueError, IndexError, struct.error):
            times = []
        if len(_webcam_kf_cache) > 50:
            _webcam_kf_cache.clear()
        _webcam_kf_cache[key] = times
    return jsonify({'keyframes': _webcam_kf_cache[key]})

# Full-resolution Live view: the recorder also keeps a short rolling HLS
# playlist per camera in RAM (live_dir in its config); serve it as-is.
WEBCAM_LIVE_NAME = re.compile(r'^(index\.m3u8|seg\d+\.ts)$')

@app.route('/api/webcams/<cam_id>/live/<name>')
def webcam_live_file(cam_id, name):
    if cam_id not in WEBCAMS or not WEBCAM_LIVE_NAME.match(name):
        return jsonify({'error': 'not found'}), 404
    try:
        with open(os.path.expanduser('~/.config/webcams/cameras.json')) as f:
            live_dir = json.load(f)['live_dir']
    except (OSError, ValueError, KeyError):
        return jsonify({'error': 'live feed not configured'}), 404
    playlist = name.endswith('.m3u8')
    resp = send_from_directory(os.path.join(live_dir, cam_id), name,
                               mimetype='application/vnd.apple.mpegurl' if playlist else 'video/mp2t')
    resp.headers['Cache-Control'] = 'no-store' if playlist else 'max-age=60'
    return resp
WEBCAM_AUDIO_NAME = re.compile(r'^(index\.m3u8|init\.mp4|aseg\d+\.m4s)$')

@app.route('/api/webcams/<cam_id>/live/audio/<name>')
def webcam_live_audio_file(cam_id, name):
    # Audio-only live feed (camera microphone) written by webcam_recorder.py
    # for cameras with "live_audio": true -- the Webcams tab's Listen button.
    if cam_id not in WEBCAMS or not WEBCAM_AUDIO_NAME.match(name):
        return jsonify({'error': 'not found'}), 404
    try:
        with open(os.path.expanduser('~/.config/webcams/cameras.json')) as f:
            live_dir = json.load(f)['live_dir']
    except (OSError, ValueError, KeyError):
        return jsonify({'error': 'live feed not configured'}), 404
    playlist = name.endswith('.m3u8')
    resp = send_from_directory(os.path.join(live_dir, cam_id, 'audio'), name,
                               mimetype='application/vnd.apple.mpegurl' if playlist else 'audio/mp4')
    resp.headers['Cache-Control'] = 'no-store' if playlist else 'max-age=60'
    return resp
# ─── end Webcams siloed addition ────────────────────────────────────────────

# ─── Victron Bluetooth (Orion-Tr Smart) siloed addition ─────────────────────
# victron_ble_bridge.py reads the Orions' Bluetooth "Instant Readout"
# broadcasts (they have no VE.Direct port, so VRM never sees them) and
# publishes boat/victron/<name>/<field>. Served flat as <name>_<field>, e.g.
# orion_house_state. Broadcasts are irregular (the bridge heartbeats every
# 30s), hence the longer staleness window than the simulator route above.
VICTRON_BLE_PREFIX = 'boat/victron/'
VICTRON_BLE_STALE_S = 120

@app.route('/api/victron/ble')
def victron_ble():
    cutoff = datetime.now(timezone.utc).timestamp() - VICTRON_BLE_STALE_S
    out = {}
    with mqtt_lock:
        items = [(t, v) for t, v in mqtt_state['topics'].items() if t.startswith(VICTRON_BLE_PREFIX)]
    for topic, entry in items:
        try:
            if datetime.fromisoformat(entry['time']).timestamp() < cutoff:
                continue
        except (KeyError, ValueError):
            continue
        key = topic[len(VICTRON_BLE_PREFIX):].replace('/', '_')
        try:
            out[key] = float(entry['value'])
        except ValueError:
            out[key] = entry['value']
    return jsonify(out)
# ─── end Victron Bluetooth siloed addition ──────────────────────────────────

# ─── ADAM-6017 shunts siloed addition ───────────────────────────────────────
# adam_bridge.py polls the ADAM-6017 (192.168.10.250) every 2 s and publishes
# boat/adam/<name>/mv|current. Served flat as <name>_<field>, e.g.
# alternator_current. The Electrical tab uses alternator_current in place of
# the simulator's estimate while it's fresh.
ADAM_PREFIX = 'boat/adam/'
ADAM_STALE_S = 15

@app.route('/api/adam')
def adam_shunts():
    cutoff = datetime.now(timezone.utc).timestamp() - ADAM_STALE_S
    out = {}
    with mqtt_lock:
        items = [(t, v) for t, v in mqtt_state['topics'].items() if t.startswith(ADAM_PREFIX)]
    for topic, entry in items:
        key = topic[len(ADAM_PREFIX):].replace('/', '_')
        if key == 'status':
            continue
        try:
            if datetime.fromisoformat(entry['time']).timestamp() < cutoff:
                continue
            out[key] = float(entry['value'])
        except (KeyError, ValueError):
            continue
    return jsonify(out)
# ─── end ADAM-6017 shunts siloed addition ───────────────────────────────────

# ─── Electrical history siloed addition ─────────────────────────────────────
# History for the Electrical tab devices VRM doesn't have (simulated shunts /
# MPPTs / alternator, Bluetooth Orions, derived DC loads), recorded by
# electrical_history.py into its own SQLite file. Same response shape as the
# other pen-chart endpoints: {series: {key: {times, values}}}.
import electrical_history

# VRM snapshot for the recorder's Energy balance, fetched at most once a minute
# (the diagnostics call is shared VRM API quota with /api/victron and the
# tank/battery monitor).
_vrm_cache = {'t': 0.0, 'd': {}}
def vrm_cached(max_age_s=60):
    if time.time() - _vrm_cache['t'] > max_age_s:
        try:
            _vrm_cache['d'] = get_vrm_data() or {}
        except Exception as e:
            print(f'vrm_cached: {e}')
        _vrm_cache['t'] = time.time()
    return _vrm_cache['d']

@app.route('/api/electrical/history')
def electrical_history_route():
    keys = [k.strip() for k in (request.args.get('metrics') or '').split(',') if k.strip()]
    try:
        return jsonify({'series': electrical_history.series(keys, request.args.get('range', '1h'))})
    except Exception as e:
        return jsonify({'series': {k: {'times': [], 'values': [], 'error': str(e)} for k in keys}})
# ─── end Electrical history siloed addition ─────────────────────────────────

# ─── Disk free space (siloed addition, 2026-10-07) ───────────────────────────
# The Server Health Disk Usage / Boot Partition cards only get a percentage
# over MQTT (boat/system/disk_percent); this read-only route adds the absolute
# free / total bytes so the cards can say "444 GB free of 1.8 TB".
# To back out: delete this block and the matching JS block in index.html.
@app.route('/api/system/disk_space')
def system_disk_space():
    out = {}
    for key, path in (('root', '/'), ('boot', '/boot/firmware')):
        try:
            u = shutil.disk_usage(path)
            out[key] = {'path': path, 'total': u.total, 'used': u.used, 'free': u.free}
        except OSError:
            out[key] = None
    return jsonify(out)
# ─── end Disk free space siloed addition ─────────────────────────────────────

# ─── Plex movies (siloed addition, 2026-10-07) ───────────────────────────────
# Media tab > Movies: a dashboard-style front end for the Plex Media Server on
# this Pi. Everything goes through these routes so the Plex token
# (PLEX_TOKEN in /etc/dashboard/secrets.env) never reaches the browser, and
# the page stays same-origin (works over HTTPS / Cloudflare, and night mode's
# red filter applies to the video too).
#  - H.264 + AAC/MP3 in MP4 files play straight from the file (Range passthrough).
#  - Anything else (MKV, AC3 audio) uses Plex's HLS "universal" transcoder with
#    directStream: the video is copied, only audio is converted, so the Pi copes.
# Playback progress is reported to Plex (/:/timeline), so resume points and
# watched state stay in sync with other Plex apps.
# To back out: delete this block and the matching Media-tab blocks in index.html.
PLEX_URL = 'http://127.0.0.1:32400'
_plex_cache = {'movies': None, 'at': 0, 'section': None}
_plex_lock = threading.Lock()
_PLEX_RK_RE = re.compile(r'^\d{1,10}$')
_PLEX_CID_RE = re.compile(r'[^A-Za-z0-9_-]')

def _plex_token():
    try:
        return get_secrets().get('PLEX_TOKEN', '')
    except OSError:
        return ''

def _plex_headers(cid=None):
    cid = _PLEX_CID_RE.sub('', cid or '')[:40]
    return {
        'X-Plex-Token': _plex_token(),
        'X-Plex-Client-Identifier': 'exitstrategy-dashboard' + ('-' + cid if cid else ''),
        'X-Plex-Product': 'Exit Strategy Dashboard',
        'X-Plex-Platform': 'Chrome',
        'X-Plex-Device': 'Web',
        'X-Plex-Device-Name': 'Exit Strategy Dashboard',
        'X-Plex-Version': '1.0',
        'Accept': 'application/json',
    }

def _plex_get(path, params=None, cid=None, timeout=20, **kw):
    return requests.get(PLEX_URL + path, params=params, headers=_plex_headers(cid), timeout=timeout, **kw)

def _plex_movie_section():
    if _plex_cache['section']:
        return _plex_cache['section']
    r = _plex_get('/library/sections')
    r.raise_for_status()
    for d in r.json()['MediaContainer'].get('Directory', []):
        if d.get('type') == 'movie':
            _plex_cache['section'] = d['key']
            return d['key']
    return None

def _plex_direct_ok(media):
    # Browsers play H.264 with AAC or MP3 in an MP4 container natively.
    return (media.get('container') in ('mp4', 'm4v') and media.get('videoCodec') == 'h264'
            and media.get('audioCodec') in ('aac', 'mp3'))

def _plex_brief(m):
    media = (m.get('Media') or [{}])[0]
    return {
        'id': m.get('ratingKey'), 'title': m.get('title'), 'year': m.get('year'),
        'sortTitle': m.get('titleSort') or m.get('title'),
        'duration': m.get('duration'), 'contentRating': m.get('contentRating'),
        'rating': m.get('audienceRating') or m.get('rating'),
        'summary': m.get('summary'), 'tagline': m.get('tagline'),
        'genres': [g['tag'] for g in m.get('Genre', [])],
        'directors': [g['tag'] for g in m.get('Director', [])],
        'cast': [g['tag'] for g in m.get('Role', [])][:6],
        'thumb': m.get('thumb'), 'art': m.get('art'),
        'addedAt': m.get('addedAt'), 'viewOffset': m.get('viewOffset') or 0,
        'viewCount': m.get('viewCount') or 0, 'lastViewedAt': m.get('lastViewedAt'),
        'resolution': media.get('videoResolution'),
        'direct': _plex_direct_ok(media),
    }

@app.route('/api/plex/status')
def plex_status():
    if not _plex_token():
        return jsonify({'configured': False, 'reachable': False})
    try:
        r = _plex_get('/identity', timeout=5)
        return jsonify({'configured': True, 'reachable': r.ok})
    except requests.RequestException:
        return jsonify({'configured': True, 'reachable': False})

@app.route('/api/plex/movies')
def plex_movies():
    if not _plex_token():
        return jsonify({'error': 'PLEX_TOKEN not set'}), 503
    with _plex_lock:
        fresh = request.args.get('refresh') != '1' and _plex_cache['movies'] is not None \
            and time.time() - _plex_cache['at'] < 120
        if not fresh:
            try:
                sec = _plex_movie_section()
                r = _plex_get(f'/library/sections/{sec}/all', params={'type': 1}, timeout=60)
                r.raise_for_status()
                _plex_cache['movies'] = [_plex_brief(m) for m in r.json()['MediaContainer'].get('Metadata', [])]
                # Plex's own Continue Watching list (honours "remove from continue watching").
                try:
                    cw = _plex_get('/hubs/continueWatching', timeout=15).json()['MediaContainer']
                    cw_items = cw.get('Metadata') or [x for h in cw.get('Hub', []) for x in h.get('Metadata', [])]
                    _plex_cache['continue'] = [x['ratingKey'] for x in cw_items if x.get('type') == 'movie']
                except (requests.RequestException, ValueError, KeyError):
                    _plex_cache['continue'] = [m['id'] for m in _plex_cache['movies'] if m['viewOffset']]
                _plex_cache['at'] = time.time()
            except (requests.RequestException, ValueError, KeyError) as e:
                if _plex_cache['movies'] is None:
                    return jsonify({'error': f'Plex unavailable: {e}'}), 502
        return jsonify({'movies': _plex_cache['movies'], 'continue': _plex_cache.get('continue', [])})

@app.route('/api/plex/movie/<rk>')
def plex_movie(rk):
    if not _PLEX_RK_RE.match(rk):
        return jsonify({'error': 'bad id'}), 400
    try:
        r = _plex_get(f'/library/metadata/{rk}')
        r.raise_for_status()
        m = r.json()['MediaContainer']['Metadata'][0]
    except (requests.RequestException, ValueError, KeyError, IndexError) as e:
        return jsonify({'error': f'Plex unavailable: {e}'}), 502
    d = _plex_brief(m)
    d['cast'] = [g['tag'] for g in m.get('Role', [])][:12]
    return jsonify(d)

@app.route('/api/plex/image')
def plex_image():
    path = request.args.get('path', '')
    if not path.startswith('/library/metadata/') or '..' in path:
        return jsonify({'error': 'bad path'}), 400
    try:
        w = max(40, min(1920, int(request.args.get('w', 240))))
        h = max(40, min(1080, int(request.args.get('h', 360))))
    except ValueError:
        return jsonify({'error': 'bad size'}), 400
    try:
        r = _plex_get('/photo/:/transcode', params={'url': path, 'width': w, 'height': h, 'minSize': 1, 'upscale': 1}, timeout=20)
    except requests.RequestException:
        return '', 502
    if not r.ok:
        return '', r.status_code
    resp = Response(r.content, mimetype=r.headers.get('Content-Type', 'image/jpeg'))
    resp.headers['Cache-Control'] = 'public, max-age=604800'
    return resp

@app.route('/api/plex/movie/<rk>/file')
def plex_movie_file(rk):
    # Direct play: stream the original file through, honouring Range for seeking.
    if not _PLEX_RK_RE.match(rk):
        return jsonify({'error': 'bad id'}), 400
    try:
        m = _plex_get(f'/library/metadata/{rk}').json()['MediaContainer']['Metadata'][0]
        media = m['Media'][0]
        part = media['Part'][0]['key']
    except (requests.RequestException, ValueError, KeyError, IndexError):
        return jsonify({'error': 'not found'}), 404
    if not _plex_direct_ok(media):
        return jsonify({'error': 'needs HLS'}), 409
    hdrs = _plex_headers()
    hdrs.pop('Accept', None)
    if request.headers.get('Range'):
        hdrs['Range'] = request.headers['Range']
    try:
        up = requests.get(PLEX_URL + part, headers=hdrs, stream=True, timeout=(10, 60))
    except requests.RequestException:
        return '', 502
    out = {k: up.headers[k] for k in ('Content-Type', 'Content-Length', 'Content-Range', 'Accept-Ranges') if k in up.headers}
    out.setdefault('Accept-Ranges', 'bytes')
    def gen():
        try:
            for chunk in up.iter_content(256 * 1024):
                yield chunk
        finally:
            up.close()
    return Response(gen(), status=up.status_code, headers=out, direct_passthrough=True)

@app.route('/api/plex/hls/start.m3u8')
def plex_hls_start():
    rk = request.args.get('id', '')
    session = _PLEX_CID_RE.sub('', request.args.get('session', ''))[:64]
    if not _PLEX_RK_RE.match(rk) or not session:
        return jsonify({'error': 'bad id/session'}), 400
    q = {'path': f'/library/metadata/{rk}', 'mediaIndex': 0, 'partIndex': 0, 'protocol': 'hls',
         'fastSeek': 1, 'directPlay': 0, 'directStream': 1, 'directStreamAudio': 0,
         'videoQuality': 100, 'maxVideoBitrate': 20000, 'subtitles': 'none',
         'session': session, 'X-Plex-Session-Identifier': session}
    hdrs = _plex_headers(request.args.get('cid'))
    hdrs.pop('Accept', None)   # Plex answers start.m3u8 with 400 when JSON is requested
    try:
        r = requests.get(PLEX_URL + '/video/:/transcode/universal/start.m3u8', params=q, headers=hdrs, timeout=30)
    except requests.RequestException:
        return '', 502
    # The playlist's URIs are relative ("session/<id>/base/index.m3u8"), so they
    # resolve to /api/plex/hls/session/... below.
    return Response(r.content, status=r.status_code, mimetype='application/vnd.apple.mpegurl',
                    headers={'Cache-Control': 'no-store'})

@app.route('/api/plex/hls/session/<path:sub>')
def plex_hls_session(sub):
    if '..' in sub or not re.match(r'^[A-Za-z0-9_-]+/[A-Za-z0-9_./-]+$', sub):
        return '', 400
    hdrs = _plex_headers(request.args.get('cid'))
    hdrs.pop('Accept', None)
    try:
        up = requests.get(f'{PLEX_URL}/video/:/transcode/universal/session/{sub}', headers=hdrs, stream=True, timeout=(10, 90))
    except requests.RequestException:
        return '', 502
    ctype = up.headers.get('Content-Type') or ('application/vnd.apple.mpegurl' if sub.endswith('.m3u8') else 'video/MP2T')
    def gen():
        try:
            for chunk in up.iter_content(256 * 1024):
                yield chunk
        finally:
            up.close()
    return Response(gen(), status=up.status_code, mimetype=ctype, headers={'Cache-Control': 'no-store'})

@app.route('/api/plex/hls/stop', methods=['POST'])
def plex_hls_stop():
    d = request.get_json(silent=True) or {}
    session = _PLEX_CID_RE.sub('', str(d.get('session', '')))[:64]
    if session:
        try:
            _plex_get('/video/:/transcode/universal/stop', params={'session': session}, cid=d.get('cid'), timeout=10)
        except requests.RequestException:
            pass
    return jsonify({'status': 'ok'})

@app.route('/api/plex/movie/<rk>/action', methods=['POST'])
def plex_movie_action(rk):
    # Movie context menu: remove from Continue Watching / mark watched / unwatched.
    if not _PLEX_RK_RE.match(rk):
        return jsonify({'error': 'bad id'}), 400
    action = (request.get_json(silent=True) or {}).get('action')
    try:
        if action == 'remove_continue':
            r = requests.put(PLEX_URL + '/actions/removeFromContinueWatching', params={'ratingKey': rk},
                             headers=_plex_headers(), timeout=15)
        elif action in ('watched', 'unwatched'):
            r = _plex_get('/:/scrobble' if action == 'watched' else '/:/unscrobble',
                          params={'key': rk, 'identifier': 'com.plexapp.plugins.library'}, timeout=15)
        else:
            return jsonify({'error': 'unknown action'}), 400
    except requests.RequestException:
        return jsonify({'error': 'Plex unavailable'}), 502
    if not r.ok:
        return jsonify({'error': f'Plex said {r.status_code}'}), 502
    with _plex_lock:
        _plex_cache['at'] = 0
    return jsonify({'status': 'ok'})

@app.route('/api/plex/timeline', methods=['POST'])
def plex_timeline():
    # Progress report -> Plex keeps the resume point / watched state.
    d = request.get_json(silent=True) or {}
    rk = str(d.get('id', ''))
    state = d.get('state')
    if not _PLEX_RK_RE.match(rk) or state not in ('playing', 'paused', 'stopped'):
        return jsonify({'error': 'bad id/state'}), 400
    try:
        t_ms = int(float(d.get('time', 0)) * 1000)
        dur_ms = int(float(d.get('duration', 0)) * 1000)
    except (TypeError, ValueError):
        return jsonify({'error': 'bad time'}), 400
    params = {'ratingKey': rk, 'key': f'/library/metadata/{rk}', 'state': state,
              'time': t_ms, 'duration': dur_ms}
    if d.get('session'):
        params['X-Plex-Session-Identifier'] = _PLEX_CID_RE.sub('', str(d['session']))[:64]
    try:
        _plex_get('/:/timeline', params=params, cid=d.get('cid'), timeout=10)
        if dur_ms and t_ms >= 0.95 * dur_ms and state == 'stopped':
            _plex_get('/:/scrobble', params={'key': rk, 'identifier': 'com.plexapp.plugins.library'}, cid=d.get('cid'), timeout=10)
    except requests.RequestException:
        return jsonify({'error': 'Plex unavailable'}), 502
    with _plex_lock:
        _plex_cache['at'] = 0   # resume points changed; refetch the list next time
    return jsonify({'status': 'ok'})
# ─── end Plex movies siloed addition ─────────────────────────────────────────

# ─── Plex Live TV (siloed addition, 2026-10-07) ──────────────────────────────
# Media tab > Live TV: Plex's free channels (epg.provider.plex.tv, ~690 FAST
# channels, no DRM). That service puts the account token into its playlist
# URLs, so the master/variant playlists come through here with the token
# swapped for /api/plex/live/pl?u=... links; the video segments themselves are
# on the broadcasters' CDNs (CORS *, no token) and load straight into the
# browser, so the Pi only relays small text files. Uses boat internet data.
# The guide is per channel per day only, so it's fetched on demand and cached.
# To back out: delete this block and the Live TV parts of the Media-tab blocks.
import base64
PLEX_EPG = 'https://epg.provider.plex.tv'
_plexlive = {'channels': None, 'parts': {}, 'at': 0}
_plexlive_guide = {}   # (gridKey, date) -> (fetched_at, [programs])
_plexlive_lock = threading.Lock()
_PLEXLIVE_ID_RE = re.compile(r'^[A-Za-z0-9-]{8,80}$')

def _plexlive_headers(json_accept=True):
    h = _plex_headers()
    if not json_accept:
        h.pop('Accept', None)
    return h

def _plexlive_load_channels(force=False):
    with _plexlive_lock:
        if not force and _plexlive['channels'] is not None and time.time() - _plexlive['at'] < 6 * 3600:
            return _plexlive['channels']
        r = requests.get(PLEX_EPG + '/lineups/plex/channels', headers=_plexlive_headers(), timeout=30)
        r.raise_for_status()
        chans, parts = [], {}
        for c in r.json()['MediaContainer'].get('Channel', []):
            if c.get('hidden') or c.get('language') != 'en':
                continue          # English channels only (user asked to drop Spanish etc.)
            try:
                part = c['Media'][0]['Part'][0]['key']
            except (KeyError, IndexError):
                continue
            parts[c['id']] = part
            chans.append({'id': c['id'], 'title': c.get('title'), 'thumb': c.get('thumb'),
                          'summary': c.get('summary'), 'lang': c.get('language'),
                          'hd': bool(c.get('isHd')), 'grid': c.get('gridKey')})
        chans.sort(key=lambda c: (c['title'] or '').lower())
        _plexlive.update(channels=chans, parts=parts, at=time.time())
        return chans

def _plexlive_pl_url(abs_url):
    # epg.provider.plex.tv URL -> our relay link, token removed.
    # Plex spells it x-plex-token here (lower case) -- match any case.
    u = re.sub(r'([?&])x-plex-token=[^&]*&?', r'\1', abs_url, flags=re.I).rstrip('?&')
    return '/api/plex/live/pl?u=' + base64.urlsafe_b64encode(u.encode()).decode().rstrip('=')

def _plexlive_rewrite(text, base_url):
    token = _plex_token()
    def fix(uri):
        absu = requests.compat.urljoin(base_url, uri.strip())
        host = re.sub(r'^https?://([^/]+).*', r'\1', absu)
        return _plexlive_pl_url(absu) if host == 'epg.provider.plex.tv' else absu
    out = []
    for line in text.splitlines():
        if line and not line.startswith('#'):
            line = fix(line)
        elif 'URI="' in line:
            line = re.sub(r'URI="([^"]+)"', lambda m: 'URI="' + fix(m.group(1)) + '"', line)
        out.append(line)
    body = '\n'.join(out) + '\n'
    if token and token in body:          # belt and braces: never hand the token to a browser
        body = body.replace(token, '')
    return body

def _plexlive_add_token(url):
    # Relay links carry no token; put it back only on the server-side request.
    sep = '&' if '?' in url else '?'
    return url + sep + 'X-Plex-Token=' + _plex_token()

def _plexlive_fetch_playlist(url):
    try:
        r = requests.get(url, headers=_plexlive_headers(json_accept=False), timeout=20)
    except requests.RequestException:
        return Response('upstream unavailable', status=502)
    if not r.ok:
        return Response('', status=r.status_code)
    return Response(_plexlive_rewrite(r.text, r.url), mimetype='application/vnd.apple.mpegurl',
                    headers={'Cache-Control': 'no-store'})

_plexlive_net = {'t': 0, 'v': (None, None)}

def _plexlive_uplink():
    # (on_starlink, label). The boat's Starlink is the router's Ethernet WAN, so
    # Live TV is off whenever that is the active uplink (user asked: no live TV
    # streaming on Starlink). Uses the router status (itself cached) at most
    # every 20 s, since stream playlists refresh every few seconds. Unknown -> allowed.
    if time.time() - _plexlive_net['t'] < 20:
        return _plexlive_net['v']
    try:
        st = router_status().get_json() or {}
        v = (st.get('active') == 'wan', st.get('active_label')) if st.get('ok') else (None, None)
    except Exception:
        v = (None, None)
    _plexlive_net.update(t=time.time(), v=v)
    return v

def _plexlive_blocked():
    on_sl, _ = _plexlive_uplink()
    if on_sl:
        return Response('Live TV is off while the boat is on Starlink', status=403, mimetype='text/plain')
    return None

@app.route('/api/plex/live/netcheck')
def plexlive_netcheck():
    on_sl, label = _plexlive_uplink()
    return jsonify({'starlink': bool(on_sl), 'uplink': label, 'known': on_sl is not None})

@app.route('/api/plex/live/channels')
def plexlive_channels():
    if not _plex_token():
        return jsonify({'error': 'PLEX_TOKEN not set'}), 503
    try:
        return jsonify({'channels': _plexlive_load_channels(request.args.get('refresh') == '1')})
    except (requests.RequestException, ValueError, KeyError) as e:
        return jsonify({'error': f'Plex Live TV unavailable (needs internet): {e}'}), 502

@app.route('/api/plex/live/<cid>/index.m3u8')
def plexlive_master(cid):
    if not _PLEXLIVE_ID_RE.match(cid):
        return '', 400
    blocked = _plexlive_blocked()
    if blocked:
        return blocked
    try:
        _plexlive_load_channels()
    except (requests.RequestException, ValueError, KeyError):
        return '', 502
    part = _plexlive['parts'].get(cid)
    if not part:
        return '', 404
    return _plexlive_fetch_playlist(PLEX_EPG + part)

@app.route('/api/plex/live/pl')
def plexlive_playlist():
    enc = request.args.get('u', '')
    try:
        url = base64.urlsafe_b64decode(enc + '=' * (-len(enc) % 4)).decode()
    except (ValueError, UnicodeDecodeError):
        return '', 400
    if not url.startswith(PLEX_EPG + '/'):
        return '', 400            # only relay Plex's own playlist host
    blocked = _plexlive_blocked()  # also stops a stream already playing (its playlist refreshes)
    if blocked:
        return blocked
    return _plexlive_fetch_playlist(_plexlive_add_token(url))

@app.route('/api/plex/live/guide/<grid>')
def plexlive_guide(grid):
    # Programmes from now on for one channel (today + tomorrow, local dates).
    if not re.match(r'^[A-Za-z0-9]{6,40}$', grid):
        return jsonify({'error': 'bad channel'}), 400
    now = time.time()
    progs = []
    for day in (datetime.now(), datetime.now() + timedelta(days=1)):
        key = (grid, day.strftime('%Y-%m-%d'))
        with _plexlive_lock:
            hit = _plexlive_guide.get(key)
        if hit and now - hit[0] < 1800:
            items = hit[1]
        else:
            try:
                r = requests.get(PLEX_EPG + '/grid', params={'channelGridKey': grid, 'date': key[1]},
                                 headers=_plexlive_headers(), timeout=20)
                r.raise_for_status()
                items = []
                for x in r.json()['MediaContainer'].get('Metadata', []):
                    for m in x.get('Media', []):
                        items.append({'title': x.get('title'), 'show': x.get('grandparentTitle'),
                                      'type': x.get('type'), 'summary': (x.get('summary') or '')[:400],
                                      'begins': m.get('beginsAt'), 'ends': m.get('endsAt')})
            except (requests.RequestException, ValueError, KeyError):
                items = []
            with _plexlive_lock:
                _plexlive_guide[key] = (now, items)
                if len(_plexlive_guide) > 3000:          # keep the cache bounded
                    for k in sorted(_plexlive_guide, key=lambda k: _plexlive_guide[k][0])[:1000]:
                        _plexlive_guide.pop(k, None)
        progs.extend(items)
    seen, out = set(), []
    for pgm in sorted(progs, key=lambda p: p['begins'] or 0):
        if (pgm['ends'] or 0) <= now or (pgm['begins'], pgm['title']) in seen:
            continue
        seen.add((pgm['begins'], pgm['title']))
        out.append(pgm)
    return jsonify({'programs': out[:16]})
# ─── end Plex Live TV siloed addition ────────────────────────────────────────

# ─── Admin tools in Diagnostics (siloed addition, 2026-10-10) ────────────────
# Diagnostics > Console / Database embed Shell In A Box (https://127.0.0.1:4200,
# localhost-only, self-signed) and phpMyAdmin (http://127.0.0.1:8081) through
# these routes, so they work on the boat without internet and stay same-origin
# (night mode applies). They are only as protected as the dashboard itself:
# Cloudflare Access away from the boat; on the boat network, the tools' own
# Linux / database logins. Both tools use relative URLs, so a path prefix works;
# redirects are rewritten, and phpMyAdmin's X-Frame-Options DENY becomes
# SAMEORIGIN so it can sit in the dashboard's frame.
# To back out: delete this block and the matching Diagnostics blocks in index.html.
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
ADMIN_TOOLS = {
    'console': {'base': 'https://127.0.0.1:4200', 'verify': False},
    'db':      {'base': 'http://127.0.0.1:8081',  'verify': True},
    'claude':  {'base': 'http://127.0.0.1:5020',  'verify': True},   # Claude panel (claude_web/, siloed 2026-12-13)
}
_ADMIN_HOP = {'connection', 'keep-alive', 'transfer-encoding', 'content-encoding', 'content-length',
              'proxy-authenticate', 'proxy-authorization', 'te', 'trailers', 'upgrade'}
_ADMIN_FWD = ('Content-Type', 'Cookie', 'User-Agent', 'Accept', 'Accept-Language',
              'X-Requested-With', 'Cache-Control', 'Pragma', 'If-None-Match', 'If-Modified-Since')

@app.route('/api/tools/<tool>/', defaults={'sub': ''}, methods=['GET', 'POST', 'HEAD'])
@app.route('/api/tools/<tool>/<path:sub>', methods=['GET', 'POST', 'HEAD'])
def admin_tool_proxy(tool, sub):
    cfg = ADMIN_TOOLS.get(tool)
    if not cfg or '..' in sub.split('/'):
        return '', 404
    prefix = f'/api/tools/{tool}/'
    url = f"{cfg['base']}/{sub}"
    if request.query_string:
        url += '?' + request.query_string.decode('latin-1')
    hdrs = {k: request.headers[k] for k in _ADMIN_FWD if k in request.headers}
    hdrs['X-Forwarded-Proto'] = request.headers.get('X-Forwarded-Proto', request.scheme)
    try:
        up = requests.request(request.method, url, headers=hdrs, data=request.get_data(),
                              allow_redirects=False, verify=cfg['verify'], stream=True, timeout=(5, 120))
    except requests.RequestException:
        return Response(f'{tool} is not reachable on this Pi', status=502, mimetype='text/plain')
    out = []
    for k, v in up.raw.headers.items():
        lk = k.lower()
        if lk in _ADMIN_HOP:
            continue
        if lk == 'x-frame-options':
            v = 'SAMEORIGIN'
        elif lk == 'location':
            v = re.sub(r'^https?://[^/]+/', prefix, v)          # absolute to the tool itself
            if v.startswith('/') and not v.startswith(prefix):  # root-relative
                v = prefix + v.lstrip('/')
        out.append((k, v))
    if tool == 'console' and sub == '' and 'text/html' in (up.headers.get('Content-Type') or ''):
        # Shell In A Box's start page forces https: ("var hasSSL = true;") and
        # redirects itself; follow the dashboard's own scheme instead.
        body = up.content.decode('utf-8', 'replace').replace(
            'var hasSSL = true;', "var hasSSL = (document.location.protocol == 'https:');")
        up.close()
        return Response(body, status=up.status_code, headers=out)
    def gen():
        try:
            for chunk in up.iter_content(64 * 1024):
                yield chunk
        finally:
            up.close()
    return Response(gen(), status=up.status_code, headers=out)
# ─── end Admin tools siloed addition ─────────────────────────────────────────

@app.route('/api/health')
def health():
    return jsonify({'status': 'ok'})

# ─── Velair AC (siloed addition 2026-11-12) ─────────────────────────────────
# Velair Compact i16VSD Smart. Its wall panel (ESP8266, MAC 8c:4f:00:4c:b7:c8)
# has a local HTTP API, decoded from the Velair Android app: GET status, POST
# commands, form-encoded, headers X-UID (MAC) + X-serial (empty: the panel was
# never given one). No cloud involved. The panel stores whole degrees C only
# (limits from regs 202/203: 16-28 on ours); the dashboard shows F and steps
# one panel degree at a time.
# To back out: delete this block and the marked "Velair AC" blocks in
# static-src/index.html.
AC_HOST = os.environ.get('VELAIR_HOST', '192.168.10.200')
AC_UID = '8c:4f:00:4c:b7:c8'
AC_SP_MIN_C, AC_SP_MAX_C = 16, 28   # fallbacks; the unit's own limits come from regs 202/203
AC_MODES = {0: 'heating', 1: 'cooling', 3: 'dehumidification', 4: 'fanonly', 5: 'auto'}
AC_STATUS_TTL_S = 4
_ac_cache = {'t': 0.0, 'data': None, 'lock': threading.Lock()}

def _c_to_f(c):
    return round(c * 9 / 5 + 32) if isinstance(c, (int, float)) else None

def _ac_request(method, path, data=None):
    r = requests.request(method, f'http://{AC_HOST}/api/v/1/{path}', data=data, timeout=5,
                         headers={'X-UID': AC_UID, 'X-serial': ''})
    r.raise_for_status()
    j = r.json()
    if not j.get('success'):
        raise RuntimeError(j.get('error') or f'{path}: panel said no')
    return j

# Registers from Innova's Modbus sheet N273025C (the panel runs Innova's
# controller firmware; values matched our scan), read through the panel's
# rs485/read endpoint. 104 STAT and 105 ALR_STAT every status refresh;
# 202/203 setpoint limits and 222 fan hours every 5 min.
AC_ALARM_BITS = {0: 'communication', 1: 'air sensor', 2: 'H4 sensor', 3: 'water temperature block', 4: 'H2 sensor',
                 5: 'H4 water temperature', 6: 'heater over-temperature', 7: 'fan motor fault',
                 8: 'front grille open', 9: 'water temperature not suitable', 10: 'dirty filter',
                 11: 'second air sensor'}
AC_SLOW_REGS_TTL_S = 300
_ac_slow = {'t': 0.0, 'sp_min_c': AC_SP_MIN_C, 'sp_max_c': AC_SP_MAX_C, 'fan_hours': None}

def _ac_reg(addr):
    try:
        j = requests.post(f'http://{AC_HOST}/api/v/1/rs485/read', data='{"address":%d}' % addr, timeout=3,
                          headers={'X-UID': AC_UID, 'X-serial': '',
                                   'Content-Type': 'application/x-www-form-urlencoded'}).json()
        v = (j.get('RESULT') or {}).get('value') if j.get('success') else None
        return v if isinstance(v, int) else None
    except Exception:
        return None

def _ac_regs_extra():
    stat, alr = _ac_reg(104), _ac_reg(105)
    if time.time() - _ac_slow['t'] > AC_SLOW_REGS_TTL_S:
        lo, hi, hours = _ac_reg(202), _ac_reg(203), _ac_reg(222)
        if lo and hi and 50 <= lo < hi <= 400:
            _ac_slow['sp_min_c'] = int(round(lo / 10))
            _ac_slow['sp_max_c'] = int(hi // 10)          # 28.0 -> 28; never round above the limit
        _ac_slow['fan_hours'] = hours
        _ac_slow['t'] = time.time()
    return {
        'active': None if stat is None else ('cooling' if stat & 1 else 'heating' if stat & 2 else None),
        'standby': None if stat is None else bool(stat & (1 << 11)),
        'antifreeze': None if stat is None else bool(stat & (1 << 8)),
        'alarm_names': [] if not alr else [AC_ALARM_BITS.get(b, f'bit {b}') for b in range(16) if alr & (1 << b)],
        'sp_min_c': _ac_slow['sp_min_c'], 'sp_max_c': _ac_slow['sp_max_c'], 'fan_hours': _ac_slow['fan_hours'],
    }

def _ac_status(force=False):
    with _ac_cache['lock']:
        if not force and _ac_cache['data'] and time.time() - _ac_cache['t'] < AC_STATUS_TTL_S:
            return _ac_cache['data']
        try:
            r = _ac_request('GET', 'status').get('RESULT') or {}
            sp, t = r.get('sp'), r.get('t')
            # Room temp to 0.1 C from register 0 (T1); fall back to whole degrees.
            v0 = _ac_reg(0)
            if isinstance(v0, int) and 0 < v0 < 600 and isinstance(t, (int, float)) and abs(v0 / 10 - t) <= 1.5:
                t = v0 / 10
            regs = _ac_regs_extra()
            data = {
                'available': True,
                'power': r.get('ps') == 1,
                'mode': AC_MODES.get(r.get('wm'), f"mode {r.get('wm')}"),
                'setpoint_c': sp, 'setpoint_f': _c_to_f(sp),
                'room_c': t, 'room_f': _c_to_f(t),
                'fan': r.get('fs'),                     # 0 auto, 1-3
                'night': r.get('nm') == 1,
                'alarms': r.get('a') or [],
                'hotel_mode': r.get('hotelMode') == 1,
                'wifi_signal': r.get('wifi_signal'),
                'sp_min_c': regs['sp_min_c'], 'sp_max_c': regs['sp_max_c'],
                'active': regs['active'],               # 'cooling' / 'heating' / None (STAT reg 104)
                'standby': regs['standby'], 'antifreeze': regs['antifreeze'],
                'alarm_names': regs['alarm_names'],     # decoded ALR_STAT reg 105
                'fan_hours': regs['fan_hours'],         # ACL_TIM reg 222
            }
        except Exception as e:
            data = {'available': False, 'error': f'AC panel {AC_HOST}: {e}'}
        _ac_cache.update(t=time.time(), data=data)
        return data

@app.route('/api/ac/status')
def ac_status():
    return jsonify(_ac_status())

@app.route('/api/ac/command', methods=['POST'])
def ac_command():
    body = request.get_json(silent=True) or {}
    action, value = body.get('action'), body.get('value')
    try:
        if action == 'power':
            _ac_request('POST', 'power/on' if value else 'power/off')
        elif action == 'mode':
            if value not in AC_MODES.values():
                return jsonify({'ok': False, 'error': f'unknown mode {value!r}'}), 400
            _ac_request('POST', f'set/mode/{value}')
        elif action == 'setpoint_c':
            c = max(_ac_slow['sp_min_c'], min(_ac_slow['sp_max_c'], int(value)))   # unit's own limits (regs 202/203)
            _ac_request('POST', 'set/setpoint', {'p_temp': c})
        elif action == 'fan':
            _ac_request('POST', 'set/fan', {'value': max(0, min(3, int(value)))})
        else:
            return jsonify({'ok': False, 'error': f'unknown action {action!r}'}), 400
    except (TypeError, ValueError):
        return jsonify({'ok': False, 'error': 'bad value'}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': f'AC panel: {e}'}), 502
    return jsonify({'ok': True, 'status': _ac_status(force=True)})
# AC room-temperature history for the card's sparkline (2026-11-12): one
# sample a minute (room C, setpoint C, power), last 7 days (was 24 h; raised
# for the click-to-trend modal), kept in ac_history.json next to this file so
# a restart doesn't lose it. Saved every 10 samples to go easy on the SD card.
AC_HIST_EVERY_S = 60
AC_HIST_KEEP_S = 7 * 24 * 3600
AC_HIST_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ac_history.json')
_ac_hist = {'pts': [], 'lock': threading.Lock()}

def ac_history_loop():
    try:
        with open(AC_HIST_PATH) as f:
            _ac_hist['pts'] = [p for p in json.load(f) if isinstance(p, list) and len(p) == 4]
    except (OSError, ValueError):
        pass
    n = 0
    while True:
        try:
            st = _ac_status()
            if st.get('available') and st.get('room_c') is not None:
                now = int(time.time())
                with _ac_hist['lock']:
                    _ac_hist['pts'].append([now, st['room_c'], st.get('setpoint_c'), 1 if st.get('power') else 0])
                    _ac_hist['pts'] = [p for p in _ac_hist['pts'] if p[0] >= now - AC_HIST_KEEP_S]
                    pts = list(_ac_hist['pts'])
                n += 1
                if n % 10 == 0:
                    tmp = AC_HIST_PATH + '.tmp'
                    with open(tmp, 'w') as f:
                        json.dump(pts, f)
                    os.replace(tmp, AC_HIST_PATH)
        except Exception as e:
            print(f'ac_history_loop: {e}', flush=True)
        time.sleep(AC_HIST_EVERY_S)

# ─── AC fault alerts (siloed addition 2026-11-27) ───────────────────────────
# The Velair showed an F6 on its panel and stopped cooling (2026-11-27 ~13:50)
# without the dashboard noticing: the 1-minute status poll missed it, and an
# F-code may not show in the panel API at all. This loop polls the panel every
# AC_ALERT_POLL_S and:
#  - pushes "AC fault" when the panel's alarm list ('a') or ALR_STAT (reg 105)
#    is non-zero, with the raw codes, and remembers the last fault for the card;
#  - pushes "AC on but not cooling" when it's on in Cool, the cabin is
#    AC_NOT_COOLING_DELTA_C above the setpoint and the AC output load stays under
#    AC_COMPRESSOR_MIN_W for AC_NOT_COOLING_MIN minutes (no compressor running);
#  - logs every change of the raw codes (a, reg 104 STAT, reg 105, cp, panel
#    restarts) to ac_alarm_events.json so the F-code mapping can be worked out.
# Pushes only where AUTOMATION_HERE (production). Served at /api/ac/alerts; the
# AC card JS block shows it. To back out: delete this block, its thread line in
# __main__, the "AC fault alerts" JS block in index.html, and ac_alarm_events.json.
AC_ALERT_POLL_S = 15
AC_ALERT_PUSH = False   # user turned AC push alerts off 2026-11-27; card warning + event log stay. True to re-enable.
AC_NOT_COOLING_DELTA_C = 1.5
AC_COMPRESSOR_MIN_W = 250
AC_NOT_COOLING_MIN = 20
AC_ALERT_EVENTS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ac_alarm_events.json')
AC_ALERT_EVENTS_KEEP = 200
_ac_alert = {'lock': threading.Lock(), 'events': [], 'last_fault': None, 'fault_active': False,
             'not_cooling_since': None, 'not_cooling': False, 'raw': None, 'uptime': None}


def _ac_alert_event(text, now):
    with _ac_alert['lock']:
        _ac_alert['events'].append([int(now), text])
        _ac_alert['events'] = _ac_alert['events'][-AC_ALERT_EVENTS_KEEP:]
        ev = list(_ac_alert['events'])
    try:
        tmp = AC_ALERT_EVENTS_FILE + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(ev, f)
        os.replace(tmp, AC_ALERT_EVENTS_FILE)
    except OSError:
        pass


def ac_alert_loop():
    try:
        with open(AC_ALERT_EVENTS_FILE) as f:
            _ac_alert['events'] = [e for e in json.load(f) if isinstance(e, list)][-AC_ALERT_EVENTS_KEEP:]
        for ts, text in reversed(_ac_alert['events']):
            if text.startswith('FAULT'):
                _ac_alert['last_fault'] = {'at': ts, 'text': text[6:].strip()}
                break
    except (OSError, ValueError):
        pass
    while True:
        time.sleep(AC_ALERT_POLL_S)
        try:
            now = time.time()
            try:
                r = _ac_request('GET', 'status').get('RESULT') or {}
            except Exception:
                continue  # panel unreachable: the AC card already shows that
            alarms = r.get('a') or []
            stat, alr = _ac_reg(104), _ac_reg(105)
            raw = (tuple(str(a) for a in alarms), stat, alr, r.get('cp'), r.get('ps'), r.get('wm'))
            up = r.get('uptime')
            if isinstance(up, (int, float)) and isinstance(_ac_alert['uptime'], (int, float)) and up + 60 < _ac_alert['uptime']:
                _ac_alert_event(f'Panel restarted (uptime {int(up)} s)', now)
            _ac_alert['uptime'] = up
            if raw != _ac_alert['raw']:
                _ac_alert_event(f"raw a={list(raw[0])} stat={stat} alr={alr} cp={raw[3]} power={raw[4]} mode={raw[5]}", now)
                _ac_alert['raw'] = raw
            # Fault codes
            names = [AC_ALARM_BITS.get(b, f'bit {b}') for b in range(16) if alr and alr & (1 << b)]
            if alarms or alr:
                parts = (['code ' + ', '.join(map(str, alarms))] if alarms else []) + ([', '.join(names)] if names else [])
                desc = ' · '.join(parts)
                if not _ac_alert['fault_active']:
                    _ac_alert['fault_active'] = True
                    _ac_alert['last_fault'] = {'at': int(now), 'text': desc}
                    _ac_alert_event(f'FAULT {desc}', now)
                    if AUTOMATION_HERE and AC_ALERT_PUSH:
                        send_ntfy('AC fault', f'Air conditioner reports a fault: {desc}. The compressor may have stopped.',
                                  priority='high', tags='snowflake,warning', alert_key='ac_fault')
            elif _ac_alert['fault_active']:
                _ac_alert['fault_active'] = False
                _ac_alert_event('Fault cleared', now)
                alert_clear('ac_fault')
            # On but not cooling
            sp, t = r.get('sp'), r.get('t')
            v0 = _ac_reg(0)
            if isinstance(v0, int) and 0 < v0 < 600:
                t = v0 / 10
            load = (vrm_cached(30) or {}).get('ac_load')
            cooling_wanted = (r.get('ps') == 1 and r.get('wm') == 1 and isinstance(sp, (int, float))
                              and isinstance(t, (int, float)) and t >= sp + AC_NOT_COOLING_DELTA_C)
            if cooling_wanted and isinstance(load, (int, float)) and load < AC_COMPRESSOR_MIN_W:
                if _ac_alert['not_cooling_since'] is None:
                    _ac_alert['not_cooling_since'] = now
                if not _ac_alert['not_cooling'] and now - _ac_alert['not_cooling_since'] >= AC_NOT_COOLING_MIN * 60:
                    _ac_alert['not_cooling'] = True
                    msg = (f'AC is on in Cool but the compressor has not run for {AC_NOT_COOLING_MIN} min: cabin '
                           f'{_c_to_f(t)}°F, setpoint {_c_to_f(sp)}°F, AC load {load:.0f} W. Check the panel for an '
                           f'F-code, the AC breaker and raw-water flow.')
                    _ac_alert_event(f'NOT COOLING cabin {t} C, setpoint {sp} C, AC load {load:.0f} W', now)
                    if AUTOMATION_HERE and AC_ALERT_PUSH:
                        send_ntfy('AC on but not cooling', msg, priority='high', tags='snowflake,warning', alert_key='ac_not_cooling')
            elif not (cooling_wanted and load is None):     # unknown load: keep the current state
                if _ac_alert['not_cooling']:
                    _ac_alert_event('Cooling resumed / AC off', now)
                    alert_clear('ac_not_cooling')
                _ac_alert['not_cooling'] = False
                _ac_alert['not_cooling_since'] = None
        except Exception as e:
            print(f'ac_alert_loop: {e}', flush=True)  # never let one bad reading kill the thread


@app.route('/api/ac/alerts')
def ac_alerts_get():
    with _ac_alert['lock']:
        ev = list(_ac_alert['events'][-30:])
    return jsonify({'fault_active': _ac_alert['fault_active'], 'last_fault': _ac_alert['last_fault'],
                    'not_cooling': _ac_alert['not_cooling'], 'not_cooling_since': _ac_alert['not_cooling_since'],
                    'events': ev[::-1]})
# ─── end AC fault alerts siloed addition ────────────────────────────────────

@app.route('/api/ac/history')
def ac_history():
    try:
        hours = max(0.1, min(AC_HIST_KEEP_S / 3600, float(request.args.get('hours', 6))))
    except ValueError:
        hours = 6
    cutoff = time.time() - hours * 3600
    with _ac_hist['lock']:
        pts = [p for p in _ac_hist['pts'] if p[0] >= cutoff]
    # Optional ?max=N: thin long ranges (7 d = ~10k points) for the trend modal
    # by bucket-averaging room temp; setpoint/power taken from the bucket's last point.
    try:
        mx = int(request.args.get('max', 0))
    except ValueError:
        mx = 0
    if mx >= 10 and len(pts) > mx:
        step = len(pts) / mx
        out = []
        for i in range(mx):
            b = pts[int(i * step):int((i + 1) * step)]
            if b:
                out.append([b[-1][0], round(sum(p[1] for p in b) / len(b), 2), b[-1][2], b[-1][3]])
        pts = out
    return jsonify({'points': pts})
# ─── end Velair AC siloed addition ──────────────────────────────────────────

# ─── Solar AC auto-run (siloed addition 2026-11-19) ─────────────────────────
# Turns the Velair AC on when the MPPT is throttled (mppt_limited: spare solar)
# and back off when solar can't keep up. Runs server-side every 30 s, so no
# browser needs to be open. Settings + state in solar_ac_auto.json next to this
# file (gitignored; dev and prod each keep their own, off by default -- enable
# it in only ONE of them or both will drive the AC).
# Rules:
#  ON  when: enabled, AC off, not paused, cool-down over, SOC >= min_soc and
#            mppt_limited for on_delay_min in a row. Optionally sets Cool and a
#            set temperature.
#  OFF only an AC this loop turned on, after min_on_min, when SOC < off_soc or
#            the 48V battery discharges more than off_discharge_w for
#            off_delay_min (solar no longer covers it), or Cerbo data has been
#            missing 10 min.
#  Someone turns the AC off while auto had it on -> paused until midnight.
#  Unticking "enabled" while it runs leaves the AC as it is.
# To back out: delete this block, its thread line under __main__, the
# "Solar AC auto-run" blocks in static-src/index.html and the .gitignore line.
# Equipment automation (this block + Shore charge target) runs in ONE dashboard
# only: production (DEBUG_MODE False). The dev copy shows a note and refuses
# changes, so the two never fight over the AC or the Cerbo.
AUTOMATION_HERE = False
AUTOMATION_ELSEWHERE_MSG = 'Runs on the production dashboard: change it there'
SOLAR_AC_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'solar_ac_auto.json')
SOLAR_AC_EVERY_S = 30
SOLAR_AC_DEFAULTS = {'enabled': False, 'min_soc': 97, 'on_delay_min': 5, 'set_cool': True, 'setpoint_f': None,
                     'off_soc': 95, 'off_discharge_w': 400, 'off_delay_min': 5,
                     'min_on_min': 15, 'min_off_min': 15}
SOLAR_AC_LIMITS = {'min_soc': (50, 100), 'on_delay_min': (1, 60), 'off_soc': (50, 100), 'off_discharge_w': (100, 3000),
                   'off_delay_min': (1, 60), 'min_on_min': (0, 240), 'min_off_min': (0, 240)}
_solar_ac = {'lock': threading.Lock(), 'cfg': dict(SOLAR_AC_DEFAULTS), 'auto_on_since': None, 'paused_until': None,
             'last_off': 0.0, 'limited_since': None, 'discharge_since': None, 'nodata_since': None,
             'status': 'Starting…', 'events': []}

def _solar_ac_save():
    st = _solar_ac
    data = {'cfg': st['cfg'], 'auto_on_since': st['auto_on_since'], 'paused_until': st['paused_until'],
            'last_off': st['last_off'], 'events': st['events'][-30:]}
    tmp = SOLAR_AC_PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(data, f)
    os.replace(tmp, SOLAR_AC_PATH)

def _solar_ac_load():
    try:
        with open(SOLAR_AC_PATH) as f:
            d = json.load(f)
        _solar_ac['cfg'].update({k: v for k, v in (d.get('cfg') or {}).items() if k in SOLAR_AC_DEFAULTS})
        for k in ('auto_on_since', 'paused_until', 'last_off', 'events'):
            if d.get(k) is not None:
                _solar_ac[k] = d[k]
    except (OSError, ValueError):
        pass

def _solar_ac_event(msg):
    _solar_ac['events'].append([int(time.time()), msg])
    _solar_ac['events'] = _solar_ac['events'][-30:]
    print(f'solar_ac: {msg}', flush=True)

def _solar_ac_step():
    st, cfg, now = _solar_ac, _solar_ac['cfg'], time.time()
    v = None
    try:
        v = _cerbo_local_result()
    except Exception as e:
        print(f'solar_ac: cerbo read failed: {e}', flush=True)
    ac = _ac_status()
    limited = (v or {}).get('mppt_limited')
    soc, batt_w = (v or {}).get('soc'), (v or {}).get('power')
    have = limited is not None and soc is not None and ac.get('available')
    st['nodata_since'] = None if have else (st['nodata_since'] or now)
    if st['paused_until'] and now >= st['paused_until']:
        st['paused_until'] = None
    mins = lambda t: (now - t) / 60

    if st['auto_on_since']:                                   # we're running it
        if not have:
            if mins(st['nodata_since']) >= 10:
                if ac.get('available'):
                    _ac_request('POST', 'power/off')
                    _solar_ac_event('Turned AC off: no Cerbo data for 10 min')
                else:
                    _solar_ac_event('Gave up control: AC panel and/or Cerbo unreachable for 10 min')
                st.update(auto_on_since=None, last_off=now, discharge_since=None)
            else:
                st['status'] = 'Running on solar · waiting for data'
            return
        if not ac.get('power'):
            end = datetime.fromtimestamp(now).replace(hour=23, minute=59, second=59).timestamp()
            st.update(auto_on_since=None, paused_until=end, last_off=now, discharge_since=None)
            _solar_ac_event('AC was turned off by hand: auto paused until midnight')
            return
        grid_w = (v or {}).get('grid')
        # Deficit = battery discharge + shore import above the ESS 50 W grid setpoint. Shore counts
        # because in 'Keep batteries charged' (shore charge target) the battery never discharges.
        deficit = max(0.0, -(batt_w or 0)) + max(0.0, (grid_w or 0) - 50)
        draining = (batt_w is not None or grid_w is not None) and deficit > cfg['off_discharge_w']
        st['discharge_since'] = (st['discharge_since'] or now) if draining else None
        reason = None
        if soc < cfg['off_soc']:
            reason = f'SOC {soc:.0f}% below {cfg["off_soc"]}%'
        elif st['discharge_since'] and mins(st['discharge_since']) >= cfg['off_delay_min']:
            reason = f'solar short by {deficit:.0f} W (battery + shore) for {cfg["off_delay_min"]} min'
        if reason and mins(st['auto_on_since']) >= cfg['min_on_min']:
            _ac_request('POST', 'power/off')
            st.update(auto_on_since=None, last_off=now, discharge_since=None, limited_since=None)
            _solar_ac_event(f'Turned AC off: {reason}')
            _ac_status(force=True)
            return
        since = datetime.fromtimestamp(st['auto_on_since']).strftime('%H:%M')
        st['status'] = (f'Running on solar since {since}' +
                        (f' · will stop ({reason}) after min run time' if reason else
                         f' · battery {batt_w:+.0f} W' if batt_w is not None else ''))
        return

    st['discharge_since'] = None
    if not cfg['enabled']:
        st.update(status='Off', limited_since=None)
        return
    if not have:
        st.update(status='Waiting for Cerbo / AC data', limited_since=None)
        return
    if st['paused_until']:
        st.update(status='Paused until midnight (AC was turned off by hand)', limited_since=None)
        return
    if ac.get('power'):
        st.update(status='AC already on (not started by auto)', limited_since=None)
        return
    if st['last_off'] and mins(st['last_off']) < cfg['min_off_min']:
        st.update(status=f'Cool-down: can restart in {cfg["min_off_min"] - mins(st["last_off"]):.0f} min',
                  limited_since=None)
        return
    if not (limited and soc >= cfg['min_soc']):
        st.update(status='Waiting for spare solar' + ('' if limited else ' (not limited)') +
                  (f' · SOC {soc:.0f}% < {cfg["min_soc"]}%' if soc < cfg['min_soc'] else ''), limited_since=None)
        return
    st['limited_since'] = st['limited_since'] or now
    if mins(st['limited_since']) < cfg['on_delay_min']:
        st['status'] = f'Spare solar for {mins(st["limited_since"]):.0f}/{cfg["on_delay_min"]} min…'
        return
    _ac_request('POST', 'power/on')
    extra = ''
    if cfg['set_cool']:
        _ac_request('POST', 'set/mode/cooling'); extra += ', Cool'
    if cfg['setpoint_f'] is not None:
        c = max(_ac_slow['sp_min_c'], min(_ac_slow['sp_max_c'], round((cfg['setpoint_f'] - 32) * 5 / 9)))
        _ac_request('POST', 'set/setpoint', {'p_temp': c}); extra += f', {round(c * 9 / 5 + 32)}°F'
    st.update(auto_on_since=now, limited_since=None)
    _solar_ac_event(f'Turned AC on{extra}: solar limited {cfg["on_delay_min"]} min, SOC {soc:.0f}%')
    _ac_status(force=True)
    st['status'] = 'Running on solar since ' + datetime.now().strftime('%H:%M')

def solar_ac_loop():
    _solar_ac_load()
    while True:
        with _solar_ac['lock']:
            try:
                _solar_ac_step()
            except Exception as e:
                _solar_ac['status'] = f'Error: {e}'
                print(f'solar_ac: {e}', flush=True)
            try:
                _solar_ac_save()
            except OSError as e:
                print(f'solar_ac save: {e}', flush=True)
        time.sleep(SOLAR_AC_EVERY_S)

def _solar_ac_view():
    st = _solar_ac
    return {'config': st['cfg'], 'status': st['status'] if AUTOMATION_HERE else AUTOMATION_ELSEWHERE_MSG,
            'automation_here': AUTOMATION_HERE, 'running': bool(st['auto_on_since']),
            'auto_on_since': st['auto_on_since'], 'paused_until': st['paused_until'],
            'events': list(reversed(st['events'][-10:]))}

@app.route('/api/solar_ac')
def solar_ac_get():
    with _solar_ac['lock']:
        return jsonify(_solar_ac_view())

@app.route('/api/solar_ac/config', methods=['POST'])
def solar_ac_config():
    if not AUTOMATION_HERE:
        return jsonify({'ok': False, 'error': AUTOMATION_ELSEWHERE_MSG}), 409
    body = request.get_json(silent=True) or {}
    with _solar_ac['lock']:
        cfg = dict(_solar_ac['cfg'])
        try:
            for k in ('enabled', 'set_cool'):
                if k in body:
                    cfg[k] = bool(body[k])
            for k, (lo, hi) in SOLAR_AC_LIMITS.items():
                if k in body:
                    cfg[k] = max(lo, min(hi, int(body[k])))
            if 'setpoint_f' in body:
                cfg['setpoint_f'] = None if body['setpoint_f'] in (None, '') else max(60, min(82, int(body['setpoint_f'])))
        except (TypeError, ValueError):
            return jsonify({'ok': False, 'error': 'bad value'}), 400
        if cfg['off_soc'] >= cfg['min_soc']:
            return jsonify({'ok': False, 'error': 'Stop-below SOC must be lower than start-at SOC'}), 400
        if 'resume' in body:
            _solar_ac['paused_until'] = None
        changed = {k: cfg[k] for k in cfg if cfg[k] != _solar_ac['cfg'].get(k)}
        _solar_ac['cfg'] = cfg
        if changed:
            _solar_ac_event('Settings changed: ' + ', '.join(f'{k}={v}' for k, v in changed.items()))
        try:
            _solar_ac_save()
        except OSError:
            pass
        return jsonify({'ok': True, **_solar_ac_view()})
# ─── end Solar AC auto-run siloed addition ──────────────────────────────────

# ─── Shore charge target (siloed addition 2026-11-20) ───────────────────────
# Picks how ESS uses shore power by writing two Cerbo settings over its LAN
# MQTT (W/ topics): Settings/CGwacs/BatteryLife/State and MinimumSocLimit.
#  'normal' : Optimized w/o BatteryLife (State 10), Minimum SOC = normal_floor.
#             Solar first; the battery may drop to the floor overnight, then
#             shore covers loads (ESS recharges from shore ~5% below it).
#  'charge' : Keep batteries charged (State 9) -- shore charges at full rate --
#             until SOC >= charge_target; under 100 it then holds there as
#             State 10 with Minimum SOC = charge_target. Optional revert_at
#             (epoch s) switches back to 'normal' (e.g. after departure).
#  'off'    : leave the Cerbo settings alone (the default).
# The loop only writes when the Cerbo differs from what's wanted, every 60 s,
# so a change made on the Cerbo/VRM is overwritten unless mode is 'off'.
# cerbo_local.py stays read-only; this uses its own short MQTT connections.
# Settings/state in shore_charge.json next to this file (gitignored). Enable in
# only ONE dashboard (dev or prod).
# To back out: delete this block, its thread line under __main__, the "Shore
# charge target" blocks in static-src/index.html and the .gitignore line.
SHORE_CHG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'shore_charge.json')
SHORE_CHG_EVERY_S = 60
ESS_STATE_NAMES = {9: 'Keep batteries charged', 10: 'Optimized (no BatteryLife)', 11: 'Optimized (no BatteryLife)',
                   12: 'Optimized (no BatteryLife)', 1: 'Optimized + BatteryLife', 2: 'Optimized + BatteryLife',
                   3: 'Optimized + BatteryLife', 4: 'Optimized + BatteryLife', 5: 'Optimized + BatteryLife',
                   6: 'Optimized + BatteryLife', 7: 'Optimized + BatteryLife', 8: 'Optimized + BatteryLife',
                   0: 'External control'}
_shore_chg = {'lock': threading.Lock(),
              'cfg': {'mode': 'off', 'normal_floor': 85, 'charge_target': 100, 'revert_at': None},
              'reached': False, 'cerbo': {}, 'cerbo_t': 0.0, 'status': 'Starting…', 'events': []}

def _ess_mqtt(writes=None, timeout=6):
    """Optionally write BatteryLife settings, then read State + MinimumSocLimit back."""
    portal = cerbo_local.status().get('portal')
    if not portal:
        raise RuntimeError('Cerbo portal id not known yet')
    base = f'{portal}/settings/0/Settings/CGwacs/BatteryLife'
    topics = {f'N/{base}/State': 'State', f'N/{base}/MinimumSocLimit': 'MinimumSocLimit'}
    got, ev = {}, threading.Event()
    def on_msg(c, u, m):
        k = topics.get(m.topic)
        if k:
            try:
                got[k] = json.loads(m.payload).get('value')
            except ValueError:
                return
            if len(got) == len(topics):
                ev.set()
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'boat-dash-ess-{os.getpid()}-{uuid.uuid4().hex[:6]}')
    c.on_message = on_msg
    c.connect(cerbo_local.CERBO_HOST, cerbo_local.CERBO_PORT, keepalive=15)
    c.loop_start()
    try:
        for k, val in (writes or {}).items():
            c.publish(f'W/{base}/{k}', json.dumps({'value': val}), qos=1).wait_for_publish(3)
        if writes:
            time.sleep(1.5)
        for t in topics:
            c.subscribe(t)
            c.publish('R/' + t[2:], '')
        ev.wait(timeout)
    finally:
        c.loop_stop(); c.disconnect()
    if len(got) < len(topics):
        raise RuntimeError('no reply from Cerbo settings')
    return got

def _shore_chg_event(msg):
    _shore_chg['events'] = (_shore_chg['events'] + [[int(time.time()), msg]])[-30:]
    print(f'shore_charge: {msg}', flush=True)

def _shore_chg_save():
    st = _shore_chg
    tmp = SHORE_CHG_PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump({'cfg': st['cfg'], 'reached': st['reached'], 'events': st['events']}, f)
    os.replace(tmp, SHORE_CHG_PATH)

def _shore_chg_step():
    st, cfg, now = _shore_chg, _shore_chg['cfg'], time.time()
    if cfg['mode'] == 'charge' and cfg['revert_at'] and now >= cfg['revert_at']:
        cfg.update(mode='normal', revert_at=None); st['reached'] = False
        _shore_chg_event(f'Revert time reached: back to normal (floor {cfg["normal_floor"]}%)')
    st['cerbo'] = _ess_mqtt(); st['cerbo_t'] = now
    if cfg['mode'] == 'off':
        st['status'] = 'Not managed (Cerbo settings left as they are)'
        return
    v = cerbo_local.snapshot() and _cerbo_local_result()
    soc = (v or {}).get('soc')
    if cfg['mode'] == 'normal':
        want, desc = {'State': 10, 'MinimumSocLimit': cfg['normal_floor']}, f'Solar first, may drop to {cfg["normal_floor"]}% overnight'
    else:
        tgt = cfg['charge_target']
        if soc is not None and soc >= tgt and not st['reached']:
            st['reached'] = True
            _shore_chg_event(f'Reached {tgt}% (SOC {soc:.0f}%)' + (': holding full' if tgt >= 100 else f': holding at {tgt}%'))
        if not st['reached'] or tgt >= 100:
            want = {'State': 9}
            desc = (f'Holding full on shore' if st['reached'] else
                    f'Charging to {tgt}% from shore' + (f' (now {soc:.0f}%)' if soc is not None else ''))
        else:
            want, desc = {'State': 10, 'MinimumSocLimit': tgt}, f'Holding at {tgt}%'
        if cfg['revert_at']:
            desc += ' · back to normal ' + datetime.fromtimestamp(cfg['revert_at']).strftime('%a %H:%M')
    cur = st['cerbo']
    diff = {k: x for k, x in want.items()
            if not (k == 'State' and x == 10 and cur.get('State') in (10, 11, 12)) and cur.get(k) != x}
    if diff:
        st['cerbo'] = _ess_mqtt(writes=diff)
        _shore_chg_event('Set Cerbo ' + ', '.join(f'{k}={x}' for k, x in diff.items()) +
                         f' (was {", ".join(f"{k}={cur.get(k)}" for k in diff)})')
    st['status'] = desc

def shore_charge_loop():
    try:
        with open(SHORE_CHG_PATH) as f:
            d = json.load(f)
        _shore_chg['cfg'].update({k: x for k, x in (d.get('cfg') or {}).items() if k in _shore_chg['cfg']})
        _shore_chg['reached'] = bool(d.get('reached')); _shore_chg['events'] = d.get('events') or []
    except (OSError, ValueError):
        pass
    time.sleep(20)                        # let cerbo_local learn the portal id first
    while True:
        with _shore_chg['lock']:
            try:
                _shore_chg_step()
            except Exception as e:
                _shore_chg['status'] = f'Error: {e}'
                print(f'shore_charge: {e}', flush=True)
            try:
                _shore_chg_save()
            except OSError as e:
                print(f'shore_charge save: {e}', flush=True)
        time.sleep(SHORE_CHG_EVERY_S)

def _shore_chg_view():
    st, c = _shore_chg, _shore_chg['cerbo']
    v = cerbo_local.snapshot() and _cerbo_local_result()
    soc, cur = (v or {}).get('soc'), (v or {}).get('current')
    tgt = st['cfg']['charge_target'] if st['cfg']['mode'] == 'charge' else None
    eta = None
    if tgt and soc is not None and cur and cur > 1 and soc < tgt:
        eta = round((tgt - soc) / 100 * 200 / cur * 60)       # minutes; 200 Ah bank
    return {'config': st['cfg'], 'status': st['status'] if AUTOMATION_HERE else 'Error: ' + AUTOMATION_ELSEWHERE_MSG,
            'automation_here': AUTOMATION_HERE, 'reached': st['reached'], 'soc': soc, 'current': cur,
            'eta_min': eta, 'events': list(reversed(st['events'][-10:])),
            'cerbo': {'state': c.get('State'), 'state_name': ESS_STATE_NAMES.get(c.get('State'), c.get('State')),
                      'min_soc': c.get('MinimumSocLimit'),
                      'age_s': round(time.time() - st['cerbo_t']) if st['cerbo_t'] else None}}

# ─── Orion relays from alternator current (siloed addition 2026-12-09) ──────
# Cerbo relays drive the Orion remote inputs (wired by the user 2026-12-09):
#   Relay 1 (system/0/Relay/0), NC contact -> Orion 48|12 that charges the diesel
#           battery: relay OFF = that Orion ON.
#   Relay 2 (system/0/Relay/1), NO contact -> Orion 12|48 alternator -> house:
#           relay ON = that Orion ON.
# Engine running (ADAM ch6 'alternator' > on_a for on_s): both relays ON
#   (48|12 off so it doesn't feed the diesel bank the 12|48 is draining; 12|48 on).
# Engine stopped (< off_a for off_s), ADAM data stale, or disabled: both relays OFF
#   (48|12 charges the diesel bank, 12|48 off). That is also the Cerbo power-up state.
# While enabled the loop re-asserts the wanted state every ORION_RLY_EVERY_S, so a
# manual change on the Cerbo/VRM is overwritten. Needs both relays' Function =
# Manual (2) on the Cerbo. If this dashboard stops, the relays stay where they were.
# Production only (AUTOMATION_HERE). Settings/state in orion_relays.json (gitignored).
# To back out: delete this block, its thread line under __main__ and the .gitignore line,
# then set both relays OFF on the Cerbo.
ORION_RLY_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'orion_relays.json')
ORION_RLY_EVERY_S = 5
ORION_RLY_DEFAULTS = {'enabled': False, 'on_a': 1.5, 'on_s': 20, 'off_a': 0.5, 'off_s': 60,
                      'probe': True, 'probe_every_s': 180, 'probe_s': 30, 'probe_confirm_s': 10,
                      'house_charge': True}
# house_charge (added 2026-12-11, user asked): False keeps the alternator Orion 12|48
# (Relay 2) OFF even with the engine running, so the diesel doesn't charge the house
# bank (fuel economy when solar is doing well). Relay 1 still follows the engine.
# Probe (added 2026-12-09): while the engine reads as off, the diesel 48|12 holds its
# bank at 14.4 V so a running alternator supplies ~0 A and is invisible. Every
# probe_every_s, Relay 1 goes ON (diesel Orion off) for up to probe_s; if the
# alternator then stays above on_a for probe_confirm_s, the engine is running and
# both relays go ON. Otherwise Relay 1 goes back OFF. Stopgap until an engine
# signal is wired to a Cerbo digital input. 'probe': false turns it off.
# Force on (added 2026-12-11, user asked): POST /api/orion_relays/force {"minutes": N}
# runs both relays as if the engine were running (12|48 on, diesel 48|12 off) for N
# minutes, overriding house_charge and engine detection; {"minutes": 0} cancels. Ends
# early if the 12|48's input (diesel bank, Bluetooth) stays under ORION_RLY_FORCE_MIN_V
# for ORION_RLY_FORCE_LOW_S -- i.e. the engine isn't really charging -- or if the
# automation is disabled. Survives a dashboard restart (saved in orion_relays.json).
ORION_RLY_FORCE_MAX_MIN = 480
ORION_RLY_FORCE_MIN_V = 12.6
ORION_RLY_FORCE_LOW_S = 20
ORION_RLY_LIMITS = {'on_a': (0.3, 50), 'on_s': (0, 600), 'off_a': (0.0, 50), 'off_s': (0, 1800),
                    'probe_every_s': (60, 3600), 'probe_s': (10, 120), 'probe_confirm_s': (3, 60)}
_orion_rly = {'lock': threading.Lock(), 'cfg': dict(ORION_RLY_DEFAULTS), 'engine': False,
              'above_since': None, 'below_since': None, 'relays': {}, 'relays_t': 0.0,
              'alt_a': None, 'status': 'Starting…', 'events': [],
              'probe_start': None, 'probe_above_since': None, 'last_probe_end': 0.0, 'probes': 0,
              'force_until': 0.0, 'force_low_since': None, 'diesel_v': None}

def _orion_rly_mqtt(writes=None, timeout=6):
    """Optionally write relay states {0: 1, 1: 1}, then read Function + State of both relays."""
    portal = cerbo_local.status().get('portal')
    if not portal:
        raise RuntimeError('Cerbo portal id not known yet')
    topics = {f'N/{portal}/system/0/Relay/0/State': 's0', f'N/{portal}/system/0/Relay/1/State': 's1',
              f'N/{portal}/settings/0/Settings/Relay/Function': 'f0',
              f'N/{portal}/settings/0/Settings/Relay/1/Function': 'f1'}
    got, ev = {}, threading.Event()
    def on_msg(c, u, m):
        k = topics.get(m.topic)
        if k:
            try:
                got[k] = json.loads(m.payload).get('value')
            except ValueError:
                return
            if len(got) == len(topics):
                ev.set()
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'boat-dash-orly-{os.getpid()}-{uuid.uuid4().hex[:6]}')
    c.on_message = on_msg
    c.connect(cerbo_local.CERBO_HOST, cerbo_local.CERBO_PORT, keepalive=15)
    c.loop_start()
    try:
        for n, val in (writes or {}).items():
            c.publish(f'W/{portal}/system/0/Relay/{n}/State', json.dumps({'value': int(val)}), qos=1).wait_for_publish(3)
        if writes:
            time.sleep(1.5)
        for t in topics:
            c.subscribe(t)
            c.publish('R/' + t[2:], '')
        ev.wait(timeout)
    finally:
        c.loop_stop(); c.disconnect()
    if len(got) < len(topics):
        raise RuntimeError('no reply from Cerbo relays')
    return got

def _orion_rly_event(msg):
    _orion_rly['events'] = (_orion_rly['events'] + [[int(time.time()), msg]])[-30:]
    print(f'orion_relays: {msg}', flush=True)

def _orion_rly_save():
    st = _orion_rly
    tmp = ORION_RLY_PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump({'cfg': st['cfg'], 'engine': st['engine'], 'events': st['events'],
                   'force_until': st['force_until']}, f)
    os.replace(tmp, ORION_RLY_PATH)

def _orion_rly_alt_amps():
    """Fresh ADAM alternator current (A) or None."""
    with mqtt_lock:
        e = mqtt_state['topics'].get(ADAM_PREFIX + 'alternator/current')
    if not e:
        return None
    try:
        if time.time() - datetime.fromisoformat(e['time']).timestamp() > ADAM_STALE_S:
            return None
        return float(e['value'])
    except (KeyError, TypeError, ValueError):
        return None

def _orion_rly_step():
    st, cfg, now = _orion_rly, _orion_rly['cfg'], time.time()
    a = _orion_rly_alt_amps(); st['alt_a'] = a
    probing = st['probe_start'] is not None
    probe_ended = False
    if a is None:
        if st['engine']:
            _orion_rly_event('Alternator current unavailable: treating engine as stopped')
        st['engine'] = False; st['above_since'] = st['below_since'] = None
        if probing:
            st['probe_start'] = st['probe_above_since'] = None; st['last_probe_end'] = now; probing = False; probe_ended = True
    elif not st['engine']:
        st['below_since'] = None
        if a > cfg['on_a']:
            st['above_since'] = st['above_since'] or now
            if now - st['above_since'] >= cfg['on_s']:
                st['engine'] = True; st['above_since'] = None
                _orion_rly_event(f'Engine running (alternator {a:.1f} A): ' + ('12|48 on' if cfg.get('house_charge', True) else '12|48 kept off (house charging off)') + ', diesel 48|12 off')
        else:
            st['above_since'] = None
        # Probe: diesel Orion off for a moment, see whether the alternator picks up.
        if not st['engine'] and probing:
            if a > cfg['on_a']:
                st['probe_above_since'] = st['probe_above_since'] or now
                if now - st['probe_above_since'] >= cfg['probe_confirm_s']:
                    st['engine'] = True; st['above_since'] = None
                    _orion_rly_event(f'Engine running (probe: alternator {a:.1f} A with diesel Orion off): '
                                     + ('12|48 on' if cfg.get('house_charge', True) else '12|48 kept off (house charging off)') + ', diesel 48|12 off')
            else:
                st['probe_above_since'] = None
            if st['engine'] or now - st['probe_start'] >= cfg['probe_s']:
                st['probe_start'] = st['probe_above_since'] = None; st['last_probe_end'] = now; probing = False; probe_ended = True
        elif (not st['engine'] and cfg['enabled'] and cfg['probe']
              and now - st['last_probe_end'] >= cfg['probe_every_s']):
            st['probe_start'] = now; st['probe_above_since'] = None; st['probes'] += 1; probing = True
    else:
        st['above_since'] = None
        if a < cfg['off_a']:
            st['below_since'] = st['below_since'] or now
            if now - st['below_since'] >= cfg['off_s']:
                st['engine'] = False; st['below_since'] = None; st['last_probe_end'] = now
                _orion_rly_event(f'Engine stopped (alternator {a:.1f} A): 12|48 off, diesel 48|12 on')
        else:
            st['below_since'] = None
    if not cfg['enabled'] and probing:
        st['probe_start'] = st['probe_above_since'] = None; st['last_probe_end'] = now; probing = False; probe_ended = True
    # Force on: see ORION_RLY_FORCE_* above.
    try:
        st['diesel_v'] = float(_orion_ble_fields('orion_charger')['input_voltage'])
    except (KeyError, TypeError, ValueError):
        st['diesel_v'] = None
    forced = False
    if st['force_until']:
        why = None
        if not cfg['enabled']:
            why = 'automation disabled'
        elif now >= st['force_until']:
            why = 'time up'
        elif st['diesel_v'] is not None and st['diesel_v'] < ORION_RLY_FORCE_MIN_V:
            st['force_low_since'] = st['force_low_since'] or now
            if now - st['force_low_since'] >= ORION_RLY_FORCE_LOW_S:
                why = f'diesel battery {st["diesel_v"]:.2f} V, engine not charging'
        else:
            st['force_low_since'] = None
        if why:
            st['force_until'] = 0.0; st['force_low_since'] = None
            _orion_rly_event(f'Alternator force-on ended ({why})')
        else:
            forced = True
    on = 1 if (cfg['enabled'] and st['engine']) else 0
    want = {0: 1 if (on or forced or (cfg['enabled'] and probing)) else 0,
            1: 1 if forced else (on if cfg.get('house_charge', True) else 0)}
    cur = _orion_rly_mqtt(); st['relays'] = cur; st['relays_t'] = now
    if not cfg['enabled']:
        st['status'] = 'Off (relays left as they are)'
        return
    if cur.get('f0') != 2 or cur.get('f1') != 2:
        st['status'] = f'Error: Cerbo relays not set to Manual (functions {cur.get("f0")}, {cur.get("f1")})'
        return
    diff = {n: w for n, w in want.items() if cur.get(f's{n}') != w}
    if diff:
        st['relays'] = _orion_rly_mqtt(writes=diff)
        if not (probing or (probe_ended and not on)):     # probe switching isn't logged
            _orion_rly_event('Set ' + ', '.join(f'relay {n + 1} {"ON" if w else "OFF"}' for n, w in diff.items()))
    a_txt = f'{a:.1f} A' if a is not None else 'no data'
    v_txt = f'{st["diesel_v"]:.2f} V' if st['diesel_v'] is not None else 'no data'
    if forced:
        st['status'] = (f'Alternator Orion forced on, {max(1, round((st["force_until"] - now) / 60))} min left '
                        f'(alternator {a_txt}, diesel battery {v_txt})')
    elif st['engine'] and not cfg.get('house_charge', True):
        st['status'] = f'Engine running ({a_txt}): house charging from diesel turned off, diesel Orion off'
    elif st['engine']:
        st['status'] = f'Engine running ({a_txt}): alternator Orion on, diesel Orion off'
    elif probing:
        st['status'] = f'Checking for engine: diesel Orion paused ({a_txt})'
    else:
        nxt = (f' · next check in {max(0, round(cfg["probe_every_s"] - (now - st["last_probe_end"])))} s'
               if cfg['probe'] else '')
        st['status'] = f'Engine off ({a_txt}): diesel Orion on, alternator Orion off' + nxt

def orion_relays_loop():
    try:
        with open(ORION_RLY_PATH) as f:
            d = json.load(f)
        _orion_rly['cfg'].update({k: x for k, x in (d.get('cfg') or {}).items() if k in _orion_rly['cfg']})
        _orion_rly['events'] = d.get('events') or []
        _orion_rly['force_until'] = float(d.get('force_until') or 0)
    except (OSError, ValueError):
        pass
    time.sleep(20)                        # let cerbo_local learn the portal id and ADAM data arrive
    while True:
        with _orion_rly['lock']:
            try:
                _orion_rly_step()
            except Exception as e:
                _orion_rly['status'] = f'Error: {e}'
                print(f'orion_relays: {e}', flush=True)
            try:
                _orion_rly_save()
            except OSError as e:
                print(f'orion_relays save: {e}', flush=True)
        time.sleep(ORION_RLY_EVERY_S)

@app.route('/api/orion_relays')
def orion_relays_get():
    st, r = _orion_rly, _orion_rly['relays']
    return jsonify({'config': st['cfg'], 'automation_here': AUTOMATION_HERE,
                    'status': st['status'] if AUTOMATION_HERE else 'Error: ' + AUTOMATION_ELSEWHERE_MSG,
                    'engine_running': st['engine'], 'alternator_a': st['alt_a'],
                    'relay1': r.get('s0'), 'relay2': r.get('s1'),
                    'relay_functions': [r.get('f0'), r.get('f1')],
                    'relays_age_s': round(time.time() - st['relays_t']) if st['relays_t'] else None,
                    'probing': st['probe_start'] is not None, 'probes': st['probes'],
                    'force_until': st['force_until'] or None, 'diesel_v': st['diesel_v'],
                    'force_left_s': max(0, round(st['force_until'] - time.time())) if st['force_until'] else 0,
                    'events': list(reversed(st['events'][-10:]))})

@app.route('/api/orion_relays/config', methods=['POST'])
def orion_relays_config():
    if not AUTOMATION_HERE:
        return jsonify({'error': AUTOMATION_ELSEWHERE_MSG}), 409
    body = request.get_json(silent=True) or {}
    with _orion_rly['lock']:
        cfg = dict(_orion_rly['cfg'])
        if 'enabled' in body:
            cfg['enabled'] = bool(body['enabled'])
        if 'probe' in body:
            cfg['probe'] = bool(body['probe'])
        if 'house_charge' in body:
            cfg['house_charge'] = bool(body['house_charge'])
        for k, (lo, hi) in ORION_RLY_LIMITS.items():
            if k in body:
                try:
                    cfg[k] = min(hi, max(lo, float(body[k])))
                except (TypeError, ValueError):
                    return jsonify({'error': f'bad {k}'}), 400
        if cfg['off_a'] >= cfg['on_a']:
            return jsonify({'error': 'off_a must be below on_a'}), 400
        if cfg['enabled'] != _orion_rly['cfg']['enabled']:
            _orion_rly_event('Automation ' + ('enabled' if cfg['enabled'] else 'disabled'))
        if cfg['house_charge'] != _orion_rly['cfg'].get('house_charge', True):
            _orion_rly_event('House charging from diesel ' + ('turned on' if cfg['house_charge'] else 'turned off'))
        _orion_rly['cfg'] = cfg
        try:
            _orion_rly_save()
        except OSError as e:
            return jsonify({'error': str(e)}), 500
    return orion_relays_get()

@app.route('/api/orion_relays/force', methods=['POST'])
def orion_relays_force():
    if not AUTOMATION_HERE:
        return jsonify({'error': AUTOMATION_ELSEWHERE_MSG}), 409
    body = request.get_json(silent=True) or {}
    try:
        mins = float(body.get('minutes', 0))
    except (TypeError, ValueError):
        return jsonify({'error': 'bad minutes'}), 400
    with _orion_rly['lock']:
        st = _orion_rly
        if mins > 0:
            if not st['cfg']['enabled']:
                return jsonify({'error': 'Orion relay automation is off'}), 409
            mins = min(ORION_RLY_FORCE_MAX_MIN, mins)
            st['force_until'] = time.time() + mins * 60; st['force_low_since'] = None
            _orion_rly_event(f'Alternator forced on for {mins:g} min')
        elif st['force_until']:
            st['force_until'] = 0.0; st['force_low_since'] = None
            _orion_rly_event('Alternator force-on cancelled')
        try:
            _orion_rly_save()
        except OSError as e:
            return jsonify({'error': str(e)}), 500
    return orion_relays_get()

# ─── Shore input current limit (siloed addition 2026-11-24) ─────────────────
# Overview > Shore Power card picks the MultiPlus AC input current limit
# (vebus/<n>/Ac/ActiveIn/CurrentLimit) to match the dock breaker. A direct
# user action, so it works from dev and prod alike (not AUTOMATION_HERE-gated).
# To back out: delete this block and the matching JS block in index.html.
SHORE_LIMIT_CHOICES = (6, 10, 12, 15, 16, 20, 25, 30, 32, 40, 50)

def _shore_limit_read():
    snap = cerbo_local.snapshot() or {}
    vb = next((k.split('/')[1] for k in snap if k.startswith('vebus/') and k.endswith('/State')), None)
    if vb is None:
        return None, {'ok': False, 'error': 'MultiPlus not seen on the Cerbo'}
    m = f'vebus/{vb}/Ac/ActiveIn'
    return vb, {'ok': True, 'limit': snap.get(f'{m}/CurrentLimit'),
                'adjustable': snap.get(f'{m}/CurrentLimitIsAdjustable') == 1,
                'connected': snap.get(f'{m}/Connected') == 1, 'choices': list(SHORE_LIMIT_CHOICES)}

@app.route('/api/shore_limit')
def shore_limit_get():
    _, d = _shore_limit_read()
    return jsonify(d)

@app.route('/api/shore_limit', methods=['POST'])
def shore_limit_set():
    body = request.get_json(silent=True) or {}
    try:
        amps = int(body.get('amps'))
    except (TypeError, ValueError):
        return jsonify({'ok': False, 'error': 'bad value'}), 400
    if amps not in SHORE_LIMIT_CHOICES:
        return jsonify({'ok': False, 'error': 'not an allowed value'}), 400
    vb, d = _shore_limit_read()
    if vb is None:
        return jsonify(d), 503
    if not d['adjustable']:
        return jsonify({'ok': False, 'error': 'Limit is locked (set by a panel or VE.Bus setting)'}), 409
    portal = cerbo_local.status().get('portal')
    if not portal:
        return jsonify({'ok': False, 'error': 'Cerbo portal id not known yet'}), 503
    try:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'boat-dash-shorelim-{os.getpid()}-{uuid.uuid4().hex[:6]}')
        c.connect(cerbo_local.CERBO_HOST, cerbo_local.CERBO_PORT, keepalive=15)
        c.loop_start()
        try:
            c.publish(f'W/{portal}/vebus/{vb}/Ac/ActiveIn/CurrentLimit', json.dumps({'value': amps}), qos=1).wait_for_publish(3)
        finally:
            c.loop_stop(); c.disconnect()
    except Exception as e:
        return jsonify({'ok': False, 'error': f'Cerbo write failed: {e}'}), 502
    old = d['limit']
    for _ in range(12):  # wait up to ~6 s for the Cerbo to report the new value
        time.sleep(0.5)
        _, d = _shore_limit_read()
        if d.get('limit') is not None and abs(float(d['limit']) - amps) < 0.5:
            break
    print(f'shore_limit: {old} A -> {amps} A (now reads {d.get("limit")})', flush=True)
    d['requested'] = amps
    return jsonify(d)
# ─── end Shore input current limit ───────────────────────────────────────────

@app.route('/api/shore_charge')
def shore_charge_get():
    return jsonify(_shore_chg_view())

@app.route('/api/shore_charge/config', methods=['POST'])
def shore_charge_config():
    if not AUTOMATION_HERE:
        return jsonify({'ok': False, 'error': AUTOMATION_ELSEWHERE_MSG}), 409
    body = request.get_json(silent=True) or {}
    with _shore_chg['lock']:
        cfg = dict(_shore_chg['cfg'])
        try:
            if 'mode' in body:
                if body['mode'] not in ('off', 'normal', 'charge'):
                    return jsonify({'ok': False, 'error': 'bad mode'}), 400
                cfg['mode'] = body['mode']
            if 'normal_floor' in body:
                cfg['normal_floor'] = max(20, min(100, int(body['normal_floor'])))
            if 'charge_target' in body:
                cfg['charge_target'] = max(50, min(100, int(body['charge_target'])))
            if 'revert_at' in body:
                r = body['revert_at']
                cfg['revert_at'] = None if r in (None, '', 0) else int(r)
                if cfg['revert_at'] and cfg['revert_at'] <= time.time():
                    return jsonify({'ok': False, 'error': 'Back-to-normal time is in the past'}), 400
        except (TypeError, ValueError):
            return jsonify({'ok': False, 'error': 'bad value'}), 400
        old = _shore_chg['cfg']
        if cfg['mode'] != old['mode'] or cfg['charge_target'] != old['charge_target']:
            _shore_chg['reached'] = False
        changed = {k: cfg[k] for k in cfg if cfg[k] != old.get(k)}
        _shore_chg['cfg'] = cfg
        if changed:
            _shore_chg_event('Settings: ' + ', '.join(
                f'{k}={datetime.fromtimestamp(x).strftime("%a %H:%M") if k == "revert_at" and x else x}' for k, x in changed.items()))
            try:
                _shore_chg_step()                 # apply now, not in up to 60 s
            except Exception as e:
                _shore_chg['status'] = f'Error: {e}'
        try:
            _shore_chg_save()
        except OSError:
            pass
    return jsonify({'ok': True, **_shore_chg_view()})
# ─── end Shore charge target siloed addition ────────────────────────────────

if __name__ == '__main__':
    # DEBUG_MODE=True uses Flask's auto-reloader, which forks a child process —
    # WERKZEUG_RUN_MAIN is only set in that child, so gating on it avoids starting
    # every background thread twice. With DEBUG_MODE=False (production) there's no
    # reloader at all, so the threads must start unconditionally instead.
    DEBUG_MODE = False                     # single environment (2026-12-13): this is production
    if not DEBUG_MODE or os.environ.get('WERKZEUG_RUN_MAIN') == 'true':
        start_mqtt_listener()
        threading.Thread(target=anchor_monitor_loop, daemon=True).start()
        threading.Thread(target=ais_trail_monitor_loop, daemon=True).start()
        threading.Thread(target=system_health_loop, daemon=True).start()
        threading.Thread(target=tank_battery_monitor_loop, daemon=True).start()
        threading.Thread(target=crit_battery_monitor_loop, daemon=True).start()  # 12V/diesel/thruster critical push (siloed)
        if not DEBUG_MODE:                       # Orion pushes from production only (no duplicate phone alerts)
            threading.Thread(target=orion_error_monitor_loop, daemon=True).start()   # Orion charger error push (siloed)
        threading.Thread(target=alert_ntfy_ack_loop, daemon=True).start()        # phone Acknowledge button (siloed)
        threading.Thread(target=router_autorejoin_loop, daemon=True).start()     # boat router repeater auto-rejoin (siloed)
        threading.Thread(target=_load_tides_station_cache, daemon=True).start()
        electrical_history.start(mqtt_state, mqtt_lock, vrm_cached)  # Electrical history (siloed)
        threading.Thread(target=ac_history_loop, daemon=True).start()            # Velair AC sparkline history (siloed)
        threading.Thread(target=engine_hours_loop, daemon=True).start()          # Engine hours / maintenance log (siloed)
        threading.Thread(target=ac_alert_loop, daemon=True).start()              # AC fault / not-cooling alerts (siloed)
        if not DEBUG_MODE:                       # equipment automation: production only (siloed)
            AUTOMATION_HERE = True
            threading.Thread(target=solar_ac_loop, daemon=True).start()          # Solar AC auto-run (siloed)
            threading.Thread(target=shore_charge_loop, daemon=True).start()      # Shore charge target (siloed)
            threading.Thread(target=orion_relays_loop, daemon=True).start()      # Orion relays from alternator (siloed)
    # threaded=True matters a lot for the Chart tab specifically: a browser
    # loads a viewport's worth of tile <img> requests in parallel, and
    # without this the dev server handles them one at a time -- fine for a
    # tightly zoomed-in view needing a handful of tiles, but a zoomed-out
    # view needing dozens queues up behind itself and can look like tiles
    # just aren't rendering, even though every individual request is fast.
    # reloader_interval: the reloader re-lists the project tree (chart_data/raw,
    # chart_data/processed, .venv-ble) on every check, ~0.18 s of CPU each; the
    # default 1 s cost ~18% of a core. Edits now take up to 5 s to reload.
    # Ignored when DEBUG_MODE is False (no reloader).
    app.run(host='127.0.0.1', port=5001, debug=DEBUG_MODE, threaded=True, reloader_interval=5)
