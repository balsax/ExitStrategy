"""
Electrical tab history recorder (siloed addition, used by dashboard_api.py).

VRM keeps history for the devices on the Cerbo (48V bank, MultiPlus, 12V house
SmartShunt), but nothing stored the rest of the Electrical tab: the simulated
shunts/MPPTs/alternator (boat/sim/victron/*, deliberately kept out of MariaDB
by mqtt_logger.py), the Orions over Bluetooth (boat/victron/*), and the DC
loads the dashboard derives. This samples all of them every SAMPLE_S seconds
into a small SQLite file next to this module:

  raw     every SAMPLE_S seconds, kept RAW_KEEP_S (2 days)
  rollup  5-minute averages, kept ROLLUP_KEEP_S (30 days)

Delete electrical_history.db (and this module's hooks in dashboard_api.py) to
back it out; nothing else reads it.
"""
import os
import sqlite3
import threading
import time
from contextlib import closing
from datetime import datetime, timezone

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'electrical_history.db')
SAMPLE_S = 20
ROLLUP_S = 300
RAW_KEEP_S = 2 * 86400
ROLLUP_KEEP_S = 30 * 86400
STALE_S = 60          # ignore MQTT values older than this (source stopped)

# MQTT prefix -> key prefix stripped (keys come out as <device>_<field>,
# same as /api/victron/sim and /api/victron/ble)
SOURCES = ('boat/victron/',)   # boat/sim/victron/ (victron_simulator.py) removed 2026-11-12

# Chart range -> bucket seconds
RANGE_SECONDS = {'10m': 600, '1h': 3600, '6h': 21600, '24h': 86400, '7d': 604800, '30d': 2592000}
RANGE_BUCKET = {'10m': 20, '1h': 60, '6h': 300, '24h': 900, '7d': 3600, '30d': 14400}


def _connect():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.execute('PRAGMA journal_mode=WAL')
    conn.execute('PRAGMA synchronous=NORMAL')
    return conn


def _init():
    with closing(_connect()) as c, c:  # closing: "with conn" only commits; Python 3.12 leaves the file open until GC
        c.execute('CREATE TABLE IF NOT EXISTS raw (k TEXT NOT NULL, ts INTEGER NOT NULL, v REAL NOT NULL)')
        c.execute('CREATE INDEX IF NOT EXISTS raw_k_ts ON raw (k, ts)')
        c.execute('CREATE TABLE IF NOT EXISTS rollup (k TEXT NOT NULL, ts INTEGER NOT NULL, v REAL NOT NULL, '
                  'PRIMARY KEY (k, ts))')


def _snapshot(mqtt_state, mqtt_lock):
    """Current numeric values, flattened like the /api/victron/sim|ble routes, plus derived DC loads."""
    cutoff = time.time() - STALE_S
    with mqtt_lock:
        items = [(t, dict(v)) for t, v in mqtt_state['topics'].items() if t.startswith(SOURCES)]
    out = {}
    for topic, entry in items:
        try:
            if datetime.fromisoformat(entry['time']).timestamp() < cutoff:
                continue
            val = float(entry['value'])
        except (KeyError, ValueError, TypeError):
            continue
        prefix = next(p for p in SOURCES if topic.startswith(p))
        out[topic[len(prefix):].replace('/', '_')] = val

    # DC loads, same rule as the Electrical tab: a battery's discharge;
    # the house uses the (simulated) house load total.
    for k, i_key, v_key in (('12s', 'shunt_diesel_current', 'shunt_diesel_voltage'),
                            ('bt', 'shunt_thruster_current', 'shunt_thruster_voltage')):
        if i_key in out and v_key in out:
            out[f'load_{k}_w'] = max(0.0, -out[i_key]) * out[v_key]
    if 'house_load_power' in out:
        out['load_12h_w'] = out['house_load_power']
    if 'dc48_load_power' in out:
        out['load_48_w'] = out['dc48_load_power']
    return out


def _rollup_and_prune(conn, now):
    # Fold finished 5-minute buckets from raw into rollup (idempotent upsert).
    last = conn.execute('SELECT MAX(ts) FROM rollup').fetchone()[0] or 0
    upto = int(now // ROLLUP_S) * ROLLUP_S
    conn.execute(f'''INSERT OR REPLACE INTO rollup (k, ts, v)
                     SELECT k, (ts / {ROLLUP_S}) * {ROLLUP_S} AS b, AVG(v) FROM raw
                     WHERE ts >= ? AND ts < ? GROUP BY k, b''', (last, upto))
    conn.execute('DELETE FROM raw WHERE ts < ?', (now - RAW_KEEP_S,))
    conn.execute('DELETE FROM rollup WHERE ts < ?', (now - ROLLUP_KEEP_S,))


# ─── Orion 12|48 output estimate — siloed addition 2026-11-23 ──────────────
# The 12|48 (alternator -> 48V) reports state over Bluetooth but no current.
# It's the only unmeasured source on the 48V bus, so while it's charging:
# output = 48V battery charge + Orion 48|12 draws - MPPTs - MultiPlus DC (minus
# any 48V DC loads). Same formula as orionChargerEstimate on the Electrical tab.
# Its input (output / 0.88) stands in for the alternator in the energy balance
# until the alternator shunt is wired. To back out: delete this block, its call
# in the sample loop and the orion_charger_input_power term in _energy_balance.
ORION_CHARGER_ACTIVE = (3, 4, 5, 6, 7, 11, 246, 247)

def _orion_charger_estimate(snap, vrm):
    num = lambda v: isinstance(v, (int, float))
    code = snap.get('orion_charger_state_code')
    if code is None:
        return
    if int(code) not in ORION_CHARGER_ACTIVE:
        snap['orion_charger_output_power'] = snap['orion_charger_input_power'] = 0.0
        return
    v, i, mp = vrm.get('voltage'), vrm.get('current'), vrm.get('mp_dc_power')
    if not (num(v) and num(i) and num(mp)):
        return
    vi = lambda a, b: a * b if num(a) and num(b) else 0.0
    into = vi(vrm.get('mppt_bat_voltage'), vrm.get('mppt_bat_current')) + \
           vi(vrm.get('mppt_bimini_bat_voltage'), vrm.get('mppt_bimini_bat_current')) + mp
    # Orion 48|12 house draw = (12V house loads + house battery charging) / 0.9
    house = (snap.get('load_12h_w') or 0) + max(0.0, vi(vrm.get('v_12v'), vrm.get('i_12v')))
    thr = 0.0
    for vk, ik in (('shunt_thruster_voltage', 'shunt_thruster_current'), ('shunt_diesel_voltage', 'shunt_diesel_current')):
        if num(snap.get(ik)) and snap[ik] > 0 and not snap.get('engine_running'):
            thr += vi(snap.get(vk), snap[ik])
    out_w = max(0.0, v * i + (house + thr) / 0.9 - into)
    snap['orion_charger_output_power'] = out_w
    snap['orion_charger_input_power'] = out_w / 0.88
# ─── end Orion 12|48 output estimate siloed addition ────────────────────────


def _energy_balance(snap, vrm):
    """Same formulas as the Electrical tab's Energy balance card (watts)."""
    num = lambda v: isinstance(v, (int, float))
    vi = lambda v, i: v * i if num(v) and num(i) else None
    def total(vals):
        vals = [v for v in vals if num(v)]
        return sum(vals) if vals else None
    alt = vi(snap.get('shunt_diesel_voltage'), snap.get('engine_alternator_current')) if snap.get('engine_running') else None
    in_w = total([snap.get('mppt_pv_power'), snap.get('mppt_bimini_pv_power'), vrm.get('grid'),
                  alt if alt is not None else snap.get('orion_charger_input_power')])  # Orion 12|48 stands in (siloed 2026-11-23)
    out_w = total([vrm.get('ac_load'), snap.get('load_48_w'), snap.get('load_12h_w'), snap.get('load_12s_w'), snap.get('load_bt_w')])
    net_w = total([vi(vrm.get('voltage'), vrm.get('current')), vi(vrm.get('v_12v'), vrm.get('i_12v')),
                   vi(snap.get('shunt_diesel_voltage'), snap.get('shunt_diesel_current')),
                   vi(snap.get('shunt_thruster_voltage'), snap.get('shunt_thruster_current'))])
    out = {}
    if in_w is not None: out['energy_in_w'] = in_w
    if out_w is not None: out['energy_out_w'] = out_w
    if net_w is not None: out['energy_net_w'] = net_w
    if None not in (in_w, out_w, net_w): out['energy_losses_w'] = in_w - out_w - net_w
    return out


# ─── ADAM-6017 shunts siloed addition ───────────────────────────────────────
# adam_bridge.py publishes the real alternator current (boat/adam/alternator/
# current); while fresh it replaces the simulator's engine_alternator_current,
# same rule as fetchVictronSim() in the page. An alternator putting out more
# than ADAM_ALT_RUNNING_A also means the engine is running. ch4 (Orion house
# output; ch1 before 2026-11-08) is recorded as orion_house_output_current.
ADAM_KEYS = {'boat/adam/alternator/current': 'engine_alternator_current',
             'boat/adam/orion_house/current': 'orion_house_output_current',
             'boat/adam/orion_thruster/current': 'orion_thruster_output_current'}  # ch5
ADAM_ALT_RUNNING_A = 5.0

def _adam_override(snap, mqtt_state, mqtt_lock):
    with mqtt_lock:
        entries = {t: dict(mqtt_state['topics'].get(t) or {}) for t in ADAM_KEYS}
    fresh = {}
    for topic, entry in entries.items():
        try:
            if datetime.fromisoformat(entry['time']).timestamp() < time.time() - STALE_S:
                continue
            fresh[ADAM_KEYS[topic]] = float(entry['value'])
        except (KeyError, ValueError, TypeError):
            continue
    snap.update(fresh)
    if fresh.get('engine_alternator_current', 0) > ADAM_ALT_RUNNING_A:
        snap['engine_running'] = 1.0
# ─── end ADAM-6017 shunts siloed addition ───────────────────────────────────

# ─── 12V house load from shunts — siloed addition ───────────────────────────
# The Orion feeds both the 12V house battery and the house loads, so with the
# ADAM ch4 shunt (Orion output) and the house SmartShunt (battery current, VRM
# i_12v, + = charging): loads = Orion output - battery current. Only when the
# simulator's house load isn't there (same rule as computeDcLoads in the page).
def _house_load_from_shunts(snap, vrm):
    num = lambda v: isinstance(v, (int, float))
    orion, i_bat, v_bat = snap.get('orion_house_output_current'), vrm.get('i_12v'), vrm.get('v_12v')
    if 'house_load_power' in snap or not (num(orion) and num(i_bat)):
        return
    amps = max(0.0, orion - i_bat)
    snap['load_12h_a'] = round(amps, 2)
    if num(v_bat):
        snap['load_12h_w'] = round(amps * v_bat, 1)
# ─── end 12V house load siloed addition ─────────────────────────────────────


# ─── Diesel start SmartShunt siloed addition (2026-11-16) ───────────────────
# The diesel shunt comes through get_vrm_data() (Cerbo LAN / VRM) as
# shunt_diesel_*, not as boat/victron/* MQTT topics, so copy it into the
# snapshot for the popup history and redo the diesel DC load (_snapshot only
# derives load_12s_w from MQTT keys). To back out: delete this block + its call.
def _diesel_shunt_from_vrm(snap, vrm):
    for k in ('voltage', 'current', 'soc', 'power', 'consumed_ah'):
        val = vrm.get(f'shunt_diesel_{k}')
        if isinstance(val, (int, float)) and f'shunt_diesel_{k}' not in snap:
            snap[f'shunt_diesel_{k}'] = float(val)
    i, v = snap.get('shunt_diesel_current'), snap.get('shunt_diesel_voltage')
    if isinstance(i, float) and isinstance(v, float):
        snap['load_12s_w'] = max(0.0, -i) * v
# ─── end Diesel start SmartShunt siloed addition ────────────────────────────

# ─── Bow thruster SmartShunt siloed addition (2026-12-05) ───────────────────
# Same as the diesel block above for shunt_thruster_* (Cerbo instance 277):
# popup history + the bow thruster DC load. To back out: delete this block + its call.
def _thruster_shunt_from_vrm(snap, vrm):
    for k in ('voltage', 'current', 'soc', 'power', 'consumed_ah'):
        val = vrm.get(f'shunt_thruster_{k}')
        if isinstance(val, (int, float)) and f'shunt_thruster_{k}' not in snap:
            snap[f'shunt_thruster_{k}'] = float(val)
    i, v = snap.get('shunt_thruster_current'), snap.get('shunt_thruster_voltage')
    if isinstance(i, float) and isinstance(v, float):
        snap['load_bt_w'] = max(0.0, -i) * v
# ─── end Bow thruster SmartShunt siloed addition ────────────────────────────

# ─── SmartSolar MPPT 150/35 siloed addition (2026-11-18) ────────────────────
# The MPPT comes through get_vrm_data() (Cerbo LAN / VRM) as mppt_*, so copy
# it into the snapshot for the Solar Arch / MPPT popup history and the energy
# balance's solar input. To back out: delete this block + its call.
def _mppt_from_vrm(snap, vrm):
    for k in ('pv_power', 'pv_voltage', 'pv_current', 'bat_voltage', 'bat_current', 'yield_today'):
        val = vrm.get(f'mppt_{k}')
        if isinstance(val, (int, float)) and f'mppt_{k}' not in snap:
            snap[f'mppt_{k}'] = float(val)
# ─── end SmartSolar MPPT 150/35 siloed addition ─────────────────────────────

# ─── MultiPlus history siloed addition (2026-12-15) ─────────────────────────
# VRM's own MultiPlus chart has only AC load / grid; record the charger side too
# (user saw 35 A drop to ~24 A on a warm day and wants to see when / why).
# mp_dc_current is + while charging, - while inverting. bat48_temp is the BMS
# temperature (C), for lining the current up against heat.
# To back out: delete this block + its call in _loop.
MP_KEYS = {'mp_dc_current': 'mp_dc_current', 'mp_dc_voltage': 'mp_dc_voltage', 'mp_dc_power': 'mp_dc_power',
           'grid': 'mp_ac_in_w', 'mp_current_in': 'mp_ac_in_a', 'mp_voltage_in': 'mp_ac_in_v',
           'ac_load': 'mp_ac_out_w', 'temp': 'bat48_temp'}

def _multiplus_from_vrm(snap, vrm):
    for src, key in MP_KEYS.items():
        val = vrm.get(src)
        if isinstance(val, (int, float)) and key not in snap:
            snap[key] = float(val)
# ─── end MultiPlus history siloed addition ──────────────────────────────────


def _loop(mqtt_state, mqtt_lock, vrm_fn=None):
    _init()
    last_rollup = 0
    while True:
        time.sleep(SAMPLE_S)
        try:
            now = int(time.time())
            snap = _snapshot(mqtt_state, mqtt_lock)
            _adam_override(snap, mqtt_state, mqtt_lock)  # ADAM-6017 shunts (siloed)
            if vrm_fn:  # Energy balance needs the real VRM side (48V bank, shore, AC loads, 12V house)
                try:
                    vrm = vrm_fn() or {}
                    _diesel_shunt_from_vrm(snap, vrm)   # Diesel start SmartShunt (siloed 2026-11-16)
                    _thruster_shunt_from_vrm(snap, vrm) # Bow thruster SmartShunt (siloed 2026-12-05)
                    _mppt_from_vrm(snap, vrm)           # SmartSolar MPPT 150/35 (siloed 2026-11-18)
                    _multiplus_from_vrm(snap, vrm)      # MultiPlus charger/inverter (siloed 2026-12-15)
                    _house_load_from_shunts(snap, vrm)  # 12V house load from shunts (siloed)
                    _orion_charger_estimate(snap, vrm)  # Orion 12|48 output from the 48V balance (siloed 2026-11-23)
                    snap.update(_energy_balance(snap, vrm))
                except Exception as e:
                    print(f'electrical_history: energy balance skipped ({e})')
            with closing(_connect()) as conn, conn:  # closing: "with conn" only commits; Python 3.12 leaves the file open until GC
                if snap:
                    conn.executemany('INSERT INTO raw (k, ts, v) VALUES (?, ?, ?)',
                                     [(k, now, v) for k, v in snap.items()])
                if now - last_rollup >= ROLLUP_S:
                    _rollup_and_prune(conn, now)
                    last_rollup = now
        except Exception as e:  # never let the recorder take the dashboard down
            print(f'electrical_history: {e}')


def start(mqtt_state, mqtt_lock, vrm_fn=None):
    """vrm_fn: optional callable returning a (cached) get_vrm_data() dict."""
    threading.Thread(target=_loop, args=(mqtt_state, mqtt_lock, vrm_fn), daemon=True).start()


def series(keys, range_val):
    """{key: {'times': [...local ISO...], 'values': [...]}} bucketed for the chart range."""
    seconds = RANGE_SECONDS.get(range_val, 3600)
    bucket = RANGE_BUCKET.get(range_val, 60)
    now = int(time.time())
    start_ts = now - seconds
    raw_from = now - RAW_KEEP_S
    out = {}
    if not os.path.exists(DB_PATH):
        return {k: {'times': [], 'values': []} for k in keys}
    with closing(_connect()) as conn, conn:  # closing: "with conn" only commits; Python 3.12 leaves the file open until GC
        for k in keys:
            rows = []
            if start_ts < raw_from:  # older part from the 5-minute rollup
                rows += conn.execute(f'''SELECT (ts / {bucket}) * {bucket} AS b, AVG(v) FROM rollup
                                         WHERE k = ? AND ts >= ? AND ts < ? GROUP BY b ORDER BY b''',
                                     (k, start_ts, raw_from)).fetchall()
            rows += conn.execute(f'''SELECT (ts / {bucket}) * {bucket} AS b, AVG(v) FROM raw
                                     WHERE k = ? AND ts >= ? GROUP BY b ORDER BY b''',
                                 (k, max(start_ts, raw_from))).fetchall()
            out[k] = {
                'times': [datetime.fromtimestamp(b).strftime('%Y-%m-%dT%H:%M:%S') for b, _ in rows],
                'values': [round(v, 3) for _, v in rows],
            }
    return out
