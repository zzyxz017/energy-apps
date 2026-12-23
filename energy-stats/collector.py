#!/usr/bin/env python3
"""Local energy statistics collector.

Samples HA power sensors over REST, integrates power -> kWh over time,
stores monthly kWh + cost in SQLite, serves stats over HTTP and CLI.
Stdlib only. No Tuya cloud dependency.

Commands (no args = run the collector loop):
  report            print lifetime + monthly kWh/cost table
  set-rate <r>      set the $/kWh rate
  rebuild           recompute monthly/lifetime from raw samples
"""
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA = os.environ.get("STATS_DATA_DIR", "/data")
CONFIG = json.load(open(os.path.join(DATA, "config.json")))
DB_PATH = os.path.join(DATA, "energy_stats.db")
TOKEN_FILE = os.path.join(DATA, "token.json")
POLL = int(CONFIG.get("poll_interval", 60))
HA_URL = CONFIG.get("ha_url", "http://localhost:8123")
SENSORS = CONFIG["sensors"]
HTTP_PORT = int(CONFIG.get("http_port", 18801))
TZ_NAME = CONFIG.get("tz", "America/Los_Angeles")
TZ_FALLBACK_OFFSET = int(CONFIG.get("utc_offset_fallback", -8)) * 3600

try:
    from zoneinfo import ZoneInfo
    _TZ = ZoneInfo(TZ_NAME)
except Exception:
    _TZ = None


def month_of(ts):
    if _TZ is not None:
        try:
            import datetime as _dt
            return _dt.datetime.fromtimestamp(ts, _TZ).strftime("%Y-%m")
        except Exception:
            pass
    return time.strftime("%Y-%m", time.gmtime(ts + TZ_FALLBACK_OFFSET))


def load_token():
    d = json.load(open(TOKEN_FILE))
    return d.get("token") or d.get("access_token") or next(iter(d.values()))


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS samples(id INTEGER PRIMARY KEY, ts INTEGER, device TEXT, entity TEXT, kw REAL);
    CREATE TABLE IF NOT EXISTS monthly(device TEXT, month TEXT, kwh REAL, cost REAL, PRIMARY KEY(device, month));
    CREATE TABLE IF NOT EXISTS lifetime(device TEXT PRIMARY KEY, kwh REAL, cost REAL);
    CREATE TABLE IF NOT EXISTS last_sample(device TEXT PRIMARY KEY, ts INTEGER, kw REAL);
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    CREATE INDEX IF NOT EXISTS idx_samples_device_ts ON samples(device, ts);
    """)
    conn.commit()
    return conn


def get_rate(conn):
    row = conn.execute("SELECT value FROM meta WHERE key='rate'").fetchone()
    if row:
        return float(row[0])
    r = float(CONFIG.get("rate", 0.17))
    conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('rate',?)", (str(r),))
    conn.commit()
    return r


def ha_states(token):
    req = urllib.request.Request(HA_URL + "/api/states")
    req.add_header("Authorization", "Bearer " + token)
    with urllib.request.urlopen(req, timeout=15) as r:
        return {s["entity_id"]: s for s in json.load(r)}


def collect_cycle(conn, token):
    try:
        states = ha_states(token)
    except Exception as e:
        print(f"[{time.strftime('%H:%M:%S')}] HA fetch failed: {e}", flush=True)
        return
    rate = get_rate(conn)
    now = int(time.time())
    parts = []
    for device, entity in SENSORS.items():
        s = states.get(entity)
        if not s:
            parts.append(f"{device}: <no state>")
            continue
        try:
            kw = float(s.get("state"))
        except (TypeError, ValueError):
            parts.append(f"{device}: <unavailable>")
            continue
        prev = conn.execute("SELECT ts, kw FROM last_sample WHERE device=?", (device,)).fetchone()
        added = 0.0
        if prev:
            pts, prev_kw = prev
            dt_s = now - pts
            if dt_s <= 2 * POLL:
                kwh = prev_kw * dt_s / 3600.0
                cost = kwh * rate
                conn.execute("INSERT INTO samples(ts,device,entity,kw) VALUES(?,?,?,?)", (now, device, entity, kw))
                if kwh > 0:
                    month = month_of(pts)
                    conn.execute("""INSERT INTO monthly(device,month,kwh,cost) VALUES(?,?,?,?)
                        ON CONFLICT(device,month) DO UPDATE SET kwh=kwh+excluded.kwh, cost=cost+excluded.cost""",
                        (device, month, kwh, cost))
                    conn.execute("""INSERT INTO lifetime(device,kwh,cost) VALUES(?,?,?)
                        ON CONFLICT(device) DO UPDATE SET kwh=lifetime.kwh+?, cost=lifetime.cost+?""",
                        (device, kwh, cost, kwh, cost))
                    added = kwh
            else:
                print(f"[{time.strftime('%H:%M:%S')}] {device}: gap {dt_s}s skipped (no data)", flush=True)
        conn.execute("INSERT OR REPLACE INTO last_sample(device,ts,kw) VALUES(?,?,?)", (device, now, kw))
        parts.append(f"{device}: +{added:.4f} kWh ({kw:.2f} kW)")
    conn.commit()
    print(f"[{time.strftime('%H:%M:%S')}] " + " | ".join(parts), flush=True)


def build_devices(conn):
    cur_month = month_of(int(time.time()))
    out = {}
    for device in SENSORS:
        last = conn.execute("SELECT kw FROM last_sample WHERE device=?", (device,)).fetchone()
        cur_kw = round(last[0], 3) if last else 0.0
        m = conn.execute("SELECT kwh,cost FROM monthly WHERE device=? AND month=?",
                         (device, cur_month)).fetchone()
        lt = conn.execute("SELECT kwh,cost FROM lifetime WHERE device=?", (device,)).fetchone()
        out[device] = {
            "current_kw": cur_kw,
            "month": cur_month,
            "month_kwh": round(m[0], 3) if m else 0.0,
            "month_cost": round(m[1], 2) if m else 0.0,
            "lifetime_kwh": round(lt[0], 3) if lt else 0.0,
            "lifetime_cost": round(lt[1], 2) if lt else 0.0,
        }
    return out


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
            return
        if self.path in ("/stats", "/stats.json"):
            conn = db()
            rate = get_rate(conn)
            lifetime = {r[0]: {"kwh": round(r[1], 3), "cost": round(r[2], 2)}
                        for r in conn.execute("SELECT device,kwh,cost FROM lifetime")}
            monthly = {}
            for device, month, kwh, cost in conn.execute(
                    "SELECT device,month,kwh,cost FROM monthly ORDER BY device,month"):
                monthly.setdefault(device, []).append(
                    {"month": month, "kwh": round(kwh, 3), "cost": round(cost, 2)})
            devices = build_devices(conn)
            conn.close()
            payload = {"rate_per_kwh": rate, "lifetime": lifetime, "monthly": monthly,
                       "devices": devices, "generated": time.strftime("%Y-%m-%dT%H:%M:%S")}
            body = json.dumps(payload, indent=1).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def log_message(self, *args):
        pass


def cmd_report():
    conn = db()
    rate = get_rate(conn)
    print(f"rate: ${rate}/kWh   (db: {DB_PATH})")
    for device in SENSORS:
        lt = conn.execute("SELECT kwh,cost FROM lifetime WHERE device=?", (device,)).fetchone()
        print(f"\n== {device} ==")
        if lt:
            print(f"  lifetime: {lt[0]:9.3f} kWh   ${lt[1]:8.2f}")
        rows = conn.execute(
            "SELECT month,kwh,cost FROM monthly WHERE device=? ORDER BY month", (device,)).fetchall()
        for m, k, c in rows:
            print(f"  {m}: {k:9.3f} kWh   ${c:8.2f}")
        if not rows:
            print("  (no monthly data yet)")


def cmd_set_rate(r):
    conn = db()
    conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('rate',?)", (str(r),))
    conn.commit()
    print(f"rate set to ${r}/kWh (affects future accrual; existing rows keep old rate)")


def cmd_rebuild():
    conn = db()
    rate = get_rate(conn)
    conn.execute("DELETE FROM monthly")
    conn.execute("DELETE FROM lifetime")
    for device in SENSORS:
        rows = conn.execute("SELECT ts,kw FROM samples WHERE device=? ORDER BY ts", (device,)).fetchall()
        tot = totc = 0.0
        for i in range(1, len(rows)):
            pts, pkw = rows[i - 1]
            nts, _ = rows[i]
            if nts - pts > 2 * POLL:
                continue  # gap — no data for this interval, don't guess
            kwh = pkw * (nts - pts) / 3600.0
            cost = kwh * rate
            tot += kwh
            totc += cost
            month = month_of(pts)
            conn.execute("""INSERT INTO monthly(device,month,kwh,cost) VALUES(?,?,?,?)
                ON CONFLICT(device,month) DO UPDATE SET kwh=kwh+excluded.kwh, cost=cost+excluded.cost""",
                (device, month, kwh, cost))
        conn.execute("INSERT OR REPLACE INTO lifetime(device,kwh,cost) VALUES(?,?,?)",
                     (device, round(tot, 4), round(totc, 2)))
    conn.commit()
    print(f"monthly/lifetime rebuilt from {sum(1 for _ in conn.execute('SELECT 1 FROM samples'))} samples")


def main():
    if len(sys.argv) > 1:
        cmd = sys.argv[1]
        if cmd == "report":
            cmd_report()
        elif cmd == "set-rate" and len(sys.argv) > 2:
            cmd_set_rate(float(sys.argv[2]))
        elif cmd == "rebuild":
            cmd_rebuild()
        else:
            print("commands: report | set-rate <r> | rebuild")
        return
    token = load_token()
    conn = db()
    rate = get_rate(conn)
    srv = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print(f"energy-stats collector up: poll={POLL}s rate=${rate}/kWh http=:{HTTP_PORT} "
          f"sensors={list(SENSORS)} tz={'zoneinfo' if _TZ else 'fixed-offset'}", flush=True)
    while True:
        try:
            collect_cycle(conn, token)
        except Exception as e:
            print(f"[{time.strftime('%H:%M:%S')}] cycle error: {type(e).__name__}: {e}", flush=True)
        time.sleep(POLL)


if __name__ == "__main__":
    main()