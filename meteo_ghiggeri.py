#!/usr/bin/env python3
"""Meteo Ghiggeri (Varese Ligure, SP, 785 m) — v3.5 Pubblico + Mobile + Fullscreen + Raffiche + Fallback."""
import csv, json, os, sqlite3, time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import requests

LAT, LON, ELEVATION_M, PWS = 44.386, 9.510, 785, "IVARES55"
WU_KEY = os.getenv("WU_API_KEY", "").strip()
TZ = ZoneInfo("Europe/Rome")
DATA_DIR, DOCS_DIR = Path("data"), Path("docs")
DB_PATH, HTML_PATH = DATA_DIR / "ghiggeri_meteo.db", DOCS_DIR / "index.html"
D_CSV, H_CSV = DOCS_DIR / "storico_giornaliero.csv", DOCS_DIR / "storico_orario.csv"
MODELS = {
    "italia_meteo_arpae_icon_2i": "ItaliaMeteo ICON-2I (2 km)",
    "icon_eu": "DWD ICON-EU (7 km)",
    "ecmwf_ifs025": "ECMWF IFS (Globale)",
    "ecmwf_aifs025_single": "ECMWF AIFS (AI)",
    "meteofrance_arpege_europe": "Météo-France ARPEGE",
    "gfs_seamless": "NOAA GFS",
}
W0 = {"italia_meteo_arpae_icon_2i": .25, "icon_eu": .20, "ecmwf_ifs025": .20, "ecmwf_aifs025_single": .15, "meteofrance_arpege_europe": .12, "gfs_seamless": .08}
NIGHT = {22, 23, 0, 1, 2, 3, 4, 5}
HDR = {"User-Agent": "meteo-ghiggeri/3.5 (non-commercial personal weather dashboard)"}
ISO = "%Y-%m-%dT%H:00Z"

def r1(v): return round(v, 1) if v is not None else None
def to_loc(ts): return datetime.strptime(ts, ISO).replace(tzinfo=timezone.utc).astimezone(TZ)

def init_db(c):
    c.executescript("""
        CREATE TABLE IF NOT EXISTS observations(ts_utc TEXT PRIMARY KEY,temp_c REAL,humidity REAL,wind_kmh REAL,gust_kmh REAL,wind_dir REAL,precip_mm REAL,pressure_hpa REAL,qc_status INTEGER);
        CREATE TABLE IF NOT EXISTS daily_archive(day_local TEXT PRIMARY KEY,hours_count INT NOT NULL,temp_min REAL,temp_max REAL,temp_avg REAL,temp_night_min REAL,humidity_avg REAL,precip_sum_mm REAL,wind_avg_kmh REAL,gust_max_kmh REAL,synoptic_gust_max_kmh REAL,pressure_avg_hpa REAL);
        CREATE TABLE IF NOT EXISTS forecasts(model TEXT,issued_utc TEXT,target_utc TEXT,lead_hours INT,temp_c REAL,wind_kmh REAL,gust_kmh REAL,precip_mm REAL,PRIMARY KEY(model,issued_utc,target_utc));
        CREATE INDEX IF NOT EXISTS idx_fc_t ON forecasts(target_utc);
        CREATE INDEX IF NOT EXISTS idx_fc_ml ON forecasts(model,lead_hours);
        CREATE TABLE IF NOT EXISTS model_scores(computed_utc TEXT,model TEXT,metric_group TEXT,samples INT,mae REAL,bias REAL,hit_pct REAL,weight REAL,PRIMARY KEY(model,metric_group));
    """)
    if "synoptic_gust_max_kmh" not in {r[1] for r in c.execute("PRAGMA table_info(daily_archive)")}:
        c.execute("ALTER TABLE daily_archive ADD COLUMN synoptic_gust_max_kmh REAL")
    c.commit()

def wu_get(ep, timeout):
    url = f"https://api.weather.com/v2/pws/observations/{ep}"
    p = {"stationId": PWS, "format": "json", "units": "m", "numericPrecision": "decimal", "apiKey": WU_KEY}
    return requests.get(url, params=p, headers=HDR, timeout=timeout)

def fetch_wu_current(c):
    if not WU_KEY: return None
    for i in range(2):
        try:
            r = wu_get("current", 20)
            if r.status_code == 204:
                if i == 0: time.sleep(2)
                continue
            r.raise_for_status()
            obs = r.json().get("observations", [])
            if obs:
                o, m = obs[0], obs[0].get("metric", {})
                return {"obs_time_local": o.get("obsTimeLocal"), "temp_c": m.get("temp"), "humidity": o.get("humidity"), "wind_kmh": m.get("windSpeed"), "gust_kmh": m.get("windGust"), "precip_rate": m.get("precipRate"), "precip_total": m.get("precipTotal"), "pressure_hpa": m.get("pressure"), "qc_status": o.get("qcStatus", -1), "is_cached": False}
        except Exception as e:
            print(f"[WARN] WU live {i+1}/2: {e}")
            if i == 0: time.sleep(2)
    cut = (datetime.now(timezone.utc) - timedelta(hours=3)).strftime(ISO)
    row = c.execute("SELECT ts_utc,temp_c,humidity,wind_kmh,gust_kmh,pressure_hpa,qc_status FROM observations WHERE ts_utc>=? ORDER BY ts_utc DESC LIMIT 1", (cut,)).fetchone()
    if row:
        return {"obs_time_local": to_loc(row[0]).strftime("%Y-%m-%d %H:%M"), "temp_c": row[1], "humidity": row[2], "wind_kmh": row[3], "gust_kmh": row[4], "precip_rate": None, "precip_total": None, "pressure_hpa": row[5], "qc_status": row[6], "is_cached": True}
    return None

def ingest_wu_7day(c):
    if not WU_KEY: return 0
    try:
        r = wu_get("hourly/7day", 25)
        if r.status_code == 204: return 0
        r.raise_for_status()
        obs = sorted(r.json().get("observations", []), key=lambda x: x.get("epoch") or 0)
    except Exception as e:
        print(f"[ERR] WU 7day: {e}"); return 0
    rows, prev = [], None
    for o in obs:
        qc, ep = o.get("qcStatus", -1), o.get("epoch")
        if qc == 0 or not ep: continue
        m = o.get("metric", {}); tc = m.get("tempAvg")
        if tc is not None and not (-35 <= tc <= 50): continue
        ts = datetime.fromtimestamp(ep, tz=timezone.utc).replace(minute=0, second=0, microsecond=0).strftime(ISO)
        pt, pr = m.get("precipTotal"), None
        if pt is not None:
            pr = round(max(0.0, pt - prev), 2) if prev is not None else (0.0 if pt == 0 else None)
            prev = pt
        rows.append((ts, tc, o.get("humidityAvg"), m.get("windspeedAvg"), m.get("windgustHigh"), o.get("winddirAvg"), pr, m.get("pressureMax"), qc))
    c.executemany("INSERT INTO observations(ts_utc,temp_c,humidity,wind_kmh,gust_kmh,wind_dir,precip_mm,pressure_hpa,qc_status) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(ts_utc) DO UPDATE SET temp_c=excluded.temp_c,humidity=excluded.humidity,wind_kmh=excluded.wind_kmh,gust_kmh=excluded.gust_kmh,wind_dir=excluded.wind_dir,precip_mm=COALESCE(excluded.precip_mm,observations.precip_mm),pressure_hpa=excluded.pressure_hpa,qc_status=excluded.qc_status", rows)
    c.commit(); return len(rows)

def fetch_open_meteo(c):
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    iss, min_iss = now.strftime(ISO), (now - timedelta(hours=18)).strftime(ISO)
    latest, meta = {}, {"live": [], "cached": {}, "miss": []}
    def fb(ms):
        li = c.execute("SELECT MAX(issued_utc) FROM forecasts WHERE model=? AND issued_utc>=?", (ms, min_iss)).fetchone()[0]
        if not li: meta["miss"].append(ms); return
        cur = c.execute("SELECT target_utc,temp_c,precip_mm,wind_kmh,gust_kmh FROM forecasts WHERE model=? AND issued_utc=? AND target_utc>=? ORDER BY target_utc", (ms, li, iss))
        latest[ms] = {t: {"temp_c": tv, "precip_mm": pv, "wind_kmh": wv, "gust_kmh": gv} for t, tv, pv, wv, gv in cur}
        meta["cached"][ms] = li
    for i, ms in enumerate(MODELS):
        if i: time.sleep(1.5)
        p = {"latitude": LAT, "longitude": LON, "elevation": ELEVATION_M, "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_gusts_10m", "models": ms, "forecast_days": 4, "timezone": "GMT", "wind_speed_unit": "kmh"}
        pl = None
        for a in range(3):
            try:
                r = requests.get("https://api.open-meteo.com/v1/forecast", params=p, headers=HDR, timeout=25)
                if r.status_code in (429, 500, 502, 503, 504): time.sleep(2.5 * (a + 1)); continue
                r.raise_for_status(); pl = r.json(); break
            except Exception as e:
                print(f"[WARN] OM {ms} {a+1}/3: {e}"); time.sleep(2.5 * (a + 1))
        if not pl: fb(ms); continue
        h = pl.get("hourly", {})
        ts_l, t_l, p_l, w_l, g_l = h.get("time", []), h.get("temperature_2m", []), h.get("precipitation", []), h.get("wind_speed_10m", []), h.get("wind_gusts_10m", [])
        rows, ser = [], {}
        for j, ts in enumerate(ts_l):
            dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
            lh = int((dt - now).total_seconds() // 3600)
            if lh < 0: continue
            vals = [arr[j] if j < len(arr) else None for arr in (t_l, p_l, w_l, g_l)]
            if all(v is None for v in vals): continue
            ti = dt.strftime(ISO)
            ser[ti] = {"temp_c": vals[0], "precip_mm": vals[1], "wind_kmh": vals[2], "gust_kmh": vals[3]}
            if lh <= 72: rows.append((ms, iss, ti, lh, vals[0], vals[2], vals[3], vals[1]))
        if rows:
            c.executemany("INSERT OR REPLACE INTO forecasts(model,issued_utc,target_utc,lead_hours,temp_c,wind_kmh,gust_kmh,precip_mm) VALUES(?,?,?,?,?,?,?,?)", rows)
            latest[ms] = ser; meta["live"].append(ms)
        else: fb(ms)
    c.commit(); return latest, meta

def update_archive(c):
    now_iso = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0).strftime(ISO)
    by_ts = defaultdict(dict)
    for ts, m, g in c.execute("SELECT f.target_utc,f.model,f.gust_kmh FROM forecasts f JOIN (SELECT model,target_utc,MIN(lead_hours) ml FROM forecasts WHERE target_utc<=? AND gust_kmh IS NOT NULL GROUP BY model,target_utc) b ON f.model=b.model AND f.target_utc=b.target_utc AND f.lead_hours=b.ml WHERE f.gust_kmh IS NOT NULL", (now_iso,)):
        by_ts[ts][m] = g
    syn = {}
    for ts, mv in by_ts.items():
        d = sum(W0.get(m, .05) for m in mv)
        if d <= 0: continue
        cg, day = round(sum(W0.get(m, .05) * g for m, g in mv.items()) / d, 1), to_loc(ts).strftime("%Y-%m-%d")
        if day not in syn or cg > syn[day]: syn[day] = cg
    by_d = defaultdict(list)
    for row in c.execute("SELECT ts_utc,temp_c,humidity,wind_kmh,gust_kmh,precip_mm,pressure_hpa FROM observations ORDER BY ts_utc"):
        dl = to_loc(row[0]); by_d[dl.strftime("%Y-%m-%d")].append((dl.hour, row))
    rows = []
    for day in sorted(by_d):
        it = by_d[day]
        ts = [r[1] for _, r in it if r[1] is not None]; nt = [r[1] for hr, r in it if r[1] is not None and hr in NIGHT]
        hm = [r[2] for _, r in it if r[2] is not None]; wn = [r[3] for _, r in it if r[3] is not None]
        gu = [r[4] for _, r in it if r[4] is not None]; pr = [r[5] for _, r in it if r[5] is not None]; pa = [r[6] for _, r in it if r[6] is not None]
        rows.append((day, len(it), r1(min(ts)) if ts else None, r1(max(ts)) if ts else None, r1(sum(ts)/len(ts)) if ts else None, r1(min(nt)) if nt else None, round(sum(hm)/len(hm)) if hm else None, r1(sum(pr)) if pr else 0.0, r1(sum(wn)/len(wn)) if wn else None, r1(max(gu)) if gu else None, syn.get(day), r1(sum(pa)/len(pa)) if pa else None))
    cols = ("day_local","hours_count","temp_min","temp_max","temp_avg","temp_night_min","humidity_avg","precip_sum_mm","wind_avg_kmh","gust_max_kmh","synoptic_gust_max_kmh","pressure_avg_hpa")
    col_sql = ",".join(cols)
    if rows:
        c.executemany(f"INSERT INTO daily_archive({col_sql}) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(day_local) DO UPDATE SET hours_count=excluded.hours_count,temp_min=excluded.temp_min,temp_max=excluded.temp_max,temp_avg=excluded.temp_avg,temp_night_min=excluded.temp_night_min,humidity_avg=excluded.humidity_avg,precip_sum_mm=excluded.precip_sum_mm,wind_avg_kmh=excluded.wind_avg_kmh,gust_max_kmh=excluded.gust_max_kmh,synoptic_gust_max_kmh=COALESCE(excluded.synoptic_gust_max_kmh,daily_archive.synoptic_gust_max_kmh),pressure_avg_hpa=excluded.pressure_avg_hpa", rows)
        c.commit()
    return [dict(zip(cols, r)) for r in c.execute(f"SELECT {col_sql} FROM daily_archive ORDER BY day_local DESC")]

def export_csv(c, hist):
    keys = ["day_local","hours_count","temp_min","temp_max","temp_avg","temp_night_min","humidity_avg","precip_sum_mm","wind_avg_kmh","gust_max_kmh","synoptic_gust_max_kmh","pressure_avg_hpa"]
    with D_CSV.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["data","ore_rilevate","temp_min_c","temp_max_c","temp_media_c","temp_notte_min_c","umidita_media_pct","pioggia_tot_mm","vento_medio_kmh","raffica_stazione_max_kmh","raffica_sinottica_max_kmh","pressione_media_hpa"])
        for d in hist: w.writerow([d[k] for k in keys])
    with H_CSV.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["ts_utc","ora_locale","temp_c","umidita_pct","pioggia_mm","vento_kmh","raffica_kmh","direzione_vento","pressione_hpa","qc_status"])
        for r in c.execute("SELECT ts_utc,temp_c,humidity,precip_mm,wind_kmh,gust_kmh,wind_dir,pressure_hpa,qc_status FROM observations ORDER BY ts_utc DESC"):
            w.writerow([r[0], to_loc(r[0]).strftime("%Y-%m-%d %H:%M"), *r[1:]])

def compute_scores(c):
    cut = (datetime.now(timezone.utc) - timedelta(days=30)).strftime(ISO)
    now_s = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ts, rs = {}, {}
    for m in MODELS:
        nd, rh, rn = [], 0, 0
        for t, ft, ot, fp, op in c.execute("SELECT f.target_utc,f.temp_c,o.temp_c,f.precip_mm,o.precip_mm FROM forecasts f JOIN observations o ON o.ts_utc=f.target_utc WHERE f.model=? AND f.target_utc>=? AND f.lead_hours BETWEEN 6 AND 48", (m, cut)):
            if ft is not None and ot is not None and to_loc(t).hour in NIGHT: nd.append(ft - ot)
            if fp is not None and op is not None and ot is not None and ot > 2.5:
                rn += 1; rh += int((fp >= .4) == (op >= .4))
        n = len(nd)
        ts[m] = {"samples": n, "mae": sum(abs(d) for d in nd)/n if n else None, "bias": sum(nd)/n if n else 0.0}
        rs[m] = {"samples": rn, "hit_pct": round(100*rh/rn, 1) if rn else None}
    cal = [m for m, s in ts.items() if s["samples"] >= 24 and s["mae"] is not None]
    if len(cal) >= 2:
        inv = {m: 1 / max(ts[m]["mae"], .35)**2 for m in cal}; tot = sum(inv.values())
        for m in MODELS: ts[m]["weight"] = round(inv[m]/tot, 4) if m in inv else 0.0
    else:
        for m in MODELS: ts[m]["weight"] = W0[m]
    for m in MODELS:
        c.execute("INSERT OR REPLACE INTO model_scores(computed_utc,model,metric_group,samples,mae,bias,hit_pct,weight) VALUES(?,?,'temp_night',?,?,?,NULL,?)", (now_s, m, ts[m]["samples"], ts[m]["mae"], ts[m]["bias"], ts[m]["weight"]))
        c.execute("INSERT OR REPLACE INTO model_scores(computed_utc,model,metric_group,samples,mae,bias,hit_pct,weight) VALUES(?,?,'precip_binary',?,NULL,NULL,?,?)", (now_s, m, rs[m]["samples"], rs[m]["hit_pct"], W0[m]))
    c.commit(); return {"temp_night": ts, "precip_binary": rs}

def build_consensus(latest, scores):
    out = []
    for ts in sorted({t for s in latest.values() for t in s})[:72]:
        e = {"ts_utc": ts, "label_local": to_loc(ts).strftime("%d/%m %H:%M"), "models": {}}
        for v in ("temp_c", "wind_kmh", "gust_kmh", "precip_mm"):
            num = den = 0.0; vals = []
            for m, ser in latest.items():
                val = ser.get(ts, {}).get(v)
                if val is None: continue
                e["models"].setdefault(m, {})[v] = round(val, 1)
                w = (scores["temp_night"].get(m, {}).get("weight", W0[m]) or .02) if v == "temp_c" else W0[m]
                num += w * val; den += w; vals.append(val)
            e[v] = round(num/den, 1) if den else None
            e[v+"_spread"] = round(max(vals)-min(vals), 1) if len(vals) >= 2 else 0.0
        out.append(e)
    return out

def compute_alerts(cons, live, meta):
    if not cons: return [{"level": "danger", "text": "Previsioni Open-Meteo non disponibili (rate-limit/rete e nessun fallback). Verificare AllertaLiguria Zona C."}]
    al = []
    if meta["cached"] or meta["miss"]:
        ex = f" (archivio {to_loc(min(meta['cached'].values())).strftime('%d/%m %H:%M')})" if meta["cached"] else ""
        al.append({"level": "warn", "text": f"Aggiornamento Open-Meteo parziale: {len(meta['cached'])} da cache SQLite{ex}, {len(meta['miss'])} mancanti; grafici e alert restano validi."})
    tp = [(h["temp_c"], h["label_local"]) for h in cons if h["temp_c"] is not None]
    gp = [(h["gust_kmh"], h["label_local"]) for h in cons if h["gust_kmh"] is not None]
    pp = [(h["precip_mm"], h["label_local"]) for h in cons if h["precip_mm"] is not None]
    sp = [h["temp_c_spread"] for h in cons if h.get("temp_c_spread") is not None]
    if tp:
        mn, w = min(tp)
        if mn <= 0: al.append({"level": "danger", "text": f"Rischio gelo nelle prossime 72 h: min consenso {mn:.1f} °C il {w}."})
        elif mn <= 5: al.append({"level": "warn", "text": f"Temperature prossime allo zero (0–5 °C) nelle prossime 72 h (min {mn:.1f} °C il {w})."})
    if gp:
        mx, w = max(gp)
        if mx >= 100: al.append({"level": "danger", "text": f"ALLERTA ROSSA VENTO (>100 km/h): raffiche fino a {mx:.0f} km/h ({w}). Burrasca forte, possibili danni e caduta rami."})
        elif mx >= 80: al.append({"level": "danger", "text": f"ALLERTA ARANCIONE VENTO (80–100 km/h): raffiche fino a {mx:.0f} km/h ({w}). Raffiche molto forti, prudenza all'aperto."})
        elif mx >= 55: al.append({"level": "warn", "text": f"Vento forte (55–80 km/h): raffiche fino a {mx:.0f} km/h ({w}). Attenzione a rami e oggetti esposti."})
    if pp:
        ps = sum(p for p, _ in pp); pm, pw = max(pp)
        if ps >= 35 or pm >= 10: al.append({"level": "danger", "text": f"Piogge intense 72 h: cumulato {ps:.1f} mm (picco {pm:.1f} mm/h il {pw}). Verificare AllertaLiguria Zona C."})
        elif ps >= 5: al.append({"level": "info", "text": f"Precipitazioni 72 h: ~{ps:.1f} mm (picco {pm:.1f} mm/h il {pw})."})
    if sp and max(sp) >= 5: al.append({"level": "info", "text": f"Elevata incertezza tra i 6 modelli (divario max T: {max(sp):.1f} °C)."})
    if live and not live.get("is_cached"):
        nm = cons[0]["models"]
        mt = [v["temp_c"] for v in nm.values() if v.get("temp_c") is not None]
        mp = [v["precip_mm"] for v in nm.values() if v.get("precip_mm") is not None]
        if live.get("temp_c") is not None and mt and live["temp_c"] > max(mt) + 3.5:
            al.append({"level": "warn", "text": f"Health Check IVARES55: +{live['temp_c']-max(mt):.1f} °C oltre i modelli (possibile irraggiamento solare diretto sul sensore)."})
        if live.get("precip_rate") == 0 and sum(1 for p in mp if p >= 1.5) >= 4:
            al.append({"level": "warn", "text": "Health Check IVARES55: 0 mm/h ma modelli indicano pioggia (verificare neve/pluviometro)."})
    return al or [{"level": "ok", "text": "Nessuna criticità meteo rilevata nelle prossime 72 h."}]

HTML = """<!DOCTYPE html>
<html lang="it"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Meteo Ghiggeri (785 m) — Multi-Modello + Archivio IVARES55</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Ccircle cx='46' cy='18' r='12' fill='%23fbbf24'/%3E%3Cpath d='M4 56L26 18l13 21 8-12 13 29z' fill='%2338bdf8'/%3E%3Cpath d='M26 18l-7 12 7-3 7 3z' fill='%23f8fafc'/%3E%3C/svg%3E">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<style>
:root{--bg:#0f172a;--card:#1e293b;--tx:#f8fafc;--mu:#94a3b8;--ac:#38bdf8;--ok:#22c55e;--wn:#f59e0b;--or:#f97316;--dg:#ef4444}
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;background:var(--bg);color:var(--tx);line-height:1.45}
body.ns{overflow:hidden}.wrap{max-width:1100px;margin:0 auto;padding:16px}
header{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:8px;margin-bottom:16px;border-bottom:1px solid #334155;padding-bottom:12px}
h1{margin:0;font-size:1.35rem}h2{font-size:1rem;margin:0 0 8px}h3{font-size:.92rem;margin:0;color:#e2e8f0}.sub{color:var(--mu);font-size:.86rem}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(155px,1fr));gap:12px;margin-bottom:16px}
.card,.cbox{background:var(--card);border-radius:12px;padding:14px;border:1px solid #334155;margin-bottom:16px}.grid .card{margin-bottom:0}
.kl{color:var(--mu);font-size:.78rem;text-transform:uppercase;letter-spacing:.04em}.kv{font-size:1.45rem;font-weight:700;margin-top:4px}
.alert{padding:10px 14px;border-radius:10px;margin-bottom:8px;font-size:.9rem;border-left:4px solid;background:var(--card)}
.ok{border-color:var(--ok)}.info{border-color:var(--ac)}.warn{border-color:var(--wn)}.danger{border-color:var(--dg)}
.subp{margin-top:14px;padding-top:12px;border-top:1px solid #334155}.ch{display:flex;justify-content:space-between;align-items:flex-start;gap:10px;margin-bottom:8px}
.ch h2,.ch h3{margin:0}.cw{position:relative;width:100%;height:310px}.cw.tall{height:330px}.cw canvas{width:100%!important;height:100%!important;display:block}
.fsb{flex-shrink:0;background:var(--bg);color:var(--ac);border:1px solid #475569;border-radius:8px;padding:5px 10px;font-size:.8rem;font-weight:600;cursor:pointer;white-space:nowrap}
.fsb:hover{border-color:var(--ac);background:#172554}
.cp.fs{position:fixed!important;inset:0!important;z-index:9999!important;width:100vw!important;height:100dvh!important;max-width:none!important;margin:0!important;border-radius:0!important;border:none!important;background:var(--bg)!important;padding:14px!important;display:flex!important;flex-direction:column!important}
.cp.fs .cw{flex:1 1 auto!important;height:auto!important;min-height:0!important}.cp.fs .fsb{background:#7f1d1d;border-color:var(--dg);color:#fecaca}
table{width:100%;border-collapse:collapse;font-size:.86rem}th,td{padding:8px 10px;text-align:left;border-bottom:1px solid #334155;white-space:nowrap}
th{color:var(--mu);font-weight:600;background:var(--card);position:sticky;top:0}.tw{overflow-x:auto}.ts{max-height:340px;overflow:auto;margin-top:14px}
.tb{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:10px;margin-bottom:12px}.act{display:flex;flex-wrap:wrap;gap:8px;align-items:center}
select,.btn{background:var(--bg);color:var(--tx);border:1px solid #475569;border-radius:8px;padding:6px 10px;font-size:.84rem;cursor:pointer;text-decoration:none}
.btn:hover,select:hover{border-color:var(--ac);color:var(--ac)}.mg{display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:8px;margin-bottom:12px}
.mk{background:var(--bg);border:1px solid #334155;border-radius:8px;padding:8px 10px}.mk .kv{font-size:1.1rem}
.zl{display:flex;flex-wrap:wrap;gap:8px;font-size:.78rem;color:var(--mu);margin:0 0 8px}
.zp{display:inline-flex;align-items:center;gap:6px;padding:2px 8px;border-radius:999px;border:1px solid #334155;background:var(--bg)}
.dot{width:9px;height:9px;border-radius:50%;display:inline-block}.bd{display:inline-block;padding:2px 7px;border-radius:6px;font-weight:600;font-size:.8rem}
.bk{background:rgba(34,197,94,.15);color:#86efac}.bw{background:rgba(245,158,11,.18);color:#fcd34d}.bo{background:rgba(249,115,22,.22);color:#fdba74}.bdg{background:rgba(239,68,68,.24);color:#fca5a5}
a{color:var(--ac);text-decoration:none}.note{color:var(--mu);font-size:.8rem;margin-top:8px}footer{margin-top:20px;color:var(--mu);font-size:.78rem;text-align:center}
@media(max-width:640px){.wrap{padding:10px}.cbox,.card{padding:12px}.cw{height:320px}.cw.tall{height:380px}.fsb{padding:5px 8px;font-size:.76rem}.cp.fs{padding:10px!important}.cp.fs .zl{font-size:.72rem;gap:5px}.cp.fs .note{display:none}}
</style></head><body><div class="wrap">
<header><div><h1>Meteo Ghiggeri — 785 m s.l.m.</h1><div class="sub">Ghiggeri, Varese Ligure (44.386, 9.510) · <a href="https://www.wunderground.com/dashboard/pws/IVARES55" target="_blank">IVARES55</a> · <a href="https://allertaliguria.regione.liguria.it/" target="_blank">AllertaLiguria (Zona C)</a> · <a href="https://omirl.regione.liguria.it/" target="_blank">OMIRL Sensori Pro</a></div></div><div class="sub" id="upd"></div></header>
<section id="alBox"></section>
<h2 style="margin-top:14px" id="lTit">Rilevazione Live — Stazione Meteo IVARES55 (Sainlogic SA6 Plus)</h2>
<section class="grid" id="lKpi"></section>
<section class="cbox cp" id="p-temp"><div class="ch"><h2>Temperatura 72 h (°C) — Consenso Calibrato (Notte) vs 6 Modelli</h2><button type="button" class="fsb" data-p="p-temp" data-c="temp">⛶ Schermo intero</button></div><div class="cw tall"><canvas id="cTemp"></canvas></div></section>
<section class="cbox cp" id="p-wr"><div class="ch"><h2>Precipitazioni (mm/h) &amp; Vento / Raffiche Sinottiche (km/h) — Consenso 72 h</h2><button type="button" class="fsb" data-p="p-wr" data-c="wr">⛶ Schermo intero</button></div><div class="cw"><canvas id="cWr"></canvas></div><div class="note">Vento e raffiche a 10 m in campo aperto derivano dal consenso dei modelli, senza calibrazione sulla stazione locale.</div></section>
<section class="card"><h2>Affidabilità Storica Modelli vs IVARES55 (ultimi 30 gg, lead 6–48 h)</h2><div class="tw"><table><thead><tr><th>Modello</th><th>Ore Notturne (22–06)</th><th>MAE Notte (°C)</th><th>Bias Notte</th><th>Peso Temp</th><th>Pioggia Sì/No (T&gt;2.5°C)</th></tr></thead><tbody id="sBody"></tbody></table></div><div class="note">Calibrazione automatica attiva dopo 24 ore notturne verificate. Bias diurno escluso.</div></section>
<section class="card"><div class="tb"><h2 style="margin:0">Archivio Storico Giornaliero — IVARES55 &amp; Raffiche</h2><div class="act"><select id="mFilt" aria-label="Filtra mese"></select><a class="btn" href="storico_giornaliero.csv" download>⬇ CSV Giornaliero</a><a class="btn" href="storico_orario.csv" download>⬇ CSV Orario</a></div></div>
<div class="mg" id="hKpi"></div>
<div class="cp subp" id="p-h"><div class="ch"><h3>Temperature &amp; Precipitazioni Giornaliere (IVARES55)</h3><button type="button" class="fsb" data-p="p-h" data-c="h">⛶ Schermo intero</button></div><div class="cw"><canvas id="cH"></canvas></div></div>
<div class="cp subp" id="p-hw"><div class="ch"><h3>Storico Raffiche di Vento (km/h): Fasce di Intensità (10 m)</h3><button type="button" class="fsb" data-p="p-hw" data-c="hw">⛶ Schermo intero</button></div><div class="zl"><span class="zp"><span class="dot" style="background:#f59e0b"></span><strong>55–80</strong> Vento forte</span><span class="zp"><span class="dot" style="background:#f97316"></span><strong>80–100</strong> Burrasca</span><span class="zp"><span class="dot" style="background:#ef4444"></span><strong>&gt;100</strong> Vento estremo</span></div><div class="cw"><canvas id="cHw"></canvas></div><div class="note">Raffica max stimata a 10 m (modelli) vs raffica max rilevata da IVARES55.</div></div>
<div class="ts"><table><thead><tr><th>Data</th><th>T Min</th><th>T Max</th><th>T Media</th><th>T Min Notte</th><th>Pioggia</th><th>Raffica Stazione</th><th>Raffica 10 m (Modelli)</th><th>Pressione</th><th>Ore</th></tr></thead><tbody id="hBody"></tbody></table></div>
<div class="note">Archivio permanente su SQLite e CSV scaricabili sopra.</div></section>
<footer>Aggiornamento automatico · Open-Meteo Multi-Model &amp; Weather Underground PWS (IVARES55)</footer></div>
<script>
const D=__DATA_JSON__,CH={},mob=innerWidth<=640,$=id=>document.getElementById(id);
$("upd").textContent="Aggiornato: "+D.gen;
D.alerts.forEach(a=>{const d=document.createElement("div");d.className="alert "+a.level;d.textContent=a.text;$("alBox").appendChild(d)});
const L=D.live;
if(L&&L.is_cached)$("lTit").textContent=`Rilevazione Live — Stazione Meteo IVARES55 (Cache ${L.obs_time_local}, WU non raggiungibile)`;
(L?[["Temperatura",L.temp_c!=null?L.temp_c.toFixed(1)+" °C":"n/d"],["Umidità",L.humidity!=null?L.humidity+" %":"n/d"],["Vento / Raffiche (stazione)",(L.wind_kmh??"n/d")+" / "+(L.gust_kmh??"n/d")+" km/h"],["Pioggia 24 h (rolling)",L.precip_total!=null?L.precip_total.toFixed(1)+" mm":"n/d"],["Pressione",L.pressure_hpa!=null?L.pressure_hpa.toFixed(1)+" hPa":"n/d"]]:[["Stazione IVARES55","Offline >3 h o API Key assente"]]).forEach(([k,v])=>$("lKpi").innerHTML+=`<div class="card"><div class="kl">${k}</div><div class="kv">${v}</div></div>`);
const baseOpt=(lim,sc)=>({responsive:true,maintainAspectRatio:false,interaction:{mode:"index",intersect:false},plugins:{legend:{labels:{color:"#cbd5e1",boxWidth:mob?10:12,padding:mob?8:10,font:{size:mob?10:12}}}},scales:{x:{ticks:{color:"#94a3b8",maxTicksLimit:lim,maxRotation:45},grid:{color:"#1e293b"}},...sc}});
const lbl=D.cons.map(h=>h.label_local),cols=["#94a3b8","#a78bfa","#34d399","#fbbf24","#f472b6","#60a5fa"],mk=Object.keys(D.models);
CH.temp=new Chart($("cTemp"),{type:"line",data:{labels:lbl,datasets:[{label:"Consenso Ghiggeri",data:D.cons.map(h=>h.temp_c),borderColor:"#38bdf8",backgroundColor:"#38bdf8",borderWidth:3,pointRadius:0,tension:.25},...mk.map((k,i)=>({label:D.models[k],data:D.cons.map(h=>h.models[k]?h.models[k].temp_c:null),borderColor:cols[i%6],borderWidth:1,borderDash:[4,4],pointRadius:0,tension:.25}))]},options:baseOpt(mob?6:12,{y:{ticks:{color:"#94a3b8"},grid:{color:"#334155"}}})});
CH.wr=new Chart($("cWr"),{data:{labels:lbl,datasets:[{type:"bar",label:"Pioggia (mm/h)",data:D.cons.map(h=>h.precip_mm),backgroundColor:"rgba(56,189,248,.55)",yAxisID:"yR"},{type:"line",label:"Raffiche (km/h)",data:D.cons.map(h=>h.gust_kmh),borderColor:"#ef4444",borderWidth:2,pointRadius:0,yAxisID:"yW"},{type:"line",label:"Vento Medio (km/h)",data:D.cons.map(h=>h.wind_kmh),borderColor:"#f59e0b",borderWidth:1.5,pointRadius:0,yAxisID:"yW"}]},options:baseOpt(mob?6:12,{yW:{position:"left",title:{display:true,text:"km/h",color:"#94a3b8"},ticks:{color:"#94a3b8"},grid:{color:"#334155"}},yR:{position:"right",min:0,title:{display:true,text:"mm/h",color:"#38bdf8"},ticks:{color:"#38bdf8"},grid:{drawOnChartArea:false}}})});
mk.sort((a,b)=>(D.scores.temp_night[b]?.weight??0)-(D.scores.temp_night[a]?.weight??0)).forEach(k=>{const t=D.scores.temp_night[k]||{},r=D.scores.precip_binary[k]||{},n=t.samples||0;$("sBody").innerHTML+=`<tr><td><strong>${D.models[k]}</strong></td><td>${n<24?n+"/24 (calibr.)":n}</td><td>${t.mae!=null?t.mae.toFixed(2):"—"}</td><td>${t.mae!=null?(t.bias>=0?"+":"")+t.bias.toFixed(2)+" °C":"—"}</td><td>${((t.weight||0)*100).toFixed(1)}%</td><td>${r.hit_pct!=null?`${r.hit_pct}% (${r.samples} h)`:"—"}</td></tr>`});
const zPlug={id:"wz",beforeDatasetsDraw(ch){const{ctx,chartArea:a,scales:{y}}=ch;if(!a||!y)return;const zs=[[55,80,"rgba(245,158,11,.12)","rgba(245,158,11,.65)","55 km/h · Vento forte"],[80,100,"rgba(249,115,22,.16)","rgba(249,115,22,.75)","80 km/h · Burrasca"],[100,Math.max(y.max,120),"rgba(239,68,68,.20)","rgba(239,68,68,.85)","100 km/h · Vento estremo"]];ctx.save();ctx.beginPath();ctx.rect(a.left,a.top,a.right-a.left,a.bottom-a.top);ctx.clip();zs.forEach(([mn,mx,fl,ln,tx])=>{const yt=Math.max(a.top,y.getPixelForValue(mx)),yb=Math.min(a.bottom,y.getPixelForValue(mn));if(yb>yt){ctx.fillStyle=fl;ctx.fillRect(a.left,yt,a.right-a.left,yb-yt)}const yl=y.getPixelForValue(mn);if(yl>=a.top&&yl<=a.bottom){ctx.strokeStyle=ln;ctx.lineWidth=1;ctx.setLineDash([5,4]);ctx.beginPath();ctx.moveTo(a.left,yl);ctx.lineTo(a.right,yl);ctx.stroke();ctx.setLineDash([]);ctx.fillStyle=ln;ctx.font="600 10px sans-serif";ctx.fillText(tx,a.left+6,yl-4)}});ctx.restore()}};
const gB=v=>v==null?"—":`<span class="bd ${v>=100?"bdg":v>=80?"bo":v>=55?"bw":"bk"}">${v.toFixed(1)} km/h</span>`;
const sC=v=>v==null?"rgba(148,163,184,.3)":v>=100?"rgba(239,68,68,.85)":v>=80?"rgba(249,115,22,.85)":v>=55?"rgba(245,158,11,.82)":"rgba(56,189,248,.65)";
const fV=(v,u)=>v!=null?v.toFixed(1)+" "+u:"—",allH=D.hist||[],mf=$("mFilt");
mf.innerHTML=`<option value="ALL">Tutti i giorni (${allH.length})</option>`+[...new Set(allH.map(d=>d.day_local.slice(0,7)))].map(m=>`<option value="${m}">${m}</option>`).join("");
function renH(sel){
  const rows=sel==="ALL"?allH:allH.filter(d=>d.day_local.startsWith(sel));
  const tmn=rows.map(r=>r.temp_min).filter(v=>v!=null),tmx=rows.map(r=>r.temp_max).filter(v=>v!=null);
  const rt=rows.reduce((a,r)=>a+(r.precip_sum_mm||0),0),cg=rows.map(r=>r.gust_max_kmh).filter(v=>v!=null),sg=rows.map(r=>r.synoptic_gust_max_kmh).filter(v=>v!=null);
  $("hKpi").innerHTML=[["Giorni",rows.length],["T Min / Max",(tmn.length?Math.min(...tmn).toFixed(1):"—")+" / "+(tmx.length?Math.max(...tmx).toFixed(1):"—")+" °C"],["Pioggia Tot.",rt.toFixed(1)+" mm"],["Raffica Stazione",cg.length?Math.max(...cg).toFixed(1)+" km/h":"—"],["Raffica 10 m",sg.length?Math.max(...sg).toFixed(1)+" km/h":"—"],["Giorni ≥80",rows.filter(r=>r.synoptic_gust_max_kmh>=80).length]].map(([k,v])=>`<div class="mk"><div class="kl">${k}</div><div class="kv">${v}</div></div>`).join("");
  $("hBody").innerHTML=rows.length?rows.map(d=>`<tr><td><strong>${d.day_local}</strong></td><td>${fV(d.temp_min,"°C")}</td><td>${fV(d.temp_max,"°C")}</td><td>${fV(d.temp_avg,"°C")}</td><td>${fV(d.temp_night_min,"°C")}</td><td>${fV(d.precip_sum_mm,"mm")}</td><td>${fV(d.gust_max_kmh,"km/h")}</td><td>${gB(d.synoptic_gust_max_kmh)}</td><td>${fV(d.pressure_avg_hpa,"hPa")}</td><td>${d.hours_count}/24</td></tr>`).join(""):`<tr><td colspan="10" style="color:#94a3b8">Nessun dato.</td></tr>`;
  const ch=[...rows].reverse().slice(-90),hl=ch.map(d=>d.day_local.slice(5)),sv=ch.map(d=>d.synoptic_gust_max_kmh);
  if(CH.h)CH.h.destroy();
  CH.h=new Chart($("cH"),{data:{labels:hl,datasets:[{type:"bar",label:"Pioggia (mm)",data:ch.map(d=>d.precip_sum_mm),backgroundColor:"rgba(56,189,248,.45)",yAxisID:"yR"},{type:"line",label:"T Max (°C)",data:ch.map(d=>d.temp_max),borderColor:"#f59e0b",borderWidth:2,pointRadius:2,tension:.2,yAxisID:"yT"},{type:"line",label:"T Min (°C)",data:ch.map(d=>d.temp_min),borderColor:"#38bdf8",borderWidth:2,pointRadius:2,tension:.2,yAxisID:"yT"}]},options:baseOpt(mob?7:15,{yT:{position:"left",title:{display:true,text:"°C",color:"#94a3b8"},ticks:{color:"#94a3b8"},grid:{color:"#334155"}},yR:{position:"right",min:0,title:{display:true,text:"mm/g",color:"#38bdf8"},ticks:{color:"#38bdf8"},grid:{drawOnChartArea:false}}})});
  if(CH.hw)CH.hw.destroy();
  CH.hw=new Chart($("cHw"),{data:{labels:hl,datasets:[{type:"bar",label:"Raffica Max 10 m (Modelli)",data:sv,backgroundColor:sv.map(sC),borderRadius:4,order:2},{type:"line",label:"Raffica Max Stazione (IVARES55)",data:ch.map(d=>d.gust_max_kmh),borderColor:"#e2e8f0",backgroundColor:"#e2e8f0",borderWidth:2,pointRadius:3,tension:.2,order:1}]},options:baseOpt(mob?7:15,{y:{min:0,suggestedMax:115,title:{display:true,text:"km/h",color:"#94a3b8"},ticks:{color:"#94a3b8",stepSize:20},grid:{color:"#334155"}}}),plugins:[zPlug]});
}
mf.addEventListener("change",e=>renH(e.target.value));renH("ALL");
let aP=null,aK=null;
function rsz(k,fs){const c=CH[k];if(!c)return;if(typeof fs==="boolean"&&c.options.scales?.x?.ticks)c.options.scales.x.ticks.maxTicksLimit=fs?14:(innerWidth<=640?6:12);requestAnimationFrame(()=>c.resize());setTimeout(()=>c.resize(),180)}
async function enterFs(p,b,k){if(aP&&aP!==p)await exitFs();p.classList.add("fs");document.body.classList.add("ns");b.textContent="✕ Chiudi";aP=p;aK=k;try{if(p.requestFullscreen)await p.requestFullscreen();else if(p.webkitRequestFullscreen)p.webkitRequestFullscreen();if(innerWidth<=900&&screen.orientation?.lock)await screen.orientation.lock("landscape")}catch(_){}rsz(k,true)}
async function exitFs(){if(!aP)return;const p=aP,k=aK,b=p.querySelector(".fsb");p.classList.remove("fs");document.body.classList.remove("ns");if(b)b.textContent="⛶ Schermo intero";aP=aK=null;try{if(screen.orientation?.unlock)screen.orientation.unlock();if(document.fullscreenElement)await document.exitFullscreen();else if(document.webkitFullscreenElement&&document.webkitExitFullscreen)document.webkitExitFullscreen()}catch(_){}rsz(k,false)}
document.querySelectorAll(".fsb").forEach(b=>b.addEventListener("click",()=>{const p=$(b.dataset.p);aP===p?exitFs():enterFs(p,b,b.dataset.c)}));
["fullscreenchange","webkitfullscreenchange"].forEach(ev=>document.addEventListener(ev,()=>{if(!(document.fullscreenElement||document.webkitFullscreenElement)&&aP)exitFs();else if(aK)rsz(aK,true)}));
document.addEventListener("keydown",e=>{if(e.key==="Escape"&&aP)exitFs()});
addEventListener("orientationchange",()=>Object.keys(CH).forEach(k=>rsz(k,aK===k)));
</script></body></html>"""

def main():
    DATA_DIR.mkdir(exist_ok=True); DOCS_DIR.mkdir(exist_ok=True)
    c = sqlite3.connect(DB_PATH); init_db(c)
    c.execute("DELETE FROM forecasts WHERE target_utc<?", ((datetime.now(timezone.utc) - timedelta(days=90)).strftime(ISO),)); c.commit()
    n_obs, live = ingest_wu_7day(c), fetch_wu_current(c)
    latest, meta = fetch_open_meteo(c)
    hist = update_archive(c); export_csv(c, hist)
    scores = compute_scores(c); cons = build_consensus(latest, scores)
    pl = {"gen": datetime.now(TZ).strftime("%d/%m/%Y %H:%M %Z"), "live": live, "obs_n": n_obs, "models": MODELS, "meta": meta, "scores": scores, "cons": cons, "alerts": compute_alerts(cons, live, meta), "hist": hist}
    HTML_PATH.write_text(HTML.replace("__DATA_JSON__", json.dumps(pl, ensure_ascii=False)), encoding="utf-8")
    c.close()
    print(f"[OK] Live:{len(meta['live'])} Cache:{len(meta['cached'])} Miss:{len(meta['miss'])} PWS:{n_obs} Giorni:{len(hist)}")

if __name__ == "__main__":
    main()
