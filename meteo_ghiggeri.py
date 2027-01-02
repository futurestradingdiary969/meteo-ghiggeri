#!/usr/bin/env python3
"""
Agente Meteo Multi-Fonte per Località Ghiggè 55 (Varese Ligure, SP — 785 m)
Rev. 3.3 (Storico Raffiche + Zone di Allarme + Resilienza Live IVARES55):
- Nuovo grafico dedicato "Storico Raffiche di Vento" nella sezione Archivio con 3 zone di allarme
  (55–80 km/h Gialla lavori/tetto, 80–100 km/h Arancione bordi/colmo, >100 km/h Rossa pericolo manto)
- Doppia serie storica: Raffica Max Sinottica 10 m (modelli, permanente in daily_archive) + Raffica Max Cortile (IVARES55)
- Migrazione automatica SQLite (aggiunta colonna synoptic_gust_max_kmh senza perdita dati)
- Retry + fallback cache SQLite (< 3 h) anche per il riquadro Live IVARES55
- Pausa + retry/backoff Open-Meteo + fallback SQLite + fix pioggia rolling 24 h
"""

import csv
import json
import os
import sqlite3
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import requests

# --- CONFIGURAZIONE GHIGGÈ 55 ---
LAT = 44.386
LON = 9.510
ELEVATION_M = 785
PWS_STATION_ID = "IVARES55"
WU_API_KEY = os.getenv("WU_API_KEY", "").strip()
LOCAL_TZ = ZoneInfo("Europe/Rome")

DATA_DIR = Path("data")
DOCS_DIR = Path("docs")
DB_PATH = DATA_DIR / "ghiggeri_meteo.db"
HTML_PATH = DOCS_DIR / "index.html"
DAILY_CSV_PATH = DOCS_DIR / "storico_giornaliero.csv"
HOURLY_CSV_PATH = DOCS_DIR / "storico_orario.csv"

MODELS = {
    "italia_meteo_arpae_icon_2i": "ItaliaMeteo ICON-2I (2 km)",
    "icon_eu": "DWD ICON-EU (7 km)",
    "ecmwf_ifs025": "ECMWF IFS (Globale)",
    "ecmwf_aifs025_single": "ECMWF AIFS (AI)",
    "meteofrance_arpege_europe": "Météo-France ARPEGE",
    "gfs_seamless": "NOAA GFS",
}

PRIOR_WEIGHTS = {
    "italia_meteo_arpae_icon_2i": 0.25,
    "icon_eu": 0.20,
    "ecmwf_ifs025": 0.20,
    "ecmwf_aifs025_single": 0.15,
    "meteofrance_arpege_europe": 0.12,
    "gfs_seamless": 0.08,
}

NIGHT_HOURS_LOCAL = {22, 23, 0, 1, 2, 3, 4, 5}
EVAL_WINDOW_DAYS = 30
FORECAST_RETENTION_DAYS = 90
FALLBACK_MAX_AGE_HOURS = 18
LIVE_CACHE_MAX_AGE_HOURS = 3
MIN_LEAD_H = 6
MAX_LEAD_H = 48
MIN_NIGHT_SAMPLES = 24
RAIN_THRESHOLD_MM = 0.4
SNOW_SAFE_TEMP_C = 2.5

# Soglie di allarme raffiche (km/h a 10 m / piano tetto — Ghiggè 55, NTC 2018 Zona 7)
GUST_WARN_KMH = 55.0
GUST_ALERT_KMH = 80.0
GUST_DANGER_KMH = 100.0

HTTP_HEADERS = {"User-Agent": "meteo-ghiggeri/3.3 (non-commercial personal weather dashboard)"}


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS observations (
            ts_utc TEXT PRIMARY KEY,
            temp_c REAL,
            humidity REAL,
            wind_kmh REAL,
            gust_kmh REAL,
            wind_dir REAL,
            precip_mm REAL,
            pressure_hpa REAL,
            qc_status INTEGER
        );

        CREATE TABLE IF NOT EXISTS daily_archive (
            day_local TEXT PRIMARY KEY,
            hours_count INTEGER NOT NULL,
            temp_min REAL,
            temp_max REAL,
            temp_avg REAL,
            temp_night_min REAL,
            humidity_avg REAL,
            precip_sum_mm REAL,
            wind_avg_kmh REAL,
            gust_max_kmh REAL,
            synoptic_gust_max_kmh REAL,
            pressure_avg_hpa REAL
        );

        CREATE TABLE IF NOT EXISTS forecasts (
            model TEXT NOT NULL,
            issued_utc TEXT NOT NULL,
            target_utc TEXT NOT NULL,
            lead_hours INTEGER NOT NULL,
            temp_c REAL,
            wind_kmh REAL,
            gust_kmh REAL,
            precip_mm REAL,
            PRIMARY KEY (model, issued_utc, target_utc)
        );

        CREATE INDEX IF NOT EXISTS idx_fc_target ON forecasts(target_utc);
        CREATE INDEX IF NOT EXISTS idx_fc_model_lead ON forecasts(model, lead_hours);

        CREATE TABLE IF NOT EXISTS model_scores (
            computed_utc TEXT NOT NULL,
            model TEXT NOT NULL,
            metric_group TEXT NOT NULL,
            samples INTEGER NOT NULL,
            mae REAL,
            bias REAL,
            hit_pct REAL,
            weight REAL NOT NULL,
            PRIMARY KEY (model, metric_group)
        );
        """
    )
    # Migrazione automatica sicura per database creati con v3.0-v3.2
    cols = {r[1] for r in conn.execute("PRAGMA table_info(daily_archive)").fetchall()}
    if "synoptic_gust_max_kmh" not in cols:
        conn.execute("ALTER TABLE daily_archive ADD COLUMN synoptic_gust_max_kmh REAL")
    conn.commit()


def prune_old_forecasts(conn: sqlite3.Connection) -> None:
    cutoff = (datetime.now(timezone.utc) - timedelta(days=FORECAST_RETENTION_DAYS)).strftime(
        "%Y-%m-%dT%H:00Z"
    )
    conn.execute("DELETE FROM forecasts WHERE target_utc < ?", (cutoff,))
    conn.commit()


def fetch_wu_current(conn: sqlite3.Connection) -> dict | None:
    """Acquisisce il live IVARES55 con 2 tentativi; se temporaneamente offline usa cache SQLite < 3 h."""
    if not WU_API_KEY:
        print("[WARN] WU_API_KEY non impostata: salto acquisizione live IVARES55.")
        return None
    url = "https://api.weather.com/v2/pws/observations/current"
    params = {
        "stationId": PWS_STATION_ID,
        "format": "json",
        "units": "m",
        "numericPrecision": "decimal",
        "apiKey": WU_API_KEY,
    }
    for attempt in range(2):
        try:
            r = requests.get(url, params=params, headers=HTTP_HEADERS, timeout=20)
            if r.status_code == 204:
                print(f"[WARN] Weather Underground live tentativo {attempt + 1}/2: HTTP 204 (nessun dato recente).")
                if attempt == 0:
                    time.sleep(2.0)
                continue
            r.raise_for_status()
            obs_list = r.json().get("observations", [])
            if obs_list:
                o = obs_list[0]
                m = o.get("metric", {})
                return {
                    "obs_time_local": o.get("obsTimeLocal"),
                    "temp_c": m.get("temp"),
                    "humidity": o.get("humidity"),
                    "wind_kmh": m.get("windSpeed"),
                    "gust_kmh": m.get("windGust"),
                    "precip_rate": m.get("precipRate"),
                    "precip_total": m.get("precipTotal"),
                    "pressure_hpa": m.get("pressure"),
                    "qc_status": o.get("qcStatus", -1),
                    "is_cached": False,
                }
        except Exception as exc:
            print(f"[WARN] Weather Underground live tentativo {attempt + 1}/2 fallito: {exc}")
            if attempt == 0:
                time.sleep(2.0)

    # Fallback all'ultima ora valida salvata in observations (< 3 h)
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=LIVE_CACHE_MAX_AGE_HOURS)).strftime(
        "%Y-%m-%dT%H:00Z"
    )
    row = conn.execute(
        """
        SELECT ts_utc, temp_c, humidity, wind_kmh, gust_kmh, pressure_hpa, qc_status
        FROM observations
        WHERE ts_utc >= ?
        ORDER BY ts_utc DESC
        LIMIT 1
        """,
        (cutoff,),
    ).fetchone()
    if row:
        dt_loc = datetime.strptime(row[0], "%Y-%m-%dT%H:00Z").replace(
            tzinfo=timezone.utc
        ).astimezone(LOCAL_TZ)
        print(f"[INFO] Live IVARES55 non raggiungibile: uso ultima ora in archivio ({dt_loc.strftime('%H:%M')}).")
        return {
            "obs_time_local": dt_loc.strftime("%Y-%m-%d %H:%M"),
            "temp_c": row[1],
            "humidity": row[2],
            "wind_kmh": row[3],
            "gust_kmh": row[4],
            "precip_rate": None,
            "precip_total": None,
            "pressure_hpa": row[5],
            "qc_status": row[6],
            "is_cached": True,
        }
    return None


def ingest_wu_hourly_7day(conn: sqlite3.Connection) -> int:
    if not WU_API_KEY:
        return 0
    url = "https://api.weather.com/v2/pws/observations/hourly/7day"
    params = {
        "stationId": PWS_STATION_ID,
        "format": "json",
        "units": "m",
        "numericPrecision": "decimal",
        "apiKey": WU_API_KEY,
    }
    try:
        r = requests.get(url, params=params, headers=HTTP_HEADERS, timeout=25)
        if r.status_code == 204:
            print("[WARN] Weather Underground 7day hourly: HTTP 204.")
            return 0
        r.raise_for_status()
        obs_list = r.json().get("observations", [])
    except Exception as exc:
        print(f"[ERR] Weather Underground 7day hourly fallita: {exc}")
        return 0

    obs_list.sort(key=lambda x: x.get("epoch") or 0)
    rows = []
    prev_total = None

    for o in obs_list:
        qc = o.get("qcStatus", -1)
        if qc == 0:
            continue
        epoch = o.get("epoch")
        if not epoch:
            continue
        dt_utc = datetime.fromtimestamp(epoch, tz=timezone.utc).replace(
            minute=0, second=0, microsecond=0
        )
        ts_utc = dt_utc.strftime("%Y-%m-%dT%H:00Z")
        m = o.get("metric", {})
        temp_c = m.get("tempAvg")
        if temp_c is not None and not (-35.0 <= temp_c <= 50.0):
            continue

        p_tot = m.get("precipTotal")
        precip_mm = None
        if p_tot is not None:
            if prev_total is not None:
                precip_mm = round(max(0.0, p_tot - prev_total), 2)
            elif p_tot == 0:
                precip_mm = 0.0
            prev_total = p_tot

        rows.append(
            (
                ts_utc,
                temp_c,
                o.get("humidityAvg"),
                m.get("windspeedAvg"),
                m.get("windgustHigh"),
                o.get("winddirAvg"),
                precip_mm,
                m.get("pressureMax"),
                qc,
            )
        )

    conn.executemany(
        """
        INSERT INTO observations
        (ts_utc, temp_c, humidity, wind_kmh, gust_kmh, wind_dir, precip_mm, pressure_hpa, qc_status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(ts_utc) DO UPDATE SET
            temp_c = excluded.temp_c,
            humidity = excluded.humidity,
            wind_kmh = excluded.wind_kmh,
            gust_kmh = excluded.gust_kmh,
            wind_dir = excluded.wind_dir,
            precip_mm = COALESCE(excluded.precip_mm, observations.precip_mm),
            pressure_hpa = excluded.pressure_hpa,
            qc_status = excluded.qc_status
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def compute_daily_synoptic_gusts(conn: sqlite3.Connection) -> dict[str, float]:
    """
    Calcola la raffica massima sinottica giornaliera (10 m, consenso modelli)
    per tutte le ore trascorse fino ad adesso (target_utc <= now_utc),
    usando per ogni modello e ora il run più vicino all'evento (min lead_hours).
    """
    now_iso = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0).strftime(
        "%Y-%m-%dT%H:00Z"
    )
    cur = conn.execute(
        """
        SELECT f.target_utc, f.model, f.gust_kmh
        FROM forecasts f
        INNER JOIN (
            SELECT model, target_utc, MIN(lead_hours) AS min_lead
            FROM forecasts
            WHERE target_utc <= ? AND gust_kmh IS NOT NULL
            GROUP BY model, target_utc
        ) best
          ON f.model = best.model
         AND f.target_utc = best.target_utc
         AND f.lead_hours = best.min_lead
        WHERE f.gust_kmh IS NOT NULL
        """,
        (now_iso,),
    )
    by_ts = defaultdict(dict)
    for ts_utc, model_slug, gust_val in cur.fetchall():
        by_ts[ts_utc][model_slug] = gust_val

    daily_max = {}
    for ts_utc, m_vals in by_ts.items():
        num, den = 0.0, 0.0
        for m, g in m_vals.items():
            w = PRIOR_WEIGHTS.get(m, 0.05)
            num += w * g
            den += w
        if den <= 0:
            continue
        cons_gust = round(num / den, 1)
        dt_loc = datetime.strptime(ts_utc, "%Y-%m-%dT%H:00Z").replace(
            tzinfo=timezone.utc
        ).astimezone(LOCAL_TZ)
        day_str = dt_loc.strftime("%Y-%m-%d")
        if day_str not in daily_max or cons_gust > daily_max[day_str]:
            daily_max[day_str] = cons_gust

    return daily_max


def update_daily_archive(conn: sqlite3.Connection) -> list[dict]:
    synoptic_daily = compute_daily_synoptic_gusts(conn)

    cur = conn.execute(
        """
        SELECT ts_utc, temp_c, humidity, wind_kmh, gust_kmh, precip_mm, pressure_hpa
        FROM observations
        ORDER BY ts_utc ASC
        """
    )
    by_day = defaultdict(list)
    for row in cur.fetchall():
        ts_utc = row[0]
        dt_loc = datetime.strptime(ts_utc, "%Y-%m-%dT%H:00Z").replace(
            tzinfo=timezone.utc
        ).astimezone(LOCAL_TZ)
        by_day[dt_loc.strftime("%Y-%m-%d")].append((dt_loc.hour, row))

    db_rows = []
    for day_str in sorted(by_day.keys()):
        items = by_day[day_str]
        temps = [r[1] for _, r in items if r[1] is not None]
        night_temps = [r[1] for hr, r in items if r[1] is not None and hr in NIGHT_HOURS_LOCAL]
        hums = [r[2] for _, r in items if r[2] is not None]
        winds = [r[3] for _, r in items if r[3] is not None]
        gusts = [r[4] for _, r in items if r[4] is not None]
        precs = [r[5] for _, r in items if r[5] is not None]
        press = [r[6] for _, r in items if r[6] is not None]

        db_rows.append(
            (
                day_str,
                len(items),
                round(min(temps), 1) if temps else None,
                round(max(temps), 1) if temps else None,
                round(sum(temps) / len(temps), 1) if temps else None,
                round(min(night_temps), 1) if night_temps else None,
                round(sum(hums) / len(hums), 0) if hums else None,
                round(sum(precs), 1) if precs else 0.0,
                round(sum(winds) / len(winds), 1) if winds else None,
                round(max(gusts), 1) if gusts else None,
                synoptic_daily.get(day_str),
                round(sum(press) / len(press), 1) if press else None,
            )
        )

    if db_rows:
        conn.executemany(
            """
            INSERT INTO daily_archive
            (day_local, hours_count, temp_min, temp_max, temp_avg, temp_night_min,
             humidity_avg, precip_sum_mm, wind_avg_kmh, gust_max_kmh, synoptic_gust_max_kmh, pressure_avg_hpa)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(day_local) DO UPDATE SET
                hours_count = excluded.hours_count,
                temp_min = excluded.temp_min,
                temp_max = excluded.temp_max,
                temp_avg = excluded.temp_avg,
                temp_night_min = excluded.temp_night_min,
                humidity_avg = excluded.humidity_avg,
                precip_sum_mm = excluded.precip_sum_mm,
                wind_avg_kmh = excluded.wind_avg_kmh,
                gust_max_kmh = excluded.gust_max_kmh,
                synoptic_gust_max_kmh = COALESCE(excluded.synoptic_gust_max_kmh, daily_archive.synoptic_gust_max_kmh),
                pressure_avg_hpa = excluded.pressure_avg_hpa
            """,
            db_rows,
        )
        conn.commit()

    cur_out = conn.execute(
        """
        SELECT day_local, hours_count, temp_min, temp_max, temp_avg, temp_night_min,
               humidity_avg, precip_sum_mm, wind_avg_kmh, gust_max_kmh, synoptic_gust_max_kmh, pressure_avg_hpa
        FROM daily_archive
        ORDER BY day_local DESC
        """
    )
    cols = [d[0] for d in cur_out.description]
    return [dict(zip(cols, r)) for r in cur_out.fetchall()]


def export_csv_archives(conn: sqlite3.Connection, daily_history: list[dict]) -> None:
    with DAILY_CSV_PATH.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "data",
                "ore_rilevate",
                "temp_min_c",
                "temp_max_c",
                "temp_media_c",
                "temp_notte_min_c",
                "umidita_media_pct",
                "pioggia_tot_mm",
                "vento_medio_kmh",
                "raffica_cortile_max_kmh",
                "raffica_sinottica_max_kmh",
                "pressione_media_hpa",
            ]
        )
        for d in daily_history:
            w.writerow(
                [
                    d["day_local"],
                    d["hours_count"],
                    d["temp_min"],
                    d["temp_max"],
                    d["temp_avg"],
                    d["temp_night_min"],
                    d["humidity_avg"],
                    d["precip_sum_mm"],
                    d["wind_avg_kmh"],
                    d["gust_max_kmh"],
                    d["synoptic_gust_max_kmh"],
                    d["pressure_avg_hpa"],
                ]
            )

    cur = conn.execute(
        """
        SELECT ts_utc, temp_c, humidity, precip_mm, wind_kmh, gust_kmh, wind_dir, pressure_hpa, qc_status
        FROM observations
        ORDER BY ts_utc DESC
        """
    )
    with HOURLY_CSV_PATH.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "ts_utc",
                "ora_locale",
                "temp_c",
                "umidita_pct",
                "pioggia_mm",
                "vento_kmh",
                "raffica_kmh",
                "direzione_vento",
                "pressione_hpa",
                "qc_status",
            ]
        )
        for r in cur.fetchall():
            dt_loc = datetime.strptime(r[0], "%Y-%m-%dT%H:00Z").replace(
                tzinfo=timezone.utc
            ).astimezone(LOCAL_TZ)
            w.writerow([r[0], dt_loc.strftime("%Y-%m-%d %H:%M"), *r[1:]])


def load_cached_model_from_db(
    conn: sqlite3.Connection, model_slug: str, now_utc: datetime
) -> tuple[dict, str | None]:
    min_issued = (now_utc - timedelta(hours=FALLBACK_MAX_AGE_HOURS)).strftime("%Y-%m-%dT%H:00Z")
    now_iso = now_utc.strftime("%Y-%m-%dT%H:00Z")
    row = conn.execute(
        """
        SELECT MAX(issued_utc) FROM forecasts
        WHERE model = ? AND issued_utc >= ?
        """,
        (model_slug, min_issued),
    ).fetchone()
    last_issued = row[0] if row and row[0] else None
    if not last_issued:
        return {}, None

    cur = conn.execute(
        """
        SELECT target_utc, temp_c, precip_mm, wind_kmh, gust_kmh
        FROM forecasts
        WHERE model = ? AND issued_utc = ? AND target_utc >= ?
        ORDER BY target_utc ASC
        """,
        (model_slug, last_issued, now_iso),
    )
    series = {}
    for ts, t_v, p_v, w_v, g_v in cur.fetchall():
        series[ts] = {
            "temp_c": t_v,
            "precip_mm": p_v,
            "wind_kmh": w_v,
            "gust_kmh": g_v,
        }
    return series, last_issued


def fetch_open_meteo_models(conn: sqlite3.Connection) -> tuple[dict, dict]:
    now_utc = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    issued_utc = now_utc.strftime("%Y-%m-%dT%H:00Z")
    latest_by_model = {}
    meta = {"live_models": [], "cached_models": {}, "missing_models": []}

    model_list = list(MODELS.keys())
    for idx, model_slug in enumerate(model_list):
        if idx > 0:
            time.sleep(1.5)

        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": LAT,
            "longitude": LON,
            "elevation": ELEVATION_M,
            "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_gusts_10m",
            "models": model_slug,
            "forecast_days": 4,
            "timezone": "GMT",
            "wind_speed_unit": "kmh",
        }
        payload = None
        last_err = None
        for attempt in range(3):
            try:
                r = requests.get(url, params=params, headers=HTTP_HEADERS, timeout=25)
                if r.status_code in (429, 500, 502, 503, 504):
                    last_err = f"HTTP {r.status_code}: {r.text[:160]}"
                    wait_s = 2.5 * (attempt + 1)
                    print(f"[WARN] Open-Meteo {model_slug} tentativo {attempt + 1}/3 -> {last_err}; attendo {wait_s}s")
                    time.sleep(wait_s)
                    continue
                r.raise_for_status()
                payload = r.json()
                break
            except Exception as exc:
                last_err = str(exc)
                wait_s = 2.5 * (attempt + 1)
                print(f"[WARN] Open-Meteo {model_slug} tentativo {attempt + 1}/3 -> {last_err}; attendo {wait_s}s")
                time.sleep(wait_s)

        if payload is None:
            print(f"[ERR] Open-Meteo {model_slug} fallito dopo 3 tentativi ({last_err}). Tento fallback SQLite.")
            cached_series, cached_issued = load_cached_model_from_db(conn, model_slug, now_utc)
            if cached_series:
                latest_by_model[model_slug] = cached_series
                meta["cached_models"][model_slug] = cached_issued
                print(f"[INFO] Fallback attivo per {model_slug} (run emesso {cached_issued}).")
            else:
                meta["missing_models"].append(model_slug)
            continue

        hourly = payload.get("hourly", {})
        times = hourly.get("time", [])
        temps = hourly.get("temperature_2m", [])
        precs = hourly.get("precipitation", [])
        winds = hourly.get("wind_speed_10m", [])
        gusts = hourly.get("wind_gusts_10m", [])

        db_rows = []
        model_series = {}
        for i, t_str in enumerate(times):
            dt_t = datetime.strptime(t_str, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
            lead_h = int((dt_t - now_utc).total_seconds() // 3600)
            if lead_h < 0:
                continue
            target_iso = dt_t.strftime("%Y-%m-%dT%H:00Z")
            t_val = temps[i] if i < len(temps) else None
            p_val = precs[i] if i < len(precs) else None
            w_val = winds[i] if i < len(winds) else None
            g_val = gusts[i] if i < len(gusts) else None

            if all(v is None for v in (t_val, p_val, w_val, g_val)):
                continue

            model_series[target_iso] = {
                "temp_c": t_val,
                "precip_mm": p_val,
                "wind_kmh": w_val,
                "gust_kmh": g_val,
            }
            if lead_h <= 72:
                db_rows.append(
                    (model_slug, issued_utc, target_iso, lead_h, t_val, w_val, g_val, p_val)
                )

        if db_rows:
            conn.executemany(
                """
                INSERT OR REPLACE INTO forecasts
                (model, issued_utc, target_utc, lead_hours, temp_c, wind_kmh, gust_kmh, precip_mm)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                db_rows,
            )
            latest_by_model[model_slug] = model_series
            meta["live_models"].append(model_slug)
        else:
            cached_series, cached_issued = load_cached_model_from_db(conn, model_slug, now_utc)
            if cached_series:
                latest_by_model[model_slug] = cached_series
                meta["cached_models"][model_slug] = cached_issued
            else:
                meta["missing_models"].append(model_slug)

    conn.commit()
    return latest_by_model, meta


def compute_model_scores(conn: sqlite3.Connection) -> dict:
    cutoff = (datetime.now(timezone.utc) - timedelta(days=EVAL_WINDOW_DAYS)).strftime(
        "%Y-%m-%dT%H:00Z"
    )
    computed_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    temp_stats = {}
    rain_stats = {}

    for model_slug in MODELS:
        cur = conn.execute(
            """
            SELECT f.target_utc, f.temp_c, o.temp_c, f.precip_mm, o.precip_mm
            FROM forecasts f
            JOIN observations o ON o.ts_utc = f.target_utc
            WHERE f.model = ?
              AND f.target_utc >= ?
              AND f.lead_hours BETWEEN ? AND ?
            """,
            (model_slug, cutoff, MIN_LEAD_H, MAX_LEAD_H),
        )
        night_diffs = []
        rain_hits = 0
        rain_n = 0

        for ts_utc, f_t, o_t, f_p, o_p in cur.fetchall():
            dt_loc = datetime.strptime(ts_utc, "%Y-%m-%dT%H:00Z").replace(
                tzinfo=timezone.utc
            ).astimezone(LOCAL_TZ)

            if f_t is not None and o_t is not None and dt_loc.hour in NIGHT_HOURS_LOCAL:
                night_diffs.append(f_t - o_t)

            if (
                f_p is not None
                and o_p is not None
                and o_t is not None
                and o_t > SNOW_SAFE_TEMP_C
            ):
                rain_n += 1
                if (f_p >= RAIN_THRESHOLD_MM) == (o_p >= RAIN_THRESHOLD_MM):
                    rain_hits += 1

        n_t = len(night_diffs)
        mae_t = (sum(abs(d) for d in night_diffs) / n_t) if n_t > 0 else None
        bias_t = (sum(night_diffs) / n_t) if n_t > 0 else 0.0
        temp_stats[model_slug] = {"samples": n_t, "mae": mae_t, "bias": bias_t}

        hit_pct = round(100.0 * rain_hits / rain_n, 1) if rain_n > 0 else None
        rain_stats[model_slug] = {"samples": rain_n, "hit_pct": hit_pct}

    calibrated = [
        m for m, s in temp_stats.items()
        if s["samples"] >= MIN_NIGHT_SAMPLES and s["mae"] is not None
    ]
    if len(calibrated) >= 2:
        inv_sq = {m: 1.0 / (max(temp_stats[m]["mae"], 0.35) ** 2) for m in calibrated}
        tot = sum(inv_sq.values())
        for m in MODELS:
            temp_stats[m]["weight"] = round((inv_sq[m] / tot) if m in inv_sq else 0.0, 4)
    else:
        for m in MODELS:
            temp_stats[m]["weight"] = PRIOR_WEIGHTS[m]

    for m in MODELS:
        st_t = temp_stats[m]
        st_r = rain_stats[m]
        conn.execute(
            """
            INSERT OR REPLACE INTO model_scores
            (computed_utc, model, metric_group, samples, mae, bias, hit_pct, weight)
            VALUES (?, ?, 'temp_night', ?, ?, ?, NULL, ?)
            """,
            (computed_utc, m, st_t["samples"], st_t["mae"], st_t["bias"], st_t["weight"]),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO model_scores
            (computed_utc, model, metric_group, samples, mae, bias, hit_pct, weight)
            VALUES (?, ?, 'precip_binary', ?, NULL, NULL, ?, ?)
            """,
            (computed_utc, m, st_r["samples"], st_r["hit_pct"], PRIOR_WEIGHTS[m]),
        )

    conn.commit()
    return {"temp_night": temp_stats, "precip_binary": rain_stats}


def build_consensus(latest_by_model: dict, scores: dict, horizon_hours: int = 72) -> list[dict]:
    all_ts = sorted({ts for series in latest_by_model.values() for ts in series})[:horizon_hours]
    consensus = []

    for ts in all_ts:
        dt_local = datetime.strptime(ts, "%Y-%m-%dT%H:00Z").replace(
            tzinfo=timezone.utc
        ).astimezone(LOCAL_TZ)
        entry = {
            "ts_utc": ts,
            "label_local": dt_local.strftime("%d/%m %H:%M"),
            "models": {},
        }
        for var in ("temp_c", "wind_kmh", "gust_kmh", "precip_mm"):
            num, den = 0.0, 0.0
            vals = []
            for m, series in latest_by_model.items():
                val = series.get(ts, {}).get(var)
                if val is None:
                    continue
                entry["models"].setdefault(m, {})[var] = round(val, 1)
                if var == "temp_c":
                    w = scores["temp_night"].get(m, {}).get("weight", PRIOR_WEIGHTS[m])
                    w = w if w > 0 else 0.02
                else:
                    w = PRIOR_WEIGHTS[m]
                num += w * val
                den += w
                vals.append(val)

            entry[var] = round(num / den, 1) if den > 0 else None
            entry[f"{var}_spread"] = (
                round(max(vals) - min(vals), 1) if len(vals) >= 2 else 0.0
            )
        consensus.append(entry)
    return consensus


def compute_alerts(consensus: list[dict], live: dict | None, forecast_meta: dict) -> list[dict]:
    alerts = []

    cached = forecast_meta.get("cached_models", {})
    missing = forecast_meta.get("missing_models", [])
    if not consensus:
        alerts.append({
            "level": "danger",
            "text": "Previsioni Open-Meteo non disponibili in questo aggiornamento (rate-limit/errore di rete e nessun fallback recente in archivio). Verificare AllertaLiguria Zona C.",
        })
        return alerts

    if cached or missing:
        n_fb = len(cached)
        n_miss = len(missing)
        oldest_iso = min(cached.values()) if cached else None
        extra = ""
        if oldest_iso:
            dt_old = datetime.strptime(oldest_iso, "%Y-%m-%dT%H:00Z").replace(
                tzinfo=timezone.utc
            ).astimezone(LOCAL_TZ)
            extra = f" (run archivio del {dt_old.strftime('%d/%m %H:%M')})"
        alerts.append({
            "level": "warn",
            "text": f"Aggiornamento Open-Meteo parziale: {n_fb} modelli da cache SQLite{extra}, {n_miss} non disponibili; grafici e alert restano validi.",
        })

    next_72 = consensus[:72]
    temp_pts = [(h["temp_c"], h["label_local"]) for h in next_72 if h["temp_c"] is not None]
    gust_pts = [(h["gust_kmh"], h["label_local"]) for h in next_72 if h["gust_kmh"] is not None]
    prec_pts = [(h["precip_mm"], h["label_local"]) for h in next_72 if h["precip_mm"] is not None]
    t_spreads = [h["temp_c_spread"] for h in next_72 if h.get("temp_c_spread") is not None]

    if temp_pts:
        t_min, t_when = min(temp_pts, key=lambda x: x[0])
        if t_min <= 0.0:
            alerts.append({"level": "danger", "text": f"Rischio gelo nelle prossime 72 h: min consenso {t_min:.1f} °C prevista il {t_when}."})
        elif t_min <= 5.0:
            alerts.append({"level": "warn", "text": f"Fascia sbrinamento split 0–5 °C attiva nelle prossime 72 h (min {t_min:.1f} °C il {t_when})."})

    if gust_pts:
        g_max, g_when = max(gust_pts, key=lambda x: x[0])
        if g_max >= GUST_DANGER_KMH:
            alerts.append({"level": "danger", "text": f"PERICOLO TETTO (>100 km/h): raffiche previste fino a {g_max:.0f} km/h ({g_when}). Rischio suzione su manto tegole."})
        elif g_max >= GUST_ALERT_KMH:
            alerts.append({"level": "danger", "text": f"ALLERTA TETTO (80–100 km/h): raffiche previste fino a {g_max:.0f} km/h ({g_when}). Attenzione bordi/colmo e stop lavori in quota."})
        elif g_max >= GUST_WARN_KMH:
            alerts.append({"level": "warn", "text": f"Vento forte (55–80 km/h): raffiche previste fino a {g_max:.0f} km/h ({g_when}). Evitare lavori su tetto/ponteggio."})

    if prec_pts:
        p_sum = sum(p for p, _ in prec_pts)
        p_max, p_when = max(prec_pts, key=lambda x: x[0])
        if p_sum >= 35.0 or p_max >= 10.0:
            alerts.append({"level": "danger", "text": f"Piogge intense prossime 72 h: cumulato {p_sum:.1f} mm (picco {p_max:.1f} mm/h il {p_when}). Verificare AllertaLiguria Zona C."})
        elif p_sum >= 5.0:
            alerts.append({"level": "info", "text": f"Precipitazioni previste nelle prossime 72 h: ~{p_sum:.1f} mm totali (picco {p_max:.1f} mm/h il {p_when})."})

    if t_spreads and max(t_spreads) >= 5.0:
        alerts.append({"level": "info", "text": f"Elevata incertezza tra i 6 modelli nelle prossime 72 h (divario massimo temperatura: {max(t_spreads):.1f} °C)."})

    if live and not live.get("is_cached") and consensus:
        now_models = consensus[0]["models"]
        m_temps = [v["temp_c"] for v in now_models.values() if v.get("temp_c") is not None]
        m_precs = [v["precip_mm"] for v in now_models.values() if v.get("precip_mm") is not None]
        if live.get("temp_c") is not None and m_temps:
            if live["temp_c"] > max(m_temps) + 3.5:
                diff = live["temp_c"] - max(m_temps)
                alerts.append({"level": "warn", "text": f"Health Check IVARES55: +{diff:.1f} °C oltre il modello più caldo (probabile irraggiamento solare sul terrazzo; escluso dalla calibrazione)."})
        if live.get("precip_rate") == 0 and sum(1 for p in m_precs if p >= 1.5) >= 4:
            alerts.append({"level": "warn", "text": "Health Check IVARES55: 0 mm/h rilevati mentre i modelli indicano pioggia (verificare neve non fusa o pluviometro ostruito)."})

    if not alerts:
        alerts.append({"level": "ok", "text": "Nessuna criticità meteo rilevata nelle prossime 72 h."})
    return alerts


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="it">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Meteo Ghiggeri (785 m) — Multi-Modello + Archivio IVARES55</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Ccircle cx='46' cy='18' r='12' fill='%23fbbf24'/%3E%3Cpath d='M4 56L26 18l13 21 8-12 13 29z' fill='%2338bdf8'/%3E%3Cpath d='M26 18l-7 12 7-3 7 3z' fill='%23f8fafc'/%3E%3C/svg%3E">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<style>
  :root { --bg:#0f172a; --card:#1e293b; --text:#f8fafc; --muted:#94a3b8; --accent:#38bdf8; --ok:#22c55e; --warn:#f59e0b; --orange:#f97316; --danger:#ef4444; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:var(--bg); color:var(--text); line-height:1.45; }
  .wrap { max-width:1100px; margin:0 auto; padding:16px; }
  header { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:baseline; gap:8px; margin-bottom:16px; border-bottom:1px solid #334155; padding-bottom:12px; }
  h1 { margin:0; font-size:1.35rem; }
  h2 { font-size:1rem; margin:0 0 8px; }
  h3 { font-size:0.92rem; margin:16px 0 6px; color:#e2e8f0; }
  .sub { color:var(--muted); font-size:0.86rem; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(155px,1fr)); gap:12px; margin-bottom:16px; }
  .card { background:var(--card); border-radius:12px; padding:14px; border:1px solid #334155; margin-bottom:16px; }
  .grid .card { margin-bottom:0; }
  .kpi-label { color:var(--muted); font-size:0.78rem; text-transform:uppercase; letter-spacing:.04em; }
  .kpi-val { font-size:1.45rem; font-weight:700; margin-top:4px; }
  .alert { padding:10px 14px; border-radius:10px; margin-bottom:8px; font-size:0.9rem; border-left:4px solid; background:#1e293b; }
  .alert.ok { border-color:var(--ok); } .alert.info { border-color:var(--accent); } .alert.warn { border-color:var(--warn); } .alert.danger { border-color:var(--danger); }
  .chart-box { background:var(--card); border-radius:12px; padding:14px; border:1px solid #334155; margin-bottom:16px; }
  canvas { width:100% !important; max-height:280px; }
  table { width:100%; border-collapse:collapse; font-size:0.86rem; }
  th, td { padding:8px 10px; text-align:left; border-bottom:1px solid #334155; white-space:nowrap; }
  th { color:var(--muted); font-weight:600; background:var(--card); position:sticky; top:0; }
  .table-wrap { overflow-x:auto; }
  .table-scroll { max-height:340px; overflow-y:auto; overflow-x:auto; margin-top:12px; }
  .toolbar { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:12px; }
  .actions { display:flex; flex-wrap:wrap; gap:8px; align-items:center; }
  select, .btn { background:#0f172a; color:var(--text); border:1px solid #475569; border-radius:8px; padding:6px 10px; font-size:0.84rem; cursor:pointer; text-decoration:none; }
  .btn:hover, select:hover { border-color:var(--accent); color:var(--accent); }
  .mini-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(135px,1fr)); gap:8px; margin-bottom:12px; }
  .mini-kpi { background:#0f172a; border:1px solid #334155; border-radius:8px; padding:8px 10px; }
  .mini-kpi .kpi-val { font-size:1.1rem; }
  .zone-legend { display:flex; flex-wrap:wrap; gap:10px; font-size:0.78rem; color:var(--muted); margin:6px 0 8px; }
  .zone-pill { display:inline-flex; align-items:center; gap:6px; padding:2px 8px; border-radius:999px; border:1px solid #334155; background:#0f172a; }
  .dot { width:9px; height:9px; border-radius:50%; display:inline-block; }
  .badge { display:inline-block; padding:2px 7px; border-radius:6px; font-weight:600; font-size:0.8rem; }
  .b-ok { background:rgba(34,197,94,0.15); color:#86efac; }
  .b-warn { background:rgba(245,158,11,0.18); color:#fcd34d; }
  .b-orange { background:rgba(249,115,22,0.22); color:#fdba74; }
  .b-danger { background:rgba(239,68,68,0.24); color:#fca5a5; }
  a { color:var(--accent); text-decoration:none; }
  .note { color:var(--muted); font-size:0.8rem; margin-top:8px; }
  footer { margin-top:20px; color:var(--muted); font-size:0.78rem; text-align:center; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>Meteo Ghiggeri — 785 m s.l.m.</h1>
      <div class="sub">
        Ghiggè 55 (44.386, 9.510) ·
        <a href="https://www.wunderground.com/dashboard/pws/IVARES55" target="_blank">IVARES55</a> ·
        <a href="https://allertaliguria.regione.liguria.it/" target="_blank">AllertaLiguria (Zona C)</a> ·
        <a href="https://omirl.regione.liguria.it/" target="_blank">OMIRL Sensori Pro</a>
      </div>
    </div>
    <div class="sub" id="updatedAt"></div>
  </header>

  <section id="alertsBox"></section>

  <h2 style="margin-top:14px;" id="liveTitle">Rilevazione Live — Sainlogic SA6 Plus (Terrazzo P1, IVARES55)</h2>
  <section class="grid" id="liveKpis"></section>

  <section class="chart-box">
    <h2>Temperatura 72 h (°C) — Consenso Calibrato (Notte) vs 6 Modelli</h2>
    <canvas id="tempChart"></canvas>
  </section>

  <section class="chart-box">
    <h2>Precipitazioni (mm/h) &amp; Vento / Raffiche Sinottiche (km/h) — Consenso Modelli 72 h</h2>
    <canvas id="windRainChart"></canvas>
    <div class="note">Vento e raffiche derivano esclusivamente dal consenso dei modelli ad alta risoluzione (non calibrati sul palo sotto colmo).</div>
  </section>

  <section class="card">
    <h2>Affidabilità Storica Modelli vs IVARES55 (ultimi 30 gg, lead 6–48 h)</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr><th>Modello</th><th>Ore Notturne (22–06)</th><th>MAE Notte (°C)</th><th>Bias Notte</th><th>Peso Temp</th><th>Pioggia Sì/No (T&gt;2.5°C)</th></tr>
        </thead>
        <tbody id="scoreBody"></tbody>
      </table>
    </div>
    <div class="note">Calibrazione automatica attiva dopo 24 ore notturne verificate (~3–4 notti). Bias diurno escluso per evitare distorsioni da irraggiamento sul terrazzo.</div>
  </section>

  <section class="card">
    <div class="toolbar">
      <h2 style="margin:0;">Archivio Storico Giornaliero — IVARES55 &amp; Raffiche Tetto (Permanente)</h2>
      <div class="actions">
        <select id="monthFilter" aria-label="Filtra mese"></select>
        <a class="btn" href="storico_giornaliero.csv" download>⬇ CSV Giornaliero</a>
        <a class="btn" href="storico_orario.csv" download>⬇ CSV Orario</a>
      </div>
    </div>
    <div class="mini-grid" id="historyKpis"></div>

    <h3>Temperature &amp; Precipitazioni Giornaliere (IVARES55)</h3>
    <canvas id="historyChart"></canvas>

    <h3>Storico Raffiche di Vento (km/h) — Zone di Allarme Piano Tetto (NTC 2018 Zona 7)</h3>
    <div class="zone-legend">
      <span class="zone-pill"><span class="dot" style="background:#f59e0b;"></span><strong>55–80 km/h</strong> Attenzione (stop lavori tetto)</span>
      <span class="zone-pill"><span class="dot" style="background:#f97316;"></span><strong>80–100 km/h</strong> Allerta tetto (suzione bordi/colmo &gt; peso tegole)</span>
      <span class="zone-pill"><span class="dot" style="background:#ef4444;"></span><strong>&gt; 100 km/h</strong> Pericolo elevato / raro (rischio manto senza ganci)</span>
    </div>
    <canvas id="historyWindChart"></canvas>
    <div class="note">Confronto tra raffica max sinottica stimata a 10 m (consenso modelli, archiviata dal 01/01/2027) e raffica reale misurata da IVARES55 sul terrazzo sotto colmo (~35–45% del vento sinottico).</div>

    <div class="table-scroll">
      <table>
        <thead>
          <tr><th>Data</th><th>T Min</th><th>T Max</th><th>T Media</th><th>T Min Notte</th><th>Pioggia</th><th>Raffica Cortile</th><th>Raffica Tetto (10m)</th><th>Pressione</th><th>Ore</th></tr>
        </thead>
        <tbody id="historyBody"></tbody>
      </table>
    </div>
    <div class="note">Ogni giorno archiviato viene conservato in modo permanente nel database SQLite e nei file CSV scaricabili sopra.</div>
  </section>

  <footer>Aggiornamento automatico · Dati: Open-Meteo Multi-Model &amp; Weather Underground PWS (IVARES55)</footer>
</div>

<script>
const DATA = __DATA_JSON__;
document.getElementById("updatedAt").textContent = "Aggiornato: " + DATA.generated_local;

const alertsBox = document.getElementById("alertsBox");
DATA.alerts.forEach(a => {
  const div = document.createElement("div");
  div.className = "alert " + a.level;
  div.textContent = a.text;
  alertsBox.appendChild(div);
});

const live = DATA.live;
if (live && live.is_cached) {
  document.getElementById("liveTitle").textContent =
    `Rilevazione Live — Sainlogic SA6 Plus (Cache locale del ${live.obs_time_local}, WU temporaneamente non raggiungibile)`;
}
const kpis = live ? [
  ["Temperatura", live.temp_c != null ? live.temp_c.toFixed(1) + " °C" : "n/d"],
  ["Umidità", live.humidity != null ? live.humidity + " %" : "n/d"],
  ["Vento / Raffiche (cortile)", (live.wind_kmh ?? "n/d") + " / " + (live.gust_kmh ?? "n/d") + " km/h"],
  ["Pioggia 24 h (rolling)", live.precip_total != null ? live.precip_total.toFixed(1) + " mm" : "n/d"],
  ["Pressione", live.pressure_hpa != null ? live.pressure_hpa.toFixed(1) + " hPa" : "n/d"],
] : [["Stazione IVARES55", "Offline da oltre 3 h o API Key assente"]];

const kpiEl = document.getElementById("liveKpis");
kpis.forEach(([label, val]) => {
  kpiEl.innerHTML += `<div class="card"><div class="kpi-label">${label}</div><div class="kpi-val">${val}</div></div>`;
});

const labels = DATA.consensus.map(h => h.label_local);
const colors = ["#94a3b8", "#a78bfa", "#34d399", "#fbbf24", "#f472b6", "#60a5fa"];
const modelKeys = Object.keys(DATA.model_names);

const tempDatasets = [
  {
    label: "Consenso Ghiggeri",
    data: DATA.consensus.map(h => h.temp_c),
    borderColor: "#38bdf8",
    backgroundColor: "#38bdf8",
    borderWidth: 3,
    pointRadius: 0,
    tension: 0.25
  },
  ...modelKeys.map((k, idx) => ({
    label: DATA.model_names[k],
    data: DATA.consensus.map(h => h.models[k] ? h.models[k].temp_c : null),
    borderColor: colors[idx % colors.length],
    borderWidth: 1,
    borderDash: [4, 4],
    pointRadius: 0,
    tension: 0.25
  }))
];

new Chart(document.getElementById("tempChart"), {
  type: "line",
  data: { labels, datasets: tempDatasets },
  options: {
    responsive: true,
    interaction: { mode: "index", intersect: false },
    plugins: { legend: { labels: { color: "#cbd5e1", boxWidth: 12 } } },
    scales: {
      x: { ticks: { color: "#94a3b8", maxTicksLimit: 12 }, grid: { color: "#1e293b" } },
      y: { ticks: { color: "#94a3b8" }, grid: { color: "#334155" } }
    }
  }
});

new Chart(document.getElementById("windRainChart"), {
  data: {
    labels,
    datasets: [
      { type: "bar", label: "Pioggia (mm/h)", data: DATA.consensus.map(h => h.precip_mm), backgroundColor: "rgba(56,189,248,0.55)", yAxisID: "yRain" },
      { type: "line", label: "Raffiche (km/h)", data: DATA.consensus.map(h => h.gust_kmh), borderColor: "#ef4444", borderWidth: 2, pointRadius: 0, yAxisID: "yWind" },
      { type: "line", label: "Vento Medio (km/h)", data: DATA.consensus.map(h => h.wind_kmh), borderColor: "#f59e0b", borderWidth: 1.5, pointRadius: 0, yAxisID: "yWind" }
    ]
  },
  options: {
    responsive: true,
    interaction: { mode: "index", intersect: false },
    plugins: { legend: { labels: { color: "#cbd5e1", boxWidth: 12 } } },
    scales: {
      x: { ticks: { color: "#94a3b8", maxTicksLimit: 12 }, grid: { color: "#1e293b" } },
      yWind: { position: "left", title: { display: true, text: "km/h", color: "#94a3b8" }, ticks: { color: "#94a3b8" }, grid: { color: "#334155" } },
      yRain: { position: "right", min: 0, title: { display: true, text: "mm/h", color: "#38bdf8" }, ticks: { color: "#38bdf8" }, grid: { drawOnChartArea: false } }
    }
  }
});

const tbody = document.getElementById("scoreBody");
modelKeys.sort((a, b) => (DATA.scores.temp_night[b]?.weight ?? 0) - (DATA.scores.temp_night[a]?.weight ?? 0)).forEach(k => {
  const stT = DATA.scores.temp_night[k] || {};
  const stR = DATA.scores.precip_binary[k] || {};
  const n = stT.samples || 0;
  const status = n < 24 ? `${n}/24 (calibr.)` : `${n}`;
  const rainTxt = stR.hit_pct != null ? `${stR.hit_pct}% (${stR.samples} h)` : "—";
  tbody.innerHTML += `<tr>
    <td><strong>${DATA.model_names[k]}</strong></td>
    <td>${status}</td>
    <td>${stT.mae != null ? stT.mae.toFixed(2) : "—"}</td>
    <td>${stT.mae != null ? (stT.bias >= 0 ? "+" : "") + stT.bias.toFixed(2) + " °C" : "—"}</td>
    <td>${((stT.weight || 0) * 100).toFixed(1)}%</td>
    <td>${rainTxt}</td>
  </tr>`;
});

// Plugin Chart.js per le fasce colorate di allarme vento sullo sfondo
const windAlarmZonesPlugin = {
  id: "windAlarmZones",
  beforeDatasetsDraw(chart) {
    const { ctx, chartArea, scales } = chart;
    const y = scales.y;
    if (!chartArea || !y) return;
    const { left, right, top, bottom } = chartArea;

    const zones = [
      { min: 55, max: 80, fill: "rgba(245, 158, 11, 0.12)", line: "rgba(245, 158, 11, 0.65)", label: "55 km/h · Stop tetto" },
      { min: 80, max: 100, fill: "rgba(249, 115, 22, 0.16)", line: "rgba(249, 115, 22, 0.75)", label: "80 km/h · Allerta bordi/colmo" },
      { min: 100, max: Math.max(y.max, 120), fill: "rgba(239, 68, 68, 0.20)", line: "rgba(239, 68, 68, 0.85)", label: "100 km/h · Pericolo manto tegole" }
    ];

    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, bottom - top);
    ctx.clip();

    zones.forEach(z => {
      const yTop = Math.max(top, y.getPixelForValue(z.max));
      const yBot = Math.min(bottom, y.getPixelForValue(z.min));
      if (yBot > yTop) {
        ctx.fillStyle = z.fill;
        ctx.fillRect(left, yTop, right - left, yBot - yTop);
      }
      const yLine = y.getPixelForValue(z.min);
      if (yLine >= top && yLine <= bottom) {
        ctx.strokeStyle = z.line;
        ctx.lineWidth = 1;
        ctx.setLineDash([5, 4]);
        ctx.beginPath();
        ctx.moveTo(left, yLine);
        ctx.lineTo(right, yLine);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.fillStyle = z.line;
        ctx.font = "600 10px -apple-system, BlinkMacSystemFont, sans-serif";
        ctx.fillText(z.label, left + 6, yLine - 4);
      }
    });
    ctx.restore();
  }
};

function gustBadge(val) {
  if (val == null) return "—";
  let cls = "b-ok";
  if (val >= 100) cls = "b-danger";
  else if (val >= 80) cls = "b-orange";
  else if (val >= 55) cls = "b-warn";
  return `<span class="badge ${cls}">${val.toFixed(1)} km/h</span>`;
}

function synopticBarColor(val) {
  if (val == null) return "rgba(148,163,184,0.3)";
  if (val >= 100) return "rgba(239, 68, 68, 0.85)";
  if (val >= 80) return "rgba(249, 115, 22, 0.85)";
  if (val >= 55) return "rgba(245, 158, 11, 0.82)";
  return "rgba(56, 189, 248, 0.65)";
}

// --- ARCHIVIO STORICO GIORNALIERO ---
const allHistory = DATA.daily_history || [];
const monthSelect = document.getElementById("monthFilter");
const months = [...new Set(allHistory.map(d => d.day_local.slice(0, 7)))];

monthSelect.innerHTML = `<option value="ALL">Tutti i giorni (${allHistory.length})</option>` +
  months.map(m => `<option value="${m}">${m}</option>`).join("");

let historyChartInstance = null;
let historyWindChartInstance = null;

function renderHistory(selectedMonth) {
  const rows = selectedMonth === "ALL"
    ? allHistory
    : allHistory.filter(d => d.day_local.startsWith(selectedMonth));

  const tMins = rows.map(r => r.temp_min).filter(v => v != null);
  const tMaxs = rows.map(r => r.temp_max).filter(v => v != null);
  const rainTot = rows.reduce((acc, r) => acc + (r.precip_sum_mm || 0), 0);
  const maxCourtGust = rows.map(r => r.gust_max_kmh).filter(v => v != null);
  const maxSynGust = rows.map(r => r.synoptic_gust_max_kmh).filter(v => v != null);
  const daysOver80 = rows.filter(r => r.synoptic_gust_max_kmh != null && r.synoptic_gust_max_kmh >= 80).length;

  document.getElementById("historyKpis").innerHTML = [
    ["Giorni Archiviati", rows.length],
    ["T Min / Max", (tMins.length ? Math.min(...tMins).toFixed(1) : "—") + " / " + (tMaxs.length ? Math.max(...tMaxs).toFixed(1) : "—") + " °C"],
    ["Pioggia Totale", rainTot.toFixed(1) + " mm"],
    ["Raffica Max Cortile", maxCourtGust.length ? Math.max(...maxCourtGust).toFixed(1) + " km/h" : "—"],
    ["Raffica Max Tetto (10m)", maxSynGust.length ? Math.max(...maxSynGust).toFixed(1) + " km/h" : "—"],
    ["Giorni Allerta ≥80 km/h", daysOver80]
  ].map(([lbl, val]) => `<div class="mini-kpi"><div class="kpi-label">${lbl}</div><div class="kpi-val">${val}</div></div>`).join("");

  const hBody = document.getElementById("historyBody");
  if (!rows.length) {
    hBody.innerHTML = `<tr><td colspan="10" style="color:#94a3b8;">Nessun dato archiviato ancora.</td></tr>`;
  } else {
    hBody.innerHTML = rows.map(d => `<tr>
      <td><strong>${d.day_local}</strong></td>
      <td>${d.temp_min != null ? d.temp_min.toFixed(1) + " °C" : "—"}</td>
      <td>${d.temp_max != null ? d.temp_max.toFixed(1) + " °C" : "—"}</td>
      <td>${d.temp_avg != null ? d.temp_avg.toFixed(1) + " °C" : "—"}</td>
      <td>${d.temp_night_min != null ? d.temp_night_min.toFixed(1) + " °C" : "—"}</td>
      <td>${d.precip_sum_mm != null ? d.precip_sum_mm.toFixed(1) + " mm" : "—"}</td>
      <td>${d.gust_max_kmh != null ? d.gust_max_kmh.toFixed(1) + " km/h" : "—"}</td>
      <td>${gustBadge(d.synoptic_gust_max_kmh)}</td>
      <td>${d.pressure_avg_hpa != null ? d.pressure_avg_hpa.toFixed(1) + " hPa" : "—"}</td>
      <td>${d.hours_count}/24</td>
    </tr>`).join("");
  }

  const chrono = [...rows].reverse().slice(-90);
  if (historyChartInstance) historyChartInstance.destroy();
  historyChartInstance = new Chart(document.getElementById("historyChart"), {
    data: {
      labels: chrono.map(d => d.day_local.slice(5)),
      datasets: [
        { type: "bar", label: "Pioggia Giorno (mm)", data: chrono.map(d => d.precip_sum_mm), backgroundColor: "rgba(56,189,248,0.45)", yAxisID: "yRain" },
        { type: "line", label: "T Max (°C)", data: chrono.map(d => d.temp_max), borderColor: "#f59e0b", borderWidth: 2, pointRadius: 2, tension: 0.2, yAxisID: "yTemp" },
        { type: "line", label: "T Min (°C)", data: chrono.map(d => d.temp_min), borderColor: "#38bdf8", borderWidth: 2, pointRadius: 2, tension: 0.2, yAxisID: "yTemp" }
      ]
    },
    options: {
      responsive: true,
      interaction: { mode: "index", intersect: false },
      plugins: { legend: { labels: { color: "#cbd5e1", boxWidth: 12 } } },
      scales: {
        x: { ticks: { color: "#94a3b8", maxTicksLimit: 15 }, grid: { color: "#1e293b" } },
        yTemp: { position: "left", title: { display: true, text: "°C", color: "#94a3b8" }, ticks: { color: "#94a3b8" }, grid: { color: "#334155" } },
        yRain: { position: "right", min: 0, title: { display: true, text: "mm/g", color: "#38bdf8" }, ticks: { color: "#38bdf8" }, grid: { drawOnChartArea: false } }
      }
    }
  });

  if (historyWindChartInstance) historyWindChartInstance.destroy();
  const synValues = chrono.map(d => d.synoptic_gust_max_kmh);
  historyWindChartInstance = new Chart(document.getElementById("historyWindChart"), {
    data: {
      labels: chrono.map(d => d.day_local.slice(5)),
      datasets: [
        {
          type: "bar",
          label: "Raffica Max Tetto 10 m (Modelli)",
          data: synValues,
          backgroundColor: synValues.map(synopticBarColor),
          borderRadius: 4,
          order: 2
        },
        {
          type: "line",
          label: "Raffica Max Cortile (IVARES55)",
          data: chrono.map(d => d.gust_max_kmh),
          borderColor: "#e2e8f0",
          backgroundColor: "#e2e8f0",
          borderWidth: 2,
          pointRadius: 3,
          tension: 0.2,
          order: 1
        }
      ]
    },
    options: {
      responsive: true,
      interaction: { mode: "index", intersect: false },
      plugins: { legend: { labels: { color: "#cbd5e1", boxWidth: 12 } } },
      scales: {
        x: { ticks: { color: "#94a3b8", maxTicksLimit: 15 }, grid: { color: "#1e293b" } },
        y: {
          min: 0,
          suggestedMax: 115,
          title: { display: true, text: "km/h", color: "#94a3b8" },
          ticks: { color: "#94a3b8", stepSize: 20 },
          grid: { color: "#334155" }
        }
      }
    },
    plugins: [windAlarmZonesPlugin]
  });
}

monthSelect.addEventListener("change", e => renderHistory(e.target.value));
renderHistory("ALL");
</script>
</body>
</html>
"""


def main() -> None:
    DATA_DIR.mkdir(exist_ok=True)
    DOCS_DIR.mkdir(exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    init_db(conn)
    prune_old_forecasts(conn)

    n_obs = ingest_wu_hourly_7day(conn)
    live = fetch_wu_current(conn)
    latest_models, forecast_meta = fetch_open_meteo_models(conn)

    # Aggiorna archivio giornaliero DOPO aver salvato sia observations sia forecasts
    daily_history = update_daily_archive(conn)
    export_csv_archives(conn, daily_history)

    scores = compute_model_scores(conn)
    consensus = build_consensus(latest_models, scores, horizon_hours=72)
    alerts = compute_alerts(consensus, live, forecast_meta)

    payload = {
        "generated_local": datetime.now(LOCAL_TZ).strftime("%d/%m/%Y %H:%M %Z"),
        "live": live,
        "obs_ingested": n_obs,
        "model_names": MODELS,
        "forecast_meta": forecast_meta,
        "scores": scores,
        "consensus": consensus,
        "alerts": alerts,
        "daily_history": daily_history,
    }

    html_out = HTML_TEMPLATE.replace("__DATA_JSON__", json.dumps(payload, ensure_ascii=False))
    HTML_PATH.write_text(html_out, encoding="utf-8")
    conn.close()
    print(
        f"[OK] Modelli live: {len(forecast_meta['live_models'])} | "
        f"Fallback SQLite: {len(forecast_meta['cached_models'])} | "
        f"Mancanti: {len(forecast_meta['missing_models'])} | "
        f"Ore PWS: {n_obs} | Giorni archivio: {len(daily_history)}"
    )


if __name__ == "__main__":
    main()
