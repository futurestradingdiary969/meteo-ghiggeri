#!/usr/bin/env python3
"""
Agente Meteo Multi-Fonte per Località Ghiggè 55 (Varese Ligure, SP — 785 m)
Rev. 3.4 (Grafici Mobile-Friendly + Modalità Tutto Schermo Desktop/Mobile):
- Fix rendering grafici su smartphone (maintainAspectRatio: false + contenitori con altezza dedicata)
- Pulsante "Schermo intero" su tutti e 4 i grafici (overlay 100dvh + Fullscreen API + auto-landscape mobile)
- Favicon SVG inline montagna + sole preservata
- Storico raffiche con zone di allarme (55/80/100 km/h) + doppia serie (sinottica 10 m + IVARES55)
- Resilienza Open-Meteo (pausa + retry/backoff + fallback SQLite) e Live IVARES55 (< 3 h cache)
- Fix pioggia rolling 24 h Sainlogic SA6 Plus + Archivio permanente SQLite + CSV scaricabili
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

HTTP_HEADERS = {"User-Agent": "meteo-ghiggeri/3.4 (non-commercial personal weather dashboard)"}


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
        qc = o.get("qcStatus", -
