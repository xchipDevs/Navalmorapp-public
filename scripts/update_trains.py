#!/usr/bin/env python3
"""
Navalmoral de la Mata (ADIF 35206) Train Schedule Updater
Downloads official Renfe Open Data GTFS (AV/LD/MD), extracts and deduplicates
all trains stopping at Navalmoral de la Mata for the next 7 days, and writes
trains_data.json only when the schedule changes.
"""

import argparse
import csv
import hashlib
import io
import json
import os
import sys
import zipfile
from datetime import datetime, timedelta, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
except AttributeError:
    pass

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RENFE_GTFS_URL = "https://ssl.renfe.com/gtransit/Fichero_AV_LD/google_transit.zip"
STATION_ID = "35206"
STATION_NAME = "Navalmoral de la Mata"
DAYS_AHEAD = 7
OUTPUT_FILE = os.path.join(BASE_DIR, "trains_data.json")

WEEKDAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
MADRID_KEYWORDS = ("MADRID", "ATOCHA", "CHAMART", "TALAVERA", "TORRIJOS", "ILLESCAS", "LEGAN")


def build_http_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": "Mozilla/5.0 (compatible; NavalmorappBot/1.0)"})
    return session


def _read_gtfs_csv(zf: zipfile.ZipFile, filename: str):
    if filename not in zf.namelist():
        return
    with zf.open(filename) as f:
        reader = csv.DictReader(io.TextIOWrapper(f, "utf-8-sig"))
        for row in reader:
            yield {k.strip(): (v.strip() if v else "") for k, v in row.items() if k}


def _normalize_hhmm(time_str: str) -> str:
    parts = (time_str or "").strip().split(":")
    if len(parts) < 2:
        return time_str
    try:
        h = int(parts[0]) % 24
        m = int(parts[1])
        return f"{h:02d}:{m:02d}"
    except ValueError:
        return time_str[:5]


def _shorten_station(name: str) -> str:
    replacements = {
        "Madrid-Chamartín-Clara Campoamor": "Madrid Chamartín",
        "Madrid-Atocha Cercanías": "Madrid Atocha",
        "Madrid-Puerta de Atocha-Almudena Grandes": "Madrid Atocha",
        "Sevilla-Santa Justa": "Sevilla",
        "Talavera de la Reina": "Talavera",
    }
    return replacements.get(name, name)


def _train_priority(train_type: str, stop_count: int) -> tuple[int, int]:
    t = train_type.upper()
    if "ALVIA" in t or "AVE" in t or "AVANT" in t:
        rank = 3
    elif "INTERCITY" in t:
        rank = 2
    else:
        rank = 1
    return (rank, stop_count)


def _detect_direction(after_stops: list[str], destination: str) -> str:
    combined = " ".join(after_stops + [destination]).upper()
    if any(k in combined for k in MADRID_KEYWORDS):
        return "madrid"
    return "extremadura"


def build_trains_schedule(session: requests.Session) -> dict[str, list[dict]]:
    print("🚆 Descargando GTFS oficial de Renfe (AV/LD/MD)...")
    res = session.get(RENFE_GTFS_URL, timeout=45)
    res.raise_for_status()
    print(f"  📦 ZIP descargado ({len(res.content) // 1024} KB)")

    zf = zipfile.ZipFile(io.BytesIO(res.content))
    stops = {row["stop_id"]: row["stop_name"] for row in _read_gtfs_csv(zf, "stops.txt")}
    trips_info = {row["trip_id"]: row for row in _read_gtfs_csv(zf, "trips.txt")}
    routes_info = {row["route_id"]: row for row in _read_gtfs_csv(zf, "routes.txt")}
    calendar_rows = list(_read_gtfs_csv(zf, "calendar.txt"))
    calendar_dates_rows = list(_read_gtfs_csv(zf, "calendar_dates.txt"))

    # 1. Identificar todos los trips que paran en Navalmoral (35206)
    nav_trip_ids = set()
    for row in _read_gtfs_csv(zf, "stop_times.txt"):
        if row.get("stop_id") == STATION_ID:
            nav_trip_ids.add(row["trip_id"])

    print(f"  🔍 {len(nav_trip_ids)} viajes totales en GTFS pasan por Navalmoral ({STATION_ID})")

    # 2. Cargar la secuencia completa de paradas solo para esos trips
    trip_stops: dict[str, list[tuple[int, str, str, str]]] = {}
    for row in _read_gtfs_csv(zf, "stop_times.txt"):
        tid = row["trip_id"]
        if tid in nav_trip_ids:
            trip_stops.setdefault(tid, []).append((
                int(row["stop_sequence"]),
                row["stop_id"],
                row["departure_time"],
                row["arrival_time"],
            ))

    for seq_list in trip_stops.values():
        seq_list.sort(key=lambda x: x[0])

    # 3. Construir calendario por fecha para los próximos DAYS_AHEAD días
    base_today = datetime.now().date()
    days_output: dict[str, list[dict]] = {}

    for offset in range(DAYS_AHEAD):
        target_date = base_today + timedelta(days=offset)
        date_ymd = target_date.strftime("%Y%m%d")
        date_iso = target_date.strftime("%Y-%m-%d")
        wd_col = WEEKDAYS[target_date.weekday()]

        active_services = set()
        for row in calendar_rows:
            if row.get("start_date", "") <= date_ymd <= row.get("end_date", "") and row.get(wd_col) == "1":
                active_services.add(row["service_id"])
        for row in calendar_dates_rows:
            if row.get("date") == date_ymd:
                if row.get("exception_type") == "1":
                    active_services.add(row["service_id"])
                elif row.get("exception_type") == "2":
                    active_services.discard(row["service_id"])

        # Agrupar trenes físicos por (hora_salida, dirección) para deduplicar composiciones acopladas
        grouped: dict[tuple[str, str], list[dict]] = {}

        for tid in nav_trip_ids:
            t_info = trips_info.get(tid)
            if not t_info or t_info.get("service_id") not in active_services:
                continue

            seq_list = trip_stops.get(tid)
            if not seq_list:
                continue

            nav_idx = next((i for i, x in enumerate(seq_list) if x[1] == STATION_ID), None)
            if nav_idx is None or nav_idx == len(seq_list) - 1:
                # Si termina en Navalmoral no es salida
                continue

            dep_time = _normalize_hhmm(seq_list[nav_idx][2])
            origin_full = stops.get(seq_list[0][1], seq_list[0][1])
            dest_full = stops.get(seq_list[-1][1], seq_list[-1][1])
            arr_dest = _normalize_hhmm(seq_list[-1][3])

            after_names = [_shorten_station(stops.get(x[1], x[1])) for x in seq_list[nav_idx + 1:]]
            direction = _detect_direction(after_names, dest_full)

            rt = routes_info.get(t_info.get("route_id", ""), {})
            train_type = rt.get("route_short_name") or rt.get("route_long_name") or "Tren"
            train_number = (t_info.get("trip_short_name") or "").lstrip("0") or t_info.get("trip_short_name", "")

            candidate = {
                "departureTime": dep_time,
                "arrivalTime": arr_dest,
                "origin": _shorten_station(origin_full),
                "destination": _shorten_station(dest_full),
                "direction": direction,
                "trainType": train_type,
                "trainNumber": train_number,
                "tripId": tid,
                "nextStops": after_names,
                "priority": _train_priority(train_type, len(after_names)),
            }
            grouped.setdefault((dep_time, direction), []).append(candidate)

        day_trains = []
        for (_dep, _dir), candidates in grouped.items():
            best = max(candidates, key=lambda c: (c["priority"], c["tripId"]))
            all_trip_ids = sorted({c["tripId"] for c in candidates})
            # Paradas intermedias destacadas (sin repetir destino final)
            intermediate = [s for s in best["nextStops"][:-1] if s != best["destination"]][:5]

            day_trains.append({
                "departureTime": best["departureTime"],
                "arrivalTime": best["arrivalTime"],
                "origin": best["origin"],
                "destination": best["destination"],
                "direction": best["direction"],
                "trainType": best["trainType"],
                "trainNumber": best["trainNumber"],
                "stops": intermediate,
                "tripIds": all_trip_ids,
            })

        day_trains.sort(key=lambda x: (x["departureTime"], x["direction"]))
        days_output[date_iso] = day_trains

    today_iso = base_today.strftime("%Y-%m-%d")
    print(f"  ✅ {len(days_output.get(today_iso, []))} salidas únicas hoy ({today_iso}) y {DAYS_AHEAD} días generados")
    return days_output


def load_existing() -> dict:
    if not os.path.exists(OUTPUT_FILE):
        return {}
    try:
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def compute_hash(days_data: dict) -> str:
    payload = json.dumps(days_data, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description="Actualizador de horarios de trenes Renfe en Navalmoral")
    parser.add_argument("--force", action="store_true", help="Forzar escritura aunque no haya cambios")
    args = parser.parse_args()

    session = build_http_session()
    existing = load_existing()

    try:
        days_data = build_trains_schedule(session)
        if not any(days_data.values()):
            print("⚠️ No se encontraron salidas de tren. Se conserva el archivo actual.")
            sys.exit(0)

        new_hash = compute_hash(days_data)
        if not args.force and existing.get("source_hash") == new_hash:
            print("✅ Horarios de trenes sin cambios. 0 cambios.")
            sys.exit(0)

        now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
        output = {
            "updated_at": now_iso,
            "station_id": STATION_ID,
            "station_name": STATION_NAME,
            "rt_feed_url": "https://gtfsrt.renfe.com/trip_updates_LD.json",
            "source_hash": new_hash,
            "days": days_data,
        }

        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(output, f, ensure_ascii=False, indent=2)

        print(f"💾 trains_data.json actualizado ({len(days_data)} días).")
    except Exception as e:
        print(f"💥 Error actualizando trenes: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
