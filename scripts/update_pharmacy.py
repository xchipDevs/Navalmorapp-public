#!/usr/bin/env python3
"""
Pharmacy Duty Updater for Navalmorapp
Queries the official Colegio Oficial de Farmacéuticos de Cáceres (COF Cáceres)
search portal (farmacias.cofcaceres.es) for Navalmoral de la Mata (municipio_id=114),
detects the pharmacy marked 'En Servicio de Urgencias' (or sole 'Abierta' outside
regular hours), and updates the active Wednesday 9:30 -> Wednesday 9:30 shift in
pharmacies.json (0 AI tokens, no third-party news sites).
"""

import argparse
import json
import os
import re
import sys
import unicodedata
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
except AttributeError:
    pass

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
COF_CACERES_URL = "https://farmacias.cofcaceres.es/buscar-farmacias-por-municipios"
COF_MUNICIPIO_NAVALMORAL = "114"
ROOT_JSON_PATH = os.path.join(BASE_DIR, "pharmacies.json")
ASSETS_JSON_PATH = os.path.join(BASE_DIR, "assets", "pharmacy", "pharmacies.json")

COF_NAME_TO_ID = {
    "abad pallero": "ana_abad_pallero",
    "jimenez martin": "asuncion_jimenez_martin_neble",
    "mateo hinojal": "mateo_hinojal",
    "rivero moreno": "rivero_moreno_ana_ma",
    "sanchez guerrero": "inmaculada_sanchez_guerrero",
    "marcos jerez": "virginia_marcos_jerez",
}


def build_http_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.8,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "es-ES,es;q=0.9",
    })
    return session


def resolve_json_path() -> str:
    if os.path.exists(ROOT_JSON_PATH):
        return ROOT_JSON_PATH
    if os.path.exists(ASSETS_JSON_PATH):
        return ASSETS_JSON_PATH
    return ROOT_JSON_PATH


def _now_madrid() -> datetime:
    try:
        return datetime.now(ZoneInfo("Europe/Madrid"))
    except ZoneInfoNotFoundError:
        return datetime.now(timezone(timedelta(hours=1)))


def _normalize_text(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text or "")
    no_accents = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", no_accents).strip().lower()


def current_shift_range(now_madrid: Optional[datetime] = None) -> tuple[date, date]:
    """Devuelve (start_date, end_date) del turno vigente en Navalmoral (miércoles 9:30 -> miércoles 9:30)."""
    now = now_madrid or _now_madrid()
    effective_day = now.date()
    if effective_day.weekday() == 2 and (now.hour < 9 or (now.hour == 9 and now.minute < 30)):
        effective_day -= timedelta(days=1)
    days_since_wed = (effective_day.weekday() - 2) % 7
    start_day = effective_day - timedelta(days=days_since_wed)
    end_day = start_day + timedelta(days=7)
    return start_day, end_day


def find_active_duty_in_data(data: dict, now_madrid: Optional[datetime] = None) -> Optional[str]:
    """Devuelve el ID de la farmacia que cubre el turno actual en pharmacies.json, o None si no está cubierto."""
    start_day, _ = current_shift_range(now_madrid)
    start_iso = start_day.isoformat()
    for p in data.get("pharmacies", []):
        for rng in p.get("schedule", []):
            s = rng.get("startDate", "")
            e = rng.get("endDate", "")
            if s and e and s <= start_iso < e:
                return p.get("id")
    return None


def match_cof_name_to_id(cof_name: str, pharmacies: list[dict]) -> Optional[str]:
    norm = _normalize_text(cof_name)
    for needle, pid in COF_NAME_TO_ID.items():
        if needle in norm:
            return pid
    for p in pharmacies:
        p_norm = _normalize_text(p.get("name", ""))
        tokens = [t for t in p_norm.split() if len(t) >= 4]
        if tokens and sum(1 for t in tokens if t in norm) >= 2:
            return p.get("id")
    return None


def fetch_cofcaceres_duty_pharmacy(session: requests.Session, pharmacies: list[dict]) -> Optional[str]:
    """
    Consulta el buscador oficial del COF Cáceres (farmacias.cofcaceres.es) para Navalmoral (id=114).
    - Prioridad 1: farmacia con etiqueta 'En Servicio de Urgencias' (badge-warning).
    - Prioridad 2: si no hay etiqueta de urgencias pero solo 1 farmacia figura como 'Abierta' (ej. tras las 22:00).
    """
    print("🏥 Consultando fuente oficial COF Cáceres (municipio 114)...")
    try:
        r_get = session.get(COF_CACERES_URL, timeout=15)
        r_get.raise_for_status()
        m_token = re.search(r'name="_token"\s+value="([^"]+)"', r_get.text)
        if not m_token:
            print("⚠️ COF Cáceres: no se encontró el token CSRF en el formulario.")
            return None

        r_post = session.post(
            COF_CACERES_URL,
            data={
                "_token": m_token.group(1),
                "municipio_id": COF_MUNICIPIO_NAVALMORAL,
                "buscar_abiertas": "1",
            },
            timeout=15,
        )
        r_post.raise_for_status()
        soup = BeautifulSoup(r_post.text, "html.parser")

        urgencias: list[str] = []
        abiertas: list[str] = []
        for badge in soup.select(".badge"):
            status_txt = badge.get_text(" ", strip=True)
            status_norm = _normalize_text(status_txt)
            name_el = badge.find_previous("strong")
            if not name_el:
                continue
            name_txt = name_el.get_text(" ", strip=True)
            if "urgencia" in status_norm:
                urgencias.append(name_txt)
            elif "abierta" in status_norm:
                abiertas.append(name_txt)

        chosen_name: Optional[str] = None
        if len(urgencias) == 1:
            chosen_name = urgencias[0]
            print(f"  ✅ Detectada 'En Servicio de Urgencias': {chosen_name}")
        elif len(urgencias) > 1:
            chosen_name = urgencias[0]
            print(f"  ⚠️ Varias farmacias en urgencias ({urgencias}); usando {chosen_name}")
        elif len(abiertas) == 1:
            chosen_name = abiertas[0]
            print(f"  ✅ Única farmacia abierta fuera de horario: {chosen_name}")
        else:
            print(
                f"  ℹ️ COF Cáceres no distingue una única guardia a esta hora "
                f"(urgencias={len(urgencias)}, abiertas={len(abiertas)})."
            )
            return None

        pid = match_cof_name_to_id(chosen_name, pharmacies)
        if not pid:
            print(f"  ⚠️ No se pudo mapear '{chosen_name}' a ningún ID conocido.")
            return None
        print(f"  🔗 Mapeada a ID: {pid}")
        return pid
    except Exception as e:
        print(f"⚠️ Error consultando COF Cáceres: {e}")
        return None


def apply_shift_update(current_data: dict, duty_id: str, now_madrid: Optional[datetime] = None) -> dict:
    """
    Actualiza el turno vigente (miércoles -> miércoles) con el resultado oficial de COF Cáceres,
    conservando turnos futuros ya registrados y eliminando turnos ya muy antiguos (> 30 días).
    """
    start_day, end_day = current_shift_range(now_madrid)
    start_iso = start_day.isoformat()
    end_iso = end_day.isoformat()
    cutoff_iso = (start_day - timedelta(days=30)).isoformat()

    updated_pharmacies = []
    for base in current_data.get("pharmacies", []):
        entry = dict(base)
        schedule = []
        for r in base.get("schedule", []):
            rs = r.get("startDate", "")
            re_ = r.get("endDate", "")
            if not rs or not re_:
                continue
            # Eliminar el turno vigente (para reemplazarlo por el oficial) o rangos ya caducados hace > 30 días
            if rs == start_iso and re_ == end_iso:
                continue
            if re_ < cutoff_iso:
                continue
            schedule.append({"startDate": rs, "endDate": re_})

        if base.get("id") == duty_id:
            schedule.append({"startDate": start_iso, "endDate": end_iso})

        schedule.sort(key=lambda r: r.get("startDate", ""))
        entry["schedule"] = schedule
        updated_pharmacies.append(entry)

    now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
    return {
        "updated_at": now_iso,
        "source_url": COF_CACERES_URL,
        "pharmacies": updated_pharmacies,
    }


def save_json(json_path: str, payload: dict) -> None:
    try:
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=4, ensure_ascii=False)
        print(f"💾 {os.path.basename(json_path)} actualizado con éxito.")
    except Exception as e:
        print(f"❌ Error guardando JSON: {e}")
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Actualizador de farmacias de guardia (COF Cáceres)")
    parser.add_argument("--force", action="store_true", help="Forzar escritura aunque el turno no haya cambiado")
    args = parser.parse_args()

    json_path = resolve_json_path()
    if not os.path.exists(json_path):
        print(f"❌ No se encuentra el archivo {json_path}")
        print(f"📂 Directorio actual (cwd): {os.getcwd()}")
        sys.exit(1)

    with open(json_path, "r", encoding="utf-8") as f:
        current_data = json.load(f)

    session = build_http_session()
    start_day, end_day = current_shift_range()
    existing_duty_id = find_active_duty_in_data(current_data)
    print(f"📅 Turno vigente: {start_day.isoformat()} -> {end_day.isoformat()} (actual en JSON: {existing_duty_id})")

    cof_duty_id = fetch_cofcaceres_duty_pharmacy(session, current_data.get("pharmacies", []))
    if not cof_duty_id:
        print("ℹ️ No se pudo determinar una única guardia ahora; se conserva pharmacies.json sin cambios.")
        return

    if not args.force and cof_duty_id == existing_duty_id and current_data.get("source_url") == COF_CACERES_URL:
        print(f"✅ Turno vigente sin cambios ({cof_duty_id}). 0 cambios.")
        return

    updated_data = apply_shift_update(current_data, cof_duty_id)
    save_json(json_path, updated_data)


if __name__ == "__main__":
    main()
