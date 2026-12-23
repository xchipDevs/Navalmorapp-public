#!/usr/bin/env python3
"""
Pharmacy Duty Updater for Navalmorapp
Queries the official Colegio Oficial de Farmacéuticos de Cáceres (COF Cáceres)
search portal (farmacias.cofcaceres.es) for Navalmoral de la Mata (municipio_id=114),
detects the pharmacy marked 'En Servicio de Urgencias' (or sole 'Abierta' outside
regular hours), and updates the active Wednesday 9:30 -> Wednesday 9:30 shift in
pharmacies.json (0 AI tokens, no third-party news sites).

El COF solo publica la guardia del momento, así que las semanas aún sin confirmar se
rellenan con la rueda habitual de 6 farmacias (marcadas con "estimated": true) y el COF
las confirma o corrige cada noche.
"""

import argparse
import json
import os
import re
import sys
import unicodedata
from datetime import date, datetime, time, timedelta, timezone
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

# Orden habitual de las guardias semanales y miércoles en el que empieza una vuelta completa.
ROTATION_ORDER = [
    "inmaculada_sanchez_guerrero",
    "asuncion_jimenez_martin_neble",
    "ana_abad_pallero",
    "mateo_hinojal",
    "virginia_marcos_jerez",
    "rivero_moreno_ana_ma",
]
ROTATION_ANCHOR = date(2026, 11, 25)
ROTATION_WEEKS_AHEAD = 6

# Franja en la que el COF distingue la farmacia de guardia. Fuera de ella hay otras abiertas
# (p. ej. Asunción Jiménez, todos los días hasta las 22:00) que no son la de guardia.
GUARD_START = time(22, 0)
GUARD_END = time(9, 30)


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


def is_guard_time(now_madrid: Optional[datetime] = None) -> bool:
    """
    True entre las 22:00 y las 9:30 (hora de Madrid), cuando solo atiende la farmacia de guardia.
    La madrugada del miércoles no cuenta: el COF ya muestra la farmacia entrante, pero nuestro turno
    cambia a las 9:30, y se apuntaría a la semana que acaba. Lo confirma la consulta de esa noche.
    """
    now = now_madrid or _now_madrid()
    if now.weekday() == 2 and now.time() < GUARD_END:
        return False
    return now.time() >= GUARD_START or now.time() < GUARD_END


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
            if rs == start_iso:
                continue
            if re_ < cutoff_iso:
                continue
            schedule.append(dict(r))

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


def _rotation_index(start_day: date) -> int:
    return ((start_day - ROTATION_ANCHOR).days // 7) % len(ROTATION_ORDER)


def rotation_offset(pharmacies: list[dict], current_start: date) -> int:
    """
    Desfase de la rueda respecto al orden habitual, según los turnos ya confirmados.
    Solo se acepta un desfase si lo comparten dos semanas confirmadas seguidas: así un cambio
    puntual entre farmacias no altera las semanas siguientes, pero un cambio permanente sí.
    """
    offsets: dict[date, int] = {}
    for p in pharmacies:
        if p.get("id") not in ROTATION_ORDER:
            continue
        for r in p.get("schedule", []):
            start_day = date.fromisoformat(r["startDate"])
            if r.get("estimated") or start_day > current_start:
                continue
            offsets[start_day] = (
                ROTATION_ORDER.index(p["id"]) - _rotation_index(start_day)
            ) % len(ROTATION_ORDER)

    for start_day in sorted(offsets, reverse=True):
        if offsets.get(start_day - timedelta(days=7)) == offsets[start_day]:
            return offsets[start_day]
    return 0


def fill_with_rotation(data: dict, now_madrid: Optional[datetime] = None) -> dict:
    """Recalcula con la rueda el turno vigente y los siguientes que el COF aún no ha confirmado."""
    current_start, _ = current_shift_range(now_madrid)
    current_iso = current_start.isoformat()

    pharmacies = []
    for base in data.get("pharmacies", []):
        entry = dict(base)
        entry["schedule"] = [
            dict(r)
            for r in base.get("schedule", [])
            if not (r.get("estimated") and r.get("startDate", "") >= current_iso)
        ]
        pharmacies.append(entry)

    by_id = {p.get("id"): p for p in pharmacies}
    offset = rotation_offset(pharmacies, current_start)
    for week in range(ROTATION_WEEKS_AHEAD + 1):
        start_day = current_start + timedelta(days=7 * week)
        start_iso = start_day.isoformat()
        if any(
            r.get("startDate", "") <= start_iso < r.get("endDate", "")
            for p in pharmacies
            for r in p["schedule"]
        ):
            continue
        duty_id = ROTATION_ORDER[(_rotation_index(start_day) + offset) % len(ROTATION_ORDER)]
        if duty_id not in by_id:
            print(f"  ⚠️ La farmacia '{duty_id}' de la rueda no existe en pharmacies.json.")
            continue
        by_id[duty_id]["schedule"].append({
            "startDate": start_iso,
            "endDate": (start_day + timedelta(days=7)).isoformat(),
            "estimated": True,
        })

    for p in pharmacies:
        p["schedule"].sort(key=lambda r: r.get("startDate", ""))
    return {**data, "pharmacies": pharmacies}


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

    cof_duty_id = None
    if is_guard_time():
        cof_duty_id = fetch_cofcaceres_duty_pharmacy(session, current_data.get("pharmacies", []))
    else:
        print("ℹ️ A esta hora el COF no permite saber la guardia del turno vigente; no se consulta.")

    updated_data = current_data
    if cof_duty_id:
        if existing_duty_id and cof_duty_id != existing_duty_id:
            print(f"🔁 El COF corrige el turno vigente: {existing_duty_id} -> {cof_duty_id}")
        updated_data = apply_shift_update(current_data, cof_duty_id)
    else:
        print("ℹ️ Turno vigente sin confirmar ahora; se conserva el registrado o el previsto por la rueda.")
    updated_data = fill_with_rotation(updated_data)

    if (
        not args.force
        and updated_data["pharmacies"] == current_data.get("pharmacies")
        and updated_data.get("source_url") == current_data.get("source_url")
    ):
        print("✅ Turnos sin cambios. 0 cambios.")
        return

    updated_data["updated_at"] = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
    save_json(json_path, updated_data)


if __name__ == "__main__":
    main()
