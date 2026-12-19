#!/usr/bin/env python3
"""
Pharmacy Duty Updater for Navalmorapp
Scrapes the pharmacy schedule image, checks SHA-256 hash to skip unchanged images,
uses Gemini with Structured Outputs to extract only schedule + notes, validates
dates strictly, and merges onto static pharmacy data.
"""

import argparse
import hashlib
import json
import os
import re
import sys
import unicodedata
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from bs4 import BeautifulSoup
from PIL import Image
from pydantic import BaseModel, Field
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Asegurar salida UTF-8
try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
except AttributeError:
    pass

# Cargar variables de entorno locales si existe .env
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOTENV_PATH = os.path.join(BASE_DIR, ".env")
if os.path.exists(DOTENV_PATH):
    with open(DOTENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            if "=" in line and not line.strip().startswith("#"):
                key, val = line.strip().split("=", 1)
                os.environ.setdefault(key.strip(), val.strip())

# Configuración
URL_FARMACIAS = "https://puntodeencuentronavalmoral.es/farmacias-de-guardia-en-navalmoral-de-la-mata/"
COF_CACERES_URL = "https://farmacias.cofcaceres.es/buscar-farmacias-por-municipios"
COF_MUNICIPIO_NAVALMORAL = "114"
ROOT_JSON_PATH = os.path.join(BASE_DIR, "pharmacies.json")
ASSETS_JSON_PATH = os.path.join(BASE_DIR, "assets", "pharmacy", "pharmacies.json")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")

COF_NAME_TO_ID = {
    "abad pallero": "ana_abad_pallero",
    "jimenez martin": "asuncion_jimenez_martin_neble",
    "mateo hinojal": "mateo_hinojal",
    "rivero moreno": "rivero_moreno_ana_ma",
    "sanchez guerrero": "inmaculada_sanchez_guerrero",
    "marcos jerez": "virginia_marcos_jerez",
}

GEMINI_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
    "gemini-3.8-flash",
]


# --- Esquemas Pydantic para Structured Outputs ---

class DutyRangeSchema(BaseModel):
    startDate: str = Field(description="Fecha inicio de guardia inclusiva en formato YYYY-MM-DD (miércoles)")
    endDate: str = Field(description="Fecha fin de guardia exclusiva en formato YYYY-MM-DD (miércoles siguiente)")


class PharmacyScheduleUpdate(BaseModel):
    id: str = Field(description="ID exacto de la farmacia según la lista proporcionada")
    schedule: list[DutyRangeSchema] = Field(default_factory=list, description="Turnos de guardia de esta farmacia")
    notes: Optional[str] = Field(default=None, description="Observaciones específicas si aparecen en la imagen")


class PharmaciesScheduleResponse(BaseModel):
    pharmacies: list[PharmacyScheduleUpdate]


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
        )
    })
    return session


def resolve_json_path() -> str:
    if os.path.exists(ROOT_JSON_PATH):
        return ROOT_JSON_PATH
    if os.path.exists(ASSETS_JSON_PATH):
        return ASSETS_JSON_PATH
    return ROOT_JSON_PATH


MESES = {
    "enero": 1, "febrero": 2, "marzo": 3, "abril": 4, "mayo": 5, "junio": 6,
    "julio": 7, "agosto": 8, "septiembre": 9, "octubre": 10, "noviembre": 11, "diciembre": 12,
}


def _extract_end_date_from_candidate(alt: str, src: str) -> Optional[datetime]:
    """Intenta deducir la fecha fin del calendario desde el texto alt o el nombre/ruta de la imagen."""
    # 1. Buscar "al DD de MES [de YYYY]" en el alt (ej. "del 25 de noviembre de 2026 al 6 de enero de 2027")
    alt_lower = (alt or "").lower()
    m_end = re.search(r"\bal\s+(\d{1,2})\s+de\s+([a-záéíóúñ]+)(?:\s+de\s+(\d{4}))?", alt_lower)
    if m_end:
        day = int(m_end.group(1))
        month = MESES.get(m_end.group(2))
        if month:
            if m_end.group(3):
                year = int(m_end.group(3))
            else:
                # Buscar cualquier año en el alt o usar año actual
                years = re.findall(r"\b(20\d{2})\b", alt_lower)
                year = int(years[-1]) if years else datetime.now().year
            try:
                return datetime(year, month, day)
            except ValueError:
                pass

    # 2. Buscar patrón YYMMDD-YYMMDD en el nombre de archivo (ej. 261125-270106)
    m_file = re.search(r"(\d{6})-(\d{6})", src or "")
    if m_file:
        try:
            return datetime.strptime(m_file.group(2), "%y%m%d")
        except ValueError:
            pass

    # 3. Fallback a la carpeta de subida de WordPress /uploads/YYYY/MM/
    m_wp = re.search(r"/uploads/(20\d{2})/(\d{2})/", src or "")
    if m_wp:
        try:
            return datetime(int(m_wp.group(1)), int(m_wp.group(2)), 28)
        except ValueError:
            pass

    return None


def scrape_image_urls(session: requests.Session) -> list[str]:
    """Busca las imágenes vigentes/más recientes del calendario de farmacias en la web."""
    print("🔍 Scraping web en busca de las imágenes del calendario...")
    try:
        response = session.get(URL_FARMACIAS, timeout=15)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")

        content_div = soup.find("div", class_="entry-content") or soup
        candidates: list[tuple[Optional[datetime], int, str, str]] = []
        seen_urls: set[str] = set()

        # Estrategia 1: Todas las imágenes relevantes por alt
        for idx, img in enumerate(content_div.find_all("img")):
            alt = (img.get("alt") or "").strip()
            alt_lower = alt.lower()
            src = (img.get("data-src") or img.get("src") or "").strip()
            if not src or src.startswith("data:") or src in seen_urls:
                continue
            if ("farmacias" in alt_lower or "guardia" in alt_lower) and "navalmoral" in alt_lower:
                seen_urls.add(src)
                end_dt = _extract_end_date_from_candidate(alt, src)
                candidates.append((end_dt, idx, src, alt))

        # Estrategia 2: Si no hubo coincidencias por alt, coger las imágenes del contenido principal
        if not candidates:
            for idx, img in enumerate(content_div.find_all("img")):
                src = (img.get("data-src") or img.get("src") or "").strip()
                if not src or src.startswith("data:") or src in seen_urls:
                    continue
                seen_urls.add(src)
                alt = (img.get("alt") or "").strip()
                end_dt = _extract_end_date_from_candidate(alt, src)
                candidates.append((end_dt, idx, src, alt))

        if not candidates:
            print("❌ No se encontró ninguna imagen candidata.")
            return []

        today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        # Preferir todas las imágenes cuya fecha fin sea hoy o futura (cubre periodos en transición)
        active = [c for c in candidates if c[0] is not None and c[0] >= today]
        if active:
            active.sort(key=lambda c: (c[0], c[1]))
            selected = active
        else:
            # Si ninguna tiene fecha futura parseable, elegir la de fecha más reciente (o la última en la página)
            candidates.sort(key=lambda c: (c[0] or datetime.min, c[1]))
            selected = [candidates[-1]]

        urls = []
        for end_dt, _idx, src, alt in selected:
            end_label = end_dt.strftime("%Y-%m-%d") if end_dt else "fecha desconocida"
            print(f"✅ Imagen seleccionada (fin {end_label}): {src}")
            if alt:
                print(f"   alt: {alt}")
            urls.append(src)

        return urls
    except Exception as e:
        print(f"⚠️ Error scraping web: {e}")
        return []


def download_image_bytes(session: requests.Session, url: str) -> Optional[bytes]:
    """Descarga los bytes originales de la imagen."""
    print("⬇️ Descargando imagen...")
    try:
        response = session.get(url, timeout=15)
        response.raise_for_status()
        # Verificar que es una imagen válida
        Image.open(BytesIO(response.content)).verify()
        return response.content
    except Exception as e:
        print(f"⚠️ Error descargando imagen: {e}")
        return None


def extract_schedules_with_gemini(images_bytes: list[bytes], current_json: dict) -> Optional[PharmaciesScheduleResponse]:
    """Usa Gemini con Structured Outputs para extraer solo schedule y notes de una o más imágenes vigentes."""
    print(f"🤖 Procesando {len(images_bytes)} imagen(es) con Gemini (Structured Outputs)...")

    if not GEMINI_API_KEY:
        print("❌ Error: GEMINI_API_KEY no configurada.")
        return None

    from google import genai
    from google.genai import types

    client = genai.Client(api_key=GEMINI_API_KEY)
    images = [Image.open(BytesIO(b)) for b in images_bytes]
    current_year = datetime.now().year
    today_iso = datetime.now().strftime("%Y-%m-%d")

    # Solo enviamos catálogo mínimo de referencia (id, name, address) para evitar que reescriba datos estáticos
    pharmacy_catalog = [
        {"id": p["id"], "name": p["name"], "address": p["address"]}
        for p in current_json.get("pharmacies", [])
    ]

    prompt = f"""Eres un asistente encargado de extraer los turnos de farmacias de guardia de Navalmoral de la Mata a partir de las imágenes adjuntas.
Fecha actual de referencia: {today_iso} (año actual: {current_year}).

Catálogo oficial de farmacias (DEBE usarse el campo `id` exacto):
{json.dumps(pharmacy_catalog, indent=2, ensure_ascii=False)}

REGLAS ESTRICTAS:
1. Analiza todas las imágenes proporcionadas con el calendario de farmacias de guardia.
2. Para cada farmacia del catálogo, extrae todas las fechas de guardia que aparezcan en las imágenes (sin duplicados).
3. Si alguna farmacia tiene observaciones/notas en la imagen (cambios de horario, turnos compartidos, etc.), inclúyelas en `notes`. Si no, deja `notes` en null.
4. REGLA DE FECHAS:
   - El cambio de turno se produce los MIÉRCOLES a las 9:30.
   - `startDate` es INCLUSIVO (el miércoles que empieza el turno).
   - `endDate` es EXCLUSIVO (el miércoles siguiente en que empieza la siguiente farmacia).
   - Ejemplo: si la imagen dice "4 al 11 de febrero", devuelve startDate="{current_year}-02-04", endDate="{current_year}-02-11".
   - El `endDate` de un turno DEBE coincidir exactamente con el `startDate` del turno consecutivo.
5. Usa el año correcto ({current_year}, o {current_year + 1} si la imagen muestra meses del año siguiente como enero en diciembre)."""

    config = types.GenerateContentConfig(
        response_mime_type="application/json",
        response_schema=PharmaciesScheduleResponse,
        temperature=0.0,
    )

    for model_name in GEMINI_MODELS:
        try:
            print(f"  🔄 Intentando con modelo: {model_name}...")
            response = client.models.generate_content(
                model=model_name,
                contents=[prompt, *images],
                config=config,
            )
            if response.parsed is not None:
                print(f"  ✅ ¡Éxito con {model_name}!")
                return response.parsed
            if response.text:
                parsed = PharmaciesScheduleResponse.model_validate_json(response.text)
                print(f"  ✅ ¡Éxito (JSON validado) con {model_name}!")
                return parsed
        except Exception as e:
            print(f"  ⚠️ {model_name} falló: {e}")

    print("❌ Todos los modelos de Gemini fallaron.")
    return None


def merge_and_validate(
    current_data: dict,
    extracted: PharmaciesScheduleResponse,
    image_hash: str,
    image_url: str,
) -> Optional[dict]:
    """Fusiona schedule + notes sobre los datos estáticos maestros y valida coherencia."""
    existing_pharmacies = current_data.get("pharmacies", [])
    if not existing_pharmacies:
        print("❌ El archivo pharmacies.json actual no contiene farmacias base.")
        return None

    updates_by_id = {item.id: item for item in extracted.pharmacies}
    valid_ids = {p["id"] for p in existing_pharmacies}
    unknown_ids = set(updates_by_id.keys()) - valid_ids
    if unknown_ids:
        print(f"⚠️ IDs desconocidos devueltos por IA (se ignorarán): {unknown_ids}")

    total_ranges = 0
    all_intervals: list[tuple[datetime, datetime, str]] = []
    merged_pharmacies = []

    for base in existing_pharmacies:
        pid = base["id"]
        update = updates_by_id.get(pid)

        validated_schedule = []
        if update:
            for rng in update.schedule:
                try:
                    start_dt = datetime.strptime(rng.startDate, "%Y-%m-%d")
                    end_dt = datetime.strptime(rng.endDate, "%Y-%m-%d")
                except ValueError:
                    print(f"❌ Fecha con formato inválido para {pid}: {rng.startDate} -> {rng.endDate}")
                    return None

                delta_days = (end_dt - start_dt).days
                if delta_days <= 0 or delta_days > 14:
                    print(f"❌ Rango de días inválido ({delta_days} días) para {pid}: {rng.startDate} -> {rng.endDate}")
                    return None

                if start_dt.weekday() != 2 or end_dt.weekday() != 2:
                    print(f"⚠️ Aviso: turno de {pid} no cae en miércoles ({rng.startDate} -> {rng.endDate})")

                validated_schedule.append({"startDate": rng.startDate, "endDate": rng.endDate})
                all_intervals.append((start_dt, end_dt, pid))
                total_ranges += 1

        # Preservar datos estáticos intactos (id, name, address, phone)
        merged_entry = {
            "id": base["id"],
            "name": base["name"],
            "address": base["address"],
            "phone": base["phone"],
        }

        # Notas: usar nuevas si existen; si la IA no devuelve nota pero existía nota fija y no se actualizó, limpiar si None
        note = update.notes.strip() if (update and update.notes and update.notes.strip()) else None
        if note:
            merged_entry["notes"] = note

        # Ordenar turnos cronológicamente
        validated_schedule.sort(key=lambda r: r["startDate"])
        merged_entry["schedule"] = validated_schedule
        merged_pharmacies.append(merged_entry)

    if total_ranges == 0:
        print("❌ Validación fallida: la IA no extrajo ningún turno válido. No se sobrescribirá el JSON.")
        return None

    # Comprobar huecos o solapamientos entre turnos consecutivos (solo aviso)
    all_intervals.sort(key=lambda x: x[0])
    for i in range(len(all_intervals) - 1):
        _, end_a, pid_a = all_intervals[i]
        start_b, _, pid_b = all_intervals[i + 1]
        if end_a != start_b:
            print(f"⚠️ Aviso de continuidad entre {pid_a} (fin {end_a.date()}) y {pid_b} (inicio {start_b.date()})")

    now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
    return {
        "updated_at": now_iso,
        "source_image_url": image_url,
        "source_image_hash": image_hash,
        "pharmacies": merged_pharmacies,
    }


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
    """Devuelve el ID de la farmacia que cubre el turno actual en pharmacies.json, o None si está caducado."""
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
    Devuelve el ID interno de la farmacia o None si no se puede determinar con certeza.
    """
    print("🏥 Consultando respaldo oficial en COF Cáceres...")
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


def apply_cofcaceres_fallback(current_data: dict, duty_id: str, now_madrid: Optional[datetime] = None) -> dict:
    """Inserta o actualiza el turno vigente (miércoles -> miércoles) con el resultado oficial del COF Cáceres."""
    start_day, end_day = current_shift_range(now_madrid)
    start_iso = start_day.isoformat()
    end_iso = end_day.isoformat()

    updated_pharmacies = []
    for base in current_data.get("pharmacies", []):
        entry = dict(base)
        schedule = [
            r for r in base.get("schedule", [])
            if not (r.get("startDate") == start_iso and r.get("endDate") == end_iso)
        ]
        if base.get("id") == duty_id:
            schedule.append({"startDate": start_iso, "endDate": end_iso})
        schedule.sort(key=lambda r: r.get("startDate", ""))
        entry["schedule"] = schedule
        updated_pharmacies.append(entry)

    now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
    result = dict(current_data)
    result["updated_at"] = now_iso
    result["fallback_source"] = COF_CACERES_URL
    result["pharmacies"] = updated_pharmacies
    return result


def save_json(json_path: str, payload: dict) -> None:
    try:
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=4, ensure_ascii=False)
        print(f"💾 {os.path.basename(json_path)} guardado con éxito.")
    except Exception as e:
        print(f"❌ Error guardando JSON: {e}")
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Actualizador de farmacias de guardia")
    parser.add_argument("--force", action="store_true", help="Forzar reprocesamiento aunque la imagen no haya cambiado")
    parser.add_argument("--check-cof", action="store_true", help="Consultar también COF Cáceres para verificar el turno vigente")
    args = parser.parse_args()

    json_path = resolve_json_path()
    if not os.path.exists(json_path):
        print(f"❌ No se encuentra el archivo {json_path}")
        print(f"📂 Directorio actual (cwd): {os.getcwd()}")
        sys.exit(1)

    with open(json_path, "r", encoding="utf-8") as f:
        current_data = json.load(f)

    session = build_http_session()
    updated_from_image = False

    # 1. Fuente principal: cartel multi-semana en Punto de Encuentro (Gemini Structured Outputs)
    img_urls = scrape_image_urls(session)
    if img_urls:
        images_bytes = []
        for url in img_urls:
            b = download_image_bytes(session, url)
            if b:
                images_bytes.append(b)

        if images_bytes:
            hasher = hashlib.sha256()
            for b in images_bytes:
                hasher.update(b)
            image_hash = hasher.hexdigest()

            if not args.force and current_data.get("source_image_hash") == image_hash:
                print("✅ La imagen del calendario no ha cambiado. Omitiendo llamada a Gemini (0 tokens).")
            else:
                extracted = extract_schedules_with_gemini(images_bytes, current_data)
                if extracted:
                    updated_data = merge_and_validate(current_data, extracted, image_hash, img_urls[-1])
                    if updated_data:
                        current_data = updated_data
                        updated_from_image = True
                        save_json(json_path, current_data)
                    else:
                        print("⚠️ Validación fallida: se conserva el pharmacies.json anterior.")
                else:
                    print("⚠️ No se pudo extraer el calendario con IA.")
    else:
        print("ℹ️ No se encontró imagen nueva en Punto de Encuentro.")

    # 2. Respaldo oficial automático (COF Cáceres) si el JSON actual NO cubre la semana vigente
    #    (o verificación informativa cuando se solicita --check-cof).
    active_duty_id = find_active_duty_in_data(current_data)
    if active_duty_id is None:
        print("⚠️ pharmacies.json no cubre el turno vigente. Activando respaldo oficial COF Cáceres...")
        cof_duty_id = fetch_cofcaceres_duty_pharmacy(session, current_data.get("pharmacies", []))
        if cof_duty_id:
            fallback_data = apply_cofcaceres_fallback(current_data, cof_duty_id)
            save_json(json_path, fallback_data)
        else:
            print("⚠️ Respaldo COF Cáceres no pudo determinar la guardia actual; se conserva el JSON anterior.")
    elif args.check_cof:
        cof_duty_id = fetch_cofcaceres_duty_pharmacy(session, current_data.get("pharmacies", []))
        if cof_duty_id:
            if cof_duty_id == active_duty_id:
                print(f"✅ Verificación COF Cáceres coincide con pharmacies.json ({active_duty_id}).")
            else:
                print(
                    f"⚠️ Discrepancia detectada: pharmacies.json indica '{active_duty_id}', "
                    f"pero COF Cáceres marca '{cof_duty_id}' como de guardia."
                )
    elif not updated_from_image:
        print(f"ℹ️ Turno vigente ya cubierto en pharmacies.json ({active_duty_id}).")


if __name__ == "__main__":
    main()
