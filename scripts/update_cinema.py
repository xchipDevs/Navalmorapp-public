#!/usr/bin/env python3
"""
Cinema Data Updater for Navalmorapp
Scrapes cinema website (Kinetike + TiétarTeVe fallback), uses Gemini AI with
Structured Outputs only for new/uncached titles, enriches with TMDB, and
generates cinema_data.json only when the schedule actually changes.
"""

import argparse
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional

import requests
import urllib3
from bs4 import BeautifulSoup
from pydantic import BaseModel, Field
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Asegurar salida UTF-8 para evitar errores con emojis en Windows/CI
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
KINETIKE_URL = "https://kinetike.com:83/views/init.aspx?cine=NAVALMORALDELAMATA"
TIETARTEVE_URL = "https://tietarteve.com/cine-navalmoral/"
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
TMDB_API_KEY = os.getenv("TMDB_API_KEY")
TMDB_READ_TOKEN = os.getenv("TMDB_READ_ACCESS_TOKEN") or os.getenv("TMDB_READ_TOKEN")
OUTPUT_FILE = os.path.join(BASE_DIR, "cinema_data.json")

# Modelos ordenados de más moderno/eficiente a fallback (sin modelos retirados 2.0/2.5)
GEMINI_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
    "gemini-3.8-flash",
]

DIAS_SEMANA = {
    0: "Lunes",
    1: "Martes",
    2: "Miércoles",
    3: "Jueves",
    4: "Viernes",
    5: "Sábado",
    6: "Domingo",
}

MESES_NUM_A_NOMBRE = {
    1: "enero",
    2: "febrero",
    3: "marzo",
    4: "abril",
    5: "mayo",
    6: "junio",
    7: "julio",
    8: "agosto",
    9: "septiembre",
    10: "octubre",
    11: "noviembre",
    12: "diciembre",
}

MESES_NOMBRE_A_NUM = {v: k for k, v in MESES_NUM_A_NOMBRE.items()}


# --- Esquemas Pydantic para Structured Outputs ---

class DayShowtimesSchema(BaseModel):
    date_iso: str = Field(description="Fecha en formato YYYY-MM-DD (ej. 2026-05-22)")
    times: list[str] = Field(description="Horas de sesión en formato HH:MM 24h (ej. ['18:00', '20:15'])")


class ExtractedMovieSchema(BaseModel):
    title: str = Field(description="Título limpio de la película en español")
    showtimes: list[DayShowtimesSchema] = Field(default_factory=list)
    synopsis: Optional[str] = Field(default=None, description="Argumento o sinopsis si aparece")
    duration: Optional[str] = Field(default=None, description="Duración (ej. '105 min')")
    trailer: Optional[str] = Field(default=None, description="URL de YouTube del tráiler si aparece")


class ExtractedMoviesResponse(BaseModel):
    movies: list[ExtractedMovieSchema]


class CleanedTitleItem(BaseModel):
    raw_title: str = Field(description="Título original exacto recibido")
    clean_title: str = Field(description="Título limpio de la película en español")


class CleanedTitlesResponse(BaseModel):
    titles: list[CleanedTitleItem]


# --- Utilidades HTTP y de fechas ---

def build_http_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.8,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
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


def format_spanish_date(dt: datetime) -> str:
    """Formatea una fecha con año incluido: 'Viernes 22 de mayo de 2026'."""
    return f"{DIAS_SEMANA[dt.weekday()]} {dt.day} de {MESES_NUM_A_NOMBRE[dt.month]} de {dt.year}"


def parse_spanish_date(date_str: str) -> datetime:
    """Convierte 'Viernes 22 de mayo de 2026' o 'YYYY-MM-DD' a datetime para ordenar."""
    try:
        # Formato ISO directo
        iso_match = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", date_str.strip())
        if iso_match:
            return datetime(int(iso_match.group(1)), int(iso_match.group(2)), int(iso_match.group(3)))

        parts = date_str.lower().split()
        day = None
        month = None
        year = None

        for part in parts:
            if part.isdigit():
                val = int(part)
                if len(part) == 4:
                    year = val
                elif day is None and 1 <= val <= 31:
                    day = val
            elif part in MESES_NOMBRE_A_NUM:
                month = MESES_NOMBRE_A_NUM[part]

        if day is None or month is None:
            return datetime.max

        if year is None:
            now = datetime.now()
            year = now.year
            # Manejo de cambio de año (ej. en diciembre ver enero del año siguiente)
            if now.month == 12 and month == 1:
                year += 1
            elif now.month == 1 and month == 12:
                year -= 1

        return datetime(year, month, day)
    except Exception:
        return datetime.max


def normalize_key(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip().lower())


def regex_clean_title(raw_title: str) -> str:
    """Limpieza básica determinista como fallback sin IA."""
    cleaned = re.sub(
        r"\b(cine|navalmoral|horarios?|sesiones?|dig|digital|esp|v\.?o\.?s\.?e\.?|3d|2d|atmos)\b",
        "",
        raw_title,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(r"\([^)]*\)|\[[^\]]*\]", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" -–—:|")
    return cleaned or raw_title.strip()


def compute_schedule_hash(movies: list[dict]) -> str:
    """Calcula un hash determinista de títulos crudos + horarios para detectar cambios reales."""
    canonical = []
    for m in sorted(movies, key=lambda x: normalize_key(x.get("title", ""))):
        showtimes = {
            day: sorted(times)
            for day, times in sorted(m.get("showtimes", {}).items(), key=lambda kv: parse_spanish_date(kv[0]))
        }
        canonical.append({
            "title": m.get("title", "").strip(),
            "showtimes": showtimes,
        })
    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def load_existing_data() -> dict:
    if not os.path.exists(OUTPUT_FILE):
        return {}
    try:
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"⚠️ No se pudo leer el JSON existente ({e}), se regenerará completo.")
        return {}


def build_existing_movie_cache(existing_data: dict) -> dict[str, dict]:
    """Mapea títulos (crudo y limpio) de la ejecución anterior para reutilizar metadatos TMDB."""
    cache: dict[str, dict] = {}
    for m in existing_data.get("movies", []):
        if not m.get("title"):
            continue
        cache[normalize_key(m["title"])] = m
        if m.get("rawTitle"):
            cache[normalize_key(m["rawTitle"])] = m
    return cache


# --- Scraping ---

def scrape_kinetike(session: requests.Session) -> str:
    """Descarga la cartelera de Kinetike para los próximos 7 días."""
    print("🌐 Iniciando scraping desde Kinetike (7 días)...")
    # Kinetike en puerto 83 suele tener certificado autofirmado/caducado
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    combined_html = []

    try:
        print("  📅 Consultando cartelera del día 1 (Hoy)...")
        res = session.get(KINETIKE_URL, verify=False, timeout=15)
        res.raise_for_status()
        current_html = res.text
        current_url = res.url
        combined_html.append(current_html)

        for i in range(2, 8):
            print(f"  📅 Consultando cartelera del día {i}...")
            soup = BeautifulSoup(current_html, "html.parser")
            vs_input = soup.select_one("#__VIEWSTATE")
            ev_input = soup.select_one("#__EVENTVALIDATION")

            data = {
                "__EVENTTARGET": "",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": vs_input["value"] if vs_input and vs_input.has_attr("value") else "",
                "__EVENTVALIDATION": ev_input["value"] if ev_input and ev_input.has_attr("value") else "",
                "imgSiguiente.x": "15",
                "imgSiguiente.y": "15",
            }

            post_res = session.post(current_url, data=data, verify=False, timeout=15)
            post_res.raise_for_status()
            current_html = post_res.text
            combined_html.append(current_html)
    except Exception as e:
        print(f"  ⚠️ Error durante el volcado de Kinetike: {e}")

    full_html = "\n".join(combined_html)
    if not full_html.strip():
        raise RuntimeError("No se pudo conectar a Kinetike en ninguno de los días")

    return full_html


def parse_kinetike_movies(html: str) -> list[dict]:
    """Parsea el HTML de Kinetike y extrae películas y horarios (con año incluido)."""
    print("📜 Parseando HTML de Kinetike...")
    soup = BeautifulSoup(html, "html.parser")

    movies_dict: dict[str, dict] = {}
    panels = soup.select(".panel_peli")
    if not panels:
        print("❌ No se encontraron contenedores '.panel_peli'")
        return []

    print(f"  📊 {len(panels)} elementos panel_peli encontrados en la semana")

    for panel in panels:
        poster_input = panel.select_one('input[type="image"], img')
        if not poster_input:
            continue

        title = poster_input.get("alt", "").strip()
        poster_src = poster_input.get("src", "")

        if not title or "logo" in title.lower():
            continue

        if poster_src and not poster_src.startswith("http"):
            poster_src = f"https://kinetike.com:83/views/{poster_src}"

        if title not in movies_dict:
            print(f"🎬 Encontrada: {title}")
            movies_dict[title] = {
                "title": title,
                "poster": poster_src,
                "showtimes": {},
                "synopsis": None,
                "duration": None,
                "trailer": None,
            }

        movie = movies_dict[title]
        html_str = str(panel)
        matches = re.finditer(
            r'fecha=(\d{2}/\d{2}/\d{4})(?:&|&amp;)hora=(\d{1,2}:\d{2})(?:&|&amp;)sala=([^&"\']+)',
            html_str,
        )

        for match in matches:
            fecha_str, hora, _sala = match.groups()
            try:
                dt = datetime.strptime(fecha_str, "%d/%m/%Y")
                day_key = format_spanish_date(dt)
                # Normalizar hora a HH:MM (ej. 9:30 -> 09:30)
                h_part, m_part = hora.split(":")
                hora_norm = f"{int(h_part):02d}:{m_part}"

                movie["showtimes"].setdefault(day_key, [])
                if hora_norm not in movie["showtimes"][day_key]:
                    movie["showtimes"][day_key].append(hora_norm)
            except Exception as e:
                print(f"  ⚠️ Error parseando fecha {fecha_str}: {e}")

    movies = [m for m in movies_dict.values() if m.get("showtimes")]
    print(f"✅ {len(movies)} películas únicas parseadas en total")
    return movies


def call_gemini_structured(contents, schema_cls: type[BaseModel]):
    """Ejecuta una llamada estructurada a Gemini recorriendo los modelos modernos."""
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY no configurada")

    from google import genai
    from google.genai import types

    client = genai.Client(api_key=GEMINI_API_KEY)
    config = types.GenerateContentConfig(
        response_mime_type="application/json",
        response_schema=schema_cls,
        temperature=0.0,
    )

    last_error = None
    for model_name in GEMINI_MODELS:
        try:
            print(f"  🔄 Llamando a Gemini ({model_name})...")
            response = client.models.generate_content(
                model=model_name,
                contents=contents,
                config=config,
            )
            if response.parsed is not None:
                print(f"  ✅ Respuesta estructurada obtenida con {model_name}")
                return response.parsed
            if response.text:
                parsed = schema_cls.model_validate_json(response.text)
                print(f"  ✅ Respuesta JSON validada con {model_name}")
                return parsed
        except Exception as e:
            last_error = e
            print(f"  ⚠️ {model_name} falló: {e}")

    raise RuntimeError(f"Todos los modelos de Gemini fallaron: {last_error}")


def scrape_tietarteve_fallback(session: requests.Session) -> list[dict]:
    """Fallback a TiétarTeVe usando Gemini con Structured Outputs."""
    print("🌐 Iniciando fallback desde TiétarTeVe...")

    try:
        res = session.get(TIETARTEVE_URL, timeout=15)
        res.raise_for_status()
        soup = BeautifulSoup(res.text, "html.parser")

        content_div = soup.select_one(".td-page-content, .entry-content")
        raw_text = content_div.get_text("\n") if content_div else (soup.body.get_text("\n") if soup.body else "")
        clean_text = "\n".join(line.strip() for line in raw_text.splitlines() if line.strip())

        if len(clean_text) < 100:
            raise ValueError("El contenido de TiétarTeVe está vacío o es demasiado corto")

        today_iso = datetime.now().strftime("%Y-%m-%d")
        prompt = f"""Analiza el siguiente texto de la programación del Cine Navalmoral (TiétarTeVe) y extrae únicamente las películas de la cartelera actual.
Fecha actual de referencia: {today_iso}.

REGLAS:
1. Extrae cada película en cartelera actual (omite semanas pasadas).
2. Usa fechas ISO exactas YYYY-MM-DD en `date_iso` (deduce el año correcto a partir del texto y de la fecha de referencia {today_iso}).
3. Formatea las horas en 24h HH:MM (ej. "18:00", "20:15").
4. Incluye sinopsis, duración y URL de tráiler de YouTube si aparecen en el texto.

Texto de entrada:
\"\"\"{clean_text}\"\"\""""

        parsed: ExtractedMoviesResponse = call_gemini_structured(prompt, ExtractedMoviesResponse)

        formatted_movies = []
        for item in parsed.movies:
            showtimes_map: dict[str, list[str]] = {}
            for day_entry in item.showtimes:
                dt = parse_spanish_date(day_entry.date_iso)
                if dt == datetime.max:
                    continue
                day_key = format_spanish_date(dt)
                valid_times = [t.replace(".", ":") for t in day_entry.times if re.match(r"^\d{1,2}[:.]\d{2}$", t)]
                if valid_times:
                    showtimes_map.setdefault(day_key, [])
                    for t in valid_times:
                        h_part, m_part = t.split(":")
                        t_norm = f"{int(h_part):02d}:{m_part}"
                        if t_norm not in showtimes_map[day_key]:
                            showtimes_map[day_key].append(t_norm)

            if item.title and showtimes_map:
                formatted_movies.append({
                    "title": item.title.strip(),
                    "title_clean": item.title.strip(),
                    "poster": None,
                    "showtimes": showtimes_map,
                    "synopsis": item.synopsis,
                    "duration": item.duration,
                    "trailer": item.trailer,
                })

        print(f"✅ {len(formatted_movies)} películas extraídas desde TiétarTeVe")
        return formatted_movies
    except Exception as e:
        print(f"⚠️ Error durante el fallback de TiétarTeVe: {e}")
        return []


# --- Limpieza de títulos y enriquecimiento TMDB ---

def clean_titles_with_ai(movies: list[dict], existing_cache: dict[str, dict]) -> list[dict]:
    """Limpia solo los títulos nuevos/no cacheados usando Gemini Structured Outputs."""
    to_clean = []
    for movie in movies:
        if movie.get("title_clean"):
            continue
        cached = existing_cache.get(normalize_key(movie["title"]))
        if cached and cached.get("title"):
            movie["title_clean"] = cached["title"]
            print(f"  ⚡ Título reutilizado de caché: {movie['title']} → {movie['title_clean']}")
        else:
            to_clean.append(movie)

    if not to_clean:
        print("✅ Todos los títulos ya estaban limpios o cacheados (0 llamadas a Gemini).")
        return movies

    print(f"🤖 Limpiando {len(to_clean)} título(s) nuevo(s) con Gemini...")
    titles_text = "\n".join(f"- {m['title']}" for m in to_clean)
    prompt = f"""Limpia esta lista de títulos de películas de una cartelera de cine en España.
Elimina palabras técnicas o de sala ("Cine", "Navalmoral", "Horarios", "ESP", "DIG", "DIGITAL", "3D", "2D", "VOSE", "V.O.S.E.", fechas, horas) y deja únicamente el título comercial oficial de la película en español.
Devuelve el campo `raw_title` exactamente igual a la entrada y `clean_title` con el título limpio.

Títulos:
{titles_text}"""

    try:
        parsed: CleanedTitlesResponse = call_gemini_structured(prompt, CleanedTitlesResponse)
        cleaned_map = {normalize_key(item.raw_title): item.clean_title.strip() for item in parsed.titles if item.clean_title}

        for movie in to_clean:
            clean = cleaned_map.get(normalize_key(movie["title"]))
            movie["title_clean"] = clean if clean else regex_clean_title(movie["title"])
            print(f"  ✓ {movie['title']} → {movie['title_clean']}")
    except Exception as e:
        print(f"⚠️ Error en limpieza IA ({e}). Aplicando limpieza regex.")
        for movie in to_clean:
            movie["title_clean"] = regex_clean_title(movie["title"])

    return movies


def _pick_best_tmdb_result(results: list[dict], query_title: str) -> dict:
    """Prioriza coincidencias recientes (estrenos actuales) y exactas frente a películas antiguas homónimas."""
    current_year = datetime.now().year
    query_norm = normalize_key(query_title)

    def score(item: dict) -> float:
        s = 0.0
        title_norm = normalize_key(item.get("title") or "")
        orig_norm = normalize_key(item.get("original_title") or "")

        if title_norm == query_norm or orig_norm == query_norm:
            s += 50.0
        elif query_norm in title_norm or title_norm in query_norm:
            s += 20.0

        release = item.get("release_date") or ""
        if len(release) >= 4 and release[:4].isdigit():
            rel_year = int(release[:4])
            if current_year - 1 <= rel_year <= current_year + 1:
                s += 40.0  # Fuerte preferencia por películas en cartelera reciente
            elif rel_year == current_year - 2:
                s += 15.0

        if item.get("poster_path"):
            s += 5.0
        if item.get("overview"):
            s += 5.0

        s += min(float(item.get("popularity") or 0.0) * 0.2, 20.0)
        return s

    return max(results, key=score)


def _apply_cached_tmdb(movie: dict, cached: dict) -> bool:
    """Reutiliza metadatos TMDB si ya existen en el cinema_data.json anterior."""
    if not cached.get("posterUrl") and not cached.get("overview"):
        return False
    movie["poster_tmdb"] = cached.get("posterUrl")
    movie["backdrop"] = cached.get("backdropUrl")
    movie["overview"] = cached.get("overview")
    movie["rating"] = cached.get("rating")
    movie["release_date"] = cached.get("releaseDate")
    movie["genres"] = cached.get("genres") or []
    if cached.get("duration") and not movie.get("duration"):
        movie["duration"] = cached.get("duration")
    if cached.get("trailerUrl") and not movie.get("trailer"):
        movie["trailer"] = cached.get("trailerUrl")
    return True


def enrich_with_tmdb(
    movies: list[dict],
    session: requests.Session,
    existing_cache: dict[str, dict],
    force_refresh: bool = False,
) -> list[dict]:
    """Enriquece películas con metadatos de TMDB (incluyendo géneros y tráiler es/en)."""
    print("🎥 Enriqueciendo con TMDB...")

    if not TMDB_READ_TOKEN and not TMDB_API_KEY:
        print("⚠️ No hay credenciales de TMDB configuradas. Omitiendo enriquecimiento.")
        return movies

    headers = {"accept": "application/json"}
    if TMDB_READ_TOKEN:
        headers["Authorization"] = f"Bearer {TMDB_READ_TOKEN}"

    for movie in movies:
        title = movie.get("title_clean", movie["title"])

        # Reutilizar caché TMDB si la película ya estaba enriquecida y tiene géneros
        if not force_refresh:
            cached = existing_cache.get(normalize_key(movie["title"])) or existing_cache.get(normalize_key(title))
            if cached and cached.get("genres") and _apply_cached_tmdb(movie, cached):
                print(f"  ⚡ {title} reutilizada de caché TMDB")
                continue

        try:
            search_url = "https://api.themoviedb.org/3/search/movie"
            params = {"query": title, "language": "es-ES", "include_adult": "false"}
            if not TMDB_READ_TOKEN and TMDB_API_KEY:
                params["api_key"] = TMDB_API_KEY

            response = session.get(search_url, headers=headers, params=params, timeout=10)
            if response.status_code != 200:
                print(f"  ⚠️ TMDB search devolvió {response.status_code} para {title}")
                continue

            results = response.json().get("results") or []
            if not results:
                print(f"  ℹ️ Sin resultados en TMDB para: {title}")
                continue

            best = _pick_best_tmdb_result(results, title)
            movie_id = best["id"]

            details_url = f"https://api.themoviedb.org/3/movie/{movie_id}"
            details_params = {
                "language": "es-ES",
                "append_to_response": "videos",
                "include_video_language": "es,en,null",
            }
            if not TMDB_READ_TOKEN and TMDB_API_KEY:
                details_params["api_key"] = TMDB_API_KEY

            details_res = session.get(details_url, headers=headers, params=details_params, timeout=10)
            if details_res.status_code != 200:
                continue

            details = details_res.json()
            if details.get("poster_path"):
                movie["poster_tmdb"] = f"https://image.tmdb.org/t/p/w500{details['poster_path']}"
            if details.get("backdrop_path"):
                movie["backdrop"] = f"https://image.tmdb.org/t/p/w780{details['backdrop_path']}"
            if details.get("overview"):
                movie["overview"] = details["overview"]

            movie["rating"] = details.get("vote_average")
            movie["release_date"] = details.get("release_date")
            movie["genres"] = [g["name"] for g in details.get("genres", []) if g.get("name")]

            if not movie.get("duration") and details.get("runtime"):
                movie["duration"] = f"{details['runtime']} min"

            # Tráiler: preferir Trailer en español, luego Trailer en inglés, luego Teaser
            if not movie.get("trailer") and details.get("videos"):
                yt_videos = [
                    v for v in details["videos"].get("results", [])
                    if v.get("site") == "YouTube" and v.get("key")
                ]
                chosen = (
                    next((v for v in yt_videos if v.get("type") == "Trailer" and v.get("iso_639_1") == "es"), None)
                    or next((v for v in yt_videos if v.get("type") == "Trailer"), None)
                    or next((v for v in yt_videos if v.get("type") == "Teaser"), None)
                )
                if chosen:
                    movie["trailer"] = f"https://www.youtube.com/watch?v={chosen['key']}"

            print(f"  ✓ {title} enriquecida ({details.get('release_date', 's/f')})")
        except Exception as e:
            print(f"  ⚠️ Error TMDB para {title}: {e}")

    return movies


def sort_showtimes(movies: list[dict]) -> list[dict]:
    """Ordena los días cronológicamente y las horas de cada día de menor a mayor."""
    print("📅 Ordenando horarios...")
    for movie in movies:
        showtimes = movie.get("showtimes", {})
        if not showtimes:
            continue
        sorted_keys = sorted(showtimes.keys(), key=parse_spanish_date)
        movie["showtimes"] = {k: sorted(showtimes[k]) for k in sorted_keys}
    return movies


def generate_json(movies: list[dict], source_hash: str) -> None:
    """Genera cinema_data.json con metadatos completos y compatibilidad hacia atrás."""
    print("💾 Generando JSON...")

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    expires = now + timedelta(days=1)

    output = {
        "generated_at": now.isoformat() + "Z",
        "expires_at": expires.isoformat() + "Z",
        "version": "1.1",
        "source_hash": source_hash,
        "movies": [],
    }

    for movie in movies:
        output["movies"].append({
            "title": movie.get("title_clean", movie["title"]),
            "rawTitle": movie["title"],
            "posterUrl": movie.get("poster_tmdb") or movie.get("poster"),
            "backdropUrl": movie.get("backdrop"),
            "overview": movie.get("overview") or movie.get("synopsis"),
            "rating": movie.get("rating"),
            "releaseDate": movie.get("release_date"),
            "genres": movie.get("genres", []),
            "duration": movie.get("duration"),
            "trailerUrl": movie.get("trailer"),
            "showtimes": movie.get("showtimes", {}),
        })

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"✅ JSON generado: {OUTPUT_FILE}")
    print(f"📊 {len(movies)} películas procesadas")


def main() -> None:
    parser = argparse.ArgumentParser(description="Actualizador de cartelera de Cine Navalmoral")
    parser.add_argument("--force", action="store_true", help="Forzar regeneración aunque no haya cambios")
    args = parser.parse_args()

    session = build_http_session()
    existing_data = load_existing_data()
    existing_cache = build_existing_movie_cache(existing_data)

    try:
        movies: list[dict] = []

        # 1. Intentar scraping desde Kinetike
        try:
            html = scrape_kinetike(session)
            movies = parse_kinetike_movies(html)
        except Exception as e:
            print(f"⚠️ Error al raspar Kinetike: {e}")

        # 2. Fallback a TiétarTeVe si Kinetike no tiene películas
        if not movies:
            print("⚠️ No se encontraron películas en Kinetike. Intentando fallback con TiétarTeVe...")
            movies = scrape_tietarteve_fallback(session)

        if not movies:
            print("⚠️ No se encontraron películas en ninguna fuente.")
            print("ℹ️ Saliendo con éxito para evitar fallos en días sin cartelera.")
            sys.exit(0)

        # 3. Ordenar horarios antes de calcular hash
        movies = sort_showtimes(movies)
        current_hash = compute_schedule_hash(movies)

        # 4. Evitar llamadas a IA/TMDB y commits innecesarios si nada cambió
        if not args.force and existing_data.get("source_hash") == current_hash:
            print("✅ La cartelera no ha cambiado desde la última actualización. 0 llamadas a Gemini/TMDB.")
            sys.exit(0)

        # 5. Limpieza de títulos (solo nuevos/no cacheados)
        movies = clean_titles_with_ai(movies, existing_cache)

        # 6. Enriquecimiento TMDB (reutilizando caché cuando proceda)
        movies = enrich_with_tmdb(movies, session, existing_cache, force_refresh=args.force)

        # 7. Generar JSON final
        generate_json(movies, current_hash)
        print("🎉 Proceso completado con éxito!")

    except Exception as e:
        print(f"💥 Error fatal: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
