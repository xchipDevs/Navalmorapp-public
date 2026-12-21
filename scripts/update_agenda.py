#!/usr/bin/env python3
"""
Navalmoral Local Agenda & Cultural News Updater
Fetches cultural, leisure, festival, carnival, youth, and sports posts from the
official Ayuntamiento de Navalmoral de la Mata WordPress REST API (0 AI tokens),
and writes agenda_data.json only when content changes.
"""

import argparse
import hashlib
import html
import json
import os
import re
import sys
from datetime import datetime, timezone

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
WP_API_URL = "https://www.aytonavalmoral.es/wp-json/wp/v2/posts"
SOURCE_PAGE_URL = "https://www.aytonavalmoral.es/"
# Categorías oficiales WP en aytonavalmoral.es:
# 97=Cultura, 85=Ocio, 98=Festejos, 350=Carnaval, 95=Deporte, 347=Deportes,
# 88=Juventud, 384=Coloquios, 345=Banda de Música, 64=Asociaciones, 94=Universidad Popular
CATEGORY_IDS = "97,85,98,350,95,347,88,384,345,64,94"
OUTPUT_FILE = os.path.join(BASE_DIR, "agenda_data.json")
MAX_EVENTS = 25


def build_http_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=2,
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


def _clean_html_text(raw_html: str) -> str:
    if not raw_html:
        return ""
    text = BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)
    text = html.unescape(text)
    text = re.sub(r"\[\s*…\s*\]|\[\.\.\.\]", "…", text)
    return re.sub(r"\s+", " ", text).strip()


def _pick_category(cats: list[str]) -> str:
    priority = [
        "Carnaval",
        "Festejos",
        "Coloquios",
        "Banda de Música",
        "Cultura",
        "Ocio",
        "Juventud",
        "Deportes",
        "Deporte",
        "Asociaciones",
        "Universidad Popular",
    ]
    for p in priority:
        if p in cats:
            return p
    for c in cats:
        if c not in ("General", "Noticias", "Actualidad"):
            return c
    return "Cultura"


def _pick_image(post: dict) -> str | None:
    media_list = post.get("_embedded", {}).get("wp:featuredmedia", [])
    if not media_list or not isinstance(media_list[0], dict):
        return None
    media = media_list[0]
    sizes = media.get("media_details", {}).get("sizes", {})
    for size_name in ("medium_large", "large", "medium"):
        if size_name in sizes and sizes[size_name].get("source_url"):
            return sizes[size_name]["source_url"]
    return media.get("source_url")


def fetch_agenda(session: requests.Session) -> list[dict]:
    print("🎉 Consultando Agenda y Cultura oficial (aytonavalmoral.es WP REST API)...")
    res = session.get(
        WP_API_URL,
        params={"categories": CATEGORY_IDS, "per_page": 30, "_embed": 1},
        timeout=(10, 20),
    )
    res.raise_for_status()
    posts = res.json()

    events = []
    for post in posts:
        title = _clean_html_text(post.get("title", {}).get("rendered", ""))
        if not title:
            continue

        excerpt = _clean_html_text(post.get("excerpt", {}).get("rendered", ""))
        if len(excerpt) > 220:
            excerpt = excerpt[:217].rsplit(" ", 1)[0] + "…"

        term_groups = post.get("_embedded", {}).get("wp:term", [])
        cats = [
            html.unescape(t.get("name", ""))
            for grp in term_groups
            if isinstance(grp, list)
            for t in grp
            if isinstance(t, dict) and t.get("taxonomy") == "category"
        ]

        published_date = (post.get("date") or "")[:10]
        events.append({
            "id": str(post.get("id", "")),
            "title": title,
            "summary": excerpt,
            "category": _pick_category(cats),
            "publishedDate": published_date,
            "imageUrl": _pick_image(post),
            "articleUrl": post.get("link") or SOURCE_PAGE_URL,
        })

        if len(events) >= MAX_EVENTS:
            break

    print(f"  ✅ {len(events)} actividades/publicaciones oficiales obtenidas")
    return events


def load_existing() -> dict:
    if not os.path.exists(OUTPUT_FILE):
        return {}
    try:
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def compute_hash(events: list[dict]) -> str:
    payload = json.dumps(events, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description="Actualizador de Agenda y Cultura de Navalmoral (Ayto.)")
    parser.add_argument("--force", action="store_true", help="Forzar escritura aunque no haya cambios")
    args = parser.parse_args()

    session = build_http_session()
    existing = load_existing()

    try:
        events = fetch_agenda(session)
        if not events:
            print("⚠️ No se encontraron actividades. Se conserva el archivo actual.")
            sys.exit(0)

        new_hash = compute_hash(events)
        if not args.force and existing.get("source_hash") == new_hash:
            print("✅ Sin cambios en la Agenda del Ayuntamiento. 0 cambios.")
            sys.exit(0)

        now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
        output = {
            "updated_at": now_iso,
            "source_url": SOURCE_PAGE_URL,
            "source_hash": new_hash,
            "events": events,
        }

        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(output, f, ensure_ascii=False, indent=2)

        print(f"💾 agenda_data.json actualizado ({len(events)} eventos oficiales).")
    except (requests.exceptions.ConnectTimeout, requests.exceptions.ReadTimeout) as e:
        if existing.get("events"):
            print(f"⚠️ Timeout temporal consultando aytonavalmoral.es: {e}")
            print("ℹ️ Se conserva agenda_data.json actual y se reintentará en la próxima ejecución.")
            sys.exit(0)
        print(f"💥 Error actualizando agenda (sin caché previa): {e}")
        sys.exit(1)
    except Exception as e:
        print(f"💥 Error actualizando agenda: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
