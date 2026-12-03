#!/usr/bin/env python3
"""
Navalmoral Local Agenda & Events Updater
Fetches cultural, theater, festival, and local event posts from
puntodeencuentronavalmoral.es WordPress REST API (0 AI tokens),
filters out cinema listings, and writes agenda_data.json only on changes.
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
WP_API_URL = "https://puntodeencuentronavalmoral.es/wp-json/wp/v2/posts"
# Categorías WP: 35 = Agenda Cultural, 28 = Fiestas y eventos, 6 = Teatro
CATEGORY_IDS = "35,28,6"
OUTPUT_FILE = os.path.join(BASE_DIR, "agenda_data.json")
MAX_EVENTS = 25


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


def _clean_html_text(raw_html: str) -> str:
    if not raw_html:
        return ""
    text = BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)
    text = html.unescape(text)
    text = re.sub(r"\[\s*…\s*\]|\[\.\.\.\]", "…", text)
    return re.sub(r"\s+", " ", text).strip()


def _pick_category(cats: list[str]) -> str:
    priority = ["Teatro", "Fiestas y eventos", "Agenda Cultural", "Deportes", "Cultura"]
    for p in priority:
        if p in cats:
            return p
    for c in cats:
        if c not in ("Noticias", "Actualidad"):
            return c
    return "Agenda Cultural"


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
    print("🎉 Consultando Agenda Cultural de Navalmoral (WP REST API)...")
    res = session.get(
        WP_API_URL,
        params={"categories": CATEGORY_IDS, "per_page": 35, "_embed": 1},
        timeout=20,
    )
    res.raise_for_status()
    posts = res.json()

    events = []
    for post in posts:
        title = _clean_html_text(post.get("title", {}).get("rendered", ""))
        if not title:
            continue

        # Omitir carteleras de cine y farmacias (ya tienen sus propias secciones)
        lower_title = title.lower()
        if "cartelera de cine" in lower_title or "farmacias de guardia" in lower_title:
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
            "articleUrl": post.get("link") or "https://puntodeencuentronavalmoral.es/agenda/",
        })

        if len(events) >= MAX_EVENTS:
            break

    print(f"  ✅ {len(events)} eventos/actividades obtenidos")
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
    parser = argparse.ArgumentParser(description="Actualizador de Agenda Cultural de Navalmoral")
    parser.add_argument("--force", action="store_true", help="Forzar escritura aunque no haya cambios")
    args = parser.parse_args()

    session = build_http_session()
    existing = load_existing()

    try:
        events = fetch_agenda(session)
        if not events:
            print("⚠️ No se encontraron eventos. Se conserva el archivo actual.")
            sys.exit(0)

        new_hash = compute_hash(events)
        if not args.force and existing.get("source_hash") == new_hash:
            print("✅ Sin cambios en la Agenda Cultural. 0 cambios.")
            sys.exit(0)

        now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
        output = {
            "updated_at": now_iso,
            "source_url": "https://puntodeencuentronavalmoral.es/agenda/",
            "source_hash": new_hash,
            "events": events,
        }

        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(output, f, ensure_ascii=False, indent=2)

        print(f"💾 agenda_data.json actualizado ({len(events)} eventos).")
    except Exception as e:
        print(f"💥 Error actualizando agenda: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
