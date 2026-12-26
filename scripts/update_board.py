#!/usr/bin/env python3
"""
Ayuntamiento de Navalmoral - Tablón de Anuncios Updater
Scrapes https://aytonavalmoral.sedelectronica.es/board/ (pure HTML, 0 AI tokens)
through our own web server, because the Sede blocks GitHub IPs,
merges with previous items to keep up to 40 recent announcements, and writes
board_data.json only when content changes.
"""

import argparse
import hashlib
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
BOARD_URL = "https://aytonavalmoral.sedelectronica.es/board/"
# La Sede bloquea las IP de GitHub. La versión web (VPS) sí llega y devuelve el mismo HTML.
FETCH_URL = "https://navalmorapp.1equis2.app/api/tablon"
OUTPUT_FILE = os.path.join(BASE_DIR, "board_data.json")
MAX_ITEMS = 40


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


def _clean_text(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip())


def _parse_dmy_to_iso(date_str: str) -> str:
    cleaned = _clean_text(date_str)
    try:
        dt = datetime.strptime(cleaned, "%d/%m/%Y")
        return dt.strftime("%Y-%m-%d")
    except ValueError:
        return cleaned


def _extract_id(href: str, title: str, date_iso: str) -> str:
    m = re.search(r"preview-document/([a-f0-9-]+)", href or "", flags=re.IGNORECASE)
    if m:
        return m.group(1)
    raw = f"{date_iso}|{title}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def scrape_board(session: requests.Session) -> list[dict]:
    print("🏛️ Consultando Tablón de Anuncios del Ayuntamiento...")
    res = session.get(FETCH_URL, timeout=30)
    res.raise_for_status()

    soup = BeautifulSoup(res.text, "html.parser")
    rows = [tr for tr in soup.find_all("tr") if tr.find("td", class_="class_name")]
    print(f"  📄 {len(rows)} anuncios encontrados en la página principal")

    items = []
    for tr in rows:
        name_td = tr.find("td", class_="class_name")
        link = name_td.select_one("a.gIconLink") if name_td else None
        if not link:
            link = name_td.find("a", href=True) if name_td else None

        title = _clean_text(link.get_text(" ", strip=True) if link else name_td.get_text(" ", strip=True))
        href = (link.get("href") or "").strip() if link else ""
        if href and href.startswith("/"):
            href = f"https://aytonavalmoral.sedelectronica.es{href}"

        folder_code_td = tr.find("td", class_="class_folderCode")
        folder_name_td = tr.find("td", class_="class_folderName")
        cat_td = tr.find("td", class_="class_boardCategory")
        desc_td = tr.find("td", class_="class_description")
        date_td = tr.find("td", class_="class_dateFrom")

        expediente = _clean_text(folder_code_td.get_text(" ", strip=True)) if folder_code_td else ""
        procedure = _clean_text(folder_name_td.get_text(" ", strip=True)) if folder_name_td else ""
        category = _clean_text(cat_td.get_text(" ", strip=True)) if cat_td else "Anuncios"
        description = _clean_text(desc_td.get_text(" ", strip=True)) if desc_td else ""
        date_iso = _parse_dmy_to_iso(date_td.get_text(" ", strip=True) if date_td else "")

        if not title:
            continue

        # Evitar repetir exactamente el título como descripción si no aporta nada extra
        if description.rstrip(".").lower() == title.rstrip(".").lower():
            description = ""

        items.append({
            "id": _extract_id(href, title, date_iso),
            "title": title,
            "category": category or "Anuncios",
            "procedure": procedure,
            "expediente": expediente,
            "description": description,
            "publishedDate": date_iso,
            "documentUrl": href or BOARD_URL,
        })

    return items


def load_existing() -> dict:
    if not os.path.exists(OUTPUT_FILE):
        return {}
    try:
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def compute_hash(items: list[dict]) -> str:
    payload = json.dumps(items, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description="Actualizador del Tablón de Anuncios de Navalmoral")
    parser.add_argument("--force", action="store_true", help="Forzar escritura aunque no haya cambios")
    args = parser.parse_args()

    session = build_http_session()
    existing = load_existing()

    try:
        fresh_items = scrape_board(session)
        if not fresh_items:
            print("⚠️ No se encontraron anuncios. Se conserva el archivo actual.")
            sys.exit(0)

        # Combinar nuevos con anteriores (manteniendo los más recientes hasta MAX_ITEMS)
        merged_by_id: dict[str, dict] = {}
        for item in existing.get("announcements", []):
            if item.get("id"):
                merged_by_id[item["id"]] = item
        for item in fresh_items:
            merged_by_id[item["id"]] = item

        merged = sorted(
            merged_by_id.values(),
            key=lambda x: (x.get("publishedDate", ""), x.get("title", "")),
            reverse=True,
        )[:MAX_ITEMS]

        new_hash = compute_hash(merged)
        if not args.force and existing.get("source_hash") == new_hash:
            print("✅ Sin anuncios nuevos en el Tablón. 0 cambios.")
            sys.exit(0)

        now_iso = datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z"
        output = {
            "updated_at": now_iso,
            "source_url": BOARD_URL,
            "source_hash": new_hash,
            "announcements": merged,
        }

        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(output, f, ensure_ascii=False, indent=2)

        print(f"💾 board_data.json actualizado ({len(merged)} anuncios).")
    except Exception as e:
        print(f"💥 Error actualizando tablón: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
