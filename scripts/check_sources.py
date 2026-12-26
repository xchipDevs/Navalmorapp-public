#!/usr/bin/env python3
"""
Vigilancia diaria: comprueba que los datos publicados siguen al día y que la versión web responde.
Si algo falla termina con error, y GitHub avisa por correo. Solo usa la biblioteca estándar.
"""

import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.environ.get("GITHUB_REPOSITORY", "xchipDevs/Navalmorapp-public")
WEB_URL = "https://navalmorapp.1equis2.app"

# Horas máximas desde la última ejecución correcta. Hay margen porque GitHub retrasa los horarios.
MAX_AGE_HOURS = {
    "agenda_updater.yml": 30,
    "board_updater.yml": 36,
    "cinema_updater.yml": 24,
    "pharmacy_updater.yml": 36,
    "trains_updater.yml": 48,
}


def fetch(url: str, headers: dict | None = None) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": "Navalmorapp-monitor", **(headers or {})})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                return response.read().decode("utf-8")
        except Exception:
            if attempt == 2:
                raise
            time.sleep(5)
    raise AssertionError("inalcanzable")


def load(name: str) -> dict:
    with open(os.path.join(BASE_DIR, name), encoding="utf-8") as f:
        return json.load(f)


def check_workflow(name: str, max_hours: int, now: datetime) -> None:
    token = os.environ.get("GITHUB_TOKEN")
    data = json.loads(fetch(
        f"https://api.github.com/repos/{REPO}/actions/workflows/{name}/runs?status=success&per_page=1",
        {"Authorization": f"Bearer {token}"} if token else None,
    ))
    if not data["workflow_runs"]:
        raise ValueError("ninguna ejecución correcta")
    last = datetime.fromisoformat(data["workflow_runs"][0]["created_at"].replace("Z", "+00:00"))
    hours = (now - last).total_seconds() / 3600
    if hours > max_hours:
        raise ValueError(f"última ejecución correcta hace {hours:.0f} h (máximo {max_hours})")


def check_pharmacies(data: dict, now: datetime) -> None:
    """Siempre hay exactamente una farmacia de guardia, ahora y en las próximas dos semanas."""
    for days in (0, 7, 14):
        # El turno cambia los miércoles a las 9:30.
        day = (now.replace(tzinfo=None) + timedelta(days=days) - timedelta(hours=9, minutes=30)).date().isoformat()
        on_duty = [p["name"] for p in data["pharmacies"] for s in p["schedule"] if s["startDate"] <= day < s["endDate"]]
        if len(on_duty) != 1:
            raise ValueError(f"{len(on_duty)} farmacias de guardia dentro de {days} días")


def check_trains(data: dict, now: datetime) -> None:
    for days in (0, 1):
        day = (now + timedelta(days=days)).date().isoformat()
        if not data["days"].get(day):
            raise ValueError(f"no hay trenes para el {day}")


def check_list(data: dict, key: str) -> None:
    if not data[key] or not all(item.get("title") for item in data[key]):
        raise ValueError(f"«{key}» está vacío o incompleto")


def check_web(path: str, expected: str) -> None:
    if expected not in fetch(WEB_URL + path):
        raise ValueError("respuesta inesperada")


def main() -> None:
    now = datetime.now(timezone.utc)
    local = now.astimezone(ZoneInfo("Europe/Madrid"))
    checks = [
        *((f"Actualizador {n}", lambda n=n, h=h: check_workflow(n, h, now)) for n, h in MAX_AGE_HOURS.items()),
        ("Farmacias", lambda: check_pharmacies(load("pharmacies.json"), local)),
        ("Trenes", lambda: check_trains(load("trains_data.json"), local)),
        ("Agenda", lambda: check_list(load("agenda_data.json"), "events")),
        ("Tablón", lambda: check_list(load("board_data.json"), "announcements")),
        ("Web", lambda: check_web("/", "Navalmorapp")),
        ("Web: Tablón", lambda: check_web("/api/tablon", "class_name")),
        ("Web: Renfe", lambda: check_web("/api/renfe", '"entity"')),
        ("Web: avisos de AEMET", lambda: check_web("/api/avisos", "<rss")),
        ("Web: incidencias", lambda: check_web("/api/incidencias", "[")),
    ]
    failed = 0
    for name, check in checks:
        try:
            check()
            print(f"✅ {name}")
        except Exception as e:
            failed += 1
            print(f"::error title={name}::{type(e).__name__}: {e}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
