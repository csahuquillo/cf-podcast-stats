"""Aggregate the processed download records published by OP3."""

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Optional


API_BASE = "https://op3.dev/api/1"
PUBLIC_PREVIEW_TOKEN = "preview07ce"


class OP3Error(RuntimeError):
    """OP3 did not return a usable response for the requested period."""


@dataclass
class Downloads:
    by_episode: Counter = field(default_factory=Counter)
    titles: dict = field(default_factory=dict)
    first: Optional[datetime] = None
    last: Optional[datetime] = None


def _read_json(path, params, token):
    query = urllib.parse.urlencode(params)
    request = urllib.request.Request(
        f"{API_BASE}/{path}?{query}",
        headers={"Accept": "application/json", "User-Agent": "cf-podcast-stats/1.0"},
    )
    request.add_unredirected_header("Authorization", f"Bearer {token or PUBLIC_PREVIEW_TOKEN}")
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            data = json.load(response)
    except urllib.error.HTTPError as error:
        raise OP3Error(f"respuesta HTTP {error.code}") from None
    except (OSError, ValueError):
        raise OP3Error("respuesta inaccesible o inválida") from None
    if not isinstance(data, dict):
        raise OP3Error("formato de respuesta inesperado")
    return data


def fetch_downloads(show_uuid, cutoff, end, token=""):
    """Count all pages for the weekly window, using OP3's own bot exclusion."""
    if not re.fullmatch(r"[a-f0-9]{32}", show_uuid):
        raise OP3Error("identificador de programa inválido")

    def api_time(value):
        return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    params = {"start": api_time(cutoff), "end": api_time(end),
              "format": "json", "bots": "exclude", "limit": 2000}
    cursors = set()
    report = Downloads()
    while True:
        data = _read_json(f"downloads/show/{show_uuid}", params, token)
        if not isinstance(data.get("rows"), list):
            raise OP3Error("respuesta sin lista de descargas")
        for row in data["rows"]:
            try:
                timestamp = datetime.fromisoformat(row["time"].replace("Z", "+00:00"))
                if timestamp.tzinfo is None or row.get("showUuid", show_uuid) != show_uuid:
                    raise ValueError
                episode_id = row.get("episodeId") or ""
                if not isinstance(episode_id, str):
                    raise ValueError
            except (AttributeError, KeyError, TypeError, ValueError):
                raise OP3Error("registro de descarga inválido") from None
            if not cutoff <= timestamp < end:
                continue
            report.by_episode[episode_id] += 1
            if episode_id and episode_id not in report.titles:
                url = row.get("url")
                path = url.split("?", 1)[0] if isinstance(url, str) else ""
                slug = PurePosixPath(urllib.parse.unquote(path)).stem.replace("-", " ")
                report.titles[episode_id] = slug or "Episodio sin título"
            timestamp = timestamp.astimezone(timezone.utc)
            report.first = min(report.first or timestamp, timestamp)
            report.last = max(report.last or timestamp, timestamp)
        cursor = data.get("continuationToken")
        if not cursor:
            break
        if not isinstance(cursor, str) or cursor in cursors:
            raise OP3Error("la paginación no avanzó")
        cursors.add(cursor)
        params["continuationToken"] = cursor

    if report.by_episode:
        try:
            catalogue = _read_json(f"shows/{show_uuid}", {"episodes": "include"}, token)
        except OP3Error:
            return report
        if catalogue.get("showUuid") == show_uuid and isinstance(catalogue.get("episodes"), list):
            for episode in catalogue["episodes"]:
                if not isinstance(episode, dict):
                    continue
                episode_id, title = episode.get("id"), episode.get("title")
                if isinstance(episode_id, str) and episode_id in report.titles and isinstance(title, str) and title:
                    report.titles[episode_id] = title
    return report
