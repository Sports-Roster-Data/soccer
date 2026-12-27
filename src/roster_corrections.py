"""Manual roster corrections: the log format and how it is applied.

The per-team caches in ``data/raw/teams`` stay exactly as scraped. Fixes made in
the editor (``editor/app.py``) are kept in
``corrections/corrections_<sport>_<season>.csv``, one row per changed field or
deleted player, and are applied whenever a season is loaded for publication. A
re-scrape or rebuild therefore cannot lose them.

A player is identified by the as-scraped NCAA ID, name and jersey, so a player
whose name is corrected is still found by later corrections.
"""

from __future__ import annotations

import csv
import io
import secrets
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Sequence

CORRECTIONS_DIR = Path(__file__).resolve().parent.parent / "corrections"
LOG_COLUMNS = [
    "season", "ncaa_id", "team", "name", "jersey", "column", "old_value",
    "new_value", "action", "batch_id", "note", "edited_at",
]
EDITABLE_COLUMNS = [
    "name", "jersey", "position", "class", "height", "major", "hometown",
    "high_school", "previous_school", "url",
]
ACTIONS = {"set", "delete_row"}
PlayerKey = tuple[str, str, str]


class CorrectionError(ValueError):
    """Raised when a correction is malformed or cannot be made."""


def log_path(sport: str, season: str, directory: str | Path | None = None) -> Path:
    # Per sport: a school's NCAA ID is the same for its men's and women's teams.
    return Path(directory or CORRECTIONS_DIR) / f"corrections_{sport}_{season}.csv"


def player_key(row: dict[str, Any]) -> PlayerKey:
    """Return the identity shared by scraped players and log entries."""
    return (
        str(row.get("ncaa_id") or ""),
        str(row.get("name") or ""),
        str(row.get("jersey") or ""),
    )


def check_entry(entry: dict[str, str], season: str) -> None:
    if entry.get("season") != season:
        raise CorrectionError(f"season must be {season}, got {entry.get('season')!r}")
    if entry.get("action") not in ACTIONS:
        raise CorrectionError(f"unknown action {entry.get('action')!r}")
    if entry["action"] == "set":
        if entry.get("column") not in EDITABLE_COLUMNS:
            raise CorrectionError(f"column {entry.get('column')!r} cannot be corrected")
        if entry["column"] == "name" and not entry.get("new_value"):
            raise CorrectionError("a player's name cannot be blank")


def read_log(path: str | Path, season: str) -> list[dict[str, str]]:
    path = Path(path)
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        missing = set(LOG_COLUMNS) - set(reader.fieldnames or [])
        if missing:
            raise CorrectionError(f"{path}: missing column(s) {', '.join(sorted(missing))}")
        entries = []
        for row in reader:
            entry = {column: row[column] or "" for column in LOG_COLUMNS}
            try:
                check_entry(entry, season)
            except CorrectionError as error:
                raise CorrectionError(f"{path}:{reader.line_num}: {error}") from error
            entries.append(entry)
    return entries


def format_log(entries: Iterable[dict[str, str]]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=LOG_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(entries)
    return buffer.getvalue()


def new_batch_id(now: datetime | None = None) -> str:
    return (now or datetime.now()).strftime("%Y%m%d-%H%M%S-") + secrets.token_hex(2)


def clean_value(value: Any) -> str:
    """Collapse whitespace the way the scraper does."""
    return " ".join(str(value if value is not None else "").split())


def duplicate_keys(players: Iterable[dict[str, Any]]) -> set[PlayerKey]:
    counts = Counter(player_key(player) for player in players)
    return {key for key, count in counts.items() if count > 1}


def apply_corrections(
    players: Sequence[dict[str, Any]], entries: Sequence[dict[str, str]]
) -> tuple[list[dict[str, Any]], list[PlayerKey], dict[str, list[dict[str, str]]]]:
    """Apply log entries, in order, without modifying the scraped players.

    Returns the corrected players, each one's as-scraped key, and a report of
    entries that need a look: ``unmatched`` ones were not applied because no
    single scraped player has that key; ``stale`` ones were applied, but the
    scraped value has changed since the edit was made.
    """
    result: list[dict[str, Any]] = list(players)
    keys = [player_key(player) for player in players]
    ambiguous = duplicate_keys(players)
    position = {key: index for index, key in enumerate(keys)}
    copied: set[int] = set()
    deleted: set[int] = set()
    report: dict[str, list[dict[str, str]]] = {"unmatched": [], "stale": []}
    for entry in entries:
        key = player_key(entry)
        index = position.get(key)
        if index is None or key in ambiguous:
            report["unmatched"].append(dict(entry))
            continue
        if entry["action"] == "delete_row":
            deleted.add(index)
            continue
        if index not in copied:
            result[index] = dict(result[index])
            copied.add(index)
        column, new_value = entry["column"], entry["new_value"]
        current = str(result[index].get(column) or "")
        if current not in (entry["old_value"], new_value):
            report["stale"].append({**entry, "current": current})
        result[index][column] = new_value
    kept = [index for index in range(len(result)) if index not in deleted]
    return [result[index] for index in kept], [keys[index] for index in kept], report
