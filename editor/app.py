#!/usr/bin/env python3
"""Local browser editor for correcting published rosters.

    uv run editor/app.py                  # opens on the latest season
    uv run editor/app.py --season wsoc-2024

Each save appends to ``corrections/corrections_<sport>_<season>.csv`` and rebuilds the
season's CSV, JSON and reports from the per-team caches plus that log. The
caches themselves are never edited. The server only accepts connections from
this computer.
"""

from __future__ import annotations

import argparse
import re
import sys
import threading
from datetime import datetime
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

import roster_corrections as rc  # noqa: E402
import roster_publication as publication  # noqa: E402

MAX_BATCH = 500
DISPLAY_COLUMNS = [
    "team", "name", "jersey", "position", "class", "height", "major", "hometown",
    "high_school", "previous_school", "division", "ncaa_id", "url",
]

app = Flask(__name__, static_folder="static")
app.config.update(ROOT=REPO_ROOT, DEFAULT_SEASON=None)
write_lock = threading.Lock()


class EditorError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


class Season:
    """Where one season's data lives and how it is loaded and rebuilt."""

    def __init__(self, sport: str, season: str, root: Path, division: str = ""):
        self.sport = sport
        self.season = season
        self.division = division
        manifests = root / "data" / "manifests"
        self.raw_dir = root / "data" / "raw"
        self.log = rc.log_path(sport, season, root / "corrections")
        self.teams_csv = publication.default_teams_csv(sport, season, root)
        exceptions = manifests / f"coverage_exceptions_{sport}_{season}.csv"
        self.exceptions = exceptions if exceptions.exists() else None

    def entries(self) -> list[dict[str, str]]:
        return rc.read_log(self.log, self.season)

    def load(self, entries: list[dict[str, str]]) -> publication.Snapshot:
        teams = publication.load_team_manifest(
            self.teams_csv, season=self.season, division=self.division or None
        )
        return publication.load_snapshot(
            self.raw_dir, self.season, teams, self.sport, corrections=entries,
            division=self.division,
        )

    def save(self, entries: list[dict[str, str]]) -> dict:
        """Write the log and rebuild; a failure leaves the previous log in place."""
        snapshot = self.load(entries)
        exceptions = publication.load_exceptions(
            self.exceptions, season=self.season,
        )
        if self.division:
            ids = {team["ncaa_id"] for team in snapshot.teams}
            exceptions = {key: row for key, row in exceptions.items() if key in ids}
        previous = self.log.read_text(encoding="utf-8") if self.log.exists() else None
        self._write(rc.format_log(entries) if entries else None)
        try:
            publication.publish_snapshot(
                self.raw_dir, snapshot,
                exceptions=exceptions, allow_partial=bool(exceptions),
            )
        except Exception:
            self._write(previous)
            raise
        return snapshot.correction_report

    def _write(self, text: str | None) -> None:
        if text is None:
            self.log.unlink(missing_ok=True)
        else:
            publication.atomic_text_dump(self.log, text)


def available_seasons(root: Path) -> list[str]:
    """Published seasons as sport-season keys, e.g. ``wsoc-2025``.

    A division published on its own (``msoc-2026-I``) is listed only until the
    whole season is, because its file is not rebuilt after that.
    """
    found = set()
    for path in (root / "data" / "raw" / "csv").glob("rosters_*.csv"):
        match = re.fullmatch(r"rosters_(wsoc|msoc)_(\d{4})(?:_(I{1,3}))?\.csv", path.name)
        if match:
            found.add("-".join(filter(None, match.groups())))
    found = {key for key in found if key.count("-") == 1 or key.rsplit("-", 1)[0] not in found}
    return sorted(found, key=lambda key: (key.split("-")[1], key), reverse=True)


def requested_season() -> Season:
    root = Path(app.config["ROOT"])
    key = request.args.get("season", "")
    if key not in available_seasons(root):
        raise EditorError(f"No roster file for {key!r}.", 404)
    sport, season, *division = key.split("-")
    return Season(sport, season, root, *division)


@app.before_request
def local_requests_only():
    # Other websites open in the browser must not be able to reach the editor:
    # the host check stops DNS rebinding, and requiring JSON makes browsers ask
    # permission (which is never given) before a cross-site write.
    if request.host.rsplit(":", 1)[0] not in {"127.0.0.1", "localhost"}:
        raise EditorError("The editor only answers on this computer.", 403)
    if request.method not in {"GET", "HEAD"} and not request.is_json:
        raise EditorError("Requests that change data must be JSON.", 415)


@app.errorhandler(EditorError)
def editor_error(error):
    return jsonify({"error": str(error)}), error.status


@app.errorhandler(rc.CorrectionError)
@app.errorhandler(publication.PublicationError)
def data_error(error):
    return jsonify({"error": str(error)}), 400


@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/api/seasons")
def seasons():
    found = available_seasons(Path(app.config["ROOT"]))
    default = app.config["DEFAULT_SEASON"] or (found[0] if found else None)
    return jsonify({"seasons": found, "default": default})


@app.get("/api/rows")
def rows():
    season = requested_season()
    entries = season.entries()
    scraped = season.load(entries).scraped_players
    players, keys, report = rc.apply_corrections(scraped, entries)
    ambiguous = rc.duplicate_keys(scraped)
    corrected: dict[rc.PlayerKey, list[str]] = {}
    for entry in entries:
        corrected.setdefault(rc.player_key(entry), []).append(entry["column"])
    return jsonify({
        "season": season.season,
        "columns": DISPLAY_COLUMNS,
        "editable": rc.EDITABLE_COLUMNS,
        "rows": [
            {
                **{column: player.get(column) or "" for column in DISPLAY_COLUMNS},
                "_row": index,
                "_key": list(key),
                "_corrected": corrected.get(key, []),
                "_ambiguous": key in ambiguous,
            }
            for index, (key, player) in enumerate(zip(keys, players))
        ],
        "report": report,
    })


@app.get("/api/batches")
def batches():
    grouped: dict[str, dict] = {}
    for entry in requested_season().entries():
        batch = grouped.setdefault(entry["batch_id"], {
            "batch_id": entry["batch_id"], "note": entry["note"],
            "edited_at": entry["edited_at"], "changes": [], "count": 0,
        })
        batch["count"] += 1
        if len(batch["changes"]) < 3:
            batch["changes"].append({
                field: entry[field]
                for field in ("team", "name", "action", "column", "old_value", "new_value")
            })
    return jsonify(sorted(grouped.values(), key=lambda b: b["batch_id"], reverse=True))


@app.post("/api/corrections")
def add_corrections():
    season = requested_season()
    body = request.get_json()
    note = rc.clean_value(body.get("note"))
    items = body.get("changes") or []
    if not note:
        raise EditorError("A note is required.")
    if not items:
        raise EditorError("Nothing to save.")
    if len(items) > MAX_BATCH and not body.get("force"):
        raise EditorError(f"This changes {len(items)} rows, more than the usual {MAX_BATCH}.", 409)

    with write_lock:
        existing = season.entries()
        scraped = season.load(existing).scraped_players
        players, keys, _ = rc.apply_corrections(scraped, existing)
        by_key = dict(zip(keys, players))
        ambiguous = rc.duplicate_keys(scraped)
        shared = {
            "season": season.season, "batch_id": rc.new_batch_id(), "note": note,
            "edited_at": datetime.now().isoformat(timespec="seconds"),
        }
        added = []
        for item in items:
            key = tuple(item.get("key") or ())
            if key not in by_key:
                raise EditorError("A player was not found; reload the page.")
            player = by_key[key]
            ncaa_id, name, jersey = key
            if key in ambiguous:
                raise EditorError(
                    f"{name} ({player['team']}) is listed twice with the same jersey, "
                    "so a correction can't tell the rows apart."
                )
            entry = {
                **shared, "ncaa_id": ncaa_id, "team": player["team"], "name": name,
                "jersey": jersey, "action": item.get("action", "set"),
                "column": "", "old_value": "", "new_value": "",
            }
            if entry["action"] == "set":
                entry["column"] = str(item.get("column") or "")
                entry["old_value"] = str(player.get(entry["column"]) or "")
                entry["new_value"] = rc.clean_value(item.get("new_value"))
            rc.check_entry(entry, season.season)
            if entry["action"] == "set" and entry["new_value"] == entry["old_value"]:
                continue
            added.append(entry)
        if not added:
            raise EditorError("No values changed.")
        report = season.save(existing + added)
    return jsonify({"batch_id": shared["batch_id"], "saved": len(added), "report": report})


@app.delete("/api/batches/<batch_id>")
def undo_batch(batch_id):
    season = requested_season()
    with write_lock:
        entries = season.entries()
        kept = [entry for entry in entries if entry["batch_id"] != batch_id]
        if len(kept) == len(entries):
            raise EditorError("That batch no longer exists; reload the page.", 404)
        report = season.save(kept)
    return jsonify({"removed": len(entries) - len(kept), "report": report})


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--season", help='sport-season key the page opens on, e.g. wsoc-2025 (default: latest)')
    parser.add_argument("--port", type=int, default=5051)
    args = parser.parse_args()
    found = available_seasons(REPO_ROOT)
    if args.season and args.season not in found:
        sys.exit(f"No rosters for {args.season}. Available: {', '.join(found)}")
    app.config["DEFAULT_SEASON"] = args.season
    print(f"Seasons: {', '.join(found)}\nOpen http://127.0.0.1:{args.port}")
    app.run(host="127.0.0.1", port=args.port, debug=False)


if __name__ == "__main__":
    main()
