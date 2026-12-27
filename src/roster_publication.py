#!/usr/bin/env python3
"""Validate per-team roster caches and publish derived season artifacts.

Per-team caches are the canonical scraped dataset. Aggregate JSON/CSV and
reports are always derived from a complete expected-team manifest, never from a
subset of teams selected for a particular scrape, with the season's manual
corrections (see ``roster_corrections``) applied on top.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence
from urllib.parse import urlsplit, urlunsplit

import roster_corrections

REPO_ROOT = Path(__file__).resolve().parent.parent
logger = logging.getLogger(__name__)

SPORTS = {
    # The standing manifest lists current programs; a completed season has its own.
    "wsoc": {"label": "Women's Soccer", "teams_csv": "data/input/teams_wsoc.csv"},
    "msoc": {"label": "Men's Soccer", "teams_csv": "data/input/teams.csv"},
}
SCHEMA_VERSION = 1
VALID_DIVISIONS = {"I", "II", "III"}
# The published column order. analysis/cleaning.qmd depends on it.
PLAYER_FIELDS = [
    "ncaa_id", "team", "season", "division", "jersey", "name", "position",
    "height", "class", "major", "hometown", "high_school", "previous_school", "url",
]
PROVENANCE_FIELDS = (
    "schema_version", "season", "division", "fetched_at", "requested_url",
    "source_url", "fetcher", "season_verification",
)


class PublicationError(RuntimeError):
    """Raised when caches cannot safely produce a season publication."""

    def __init__(self, problems: Iterable[str]):
        self.problems = list(problems)
        super().__init__("\n".join(self.problems))


@dataclass
class Snapshot:
    season: str
    teams: list[dict[str, Any]]
    caches: list[dict[str, Any]]
    players: list[dict[str, Any]]
    zero_teams: list[dict[str, Any]]
    failed_teams: list[dict[str, Any]]
    # ``players`` has corrections applied; these are the same players as scraped.
    scraped_players: list[dict[str, Any]] = field(default_factory=list)
    corrections: list[dict[str, str]] = field(default_factory=list)
    correction_report: dict[str, list[dict[str, str]]] = field(default_factory=dict)
    sport: str = ""
    division: str = ""  # set only when the snapshot covers one requested division

    @property
    def stem(self) -> str:
        return publication_stem(self.sport, self.season, self.division)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_season(value: str | int) -> str:
    season = str(value)
    if len(season) != 4 or not season.isdigit():
        raise PublicationError([f"season must be a four-digit year, got {value!r}"])
    return season


def normalize_profile_url(url: str) -> str:
    value = (url or "").strip()
    if not value:
        return ""
    parts = urlsplit(value)
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path.rstrip("/"), parts.query, ""))


def player_report_key(ncaa_id: int, player: dict[str, Any]) -> str:
    """Return the stable profile-backfill identity shared by writer/validator."""
    profile_url = normalize_profile_url(player.get("url", ""))
    if profile_url:
        return f"{ncaa_id}:url:{profile_url}"
    identity = {
        field: (player.get(field) or "").strip().casefold()
        for field in ("name", "jersey", "position", "class")
    }
    serialized = json.dumps(
        identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    digest = hashlib.sha256(serialized).hexdigest()
    return f"{ncaa_id}:digest:{digest}"


def atomic_text_dump(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            handle.write(value)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def atomic_json_dump(path: Path, value: Any) -> None:
    atomic_text_dump(path, json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def atomic_csv_dump(path: Path, players: Sequence[dict[str, Any]]) -> None:
    fieldnames = list(PLAYER_FIELDS)
    for player in players:
        for field in player:
            if field not in fieldnames:
                fieldnames.append(field)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(
                handle, fieldnames=fieldnames, extrasaction="ignore", lineterminator="\n"
            )
            writer.writeheader()
            writer.writerows(players)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def default_teams_csv(sport: str, season: str | int, root: Path = REPO_ROOT) -> str:
    """The season's own manifest if there is one, else the sport's standing one."""
    season_csv = root / "data" / "manifests" / f"teams_{sport}_{season}.csv"
    return str(season_csv if season_csv.exists() else root / SPORTS[sport]["teams_csv"])


def load_exclusions(path: "str | Path | None") -> dict[int, str]:
    """Load reviewed manifest exclusions (org_id, reason, review_date).

    Excluded rows (e.g. the same program listed twice in the NCAA export)
    are dropped from every load of the manifest.
    """
    if not path:
        return {}
    exclusions: dict[int, str] = {}
    with open(path, newline="", encoding="utf-8-sig") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            try:
                org_id = int(row.get("org_id") or "")
            except ValueError as error:
                raise PublicationError([f"{path}:{line}: invalid org_id"]) from error
            if not (row.get("reason") or "").strip():
                raise PublicationError([f"{path}:{line}: reason is required"])
            if org_id in exclusions:
                raise PublicationError([f"{path}:{line}: duplicate exclusion for {org_id}"])
            exclusions[org_id] = row.get("reason", "")
    return exclusions


def load_profile_exceptions(path: "str | Path | None") -> dict[str, dict[str, str]]:
    """Load reviewed player profiles that may stay unfetched (org_id, url, reason).

    Keyed like the profile report, so each row waives exactly one player page.
    """
    exceptions: dict[str, dict[str, str]] = {}
    if not path:
        return exceptions
    with open(path, newline="", encoding="utf-8-sig") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            try:
                org_id = int(row.get("org_id") or "")
            except ValueError as error:
                raise PublicationError([f"{path}:{line}: invalid org_id"]) from error
            if not (row.get("url") or "").strip():
                raise PublicationError([f"{path}:{line}: url is required"])
            if not (row.get("reason") or "").strip():
                raise PublicationError([f"{path}:{line}: reason is required"])
            key = player_report_key(org_id, row)
            if key in exceptions:
                raise PublicationError([f"{path}:{line}: duplicate profile exception"])
            exceptions[key] = row
    return exceptions


def load_team_manifest(
    csv_path: "str | Path",
    require_division: bool = False,
    season: str | int | None = None,
    exclusions_csv: "str | Path | None" = None,
    division: str | None = None,
) -> list[dict[str, Any]]:
    """Load the expected teams, resolved for ``season`` when one is given.

    Columns: ``team, url, ncaa_id, division``, plus optional ``url_format``,
    ``roster_url``, ``platform``, ``division_YYYY``, ``first_season`` and
    ``last_season``. ``division`` keeps only that division's teams.

    A row without a URL is still an expected team, so coverage reports it. A
    row without an ``ncaa_id`` cannot be cached or published; it is skipped
    with a warning.
    """
    season = normalize_season(season) if season is not None else None
    teams: list[dict[str, Any]] = []
    problems: list[str] = []
    seen_ids: set[int] = set()
    exclusions = load_exclusions(exclusions_csv)
    with open(csv_path, newline="", encoding="utf-8-sig") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            where = f"{csv_path}:{line}"

            def value(column: str) -> str:
                return (row.get(column) or "").strip()

            name = value("team")
            if not value("ncaa_id"):
                logger.warning("Skipping %s: no ncaa_id (%s)", name or "(unnamed team)", where)
                continue
            if not value("ncaa_id").isdigit() or int(value("ncaa_id")) <= 0:
                problems.append(f"{where}: invalid ncaa_id")
                continue
            ncaa_id = int(value("ncaa_id"))
            if ncaa_id in seen_ids:
                problems.append(f"{where}: duplicate ncaa_id {ncaa_id}")
            seen_ids.add(ncaa_id)
            if ncaa_id in exclusions:
                continue

            first, last = value("first_season"), value("last_season")
            bad_bounds = [bound for bound in (first, last) if bound and not re.fullmatch(r"\d{4}", bound)]
            if bad_bounds:
                problems.append(f"{where}: first_season and last_season must be four-digit years")
                continue
            if season and ((first and season < first) or (last and season > last)):
                continue

            team_division = (value(f"division_{season}") or value("division")).upper()
            url, roster_url = value("url").rstrip("/"), value("roster_url")
            if not name:
                problems.append(f"{where}: team is required")
            for label, link in (("url", url), ("roster_url", roster_url)):
                if link and not link.startswith(("https://", "http://")):
                    problems.append(f"{where}: {label} must be an http(s) URL")
            if team_division not in VALID_DIVISIONS and (team_division or require_division):
                problems.append(f"{where}: division must be I, II, or III, got {team_division!r}")
            if division and team_division != division:
                continue
            teams.append({
                "team": name,
                "ncaa_id": ncaa_id,
                "url": url,
                "division": team_division,
                "url_format": value("url_format"),
                "roster_url": roster_url,
                "platform": value("platform").lower(),
            })
    problems.extend(
        f"manifest exclusion {org_id} does not appear in the manifest"
        for org_id in exclusions if org_id not in seen_ids
    )
    if not teams:
        problems.append(f"{csv_path}: no teams found" + (f" in division {division}" if division else ""))
    if problems:
        raise PublicationError(problems)
    return teams


def publication_stem(sport: str, season: str, division: str = "") -> str:
    """File stem: ``wsoc_2026``, or ``wsoc_2026_I`` for a one-division publication."""
    return f"{sport}_{season}_{division}" if division else f"{sport}_{season}"


def profile_report_path(raw_dir: str | Path, stem: str) -> Path:
    return Path(raw_dir) / "reports" / f"profile_enrichment_{stem}.json"


def cache_path(raw_dir: str | Path, team: dict[str, Any], season: str, sport: str) -> Path:
    return Path(raw_dir) / "teams" / f"{sport}_{team['ncaa_id']}_{season}.json"


def _valid_timestamp(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None


def load_snapshot(
    raw_dir: str | Path,
    season: str | int,
    teams: Sequence[dict[str, Any]],
    sport: str,
    historical: bool = False,
    corrections: Sequence[dict[str, str]] | None = None,
    division: str = "",
) -> Snapshot:
    """Load a season's caches and apply its corrections.

    ``corrections`` defaults to the season's committed log; pass a list to use
    those entries instead.
    """
    season = normalize_season(season)
    problems: list[str] = []
    if corrections is None:
        try:
            corrections = roster_corrections.read_log(
                roster_corrections.log_path(sport, season), season
            )
        except roster_corrections.CorrectionError as error:
            raise PublicationError([str(error)]) from error
    caches: list[dict[str, Any]] = []
    players: list[dict[str, Any]] = []
    zero_teams: list[dict[str, Any]] = []
    failed_teams: list[dict[str, Any]] = []

    for team in teams:
        path = cache_path(raw_dir, team, season, sport)
        if not path.exists():
            problems.append(f"missing cache: {path}")
            continue
        try:
            with open(path, encoding="utf-8") as handle:
                cache = json.load(handle)
        except (OSError, json.JSONDecodeError) as error:
            problems.append(f"unreadable cache {path}: {error}")
            continue

        cache_players = cache.get("players")
        if not isinstance(cache_players, list):
            problems.append(f"{path}: players must be a list")
            continue
        if cache.get("ncaa_id") != team["ncaa_id"]:
            problems.append(f"{path}: NCAA ID does not match manifest")
        if cache.get("team") != team["team"]:
            problems.append(f"{path}: team name does not match manifest")
        if (cache.get("url") or "").rstrip("/") != team["url"].rstrip("/"):
            problems.append(f"{path}: base URL does not match manifest")
        # Without a resolved roster_url the cache keeps whatever URL the scraper
        # settled on.
        if not historical and team.get("roster_url") and (
            (cache.get("roster_url") or "") != team["roster_url"]
        ):
            problems.append(f"{path}: resolved roster URL does not match manifest")
        if cache.get("player_count") != len(cache_players):
            problems.append(f"{path}: player_count does not match players")
        if not historical:
            if cache.get("schema_version") != SCHEMA_VERSION:
                problems.append(f"{path}: unsupported or missing cache schema_version")
            if str(cache.get("season")) != season:
                problems.append(f"{path}: cache season is missing or incorrect")
        if (not historical or team.get("division")) and (
            cache.get("division") != team.get("division", "")
        ):
            problems.append(f"{path}: division does not match manifest")

        for index, player in enumerate(cache_players):
            if player.get("ncaa_id") != team["ncaa_id"]:
                problems.append(f"{path}: player {index} has wrong NCAA ID")
            if str(player.get("season")) != season:
                problems.append(f"{path}: player {index} has wrong season")
            if (not historical or team.get("division")) and (
                player.get("division") != team.get("division", "")
            ):
                problems.append(f"{path}: player {index} has wrong division")

        caches.append(cache)
        base_report = {
            "team": team["team"],
            "ncaa_id": team["ncaa_id"],
            "division": team.get("division", ""),
            "url": team["url"],
        }
        status = cache.get("status", "")
        if status == "ok" and cache_players:
            players.extend(cache_players)
        elif status == "empty" or (status == "ok" and not cache_players):
            zero_teams.append(base_report)
        else:
            failed_teams.append({
                **base_report,
                "status": status or "unknown",
                "error": cache.get("detail", ""),
                "source_url": cache.get("source_url", ""),
                "platform": cache.get("platform", ""),
            })

    if problems:
        raise PublicationError(problems)
    corrected, _, report = roster_corrections.apply_corrections(players, corrections)
    return Snapshot(
        season, list(teams), caches, corrected, zero_teams, failed_teams,
        scraped_players=players, corrections=list(corrections), correction_report=report,
        sport=sport, division=division,
    )


def load_exceptions(
    path: str | Path | None, season: str | int | None = None
) -> dict[int, dict[str, str]]:
    """Load reviewed coverage exceptions, keyed by NCAA ID.

    A file covering several seasons has a ``season`` column; only the rows for
    ``season`` are returned.
    """
    season = normalize_season(season) if season is not None else None
    if not path:
        return {}
    exceptions: dict[int, dict[str, str]] = {}
    with open(path, newline="", encoding="utf-8-sig") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            if "season" in row:
                row_season = (row["season"] or "").strip()
                if not re.fullmatch(r"\d{4}", row_season):
                    raise PublicationError([f"{path}:{line}: season must be a four-digit year"])
                if season is None:
                    raise PublicationError([f"{path}: a season is required to read this file"])
                if row_season != season:
                    continue
            try:
                ncaa_id = int(row.get("org_id") or "")
            except ValueError as error:
                raise PublicationError([f"{path}:{line}: invalid org_id"]) from error
            if ncaa_id in exceptions:
                raise PublicationError([f"{path}:{line}: duplicate exception for {ncaa_id}"])
            if not (row.get("reason") or "").strip() or not (row.get("review_date") or "").strip():
                raise PublicationError([f"{path}:{line}: reason and review_date are required"])
            exceptions[ncaa_id] = dict(row)
    return exceptions


def assess_snapshot(
    snapshot: Snapshot,
    exceptions: dict[int, dict[str, str]] | None = None,
    allow_partial: bool = False,
    strict: bool = True,
) -> tuple[dict[str, Any], list[str]]:
    exceptions = exceptions or {}
    problems: list[str] = []
    expected_ids = {team["ncaa_id"] for team in snapshot.teams}
    for ncaa_id in exceptions:
        if ncaa_id not in expected_ids:
            problems.append(f"coverage exception references unknown team {ncaa_id}")

    uncovered = snapshot.zero_teams + snapshot.failed_teams
    uncovered_ids = {team["ncaa_id"] for team in uncovered}
    if strict:
        for team in uncovered:
            ncaa_id = team["ncaa_id"]
            if ncaa_id not in exceptions:
                problems.append(
                    f"unwaived {team.get('status', 'empty')} result: {team['team']} ({ncaa_id})"
                )
        for ncaa_id in exceptions.keys() - uncovered_ids:
            problems.append(f"stale coverage exception for successful team {ncaa_id}")
        if uncovered and exceptions and not allow_partial:
            problems.append("coverage exceptions require explicit --allow-partial")

    if strict:
        # Rosters converted from the season CSVs that predate the caches never had
        # provenance. Report them once, not once per team and field.
        imported = sum(1 for cache in snapshot.caches if cache.get("imported_from"))
        if imported:
            problems.append(
                f"{imported} team cache(s) were imported from earlier season CSVs and have no "
                "fetch provenance or season verification"
            )
        for cache in snapshot.caches:
            if cache.get("imported_from"):
                continue
            for field in PROVENANCE_FIELDS:
                if not cache.get(field):
                    problems.append(
                        f"{cache.get('team', cache.get('ncaa_id'))}: missing provenance field {field}"
                    )
            if cache.get("fetched_at") and not _valid_timestamp(cache["fetched_at"]):
                problems.append(f"{cache.get('team')}: fetched_at must be timezone-aware ISO-8601")
            if cache.get("status") == "ok" and cache.get("season_verification") not in {
                "matched", "url_only"
            }:
                problems.append(f"{cache.get('team')}: successful cache lacks accepted season verification")

        blank_names = [p for p in snapshot.players if not (p.get("name") or "").strip()]
        if blank_names:
            problems.append(f"{len(blank_names)} player(s) have blank names")
        profile_urls = [
            (p.get("url") or "").strip() for p in snapshot.players if (p.get("url") or "").strip()
        ]
        duplicate_urls = sorted(url for url, count in Counter(profile_urls).items() if count > 1)
        if duplicate_urls:
            problems.append(f"{len(duplicate_urls)} duplicate profile URL(s) require review")
        identities = [
            (p.get("ncaa_id"), (p.get("name") or "").strip().casefold(), (p.get("jersey") or "").strip())
            for p in snapshot.players
        ]
        duplicate_identities = sum(count - 1 for count in Counter(identities).values() if count > 1)
        if duplicate_identities:
            problems.append(f"{duplicate_identities} duplicate team/name/jersey row(s) require review")

    divisions: dict[str, dict[str, int]] = {}
    for team in snapshot.teams:
        division = team.get("division") or "unassigned"
        row = divisions.setdefault(division, {
            "expected": 0, "successful": 0, "empty": 0, "failed": 0,
            "unsupported": 0, "waived": 0, "players": 0,
        })
        row["expected"] += 1
    successful_ids = {
        cache.get("ncaa_id") for cache in snapshot.caches
        if cache.get("status") == "ok" and cache.get("players")
    }
    players_by_team = Counter(p.get("ncaa_id") for p in snapshot.players)
    for team in snapshot.teams:
        division = team.get("division") or "unassigned"
        ncaa_id = team["ncaa_id"]
        if ncaa_id in successful_ids:
            divisions[division]["successful"] += 1
            divisions[division]["players"] += players_by_team[ncaa_id]
        elif ncaa_id in {t["ncaa_id"] for t in snapshot.zero_teams}:
            divisions[division]["empty"] += 1
        else:
            divisions[division]["failed"] += 1
            failed = next((t for t in snapshot.failed_teams if t["ncaa_id"] == ncaa_id), {})
            if failed.get("status") == "unsupported":
                divisions[division]["unsupported"] += 1
        if ncaa_id in exceptions:
            divisions[division]["waived"] += 1

    if problems and not uncovered:
        publication_status = "invalid"
    elif not uncovered:
        publication_status = "complete"
    elif allow_partial and len(exceptions) == len(uncovered):
        publication_status = "partial"
    else:
        publication_status = "incomplete"
    coverage = {
        "season": snapshot.season,
        "generated_at": utc_now(),
        "publication_status": publication_status,
        "expected_teams": len(snapshot.teams),
        "successful_teams": len(successful_ids),
        "player_count": len(snapshot.players),
        "divisions": divisions,
        "uncovered_teams": uncovered,
        "coverage_exceptions": [exceptions[ncaa_id] for ncaa_id in sorted(exceptions)],
        "validation_problems": problems,
    }
    failed_refreshes = [
        {"team": cache["team"], "ncaa_id": cache["ncaa_id"], **cache["failed_refresh"]}
        for cache in snapshot.caches if cache.get("failed_refresh")
    ]
    if failed_refreshes:  # published from an earlier scrape
        coverage["failed_refreshes"] = failed_refreshes
    if snapshot.corrections:
        coverage["corrections"] = {
            "changes": len(snapshot.corrections), **snapshot.correction_report,
        }
    return coverage, problems


def publish_snapshot(
    raw_dir: str | Path,
    snapshot: Snapshot,
    exceptions: dict[int, dict[str, str]] | None = None,
    allow_partial: bool = False,
    historical: bool = False,
) -> dict[str, Any]:
    raw_dir = Path(raw_dir)
    coverage, problems = assess_snapshot(
        snapshot, exceptions=exceptions, allow_partial=allow_partial, strict=not historical
    )
    # Rebuilds may expose incomplete data, but never conceal it. Promotion uses
    # assess_snapshot separately and rejects any problems before writing.
    coverage["validation_problems"] = problems
    stem = snapshot.stem
    atomic_json_dump(raw_dir / "json" / f"rosters_{stem}.json", snapshot.players)
    atomic_csv_dump(raw_dir / "csv" / f"rosters_{stem}.csv", snapshot.players)
    atomic_json_dump(
        raw_dir / "reports" / f"zero_players_{stem}.json", snapshot.zero_teams
    )
    atomic_json_dump(
        raw_dir / "reports" / f"failed_teams_{stem}.json", snapshot.failed_teams
    )
    atomic_json_dump(
        raw_dir / "reports" / f"coverage_{stem}.json", coverage
    )
    return coverage


def _validate_csv(raw_dir: Path, snapshot: Snapshot) -> list[str]:
    stem = snapshot.stem
    path = raw_dir / "csv" / f"rosters_{stem}.csv"
    if not path.exists():
        return [f"missing aggregate CSV: {path}"]
    with open(path, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if len(rows) != len(snapshot.players):
        return [f"CSV has {len(rows)} players; caches have {len(snapshot.players)}"]
    problems = []
    for index, (row, player) in enumerate(zip(rows, snapshot.players)):
        for field in PLAYER_FIELDS:
            expected = "" if player.get(field) is None else str(player.get(field, ""))
            if row.get(field, "") != expected:
                problems.append(f"CSV row {index + 2} differs in {field}")
                break
    return problems


def validate_publication(raw_dir: str | Path, snapshot: Snapshot) -> list[str]:
    raw_dir = Path(raw_dir)
    problems = _validate_csv(raw_dir, snapshot)
    stem = snapshot.stem
    json_path = raw_dir / "json" / f"rosters_{stem}.json"
    try:
        with open(json_path, encoding="utf-8") as handle:
            aggregate = json.load(handle)
        if aggregate != snapshot.players:
            problems.append("aggregate JSON does not equal manifest-ordered cache players")
    except (OSError, json.JSONDecodeError) as error:
        problems.append(f"unreadable aggregate JSON: {error}")

    stem = snapshot.stem
    expected_reports = {
        f"zero_players_{stem}.json": snapshot.zero_teams,
        f"failed_teams_{stem}.json": snapshot.failed_teams,
    }
    for filename, expected in expected_reports.items():
        path = raw_dir / "reports" / filename
        try:
            with open(path, encoding="utf-8") as handle:
                actual = json.load(handle)
            if actual != expected:
                problems.append(f"report does not match caches: {filename}")
        except (OSError, json.JSONDecodeError) as error:
            problems.append(f"unreadable report {filename}: {error}")
    return problems


def validate_coverage_report(
    raw_dir: str | Path,
    expected: dict[str, Any],
    stem: str,
) -> list[str]:
    path = Path(raw_dir) / "reports" / f"coverage_{stem}.json"
    try:
        with open(path, encoding="utf-8") as handle:
            actual = json.load(handle)
    except (OSError, json.JSONDecodeError) as error:
        return [f"unreadable or missing coverage report: {error}"]
    comparable_actual = dict(actual)
    comparable_expected = dict(expected)
    comparable_actual.pop("generated_at", None)
    comparable_expected.pop("generated_at", None)
    if comparable_actual != comparable_expected:
        return ["coverage report does not match the assessed snapshot"]
    return []


def validate_profile_report(
    raw_dir: str | Path,
    snapshot: Snapshot,
    required: bool = False,
    exceptions: dict[str, dict[str, str]] | None = None,
) -> list[str]:
    exceptions = exceptions or {}
    # The backfiller works on the caches, so its report describes scraped players.
    players = snapshot.scraped_players
    stem = snapshot.stem
    path = profile_report_path(raw_dir, stem)
    if not path.exists():
        return [f"missing profile enrichment report: {path}"] if required else []
    problems: list[str] = []
    try:
        with open(path, encoding="utf-8") as handle:
            report = json.load(handle)
    except (OSError, json.JSONDecodeError) as error:
        return [f"unreadable profile enrichment report: {error}"]
    if str(report.get("season")) != snapshot.season:
        problems.append("profile report season does not match")
    if report.get("player_count") != len(players):
        problems.append("profile report player_count does not match caches")
    if not report.get("generated_at"):
        problems.append("profile report lacks generated_at")
    results = report.get("player_results")
    if not isinstance(results, dict) or len(results) != len(players):
        problems.append("profile report player_results do not cover every player")
        results = results if isinstance(results, dict) else {}
    unstable = [key for key in results if ":url:" not in key and ":digest:" not in key]
    if unstable:
        problems.append(f"profile report has {len(unstable)} legacy/unstable identity key(s)")
    expected_keys = {player_report_key(player["ncaa_id"], player) for player in players}
    if set(results) != expected_keys:
        problems.append("profile report player identities do not match current caches")
    summary = report.get("summary") or {}
    record_states = Counter(
        str(record.get("status", "")) for record in results.values() if isinstance(record, dict)
    )
    unfinished = {
        key: record.get("status") for key, record in results.items()
        if isinstance(record, dict) and record.get("status") in ("pending", "failed")
    }
    unwaived = Counter(state for key, state in unfinished.items() if key not in exceptions)
    stale = exceptions.keys() - unfinished.keys()
    if stale:
        problems.append(f"{len(stale)} stale profile exception(s) match no unfinished profile")
    for state in ("pending", "failed"):
        if unwaived[state]:
            problems.append(f"profile report has {unwaived[state]} unwaived {state} profile(s)")
        if summary.get(state, 0) != record_states[state]:
            problems.append(f"profile summary and records disagree for {state}")
    expected_missing = {
        field: sum(not (player.get(field) or "").strip() for player in players)
        for field in ("hometown", "high_school", "previous_school")
    }
    if report.get("after_missing") != expected_missing:
        problems.append("profile report after_missing does not match caches")
    return problems


def promote_snapshot(
    source: str | Path,
    destination: str | Path,
    snapshot: Snapshot,
) -> None:
    """Promote target-season files with per-file rollback journaling.

    Other seasons are deliberately untouched. If a write fails midway, every
    file written by this call is restored so the destination cannot combine
    cache generations.
    """
    source, destination = Path(source), Path(destination)
    stem = snapshot.stem
    backup_paths: list[tuple[Path, Path | None]] = []

    def begin_write(target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            backup_paths.append((target, None))
            return
        descriptor, backup = tempfile.mkstemp(
            prefix=f".{target.name}.promotion-backup.", dir=target.parent
        )
        os.close(descriptor)
        os.unlink(backup)
        shutil.copy2(target, backup)
        backup_paths.append((target, Path(backup)))

    def rollback() -> None:
        for target, backup in reversed(backup_paths):
            if backup is None:
                try:
                    target.unlink()
                except FileNotFoundError:
                    pass
                continue
            if backup.exists():
                os.replace(backup, target)

    try:
        for team in snapshot.teams:
            source_cache = cache_path(source, team, snapshot.season, snapshot.sport)
            with open(source_cache, encoding="utf-8") as handle:
                value = json.load(handle)
            target = cache_path(destination, team, snapshot.season, snapshot.sport)
            begin_write(target)
            atomic_json_dump(target, value)

        relative_paths = [
            Path("json") / f"rosters_{stem}.json",
            Path("csv") / f"rosters_{stem}.csv",
            Path("reports") / f"zero_players_{stem}.json",
            Path("reports") / f"failed_teams_{stem}.json",
            Path("reports") / f"profile_enrichment_{stem}.json",
            Path("reports") / f"coverage_{stem}.json",
        ]
        for relative in relative_paths:
            source_path = source / relative
            if source_path.exists():
                target = destination / relative
                begin_write(target)
                atomic_text_dump(target, source_path.read_text(encoding="utf-8"))
    except Exception:
        rollback()
        raise

    for _target, backup in backup_paths:
        if backup is not None and backup.exists():
            backup.unlink()


def _add_common(parser: argparse.ArgumentParser, raw_default: bool = True) -> None:
    parser.add_argument("--season", required=True)
    parser.add_argument("--sport", required=True, choices=sorted(SPORTS))
    parser.add_argument("--division", choices=("I", "II", "III"),
                        help="cover one division, in files suffixed _I, _II or _III")
    parser.add_argument("--teams-csv",
                        help="team manifest (default: data/manifests/teams_{sport}_{season}.csv, "
                             "else the sport's file in data/input)")
    if raw_default:
        parser.add_argument("--raw-dir", default=str(REPO_ROOT / "data" / "raw"))
    parser.add_argument("--coverage-exceptions")
    parser.add_argument("--profile-exceptions",
                        help="Committed CSV of reviewed player profiles that may stay "
                             "unfetched, columns org_id/url/reason")
    parser.add_argument("--manifest-exclusions",
                        help="Committed CSV of reviewed manifest exclusions "
                             "(e.g. duplicate NCAA listings), columns org_id/reason")
    parser.add_argument("--allow-partial", action="store_true")


def _load(args: argparse.Namespace, historical: bool = False) -> Snapshot:
    teams = load_team_manifest(
        args.teams_csv or default_teams_csv(args.sport, args.season),
        require_division=not historical, season=args.season,
        exclusions_csv=args.manifest_exclusions, division=args.division,
    )
    raw_dir = args.raw_dir if hasattr(args, "raw_dir") else args.source
    return load_snapshot(
        raw_dir, args.season, teams, args.sport,
        historical=historical, division=args.division or "",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("rebuild", "rebuild-historical", "validate"):
        subparser = subparsers.add_parser(command)
        _add_common(subparser)
        if command == "validate":
            subparser.add_argument("--strict", action="store_true")
            subparser.add_argument("--historical", action="store_true")
    promote = subparsers.add_parser("promote")
    _add_common(promote, raw_default=False)
    promote.add_argument("--source", required=True)
    promote.add_argument("--dest", required=True)
    promote.add_argument("--strict", action="store_true")
    promote.add_argument("--historical", action="store_true")

    args = parser.parse_args()
    historical = args.command == "rebuild-historical" or getattr(args, "historical", False)
    snapshot = _load(args, historical=historical)
    exceptions = load_exceptions(args.coverage_exceptions, season=args.season)
    profile_exceptions = load_profile_exceptions(args.profile_exceptions)
    raw_dir = Path(args.raw_dir if hasattr(args, "raw_dir") else args.source)

    if args.command in {"rebuild", "rebuild-historical"}:
        coverage = publish_snapshot(
            raw_dir, snapshot, exceptions=exceptions,
            allow_partial=args.allow_partial if hasattr(args, "allow_partial") else False,
            historical=historical,
        )
        print(json.dumps(coverage, indent=2))
        return

    coverage, problems = assess_snapshot(
        snapshot, exceptions=exceptions, allow_partial=args.allow_partial,
        strict=(args.strict or args.command == "promote") and not historical,
    )
    if args.command == "validate":
        problems.extend(validate_publication(raw_dir, snapshot))
        if not historical:
            problems.extend(validate_profile_report(
                raw_dir, snapshot, required=False, exceptions=profile_exceptions))
        if not getattr(args, "historical", False):
            # Publishing always records the strict assessment.
            published, _ = assess_snapshot(
                snapshot, exceptions=exceptions, allow_partial=args.allow_partial, strict=True)
            problems.extend(validate_coverage_report(raw_dir, published, snapshot.stem))
        if problems:
            raise PublicationError(problems)
        print(json.dumps(coverage, indent=2))
        return

    problems.extend(validate_profile_report(
        raw_dir, snapshot, required=True, exceptions=profile_exceptions))
    if problems:
        raise PublicationError(problems)
    coverage = publish_snapshot(
        raw_dir, snapshot, exceptions=exceptions, allow_partial=args.allow_partial
    )
    problems.extend(validate_publication(raw_dir, snapshot))
    if problems:
        raise PublicationError(problems)
    promote_snapshot(raw_dir, args.dest, snapshot)
    print(json.dumps(coverage, indent=2))


if __name__ == "__main__":
    main()
