#!/usr/bin/env python3
"""Backfill roster detail fields from the profile URLs already in team caches.

This intentionally does not re-fetch roster pages. It updates the existing
per-team cache files in small, resumable batches, then publishes the aggregate
artifacts from the complete expected-team snapshot.
"""

import argparse
import json
import logging
from collections import Counter
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple

from bs4 import BeautifulSoup

from roster_fields import FieldExtractors, parse_player_profile
from roster_publication import (
    REPO_ROOT,
    SPORTS,
    atomic_json_dump,
    cache_path,
    default_teams_csv,
    load_snapshot,
    load_exceptions,
    load_team_manifest,
    normalize_season,
    player_report_key,
    profile_report_path,
    publish_snapshot,
    utc_now,
)
from soccer_scraper import PROFILE_WAIT_SELECTOR, build_fetcher, is_player_page


logger = logging.getLogger(__name__)
TARGET_FIELDS = ("hometown", "high_school", "previous_school")
FINAL_STATES = {"updated", "no_values", "not_needed"}


def field_counts(players: Iterable[Dict[str, Any]]) -> Dict[str, int]:
    players = list(players)
    return {
        field: sum(not (player.get(field) or "").strip() for player in players)
        for field in TARGET_FIELDS
    }


def needs_backfill(player: Dict[str, Any]) -> bool:
    return bool((player.get("url") or "").strip()) and any(
        not (player.get(field) or "").strip() for field in TARGET_FIELDS
    )


class ProfileBackfiller:
    def __init__(self, raw_dir: Path, season: str, sport: str = "wsoc",
                 fetch_mode: str = "auto", concurrency: int = 6, per_host: int = 3,
                 delay_min: float = 0.3, delay_max: float = 0.8,
                 teams_csv: str | Path | None = None,
                 exclusions_csv: str | Path | None = None, division: str = ""):
        self.raw_dir = Path(raw_dir)
        self.season = normalize_season(season)
        self.sport = sport
        self.snapshot = None
        self.division = division
        self.report_path = None
        self.teams_csv = teams_csv or default_teams_csv(sport, self.season)
        self.exclusions_csv = exclusions_csv
        self.fetcher = build_fetcher(
            fetch_mode, max_concurrency=concurrency, max_per_host=per_host,
            min_delay=delay_min, max_delay=delay_max,
        )
        self.deduplicated_school_fields = 0
        self.reclassified_high_schools = 0

    def close(self) -> None:
        self.fetcher.close()

    def _load_caches(self) -> List[Tuple[Path, Dict[str, Any]]]:
        teams = load_team_manifest(
            self.teams_csv, season=self.season,
            exclusions_csv=self.exclusions_csv, division=self.division or None,
        )
        self.snapshot = load_snapshot(
            self.raw_dir, self.season, teams, self.sport, division=self.division
        )
        self.report_path = profile_report_path(self.raw_dir, self.snapshot.stem)
        return [
            (cache_path(self.raw_dir, team, self.season, self.sport), cache)
            for team, cache in zip(self.snapshot.teams, self.snapshot.caches)
            if cache.get("status") == "ok"
        ]

    @staticmethod
    def _player_key(cache: Dict[str, Any], player: Dict[str, Any]) -> str:
        return player_report_key(cache["ncaa_id"], player)

    def _load_previous_report(self) -> Dict[str, Any]:
        if not self.report_path.exists():
            return {}
        try:
            with open(self.report_path, encoding="utf-8") as handle:
                report = json.load(handle)
            if str(report.get("season")) == self.season:
                return report
        except (OSError, json.JSONDecodeError) as error:
            logger.warning("Ignoring unreadable prior profile report: %s", error)
        return {}

    def _write_report(self, baseline: Dict[str, int], caches: List[Tuple[Path, Dict[str, Any]]],
                      results: Dict[str, Dict[str, Any]]) -> None:
        players = [player for _, cache in caches for player in cache.get("players", [])]
        statuses = Counter(result["status"] for result in results.values())
        report = {
            "season": self.season,
            "generated_at": utc_now(),
            "target_fields": list(TARGET_FIELDS),
            "player_count": len(players),
            "before_missing": baseline,
            "after_missing": field_counts(players),
            "deduplicated_school_fields": self.deduplicated_school_fields,
            "reclassified_high_schools": self.reclassified_high_schools,
            "summary": {
                "attempted": sum(statuses[state] for state in ("updated", "no_values", "failed")),
                "updated": statuses["updated"],
                "no_values": statuses["no_values"],
                "failed": statuses["failed"],
                "not_needed": statuses["not_needed"],
                "pending": statuses["pending"],
            },
            "player_results": results,
        }
        atomic_json_dump(self.report_path, report)

    def run(self, batch_size: int = 50, retry_all: bool = False,
            max_profiles: int = None, retry_no_values: bool = False,
            retry_field: str = None, normalize_only: bool = False,
            coverage_exceptions: Dict[int, Dict[str, str]] = None,
            allow_partial: bool = False) -> Dict[str, Any]:
        caches = self._load_caches()
        players = [player for _, cache in caches for player in cache.get("players", [])]
        prior_report = self._load_previous_report()
        prior_results = prior_report.get("player_results", {})
        if not isinstance(prior_results, dict):
            prior_results = {}

        entries = []
        current_keys = set()
        for cache_index, (_, cache) in enumerate(caches):
            for player_index, player in enumerate(cache.get("players", [])):
                key = self._player_key(cache, player)
                if key in current_keys:
                    raise ValueError(
                        f"Player identity collision for {key}; "
                        "URL-less rows must differ in name, jersey, position, or class"
                    )
                current_keys.add(key)
                entries.append((cache_index, player_index, key))

        # A report from a different roster cannot provide a meaningful baseline.
        # In particular, legacy ncaa_id:index keys are never matched to a reordered roster.
        if prior_report and set(prior_results) == current_keys and prior_report.get("before_missing"):
            baseline = prior_report["before_missing"]
        else:
            baseline = field_counts(players)
            if prior_report:
                # The identity keys are content-derived (profile URL or a
                # digest), not positional, so per-player outcomes survive a
                # roster change: reuse the entries whose keys still match.
                reusable = sum(1 for key in prior_results if key in current_keys)
                logger.info(
                    "Profile report covers %d/%d current player(s); "
                    "reusing matching entries and recomputing the baseline",
                    reusable, len(current_keys),
                )
                prior_results = {
                    key: value for key, value in prior_results.items()
                    if key in current_keys
                }

        deduplicated_now = 0
        reclassified_now = 0
        for path, cache in caches:
            cache_changed = False
            for player in cache.get("players", []):
                if FieldExtractors.dedupe_school_fields(player):
                    deduplicated_now += 1
                    cache_changed = True
                if FieldExtractors.reclassify_high_school_from_previous(player):
                    reclassified_now += 1
                    cache_changed = True
            if cache_changed:
                # Rewrite the complete cache object so roster timestamps and all
                # scraper provenance fields remain intact.
                atomic_json_dump(path, cache)
        self.deduplicated_school_fields = (
            prior_report.get("deduplicated_school_fields", 0) + deduplicated_now
        )
        self.reclassified_high_schools = (
            prior_report.get("reclassified_high_schools", 0) + reclassified_now
        )
        results: Dict[str, Dict[str, Any]] = {}
        targets = []

        for cache_index, player_index, key in entries:
            cache = caches[cache_index][1]
            player = cache["players"][player_index]
            prior = prior_results.get(key, {})
            if not isinstance(prior, dict):
                prior = {}
            record = dict(prior)
            record.update({
                "team": cache.get("team", ""),
                "ncaa_id": cache.get("ncaa_id"),
                "name": player.get("name", ""),
                "url": player.get("url", ""),
                "status": prior.get("status", "pending"),
            })
            results[key] = record
            if normalize_only:
                continue
            if not needs_backfill(player):
                record["status"] = "not_needed"
            elif prior.get("status") == "updated":
                # A refreshed sparse roster can retain the same stable key while
                # losing values the previous profile fetch had filled.
                record["status"] = "pending"
                targets.append((cache_index, player_index, key))
            elif retry_field and prior.get("status") in FINAL_STATES:
                # An explicit field retry revisits finished rows, no_values
                # included, but only where that field is still blank.
                if not (player.get(retry_field) or "").strip():
                    record["status"] = "pending"
                    targets.append((cache_index, player_index, key))
            elif prior.get("status") == "no_values":
                # Sites that provided nothing re-probe only on request
                # (--retry-no-values); otherwise no_values is final so runs
                # converge instead of refetching every unchanged page.
                record["status"] = "pending" if retry_no_values else "no_values"
                if retry_no_values:
                    targets.append((cache_index, player_index, key))
            elif prior.get("status") == "not_needed":
                # Reports written by an interrupted older run used
                # "not_needed" as a placeholder for unvisited players.
                # A still-incomplete row is therefore pending, not final.
                record["status"] = "pending"
                targets.append((cache_index, player_index, key))
            elif retry_field:
                if not (player.get(retry_field) or "").strip():
                    targets.append((cache_index, player_index, key))
            elif retry_no_values:
                if prior.get("status") == "no_values":
                    targets.append((cache_index, player_index, key))
            elif retry_all or prior.get("status") not in FINAL_STATES:
                targets.append((cache_index, player_index, key))

        if max_profiles is not None:
            targets = targets[:max(0, max_profiles)]
        logger.info("Profile backfill: %d player(s), %d URL(s) to fetch", len(players), len(targets))
        for start in range(0, len(targets), max(1, batch_size)):
            batch = targets[start:start + max(1, batch_size)]
            items = []
            for cache_index, player_index, _ in batch:
                player = caches[cache_index][1]["players"][player_index]
                url = player["url"].strip()
                referer = url.split("/sports")[0] if "/sports" in url else None
                items.append((url, referer))
            # The page is already loaded at DOMContentLoaded; a short wait is
            # enough for known bio widgets while avoiding a 2.5s timeout for
            # sites that simply do not expose one of those selectors.
            fetched = self.fetcher.fetch_many(
                items, wait_selector=PROFILE_WAIT_SELECTOR, wait_ms=500
            )
            changed_caches = set()
            for (cache_index, player_index, key), fetched in zip(batch, fetched):
                player = caches[cache_index][1]["players"][player_index]
                record = results[key]
                status, html, final_url = fetched
                record.pop("detail", None)
                before = {field: player.get(field, "") for field in TARGET_FIELDS}
                if status == 200 and html and not is_player_page(player["url"].strip(), final_url):
                    record["status"] = "no_values"
                    record["detail"] = f"redirected to {final_url}"
                elif status == 200 and html:
                    try:
                        parse_audit: Dict[str, Any] = {}
                        parse_player_profile(
                            BeautifulSoup(html, "html.parser"), player, audit=parse_audit
                        )
                        after = {field: player.get(field, "") for field in TARGET_FIELDS}
                        record["status"] = "updated" if after != before else "no_values"
                        record["filled_fields"] = [
                            field for field in TARGET_FIELDS if not before[field] and after[field]
                        ]
                        if parse_audit.get("low_confidence_fields"):
                            record["low_confidence_fields"] = parse_audit["low_confidence_fields"]
                        changed_caches.add(cache_index)
                    except Exception as error:
                        record["status"] = "failed"
                        record["detail"] = f"parse error: {error}"
                else:
                    record["status"] = "failed"
                    record["detail"] = f"HTTP {status}"

            for cache_index in changed_caches:
                path, cache = caches[cache_index]
                atomic_json_dump(path, cache)
            self._write_report(baseline, caches, results)

        # Corrected players are copies, so reload to publish the values just filled.
        self._load_caches()
        publish_snapshot(
            self.raw_dir, self.snapshot,
            exceptions=coverage_exceptions, allow_partial=allow_partial,
        )
        self._write_report(baseline, caches, results)
        with open(self.report_path, encoding="utf-8") as handle:
            return json.load(handle)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill cached roster profiles without re-scraping rosters")
    parser.add_argument("--season", required=True, help="Roster season to backfill")
    parser.add_argument("--sport", choices=sorted(SPORTS), required=True)
    parser.add_argument("--division", choices=("I", "II", "III"), default="",
                        help="Only this division, using its _I, _II or _III season files")
    parser.add_argument("--teams-csv", action="store", default=None,
                        help="Expected-team manifest CSV (default: the season's)")
    parser.add_argument("--output-dir", default=str(REPO_ROOT / "data" / "raw"),
                        help="Raw data directory containing teams/, json/, csv/, and reports/")
    parser.add_argument("--fetch", choices=("auto", "browser", "requests"), default="auto")
    parser.add_argument("--concurrency", type=int, default=6)
    parser.add_argument("--per-host", type=int, default=3)
    parser.add_argument("--delay-min", type=float, default=0.3)
    parser.add_argument("--delay-max", type=float, default=0.8)
    parser.add_argument("--batch-size", type=int, default=50,
                        help="Profiles per checkpointed batch (default: 50)")
    parser.add_argument("--retry-all", action="store_true",
                        help="Revisit profiles already recorded as updated or no-values")
    parser.add_argument("--retry-no-values", action="store_true",
                        help="Revisit only profiles previously fetched with no parsed target details")
    parser.add_argument("--retry-field", choices=TARGET_FIELDS,
                        help="Revisit every profile still missing this specific target field")
    parser.add_argument("--normalize-only", action="store_true",
                        help="Normalize cached fields and rebuild aggregates without fetching profiles")
    parser.add_argument("--coverage-exceptions",
                        help="Committed CSV of reviewed coverage exceptions for partial publication")
    parser.add_argument("--manifest-exclusions",
                        help="CSV of reviewed manifest exclusions (e.g. duplicate NCAA listings)")
    parser.add_argument("--allow-partial", action="store_true",
                        help="Republish a reviewed partial season instead of refusing incomplete coverage")
    parser.add_argument("--max-profiles", type=int,
                        help="Process at most this many profiles, then checkpoint and exit")
    args = parser.parse_args()

    backfiller = ProfileBackfiller(
        Path(args.output_dir), args.season, sport=args.sport,
        fetch_mode=args.fetch, concurrency=args.concurrency, per_host=args.per_host,
        delay_min=args.delay_min, delay_max=args.delay_max,
        teams_csv=args.teams_csv, exclusions_csv=args.manifest_exclusions,
        division=args.division,
    )
    try:
        report = backfiller.run(
            args.batch_size, args.retry_all, args.max_profiles, args.retry_no_values,
            args.retry_field, args.normalize_only,
            coverage_exceptions=load_exceptions(args.coverage_exceptions, season=args.season),
            allow_partial=args.allow_partial,
        )
    finally:
        backfiller.close()
    print(json.dumps(report["summary"], indent=2))


if __name__ == "__main__":
    main()
