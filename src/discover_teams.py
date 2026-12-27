#!/usr/bin/env python3
"""Repair team manifest URLs from the NCAA Membership Directory.

``import`` snapshots the directory's soccer sponsors, including each school's
official athletics site. The directory answers scripted requests with HTTP 403,
so open its URL (``NCAA_DIRECTORY_URL``; sport codes WSO and MSO) in a browser,
save the JSON, and pass it with ``--from-file``.
``resolve`` finds the sport's page on that site without parsing players.
``apply`` is offline and writes the resolved URLs into the manifest.

Rows are joined to the directory on ``ncaa_id`` (the directory's ``orgId``).
Resolution only establishes the sport's base URL. The scraper still builds the
season-specific roster URL and verifies the season on the page.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from roster_publication import (
    REPO_ROOT,
    SPORTS,
    PublicationError,
    atomic_json_dump,
    atomic_text_dump,
    default_teams_csv,
    load_team_manifest,
    utc_now,
)
from soccer_scraper import BrowserFetcher

NCAA_DIRECTORY_URL = (
    "https://web3.ncaa.org/directory/api/directory/memberList?type=12&sportCode={code}"
)
SPORT_CODES = {"wsoc": "WSO", "msoc": "MSO"}
DIVISIONS = {1: "I", 2: "II", 3: "III"}
SPORT_LINK_SELECTOR = 'a[href*="soccer"], a[href*="soc"]'
# Tried on the official site only when its pages expose no sport link.
PROBE_SLUGS = {
    "wsoc": ("womens-soccer", "wsoc/index", "soccer"),
    "msoc": ("mens-soccer", "msoc/index", "soccer"),
}


def payload_hash(programs: list[dict[str, Any]]) -> str:
    payload = json.dumps(programs, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def normalize_http_url(value: Any) -> str:
    url = str(value or "").strip()
    if not url:
        return ""
    if not url.lower().startswith(("https://", "http://")):
        url = "https://" + url.lstrip("/")
    return url.split("#")[0].rstrip("/") if urlparse(url).netloc else ""


def host_key(url: str) -> str:
    host = (urlparse(url).hostname or "").casefold()
    return host[4:] if host.startswith("www.") else host


# ---------------------------------------------------------------------------
# NCAA directory
# ---------------------------------------------------------------------------

def normalize_ncaa_directory(payload: Any) -> list[dict[str, Any]]:
    """Validate NCAA rows while retaining each complete raw row."""
    if not isinstance(payload, list) or not payload:
        raise PublicationError(["NCAA directory response must be a nonempty JSON list"])
    problems: list[str] = []
    programs: list[dict[str, Any]] = []
    seen: set[int] = set()
    years = {row.get("academicYear") for row in payload if isinstance(row, dict)}
    if len(years) != 1:
        problems.append(f"NCAA directory mixes academic years: {sorted(map(str, years))}")
    for index, row in enumerate(payload):
        try:
            org_id = int(row["orgId"])
        except (TypeError, KeyError, ValueError):
            problems.append(f"NCAA row {index}: invalid orgId")
            continue
        if org_id in seen:
            problems.append(f"NCAA row {index}: duplicate orgId {org_id}")
            continue
        seen.add(org_id)
        if row.get("deactive") != "N":
            problems.append(f"org_id {org_id}: row is not active")
        if row.get("division") not in DIVISIONS:
            problems.append(f"org_id {org_id}: unsupported division {row.get('division')!r}")
        programs.append({
            "ncaa_id": org_id,
            "school": str(row.get("nameOfficial") or "").strip(),
            "division": DIVISIONS.get(row.get("division"), ""),
            "athletics_url": normalize_http_url(row.get("athleticWebUrl")),
            "source_raw": row,
        })
    if problems:
        raise PublicationError(problems)
    return sorted(programs, key=lambda row: row["ncaa_id"])


def import_ncaa_directory(sport: str, source: Path, path: Path) -> dict[str, Any]:
    """Validate a directory response saved from a browser and snapshot it."""
    try:
        payload = json.loads(source.read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PublicationError([f"{source}: unreadable NCAA directory JSON: {error}"]) from error
    programs = normalize_ncaa_directory(payload)
    atomic_json_dump(path, {
        "schema_version": 1,
        "source": "NCAA Membership Directory",
        "source_url": NCAA_DIRECTORY_URL.format(code=SPORT_CODES[sport]),
        "imported_at": utc_now(),
        "sport": sport,
        "academic_year": payload[0]["academicYear"],
        "content_sha256": payload_hash(programs),
        "programs": programs,
    })
    return {"program_count": len(programs), "path": str(path)}


def load_directory(path: Path, sport: str) -> dict[int, dict[str, Any]]:
    if not path.exists():
        raise PublicationError([f"{path} not found; run the import subcommand first"])
    snapshot = json.loads(path.read_text(encoding="utf-8"))
    programs = snapshot.get("programs") or []
    problems = []
    if snapshot.get("sport") != sport:
        problems.append(f"{path}: snapshot is not for {sport}")
    if snapshot.get("content_sha256") != payload_hash(programs):
        problems.append(f"{path}: content_sha256 does not match programs")
    if problems:
        raise PublicationError(problems)
    return {row["ncaa_id"]: row for row in programs}


# ---------------------------------------------------------------------------
# Link discovery
# ---------------------------------------------------------------------------

def slug_gender(slug: str) -> str | None:
    """Classify a ``/sports/<slug>`` segment as wsoc, msoc, neutral, or None.

    Matches the whole slug: 'mens-soccer' is a substring of 'womens-soccer'.
    """
    match = re.fullmatch(
        r"(?:(w|women|womens|women-s|m|men|mens|men-s)[-_]?)?(?:soccer|soc)",
        slug.casefold().replace("'", ""),
    )
    if not match:
        return None
    if not match.group(1):
        return "neutral"
    return "wsoc" if match.group(1).startswith("w") else "msoc"


def text_gender(text: str) -> str | None:
    text = re.sub(r"[’‘]", "'", text.casefold())
    women = bool(re.search(r"\bwomen(?:'?s)?\b", text))
    men = bool(re.search(r"\bmen(?:'?s)?\b", text))
    if women == men:
        return None
    return "wsoc" if women else "msoc"


def discover_sport_url(page_url: str, html: str, sport: str) -> tuple[str, bool]:
    """Return ``(sport base URL, gender is explicit)`` from the page's anchors.

    Any link below the sport (schedule, roster, news) identifies its base.
    PrestoSports serves the sport page only at ``/sports/<slug>/index``, so an
    actual index link wins over the bare base.
    Links to other hosts are ignored.
    """
    explicit: Counter[str] = Counter()
    neutral: Counter[str] = Counter()
    for anchor in BeautifulSoup(html or "", "html.parser").find_all("a", href=True):
        try:
            parsed = urlparse(urljoin(page_url, anchor["href"].strip()))
        except ValueError:
            continue
        if parsed.scheme not in ("http", "https") or host_key(parsed.geturl()) != host_key(page_url):
            continue
        match = re.match(r"(.*?/sports/([^/]+)(?:/index(?=$))?)(?:/|$)", parsed.path, re.I)
        gender = slug_gender(match.group(2)) if match else None
        if not gender:
            continue
        base = f"https://{parsed.netloc}{match.group(1)}"
        if gender == "neutral":
            gender = text_gender(anchor.get_text(" ", strip=True)) or "neutral"
        if gender == sport:
            explicit[base] += 1
        elif gender == "neutral":
            neutral[base] += 1
    for found, is_explicit in ((explicit, True), (neutral, False)):
        if found:
            return min(found, key=lambda url: (not url.endswith("/index"), -found[url], len(url), url)), is_explicit
    return "", False


def page_identifies_sport(html: str, sport: str, require_gender: bool) -> bool:
    """Check the title and headings name soccer, and never the other gender."""
    soup = BeautifulSoup(html or "", "html.parser")
    labels = [soup.title.get_text(" ", strip=True)] if soup.title else []
    labels += [node.get_text(" ", strip=True) for node in soup.select("h1, h2")[:12]]
    labels = [label for label in labels if "soccer" in label.casefold()]
    genders = {text_gender(label) for label in labels}
    if sport in genders:
        return True
    return bool(labels) and genders == {None} and not require_gender


# ---------------------------------------------------------------------------
# Resolution
# ---------------------------------------------------------------------------

def resolve_teams(
    teams: list[dict[str, Any]],
    directory: dict[int, dict[str, Any]],
    sport: str,
    fetcher: Any,
) -> list[dict[str, Any]]:
    """Resolve each team's sport URL, fetching a wave of pages at a time."""
    results: list[dict[str, Any]] = []
    for team in teams:
        entry = directory.get(team["ncaa_id"])
        results.append({
            "ncaa_id": team["ncaa_id"],
            "team": team["team"],
            "directory_name": entry["school"] if entry else "",
            "division": team["division"],
            "old_url": team["url"],
            "athletics_url": entry["athletics_url"] if entry else "",
            "url": "",
            "status": "unresolved",
            "method": "",
            "detail": "" if entry and entry["athletics_url"]
            else "school is not in the NCAA directory for this sport",
            "evidence": [],
            "resolved_at": utc_now(),
        })

    def fetch(pairs: list[tuple[dict[str, Any], str]]) -> list[tuple[dict[str, Any], int, str, str]]:
        fetched = fetcher.fetch_many(
            [(url, None) for _, url in pairs], wait_selector=SPORT_LINK_SELECTOR
        )
        pages = []
        for (result, url), (status, html, final_url) in zip(pairs, fetched):
            result["evidence"].append({"url": url, "final_url": final_url, "status": status})
            pages.append((result, status, html or "", final_url or url))
        return pages

    # Wave 1: the official home page.
    candidates: list[tuple[dict[str, Any], str]] = []
    explicit: dict[int, bool] = {}
    home_urls: dict[int, str] = {}
    home = [(row, row["athletics_url"]) for row in results if row["athletics_url"]]
    for result, status, html, final_url in fetch(home):
        if status != 200:
            result["detail"] = f"athletics site returned HTTP {status}"
            continue
        home_urls[result["ncaa_id"]] = final_url
        sport_url, is_explicit = discover_sport_url(final_url, html, sport)
        if sport_url:
            explicit[result["ncaa_id"]] = is_explicit
            candidates.append((result, sport_url))
        else:
            result["detail"] = "no soccer link on the athletics site"

    # Wave 2: the linked sport page must exist and name the sport.
    def check(pairs: list[tuple[dict[str, Any], str]], method: str) -> None:
        requested = [url for _, url in pairs]
        for (result, status, html, final_url), url in zip(fetch(pairs), requested):
            known = method == "link" and explicit.get(result["ncaa_id"], False)
            # A redirect to the home page or another sport is not this sport.
            slug = re.search(r"/sports/([^/?]+)", urlparse(final_url).path, re.I)
            landed = slug_gender(slug.group(1)) if slug else None
            if status != 200:
                result["detail"] = f"sport page returned HTTP {status}"
            elif landed not in (sport, "neutral") or not (
                known or landed == sport
                or page_identifies_sport(html, sport, require_gender=False)
            ) or (method == "probe" and not page_identifies_sport(html, sport, False)):
                result["detail"] = f"page does not identify the sport: {final_url}"
            else:
                result.update(url=url, status="resolved", method=method, detail="")

    check(candidates, "link")

    # Wave 3+: conventional paths on the same official site.
    for slug in PROBE_SLUGS[sport]:
        probes = []
        for result in results:
            home_url = home_urls.get(result["ncaa_id"])
            if result["status"] == "resolved" or not home_url:
                continue
            url = f"https://{urlparse(home_url).netloc}/sports/{slug}"
            if url not in {item["url"] for item in result["evidence"]}:
                probes.append((result, url))
        check(probes, "probe")
    return results


def select_targets(exceptions_path: Path, reason: str) -> set[int]:
    with open(exceptions_path, newline="", encoding="utf-8-sig") as handle:
        return {
            int(row["org_id"]) for row in csv.DictReader(handle)
            if reason.casefold() in row["reason"].casefold()
        }


def write_report(path: Path, sport: str, season: str, rows: dict[int, dict[str, Any]]) -> dict[str, Any]:
    teams = [rows[key] for key in sorted(rows)]
    report = {
        "schema_version": 1,
        "sport": sport,
        "season": season,
        "generated_at": utc_now(),
        "team_count": len(teams),
        "resolution_counts": dict(sorted(Counter(row["status"] for row in teams).items())),
        "teams": teams,
    }
    atomic_json_dump(path, report)
    return report


def load_report(path: Path, sport: str, season: str) -> dict[int, dict[str, Any]]:
    if not path.exists():
        return {}
    report = json.loads(path.read_text(encoding="utf-8"))
    if (report.get("sport"), report.get("season")) != (sport, season):
        raise PublicationError([f"{path}: report is not for {sport} {season}"])
    return {row["ncaa_id"]: row for row in report["teams"]}


# ---------------------------------------------------------------------------
# Applying
# ---------------------------------------------------------------------------

def apply_resolutions(csv_paths: list[Path], rows: dict[int, dict[str, Any]]) -> int:
    """Replace only the URLs of resolved rows, leaving other bytes untouched."""
    resolved = {key: row for key, row in rows.items() if row["status"] == "resolved"}
    updates: list[tuple[Path, str]] = []
    problems: list[str] = []
    changed = 0
    for path in csv_paths:
        with open(path, newline="", encoding="utf-8") as handle:
            lines = handle.read().splitlines(keepends=True)
        header = next(csv.reader([lines[0].lstrip("\ufeff")]))
        for index, line in enumerate(lines[1:], start=1):
            if not line.strip():
                continue
            values = dict(zip(header, next(csv.reader([line]))))
            row = resolved.get(int(values["ncaa_id"] or 0))
            if not row or values["url"].rstrip("/") == row["url"]:
                continue
            if not values["url"] and not row["old_url"]:
                # A blank cell has no text to replace, so rewrite the row.
                ending = line[len(line.rstrip("\r\n")):]
                buffer = io.StringIO()
                csv.writer(buffer, lineterminator=ending).writerow({**values, "url": row["url"]}.values())
                lines[index] = buffer.getvalue()
                changed += 1
                continue
            if values["url"].rstrip("/") != row["old_url"] or line.count(values["url"]) != 1:
                problems.append(f"{path}:{index + 1}: URL changed since it was resolved")
                continue
            lines[index] = line.replace(values["url"], row["url"])
            changed += 1
        updates.append((path, "".join(lines)))
    if problems:
        raise PublicationError(problems)
    for path, text in updates:
        atomic_text_dump(path, text)
    return changed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    commands = {
        "import": subparsers.add_parser("import", help="Snapshot a saved NCAA directory response"),
        "resolve": subparsers.add_parser("resolve", help="Find sport URLs on official sites (resumable)"),
        "apply": subparsers.add_parser("apply", help="Write resolved URLs into the team CSVs (offline)"),
    }
    for name, command in commands.items():
        command.add_argument("--sport", required=True, choices=sorted(SPORTS))
        if name != "apply":
            command.add_argument("--directory", help="Default: data/sources/ncaa_directory_{sport}.json")
        if name != "import":
            command.add_argument("--season", required=True)
            command.add_argument("--teams-csv", help="Default: the season's manifest")
            command.add_argument("--report", help="Default: data/manifests/url_resolution_{sport}_{season}.json")
    commands["import"].add_argument("--from-file", required=True,
                                    help="JSON saved from the NCAA directory URL in a browser")
    resolver = commands["resolve"]
    resolver.add_argument("--exceptions", help="Resolve only the teams in this coverage-exceptions CSV")
    resolver.add_argument("--reason", default="unreachable",
                          help="With --exceptions, only rows whose reason contains this text")
    resolver.add_argument("--missing-url", action="store_true", help="Resolve teams with no URL in the manifest")
    resolver.add_argument("--team", type=int, action="append", help="Resolve only this ncaa_id (repeatable)")
    resolver.add_argument("--concurrency", type=int, default=12)
    resolver.add_argument("--batch-size", type=int, default=48, help="Teams per checkpoint")
    resolver.add_argument("--refresh", action="store_true", help="Revisit already-resolved teams")
    args = parser.parse_args()

    directory_path = Path(
        getattr(args, "directory", None) or REPO_ROOT / f"data/sources/ncaa_directory_{args.sport}.json"
    )
    if args.command == "import":
        print(json.dumps(import_ncaa_directory(args.sport, Path(args.from_file), directory_path), indent=2))
        return

    teams_csv = args.teams_csv or default_teams_csv(args.sport, args.season)
    report_path = Path(
        args.report or REPO_ROOT / f"data/manifests/url_resolution_{args.sport}_{args.season}.json"
    )
    rows = load_report(report_path, args.sport, args.season)
    if args.command == "apply":
        print(f"Updated {apply_resolutions([Path(teams_csv)], rows)} team URL(s)")
        return

    if not (args.exceptions or args.team or args.missing_url):
        parser.error("resolve needs --exceptions, --missing-url or --team")
    targets = set(args.team or [])
    if args.exceptions:
        targets |= select_targets(Path(args.exceptions), args.reason)
    directory = load_directory(directory_path, args.sport)
    teams = [
        team for team in load_team_manifest(teams_csv, season=args.season)
        if (team["ncaa_id"] in targets or (args.missing_url and not team["url"]))
        and (args.refresh or rows.get(team["ncaa_id"], {}).get("status") != "resolved")
    ]
    fetcher = BrowserFetcher(
        retries=1, nav_timeout_ms=20000, max_concurrency=args.concurrency, max_per_host=2
    )
    try:
        for start in range(0, len(teams), args.batch_size):
            for row in resolve_teams(teams[start:start + args.batch_size], directory, args.sport, fetcher):
                rows[row["ncaa_id"]] = row
            write_report(report_path, args.sport, args.season, rows)
    finally:
        fetcher.close()
    report = write_report(report_path, args.sport, args.season, rows)
    print(json.dumps({key: report[key] for key in ("team_count", "resolution_counts")}, indent=2))


if __name__ == "__main__":
    main()
