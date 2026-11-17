"""Game (box score + play-by-play) JSON scraping, women's soccer edition.

Ported from the vb package's games module (womens-volleyball/vb/games.py),
which itself ports the wbb package's games module. Soccer-specific changes
from the volleyball edition:

- Game JSON lives inside this repo: <repo>/data/games-wsoc/<season>/
  <ncaa_id>-<slug>/<game_id>.json (season first, per the season+division
  output layout; the volleyball repo puts the team slug first).
- Discovery path hints are women's-soccer variants (wsoc, womens-soccer, ...).
- The season date window stays Aug 1 - Jun 30: soccer runs late August
  through early December, and the wider tail harmlessly accommodates the
  spring-2021 exception the way the volleyball builder does.

The Sidearm livestats API is sport-agnostic and serves soccer under
Type 'SoccerGame' for both legacy boxscore.aspx ids and modern segment ids.
Every fetched JSON is date-checked against the requested season (the "site
echo" problem applies to soccer sites the same way it does to volleyball's),
and discovery is verified before bulk-fetching: an id list that samples as
another season escalates to the schedule pages, which several platforms
render per-season (data-game-id attributes included).
"""

import json
import logging
import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Callable, List, Optional, Tuple
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]
GAME_DATA_DIR = REPO_ROOT / "data" / "games-wsoc"

HEADERS = {'User-agent': 'Mozilla/5.0'}

# ?path=... sport-path guesses for the schedule page; sites differ. The bare
# base + '/schedule/<season>' form is tried first and often works without the
# hint (same mechanism as the volleyball port).
SCHEDULE_PATH_HINTS = ['', 'wsoc', 'womens-soccer', 'soccer', 'wsoccer',
                       'w-soccer', 'womens_soccer']


def resolve_game_data_dir(data_dir=None) -> Path:
    """--data-dir flag, $WSOC_GAME_DATA_DIR, or <repo>/data/games-wsoc."""
    return Path(data_dir or os.environ.get("WSOC_GAME_DATA_DIR") or GAME_DATA_DIR)


def validate_season(season):
    """Raise ValueError unless season is 'YYYY-YY' with consecutive years."""
    if not isinstance(season, str) or not re.fullmatch(r'\d{4}-\d{2}', season) \
            or int(season[5:7]) != (int(season[:4]) + 1) % 100:
        raise ValueError(f"Invalid season: '{season}' - expected format is "
                         f"'YYYY-YY' (e.g., '2026-27'; a year-only '2026' is "
                         f"canonicalized by the CLI)")


def canonical_season_label(season: str) -> str:
    """Year-only '2026' -> '2026-27'; pass through full labels unvalidated."""
    season = str(season).strip()
    if re.fullmatch(r'\d{4}', season):
        return f"{season}-{(int(season) + 1) % 100:02d}"
    return season


def season_start_year(season: str) -> str:
    """The rosters package's season convention: '2025-26' -> '2025'."""
    return str(season)[:4]


def slugify(team) -> str:
    """Directory slug, identical to wbb/vb layout (e.g. '26172-am-cc')."""
    return str(team['ncaa_id']) + '-' + team['team'].lower().replace(" ", "-").replace(
        '.', '').replace(',', '').replace("'", "").replace(')', '').replace('(', '')


def _dedupe(ids):
    return list(dict.fromkeys(ids))


def game_ids_from_links(links) -> List[str]:
    """Game ids from boxscore hrefs, both Sidearm layouts.

    Old ASP.NET style:  /boxscore.aspx?id=21789[&path=wsoc]
    Modern segment style: /sports/womens-soccer/stats/2025/florida/boxscore/16437
    """
    ids = []
    for href in links:
        if 'id=' in href:
            tail = href.split('id=', 1)[1].split('&')[0]
            if tail.isdigit():
                ids.append(tail)
                continue
        tail = href.rstrip('/').split('/')[-1]
        if tail.isdigit():
            ids.append(tail)
    return _dedupe(ids)


def game_ids_from_dataattrs(html) -> List[str]:
    """Game ids from Sidearm schedule markup (data-game-id attributes).

    Sidearm server-renders season boxscore links for long-archived seasons
    but binds recent past seasons' games client-side, listing them as
    data-game-id attributes on the schedule list items. Those ids are the
    livestats id namespace, so they feed straight into the same fetch.
    """
    return _dedupe(re.findall(r'data-game-id="(\d+)"', html))


def schedule_urls(base_url, season) -> List[str]:
    """Schedule pages to try for a season, most likely first.

    Both label forms: the 'YYYY-YY' season label, then the start-year form
    archive-season schedule URLs use on Sidearm sites (whose '2025-26'
    slug several platforms ignore).
    """
    urls = [f"{base_url}/schedule/season/{season}/", f"{base_url}/schedule/{season}"]
    for hint in SCHEDULE_PATH_HINTS[1:]:
        urls.append(f"{base_url}/schedule/{season}?path={hint}")
    start = season_start_year(season)
    urls.append(f"{base_url}/schedule/{start}")
    for hint in SCHEDULE_PATH_HINTS[1:]:
        urls.append(f"{base_url}/schedule/{start}?path={hint}")
    urls.append(f"{base_url}/schedule/season/{start}/")
    return urls


def season_label_for_date(d: date) -> str:
    """The 'YYYY-YY' season whose start year contains d.

    Unambiguous under the Aug 1 - Jun 30 window except for July, which is
    in no season's window: season_label_for_date(date(2026, 7, 1)) says
    '2025-26' even though a July 2026 game is a 2026-27 season game. Callers
    going from a date to a directory re-check season_date_bounds first.
    """
    start = d.year if d.month >= 8 else d.year - 1
    return f"{start}-{(start + 1) % 100:02d}"


def season_date_bounds(season: str) -> Tuple[date, date]:
    """Acceptable game-date window for a season label.

    NCAA soccer runs late August through early December, with spring-2021
    exceptions: the window is Aug 1 of the start year through Jun 30 of the
    end year, which rejects both the next season's fall games (the
    site-echo failure mode) and the previous season's.
    """
    start = int(season[:4])
    return date(start, 8, 1), date(start + 1, 6, 30)


def game_date_from_json(game_json) -> Optional[date]:
    """The livestats JSON's game date, or None when absent/unparseable."""
    if not isinstance(game_json, dict):
        return None
    game = game_json.get('Game') or {}
    for raw in (game.get('DateUTC'), game.get('Date')):
        if not raw:
            continue
        text = str(raw).strip().split('.')[0].replace('T', ' ')
        # ISO timestamps arrive with a trailing Z (e.g. 2026-08-12T07:00:00Z).
        if text.endswith('Z'):
            text = text[:-1]
        for fmt in ('%m/%d/%Y', '%Y-%m-%d', '%Y-%m-%d %H:%M:%S', '%m/%d/%Y %H:%M:%S'):
            try:
                return datetime.strptime(text, fmt).date()
            except ValueError:
                continue
    return None


def game_in_season(game_json, season: str):
    """True/False/None (None = no parseable date; caller decides)."""
    d = game_date_from_json(game_json)
    if d is None:
        return None
    lo, hi = season_date_bounds(season)
    return lo <= d <= hi


def season_list_verdict(ids, season: str, fetch) -> str:
    """Is this discovered id list plausibly the requested season?

    Fetches at most three game JSONs via fetch (game_id -> JSON dict) and
    returns 'ok' when any dated one is in-season, 'echo' when at least two
    are dated out-of-season and none is in-season (all-or-nothing, so a
    short sample from a mixed list never reads as an echo), and 'unknown'
    when the sample is undatable or unfetchable.
    """
    dated_in = dated_out = 0
    for game_id in _dedupe(ids)[:3]:
        game_json = fetch(game_id)
        if not isinstance(game_json, dict):
            continue
        game = game_json.get('Game') or {}
        if game.get('Type') and game.get('Type') != 'SoccerGame':
            continue
        verdict = game_in_season(game_json, season)
        if verdict is True:
            dated_in += 1
        elif verdict is False:
            dated_out += 1
    if dated_in:
        return 'ok'
    if dated_out >= 2:
        return 'echo'
    return 'unknown'


def fetch_game_ids_static(base_url, season):
    """Game ids from the season stats page's boxscore links (requests-only).

    NOTE: on slug-ignoring sites this serves the current season whatever
    slug is requested; callers verify the list (season_list_verdict) and
    fall back to the schedule pages before bulk-fetching.
    """
    r = requests.get(f"{base_url}/stats/{season}", headers=HEADERS, timeout=30)
    if r.status_code != 200:
        return []
    links = [a['href'] for a in BeautifulSoup(r.text, "html.parser").find_all('a', href=True)
             if 'boxscore' in a['href']]
    return game_ids_from_links(links)


def fetch_game_ids_schedule(base_url, season):
    """Game ids from any season schedule page (requests-only).

    Each candidate page yields boxscore hrefs plus Sidearm's data-game-id
    attributes (both are the livestats id namespace); the first page with
    ids wins. On slug-ignoring sites every label form serves the current
    season — callers verify before bulk-fetching.
    """
    for url in schedule_urls(base_url, season):
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
        except requests.RequestException:
            continue
        if r.status_code != 200:
            continue
        links = [a['href'] for a in
                 BeautifulSoup(r.text, "html.parser").find_all('a', href=True)
                 if 'boxscore' in a['href']]
        ids = game_ids_from_dataattrs(r.text) + game_ids_from_links(links)
        if ids:
            return _dedupe(ids)
    return []


def fetch_game_json(domain, game_id):
    """One game's livestats JSON, or None.

    Same endpoint volleyball and wbb use; the API is sport-agnostic and
    serves soccer ('Type': 'SoccerGame').
    """
    url = f"https://{domain}/api/livestats?game_id={game_id}&detail=full"
    try:
        r = requests.get(url, headers=HEADERS, timeout=30)
    except requests.RequestException as e:
        logger.debug(f"livestats request failed for game {game_id}: {e}")
        return None
    if r.status_code != 200:
        return None
    try:
        return r.json()
    except ValueError:
        return None


def fetch_game_ids_playwright(browser, url):
    """Game ids from a rendered stats page (JS-driven sites), or []."""
    page = browser.new_page()
    try:
        page.goto(url)
        try:
            page.wait_for_selector("a[href*='boxscore']", timeout=10000, state='attached')
        except Exception:
            page.wait_for_timeout(3000)
        ids = []
        for link in page.locator("a[href*='boxscore']").all():
            href = link.get_attribute("href")
            if not href:
                continue
            ids.extend(game_ids_from_links([href]))
        return _dedupe(ids)
    finally:
        page.close()


@dataclass
class GameOutcome:
    team_id: int
    team: str
    found: int = 0
    saved: int = 0
    skipped: int = 0
    stale: int = 0      # fetched but dated outside the requested season
    reclaimed: int = 0  # of those stale fetches, filed into their own season's dir
    incomplete: int = 0  # fetched but IsComplete false (live game)
    failed: int = 0
    method: str = ''
    error: Optional[str] = None
    files: List[Path] = field(default_factory=list)

    @property
    def status(self):
        if self.error:
            return 'error'
        return 'ok' if self.found else 'zero'


class _NeedsBrowser(Exception):
    """Internal: the static pages had nothing; Playwright fallback needed."""


class GameScraper:
    """Discovers and downloads soccer game JSON for teams/seasons.

    Output layout (season first): <data_dir>/<season>/<ncaa_id>-<slug>/
    <game_id>.json. scrape_all() runs three phases so the shared browser
    stays single-threaded (sync Playwright is not): (1) requests-only
    discovery in a thread pool, (2) sequential Playwright discovery for
    teams whose static pages had nothing — queueing each team's fetches
    into the same pool as its discovery finishes, (3) a blocking drain.
    Workers share nothing mutable; outcomes are finalized in the main
    thread.
    """

    def __init__(self, data_dir=None, headed=False, skip_existing=False, workers=6,
                 on_team: Optional[Callable[[GameOutcome], None]] = None):
        self.data_dir = resolve_game_data_dir(data_dir)
        self.headed = headed
        self.skip_existing = skip_existing
        self.workers = workers
        self.on_team = on_team
        self.results: List[GameOutcome] = []
        self._pw = None
        self._browser = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if self._browser is not None:
            self._browser.close()
        if self._pw is not None:
            self._pw.stop()

    def _get_browser(self):
        """Start sync Playwright once; retry cleanly after a failed start.

        A failed chromium.launch() (e.g. a stale browser bundle after a
        playwright upgrade) leaves the sync API's connection loop suspended
        mid-run in this thread; calling start() again without stopping that
        connection then dies with the misleading "Playwright Sync API inside
        the asyncio loop" on every remaining team. So on any failure, stop
        the connection before propagating.
        """
        if self._browser is None:
            from playwright.sync_api import sync_playwright
            pw = sync_playwright().start()
            try:
                self._browser = pw.chromium.launch(headless=not self.headed)
            except Exception:
                pw.stop()
                raise
            self._pw = pw
        return self._browser

    def discover(self, team, season):
        """(game_ids, method) for one team: static pages, then Playwright.

        Echo verification on both static sources. When every static list
        samples as another season (a slug-ignoring site serving only the
        current season), the rendered stats page gets one escalation
        attempt — a browser-bound season selector honors the slug on some
        installs (1 of 7 echo sites in a live probe). If that also echoes,
        the static echo list is kept as a fallback (its fetches get
        reclaimed into the games' own season); only teams with nothing
        static walk the rendered schedule pages.
        """
        base_url = team['url']
        domain = urlparse(base_url).netloc
        fetch = lambda game_id: fetch_game_json(domain, game_id)
        static = sched = []
        try:
            static = _dedupe(fetch_game_ids_static(base_url, season))
            if static and season_list_verdict(static, season, fetch) != 'echo':
                return static, 'static'
            sched = _dedupe(fetch_game_ids_schedule(base_url, season))
            if sched and season_list_verdict(sched, season, fetch) != 'echo':
                return sched, 'schedule'
        except requests.RequestException as e:
            logger.debug(f"static pages failed for {team['team']}: {e}")
        browser = self._get_browser()
        ids = _dedupe(fetch_game_ids_playwright(browser, f"{base_url}/stats/{season}"))
        if ids and season_list_verdict(ids, season, fetch) != 'echo':
            return ids, 'playwright'
        if static or sched:
            return sched or static, ('schedule' if sched else 'static')
        if not ids:
            return [], 'playwright'
        for url in schedule_urls(base_url, season):
            sched = _dedupe(fetch_game_ids_playwright(browser, url))
            if sched and season_list_verdict(sched, season, fetch) != 'echo':
                return sched, 'schedule-playwright'
        return ids, 'playwright'

    def _requests_discovery(self, team, season):
        """Phase 1 discovery: requests only. Raises _NeedsBrowser elsewhere.

        The stats page's id list is verified against the season window;
        when a page ignores the season slug and lists the current season
        (the 'site echo'), the schedule pages are tried instead — several
        platforms render those per-season. When everything still echoes,
        this raises _NeedsBrowser so the browser path can try the rendered
        stats page (some installs honor the slug in client-side JS) before
        falling back to the echo list.
        """
        domain = urlparse(team['url']).netloc
        fetch = lambda gid: fetch_game_json(domain, gid)

        try:
            ids = fetch_game_ids_static(team['url'], season)
        except requests.RequestException as e:
            logger.debug(f"request discovery for {team['team']}: {e} -> trying browser")
            raise _NeedsBrowser(team['team']) from e
        ids = _dedupe(ids)
        if ids and season_list_verdict(ids, season, fetch) != 'echo':
            return ids, 'static'
        if ids:
            logger.info(f"{team['team']}: stats page echoes another season "
                        f"for {season}; trying schedule pages")
        try:
            sched = _dedupe(fetch_game_ids_schedule(team['url'], season))
        except requests.RequestException as e:
            logger.debug(f"schedule discovery for {team['team']}: {e}")
            sched = []
        if sched and season_list_verdict(sched, season, fetch) != 'echo':
            return sched, 'schedule'
        # Both static sources are absent, or everything echoes: escalate to
        # the browser path (a rendered stats page may honor the season; the
        # echo list stays as that path's fallback).
        raise _NeedsBrowser(team['team'])

    def _fetch_one(self, team, season, game_id, out_dir) -> Tuple[str, Optional[Path]]:
        """('saved'|'skipped'|'reclaimed'|'stale'|'incomplete'|'failed', path)
        for one game fetch.

        Payloads whose Type is not 'SoccerGame' fail fast (they would only
        be re-filtered at log-build time), and a feed that marks the game
        IsComplete=False — a live game — is not archived at all, so a later
        run can fetch the finished version. Discovered lists never mix
        seasons, so a dated SoccerGame outside the requested window belongs
        to exactly one other season (the site-echo case, where a
        slug-ignoring site serves the current season whole): that fetch is
        filed into its own season's directory ('reclaimed') rather than
        discarded. A date in no season window (July) stays 'stale', as do
        reclaim targets that already exist under --skip-existing. Transient
        fetch failures get one retry.
        """
        domain = urlparse(team['url']).netloc
        path = out_dir / f"{game_id}.json"
        if self.skip_existing and path.exists():
            return 'skipped', None
        game_json = None
        for _attempt in (1, 2):
            try:
                game_json = fetch_game_json(domain, game_id)
            except (requests.RequestException, ValueError) as e:
                logger.debug(f"game {game_id} fetch failed: {e}")
                game_json = None
            if game_json is not None:
                break
        if game_json is None:
            return 'failed', None
        game = game_json.get('Game') or {}
        game_type = game.get('Type')
        if game_type and game_type != 'SoccerGame':
            logger.debug(f"game {game_id}: payload type {game_type}, not "
                         f"soccer; not saved")
            return 'failed', None
        if game.get('IsComplete') is False:
            logger.debug(f"game {game_id}: IsComplete is false (live game); "
                         f"not saved")
            return 'incomplete', None
        verdict = game_in_season(game_json, season)
        if verdict is False:
            d = game_date_from_json(game_json)
            target = season_label_for_date(d) if d is not None else None
            lo, hi = season_date_bounds(target) if target else (None, None)
            if target is None or not (lo <= d <= hi):
                logger.debug(f"game {game_id} ({game_date_from_json(game_json)}) "
                             f"outside {season} and no season window; not saved")
                return 'stale', None
            # Site echo: the game is the current season's, which this run is
            # not; file it into that season's archive rather than refetching
            # it there later.
            out_dir = self.data_dir / target / slugify(team)
            path = out_dir / f"{game_id}.json"
            if self.skip_existing and path.exists():
                return 'reclaimed', None
            logger.debug(f"game {game_id} ({game_date_from_json(game_json)}) is "
                         f"{target}, not {season}; filed under {target}")
            out_dir.mkdir(parents=True, exist_ok=True)
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(game_json, f, ensure_ascii=False, indent=4)
            return 'reclaimed', path
        out_dir.mkdir(parents=True, exist_ok=True)
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(game_json, f, ensure_ascii=False, indent=4)
        return 'saved', path

    def scrape_all(self, teams, season, on_discovery=None) -> List[GameOutcome]:
        """Pipelined run over all teams; returns outcomes in completion order.

        on_discovery(phase, done, total) fires per completed discovery for CLI
        progress; phase is 'requests' or 'playwright'.
        """
        outcomes = [GameOutcome(t['ncaa_id'], t['team']) for t in teams]
        discovered: List[Optional[Tuple[List[str], str]]] = [None] * len(teams)
        n = len(teams)

        def discover_job(i):
            try:
                return i, self._requests_discovery(teams[i], season), None
            except _NeedsBrowser as e:
                return i, None, ('browser', e)
            except Exception as e:
                return i, None, ('error', e)

        def fetch_job(i):
            refs = discovered[i][0] if discovered[i] else []
            if not refs:
                return i, []
            # Season-first layout: data/games-wsoc/<season>/<ncaa_id>-<slug>/
            out_dir = self.data_dir / season / slugify(teams[i])
            return i, [(self._fetch_one(teams[i], season, game_id, out_dir), game_id)
                       for game_id in refs]

        def finalize(i, per):
            outcome = outcomes[i]
            if discovered[i]:
                outcome.method = discovered[i][1]
                outcome.found = len(per)
            for (status, path), _gid in per:
                if status == 'saved':
                    outcome.saved += 1
                    outcome.files.append(path)
                elif status == 'stale':
                    outcome.stale += 1
                elif status == 'reclaimed':
                    outcome.stale += 1
                    outcome.reclaimed += 1
                elif status == 'skipped':
                    outcome.skipped += 1
                elif status == 'incomplete':
                    outcome.incomplete += 1
                else:
                    outcome.failed += 1
            self.results.append(outcome)
            if self.on_team is not None:
                self.on_team(outcome)

        from concurrent.futures import (ThreadPoolExecutor, as_completed, wait,
                                        FIRST_COMPLETED)
        with ThreadPoolExecutor(max_workers=max(1, self.workers)) as pool:
            logger.info(f"discovering (static requests): {n} teams, {self.workers} workers")
            pending: dict = {}
            need_browser: List[int] = []
            done1 = 0
            for fut in as_completed([pool.submit(discover_job, i) for i in range(n)]):
                i, refs, err = fut.result()
                if err is None:
                    game_ids, method = refs
                    discovered[i] = (game_ids, method)
                elif err[0] == 'browser':
                    need_browser.append(i)
                else:
                    e = err[1]
                    outcomes[i].error = str(e).splitlines()[0] if str(e) else type(e).__name__
                done1 += 1
                if on_discovery is not None:
                    on_discovery('requests', done1, n)

            for i, di in enumerate(discovered):
                if di is not None and di[0]:
                    pending[pool.submit(fetch_job, i)] = i

            # Phase 2: Playwright discovery, sequential (one shared browser).
            if need_browser:
                logger.info(f"discovering (browser): {len(need_browser)} teams, sequential")
            for j, i in enumerate(need_browser, 1):
                try:
                    refs, method = self.discover(teams[i], season)
                    discovered[i] = (refs, method)
                except Exception as e:
                    # A missing game list (no games posted yet) surfaces as a timeout.
                    if type(e).__name__ == 'TimeoutError':
                        logger.debug(f"no game list for {teams[i]['team']} {season}: {e}")
                        discovered[i] = ([], 'playwright')
                    else:
                        outcomes[i].error = str(e).splitlines()[0] if str(e) else type(e).__name__
                if discovered[i]:
                    pending[pool.submit(fetch_job, i)] = i
                    if pending:
                        done, _ = wait(set(pending), timeout=0, return_when=FIRST_COMPLETED)
                        for f in done:
                            (i_done, per) = f.result()
                            finalize(i_done, per)
                            del pending[f]
                if on_discovery is not None:
                    on_discovery('playwright', done1 - len(need_browser) + j, n)

            # Phase 3: block until all queued fetches finish.
            if pending:
                done, _ = wait(set(pending))
                for f in done:
                    i, per = f.result()
                    finalize(i, per)
            for i in range(n):
                if discovered[i] is None:
                    finalize(i, [])
        return self.results

    def scrape_team(self, team, season) -> GameOutcome:
        """Sequential single-team convenience path."""
        return self.scrape_all([team], season)[0]
