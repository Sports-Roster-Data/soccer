#!/usr/bin/env python3
"""
NCAA soccer roster scraper: one shared implementation for men's and women's.

Entry points are the thin wrappers ``src/wsoccer_roster_scraper.py`` (women's)
and ``src/msoccer_roster_scraper.py`` (men's), which call ``main(sport)``.
Layout parsers are in ``roster_parsers.py``, field extraction in
``roster_fields.py``, and caching rules and season files in
``roster_publication.py``.

Usage:
    uv run src/wsoccer_roster_scraper.py --season 2026 --division I
    uv run src/msoccer_roster_scraper.py --season 2026 --team 746 334

Fetching:
    By default roster pages are rendered in a real headless Chromium browser
    (via Playwright) to get past the bot protection used by Sidearm Sports
    sites. Use --fetch requests for plain HTTP (cloudscraper/requests), or
    --fetch browser to require the browser path. One-time browser setup on a
    new machine: ``uv run playwright install chromium``.
"""

import re
import json
import time
import random
import asyncio
import threading
import argparse
import logging
from html import unescape
from typing import Any, Dict, List, Optional, Tuple
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import requests
from bs4 import BeautifulSoup

import roster_parsers as parsers
from roster_fields import DEFAULT_SEASON, FieldExtractors, Player, parse_player_profile
from roster_publication import (
    REPO_ROOT,
    SCHEMA_VERSION as CACHE_SCHEMA_VERSION,
    SPORTS,
    PublicationError,
    atomic_json_dump,
    cache_path,
    default_teams_csv,
    load_exceptions,
    load_snapshot,
    load_team_manifest,
    normalize_season,
    publish_snapshot,
    utc_now,
)

try:
    import cloudscraper
    CLOUDSCRAPER_AVAILABLE = True
except ImportError:
    CLOUDSCRAPER_AVAILABLE = False

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENT = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
    '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
)


@dataclass
class TeamResult:
    """Outcome of scraping a single team's roster."""
    players: List[Player] = field(default_factory=list)
    status: str = "empty"   # ok | empty | unsupported | http_error | season_* | error
    detail: str = ""
    fetched_at: str = ""
    requested_url: str = ""
    source_url: str = ""
    season_verification: str = "unknown"
    platform: str = ""


def team_url_format(team: Dict) -> str:
    """The manifest's url_format, else a format detected from the URL."""
    if team.get('url_format'):
        return team['url_format']
    if re.search(r'/sports/[mw]soc/index', team['url'], re.IGNORECASE):
        return 'sport_index'
    if re.search(r'/sports/[mw]soc', team['url'], re.IGNORECASE):
        return 'sport_plain'
    return 'default'


def is_player_page(profile_url: str, final_url: str) -> bool:
    """Whether a fetched page is still the profile that was asked for.

    Sites answer removed profiles by redirecting to a roster or home page, whose
    fields belong to other players. The player's slug or id must survive any
    redirect.
    """
    def parts(url):
        parsed = urlparse(url.casefold())
        return [part for part in parsed.path.split('/') if part], parsed.query

    requested, final = parts(profile_url), parts(final_url)
    if requested == final:
        return True
    generic = {'roster', 'bios', 'player', 'season', 'sports'}
    keys = {part for part in requested[0][-2:]
            if part not in generic and not re.fullmatch(r'20\d{2}(-\d{2,4})?', part)}
    return bool(keys & set(final[0]))


# ============================================================================
# SEASON VERIFICATION
# ============================================================================

class SeasonVerifier:
    """Classify the season identified by roster-relevant page headings."""

    @staticmethod
    def _describes_page(kind: str, text: str) -> bool:
        """Whether a heading is about this roster rather than a sidebar or news item."""
        text = FieldExtractors.clean_text(text).replace('\u2019', "'")
        return (kind == 'h1' or bool(re.search(r'\broster\b', text, re.IGNORECASE))
                or bool(re.fullmatch(
                    r"(?:20[\d\s–—-]+)?(?:(?:wo)?men'?s\s+)?soccer(?:\s+20[\d\s–—-]+)?",
                    text, re.IGNORECASE)))

    @staticmethod
    def classify(html, season: str) -> str:
        candidates = []
        if html.title and html.title.get_text():
            candidates.append(('title', html.title.get_text()))
        for tag in html.find_all(['h1', 'h2', 'h3']):
            candidates.append((tag.name, tag.get_text()))
        if not any(text.strip() for _kind, text in candidates):
            return 'unknown'
        try:
            expected = int(season)
        except ValueError:
            return 'unknown'

        def year_evidence(raw_text):
            text = re.sub(r'[–—]', '-', FieldExtractors.clean_text(raw_text))
            ranges = list(re.finditer(r'\b(20\d{2})\s*-\s*(20\d{2}|\d{2})\b', text))
            if any(int(match.group(1)) == expected for match in ranges):
                return 'matched'
            # Remove academic-year ranges before looking for a standalone year,
            # so 2025-26 cannot satisfy a fall-2026 request.
            without_ranges = re.sub(r'\b20\d{2}\s*-\s*(?:20\d{2}|\d{2})\b', ' ', text)
            if re.search(rf'(?<!\d){expected}(?!\d)', without_ranges):
                return 'matched'
            if ranges or re.search(r'\b20\d{2}\b', without_ranges):
                return 'mismatch'
            return 'unknown'

        # An explicitly dated page title outweighs unrelated schedule/nav
        # headings carrying another year.
        title_evidence = year_evidence(candidates[0][1]) if candidates[0][0] == 'title' else 'unknown'
        if title_evidence in ('matched', 'mismatch'):
            return title_evidence

        about_page = {year_evidence(text) for kind, text in candidates
                      if SeasonVerifier._describes_page(kind, text)}
        for evidence in ('matched', 'mismatch'):
            if evidence in about_page:
                return evidence
        # Another year in a sidebar ("2026 Schedule") says nothing about the roster.
        if any(year_evidence(text) == 'matched' for _kind, text in candidates):
            return 'matched'
        return 'unknown'


# ============================================================================
# URL BUILDER
# ============================================================================

class URLBuilder:
    """Build roster URLs for different site patterns."""

    @staticmethod
    def build_roster_url(base_url: str, season: str, url_format: str = 'default') -> str:
        """
        Build roster URL based on site pattern

        Args:
            base_url: Team's URL from teams.csv (e.g., 'https://goheels.com/sports/mens-soccer')
            season: Season string (e.g., '2024-25')
            url_format: URL pattern type
                - 'default': {base_url}/roster/{season}
                - 'msoc': {base_url}/2024-25/roster (or /roster/2024)
                - 'sports_msoc': {base_url}/sports/msoc/{season}/roster

        Returns:
            Full roster URL
        """
        base_url = base_url.rstrip('/')

        # If a full roster URL is already provided, use it as-is
        if '/roster/' in base_url:
            return base_url

        if url_format == 'default':
            # Most common: Sidearm Sports pattern (87.6% of teams - 719 teams)
            # Example: https://ualbanysports.com/sports/mens-soccer/roster/2025
            return f"{base_url}/roster/{season}"

        elif url_format == 'sport_index':
            # msoc/index pattern (11.9% of teams - 98 teams)
            # teams.csv has /sports/msoc/index, need /sports/msoc/roster/2025
            # Example: https://aicyellowjackets.com/sports/msoc/roster/2025
            # These redirect to Sidearm HTML after following redirects
            if '/index' in base_url:
                return base_url.replace('/index', f'/roster/{season}')
            else:
                return f"{base_url}/roster/{season}"

        elif url_format == 'sport_plain':
            # /sports/msoc without /index (e.g., Rollins)
            # Example: https://rollinssports.com/sports/msoc/roster/2025
            return f"{base_url}/roster/{season}"

        elif url_format == 'ucf_table':
            # UCF uses /roster/season/{season}?view=table
            # Example: https://ucfknights.com/sports/mens-soccer/roster/season/2025?view=table
            return f"{base_url}/roster/season/{season}?view=table"

        elif url_format == 'virginia_season':
            # Virginia uses /roster/season/{season-range}/
            # Example: https://virginiasports.com/sports/msoc/roster/season/2025-26/
            # Convert single year to range (2025 -> 2025-26)
            try:
                year = int(season)
                next_year = str(year + 1)[-2:]  # Get last 2 digits
                season_range = f"{year}-{next_year}"
                return f"{base_url}/roster/season/{season_range}/"
            except ValueError:
                # If season is already a range, use as-is
                return f"{base_url}/roster/season/{season}/"

        elif url_format == 'virginia_table':
            # Virginia table view adds ?view=table
            # Example: https://virginiasports.com/sports/msoc/roster/season/2025-26?view=table
            # Convert single year to range (2025 -> 2025-26)
            try:
                year = int(season)
                next_year = str(year + 1)[-2:]  # Get last 2 digits
                season_range = f"{year}-{next_year}"
                return f"{base_url}/roster/season/{season_range}?view=table"
            except ValueError:
                # If season is already a range, use as-is
                return f"{base_url}/roster/season/{season}?view=table"

        elif url_format == 'current_roster':
            # Season-less current roster. Some WMT sites (e.g. Arizona St.,
            # Texas A&M) 404 on explicit season slugs and only expose the
            # current roster at /roster; the page still renders the active
            # season's players.
            return f"{base_url}/roster"

        elif url_format == 'clemson_roster':
            # Clemson uses /roster/season/{year}/ with just the year
            # Example: https://clemsontigers.com/sports/mens-soccer/roster/season/2025/
            try:
                # Extract just the year from season string (e.g., '2024-25' -> '2025')
                if '-' in season:
                    year = season.split('-')[1]
                    # If it's a 2-digit year, convert to 4-digit
                    if len(year) == 2:
                        year = f"20{year}"
                else:
                    year = season
                # Request the table/list view to surface full columns (Class, Hometown, High school)
                return f"{base_url}/roster/season/{year}/?view=table"
            except (ValueError, IndexError):
                # Fallback to just using season as-is
                return f"{base_url}/roster/season/{season}/?view=table"

        elif url_format == 'kentucky_season':
            # Kentucky uses /roster/season/{year}/ (just year, no conversion needed)
            # Example: https://ukathletics.com/sports/msoc/roster/season/2025/
            try:
                # If season is a range like '2024-25', extract the end year
                if '-' in season:
                    year = season.split('-')[1]
                    # If it's a 2-digit year, convert to 4-digit
                    if len(year) == 2:
                        year = f"20{year}"
                else:
                    year = season
                return f"{base_url}/roster/season/{year}/"
            except (ValueError, IndexError):
                # Fallback to just using season as-is
                return f"{base_url}/roster/season/{season}/"

        elif url_format == 'sport_season_range':
            # /sports/msoc/{season-range}/roster format (used by some schools like Emory & Henry)
            # Example: https://gowasps.com/sports/msoc/2025-26/roster
            # Convert single year to range (2025 -> 2025-26)
            # First, remove /index if present in base_url
            clean_url = base_url.replace('/index', '')
            try:
                year = int(season)
                next_year = str(year + 1)[-2:]  # Get last 2 digits
                season_range = f"{year}-{next_year}"
                return f"{clean_url}/{season_range}/roster"
            except ValueError:
                # If season is already a range, use as-is
                return f"{clean_url}/{season}/roster"

        else:
            # Fallback to default
            logger.warning(f"Unknown url_format '{url_format}', using default")
            return f"{base_url}/roster/{season}"

    @staticmethod
    def academic_year(season: str) -> str:
        """Fall season 2026 is academic year '2026-27'."""
        return f"{season}-{(int(season) + 1) % 100:02d}"

    @staticmethod
    def _strip_index(base_url: str) -> str:
        return re.sub(r'/index$', '', base_url.rstrip('/'))

    @staticmethod
    def current_season_urls(url: str, season: str, url_format: str) -> List[str]:
        """Candidate roster URLs for the season sites show now, likeliest first.

        The bare roster pages come last and are accepted only when the page
        itself names the season.
        """
        base = URLBuilder._strip_index(url)
        return list(dict.fromkeys([
            URLBuilder.build_roster_url(url, season, url_format),
            f'{base}/{URLBuilder.academic_year(season)}/roster',
            f'{base}/roster/season/{season}',
            f'{base}/roster/{season}',
            f'{base}/roster',
            f'{base}/roster.aspx',
        ]))

    @staticmethod
    def past_season_urls(url: str, season: str, url_format: str = 'default') -> List[str]:
        """Season-specific roster URLs for a completed season, likeliest first.

        The bare current roster is excluded: it can never be a past season.
        """
        academic = URLBuilder.academic_year(season)
        url = url.split('?')[0].rstrip('/')
        if re.search(r'/20\d{2}-\d{2}(?=/|$)', url):  # season-range path
            return [re.sub(r'/20\d{2}-\d{2}(?=/|$)', f'/{academic}', url)]
        base = URLBuilder._strip_index(re.sub(r'/roster(?:/.*)?$', '', url))
        urls = [f'{base}/roster/{season}', f'{base}/roster/{academic}',
                f'{base}/roster/season/{season}', f'{base}/roster/season/{academic}',
                f'{base}/{academic}/roster']
        if url_format not in ('default', 'sport_index', 'sport_plain', 'current_roster'):
            # A manifest format records the form this site is known to use.
            urls.insert(0, URLBuilder.build_roster_url(base, season, url_format))
        return list(dict.fromkeys(urls))


# ============================================================================
# FETCHERS
# ============================================================================

class RequestsFetcher:
    """Fetch pages with requests/cloudscraper (no JS rendering)."""

    def __init__(self, session: Optional[requests.Session] = None):
        if session:
            self.session = session
            self._cloud = False
        elif CLOUDSCRAPER_AVAILABLE:
            self.session = cloudscraper.create_scraper()
            self._cloud = True
            logger.info("RequestsFetcher: using cloudscraper to bypass bot protection")
        else:
            self.session = requests.Session()
            self._cloud = False
            logger.warning("RequestsFetcher: cloudscraper not available, using plain requests (403s likely)")

        # Custom headers are only applied for plain requests. cloudscraper manages
        # its own User-Agent/TLS fingerprint, and overriding them can break it.
        self.headers = {
            'User-Agent': DEFAULT_USER_AGENT,
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
            'DNT': '1',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
        }

    def _request_headers(self, referer: Optional[str]) -> Dict[str, str]:
        headers = {} if self._cloud else self.headers.copy()
        if referer:
            headers['Referer'] = referer
            headers['Origin'] = referer
        return headers or None

    def warm(self, domain_base: str) -> None:
        """Visit the base domain to establish cookies/session (best effort)."""
        try:
            self.session.get(domain_base, headers=self._request_headers(None),
                             timeout=10, allow_redirects=True)
            time.sleep(0.5)
        except requests.RequestException as e:
            logger.debug(f"RequestsFetcher warm-up failed for {domain_base}: {e}")

    def fetch(self, url: str, referer: Optional[str] = None,
              wait_selector: Optional[str] = None, wait_ms: Optional[int] = None,
              timeout: int = 30) -> Tuple[int, bytes, str]:
        # wait_selector/wait_ms are accepted for API parity with BrowserFetcher
        response = self.session.get(url, headers=self._request_headers(referer),
                                    timeout=timeout, allow_redirects=True)
        return response.status_code, response.content, str(response.url)

    def fetch_many(self, items, wait_selector=None, wait_ms=None, concurrency=None):
        """Serial fetch (the requests fallback does not parallelize)."""
        results = []
        for item in items:
            url, referer = item if isinstance(item, tuple) else (item, None)
            try:
                results.append(self.fetch(url, referer=referer))
            except requests.RequestException as e:
                logger.warning(f"RequestsFetcher error for {url}: {e}")
                results.append((0, None, url))
        return results

    def close(self) -> None:
        try:
            self.session.close()
        except Exception:
            pass


# Wait for roster-specific content to render. A bare `table` is deliberately
# excluded: it matches stray page tables (nav/footer) in the initial HTML and
# would let the wait return before a Vue/JS roster mounts.
ROSTER_WAIT_SELECTOR = (
    'li.sidearm-roster-player, li.sidearm-roster-list-item, '
    'li.sidearm-list-card-item, .s-person-card, div.roster__item, '
    'li.person__item, table.table--roster, table#players-table__general, '
    'li.roster-list-item, li.player-list-item, .roster-card-item, div.roster-card, '
    'td[data-field="number"], td[data-label]'
)
PROFILE_WAIT_SELECTOR = (
    '.sidearm-roster-player-bio, table.sidearm-table, '
    '.sidearm-roster-player-field-label, '
    'div.sidearm-roster-player-bio-item, ul.player-info__list'
)


class BrowserFetcher:
    """Fetch pages by rendering them in a real headless Chromium via Playwright.

    One browser + context is launched on a dedicated asyncio loop (running in a
    background thread) and reused for the whole run. Pages are fetched
    concurrently, bounded by a semaphore, so many profile pages can render at
    once. Images/fonts/media are blocked, a short jittered delay plus limited
    retries keep the scraper polite and resilient. The public API is synchronous
    so the rest of the scraper stays simple.
    """

    def __init__(self, headless: bool = True, block_assets: bool = True,
                 min_delay: float = 0.3, max_delay: float = 0.8, retries: int = 2,
                 nav_timeout_ms: int = 30000, content_wait_ms: int = 2500,
                 max_concurrency: int = 6, max_per_host: int = 3,
                 executable_path: Optional[str] = None):
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.retries = retries
        self.nav_timeout_ms = nav_timeout_ms
        self.content_wait_ms = content_wait_ms
        self.max_concurrency = max(1, max_concurrency)
        self.max_per_host = max(1, max_per_host)
        self.pages_fetched = 0
        self._host_sems: Dict[str, "asyncio.Semaphore"] = {}

        # Dedicated event loop on a background thread
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

        self._run(self._async_init(headless, block_assets, executable_path))
        logger.info(f"BrowserFetcher: launched headless Chromium (max_concurrency={self.max_concurrency})")

    # -- event loop plumbing --------------------------------------------------

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _run(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result()

    async def _async_init(self, headless, block_assets, executable_path) -> None:
        from playwright.async_api import async_playwright, TimeoutError as PWTimeout
        self._PWTimeout = PWTimeout
        self._pw = await async_playwright().start()
        launch_kwargs: Dict[str, Any] = {'headless': headless}
        if executable_path:
            launch_kwargs['executable_path'] = executable_path
        self._browser = await self._pw.chromium.launch(**launch_kwargs)
        self._context = await self._browser.new_context(
            user_agent=DEFAULT_USER_AGENT,
            viewport={'width': 1366, 'height': 900},
        )
        if block_assets:
            await self._context.route('**/*', self._route)

    @staticmethod
    async def _route(route):
        if route.request.resource_type in ('image', 'media', 'font'):
            await route.abort()
        else:
            await route.continue_()

    # -- fetching -------------------------------------------------------------

    def _host_sem(self, url: str) -> "asyncio.Semaphore":
        # Called only from the loop thread, so plain dict access is safe.
        host = urlparse(url).netloc
        sem = self._host_sems.get(host)
        if sem is None:
            sem = asyncio.Semaphore(self.max_per_host)
            self._host_sems[host] = sem
        return sem

    async def _fetch_one(self, sem, url, referer, wait_selector, wait_ms):
        host_sem = self._host_sem(url)
        async with sem, host_sem:
            if self.max_delay > 0:
                await asyncio.sleep(random.uniform(self.min_delay, self.max_delay))

            last_err = None
            for attempt in range(self.retries + 1):
                page = await self._context.new_page()
                try:
                    extra = {'referer': referer} if referer else {}
                    response = await page.goto(url, wait_until='domcontentloaded',
                                               timeout=self.nav_timeout_ms, **extra)
                    status = response.status if response else 200

                    # Best-effort bounded wait for content (never a hard tax)
                    if wait_selector:
                        try:
                            await page.wait_for_selector(wait_selector, timeout=wait_ms)
                        except self._PWTimeout:
                            pass

                    html = await page.content()
                    self.pages_fetched += 1
                    return (status, html, page.url)
                except Exception as e:
                    last_err = e
                    logger.warning(f"BrowserFetcher error ({attempt + 1}/{self.retries + 1}) for {url}: {e}")
                finally:
                    await page.close()

                if attempt < self.retries:
                    await asyncio.sleep(2 ** attempt)  # exponential backoff

            logger.error(f"BrowserFetcher failed for {url}: {last_err}")
            return (0, None, url)

    async def _fetch_many(self, items, wait_selector, wait_ms, concurrency):
        sem = asyncio.Semaphore(concurrency)
        tasks = [self._fetch_one(sem, url, referer, wait_selector, wait_ms)
                 for (url, referer) in items]
        return await asyncio.gather(*tasks)

    def fetch_many(self, items, wait_selector: Optional[str] = None,
                   wait_ms: Optional[int] = None, concurrency: Optional[int] = None):
        """Fetch many URLs concurrently.

        items: list of url strings or (url, referer) tuples.
        Returns a list of ``(status, html|None, final_url)`` aligned to input order.
        """
        norm = [(i if isinstance(i, tuple) else (i, None)) for i in items]
        if not norm:
            return []
        wait_ms = self.content_wait_ms if wait_ms is None else wait_ms
        concurrency = self.max_concurrency if concurrency is None else max(1, concurrency)
        return self._run(self._fetch_many(norm, wait_selector, wait_ms, concurrency))

    def fetch(self, url: str, referer: Optional[str] = None,
              wait_selector: Optional[str] = ROSTER_WAIT_SELECTOR,
              wait_ms: Optional[int] = None) -> Tuple[int, Optional[str]]:
        return self.fetch_many([(url, referer)], wait_selector=wait_selector,
                               wait_ms=wait_ms, concurrency=1)[0]

    def warm(self, domain_base: str) -> None:
        # Navigation establishes cookies naturally; no separate warm-up needed.
        return

    async def _async_close(self) -> None:
        await self._context.close()
        await self._browser.close()
        await self._pw.stop()

    def close(self) -> None:
        try:
            self._run(self._async_close())
        except Exception:
            pass
        try:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=5)
        except Exception:
            pass


def build_fetcher(mode: str = 'auto', **browser_kwargs):
    """
    Construct a fetcher.

    mode:
        'browser'  - require Playwright browser rendering
        'requests' - use requests/cloudscraper only
        'auto'     - use the browser if Playwright is importable, else requests

    browser_kwargs are forwarded to BrowserFetcher (e.g. max_concurrency,
    min_delay, max_delay) and ignored by the requests fetcher.
    """
    if mode == 'requests':
        return RequestsFetcher()

    if mode in ('auto', 'browser'):
        try:
            return BrowserFetcher(**browser_kwargs)
        except Exception as e:
            if mode == 'browser':
                raise
            logger.warning(f"Falling back to requests fetcher (browser unavailable: {e})")
            return RequestsFetcher()

    logger.warning(f"Unknown fetch mode '{mode}', using auto")
    return build_fetcher('auto', **browser_kwargs)


# ============================================================================
# SCRAPER
# ============================================================================

class StandardScraper:
    """Shared roster scraper: candidate URLs, season verification, parsing."""

    # Fields roster pages often omit. Previous school stays blank for most
    # players, but the profile is the only authoritative place to find it.
    PROFILE_FIELDS = ('hometown', 'high_school', 'previous_school', 'position')

    def __init__(self, fetcher=None, fetch_mode: str = 'auto', profiles_mode: str = 'missing',
                 concurrency: int = 6, per_host: int = 3,
                 delay_min: float = 0.3, delay_max: float = 0.8):
        """
        fetcher: optional pre-built fetcher (BrowserFetcher/RequestsFetcher)
        fetch_mode: 'auto' | 'browser' | 'requests' (used if fetcher is None)
        profiles_mode: 'missing' (fetch a profile when a target detail is
            missing), 'always', or 'never'
        concurrency / per_host: max concurrent page loads, global and per site
        """
        self.profiles_mode = profiles_mode
        self.fetcher = fetcher or build_fetcher(
            fetch_mode, max_concurrency=concurrency, max_per_host=per_host,
            min_delay=delay_min, max_delay=delay_max,
        )
        # Plain HTTP session for WMT's JSON roster API.
        self.session = requests.Session()
        self.session.headers['User-Agent'] = DEFAULT_USER_AGENT

    def close(self) -> None:
        self.fetcher.close()
        self.session.close()

    @classmethod
    def _needs_profile(cls, player: Player) -> bool:
        """A player needs a profile fetch if any target detail is empty or a guess."""
        return player.previous_school_unlabeled or any(not getattr(player, f, '') for f in cls.PROFILE_FIELDS)

    @staticmethod
    def _referer_for(url: str) -> Optional[str]:
        return url.split('/sports')[0] if '/sports' in url else None

    @staticmethod
    def candidate_urls(team: Dict, season: str) -> List[str]:
        """Roster URLs to try for a team, in order."""
        resolved = team.get('roster_url', '')
        url_format = team_url_format(team)
        if int(season) < int(DEFAULT_SEASON):
            return URLBuilder.past_season_urls(resolved or team['url'], season, url_format)
        if resolved:
            return [resolved]
        return URLBuilder.current_season_urls(team['url'], season, url_format)

    def scrape_rosters(self, teams: List[Dict], season: str, sport: str) -> List[TeamResult]:
        """Fetch roster candidates concurrently and return one result per team.

        A 404, empty/unsupported page, or wrong-season page advances to the next
        known URL form. Bare current-roster URLs are accepted only with positive
        page-season evidence.
        """
        entries = []
        for team in teams:
            if not team['url'] and not team.get('roster_url'):
                entries.append({'result': TeamResult(
                    status='no_url', detail='the team manifest has no URL', fetched_at=utc_now())})
                continue
            candidates = self.candidate_urls(team, season)
            entries.append({
                'team': team,
                'requested_url': candidates[0],
                'candidates': candidates,
                'candidate_index': 0,
                'result': None,
            })

        pending = [index for index, entry in enumerate(entries) if entry['result'] is None]
        while pending:
            items = []
            for index in pending:
                entry = entries[index]
                source_url = entry['candidates'][entry['candidate_index']]
                items.append((source_url, self._referer_for(source_url)))
            logger.info(f"Fetching {len(items)} roster page(s)")
            fetched = self.fetcher.fetch_many(items, wait_selector=ROSTER_WAIT_SELECTOR)
            next_pending = []
            for index, (status, html, final_url) in zip(pending, fetched):
                entry = entries[index]
                team = entry['team']
                result = self._parse_roster_result(
                    team, season, sport, status, html,
                    entry['requested_url'], final_url,
                )
                # A trailing 404 from a synthetic URL must not hide a more
                # informative earlier outcome, such as an unparsed real page.
                if entry['result'] is None or not (
                    result.status == 'http_error' and result.detail == 'HTTP 404'
                ):
                    entry['result'] = result
                retryable = result.status in {
                    'empty', 'unsupported', 'season_mismatch', 'season_unverified'
                } or (result.status == 'http_error' and result.detail == 'HTTP 404')
                if retryable and entry['candidate_index'] + 1 < len(entry['candidates']):
                    entry['candidate_index'] += 1
                    next_pending.append(index)
            pending = next_pending

        return [entry['result'] for entry in entries]

    @staticmethod
    def _detect_platform(html) -> str:
        if html.select_one('td[data-field="number"], th[data-field="first_name: :last_name"]'):
            return 'prestosports'
        if html.select_one(
            'li.sidearm-roster-player, [class*="sidearm-roster"], '
            '[class*="roster-list"], [class*="roster-card"], .s-person-card, '
            'div.roster__item, li.person__item, div.mod-roster, .table--roster, '
            'li.player-list-item'
        ):
            return 'sidearm'
        if html.find('table'):
            return 'table'
        return 'unknown'

    def _parse_roster_result(self, team: Dict, season: str, sport: str,
                             status: int, html: Optional[str], requested_url: str = '',
                             source_url: str = '') -> TeamResult:
        team_name = team['team']
        provenance = {
            'fetched_at': utc_now(),
            'requested_url': requested_url,
            'source_url': source_url,
        }
        if status != 200 or not html:
            logger.warning(f"Failed to retrieve {team_name} - Status: {status}")
            return TeamResult(
                players=[], status='http_error', detail=f"HTTP {status}", **provenance
            )

        soup = BeautifulSoup(html, 'html.parser')
        verification = SeasonVerifier.classify(soup, season)
        path = urlparse(source_url).path.rstrip('/')
        # A URL is season-specific when it carries the fall year or the academic
        # year that starts with it: /2026-27/ is season 2026.
        academic = rf'{season}-(?:{int(season) + 1}|{(int(season) + 1) % 100:02d})'
        season_qualified = bool(
            re.search(rf'/roster/(?:season/)?(?:{season}|{academic})$', path)
            or re.search(rf'/{academic}/', path)
            or re.search(rf'[?&](?:season|year)={season}(?:&|$)', source_url)
        )
        provenance['season_verification'] = verification
        if verification == 'mismatch':
            logger.warning(f"Season mismatch for {team_name}: {source_url}")
            return TeamResult(
                players=[], status='season_mismatch',
                detail=f'page does not identify the {season} season', **provenance
            )
        if verification == 'unknown' and not season_qualified:
            logger.warning(f"Season unverified for {team_name}: {source_url}")
            return TeamResult(
                players=[], status='season_unverified',
                detail=f'current-roster URL has no positive {season} season evidence',
                **provenance,
            )
        if verification == 'unknown':
            provenance['season_verification'] = 'url_only'

        players = self._extract_players(soup, team, season, sport, source_url or team['url'])
        # Staff/coaches share player markup on several layouts and carry
        # /staff/ or /roster/coaches/ profile pages; none of them are players.
        players = [
            p for p in players
            if not any(part in (p.url or '') for part in ('/staff/', '/coaches/'))
        ]
        platform = self._detect_platform(soup)
        if platform == 'unknown':
            platform = team.get('platform') or 'unknown'
        provenance['platform'] = platform

        if players:
            # Some layouts keep hometown and high school in one cell; split the
            # combination, never overwriting fields other spans already filled.
            for player in players:
                # An empty "Hometown / School" cell leaves only its separator
                if (player.hometown or '').strip() == '/':
                    player.hometown = ''
                # ... and an empty "Height / Weight" cell leaves "- /"
                if player.height and not re.search(r'\d', player.height):
                    player.height = ''
                if player.high_school or '/' not in (player.hometown or ''):
                    continue
                parts = FieldExtractors.parse_hometown_school(player.hometown)
                if not parts['hometown']:
                    continue
                player.hometown = parts['hometown']
                if parts['high_school'] and not player.high_school:
                    player.high_school = parts['high_school']
                if parts['previous_school'] and not player.previous_school:
                    player.previous_school = parts['previous_school']

        if not players:
            supported_empty = platform in {'sidearm', 'prestosports', 'table'}
            result_status = 'empty' if supported_empty else 'unsupported'
            detail = 'no players parsed' if supported_empty else f'no supported roster markup found for {platform}'
            logger.warning(f"{team_name}: {detail}")
            return TeamResult(players=[], status=result_status, detail=detail, **provenance)

        logger.info(f"OK {team_name}: Found {len(players)} players")
        return TeamResult(players=players, status='ok', **provenance)

    def _extract_players(self, soup, team: Dict, season: str, sport: str,
                         page_url: str) -> List[Player]:
        """WMT's JSON API when the page references it, then the layout parsers."""
        args = (team['ncaa_id'], team['team'], season, team['division'], page_url)
        page_text = unescape(str(soup))
        if 'website-api/player-rosters' in page_text:
            players = self._fetch_oas_players(page_text, args, sport)
            if players:
                return players
        return parsers.best_parse(soup, *args)

    def _fetch_oas_players(self, page_text: str, args: Tuple, sport: str) -> List[Player]:
        """Fetch and parse the WMT OAS API roster referenced in a page."""
        team_name, page_url = args[1], args[-1]
        api_url = parsers.build_oas_api_url(page_text)
        if not api_url:
            return []
        # A relative URL gets a placeholder host; repoint it at the team's site.
        parsed, base = urlparse(api_url), urlparse(page_url)
        if parsed.netloc in ('placeholder', 'oas-backend') and base.netloc:
            api_url = urlunparse(parsed._replace(netloc=base.netloc, scheme=base.scheme or 'https'))
        try:
            response = self.session.get(api_url, timeout=30)
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as error:
            logger.warning(f"WMT OAS API failed for {team_name}: {error}")
            return []
        slug = {'wsoc': 'womens-soccer', 'msoc': 'mens-soccer'}[sport]
        return parsers.parse_oas_payload(payload, *args, roster_slug=slug)

    def enrich_profiles(self, players: List[Player]) -> None:
        """
        Concurrently fetch profile pages for the given players (in place),
        subject to profiles_mode. Fetches are bounded by the fetcher's global
        and per-host concurrency caps.
        """
        if self.profiles_mode == 'never':
            return

        targets = [p for p in players if p.url and
                   (self.profiles_mode == 'always' or self._needs_profile(p))]
        if not targets:
            return

        guesses = [(p, p.previous_school) for p in targets if p.previous_school_unlabeled]
        logger.info(f"Enriching {len(targets)} player profile(s)")
        items = [(p.url, self._referer_for(p.url)) for p in targets]
        results = self.fetcher.fetch_many(items, wait_selector=PROFILE_WAIT_SELECTOR)

        for player, fetched in zip(targets, results):
            status, html, final_url = fetched
            if status == 200 and html and not is_player_page(player.url, final_url):
                logger.warning(f"Profile for {player.name} redirected to {final_url}; ignored")
            elif status == 200 and html:
                try:
                    parse_player_profile(BeautifulSoup(html, 'html.parser'), player)
                except Exception as e:
                    logger.warning(f"Error parsing profile for {player.name}: {e}")
            else:
                logger.warning(f"Failed to fetch profile for {player.name}: {status}")
        self._settle_custom_slots(guesses)

    @staticmethod
    def _settle_custom_slots(guesses: List[Tuple[Player, str]]) -> None:
        """Move a team's remaining unlabeled values to major once profiles show
        that its site uses the slot for majors.

        A profile may list no major, or a newer one than the season's roster.
        """
        teams: Dict[Tuple, List[Tuple[Player, str]]] = {}
        for player, value in guesses:
            teams.setdefault((player.team_id, player.season), []).append((player, value))
        for members in teams.values():
            confirmed = sum(FieldExtractors.school_values_match(p.major, value) for p, value in members)
            if confirmed < 2:
                continue
            for player, value in members:
                if player.previous_school_unlabeled and player.previous_school == value:
                    player.major, player.previous_school = value, ''


# ============================================================================
# ROSTER MANAGER
# ============================================================================

class RosterManager:
    """Manages batch scraping of rosters with per-team caching and publishing."""

    def __init__(self, season: str = DEFAULT_SEASON, sport: str = 'wsoc',
                 output_dir: str = None, profiles_mode: str = 'missing',
                 fetch_mode: str = 'auto', concurrency: int = 6, per_host: int = 3,
                 delay_min: float = 0.3, delay_max: float = 0.8):
        self.season = normalize_season(season)
        self.sport = sport
        self.output_dir = Path(output_dir) if output_dir else (REPO_ROOT / 'data' / 'raw')
        self.concurrency = max(1, concurrency)
        self.scraper = StandardScraper(
            fetch_mode=fetch_mode, profiles_mode=profiles_mode,
            concurrency=concurrency, per_host=per_host,
            delay_min=delay_min, delay_max=delay_max,
        )

        # Error tracking
        self.zero_player_teams = []
        self.failed_teams = []
        self.successful_teams = []

    def load_teams(self, csv_path: str, exclusions_csv: Optional[str] = None,
                   division: Optional[str] = None) -> List[Dict]:
        """Load and validate the season's expected teams."""
        teams = load_team_manifest(
            csv_path, season=self.season, exclusions_csv=exclusions_csv,
            division=division,
        )
        logger.info(f"Loaded {len(teams)} teams")
        return teams

    def _cache_file(self, team: Dict) -> Path:
        return cache_path(self.output_dir, team, self.season, self.sport)

    def _read_cache(self, team: Dict) -> Optional[Dict]:
        cache_file = self._cache_file(team)
        if not cache_file.exists():
            return None
        try:
            with open(cache_file, encoding='utf-8') as handle:
                return json.load(handle)
        except Exception as error:
            logger.warning(f"  Cache read failed for {team['team']}, re-scraping: {error}")
            return None

    def _load_cache(self, team: Dict) -> Optional[Dict]:
        """Return only a settled cache whose identity and schema still match."""
        cached = self._read_cache(team)
        if cached is None:
            return None
        players = cached.get('players')
        identity_matches = (
            cached.get('ncaa_id') == team['ncaa_id']
            and cached.get('team') == team['team']
            and (cached.get('url') or '').rstrip('/') == team['url'].rstrip('/')
            and str(cached.get('season')) == self.season
            and cached.get('division', '') == team.get('division', '')
            and (not team.get('roster_url') or cached.get('roster_url') == team['roster_url'])
            and cached.get('schema_version') == CACHE_SCHEMA_VERSION
            and isinstance(players, list)
            and cached.get('player_count') == len(players)
        )
        # Zero players may only mean that the page had not finished rendering.
        if identity_matches and cached.get('status') == 'ok' and not cached.get('failed_refresh'):
            return cached
        logger.info(f"  Retrying stale, invalid, or failed cache for {team['team']}")
        return None

    def _write_cache(self, team: Dict, result: "TeamResult", player_dicts: List[Dict]) -> None:
        try:
            atomic_json_dump(self._cache_file(team), {
                'schema_version': CACHE_SCHEMA_VERSION,
                'sport': self.sport,
                'season': self.season,
                'division': team.get('division', ''),
                'fetched_at': result.fetched_at or utc_now(),
                'requested_url': result.requested_url,
                'source_url': result.source_url,
                'roster_url': team.get('roster_url', ''),
                'fetcher': self.scraper.fetcher.__class__.__name__,
                'season_verification': result.season_verification,
                'platform': result.platform,
                'team': team['team'],
                'ncaa_id': team['ncaa_id'],
                'url': team['url'],
                'status': result.status,
                'detail': result.detail,
                'player_count': len(player_dicts),
                'players': player_dicts,
            })
        except Exception as error:
            logger.warning(f"  Failed to write cache for {team['team']}: {error}")

    def _keep_previous_players(self, team: Dict, result: "TeamResult") -> List[Dict]:
        """Keep a team's earlier roster when re-scraping it found no players.

        The cache takes the current manifest identity, so the season can still
        be published, and ``failed_refresh`` makes the next run try again.
        Returns the kept players, or an empty list when there are none.
        """
        cached = self._read_cache(team)
        if (not cached or cached.get('status') != 'ok' or not cached.get('players')
                or cached.get('schema_version') != CACHE_SCHEMA_VERSION):
            return []
        identity = {key: team.get(key, '') for key in ('team', 'division')}
        cached.update(identity, url=team['url'], roster_url=team.get('roster_url', ''))
        for player in cached['players']:
            player.update(identity)
        cached['failed_refresh'] = {
            'status': result.status, 'detail': result.detail,
            'attempted_at': result.fetched_at or utc_now(),
        }
        atomic_json_dump(self._cache_file(team), cached)
        logger.warning(f"  {team['team']}: re-scrape gave {result.status}; "
                       f"keeping {len(cached['players'])} earlier player(s)")
        return cached['players']

    def _player_from_dict(self, player_dict: Dict) -> Player:
        return Player(
            team_id=player_dict.get('ncaa_id'),
            team=player_dict.get('team', ''),
            season=player_dict.get('season', ''),
            division=player_dict.get('division', ''),
            name=player_dict.get('name', ''),
            jersey=player_dict.get('jersey', ''),
            position=player_dict.get('position', ''),
            height=player_dict.get('height', ''),
            year=player_dict.get('class', ''),
            major=player_dict.get('major', ''),
            hometown=player_dict.get('hometown', ''),
            high_school=player_dict.get('high_school', ''),
            previous_school=player_dict.get('previous_school', ''),
            url=player_dict.get('url', ''),
        )

    def _reconcile_cached_players(self, team: Dict, cached: Dict) -> List[Dict]:
        """Revisit cached players' profiles, only when asked to with 'always'.

        Many players never list a previous school, so 'missing' would fetch most
        profiles again on every resumed run. backfill_profile_details.py fills
        gaps in cached rosters and remembers which pages had nothing.
        """
        original = cached.get('players', [])
        if not original or self.scraper.profiles_mode != 'always':
            return original
        players = [self._player_from_dict(player) for player in original]
        self.scraper.enrich_profiles(players)
        updated = [player.to_dict() for player in players]
        if updated == original:
            return original
        logger.info("  Updated %s player detail(s) from profile mode %s",
                    sum(a != b for a, b in zip(updated, original)),
                    self.scraper.profiles_mode)
        cached['players'] = updated
        cached['player_count'] = len(updated)
        atomic_json_dump(self._cache_file(team), cached)
        return updated

    def scrape_teams(self, teams: List[Dict], max_teams: Optional[int] = None,
                     refresh: bool = False) -> List[Dict]:
        """
        Scrape rosters for multiple teams, caching each team's result to disk so
        an interrupted run can resume without re-scraping completed teams.

        Returns a list of player dicts (CSV/JSON-ready).
        """
        all_player_dicts: List[Dict] = []
        teams_to_scrape = teams[:max_teams] if max_teams else teams

        (self.output_dir / 'teams').mkdir(parents=True, exist_ok=True)

        logger.info(f"Starting scrape of {len(teams_to_scrape)} teams "
                    f"(concurrency={self.concurrency})")
        logger.info("=" * 80)

        # Process teams in batches; roster pages and profiles within a batch are
        # fetched concurrently (bounded by the fetcher's global/per-host caps).
        for start in range(0, len(teams_to_scrape), self.concurrency):
            batch = teams_to_scrape[start:start + self.concurrency]

            # Serve settled teams straight from cache; scrape the rest.
            pending: List[Dict] = []
            for offset, team in enumerate(batch, start=start + 1):
                logger.info(f"[{offset}/{len(teams_to_scrape)}] {team['team']}")
                cached = self._load_cache(team) if not refresh else None
                if cached is not None:
                    status = cached.get('status', 'empty')
                    logger.info(f"  (cached) status={status} players={cached.get('player_count', 0)}")
                    player_dicts = self._reconcile_cached_players(team, cached)
                    self._record(team, status, player_dicts, cached.get('detail', ''))
                    all_player_dicts.extend(player_dicts)
                else:
                    pending.append(team)

            if not pending:
                continue

            results = self.scraper.scrape_rosters(pending, self.season, self.sport)

            # Enrich profiles for the whole batch in one concurrent pass
            batch_players = [p for r in results for p in r.players]
            self.scraper.enrich_profiles(batch_players)

            for team, result in zip(pending, results):
                player_dicts = [p.to_dict() for p in result.players]
                self._record(team, result.status, player_dicts, result.detail)
                kept = [] if player_dicts else self._keep_previous_players(team, result)
                if kept:
                    player_dicts = kept
                else:
                    self._write_cache(team, result, player_dicts)
                all_player_dicts.extend(player_dicts)

        logger.info("=" * 80)
        logger.info("Scraping complete:")
        logger.info(f"  Successful: {len(self.successful_teams)} teams, {len(all_player_dicts)} players")
        logger.info(f"  Zero players: {len(self.zero_player_teams)} teams")
        logger.info(f"  Failed: {len(self.failed_teams)} teams")

        return all_player_dicts

    def _record(self, team: Dict, status: str, player_dicts: List[Dict], detail: str) -> None:
        """Categorize a team's outcome into the correct report bucket."""
        team_name = team['team']
        team_id = team['ncaa_id']
        team_url = team['url']

        if status == 'ok' and player_dicts:
            self.successful_teams.append({
                'team': team_name, 'ncaa_id': team_id, 'player_count': len(player_dicts),
            })
        elif status != 'empty':
            logger.warning(f"  FAILED: {detail}")
            self.failed_teams.append({
                'team': team_name, 'ncaa_id': team_id, 'url': team_url,
                'status': status, 'error': detail,
            })
        else:
            logger.warning("  Zero players found")
            self.zero_player_teams.append({
                'team': team_name, 'ncaa_id': team_id, 'url': team_url,
            })

    def publish_season(self, teams: List[Dict],
                       exceptions: Optional[Dict[int, Dict[str, str]]] = None,
                       allow_partial: bool = False, division: str = ''):
        """Publish derived outputs from every listed team's cache."""
        snapshot = load_snapshot(self.output_dir, self.season, teams, self.sport, division=division)
        ids = {team['ncaa_id'] for team in teams}
        coverage = publish_snapshot(
            self.output_dir, snapshot,
            exceptions={key: row for key, row in (exceptions or {}).items()
                        if not division or key in ids},
            allow_partial=allow_partial,
        )
        logger.info(
            "Published rosters_%s: %s players from %s/%s teams (%s)", snapshot.stem,
            len(snapshot.players), coverage['successful_teams'],
            len(teams), coverage['publication_status'],
        )
        return coverage

    def close(self):
        self.scraper.close()


# ============================================================================
# MAIN
# ============================================================================

def build_parser(sport: str) -> argparse.ArgumentParser:
    config = SPORTS[sport]
    parser = argparse.ArgumentParser(
        description=f'NCAA {config["label"]} roster scraper',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Scrape all teams (browser rendering by default)
  uv run src/%(prog)s --season 2026

  # Scrape first 5 teams (testing)
  uv run src/%(prog)s --limit 5 --season 2026

  # Scrape specific team
  uv run src/%(prog)s --team 746 --season 2026

  # Force plain HTTP instead of a browser
  uv run src/%(prog)s --fetch requests --season 2026

  # Faster: skip profile pages entirely (roster list only)
  uv run src/%(prog)s --profiles never --season 2026
        """
    )

    parser.add_argument('--season', default=DEFAULT_SEASON,
                        help=f'Season year (default: {DEFAULT_SEASON})')
    parser.add_argument('--division', choices=['I', 'II', 'III'],
                        help='Only this division\'s teams')
    parser.add_argument('--team', type=int, nargs='+', help='Scrape specific team(s) by NCAA ID')
    parser.add_argument('--limit', type=int, help='Limit number of teams to scrape (for testing)')
    parser.add_argument('--teams-csv',
                        help='Team manifest CSV (default: '
                             'data/manifests/teams_{sport}_{season}.csv if it exists, else '
                             "the sport's file in data/input)")
    parser.add_argument('--output-dir', default=str(REPO_ROOT / 'data' / 'raw'),
                        help='Output directory (default: <repo>/data/raw)')
    parser.add_argument('--fetch', choices=['auto', 'browser', 'requests'], default='auto',
                        help='Fetch strategy: auto (browser if available), browser, or requests')
    parser.add_argument('--refresh', action='store_true',
                        help='Ignore cached per-team results and re-scrape')
    parser.add_argument('--profiles', choices=['missing', 'always', 'never'], default='missing',
                        help="When to fetch player profile pages: 'missing' (only when a newly "
                             "scraped roster omits a target detail; default), 'always' (cached "
                             "rosters too), or 'never' (fastest)")
    parser.add_argument('--concurrency', type=int, default=6,
                        help='Max concurrent page loads, global (default: 6)')
    parser.add_argument('--per-host', type=int, default=3,
                        help='Max concurrent page loads per site (default: 3)')
    parser.add_argument('--coverage-exceptions',
                        help='Committed CSV of reviewed coverage exceptions for partial publication')
    parser.add_argument('--manifest-exclusions',
                        help='Committed CSV of reviewed manifest exclusions (e.g. duplicate '
                             'NCAA listings), columns org_id/reason')
    parser.add_argument('--allow-partial', action='store_true',
                        help='Publish a reviewed partial season instead of refusing incomplete coverage')
    parser.add_argument('--no-publish', action='store_true',
                        help='Only write team caches; rebuild the season files later')
    parser.add_argument('--delay-min', type=float, default=0.3,
                        help='Minimum jittered delay before each fetch, seconds (default: 0.3)')
    parser.add_argument('--delay-max', type=float, default=0.8,
                        help='Maximum jittered delay before each fetch, seconds (default: 0.8)')
    return parser


def publish(manager: RosterManager, args: argparse.Namespace, teams_csv: str) -> None:
    """Rebuild the season files, or one division's while the season is unfinished."""
    exceptions = load_exceptions(args.coverage_exceptions, season=args.season)
    scopes = [''] + ([args.division] if args.division else [])
    for division in scopes:
        try:
            manager.publish_season(
                manager.load_teams(teams_csv, exclusions_csv=args.manifest_exclusions,
                                   division=division or None),
                exceptions=exceptions, allow_partial=args.allow_partial, division=division,
            )
            return
        except PublicationError as error:
            shown = '; '.join(error.problems[:3])
            more = f' (and {len(error.problems) - 3} more)' if len(error.problems) > 3 else ''
            logger.warning('%s not published: %s%s',
                           f'Division {division} files' if division else 'Season files', shown, more)


def run(sport: str, args: argparse.Namespace) -> Optional[RosterManager]:
    """Run one scraping session; returns the manager for its outcome lists."""
    start_time = time.time()
    label = SPORTS[sport]['label']
    teams_csv = args.teams_csv or default_teams_csv(sport, args.season)
    logger.info(f"{label} | season {args.season} | teams CSV: {teams_csv}")

    # Check the manifest before launching a browser.
    teams = load_team_manifest(teams_csv, season=args.season, division=args.division,
                               exclusions_csv=args.manifest_exclusions)
    if args.team:
        teams = [team for team in teams if team['ncaa_id'] in args.team]
        missing = set(args.team) - {team['ncaa_id'] for team in teams}
        if missing:
            logger.error(f"Not found in {teams_csv}: {', '.join(map(str, sorted(missing)))}")
        if not teams:
            return None

    manager = RosterManager(season=args.season, sport=sport, output_dir=args.output_dir,
                            profiles_mode=args.profiles, fetch_mode=args.fetch,
                            concurrency=args.concurrency, per_host=args.per_host,
                            delay_min=args.delay_min, delay_max=args.delay_max)
    try:
        players = manager.scrape_teams(teams, max_teams=args.limit, refresh=args.refresh)
        if not args.no_publish:
            publish(manager, args, teams_csv)
    finally:
        manager.close()

    logger.info(
        "%s %s: %s teams attempted, %s successful (%s players), %s with zero players, "
        "%s failed; %s pages fetched in %.1fs",
        label, args.season, min(len(teams), args.limit or len(teams)),
        len(manager.successful_teams), len(players), len(manager.zero_player_teams),
        len(manager.failed_teams), getattr(manager.scraper.fetcher, 'pages_fetched', 'n/a'),
        time.time() - start_time,
    )
    return manager


def main(sport: str) -> None:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
    args = build_parser(sport).parse_args()
    try:
        if run(sport, args) is None:
            raise SystemExit(1)
    except PublicationError as error:
        raise SystemExit(str(error))
