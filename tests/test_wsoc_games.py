"""Offline tests for wsoc.games (game JSON downloading helpers)."""
import json
from datetime import date
from pathlib import Path

import pytest

from wsoc import games

FIXTURE = Path(__file__).parent / 'fixtures' / 'wsoc_livestats_amcc_8511.json'


def load_fixture():
    return json.loads(FIXTURE.read_text())


def test_canonical_season_label():
    assert games.canonical_season_label('2026') == '2026-27'
    assert games.canonical_season_label(' 2025 ') == '2025-26'
    assert games.canonical_season_label('2025-26') == '2025-26'


def test_validate_season():
    games.validate_season('2025-26')
    with pytest.raises(ValueError):
        games.validate_season('2026-25')
    with pytest.raises(ValueError):
        games.validate_season('2026')
    with pytest.raises(ValueError):
        games.validate_season(2026)


def test_season_start_year():
    assert games.season_start_year('2025-26') == '2025'
    assert games.season_start_year('2025') == '2025'


def test_season_date_bounds():
    lo, hi = games.season_date_bounds('2025-26')
    assert lo == date(2025, 8, 1)
    assert hi == date(2026, 6, 30)


def test_slugify():
    team = {'ncaa_id': 26172, 'team': "A&M-Corpus Christi Islanders"}
    # '&' and dropped punctuation match the wbb/vb slug convention.
    assert games.slugify(team) == '26172-a&m-corpus-christi-islanders'


def test_game_ids_from_links():
    legacy = ['/boxscore.aspx?id=21789&path=wsoc', '/schedule.aspx?path=wsoc&id=22222']
    assert games.game_ids_from_links(legacy) == ['21789', '22222']
    modern = ['/sports/womens-soccer/stats/2025/florida/boxscore/16437',
              '/sports/womens-soccer/stats/2025/florida/boxscore/16437',
              '/boxscore.aspx?id=16437']
    assert games.game_ids_from_links(modern) == ['16437']


def test_schedule_urls_try_hints():
    urls = games.schedule_urls('https://example.com/sports/womens-soccer', '2025-26')
    assert urls[0] == 'https://example.com/sports/womens-soccer/schedule/season/2025-26/'
    assert any('path=wsoc' in u for u in urls)


def test_game_date_from_json():
    data = load_fixture()
    assert games.game_date_from_json(data) == date(2026, 8, 12)
    assert games.game_date_from_json({}) is None
    # ISO DateUTC with a trailing Z parses (the feed's most common format).
    assert games.game_date_from_json({'Game': {'DateUTC': '2026-08-12T07:00:00Z'}}) \
        == date(2026, 8, 12)


def test_game_in_season():
    data = load_fixture()
    assert games.game_in_season(data, '2026-27') is True
    assert games.game_in_season(data, '2025-26') is False
    assert games.game_in_season({}, '2026-27') is None


class _FakePw:
    """Minimal sync_playwright stand-in: .start() -> self, stop() records.

    A stub launch() raises launch_error when set, else returns the browser.
    """

    def __init__(self, browser=None, launch_error=None):
        self._browser = browser
        self._launch_error = launch_error
        self.started = 0
        self.stopped = 0

    def start(self):
        self.started += 1
        return self

    def stop(self):
        self.stopped += 1

    class _Chromium:
        def __init__(self, pw):
            self._pw = pw

        def launch(self, headless):
            if self._pw._launch_error is not None:
                raise self._pw._launch_error
            return self._pw._browser

    @property
    def chromium(self):
        return _FakePw._Chromium(self)


def test_get_browser_failure_stops_connection_and_retries(monkeypatch):
    """A failed launch stops the sync connection and re-raises; the next call
    retries start() cleanly instead of wedging on the 'asyncio loop'."""
    from wsoc.games import GameScraper

    failures = []

    def fake_sync_playwright():
        pw = _FakePw(launch_error=RuntimeError('stale chromium'))
        failures.append(pw)
        return pw

    monkeypatch.setattr('playwright.sync_api.sync_playwright',
                        fake_sync_playwright, raising=False)
    scraper = GameScraper()
    with pytest.raises(RuntimeError, match='stale chromium'):
        scraper._get_browser()
    assert failures[0].stopped == 1     # connection stopped, loop unwedged
    assert scraper._browser is None
    assert scraper._pw is None          # failure leaves nothing half-started

    browser = object()
    goods = []
    monkeypatch.setattr('playwright.sync_api.sync_playwright',
                        lambda: goods.append(_FakePw(browser=browser)) or goods[-1])
    assert scraper._get_browser() is browser       # retried rather than cached-failed
    assert scraper._get_browser() is browser       # reused once started
    assert len(goods) == 1                         # started only once


def test_get_browser_reuses_existing_browser():
    from wsoc.games import GameScraper

    scraper = GameScraper()
    browser = object()
    scraper._browser = browser
    assert scraper._get_browser() is browser


# ---------------------------------------------------------- _fetch_one tests

from wsoc.games import GameScraper  # noqa: E402  (tests below use it directly)

TEAM = {'ncaa_id': 26172, 'team': 'A&M-Corpus Christi',
        'url': 'https://goislanders.com/sports/womens-soccer'}


def _fetch(monkeypatch, tmp_path, per_game, scraper=None, season='2026-27'):
    """Run _fetch_one per game; per_game is a list of response lists, one
    response per fetch attempt within that game (a JSON dict or None).
    Returns (statuses, files_on_disk, total_fetch_calls)."""
    from collections import deque
    scraper = scraper or GameScraper()
    queues = {str(100 + i): deque(responses) for i, responses in enumerate(per_game)}
    calls = {'n': 0}

    def fake_fetch(domain, game_id):
        calls['n'] += 1
        q = queues.get(game_id)
        return q.popleft() if q else None

    monkeypatch.setattr(games, 'fetch_game_json', fake_fetch)
    statuses = [scraper._fetch_one(TEAM, season, gid, tmp_path)
                for gid in sorted(queues)]
    files = sorted(p.name for p in tmp_path.glob('*.json'))
    return statuses, files, calls['n']


def test_fetch_one_saves_soccer_game(monkeypatch, tmp_path):
    statuses, files, _ = _fetch(monkeypatch, tmp_path, [[load_fixture()]])
    assert statuses == [('saved', tmp_path / '100.json')]
    assert files == ['100.json']


def test_fetch_one_rejects_non_soccer_payload(monkeypatch, tmp_path):
    data = load_fixture()
    data['Game']['Type'] = 'VolleyballGame'
    statuses, files, calls = _fetch(monkeypatch, tmp_path, [[data]])
    assert statuses == [('failed', None)]
    assert files == []
    assert calls == 1                        # no retry: it is not transient


def test_fetch_one_skips_incomplete_games(monkeypatch, tmp_path):
    data = load_fixture()
    data['Game']['IsComplete'] = False
    statuses, files, _ = _fetch(monkeypatch, tmp_path, [[data]])
    assert statuses == [('incomplete', None)]
    assert files == []


def test_fetch_one_retries_transient_failure(monkeypatch, tmp_path):
    statuses, files, calls = _fetch(monkeypatch, tmp_path,
                                    [[None, load_fixture()]])
    assert statuses == [('saved', tmp_path / '100.json')]
    assert files == ['100.json']
    assert calls == 2                        # one retry, then success


def test_fetch_one_fails_after_retry(monkeypatch, tmp_path):
    statuses, files, calls = _fetch(monkeypatch, tmp_path, [[None, None]])
    assert statuses == [('failed', None)]
    assert files == []
    assert calls == 2                       # exactly one retry


def test_fetch_one_skip_existing_avoids_refetch(monkeypatch, tmp_path):
    scraper = GameScraper(skip_existing=True)
    (tmp_path / '100.json').write_text('{}')
    statuses, files, calls = _fetch(monkeypatch, tmp_path, [[load_fixture()]],
                                    scraper=scraper)
    assert statuses == [('skipped', None)]
    assert files == ['100.json']           # existing file untouched
    assert calls == 0                      # never hit the network
