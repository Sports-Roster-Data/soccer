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


def test_season_label_for_date():
    assert games.season_label_for_date(date(2025, 8, 12)) == '2025-26'
    assert games.season_label_for_date(date(2025, 11, 3)) == '2025-26'
    assert games.season_label_for_date(date(2026, 6, 30)) == '2025-26'
    # a January-to-June date belongs to the started-year season (the
    # spring-2021 exception works out the same way)
    assert games.season_label_for_date(date(2026, 2, 3)) == '2025-26'
    assert games.season_label_for_date(date(2021, 2, 3)) == '2020-21'
    # July is in no season's window and the label arithmetic picks the
    # previous year's label; the reclaim path re-checks season_date_bounds.
    assert games.season_label_for_date(date(2026, 7, 1)) == '2025-26'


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
    # the start-year label form follows the full-label variants
    urls_by_start = [u for u in urls if u.endswith('/schedule/2025')
                     or '/schedule/2025?' in u]
    assert urls_by_start


def test_game_ids_from_dataattrs():
    html = ('<li class="sidearm-schedule-game" data-game-id="7014" data-sport-id="13">x</li>'
            '<li data-game-id="7014">dup</li>'
            '<li data-game-id="7033" data-game-opponent-id="">y</li>')
    assert games.game_ids_from_dataattrs(html) == ['7014', '7033']
    assert games.game_ids_from_dataattrs('<p>no ids here</p>') == []


def _season_list_verdict(ids, season, responses):
    """responses: list of game JSONs (or None) handed out fetch-call order."""
    from collections import deque
    queue = deque(responses)
    calls = []
    fetch = lambda gid: (calls.append(gid), queue.popleft() if queue else None)[1]
    return games.season_list_verdict(ids, season, fetch)


def _dated(date, game_type='SoccerGame'):
    return {'Game': {'DateUTC': date, 'Type': game_type}}


def test_season_list_verdict_ok_in_season():
    verdict = _season_list_verdict(['1'], '2026-27', [_dated('2026-08-12T07:00:00Z')])
    assert verdict == 'ok'


def test_season_list_verdict_echo():
    # all sampled games dated in the following season; a full sample (2+) reads
    # as an echo
    responses = [_dated('2027-09-01'), _dated('2027-09-15')]
    assert _season_list_verdict(['1', '2'], '2026-27', responses) == 'echo'


def test_season_list_verdict_single_outlier_not_echo():
    # one dated out-of-window (plus undated noise) is not enough to call echo
    responses = [_dated('2027-09-01'), None]
    assert _season_list_verdict(['1', '2'], '2026-27', responses) == 'unknown'


def test_season_list_verdict_mixed_reads_ok():
    responses = [_dated('2027-09-01'), _dated('2026-08-12T07:00:00Z')]
    assert _season_list_verdict(['1', '2'], '2026-27', responses) == 'ok'


def test_season_list_verdict_non_soccer_and_unfetchable_unknown():
    responses = [None, {'Game': {'Type': 'BasketballGame', 'DateUTC': '2027-09-01'}}]
    assert _season_list_verdict(['1', '2'], '2026-27', responses) == 'unknown'
    assert _season_list_verdict([], '2026-27', []) == 'unknown'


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
    Returns (statuses, requested-season files_on_disk, total_fetch_calls).
    The scraper's data_dir is tmp_path/'archive' unless one is passed."""
    from collections import deque
    scraper = scraper or GameScraper(data_dir=tmp_path / 'archive')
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


# ------------------------------------------------------- reclaim (echo) tests

def _echo_discovery(monkeypatch, static_ids, sched_ids, rendered=None):
    """Every requested-season list echoes (fixture is dated 2026-08-12, so
    asking for 2025-26 makes the sample read as another season)."""
    monkeypatch.setattr(games, 'fetch_game_ids_static',
                        lambda url, season: list(static_ids))
    monkeypatch.setattr(games, 'fetch_game_ids_schedule',
                        lambda url, season: list(sched_ids))
    monkeypatch.setattr(games, 'fetch_game_json', lambda d, gid: load_fixture())
    if rendered is not None:
        monkeypatch.setattr(games, 'fetch_game_ids_playwright',
                            lambda browser, url: list(rendered))


def test_requests_discovery_honored_static(monkeypatch):
    _echo_discovery(monkeypatch, ['100'], ['101'])
    assert GameScraper()._requests_discovery(TEAM, '2026-27') == (['100'], 'static')


def test_requests_discovery_honored_schedule(monkeypatch):
    _echo_discovery(monkeypatch, [], ['101'])
    assert GameScraper()._requests_discovery(TEAM, '2026-27') == (['101'], 'schedule')


def test_requests_discovery_total_echo_escalates_to_browser(monkeypatch):
    # Both static sources echo (2+ dated out-of-window ids): do not
    # bulk-fetch the echo list here — raise so the browser path can try the
    # rendered stats page.
    _echo_discovery(monkeypatch, ['100', '101'], ['101', '102'])
    with pytest.raises(games._NeedsBrowser):
        GameScraper()._requests_discovery(TEAM, '2025-26')


def test_discover_rendered_stats_recovers_echo_team(monkeypatch):
    # A rendered page that honors the season slug wins over the echo lists.
    data = load_fixture()
    inseason = {'Game': {'DateUTC': '2025-09-13T23:00:00Z', 'Type': 'SoccerGame'}}
    monkeypatch.setattr(games, 'fetch_game_ids_static',
                        lambda url, season: ['100', '101'])
    monkeypatch.setattr(games, 'fetch_game_ids_schedule',
                        lambda url, season: ['101', '102'])
    monkeypatch.setattr(games, 'fetch_game_json',
                        lambda d, gid: inseason if gid in ('200', '201') else data)
    monkeypatch.setattr(games, 'fetch_game_ids_playwright',
                        lambda browser, url: ['200', '201'])
    scraper = GameScraper()
    scraper._browser = object()
    assert scraper.discover(TEAM, '2025-26') == (['200', '201'], 'playwright')


def test_discover_rendered_echo_returns_static_fallback(monkeypatch):
    # A rendered stats page that also echoes leaves the team with its static
    # echo list (the per-game date check reclaims it); the browser is
    # started for the one escalation attempt but the schedule pages are not
    # walked.
    monkeypatch.setattr(games, 'fetch_game_ids_static',
                        lambda url, season: ['100', '101'])
    monkeypatch.setattr(games, 'fetch_game_ids_schedule',
                        lambda url, season: ['101', '102'])
    monkeypatch.setattr(games, 'fetch_game_json', lambda d, gid: load_fixture())

    rendered = ['x']

    def fake_render(browser, url):
        assert rendered == ['x']            # one escalation attempt: stats only
        return ['102', '103']
    monkeypatch.setattr(games, 'fetch_game_ids_playwright', fake_render)
    scraper = GameScraper()
    scraper._browser = object()
    assert scraper.discover(TEAM, '2025-26') == (['101', '102'], 'schedule')


def test_fetch_one_reclaims_out_of_season_game(monkeypatch, tmp_path):
    # Requesting 2025-26, the fixture game (2026-08-12) belongs to 2026-27:
    # the site-echo case. It files into that season's archive, not out_dir.
    scraper = GameScraper(data_dir=tmp_path / 'archive')
    statuses, files, calls = _fetch(monkeypatch, tmp_path, [[load_fixture()]],
                                    scraper=scraper, season='2025-26')
    target = (tmp_path / 'archive' / '2026-27' / '26172-a&m-corpus-christi'
              / '100.json')
    assert statuses == [('reclaimed', target)]
    assert target.exists()
    assert json.loads(target.read_text()) == load_fixture()
    assert files == []


def test_fetch_one_reclaim_skips_existing_target(monkeypatch, tmp_path):
    scraper = GameScraper(data_dir=tmp_path / 'archive', skip_existing=True)
    target = (tmp_path / 'archive' / '2026-27' / '26172-a&m-corpus-christi'
              / '100.json')
    target.parent.mkdir(parents=True)
    target.write_text('{"already": "here"}')
    statuses, _, calls = _fetch(monkeypatch, tmp_path, [[load_fixture()]],
                                scraper=scraper, season='2025-26')
    assert statuses == [('reclaimed', None)]
    assert json.loads(target.read_text()) == {'already': 'here'}


def test_fetch_one_stale_when_date_in_no_season(monkeypatch, tmp_path):
    # July is outside every season's Aug 1 - Jun 30 window.
    data = load_fixture()
    data['Game']['DateUTC'] = '2026-07-10T07:00:00Z'
    statuses, files, _ = _fetch(monkeypatch, tmp_path, [[data]], season='2026-27')
    assert statuses == [('stale', None)]
    assert files == []


def test_fetch_one_incomplete_out_of_season_not_reclaimed(monkeypatch, tmp_path):
    # A live game from the echoed season is not filed yet, so a later run
    # picks up the finished version.
    data = load_fixture()
    data['Game']['IsComplete'] = False
    statuses, _, _ = _fetch(monkeypatch, tmp_path, [[data]], season='2025-26')
    assert statuses == [('incomplete', None)]
