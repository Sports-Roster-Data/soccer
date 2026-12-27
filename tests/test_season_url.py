"""URL building: manifest formats, season-qualified candidates, past seasons."""
import datetime

import roster_fields
import soccer_scraper as ss
from roster_publication import default_teams_csv
from soccer_scraper import URLBuilder, team_url_format

build = URLBuilder.build_roster_url


def test_default():
    assert build('https://x.com/sports/mens-soccer', '2025') == \
        'https://x.com/sports/mens-soccer/roster/2025'


def test_full_roster_url_passthrough():
    url = 'https://x.com/sports/msoc/roster/2025'
    assert build(url, '2025', 'default') == url


def test_sport_index_replaces_index():
    assert build('https://x.com/sports/msoc/index', '2025', 'sport_index') == \
        'https://x.com/sports/msoc/roster/2025'


def test_sport_plain_equals_default_shape():
    assert build('https://x.com/sports/msoc', '2025', 'sport_plain') == \
        'https://x.com/sports/msoc/roster/2025'


def test_sport_season_range():
    assert build('https://x.com/sports/msoc/index', '2025', 'sport_season_range') == \
        'https://x.com/sports/msoc/2025-26/roster'


def test_virginia_season_range_from_year():
    assert build('https://virginiasports.com/sports/msoc', '2025', 'virginia_season') == \
        'https://virginiasports.com/sports/msoc/roster/season/2025-26/'


def test_virginia_table_from_year():
    assert build('https://virginiasports.com/sports/msoc', '2025', 'virginia_table') == \
        'https://virginiasports.com/sports/msoc/roster/season/2025-26?view=table'


def test_virginia_table_already_range():
    # A non-integer season is treated as an already-formed range.
    assert build('https://virginiasports.com/sports/msoc', '2025-26', 'virginia_table') == \
        'https://virginiasports.com/sports/msoc/roster/season/2025-26?view=table'


def test_kentucky_season_takes_end_year():
    assert build('https://ukathletics.com/sports/msoc', '2024-25', 'kentucky_season') == \
        'https://ukathletics.com/sports/msoc/roster/season/2025/'


def test_unknown_format_falls_back_to_default():
    assert build('https://x.com/sports/mens-soccer', '2025', 'nonsense') == \
        'https://x.com/sports/mens-soccer/roster/2025'


def test_url_format_explicit_wins():
    assert team_url_format({'url_format': 'virginia_table', 'url': 'x'}) == 'virginia_table'


def test_url_format_autodetect():
    assert team_url_format({'url': 'https://x.com/sports/msoc/index'}) == 'sport_index'
    assert team_url_format({'url': 'https://x.com/sports/wsoc'}) == 'sport_plain'
    assert team_url_format({'url': 'https://x.com/sports/mens-soccer'}) == 'default'


def test_current_season_tries_season_urls_before_bare_roster():
    assert URLBuilder.current_season_urls('https://x.com/sports/wsoc/index', '2026', 'sport_index') == [
        'https://x.com/sports/wsoc/roster/2026',
        'https://x.com/sports/wsoc/2026-27/roster',
        'https://x.com/sports/wsoc/roster/season/2026',
        'https://x.com/sports/wsoc/roster',
        'https://x.com/sports/wsoc/roster.aspx',
    ]


def test_past_season_urls_never_use_the_current_roster():
    urls = URLBuilder.past_season_urls('https://x.com/sports/wsoc', '2024')
    # Fall sport: season 2024 lives in academic 2024-25.
    assert urls == [
        'https://x.com/sports/wsoc/roster/2024',
        'https://x.com/sports/wsoc/roster/2024-25',
        'https://x.com/sports/wsoc/roster/season/2024',
        'https://x.com/sports/wsoc/roster/season/2024-25',
        'https://x.com/sports/wsoc/2024-25/roster',
    ]


def test_past_season_urls_rewrite_season_range_path():
    assert URLBuilder.past_season_urls('https://x.com/sports/wsoc/2025-26/roster', '2023') == \
        ['https://x.com/sports/wsoc/2023-24/roster']


def test_past_season_tries_the_manifest_format_first():
    urls = URLBuilder.past_season_urls('https://x.com/sports/wsoc', '2024', 'virginia_table')
    assert urls[0] == 'https://x.com/sports/wsoc/roster/season/2024-25?view=table'


def test_candidates_depend_on_whether_the_season_is_current(monkeypatch):
    monkeypatch.setattr(ss, 'DEFAULT_SEASON', '2026')
    team = {'url': 'https://x.com/sports/wsoc'}
    bare = 'https://x.com/sports/wsoc/roster'
    assert bare in ss.StandardScraper.candidate_urls(team, '2026')
    assert bare not in ss.StandardScraper.candidate_urls(team, '2025')
    resolved = {**team, 'roster_url': 'https://x.com/r/2026'}
    assert ss.StandardScraper.candidate_urls(resolved, '2026') == ['https://x.com/r/2026']


def test_season_rolls_over_in_july():
    assert roster_fields.current_season(datetime.date(2026, 6, 30)) == '2025'
    assert roster_fields.current_season(datetime.date(2026, 7, 1)) == '2026'
    assert roster_fields.current_season(datetime.date(2027, 1, 15)) == '2026'


def test_default_teams_csv_prefers_the_seasons_own_manifest(tmp_path):
    assert default_teams_csv('msoc', '2026', tmp_path).endswith('data/input/teams.csv')
    manifest = tmp_path / 'data' / 'manifests' / 'teams_wsoc_2025.csv'
    manifest.parent.mkdir(parents=True)
    manifest.write_text('team,url,ncaa_id,division\n')
    assert default_teams_csv('wsoc', '2025', tmp_path) == str(manifest)
    assert default_teams_csv('wsoc', '2026', tmp_path).endswith('data/input/teams_wsoc.csv')
