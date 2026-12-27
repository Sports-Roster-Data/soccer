"""RosterManager cache lifecycle and publishing with a stubbed scraper."""
import csv
import json

import pytest

import roster_publication as publication
import soccer_scraper as ss
from helpers import player_row, team_row, write_cache, write_manifest


class FakeScraper:
    results = {}

    def __init__(self, **kwargs):
        self.profiles_mode = kwargs.get('profiles_mode', 'missing')
        self.fetcher = object()

    def scrape_rosters(self, teams, season, sport):
        return [self.results.get(team['ncaa_id'], ss.TeamResult()) for team in teams]

    def enrich_profiles(self, players):
        pass

    def close(self):
        pass


def ok_result(team, n=2, season='2025'):
    players = [ss.Player(team_id=team['ncaa_id'], team=team['team'], season=season,
                         division=team['division'], name=f'Player {i}', jersey=str(i))
               for i in range(n)]
    return ss.TeamResult(players=players, status='ok', fetched_at='2025-09-01T00:00:00+00:00',
                         requested_url=team['url'], source_url=team['url'],
                         season_verification='matched', platform='sidearm')


@pytest.fixture
def make_manager(tmp_path, monkeypatch):
    def make(results, sport='wsoc'):
        monkeypatch.setattr(ss, 'StandardScraper', type('Bound', (FakeScraper,), {'results': results}))
        return ss.RosterManager(season='2025', sport=sport, output_dir=str(tmp_path), concurrency=2)
    return make


def test_settled_cache_is_served_instead_of_rescraping(tmp_path, make_manager):
    team = team_row()
    assert len(make_manager({1001: ok_result(team)}).scrape_teams([team])) == 2
    payload = json.loads((tmp_path / 'teams' / 'wsoc_1001_2025.json').read_text())
    assert (payload['sport'], payload['status'], payload['player_count']) == ('wsoc', 'ok', 2)

    later = make_manager({1001: ok_result(team, n=5)})
    assert len(later.scrape_teams([team])) == 2
    assert len(later.scrape_teams([team], refresh=True)) == 5


def test_mens_and_womens_teams_sharing_an_id_keep_separate_caches(tmp_path, make_manager):
    team = team_row()
    make_manager({1001: ok_result(team)}).scrape_teams([team])
    make_manager({1001: ok_result(team, n=3)}, sport='msoc').scrape_teams([team])
    assert sorted(p.name for p in (tmp_path / 'teams').iterdir()) == \
        ['msoc_1001_2025.json', 'wsoc_1001_2025.json']


def test_failed_fetch_is_retried_but_empty_roster_is_settled(make_manager):
    failed, empty = team_row(1), team_row(2)
    manager = make_manager({1: ss.TeamResult(status='http_error', detail='HTTP 500'),
                            2: ss.TeamResult(status='empty')})
    manager.scrape_teams([failed, empty])
    assert manager._load_cache(failed) is None
    assert manager._load_cache(empty)['status'] == 'empty'
    assert [t['ncaa_id'] for t in manager.failed_teams] == [1]
    assert [t['ncaa_id'] for t in manager.zero_player_teams] == [2]


def test_imported_empty_result_is_retried(tmp_path, make_manager):
    manager = make_manager({})
    write_cache(tmp_path, team_row(1), [], status='empty', imported_from='old.csv')
    write_cache(tmp_path, team_row(2), [player_row(2)], imported_from='old.csv')
    assert manager._load_cache(team_row(1)) is None
    assert manager._load_cache(team_row(2))['player_count'] == 1


@pytest.mark.parametrize('change', [{'team': 'Renamed'}, {'url': 'https://new.test'}, {'division': 'II'}])
def test_cache_for_a_changed_manifest_row_is_retried(make_manager, change):
    manager = make_manager({1001: ok_result(team_row())})
    manager.scrape_teams([team_row()])
    assert manager._load_cache(team_row()) is not None
    assert manager._load_cache(team_row(**change)) is None


@pytest.mark.parametrize('status', ['http_error', 'season_mismatch', 'empty'])
@pytest.mark.parametrize('change', [{}, {'team': 'Renamed', 'url': 'https://new.test', 'division': 'II'}])
def test_unsuccessful_rescrape_keeps_the_earlier_roster_and_retries(tmp_path, make_manager, status, change):
    make_manager({1001: ok_result(team_row())}).scrape_teams([team_row()])
    team = team_row(**change)
    down = make_manager({1001: ss.TeamResult(status=status, detail='site down')})
    assert len(down.scrape_teams([team], refresh=True)) == 2
    assert not down.successful_teams
    coverage = down.publish_season([team])
    assert coverage['player_count'] == 2
    assert coverage['failed_refreshes'][0]['status'] == status

    assert down._load_cache(team) is None
    back = make_manager({1001: ok_result(team, n=3)})
    assert len(back.scrape_teams([team])) == 3
    assert 'failed_refreshes' not in back.publish_season([team])


@pytest.mark.parametrize('mode, fetched', [('missing', 0), ('never', 0), ('always', 1)])
def test_cached_teams_refetch_profiles_only_with_always(make_manager, mode, fetched):
    team = team_row()
    manager = make_manager({1001: ok_result(team)})
    manager.scrape_teams([team])
    calls = []
    manager.scraper.profiles_mode = mode
    manager.scraper.enrich_profiles = calls.append
    assert len(manager.scrape_teams([team])) == 2
    assert len(calls) == fetched


def run_args(tmp_path, manifest, *extra):
    return ss.build_parser('wsoc').parse_args(
        ['--season', '2025', '--output-dir', str(tmp_path), '--teams-csv', str(manifest), *extra])


def csv_rows(path):
    with open(path, newline='') as handle:
        reader = csv.DictReader(handle)
        return reader.fieldnames, list(reader)


@pytest.fixture
def two_divisions(tmp_path):
    return write_manifest(
        tmp_path / 'teams.csv',
        'Team 1,https://site1.test/sports/womens-soccer,1,I,',
        'Team 2,https://site2.test/sports/womens-soccer,2,II,')


def test_division_run_publishes_that_division_until_the_season_is_complete(
        tmp_path, make_manager, two_divisions):
    make_manager({1: ok_result(team_row(1)), 2: ok_result(team_row(2, division='II'))})
    ss.run('wsoc', run_args(tmp_path, two_divisions, '--division', 'I'))
    assert (tmp_path / 'csv' / 'rosters_wsoc_2025_I.csv').exists()
    assert not (tmp_path / 'csv' / 'rosters_wsoc_2025.csv').exists()

    ss.run('wsoc', run_args(tmp_path, two_divisions, '--division', 'II'))
    fields, rows = csv_rows(tmp_path / 'csv' / 'rosters_wsoc_2025.csv')
    assert fields == list(publication.PLAYER_FIELDS)
    assert {row['division'] for row in rows} == {'I', 'II'}


def test_team_run_keeps_the_other_teams(tmp_path, make_manager, two_divisions):
    results = {1: ok_result(team_row(1)), 2: ok_result(team_row(2, division='II'))}
    make_manager(results)
    ss.run('wsoc', run_args(tmp_path, two_divisions))
    results[1] = ok_result(team_row(1), n=4)
    ss.run('wsoc', run_args(tmp_path, two_divisions, '--team', '1', '--refresh'))
    _, rows = csv_rows(tmp_path / 'csv' / 'rosters_wsoc_2025.csv')
    assert [row['ncaa_id'] for row in rows].count('1') == 4
    assert [row['ncaa_id'] for row in rows].count('2') == 2


def test_no_publish_only_writes_caches(tmp_path, make_manager, two_divisions):
    make_manager({1: ok_result(team_row(1))})
    ss.run('wsoc', run_args(tmp_path, two_divisions, '--no-publish'))
    assert (tmp_path / 'teams' / 'wsoc_1_2025.json').exists()
    assert not (tmp_path / 'csv').exists()


def test_unknown_team_does_not_start_a_run(tmp_path, make_manager, two_divisions):
    make_manager({})
    assert ss.run('wsoc', run_args(tmp_path, two_divisions, '--team', '999')) is None
    assert not (tmp_path / 'teams').exists()
