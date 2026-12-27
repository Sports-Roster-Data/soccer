"""Publication pipeline: manifests, snapshots, coverage, promotion safety."""
import csv
import json

import pytest

import roster_corrections
import roster_publication as publication
from conftest import ROOT
from helpers import player_row, team_row, write_cache, write_manifest
from roster_publication import (PublicationError, assess_snapshot, load_exceptions, load_snapshot,
                                load_team_manifest, promote_snapshot, publish_snapshot)


def write_csv(path, rows):
    with open(path, 'w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return path


# --- manifests ----------------------------------------------------------------

@pytest.mark.parametrize('sport', ['msoc', 'wsoc'])
def test_committed_standing_manifests_load(sport):
    path = ROOT / publication.SPORTS[sport]['teams_csv']
    teams = load_team_manifest(path, require_division=True)
    assert len(teams) > 800
    division_one = load_team_manifest(path, division='I')
    assert len(division_one) > 100
    assert all(team['division'] == 'I' for team in division_one)


def test_womens_and_mens_teams_share_ids():
    ids = [{team['ncaa_id'] for team in load_team_manifest(ROOT / config['teams_csv'])}
           for config in publication.SPORTS.values()]
    assert ids[0] & ids[1]


def test_rows_without_id_are_skipped_and_blank_urls_kept(tmp_path, caplog):
    path = write_manifest(tmp_path / 'teams.csv', 'No Id,https://a.test,,III,', 'No Url,,12,III,')
    team, = load_team_manifest(path)
    assert (team['ncaa_id'], team['url']) == (12, '')
    assert 'Skipping No Id: no ncaa_id' in caplog.text


def test_manifest_reports_every_problem(tmp_path):
    path = write_manifest(tmp_path / 'teams.csv', 'A,not-a-url,1,I,', 'B,https://b.test,1,IV,',
                          'C,https://c.test,x,I,')
    with pytest.raises(PublicationError) as error:
        load_team_manifest(path)
    problems = '|'.join(error.value.problems)
    for text in ('duplicate ncaa_id 1', 'must be an http(s) URL', "got 'IV'", 'invalid ncaa_id'):
        assert text in problems


def test_manifest_season_bounds_and_division_history(tmp_path):
    path = write_csv(tmp_path / 'teams.csv', [
        {'team': 'A', 'url': 'https://a.test', 'ncaa_id': 1, 'division': 'I', 'division_2024': 'II',
         'first_season': '2024', 'last_season': ''},
        {'team': 'B', 'url': 'https://b.test', 'ncaa_id': 2, 'division': 'I', 'division_2024': '',
         'first_season': '', 'last_season': '2024'}])
    def loaded(season):
        return [(t['ncaa_id'], t['division']) for t in load_team_manifest(path, season=season)]
    assert loaded('2023') == [(2, 'I')]
    assert loaded('2024') == [(1, 'II'), (2, 'I')]
    assert loaded('2025') == [(1, 'I')]


def test_reviewed_exclusions_must_match_the_manifest(tmp_path):
    path = write_manifest(tmp_path / 'teams.csv', 'A,https://a.test,1,I,', 'B,https://b.test,2,I,')
    excluded = write_csv(tmp_path / 'x.csv', [{'org_id': 2, 'reason': 'duplicate'}])
    assert [t['ncaa_id'] for t in load_team_manifest(path, exclusions_csv=excluded)] == [1]
    stale = write_csv(tmp_path / 'y.csv', [{'org_id': 9, 'reason': 'duplicate'}])
    with pytest.raises(PublicationError, match='exclusion 9'):
        load_team_manifest(path, exclusions_csv=stale)


# --- snapshots and corrections --------------------------------------------------

def correction(**overrides):
    return {'season': '2025', 'ncaa_id': '1001', 'team': 'Team 1001', 'name': 'P One', 'jersey': '7',
            'action': 'set', 'column': 'hometown', 'old_value': 'Old', 'new_value': 'New',
            'batch_id': 'b1', 'note': '', 'edited_at': '2025-09-01T00:00:00', **overrides}


def test_corrections_log_applies_to_its_own_sport_only(tmp_path):
    team = team_row()
    for sport in ('wsoc', 'msoc'):
        write_cache(tmp_path, team, [player_row(hometown='Old')], sport=sport)
    roster_corrections.log_path('wsoc', '2025').write_text(
        roster_corrections.format_log([correction()]))
    womens, mens = (load_snapshot(tmp_path, '2025', [team], sport) for sport in ('wsoc', 'msoc'))
    assert womens.players[0]['hometown'] == 'New'
    assert womens.scraped_players[0]['hometown'] == 'Old'
    assert mens.players[0]['hometown'] == 'Old'


def test_snapshot_rejects_a_cache_that_is_not_the_manifest_team(tmp_path):
    write_cache(tmp_path, team_row(), [player_row()])
    with pytest.raises(PublicationError, match='team name does not match'):
        load_snapshot(tmp_path, '2025', [team_row(team='Other')], 'wsoc')
    with pytest.raises(PublicationError, match='missing cache'):
        load_snapshot(tmp_path, '2025', [team_row(), team_row(2)], 'wsoc')


def test_exceptions_waive_empty_teams_only_with_allow_partial(tmp_path):
    team = team_row()
    write_cache(tmp_path, team, [], status='empty')
    snapshot = load_snapshot(tmp_path, '2025', [team], 'wsoc')
    coverage, problems = assess_snapshot(snapshot, strict=True)
    assert coverage['publication_status'] == 'incomplete'
    assert 'unwaived empty result: Team 1001 (1001)' in '|'.join(problems)

    exceptions = {1001: {'org_id': '1001', 'reason': 'site down', 'review_date': '2025-09-01'}}
    coverage, problems = assess_snapshot(snapshot, exceptions=exceptions, allow_partial=True, strict=True)
    assert (coverage['publication_status'], problems) == ('partial', [])
    _, problems = assess_snapshot(snapshot, exceptions=exceptions, strict=True)
    assert 'coverage exceptions require explicit --allow-partial' in problems

    write_cache(tmp_path, team, [player_row()])
    snapshot = load_snapshot(tmp_path, '2025', [team], 'wsoc')
    _, problems = assess_snapshot(snapshot, exceptions=exceptions, allow_partial=True, strict=True)
    assert 'stale coverage exception for successful team 1001' in '|'.join(problems)


def test_imported_caches_are_reported_in_one_line(tmp_path):
    teams = [team_row(1), team_row(2)]
    for team in teams:
        write_cache(tmp_path, team, [player_row(team['ncaa_id'])], fetched_at='', fetcher='',
                    season_verification='unknown', imported_from='old.csv')
    _, problems = assess_snapshot(load_snapshot(tmp_path, '2025', teams, 'wsoc'), strict=True)
    assert len(problems) == 1 and '2 team cache(s) were imported' in problems[0]


def test_load_exceptions_filters_by_season(tmp_path):
    path = write_csv(tmp_path / 'exc.csv', [
        {'org_id': 1, 'season': '2025', 'reason': 'down', 'review_date': '2025-09-01'},
        {'org_id': 2, 'season': '2024', 'reason': 'old', 'review_date': '2024-09-01'}])
    assert list(load_exceptions(path, season='2025')) == [1]
    with pytest.raises(PublicationError):
        load_exceptions(path)


# --- published files --------------------------------------------------------------

def test_published_files_match_their_caches(tmp_path):
    team = team_row()
    write_cache(tmp_path, team, [player_row(hometown='Columbia, Md.')])
    snapshot = load_snapshot(tmp_path, '2025', [team], 'wsoc')
    coverage = publish_snapshot(tmp_path, snapshot)
    assert coverage['player_count'] == 1
    path = tmp_path / 'csv' / 'rosters_wsoc_2025.csv'
    # analysis/cleaning.qmd and wsoc.enrich depend on these columns
    assert path.read_text().splitlines()[0] == (
        'ncaa_id,team,season,division,jersey,name,position,height,class,major,hometown,'
        'high_school,previous_school,url')
    assert publication.validate_publication(tmp_path, snapshot) == []
    path.write_text(path.read_text().replace('Columbia', 'Elsewhere'))
    assert publication.validate_publication(tmp_path, snapshot)


@pytest.mark.parametrize('season', ['2015', '2025'])
def test_committed_mens_seasons_validate(season):
    raw_dir = ROOT / 'data' / 'raw'
    teams = load_team_manifest(publication.default_teams_csv('msoc', season), season=season)
    snapshot = load_snapshot(raw_dir, season, teams, 'msoc', historical=True)
    assert publication.validate_publication(raw_dir, snapshot) == []


@pytest.mark.parametrize('strict', [False, True])
def test_validate_command_on_a_season_with_a_gap(tmp_path, monkeypatch, strict):
    """The gap fails strict validation; the files themselves are still consistent."""
    manifest = write_manifest(tmp_path / 'teams.csv', 'Team 1,https://site1.test/sports/womens-soccer,1,I,',
                              'Team 2,https://site2.test/sports/womens-soccer,2,I,')
    write_cache(tmp_path, team_row(1), [player_row(1)])
    write_cache(tmp_path, team_row(2), [], status='empty')

    def command(name, *extra):
        monkeypatch.setattr('sys.argv', ['roster_publication.py', name, '--sport', 'wsoc', '--season', '2025',
                                         '--teams-csv', str(manifest), '--raw-dir', str(tmp_path), *extra])
        publication.main()

    command('rebuild')
    if not strict:
        command('validate')
        return
    with pytest.raises(PublicationError) as error:
        command('validate', '--strict')
    assert error.value.problems == ['unwaived empty result: Team 2 (2)']


def test_promote_rolls_back_on_failure(tmp_path, monkeypatch):
    source, destination = tmp_path / 'stage', tmp_path / 'raw'
    team = team_row()
    write_cache(source, team, [player_row()])
    snapshot = load_snapshot(source, '2025', [team], 'wsoc')
    publish_snapshot(source, snapshot)
    real, calls = publication.atomic_text_dump, []

    def flaky(target, value):
        real(target, value)
        calls.append(target)
        if len(calls) == 1:
            raise RuntimeError('boom')

    monkeypatch.setattr(publication, 'atomic_text_dump', flaky)
    with pytest.raises(RuntimeError):
        promote_snapshot(source, destination, snapshot)
    assert not [p for p in destination.rglob('*') if p.is_file()]
    monkeypatch.undo()
    promote_snapshot(source, destination, snapshot)
    assert (destination / 'teams' / 'wsoc_1001_2025.json').exists()
    assert (destination / 'csv' / 'rosters_wsoc_2025.csv').exists()


# --- profile exceptions -----------------------------------------------------------

def test_profile_exceptions_waive_only_listed_pages(tmp_path):
    statuses = ['no_values', 'pending', 'failed']
    team = team_row()
    players = [player_row(name=f'P {i}', jersey=str(i), url=f'https://t.test/roster/p-{i}')
               for i in range(3)]
    write_cache(tmp_path, team, players)
    snapshot = load_snapshot(tmp_path, '2025', [team], 'wsoc')
    path = publication.profile_report_path(tmp_path, snapshot.stem)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({
        'season': '2025', 'generated_at': '2025-10-01T00:00:00+00:00', 'player_count': 3,
        'player_results': {publication.player_report_key(1001, p): {'status': s}
                           for p, s in zip(players, statuses)},
        'summary': {'pending': 1, 'failed': 1},
        'after_missing': dict.fromkeys(('hometown', 'high_school', 'previous_school'), 3)}))

    def problems(*indexes):
        exceptions = None
        if indexes:
            exceptions = publication.load_profile_exceptions(write_csv(tmp_path / 'p.csv', [
                {'org_id': 1001, 'url': f'https://t.test/roster/p-{i}', 'reason': 'reviewed'}
                for i in indexes]))
        return publication.validate_profile_report(tmp_path, snapshot, required=True, exceptions=exceptions)

    assert problems() == ['profile report has 1 unwaived pending profile(s)',
                          'profile report has 1 unwaived failed profile(s)']
    assert problems(1, 2) == []
    assert problems(0, 1, 2) == ['1 stale profile exception(s) match no unfinished profile']
