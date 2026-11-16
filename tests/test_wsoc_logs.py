"""Offline tests for wsoc.logs (game log CSVs from the games-wsoc archive)."""
import csv
import json
from datetime import date
from pathlib import Path

import pytest

from wsoc import logs

FIXTURE = Path(__file__).parent / 'fixtures' / 'wsoc_livestats_amcc_8511.json'

MANIFEST = {
    26172: {'team': 'A&M-Corpus Christi', 'url': 'https://goislanders.com/sports/womens-soccer',
            'division': 'I'},
    468: {'team': 'Tarleton St. Texans',
          'url': 'https://tarletonsports.com/sports/womens-soccer', 'division': 'I'},
    314: {'team': 'Montana Grizzlies',
          'url': 'https://gogriz.com/sports/womens-soccer', 'division': 'I'},
}


def load_fixture():
    return json.loads(FIXTURE.read_text())


def make_archive(tmp_path):
    """data/games-wsoc/<season>/<ncaa_id>-<slug>/<game_id>.json with one in-season,
    one wrong-season and one non-livestats file."""
    data = load_fixture()
    slug = '26172-am-cc'
    season_dir = tmp_path / '2026-27' / slug
    season_dir.mkdir(parents=True)
    (season_dir / '8511.json').write_text(json.dumps(data))
    wrong_season = json.loads(json.dumps(data))
    wrong_season['Game']['Date'] = '9/12/2024'
    wrong_season['Game']['DateUTC'] = '2024-09-12T07:00:00Z'
    (season_dir / '1207.json').write_text(json.dumps(wrong_season))
    # Dated but not a livestats payload -> the unparsed counter.
    (season_dir / 'notlivestats.json').write_text(
        json.dumps({'Game': {'Date': '8/12/2026', 'Type': 'SoccerGame'}}))
    return season_dir


def test_parse_game_json():
    parsed = logs.parse_game_json(load_fixture())
    assert parsed is not None
    assert parsed['home']['name'] == 'A&M-Corpus Christi'
    assert parsed['visitor']['name'] == 'Tarleton St.'
    assert parsed['home']['score'] == 2
    assert parsed['visitor']['score'] == 2
    assert parsed['home']['period_scores'] == [1, 1]
    assert parsed['visitor']['period_scores'] == [2, 0]


def test_parse_game_json_rejects_non_soccer():
    data = load_fixture()
    data['Game']['Type'] = 'VolleyballGame'
    assert logs.parse_game_json(data) is None
    del data['Game']['Type']
    assert logs.parse_game_json(data) is not None  # no Type key: still accepted
    assert logs.parse_game_json({'foo': 'bar'}) is None


def test_side_team_stats_maps_and_computes():
    data = load_fixture()
    home = logs.side_team_stats(data['Stats']['HomeTeam'])
    assert home['goals'] == 2
    assert home['assists'] == 1
    assert home['points'] == 5          # 2 * goals + assists
    assert home['sh_att'] == 13
    assert home['so_g'] == 9
    assert home['corners'] == 4
    assert home['red_cards'] == 0
    assert home['yellow_cards'] == 0
    assert home['offsides'] == 0
    assert home['saves'] == 4
    assert home['shots_faced'] == 12
    assert home['pk'] is None           # no feed counterpart
    assert home['pk_att'] is None
    visitor = logs.side_team_stats(data['Stats']['VisitingTeam'])
    assert visitor['goals'] == 2
    assert visitor['yellow_cards'] == 1


def test_resolve_sides():
    parsed = logs.parse_game_json(load_fixture())
    assert logs.resolve_sides('am-cc', 'A&M-Corpus Christi', parsed) == 'home'
    assert logs.resolve_sides('tarleton', 'Tarleton St. Texans', parsed) == 'visitor'
    assert logs.resolve_sides('nowhere', 'Middlebury Panthers', parsed) is None


def test_match_team_id():
    manifest = {26172: {'team': 'A&M-Corpus Christi'},
                468: {'team': 'Tarleton St. Texans'},
                741: {'team': 'VMI Keydets'}}
    assert logs.match_team_id('Tarleton St.', manifest, exclude_id=26172) == 468
    assert logs.match_team_id('A&M-Corpus Christi', manifest, exclude_id=26172) is None
    assert logs.match_team_id('VMI', manifest) is None        # too short to be safe
    assert logs.match_team_id('', manifest) is None


def test_output_name():
    assert logs.output_name('2025-26', 'I') == 'wsoclogs26_i.csv'
    assert logs.output_name('2026-27', 'III') == 'wsoclogs27_iii.csv'


def test_build_game_logs(tmp_path):
    make_archive(tmp_path)
    rows, info = logs.build_game_logs('2026-27', 'I', data_dir=tmp_path,
                                      manifest=MANIFEST)
    assert info['rows'] == 2
    assert info['files_scanned'] == 3
    assert info['teams'] == 1
    assert info['outside_season'] == 1
    assert info['unparsed'] == 1
    assert info['outside_division'] == 0

    # Every dated in-season file becomes a row; the non-livestats one keeps
    # the schedule entry (date/opponent unknown) but no box score.
    row, empty = rows[0], rows[1]
    assert empty['game_id'] == 'notlivestats'
    assert empty['goals'] is None
    assert empty['outcome'] == ''
    assert row['ncaa_id'] == 26172
    assert row['date'] == '2026-08-12'
    assert row['team'] == 'A&M-Corpus Christi'
    assert row['opponent'] == 'Tarleton St.'
    assert row['home_away'] == 'Home'
    assert row['outcome'] == 'Draw'          # 2-2
    assert row['overtime'] == 'NA'
    assert row['period1'] == '1-2'           # row team first
    assert row['period2'] == '1-0'
    assert row['goals'] == 2 and row['sh_att'] == 13
    assert row['defensive_goals'] == 2 and row['defensive_sh_att'] == 12
    assert row['attendance'] == 205
    assert row['location'] == 'Corpus Christi, TX'
    assert row['game_id'] == '8511'
    assert row['game_no'] == 1
    assert row['source_file'] == str(Path('2026-27') / '26172-am-cc' / '8511.json')
    # opponent matched by name against the (2-entry) manifest
    assert row['opponent_ncaa_id'] == 468


def test_build_game_logs_division_filter(tmp_path):
    make_archive(tmp_path)
    # Same archive, but the team reclassified II: building I logs has no teams.
    manifest = {26172: dict(MANIFEST[26172], division='II')}
    with pytest.raises(ValueError):
        logs.build_game_logs('2026-27', 'I', data_dir=tmp_path, manifest=manifest)
    with pytest.raises(ValueError):
        logs.build_game_logs('2026-27', 'II', data_dir=tmp_path, manifest={})


def test_write_game_logs_fields_roundtrip(tmp_path):
    make_archive(tmp_path)
    out = tmp_path / 'logs.csv'
    rows, info = logs.build_game_logs('2026-27', 'I', data_dir=tmp_path,
                                      manifest=MANIFEST)
    assert logs.write_game_logs(rows, out) == out
    with open(out, newline='') as f:
        reader = csv.reader(f)
        header = next(reader)
        rows_read = list(reader)
    assert header == logs.FIELDS
    assert len(rows_read) == info['rows']
    # The enrichment columns are appended after the original schema.
    assert header[-4:] == ['period3', 'ot_periods', 'goals_allowed', 'is_complete']
    assert 'game_no' in header and header.index('game_no') < header.index('period3')


def _make_record(data, side='home'):
    """A minimal iter_game_records-shaped record around fixture data."""
    return {
        'season': '2026-27', 'ncaa_id': 26172, 'team': 'A&M-Corpus Christi',
        'date': '2026-08-12', 'game_id': '8511',
        'source_file': '2026-27/26172-am-cc/8511.json',
        'data': data, 'parsed': logs.parse_game_json(data), 'side': side,
        'opponent_ncaa_id': 468,
    }


def test_team_row_enrichment_columns():
    row = logs.team_row_from_record(_make_record(load_fixture()))
    assert row['goals_allowed'] == 2            # feed's Totals.GoalsAllowed
    assert row['defensive_goals'] == 2         # opponent's Goals (cross-check)
    assert row['is_complete'] == 1
    assert row['ot_periods'] == 0 and row['period3'] is None
    # The fixture has a play-by-play but no penalty kicks: explicit zeros.
    assert row['pk'] == 0 and row['pk_att'] == 0
    assert row['defensive_pk'] == 0 and row['defensive_pk_att'] == 0


def test_team_row_pk_from_penshot_plays():
    data = load_fixture()
    plays = data['Plays']
    plays.append({'Type': 'PENSHOT', 'Team': 'HomeTeam', 'Period': 2,
                  'ClockSeconds': 3000, 'Score': {'HomeTeam': 3, 'VisitingTeam': 2}})
    plays.append({'Type': 'PENSHOT', 'Team': 'VisitingTeam', 'Period': 2,
                  'ClockSeconds': 3100, 'Score': None})      # missed
    plays.append({'Type': 'PENSHOT', 'Team': 'VisitingTeam', 'Period': 2,
                  'ClockSeconds': 3200, 'Score': {'HomeTeam': 3, 'VisitingTeam': 3}})
    row = logs.team_row_from_record(_make_record(data))
    assert row['pk'] == 1 and row['pk_att'] == 1
    assert row['defensive_pk'] == 1 and row['defensive_pk_att'] == 2


def test_team_row_pk_blank_without_plays():
    data = load_fixture()
    del data['Plays']
    row = logs.team_row_from_record(_make_record(data))
    # No play-by-play at all: penalty data is unknown, not zero.
    assert row['pk'] is None and row['pk_att'] is None


def test_team_row_overtime_periods():
    data = load_fixture()
    data['Game']['HomeTeam']['PeriodScores'] = [1, 1, 1]
    data['Game']['VisitingTeam']['PeriodScores'] = [2, 0, 0]
    row = logs.team_row_from_record(_make_record(data))
    assert row['overtime'] == 'OT'
    assert row['ot_periods'] == 1
    assert row['period3'] == '1-0'               # row team first


def test_iter_game_records_unknown_dir(tmp_path):
    make_archive(tmp_path)
    (tmp_path / '2026-27' / 'not-a-team-dir').mkdir()
    from collections import Counter
    counters = Counter()
    records = list(logs.iter_game_records('2026-27', 'I', data_dir=tmp_path,
                                          manifest=MANIFEST, counters=counters))
    assert counters['unknown_dir'] == 1
    assert counters['files_scanned'] == 3
    assert len(records) == 2                    # dated in-season files only
    assert counters['outside_season'] == 1 and counters['unparsed'] == 1
    # The record carries everything the table builders need.
    rec = next(r for r in records if r['game_id'] == '8511')
    assert rec['ncaa_id'] == 26172
    assert rec['side'] == 'home'
    assert rec['opponent_ncaa_id'] == 468
    assert rec['data']['Game']['Type'] == 'SoccerGame'
