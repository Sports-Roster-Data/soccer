"""Offline tests for wsoc.players (per-player game log rows)."""
import json
from pathlib import Path

from wsoc import logs, players

FIXTURE = Path(__file__).parent / 'fixtures' / 'wsoc_livestats_amcc_8511.json'


def load_fixture():
    return json.loads(FIXTURE.read_text())


def make_record(data, side='home'):
    """A minimal iter_game_records-shaped record around fixture data."""
    return {
        'season': '2026-27', 'ncaa_id': 26172, 'team': 'A&M-Corpus Christi',
        'date': '2026-08-12', 'game_id': '8511',
        'source_file': '2026-27/26172-am-cc/8511.json',
        'data': data, 'parsed': logs.parse_game_json(data), 'side': side,
        'opponent_ncaa_id': 468,
    }


def test_player_rows_counts_and_groups():
    rows = players.player_rows_from_record(make_record(load_fixture()))
    # 11 starters + 7 substitutes + 1 goalkeeper for the home side.
    assert len(rows) == 19
    assert [r['group'] for r in rows] == (['Starters'] * 11 + ['Substitutes'] * 7
                                          + ['Goalkeepers'])
    first = rows[0]
    assert first['season'] == '2026-27'
    assert first['ncaa_id'] == 26172
    assert first['team'] == 'A&M-Corpus Christi'
    assert first['game_id'] == '8511'
    assert first['date'] == '2026-08-12'
    assert first['opponent'] == 'Tarleton St.'
    assert first['opponent_ncaa_id'] == 468
    assert first['home_away'] == 'Home'


def test_player_row_stats_and_name_resolution():
    rows = players.player_rows_from_record(make_record(load_fixture()))
    starter = rows[0]                       # J. SPURRELL, GK, 90 minutes
    assert starter['uni'] == '1'
    # The feed's Players list has her full name under the same jersey.
    assert starter['name'] == 'Jessie Spurrell'
    assert starter['position'] == 'GK'
    assert starter['minutes'] == 90
    assert starter['goals'] == 0 and starter['assists'] == 0
    assert starter['fouls'] == 0 and starter['yc'] == 0 and starter['rc'] == 0
    gk = rows[-1]                           # the Goalkeepers group row
    assert gk['name'] == 'Jessie Spurrell'
    assert gk['ga'] == 2 and gk['saves'] == 4 and gk['sf'] == 12
    assert gk['goals'] is None and gk['shots'] is None  # GK rows lack them
    sub = next(r for r in rows if r['group'] == 'Substitutes')
    assert sub['minutes'] == 44 and sub['shots'] == 1


def test_player_rows_skip_unresolved_side():
    data = load_fixture()
    assert players.player_rows_from_record(make_record(data, side=None)) == []
    assert players.player_rows_from_record(
        {**make_record(data), 'parsed': None}) == []


def test_resolve_name_by_unique_jersey_and_initial():
    by_uni = {'1': 'Jessie Spurrell'}
    by_initial = {('Jessie', 'S', 'SPURRELL'): 'Jessie Spurrell',
                  ('Bri', 'R', 'RUSSELL'): 'Bri Russell'}
    assert players.resolve_name('J. SPURRELL', '1', by_uni, by_initial) \
        == 'Jessie Spurrell'
    # No jersey match, but initial + surname resolves.
    assert players.resolve_name('B. RUSSELL', '', by_uni, by_initial) \
        == 'Bri Russell'
    # Unresolvable: the stat-row name passes through unchanged.
    assert players.resolve_name('NOBODY', '99', by_uni, by_initial) == 'NOBODY'
    assert players.resolve_name('', '99', by_uni, by_initial) is None


def test_roster_name_index_drops_ambiguous_jerseys():
    data = load_fixture()
    data = json.loads(json.dumps(data))
    roster = data['Stats']['HomeTeam']['Players']
    # Two players wearing the same number: the jersey matches nobody.
    roster.append({'Team': 'HomeTeam', 'FirstName': 'Duo', 'LastName': 'One',
                   'UniformNumber': '1', 'PersonId': ''})
    roster.append({'Team': 'HomeTeam', 'FirstName': 'Duo', 'LastName': 'Two',
                   'UniformNumber': '1', 'PersonId': ''})
    by_uni, _by_initial = players.roster_name_index(data, 'HomeTeam')
    assert '1' not in by_uni


def test_player_rows_from_archive(tmp_path):
    from test_wsoc_logs import make_archive, MANIFEST
    make_archive(tmp_path)
    records = list(logs.iter_game_records('2026-27', 'I', data_dir=tmp_path,
                                          manifest=MANIFEST))
    # The dated in-season livestats file plus the unparsed schedule entry.
    assert len(records) == 2
    rows = []
    for rec in records:
        rows.extend(players.player_rows_from_record(rec))
    # Only the livestats game yields player rows (19 home players).
    assert len(rows) == 19
    assert all(r['source_file'].endswith('8511.json') for r in rows)


def test_output_name():
    assert players.output_name('2026-27', 'I') == 'wsocplayerlogs27_i.csv'
    assert players.output_name('2025-26', 'III') == 'wsocplayerlogs26_iii.csv'


def test_write_player_logs_roundtrip(tmp_path):
    rows = players.player_rows_from_record(make_record(load_fixture()))
    out = tmp_path / 'players.csv'
    assert players.write_player_logs(rows, out) == out
    with open(out, newline='') as f:
        assert f.readline().strip() == ','.join(players.FIELDS)
        assert sum(1 for _ in f) == len(rows)
