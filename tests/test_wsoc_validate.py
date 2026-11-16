"""Offline tests for wsoc.validate (game JSON consistency checks)."""
import json
from pathlib import Path

from wsoc import logs, validate

FIXTURE = Path(__file__).parent / 'fixtures' / 'wsoc_livestats_amcc_8511.json'


def load_fixture():
    return json.loads(FIXTURE.read_text())


def make_record(data, side='home'):
    return {
        'season': '2026-27', 'ncaa_id': 26172, 'team': 'A&M-Corpus Christi',
        'date': '2026-08-12', 'game_id': '8511',
        'source_file': '2026-27/26172-am-cc/8511.json',
        'data': data, 'parsed': logs.parse_game_json(data), 'side': side,
        'opponent_ncaa_id': 468,
    }


def test_consistent_game_has_no_mismatches():
    assert validate.validation_rows_from_record(make_record(load_fixture())) == []


def test_totals_vs_players_mismatch():
    data = load_fixture()
    # One starter goal vanishes from the totals block (2 -> 1). This also
    # breaks the visitors' goals-allowed cross-check — both are flagged.
    data['Stats']['HomeTeam']['Totals']['Values']['Goals'] = '1'
    rows = validate.validation_rows_from_record(make_record(data))
    checks = {(r['side'], r['check']) for r in rows}
    assert ('home', 'totals_vs_players_goals') in checks
    r = next(r for r in rows if r['check'] == 'totals_vs_players_goals')
    assert r['expected'] == 1 and r['actual'] == 2
    assert ('visitor', 'goals_allowed_vs_opponent') in checks


def test_score_vs_periods_mismatch():
    data = load_fixture()
    data['Game']['HomeTeam']['PeriodScores'] = [1, 1]      # sums to 2 ...
    data['Game']['HomeTeam']['Score'] = 3                 # ... but says 3
    rows = validate.validation_rows_from_record(make_record(data))
    checks = {r['check'] for r in rows}
    assert 'score_vs_periods' in checks
    r = next(r for r in rows if r['check'] == 'score_vs_periods')
    assert r['expected'] == 3 and r['actual'] == 2


def test_goals_allowed_vs_opponent_mismatch():
    data = load_fixture()
    data['Stats']['HomeTeam']['Totals']['Values']['GoalsAllowed'] = '5'
    rows = validate.validation_rows_from_record(make_record(data))
    r = next(r for r in rows if r['check'] == 'goals_allowed_vs_opponent')
    assert r['side'] == 'home'
    assert r['expected'] == 2 and r['actual'] == 5


def test_score_vs_final_play_mismatch():
    data = load_fixture()
    data['Game']['HomeTeam']['Score'] = 3
    rows = validate.validation_rows_from_record(make_record(data))
    checks = {r['check'] for r in rows}
    assert 'score_vs_final_play' in checks


def test_checks_skipped_when_player_rows_incomplete():
    data = load_fixture()
    # A player row without a parseable stat makes the sum check skip,
    # rather than flag a false mismatch.
    data['Stats']['HomeTeam']['PlayerGroups']['Substitutes']['Values'][0][
        'Goals'] = None
    data['Stats']['HomeTeam']['Totals']['Values']['Goals'] = '9'
    rows = validate.validation_rows_from_record(make_record(data))
    assert all(r['check'] != 'totals_vs_players_goals' for r in rows)


def test_unparsed_game_yields_no_rows():
    rec = make_record(load_fixture())
    rec['parsed'] = None
    assert validate.validation_rows_from_record(rec) == []


def test_output_name_and_write(tmp_path):
    assert validate.output_name('2026-27', 'I') == 'wsocvalidation27_i.csv'
    out = tmp_path / 'validation.csv'
    assert validate.write_validation_rows([], out) == out
    # Header-only when everything is clean.
    with open(out, newline='') as f:
        assert f.readline().strip() == ','.join(validate.FIELDS)
        assert f.read() == ''
