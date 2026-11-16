"""Offline tests for wsoc.events (play-by-play event table)."""
import json
from pathlib import Path

from wsoc import events, logs

FIXTURE = Path(__file__).parent / 'fixtures' / 'wsoc_livestats_amcc_8511.json'


def load_fixture():
    return json.loads(FIXTURE.read_text())


def make_record(data, side='home'):
    return {
        'season': '2026-27', 'ncaa_id': 26172, 'team': 'A&M-Corpus Christi',
        'date': '2026-08-12', 'game_id': '8511',
        'source_file': '2026-27/26172-am-cc/8511.json',
        'data': data, 'parsed': logs.parse_game_json(data), 'side': side,
        # iter_game_records leaves the opponent unmatched when the side
        # cannot be resolved.
        'opponent_ncaa_id': 468 if side else None,
    }


def test_event_rows_fixture():
    rows = events.event_rows_from_record(make_record(load_fixture()))
    assert len(rows) == 98
    assert [r['seq'] for r in rows] == list(range(1, 99))
    first = rows[0]
    assert first['season'] == '2026-27'
    assert first['team'] == 'A&M-Corpus Christi'
    assert first['game_id'] == '8511'
    assert first['opponent'] == 'Tarleton St.'
    assert first['home_away'] == 'Home'
    # The feed's stat blocks are Home/VisitingTeam-keyed; rows are home/
    # visitor-labeled with the acting team's name.
    assert first['side'] == 'home'
    assert first['event_team'] == 'A&M-Corpus Christi'
    assert first['event_type'] == 'GOALIE'
    assert first['player_name'] == 'Jessie Spurrell'
    assert first['player_uni'] == '1'
    assert first['score_home'] is None and first['score_visiting'] is None


def test_event_rows_goal_and_assist():
    rows = events.event_rows_from_record(make_record(load_fixture()))
    goals = [r for r in rows if r['event_type'] == 'GOAL']
    assert len(goals) == 4
    # The final goal carries the game's final running score, 2-2.
    last_goal = goals[-1]
    assert last_goal['score_home'] == 2 and last_goal['score_visiting'] == 2
    assert last_goal['period'] is not None and last_goal['clock_seconds'] >= 0
    # The first goal was the visitor's: side flips, running score carried.
    first_goal = goals[0]
    assert first_goal['side'] == 'visitor'
    assert first_goal['event_team'] == 'Tarleton St.'
    assert first_goal['score_home'] == 0 and first_goal['score_visiting'] == 1
    # An assist (or involved keeper) populates involved_players.
    involved = [r for r in goals if r['involved_players']]
    assert involved, 'fixture should have at least one goal with an assist'


def test_event_rows_skip_unparsed():
    data = load_fixture()
    assert events.event_rows_from_record(
        {**make_record(data), 'parsed': None}) == []


def test_event_rows_side_unknown_keeps_archive_context_blank():
    rec = make_record(load_fixture(), side=None)
    rows = events.event_rows_from_record(rec)
    assert rows
    assert all(r['home_away'] == '' for r in rows)
    assert all(r['opponent'] is None for r in rows)
    assert all(r['opponent_ncaa_id'] is None for r in rows)
    # Acting sides are still known from the feed itself.
    assert {r['side'] for r in rows} == {'home', 'visitor'}
    assert {r['event_team'] for r in rows} == {'A&M-Corpus Christi',
                                                'Tarleton St.'}


def test_event_rows_null_player():
    data = load_fixture()
    rows = events.event_rows_from_record(make_record(data))
    # The fixture's offside plays carry Player: null.
    offside = next(r for r in rows if r['event_type'] == 'OFFSIDE'
                   and r['player_name'] is None)
    assert offside['player_uni'] is None


def test_output_name():
    assert events.output_name('2026-27', 'II') == 'wsocevents27_ii.csv'


def test_write_event_logs_roundtrip(tmp_path):
    rows = events.event_rows_from_record(make_record(load_fixture()))
    out = tmp_path / 'events.csv'
    assert events.write_event_logs(rows, out) == out
    with open(out, newline='') as f:
        assert f.readline().strip() == ','.join(events.FIELDS)
        assert sum(1 for _ in f) == len(rows)
