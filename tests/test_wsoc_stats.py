"""Offline tests for wsoc.stats (derived season statistics)."""
import json
from pathlib import Path

from wsoc import events as wsoc_events
from wsoc import logs, players, stats

FIXTURE = Path(__file__).parent / 'fixtures' / 'wsoc_livestats_amcc_8511.json'


def load_fixture():
    return json.loads(FIXTURE.read_text())


def fixture_rows():
    """Team, player and event rows for the fixture game (archive team =
    A&M-Corpus Christi, the home side)."""
    data = load_fixture()
    rec = {
        'season': '2026-27', 'ncaa_id': 26172, 'team': 'A&M-Corpus Christi',
        'date': '2026-08-12', 'game_id': '8511',
        'source_file': '2026-27/26172-am-cc/8511.json',
        'data': data, 'parsed': logs.parse_game_json(data), 'side': 'home',
        'opponent_ncaa_id': 468,
    }
    return (logs.team_row_from_record(rec),
            players.player_rows_from_record(rec),
            wsoc_events.event_rows_from_record(rec))


def test_goal_minute_and_bin():
    assert stats.goal_minute(1, 427) == 8
    assert stats.goal_minute(1, 1192) == 20
    assert stats.goal_minute(2, 3622) == 61          # (3622-2700)//60 + 46
    assert stats.goal_minute(1, 2760) == 45          # stoppage clamps
    assert stats.goal_minute(3, 240) > 90            # OT
    assert stats.goal_minute(None, 100) is None
    assert stats.goal_bin(8) == '1-15'
    assert stats.goal_bin(15) == '1-15'
    assert stats.goal_bin(16) == '16-30'
    assert stats.goal_bin(90) == '76-90'
    assert stats.goal_bin(91) == 'OT'
    assert stats.goal_bin(None) == 'unknown'


def test_goal_timing_dedupes_archive_copies():
    _team, _players, event_rows = fixture_rows()
    # Both schools archive the match: identical event lists, two game ids.
    away_copy = [{**r, 'game_id': '9001', 'ncaa_id': '468',
                  'home_away': 'Away'} for r in event_rows]
    timing = stats.goal_timing(event_rows + away_copy)
    by_bin = {t['bin']: t for t in timing}
    assert sum(t['goals'] for t in timing) == 4       # each real goal once
    assert by_bin['1-15']['goals'] == 1              # 427s, period 1
    assert by_bin['16-30']['goals'] == 1             # 1192s
    assert by_bin['31-45']['goals'] == 1             # 2133s
    assert by_bin['61-75']['goals'] == 1             # 3622s, period 2
    assert by_bin['1-15']['share'] == 0.25


def test_player_stats_gk_double_counting():
    _team, player_rows, _events = fixture_rows()
    rows = stats.player_stats(player_rows)
    assert len(rows) == 18            # 19 rows, but the GK appears twice
    gk = next(r for r in rows if r['name'] == 'Jessie Spurrell')
    assert gk['games'] == 1 and gk['starts'] == 1 and gk['gk_games'] == 1
    assert gk['minutes'] == 90        # starter row only, not double-counted
    assert gk['ga'] == 2 and gk['saves'] == 4 and gk['sf'] == 12
    assert gk['sv_pct'] == 0.333            # rounded to 3 decimals
    assert gk['ga90'] == 2.0
    # The first substitute off the bench played 44 minutes (fixture).
    sub = next(r for r in rows if r['minutes'] == 44 and r['sub_apps'] == 1)
    assert sub['sub_apps'] == 1


def test_team_stats_first_goal_splits():
    team_row, _players, event_rows = fixture_rows()
    fg = stats.first_goal_by_game(event_rows)
    assert fg[(str(26172), '8511')] == {'scoreless': False,
                                        'team_scored_first': False}
    rows = stats.team_stats([team_row], fg)
    assert len(rows) == 1
    t = rows[0]
    assert t['games'] == 1 and t['draws'] == 1
    assert t['goals_for'] == 2 and t['goals_against'] == 2
    assert t['conceded_first'] == 1 and t['conceded_first_wins'] == 0
    assert t['conceded_first_win_pct'] == 0.0
    assert t['scored_first'] == 0 and t['scored_first_win_pct'] is None
    assert t['shot_acc'] == 0.692
    assert t['scoring_eff'] == 0.222
    assert t['save_pct'] == 0.333


def test_team_stats_scoreless_game():
    team_row, _players, event_rows = fixture_rows()
    for r in event_rows:
        if r['event_type'] == 'GOAL':
            r['event_type'] = 'SHOT'    # no goals at all
    fg = stats.first_goal_by_game(event_rows)
    assert fg[(str(26172), '8511')]['scoreless'] is True
    t = stats.team_stats([team_row], fg)[0]
    assert t['scoreless_games'] == 1


def test_build_stats_headline():
    team_row, player_rows, event_rows = fixture_rows()
    _p, _t, timing, headline = stats.build_stats([team_row], player_rows,
                                                 event_rows)
    assert headline['games'] == 1 and headline['goals'] == 4
    assert headline['goals_per_team_game'] == 2.0   # 2 goals for, 1 team-game
    assert headline['ot_games'] == 0
    assert headline['conceded_first'] == 1
    assert headline['conceded_first_win_pct'] == 0.0
    assert headline['peak_bin'] in ('1-15', '16-30', '31-45', '61-75')


def test_output_name():
    assert stats.output_name('playerstats', '2026-27', 'I') \
        == 'wsocplayerstats27_i.csv'
    assert stats.output_name('teamstats', '2026-27', 'II') \
        == 'wsocteamstats27_ii.csv'
    assert stats.output_name('goaltiming', '2026-27', 'III') \
        == 'wsocgoaltiming27_iii.csv'
