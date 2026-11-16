"""Internal-consistency validation over the wsoc game JSON archive.

The livestats feed is redundant by design — the same fact is recorded in
the Totals block, the per-player rows, the period scores and the
play-by-play — so each game can check itself. For every game the logs
pass yields a record, this module compares:

- totals_vs_players: Totals.Values against the sum of the
  Starters+Substitutes rows (goals, shots, fouls, red/yellow cards),
  skipped when any player row lacks the field;
- score_vs_periods: each side's final Score against its PeriodScores sum;
- score_vs_final_play: each side's final Score against the last running
  score in the play-by-play;
- goals_allowed_vs_opponent: each side's Totals.Values.GoalsAllowed
  against the opponent's Totals.Values.Goals.

Only mismatches are emitted (a clean game yields no rows), so the CSV is
a worklist of glitched feeds, not a log of every game. Game.PostgameRecord
would be a fifth check but is never populated in the wild (CurrentRecord
alone is), so it is not compared.
"""

import csv
from pathlib import Path

from wsoc.logs import num

FIELDS = ['game_id', 'ncaa_id', 'date', 'side', 'check', 'expected', 'actual']

_SIDE_LABELS = {'HomeTeam': 'home', 'VisitingTeam': 'visitor'}
_PLAYER_SUM_CHECKS = (('Goals', 'totals_vs_players_goals'),
                      ('Shots', 'totals_vs_players_shots'),
                      ('Fouls', 'totals_vs_players_fouls'),
                      ('RedCard', 'totals_vs_players_red_cards'),
                      ('YellowCard', 'totals_vs_players_yellow_cards'))


def validation_rows_from_record(rec):
    """Consistency-mismatch rows for one iter_game_records record."""
    parsed = rec.get('parsed')
    if not parsed:
        return []
    data = rec.get('data') or {}
    game = data.get('Game') or {}
    stats = data.get('Stats') or {}
    plays = data.get('Plays')
    mismatches = []

    def flag(side, check, expected, actual):
        mismatches.append({'game_id': rec['game_id'], 'ncaa_id': rec['ncaa_id'],
                           'date': rec['date'], 'side': side, 'check': check,
                           'expected': expected, 'actual': actual})

    for side_key in ('HomeTeam', 'VisitingTeam'):
        label = _SIDE_LABELS[side_key]
        block = stats.get(side_key) or {}
        totals = (block.get('Totals') or {}).get('Values') or {}

        # Totals vs the sum of the field-player stat rows.
        player_values = [v for group in ('Starters', 'Substitutes')
                         for v in (((block.get('PlayerGroups') or {})
                                    .get(group) or {}).get('Values') or [])]
        for key, check in _PLAYER_SUM_CHECKS:
            total = num(totals.get(key))
            values = [num(p.get(key)) for p in player_values]
            if total is None or not values or any(v is None for v in values):
                continue
            if sum(values) != total:
                flag(label, check, total, sum(values))

        # Final score vs the sum of the period scores.
        info = game.get(side_key) or {}
        score = num(info.get('Score'))
        periods = [num(s) for s in (info.get('PeriodScores') or [])]
        if score is not None and periods and all(p is not None for p in periods):
            if sum(periods) != score:
                flag(label, 'score_vs_periods', score, sum(periods))

        # Goals allowed vs the opponent's goals.
        other_key = 'VisitingTeam' if side_key == 'HomeTeam' else 'HomeTeam'
        other_values = ((stats.get(other_key) or {}).get('Totals')
                        or {}).get('Values') or {}
        goals_allowed = num(totals.get('GoalsAllowed'))
        other_goals = num(other_values.get('Goals'))
        if (goals_allowed is not None and other_goals is not None
                and goals_allowed != other_goals):
            flag(label, 'goals_allowed_vs_opponent', other_goals, goals_allowed)

    # Both final scores vs the last running score in the play-by-play.
    if isinstance(plays, list):
        last_score = None
        for play in reversed(plays):
            if isinstance(play, dict) and isinstance(play.get('Score'), dict):
                last_score = play['Score']
                break
        if last_score is not None:
            for side_key in ('HomeTeam', 'VisitingTeam'):
                score = num((game.get(side_key) or {}).get('Score'))
                from_pbp = num(last_score.get(side_key))
                if score is not None and from_pbp is not None and score != from_pbp:
                    flag(_SIDE_LABELS[side_key], 'score_vs_final_play',
                         from_pbp, score)

    return mismatches


def output_name(season, division):
    """Default output filename: wsocvalidation{YY}_{i|ii|iii}.csv."""
    from wsoc.logs import DIVISION_KEYS, season_year
    return f"wsocvalidation{season_year(season)}_{DIVISION_KEYS[division]}.csv"


def write_validation_rows(rows, path):
    """Write the mismatch rows as CSV (header-only when all is clean)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction='raise')
        writer.writeheader()
        writer.writerows(rows)
    return path
