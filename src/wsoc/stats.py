"""Derived season statistics from the wsoc game-log CSVs.

Reads the three tables `wsoc logs --all` writes — the team log, the
player log and the event table — and produces per-season aggregates:

- player stats: one row per player with apps, minutes, totals and
  per-90 rates, plus goalkeeper save percentage and GA/90;
- team stats: one row per team with record, shot accuracy, scoring
  efficiency, penalty conversion, save percentage, overtime games and
  first-goal splits (scoring first vs conceding first);
- goal timing: goals per 15-minute bin of regulation plus an OT
  bucket, deduplicated across archive copies of the same match (both
  schools serve their own livestats copy under their own game id).

Counts are team-games — each school's own archive file — matching the
matchstats convention the team log uses. First-goal splits are
per-perspective (each team's view of its own game). Nothing here
touches the network or the JSON archive; the CSVs are the input.
"""

import csv
from collections import OrderedDict, defaultdict
from pathlib import Path

from wsoc.logs import num

PLAYER_STATS_FIELDS = ['ncaa_id', 'team', 'name', 'games', 'starts',
                       'sub_apps', 'minutes', 'goals', 'assists', 'points',
                       'shots', 'sog', 'fouls', 'yc', 'rc', 'g90', 'a90',
                       'pts90', 'sh90', 'sog90', 'gk_games', 'ga', 'saves',
                       'sf', 'sv_pct', 'ga90']

TEAM_STATS_FIELDS = ['ncaa_id', 'team', 'games', 'wins', 'losses', 'draws',
                     'goals_for', 'goals_against', 'sh_att', 'so_g',
                     'shot_acc', 'scoring_eff', 'pk', 'pk_att', 'pk_pct',
                     'ot_games', 'scored_first', 'scored_first_wins',
                     'scored_first_win_pct', 'conceded_first',
                     'conceded_first_wins', 'conceded_first_win_pct',
                     'scoreless_games', 'saves', 'shots_faced', 'save_pct']

TIMING_FIELDS = ['bin', 'goals', 'share']

_BIN_BOUNDS = (15, 30, 45, 60, 75, 90)
_BIN_LABELS = tuple(f"{hi - 14}-{hi}" for hi in _BIN_BOUNDS) + ('OT', 'unknown')


# ------------------------------------------------------------ goal timing

def goal_minute(period, clock_seconds, period_minutes=45):
    """Approximate minute of an event (1-90; above 90 means OT).

    Feeds count the clock up within each period; stoppage time clamps
    into the period's final minute. None when either field is missing.
    """
    p, secs = num(period), num(clock_seconds)
    if p is None or secs is None or p < 1:
        return None
    if p > 2:
        return 90 + max(1, min(secs // 60 + 1, period_minutes))
    # The clock counts up across the whole game (0-2700 half one,
    # 2700-5400 half two); a per-period clock falls back to minute one.
    secs_in_period = max(0, secs - (p - 1) * period_minutes * 60)
    within = min(secs_in_period // 60 + 1, period_minutes)
    return (p - 1) * period_minutes + within


def goal_bin(minute):
    """'1-15' ... '76-90', 'OT', or 'unknown' for one event minute."""
    if minute is None:
        return 'unknown'
    if minute > 90:
        return 'OT'
    for hi in _BIN_BOUNDS:
        if minute <= hi:
            return f"{hi - 14}-{hi}"
    return 'OT'


def goal_timing(event_rows):
    """One row per 15-minute bin: goals and share, match copies deduped.

    Both schools archive the same match under their own game id with
    identical event lists, but archive-perspective columns (opponent,
    home_away) differ per copy — so the dedupe key uses only
    match-intrinsic fields: (date, event_team, player, period, clock,
    score). Each real goal counts once.
    """
    counts = OrderedDict((label, 0) for label in _BIN_LABELS)
    seen = set()
    for r in event_rows:
        if r.get('event_type') != 'GOAL':
            continue
        key = (r.get('date'), r.get('event_team'), r.get('player_name'),
               r.get('period'), r.get('clock_seconds'),
               r.get('score_home'), r.get('score_visiting'))
        if key in seen:
            continue
        seen.add(key)
        minute = goal_minute(r.get('period'), r.get('clock_seconds'))
        counts[goal_bin(minute)] += 1
    total = sum(counts.values())
    return [{'bin': label, 'goals': n,
             'share': round(n / total, 4) if total else None}
            for label, n in counts.items()]


# ----------------------------------------------------------- first goal

def first_goal_by_game(event_rows):
    """{(ncaa_id, game_id): {'scoreless', 'team_scored_first'}} per
    archive file — each team's own perspective on its own game."""
    games = defaultdict(list)
    for r in event_rows:
        # Keys are stringified: in-memory rows carry ints, CSV rows strings.
        games[(str(r.get('ncaa_id')), str(r.get('game_id')))].append(r)
    out = {}
    for key, rows in games.items():
        rows.sort(key=lambda r: num(r.get('seq')) or 0)
        home_away = rows[0].get('home_away')
        team_side = {'Home': 'home', 'Away': 'visitor'}.get(home_away)
        first = next((r for r in rows if r.get('event_type') == 'GOAL'), None)
        if first is None:
            out[key] = {'scoreless': True, 'team_scored_first': None}
        elif team_side is None:
            out[key] = {'scoreless': False, 'team_scored_first': None}
        else:
            out[key] = {'scoreless': False,
                        'team_scored_first': first.get('side') == team_side}
    return out


# ---------------------------------------------------------- player stats

def _per90(stat, minutes):
    if not minutes:
        return None
    return round((stat or 0) * 90 / minutes, 2)


def _ratio(numerator, denominator):
    if not denominator:
        return None
    return round(numerator / denominator, 3)


def player_stats(player_rows):
    """One aggregate row per (team, player) over the season.

    A goalkeeper appears in both a Starters/Substitutes row and a
    Goalkeepers row for the same game, so: games/starts/sub_apps count
    distinct game ids; minutes and field stats sum only
    Starters/Substitutes rows; ga/saves/sf sum only Goalkeepers rows.
    """
    acc = {}
    for r in player_rows:
        key = (r.get('ncaa_id'), r.get('team'), r.get('name'))
        a = acc.setdefault(key, {'game_ids': set(), 'start_ids': set(),
                                 'sub_ids': set(), 'gk_ids': set(),
                                 'minutes': 0, 'goals': 0, 'assists': 0,
                                 'shots': 0, 'sog': 0, 'fouls': 0, 'yc': 0,
                                 'rc': 0, 'ga': 0, 'saves': 0, 'sf': 0})
        game_id = r.get('game_id')
        if game_id:
            a['game_ids'].add(game_id)
        group = r.get('group')
        if group == 'Goalkeepers':
            if game_id:
                a['gk_ids'].add(game_id)
            a['ga'] += num(r.get('ga')) or 0
            a['saves'] += num(r.get('saves')) or 0
            a['sf'] += num(r.get('sf')) or 0
            continue
        if group == 'Starters' and game_id:
            a['start_ids'].add(game_id)
        elif group == 'Substitutes' and game_id:
            a['sub_ids'].add(game_id)
        a['minutes'] += num(r.get('minutes')) or 0
        for field in ('goals', 'assists', 'shots', 'sog', 'fouls',
                      'yc', 'rc'):
            a[field] += num(r.get(field)) or 0

    rows = []
    for (ncaa_id, team, name), a in acc.items():
        rows.append({
            'ncaa_id': ncaa_id, 'team': team, 'name': name,
            'games': len(a['game_ids']), 'starts': len(a['start_ids']),
            'sub_apps': len(a['sub_ids']), 'minutes': a['minutes'],
            'goals': a['goals'], 'assists': a['assists'],
            'points': 2 * a['goals'] + a['assists'],
            'shots': a['shots'], 'sog': a['sog'], 'fouls': a['fouls'],
            'yc': a['yc'], 'rc': a['rc'],
            'g90': _per90(a['goals'], a['minutes']),
            'a90': _per90(a['assists'], a['minutes']),
            'pts90': _per90(2 * a['goals'] + a['assists'], a['minutes']),
            'sh90': _per90(a['shots'], a['minutes']),
            'sog90': _per90(a['sog'], a['minutes']),
            'gk_games': len(a['gk_ids']), 'ga': a['ga'],
            'saves': a['saves'], 'sf': a['sf'],
            'sv_pct': _ratio(a['saves'], a['sf']),
            'ga90': _per90(a['ga'], a['minutes']),
        })
    rows.sort(key=lambda r: (str(r['team']).lower(), -(r['minutes'] or 0)))
    return rows


# ------------------------------------------------------------ team stats

def team_stats(team_rows, first_goals):
    """One aggregate row per team over the season (team-games: each
    school's own archive file)."""
    acc = defaultdict(lambda: defaultdict(int))
    for r in team_rows:
        a = acc[r.get('ncaa_id')]
        a['team'] = r.get('team')
        a['games'] += 1
        outcome = r.get('outcome')
        if outcome == 'W':
            a['wins'] += 1
        elif outcome == 'L':
            a['losses'] += 1
        elif outcome == 'Draw':
            a['draws'] += 1
        a['goals_for'] += num(r.get('team_score')) or 0
        a['goals_against'] += num(r.get('opponent_score')) or 0
        for field in ('sh_att', 'so_g', 'pk', 'pk_att', 'saves',
                      'shots_faced'):
            a[field] += num(r.get(field)) or 0
        if r.get('overtime') == 'OT':
            a['ot_games'] += 1
        fg = first_goals.get((str(r.get('ncaa_id')), str(r.get('game_id'))))
        if fg is None:
            continue
        if fg['scoreless']:
            a['scoreless_games'] += 1
        elif fg['team_scored_first'] is None:
            continue
        elif fg['team_scored_first']:
            a['scored_first'] += 1
            a['scored_first_wins'] += outcome == 'W'
        else:
            a['conceded_first'] += 1
            a['conceded_first_wins'] += outcome == 'W'

    rows = []
    for ncaa_id, a in acc.items():
        rows.append({
            'ncaa_id': ncaa_id, 'team': a['team'], 'games': a['games'],
            'wins': a['wins'], 'losses': a['losses'], 'draws': a['draws'],
            'goals_for': a['goals_for'], 'goals_against': a['goals_against'],
            'sh_att': a['sh_att'], 'so_g': a['so_g'],
            'shot_acc': _ratio(a['so_g'], a['sh_att']),
            'scoring_eff': _ratio(a['goals_for'], a['so_g']),
            'pk': a['pk'], 'pk_att': a['pk_att'],
            'pk_pct': _ratio(a['pk'], a['pk_att']),
            'ot_games': a['ot_games'],
            'scored_first': a['scored_first'],
            'scored_first_wins': a['scored_first_wins'],
            'scored_first_win_pct': _ratio(a['scored_first_wins'],
                                           a['scored_first']),
            'conceded_first': a['conceded_first'],
            'conceded_first_wins': a['conceded_first_wins'],
            'conceded_first_win_pct': _ratio(a['conceded_first_wins'],
                                             a['conceded_first']),
            'scoreless_games': a['scoreless_games'],
            'saves': a['saves'], 'shots_faced': a['shots_faced'],
            'save_pct': _ratio(a['saves'], a['shots_faced']),
        })
    rows.sort(key=lambda r: str(r['team']).lower())
    return rows


# ------------------------------------------------------------- assembling

def build_stats(team_rows, player_rows, event_rows):
    """(player_stats, team_stats, timing_rows, headline) from the three
    game-log tables. headline carries league-wide numbers for the CLI
    summary."""
    fg = first_goal_by_game(event_rows)
    players = player_stats(player_rows)
    teams = team_stats(team_rows, fg)
    timing = goal_timing(event_rows)

    goals = sum(t['goals'] for t in timing)
    games = sum(t['games'] for t in teams)
    goals_for = sum(t['goals_for'] for t in teams)
    scored_first = sum(t['scored_first'] for t in teams)
    conceded_first = sum(t['conceded_first'] for t in teams)
    pk = sum(t['pk'] for t in teams)
    pk_att = sum(t['pk_att'] for t in teams)
    headline = {
        'games': games,
        'goals': goals,
        'goals_per_team_game': round(goals_for / games, 2) if games else None,
        'ot_games': sum(t['ot_games'] for t in teams),
        'pk_pct': _ratio(pk, pk_att),
        'scored_first': scored_first,
        'scored_first_win_pct': _ratio(
            sum(t['scored_first_wins'] for t in teams), scored_first),
        'conceded_first': conceded_first,
        'conceded_first_win_pct': _ratio(
            sum(t['conceded_first_wins'] for t in teams), conceded_first),
        'scoreless_games': sum(t['scoreless_games'] for t in teams),
        'peak_bin': max(timing, key=lambda t: t['goals'])['bin'] if goals else None,
    }
    return players, teams, timing, headline


def read_log_csv(path):
    """Rows from one of the game-log CSVs, as dicts of strings."""
    with open(path, newline='') as f:
        return list(csv.DictReader(f))


def output_name(table, season, division):
    """Default output filename: wsoc{table}{YY}_{i|ii|iii}.csv, where
    table is 'playerstats' | 'teamstats' | 'goaltiming'."""
    from wsoc.logs import DIVISION_KEYS, season_year
    return f"wsoc{table}{season_year(season)}_{DIVISION_KEYS[division]}.csv"


def write_stats_csv(rows, path, fields):
    """Write a stats table as CSV; returns the path."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction='raise')
        writer.writeheader()
        writer.writerows(rows)
    return path
