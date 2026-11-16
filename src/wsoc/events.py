"""Play-by-play event table from the wsoc game JSON archive.

One row per Plays entry: every typed event (GOAL, SHOT, HDR, FOUL,
CORNER, OFFSIDE, SUB, PENSHOT, YC, RC, SHOOTOUT, PRD/END-PRD, GOALIE,
FOR, CMT) with its period, clock seconds, the acting side and player,
any involved players (e.g. the assister or the saving goalkeeper), and
the running score on scoring plays. This is the layer that makes goal
timing, substitution patterns, penalty attempts and momentum analysis
possible — none of which the team game log can carry.

Both sides' events are included; `ncaa_id`/`team` identify the archive
team whose file the events came from, and `side`/`event_team` identify
the acting side within the game. When both schools archive the same
match (each serves its own livestats copy under its own game id), the
events appear once per archive file — downstream dedupe by
(date, event_team, opponent).

Games that are not livestats payloads yield no rows; side-unknown games
still yield rows (the acting side is always known from the feed), with
the archive-team context columns blank.
"""

import csv
from pathlib import Path

FIELDS = ['season', 'ncaa_id', 'team', 'game_id', 'date', 'opponent',
          'opponent_ncaa_id', 'home_away', 'side', 'event_team', 'seq',
          'period', 'clock_seconds', 'event_type', 'player_name',
          'player_uni', 'involved_players', 'score_home',
          'score_visiting', 'source_file']

_SIDE_OF_KEY = {'HomeTeam': 'home', 'VisitingTeam': 'visitor'}


def _full_name(person):
    """'First Last' from a play's player block, tolerating missing halves."""
    if not isinstance(person, dict):
        return None
    name = ' '.join(part for part in
                    ((person.get('FirstName') or '').strip(),
                     (person.get('LastName') or '').strip()) if part)
    return name or None


def event_rows_from_record(rec):
    """Event rows for one iter_game_records record."""
    parsed = rec.get('parsed')
    if not parsed:
        return []
    data = rec.get('data') or {}
    side = rec.get('side')           # archive team's side, may be None
    opp_key = ('visitor' if side == 'home' else 'home') if side else None
    opponent = ((parsed.get(opp_key) or {}).get('name') or None) if opp_key else None

    rows = []
    for seq, play in enumerate(data.get('Plays') or [], start=1):
        if not isinstance(play, dict):
            continue
        player = play.get('Player') or {}
        side_key = play.get('Team') or player.get('Team')
        event_side = _SIDE_OF_KEY.get(side_key)
        score = play.get('Score') or {}
        involved = '; '.join(name for name in
                             (_full_name(p) for p in (play.get('InvolvedPlayers') or []))
                             if name) or None
        rows.append({
            'season': rec['season'],
            'ncaa_id': rec['ncaa_id'],
            'team': rec['team'],
            'game_id': rec['game_id'],
            'date': rec['date'],
            'opponent': opponent,
            'opponent_ncaa_id': rec.get('opponent_ncaa_id'),
            'home_away': 'Home' if side == 'home' else ('Away' if side else ''),
            'side': event_side,
            'event_team': ((parsed.get(event_side) or {}).get('name') or None)
                          if event_side else None,
            'seq': seq,
            'period': play.get('Period'),
            'clock_seconds': play.get('ClockSeconds'),
            'event_type': play.get('Type') or None,
            'player_name': _full_name(player),
            'player_uni': (str(player.get('UniformNumber') or '').strip()
                            or None) if isinstance(player, dict) else None,
            'involved_players': involved,
            'score_home': score.get('HomeTeam'),
            'score_visiting': score.get('VisitingTeam'),
            'source_file': rec['source_file'],
        })
    return rows


def output_name(season, division):
    """Default output filename: wsocevents{YY}_{i|ii|iii}.csv."""
    from wsoc.logs import DIVISION_KEYS, season_year
    return f"wsocevents{season_year(season)}_{DIVISION_KEYS[division]}.csv"


def write_event_logs(rows, path):
    """Write the event rows as CSV; returns the path."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction='raise')
        writer.writeheader()
        writer.writerows(rows)
    return path
