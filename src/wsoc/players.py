"""Per-player game logs from the wsoc game JSON archive.

One row per player per game for the archive team's side, built from
Stats.<Team>.PlayerGroups.{Starters,Substitutes,Goalkeepers}.Values —
the per-player block the livestats feed carries but the team game log
never reads: minutes, goals, assists, shots/shots-on-goal, fouls, cards,
and per-goalkeeper goals allowed / saves / shots faced. A goalkeeper who
also appears in Starters/Substitutes gets a row per group (the group
column disambiguates), so the GK stat line is never lost.

Stat rows arrive as 'F. LAST' plus jersey number; the feed's
Stats.<Team>.Players list carries full names. Rows are matched to full
names by jersey (when unique on the game roster) or by first initial +
surname — never guessed: unresolved rows keep the feed's stat-row name.
"""

import csv
import re
from pathlib import Path

from wsoc.logs import num

FIELDS = ['season', 'ncaa_id', 'team', 'game_id', 'date', 'opponent',
          'opponent_ncaa_id', 'home_away', 'group', 'position', 'uni',
          'name', 'minutes', 'goals', 'assists', 'shots', 'sog', 'fouls',
          'yc', 'rc', 'ga', 'saves', 'sf', 'source_file']

GROUP_ORDER = ('Starters', 'Substitutes', 'Goalkeepers')

_STAT_NAME_RE = re.compile(r"^([A-Z])[.\s]*\s*([A-Z][A-Z'\- ]*)$")


def _full_name(first, last):
    """'First Last', tolerating a missing half."""
    return ' '.join(part for part in ((first or '').strip(), (last or '').strip())
                    if part)


def roster_name_index(data, side_key):
    """(by_uni, by_initial) full-name indexes over Stats.<Side>.Players.

    Only unambiguous keys are kept: a jersey shared by two players, or an
    initial+surname pair claimed by two players, matches nobody rather
    than the wrong player.
    """
    players = (((data or {}).get('Stats') or {}).get(side_key) or {}
               ).get('Players') or []
    uni_names, uni_counts = {}, {}
    initial_names, initial_counts = {}, {}
    for p in players:
        name = _full_name(p.get('FirstName'), p.get('LastName'))
        if not name:
            continue
        uni = str(p.get('UniformNumber') or '').strip()
        last = (p.get('LastName') or '').strip().upper()
        first = (p.get('FirstName') or '').strip().upper()
        if uni:
            uni_counts[uni] = uni_counts.get(uni, 0) + 1
            uni_names.setdefault(uni, name)
        if uni and first and last:
            key = (first, last[0], last)
            initial_counts[key] = initial_counts.get(key, 0) + 1
            initial_names.setdefault(key, name)
    by_uni = {u: n for u, n in uni_names.items() if uni_counts[u] == 1}
    by_initial = {k: n for k, n in initial_names.items()
                   if initial_counts[k] == 1}
    return by_uni, by_initial


def _stat_name_parts(stat_name):
    """('B.', 'MAHONEY') from 'B. MAHONEY', or None when not that shape."""
    m = _STAT_NAME_RE.match((stat_name or '').strip().upper())
    if not m:
        return None
    return m.group(1), m.group(2).strip()


def resolve_name(stat_name, uni, by_uni, by_initial):
    """Full roster name for a stat row when the feed identifies it
    unambiguously (unique jersey, or unique first-name + surname);
    otherwise the stat row's own name, unchanged."""
    if uni and uni in by_uni:
        return by_uni[uni]
    parts = _stat_name_parts(stat_name)
    if parts:
        first_initial, last = parts
        for (first, _initial, surname), name in by_initial.items():
            if surname == last and first.startswith(first_initial):
                return name
    return stat_name or None


def player_rows_from_record(rec):
    """Player log rows for one iter_game_records record.

    Games whose side could not be resolved (or that are not livestats
    payloads) yield no player rows — there is no way to attribute the
    stat block to the archive team.
    """
    parsed, side = rec.get('parsed'), rec.get('side')
    if not parsed or not side:
        return []
    data = rec.get('data') or {}
    side_key = 'HomeTeam' if side == 'home' else 'VisitingTeam'
    opp_key = 'visitor' if side == 'home' else 'home'
    block = (data.get('Stats') or {}).get(side_key) or {}
    groups = block.get('PlayerGroups') or {}
    by_uni, by_initial = roster_name_index(data, side_key)

    rows = []
    for group_name in GROUP_ORDER:
        for entry in (groups.get(group_name) or {}).get('Values') or []:
            uni = str(entry.get('Uni') or '').strip()
            stat_name = (entry.get('Name') or '').strip()
            rows.append({
                'season': rec['season'],
                'ncaa_id': rec['ncaa_id'],
                'team': rec['team'],
                'game_id': rec['game_id'],
                'date': rec['date'],
                'opponent': (parsed.get(opp_key) or {}).get('name') or None,
                'opponent_ncaa_id': rec.get('opponent_ncaa_id'),
                'home_away': 'Home' if side == 'home' else 'Away',
                'group': group_name,
                'position': entry.get('Position') or None,
                'uni': uni or None,
                'name': resolve_name(stat_name, uni, by_uni, by_initial),
                'minutes': num(entry.get('Minutes')),
                'goals': num(entry.get('Goals')),
                'assists': num(entry.get('Assists')),
                'shots': num(entry.get('Shots')),
                'sog': num(entry.get('OnGoal')),
                'fouls': num(entry.get('Fouls')),
                'yc': num(entry.get('YellowCard')),
                'rc': num(entry.get('RedCard')),
                'ga': num(entry.get('GoalsAllowed')),
                'saves': num(entry.get('Saves')),
                'sf': num(entry.get('ShotsFaced')),
                'source_file': rec['source_file'],
            })
    return rows


def output_name(season, division):
    """Default output filename: wsocplayerlogs{YY}_{i|ii|iii}.csv."""
    from wsoc.logs import DIVISION_KEYS, season_year
    return f"wsocplayerlogs{season_year(season)}_{DIVISION_KEYS[division]}.csv"


def write_player_logs(rows, path):
    """Write the player log rows as CSV; returns the path."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction='raise')
        writer.writeheader()
        writer.writerows(rows)
    return path
