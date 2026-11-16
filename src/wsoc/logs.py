"""Game log CSVs built from the wsoc game JSON archive (data/games-wsoc).

Ported from the vb package's logs module (womens-volleyball/vb/logs.py),
which is modeled on the reference game log in NCAAWomensSoccerData
(data/ncaa_womens_soccer_matchstats_<season>.csv): every game recorded for
the requested division and season, one row per team per game, with the
team's box-score totals and the opponent's under defensive_ prefixes.

- The reference schema's stat columns are goals, assists, points, sh_att,
so_g, fouls, red_cards, yellow_cards, corners, pk, pk_att (the opponent's
under defensive_ prefixes). points is computed from raw totals
(2 * goals + assists) like the volleyball builder recomputes hit_pct.
pk / pk_att come from the play-by-play: every PENSHOT event is one
attempt for its Team, and a converted attempt carries the running Score
(a miss keeps Score null). Beyond the reference columns the log adds:
offsides, saves and shots_faced (both sides), per-half scores
(period1 / period2, row team first), opponent ncaa_id, attendance,
location, officials, game_id, the source file's path inside the
archive, and a per-team game number; appended enrichment columns carry
period3 (first overtime period, row team first), ot_periods (count of
periods beyond the two halves), goals_allowed (from the feed's
Totals.Values.GoalsAllowed) and is_complete (Game.IsComplete).

Differences dictated by the soccer feed and this repo's layout:

- The archive stores one season per top-level directory
  (data/games-wsoc/<season>/<ncaa_id>-<slug>/<game_id>.json), so the scan
  globs <season>/* rather than */<season>.
- The row team's side is resolved by name (archive slug tail / manifest
  name against the feed's Home/Visiting names); an unresolved side emits a
  row without box stats rather than a guessed one, exactly as vb does.
- overtime is 'NA' through regulation and 'OT' when either side's
  PeriodScores run past the two regulation halves; outcome follows the
  reference vocabulary (W / L / Draw).
- The team manifest is data/input/teams_wsoc.csv, whose division column
  drives the division filter; no separate divisions CSV is needed (vb
  merges one because its roster scrape config and its divisions live in
  two files).

Guards carried over from the volleyball builder:

- Each file is date-checked against the requested season's window
  (Aug 1 - Jun 30; wsoc.games.season_date_bounds) before use, so a
  slug-ignoring site's wrong-season games (the "site echo" problem) can
  never leak into a season's log.
- The opponent's ncaa_id is matched by name (exact normalized match, then
  an unambiguous containment match); ambiguous names stay blank.
"""

import csv
import json
import logging
import re
from collections import Counter
from pathlib import Path

from wsoc.games import (REPO_ROOT, game_date_from_json, resolve_game_data_dir,
                        season_date_bounds)

logger = logging.getLogger(__name__)

TEAMS_PATH = REPO_ROOT / "data" / "input" / "teams_wsoc.csv"
DIVISION_KEYS = {'I': 'i', 'II': 'ii', 'III': 'iii'}

# The reference matchstats schema: one stat block per team side, the
# opponent's under defensive_ prefixes. pk (penalty-kick goals) and pk_att
# have no livestats counterpart and stay blank, kept for schema parity.
# points is computed from goals / assists, not read from the feed.
_STAT_BLOCK = ['goals', 'assists', 'points', 'sh_att', 'so_g', 'fouls',
               'red_cards', 'yellow_cards', 'corners', 'pk', 'pk_att']
_EXTRA_STAT_BLOCK = ['offsides', 'saves', 'shots_faced']
_PERIOD_BLOCK = ['period1', 'period2']
FIELDS = (['ncaa_id', 'date', 'team', 'opponent', 'home_away', 'outcome',
           'team_score', 'opponent_score', 'overtime', 'games']
          + _STAT_BLOCK + _EXTRA_STAT_BLOCK
          + ['defensive_' + c for c in _STAT_BLOCK + _EXTRA_STAT_BLOCK]
          + _PERIOD_BLOCK
          + ['opponent_ncaa_id', 'attendance', 'location', 'officials',
             'game_id', 'source_file', 'game_no']
          # Enrichment columns, appended (never reorder what precedes):
          # first OT period score, OT period count, goals allowed, and
          # whether the feed marks the game complete.
          + ['period3', 'ot_periods', 'goals_allowed', 'is_complete'])

# livestats Totals.Values keys, aligned with _STAT_BLOCK + _EXTRA_STAT_BLOCK
# (None = no counterpart, e.g. penalty kicks).
_LIVESTATS_KEYS = ['Goals', 'Assists', None, 'Shots', 'OnGoal', 'Fouls',
                   'RedCard', 'YellowCard', 'Corners', None, None,
                   'Offsides', 'Saves', 'ShotsFaced']


def season_year(season):
    """Short year for the output filename: '2025-26' -> '26'."""
    return season[-2:]


def output_name(season, division):
    """Default output filename: wsoclogs{year}_{i|ii|iii}.csv."""
    return f"wsoclogs{season_year(season)}_{DIVISION_KEYS[division]}.csv"


def load_manifest(csv_path=None):
    """Team manifest keyed by ncaa_id, from the teams CSV.

    The CSV serves both the roster scrape config (team, url) and the
    division split, so one file is the whole manifest.
    """
    path = Path(csv_path) if csv_path else TEAMS_PATH
    teams = csv.DictReader(path.open(newline=''))
    manifest = {}
    for row in teams:
        try:
            ncaa_id = int(row['ncaa_id'])
        except (KeyError, TypeError, ValueError):
            continue
        manifest[ncaa_id] = {
            'team': row.get('team', ''),
            'url': row.get('url', '') or '',
            'division': row.get('division', '') or '',
        }
    return manifest


# ------------------------------------------------------------ stat parsing

def num(value):
    """Feed stat strings ('2', '13') to int; None for blanks/unparseable."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def side_team_stats(side):
    """One Sidearm Stats.<Team>.Totals block -> {stat: value}.

    points is recomputed from 2 * goals + assists when both totals exist;
    everything else maps straight from the feed's Totals.Values.
    """
    values = ((side or {}).get('Totals') or {}).get('Values') or {}
    stats = dict(zip(_STAT_BLOCK + _EXTRA_STAT_BLOCK,
                     [num(values.get(k)) for k in _LIVESTATS_KEYS]))
    if stats['goals'] is not None and stats['assists'] is not None:
        stats['points'] = 2 * stats['goals'] + stats['assists']
    return stats


def _empty_side_stats():
    stats = {key: None for key in _STAT_BLOCK + _EXTRA_STAT_BLOCK}
    return stats


def parse_game_json(data):
    """Both sides' names, scores per half and box stat totals for one file.

    Returns {'home': ..., 'visitor': ...} (each with name, score,
    period_scores, stats), or None when the payload is not a Sidearm
    livestats soccer game. Note that team-logo URLs and Game.URL carry the
    serving site's domain for both sides (a site renders its own logo for
    the visiting team too), so hostnames cannot identify a side.
    """
    if not (isinstance(data, dict) and isinstance(data.get('Game'), dict)
            and isinstance(data.get('Stats'), dict)):
        return None
    game = data['Game']
    if game.get('Type') and game.get('Type') != 'SoccerGame':
        return None
    sides = {}
    for key, side_name in (('HomeTeam', 'home'), ('VisitingTeam', 'visitor')):
        info = game.get(key) or {}
        sides[side_name] = {
            'name': info.get('Name') or '',
            'score': num(info.get('Score')),
            'period_scores': [s for s in (info.get('PeriodScores') or [])
                              if num(s) is not None],
            'stats': side_team_stats(data['Stats'].get(key) or {}),
        }
    return sides


def _normalize_name(name):
    return re.sub(r'[^a-z0-9]', '', (name or '').lower())


def match_team_id(name, manifest, exclude_id=None):
    """ncaa_id whose teams manifest name matches, or None.

    Exact normalized match first; then a substring match on normalized names
    of at least eight characters ("Fresno St." vs "Fresno State"), kept only
    when unambiguous. "Texas A&M" wins by exact match even though
    "Texas A&M-Corpus Christi" also exists; a shorter ambiguous key ("Tex")
    matches nothing.
    """
    key = _normalize_name(name)
    if not key:
        return None
    by_norm = {}
    for tid, t in manifest.items():
        if tid == exclude_id:
            continue
        norm = _normalize_name(t.get('team'))
        if norm and norm not in by_norm:
            by_norm[norm] = tid
    exact = by_norm.get(key)
    if exact is not None:
        return exact
    if len(key) < 6 or len(set(by_norm)) < 2:
        return None
    # Abbreviations run both ways: a shorter feed name inside a fuller
    # manifest name ("Fresno St." in "Fresno State") and a fuller feed name
    # containing the manifest name ("Belmont Bruins" over "Belmont").
    candidates = [tid for norm, tid in by_norm.items()
                  if len(norm) >= 6 and (key in norm or norm in key)]
    if len(candidates) == 1:
        return candidates[0]
    return None


def resolve_sides(slug_tail, manifest_name, parsed):
    """Which parsed side ('home'/'visitor') is the archive team's, or None.

    Side identity rests on names: the archive slug's team name and the
    manifest name, exact-normalized match first, then containment in either
    direction — ambiguous when both names (or neither) match.
    """
    if parsed is None:
        return None
    names = {s: _normalize_name(parsed[s].get('name')) for s in ('home', 'visitor')}
    keys = {_normalize_name(k) for k in (slug_tail, manifest_name) if k}
    for key in ('exact', 'contained'):
        matches = []
        if key == 'exact':
            matches = [s for s in ('home', 'visitor') if names[s] in keys]
        elif names['home'] and names['visitor']:
            matches = [s for s in ('home', 'visitor')
                       if any(s_ok(k, names[s]) for k in keys)
                       and not any(s_ok(k, names['visitor' if s == 'home' else 'home'])
                                   for k in keys)]
        matches = list(dict.fromkeys(matches))
        if len(matches) == 1:
            return matches[0]
    return None


def s_ok(slug, name):
    """Name containment in either direction, too short to be promiscuous."""
    return slug in name or (len(slug) >= 8 and name in slug)


# -------------------------------------------------------------- log builder

def pk_stats(plays):
    """{side: {'pk': made, 'pk_att': taken}} from PENSHOT play-by-play events.

    Every penalty attempt arrives as one PENSHOT play whose Team is the
    shooting side; a converted attempt carries the running Score (a miss
    keeps Score null). Returns None when the feed has no Plays list at
    all (penalty data unknowable, not zero).
    """
    if plays is None:
        return None
    stats = {'HomeTeam': {'pk': 0, 'pk_att': 0},
             'VisitingTeam': {'pk': 0, 'pk_att': 0}}
    for play in plays:
        if not isinstance(play, dict) or play.get('Type') != 'PENSHOT':
            continue
        side = play.get('Team')
        if side not in stats:
            continue
        stats[side]['pk_att'] += 1
        if play.get('Score') is not None:
            stats[side]['pk'] += 1
    return stats


def side_goals_allowed(data, side_key):
    """Totals.Values.GoalsAllowed for one side, when the feed reports it."""
    values = ((((data or {}).get('Stats') or {}).get(side_key) or {})
              .get('Totals') or {}).get('Values') or {}
    return num(values.get('GoalsAllowed'))


def iter_game_records(season, division, data_dir=None, manifest=None,
                      counters=None):
    """Yield one record per dated, in-season game file in the archive.

    The record carries the archive team's context plus everything the
    table builders need: {'season', 'ncaa_id', 'team', 'date', 'game_id',
    'source_file', 'data' (raw JSON), 'parsed' (parse_game_json output;
    None for non-livestats payloads), 'side' ('home'/'visitor' or None),
    'opponent_ncaa_id'}. Unreadable, undated and wrong-season files are
    skipped and counted, exactly as build_game_logs always has;
    non-livestats and side-unknown games still yield records (the team
    log keeps a schedule entry for them, while the player/event builders
    skip them).

    counters (a Counter) accumulates files_scanned, unknown_dir and the
    skip counters; pass one in to collect them across a single pass over
    the archive.
    """
    data_dir = Path(resolve_game_data_dir(data_dir))
    manifest = manifest if manifest is not None else load_manifest()
    division_ids = {tid for tid, team in manifest.items()
                    if team.get('division') == division}
    if not division_ids:
        raise ValueError(f"No teams with division '{division}' in {TEAMS_PATH}")
    bounds = season_date_bounds(season)
    counters = counters if counters is not None else Counter()

    def records():
        # Season-first layout: data/games-wsoc/<season>/<ncaa_id>-<slug>/
        team_dirs = sorted(data_dir.glob(f'{season}/*', case_sensitive=False))
        for team_dir in team_dirs:
            if not team_dir.is_dir():
                continue
            dir_name = team_dir.name
            try:
                slug_id, slug_tail = dir_name.split('-', 1)
                ncaa_id = int(slug_id)
            except ValueError:
                counters['unknown_dir'] += 1
                continue
            scrape_team = manifest.get(ncaa_id)
            if scrape_team is None or ncaa_id not in division_ids:
                counters['outside_division'] += 1
                continue
            scrape_name = scrape_team.get('team') or ''
            for raw_path in sorted(team_dir.glob('*.json'), key=lambda p: p.name):
                counters['files_scanned'] += 1
                try:
                    data = json.loads(raw_path.read_text())
                except (OSError, json.JSONDecodeError) as e:
                    logger.debug(f"unreadable: {raw_path.name}: {e}")
                    counters['unreadable'] += 1
                    continue
                d = game_date_from_json(data)
                if d is None:
                    counters['no_date'] += 1
                    continue
                if not (bounds[0] <= d <= bounds[1]):
                    counters['outside_season'] += 1
                    continue
                parsed = parse_game_json(data)
                if parsed is None:
                    counters['unparsed'] += 1
                side_name = (resolve_sides(slug_tail, scrape_name, parsed)
                             if parsed else None)
                if parsed is not None and side_name is None:
                    counters['side_unknown'] += 1
                opp_name = ''
                if side_name:
                    opp_key = 'visitor' if side_name == 'home' else 'home'
                    opp_name = (parsed.get(opp_key) or {}).get('name') or ''
                yield {
                    'season': season,
                    'ncaa_id': ncaa_id,
                    'team': scrape_name,
                    'date': d.isoformat(),
                    'game_id': raw_path.stem,
                    'source_file': str(raw_path.relative_to(data_dir)),
                    'data': data,
                    'parsed': parsed,
                    'side': side_name,
                    'opponent_ncaa_id': (match_team_id(opp_name, manifest,
                                                       exclude_id=ncaa_id)
                                         if opp_name else None),
                }

    return records()


def team_row_from_record(rec):
    """One FIELDS-shaped row (the archive team's game log entry) from an
    iter_game_records record; games without a resolved side keep their
    schedule entry but no box score, exactly as before."""
    parsed = rec.get('parsed')
    side_name = rec.get('side')
    team_side = (parsed.get(side_name) or {}) if side_name else {}
    opp_side_name = 'visitor' if side_name == 'home' else 'home'
    opp_side = (parsed.get(opp_side_name) or {}) if side_name else {}
    my_periods = team_side.get('period_scores') or []
    opp_periods = opp_side.get('period_scores') or []
    if team_side.get('score') is not None:
        team_score = team_side['score']
    elif opp_periods:
        team_score = sum(my_periods)
    else:
        team_score = None
    if opp_side.get('score') is not None:
        opp_score = opp_side['score']
    elif my_periods:
        opp_score = sum(opp_periods)
    else:
        opp_score = None
    got_scores = team_score is not None and opp_score is not None
    is_home = side_name == 'home'
    game = (rec.get('data') or {}).get('Game') or {}
    opp_name = opp_side.get('name') or ''
    my_stats = team_side.get('stats') or _empty_side_stats()
    opp_stats = opp_side.get('stats') or _empty_side_stats()
    periods_total = max(len(my_periods), len(opp_periods))
    overtime = 'OT' if periods_total > 2 else 'NA'

    row = {
        'ncaa_id': rec['ncaa_id'],
        'date': rec['date'],
        'team': rec['team'],
        'opponent': opp_name,
        'home_away': 'Home' if is_home else ('Away' if side_name else ''),
        'outcome': ('W' if (got_scores and team_score > opp_score)
                    else ('L' if (got_scores and team_score < opp_score)
                          else ('Draw' if got_scores else ''))),
        'team_score': team_score,
        'opponent_score': opp_score,
        'overtime': overtime,
        'games': 1,
        'attendance': num(game.get('Attendance')),
        'location': game.get('Location') or None,
        'officials': game.get('Officials') or None,
        'game_id': rec['game_id'],
        'source_file': rec['source_file'],
        'opponent_ncaa_id': rec.get('opponent_ncaa_id'),
    }
    for label in _STAT_BLOCK + _EXTRA_STAT_BLOCK:
        row[label] = my_stats.get(label)
        row['defensive_' + label] = opp_stats.get(label)
    for i, label in enumerate(_PERIOD_BLOCK):
        mine = my_periods[i] if i < len(my_periods) else None
        theirs = opp_periods[i] if i < len(opp_periods) else None
        row[label] = (f"{mine}-{theirs}"
                      if mine is not None and theirs is not None else None)

    # Penalty kicks come from the play-by-play, not the Totals block.
    penalties = pk_stats((rec.get('data') or {}).get('Plays'))
    if side_name and penalties is not None:
        side_key = 'HomeTeam' if is_home else 'VisitingTeam'
        opp_key = 'VisitingTeam' if is_home else 'HomeTeam'
        row['pk'] = penalties[side_key]['pk']
        row['pk_att'] = penalties[side_key]['pk_att']
        row['defensive_pk'] = penalties[opp_key]['pk']
        row['defensive_pk_att'] = penalties[opp_key]['pk_att']

    # Appended enrichment columns.
    if periods_total > 2:
        mine = my_periods[2] if len(my_periods) > 2 else None
        theirs = opp_periods[2] if len(opp_periods) > 2 else None
        row['period3'] = (f"{mine}-{theirs}"
                          if mine is not None and theirs is not None else None)
    else:
        row['period3'] = None
    row['ot_periods'] = max(0, periods_total - 2)
    row['goals_allowed'] = (side_goals_allowed(rec.get('data'),
                                               'HomeTeam' if is_home else 'VisitingTeam')
                            if side_name else None)
    is_complete = game.get('IsComplete')
    row['is_complete'] = None if is_complete is None else int(bool(is_complete))
    return row


def finalize_team_rows(rows):
    """Order rows by team name then date and number each team's games."""
    rows.sort(key=lambda r: (r['team'].lower(), r['date'], r['game_id']))
    game_no = Counter()
    for row in rows:
        game_no[row['ncaa_id']] += 1
        row['game_no'] = game_no[row['ncaa_id']]
    return rows


def build_game_logs(season, division, data_dir=None, manifest=None):
    """Build the game log rows for one division and season.

    Returns (rows, info); rows are dicts keyed by FIELDS, ordered by team
    name then date, and info carries summary counters for the CLI.
    """
    counters = Counter()
    rows = [team_row_from_record(rec)
            for rec in iter_game_records(season, division, data_dir=data_dir,
                                          manifest=manifest, counters=counters)]
    finalize_team_rows(rows)
    info = {
        'season': season,
        'division': division,
        'teams': len({r['ncaa_id'] for r in rows}),
        'rows': len(rows),
        'files_scanned': counters['files_scanned'],
        'unreadable': counters['unreadable'],
        'no_date': counters['no_date'],
        'unparsed': counters['unparsed'],
        'outside_season': counters['outside_season'],
        'outside_division': counters['outside_division'],
        'side_unknown': counters['side_unknown'],
        'unknown_dir': counters['unknown_dir'],
        'data_dir': Path(resolve_game_data_dir(data_dir)),
    }
    return rows, info


def write_game_logs(rows, path):
    """Write the game log rows as CSV; returns the path."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction='raise')
        writer.writeheader()
        writer.writerows(rows)
    return path
