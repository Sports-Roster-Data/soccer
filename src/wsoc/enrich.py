"""Roster enrichment: class year and hometown joined onto player stats.

Joins the per-player season stats table (`wsoc stats`) against the
roster CSVs on ncaa_id + name — exact normalized match first, then an
unambiguous first-initial + surname fallback, never guessed — and
derives two aggregate tables from the join:

- class minutes: minutes and goals by academic year (do freshmen
  actually play?);
- hometown minutes: minutes and goals by US state and country ("where
  do the goals come from?"), using a built-in state dictionary (full
  names, USPS codes, AP abbreviations like "Md." and "Calif."), a
  Canadian province map, and the FIFA nations list in
  data/input/fifa_teams.csv for international hometowns.

Unmatched players keep their stats but carry no class/geo and are
excluded from the aggregate tables; the match rate is reported so a
bad join is visible, not silent.
"""

import csv
import re
from collections import defaultdict
from pathlib import Path

from rosters.extractors import FieldExtractors

from wsoc.games import REPO_ROOT

FIFA_TEAMS_PATH = REPO_ROOT / "data" / "input" / "fifa_teams.csv"

PLAYER_PLUS_FIELDS = ['ncaa_id', 'team', 'name', 'class', 'hometown',
                      'state', 'country', 'roster_matched', 'games',
                      'starts', 'sub_apps', 'minutes', 'goals', 'assists',
                      'points', 'shots', 'sog', 'fouls', 'yc', 'rc', 'g90',
                      'a90', 'pts90', 'sh90', 'sog90', 'gk_games', 'ga',
                      'saves', 'sf', 'sv_pct', 'ga90']

CLASS_MINUTES_FIELDS = ['class', 'players', 'games', 'minutes',
                        'minute_share', 'goals', 'goal_share', 'assists',
                        'avg_minutes']

GEO_MINUTES_FIELDS = ['geo_type', 'geo', 'players', 'games', 'minutes',
                      'minute_share', 'goals', 'goal_share', 'assists',
                      'avg_minutes']

CLASS_ORDER = ['Freshman', 'Redshirt Freshman', 'Sophomore',
               'Redshirt Sophomore', 'Junior', 'Redshirt Junior', 'Senior',
               'Redshirt Senior', 'Graduate']

# US states: USPS codes, full names and AP-style abbreviations, keyed by
# their dotless, spaceless lowercase form ("N.H." -> 'nh', "New Hampshire"
# -> 'newhampshire').
_STATE_FORMS = {
    'al': 'AL', 'alabama': 'AL', 'ala': 'AL',
    'ak': 'AK', 'alaska': 'AK',
    'az': 'AZ', 'arizona': 'AZ', 'ariz': 'AZ',
    'ar': 'AR', 'arkansas': 'AR', 'ark': 'AR',
    'ca': 'CA', 'california': 'CA', 'calif': 'CA',
    'co': 'CO', 'colorado': 'CO', 'colo': 'CO',
    'ct': 'CT', 'connecticut': 'CT', 'conn': 'CT',
    'de': 'DE', 'delaware': 'DE', 'del': 'DE',
    'dc': 'DC', 'washingtondc': 'DC', 'districtofcolumbia': 'DC',
    'fl': 'FL', 'florida': 'FL', 'fla': 'FL',
    'ga': 'GA', 'georgia': 'GA',
    'hi': 'HI', 'hawaii': 'HI',
    'id': 'ID', 'idaho': 'ID',
    'il': 'IL', 'illinois': 'IL', 'ill': 'IL',
    'in': 'IN', 'indiana': 'IN', 'ind': 'IN',
    'ia': 'IA', 'iowa': 'IA',
    'ks': 'KS', 'kansas': 'KS', 'kans': 'KS',
    'ky': 'KY', 'kentucky': 'KY',
    'la': 'LA', 'louisiana': 'LA',
    'me': 'ME', 'maine': 'ME',
    'md': 'MD', 'maryland': 'MD',
    'ma': 'MA', 'massachusetts': 'MA', 'mass': 'MA',
    'mi': 'MI', 'michigan': 'MI', 'mich': 'MI',
    'mn': 'MN', 'minnesota': 'MN', 'minn': 'MN',
    'ms': 'MS', 'mississippi': 'MS', 'miss': 'MS',
    'mo': 'MO', 'missouri': 'MO',
    'mt': 'MT', 'montana': 'MT', 'mont': 'MT',
    'ne': 'NE', 'nebraska': 'NE', 'neb': 'NE',
    'nv': 'NV', 'nevada': 'NV', 'nev': 'NV',
    'nh': 'NH', 'newhampshire': 'NH',
    'nj': 'NJ', 'newjersey': 'NJ',
    'nm': 'NM', 'newmexico': 'NM',
    'ny': 'NY', 'newyork': 'NY',
    'nc': 'NC', 'northcarolina': 'NC',
    'nd': 'ND', 'northdakota': 'ND',
    'oh': 'OH', 'ohio': 'OH',
    'ok': 'OK', 'oklahoma': 'OK', 'okla': 'OK',
    'or': 'OR', 'oregon': 'OR', 'ore': 'OR',
    'pa': 'PA', 'pennsylvania': 'PA', 'penn': 'PA',
    'ri': 'RI', 'rhodeisland': 'RI',
    'sc': 'SC', 'southcarolina': 'SC',
    'sd': 'SD', 'southdakota': 'SD',
    'tn': 'TN', 'tennessee': 'TN', 'tenn': 'TN',
    'tx': 'TX', 'texas': 'TX', 'tex': 'TX',
    'ut': 'UT', 'utah': 'UT',
    'vt': 'VT', 'vermont': 'VT',
    'va': 'VA', 'virginia': 'VA',
    'wa': 'WA', 'washington': 'WA', 'wash': 'WA',
    'wv': 'WV', 'westvirginia': 'WV', 'wva': 'WV',
    'wi': 'WI', 'wisconsin': 'WI', 'wis': 'WI', 'wisc': 'WI',
    'wy': 'WY', 'wyoming': 'WY', 'wyo': 'WY',
}

# Canadian provinces/territories: full names and postal abbreviations,
# dotless lowercase.
_CANADIAN_FORMS = {
    'alberta', 'ab', 'britishcolumbia', 'bc', 'manitoba', 'mb',
    'newbrunswick', 'nb', 'newfoundland', 'newfoundlandandlabrador',
    'nl', 'novascotia', 'ns', 'northwestterritories', 'nt', 'nunavut',
    'nu', 'ontario', 'on', 'princeedwardisland', 'pei', 'pe', 'quebec',
    'qc', 'saskatchewan', 'sk', 'yukon', 'yt',
}

# Hometown spellings that never match a state/province/nation cleanly.
_COUNTRY_ALIASES = {
    'uk': 'United Kingdom', 'unitedkingdom': 'United Kingdom',
    'greatbritain': 'United Kingdom', 'britain': 'United Kingdom',
    'england': 'England', 'wales': 'Wales', 'scotland': 'Scotland',
    'hongkong': 'Hong Kong', 'czechrepublic': 'Czechia',
    'usa': '', 'us': '', 'unitedstates': '', 'america': '',
    'southkorea': 'Korea Republic', 'korea': 'Korea Republic',
    'thenetherlands': 'Netherlands', 'holland': 'Netherlands',
    'uae': 'United Arab Emirates', 'ivorycoast': "Côte d'Ivoire",
}

_fifa_cache = None


def _geo_key(text):
    """'Md.', 'New Hampshire', 'TX' -> one comparable lowercase token."""
    return re.sub(r'[^a-z]', '', (text or '').lower())


def fifa_countries(path=None):
    """Normalized-to-display FIFA nation names from fifa_teams.csv."""
    global _fifa_cache
    if _fifa_cache is None:
        path = Path(path) if path else FIFA_TEAMS_PATH
        countries = {}
        if path.exists():
            with open(path, newline='') as f:
                for row in csv.DictReader(f):
                    name = (row.get('rankingItem/flag/title') or '').strip()
                    if name:
                        countries[_geo_key(name)] = name
        _fifa_cache = countries
    return _fifa_cache


def hometown_geo(hometown):
    """(state, country) from a hometown string.

    US: ('TX', ''); Canada: ('', 'Canada'); other nations:
    ('', 'Germany'); unrecognized: ('', '').
    """
    if not hometown:
        return '', ''
    tail = (hometown or '').strip().split(',')[-1].strip()
    # Strip stray parentheses/labels: "London (England)".
    tail = re.sub(r'[()]', ' ', tail).strip()
    if not tail:
        return '', ''
    key = _geo_key(tail)
    if not key:
        return '', ''
    if key in _STATE_FORMS:
        return _STATE_FORMS[key], ''
    if key in _CANADIAN_FORMS:
        return '', 'Canada'
    if key in _COUNTRY_ALIASES:
        country = _COUNTRY_ALIASES[key]
        return ('', country) if country else ('', '')
    country = fifa_countries().get(key)
    if country:
        return '', country
    # "London, England, UK" style: the tail may be a region inside a
    # country carried one part earlier.
    if tail != hometown:
        return hometown_geo(','.join(hometown.split(',')[:-1]))
    return '', ''


# ------------------------------------------------------------ name joining

def normalize_name(name):
    """'Jessie Spurrell' / 'Jessie  Spurrell.' -> 'jessie spurrell'."""
    return re.sub(r'[^a-z0-9 ]', '', (name or '').lower()).strip()


def _name_parts(name):
    bits = (name or '').strip().replace('.', ' ').split()
    if len(bits) >= 2:
        return bits[0][0].lower(), bits[-1].lower()
    return None


def build_roster_index(roster_rows):
    """{ncaa_id: {'exact': {norm name: row}, 'initial': {(i, last): row}}}
    with the initial map keeping only unambiguous pairs."""
    index = defaultdict(lambda: {'exact': {}, 'initial': {},
                                  'initial_counts': defaultdict(int)})
    for row in roster_rows:
        try:
            ncaa_id = int(row.get('ncaa_id'))
        except (TypeError, ValueError):
            continue
        entry = index[ncaa_id]
        name = (row.get('name') or '').strip()
        if not name:
            continue
        norm = normalize_name(name)
        if norm and norm not in entry['exact']:
            entry['exact'][norm] = row
        parts = _name_parts(name)
        if parts:
            key = parts
            entry['initial_counts'][key] += 1
            entry['initial'].setdefault(key, row)
    for entry in index.values():
        entry['initial'] = {k: v for k, v in entry['initial'].items()
                            if entry['initial_counts'][k] == 1}
        entry.pop('initial_counts', None)
    return dict(index)


def match_roster_row(player, index):
    """Roster row for a player-stats row, or None when unmatched.

    Exact normalized name first, then first-initial + surname when that
    pair is unique on the roster. Never guessed.
    """
    entry = index.get(int(player['ncaa_id'])) if str(
        player.get('ncaa_id') or '').lstrip('-').isdigit() else None
    if entry is None:
        return None
    norm = normalize_name(player.get('name'))
    if norm and norm in entry['exact']:
        return entry['exact'][norm]
    parts = _name_parts(player.get('name'))
    if parts and parts in entry['initial']:
        return entry['initial'][parts]
    return None


# ------------------------------------------------------------ aggregation

def enrich_players(player_stat_rows, roster_rows):
    """Player-stat rows plus class/hometown/geo columns.

    Returns (enriched_rows, {'matched': n, 'total': n}).
    """
    index = build_roster_index(roster_rows)
    enriched = []
    matched = 0
    for row in player_stat_rows:
        out = dict(row)
        roster = match_roster_row(row, index)
        if roster is None:
            out.update({'class': '', 'hometown': '', 'state': '',
                        'country': '', 'roster_matched': 0})
        else:
            matched += 1
            hometown = (roster.get('hometown') or '').strip()
            state, country = hometown_geo(hometown)
            out.update({
                'class': FieldExtractors.normalize_academic_year(
                    roster.get('class') or ''),
                'hometown': hometown,
                'state': state,
                'country': country,
                'roster_matched': 1,
            })
        enriched.append(out)
    return enriched, {'matched': matched, 'total': len(player_stat_rows)}


def _aggregate(rows, key_fields):
    """Aggregate minute/goal sums per key over matched players who
    played, plus each group's share of all minutes/goals."""
    groups = defaultdict(lambda: defaultdict(int))
    total_minutes = total_goals = 0
    for r in rows:
        if not int(r.get('roster_matched') or 0):
            continue
        minutes = int(float(r.get('minutes') or 0))
        if minutes <= 0:
            continue
        goals = int(float(r.get('goals') or 0))
        assists = int(float(r.get('assists') or 0))
        key = tuple(r.get(k) or '' for k in key_fields)
        g = groups[key]
        g['players'] += 1
        g['games'] += int(float(r.get('games') or 0))
        g['minutes'] += minutes
        g['goals'] += goals
        g['assists'] += assists
        total_minutes += minutes
        total_goals += goals

    def share(value, total):
        return round(value / total, 4) if total else None

    out = []
    for key, g in groups.items():
        row = dict(zip(key_fields, key))
        row.update({
            'players': g['players'], 'games': g['games'],
            'minutes': g['minutes'],
            'minute_share': share(g['minutes'], total_minutes),
            'goals': g['goals'],
            'goal_share': share(g['goals'], total_goals),
            'assists': g['assists'],
            'avg_minutes': round(g['minutes'] / g['players'], 1)
                            if g['players'] else None,
        })
        out.append(row)
    return out, total_minutes, total_goals


def class_minutes(enriched_rows):
    """Minutes and goals by academic year, in conventional order."""
    rows, _tm, _tg = _aggregate(enriched_rows, ['class'])
    rows = [r for r in rows if r['class']]

    def order(row):
        cls = row['class']
        return (CLASS_ORDER.index(cls) if cls in CLASS_ORDER
                else len(CLASS_ORDER), cls)

    rows.sort(key=order)
    return rows


def geo_minutes(enriched_rows):
    """Minutes and goals by US state and country, minutes-sorted. Shares
    are over all geo-matched minutes, states and countries together."""
    by_state, tm_s, tg_s = _aggregate(
        [r for r in enriched_rows if (r.get('state') or '')],
        ['state'])
    by_country, tm_c, tg_c = _aggregate(
        [r for r in enriched_rows if (r.get('country') or '')],
        ['country'])
    total_minutes = tm_s + tm_c
    total_goals = tg_s + tg_c

    def share(value, total):
        return round(value / total, 4) if total else None

    rows = []
    for r in by_state:
        rows.append({'geo_type': 'state', 'geo': r['state'],
                     'players': r['players'], 'games': r['games'],
                     'minutes': r['minutes'],
                     'minute_share': share(r['minutes'], total_minutes),
                     'goals': r['goals'],
                     'goal_share': share(r['goals'], total_goals),
                     'assists': r['assists'],
                     'avg_minutes': r['avg_minutes']})
    for r in by_country:
        rows.append({'geo_type': 'country', 'geo': r['country'],
                     'players': r['players'], 'games': r['games'],
                     'minutes': r['minutes'],
                     'minute_share': share(r['minutes'], total_minutes),
                     'goals': r['goals'],
                     'goal_share': share(r['goals'], total_goals),
                     'assists': r['assists'],
                     'avg_minutes': r['avg_minutes']})
    rows.sort(key=lambda r: (-r['minutes'], r['geo_type'], r['geo']))
    return rows
