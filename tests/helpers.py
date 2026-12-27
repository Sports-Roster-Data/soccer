"""Builders shared by the cache, publication, backfill and editor tests."""
import json
from pathlib import Path

import roster_publication as publication


def write_manifest(path: Path, *rows: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('\n'.join(['team,url,ncaa_id,division,url_format', *rows]) + '\n')
    return path


def team_row(ncaa_id=1001, **overrides):
    row = {'team': f'Team {ncaa_id}', 'ncaa_id': ncaa_id, 'division': 'I',
           'url': f'https://site{ncaa_id}.test/sports/womens-soccer',
           'url_format': '', 'roster_url': '', 'platform': ''}
    row.update(overrides)
    return row


def player_row(ncaa_id=1001, **overrides):
    row = {**dict.fromkeys(publication.PLAYER_FIELDS, ''),
           'ncaa_id': ncaa_id, 'team': f'Team {ncaa_id}', 'season': '2025', 'division': 'I',
           'name': 'P One', 'jersey': '7', 'position': 'M', 'class': 'Junior'}
    row.update(overrides)
    return row


def write_cache(raw_dir: Path, team, players, status='ok', season='2025', sport='wsoc', **extra):
    payload = {
        'schema_version': publication.SCHEMA_VERSION, 'sport': sport, 'season': season,
        'division': team['division'], 'fetched_at': '2025-09-01T00:00:00+00:00',
        'requested_url': team['url'], 'source_url': team['url'],
        'roster_url': team['roster_url'], 'fetcher': 'BrowserFetcher',
        'season_verification': 'matched', 'platform': 'sidearm',
        'team': team['team'], 'ncaa_id': team['ncaa_id'], 'url': team['url'],
        'status': status, 'detail': '', 'player_count': len(players), 'players': players,
        **extra,
    }
    path = publication.cache_path(raw_dir, team, season, sport)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding='utf-8')
    return path
