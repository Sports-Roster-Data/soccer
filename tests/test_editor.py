"""The corrections editor: season keys, saving, undoing, request checks."""
import pytest

pytest.importorskip('flask')

import app as editor_app  # noqa: E402
from helpers import player_row, team_row, write_cache, write_manifest  # noqa: E402


@pytest.fixture
def root(tmp_path):
    write_manifest(tmp_path / 'data' / 'input' / 'teams_wsoc.csv',
                   'Team 1001,https://site1001.test/sports/womens-soccer,1001,I,')
    raw_dir = tmp_path / 'data' / 'raw'
    write_cache(raw_dir, team_row(), [player_row(hometown='Wrong')])
    (raw_dir / 'csv').mkdir()
    (raw_dir / 'csv' / 'rosters_wsoc_2025.csv').write_text('')
    return tmp_path


@pytest.fixture
def client(root):
    editor_app.app.config.update(ROOT=root, DEFAULT_SEASON='wsoc-2025')
    return editor_app.app.test_client()


def test_season_keys_hide_divisions_of_a_whole_season(root):
    directory = root / 'data' / 'raw' / 'csv'
    for name in ('rosters_wsoc_2025_I', 'rosters_msoc_2026_II', 'rosters_2025', 'notes'):
        (directory / f'{name}.csv').write_text('')
    assert editor_app.available_seasons(root) == ['msoc-2026-II', 'wsoc-2025']


def test_correction_is_published_logged_and_undone(client, root):
    def hometown():
        row, = client.get('/api/rows?season=wsoc-2025').get_json()['rows']
        return row['hometown'], row['_corrected'], row['_key']

    assert client.get('/').status_code == 200
    value, corrected, key = hometown()
    assert (value, corrected) == ('Wrong', [])
    saved = client.post('/api/corrections?season=wsoc-2025', json={
        'note': 'bio page', 'changes': [{'key': key, 'action': 'set', 'column': 'hometown',
                                         'new_value': 'Right'}]})
    assert saved.status_code == 200, saved.get_json()
    assert hometown()[:2] == ('Right', ['hometown'])
    published = root / 'data' / 'raw' / 'csv' / 'rosters_wsoc_2025.csv'
    assert 'Right' in published.read_text()
    assert (root / 'corrections' / 'corrections_wsoc_2025.csv').exists()
    assert 'Wrong' in (root / 'data' / 'raw' / 'teams' / 'wsoc_1001_2025.json').read_text()

    batch = saved.get_json()['batch_id']
    assert client.delete(f'/api/batches/{batch}?season=wsoc-2025', json={}).status_code == 200
    assert hometown()[0] == 'Wrong'
    assert 'Right' not in published.read_text()


def test_note_is_required(client):
    response = client.post('/api/corrections?season=wsoc-2025', json={'changes': [{}]})
    assert response.status_code == 400


def test_other_hosts_and_non_json_writes_are_refused(client):
    assert client.get('/api/seasons', headers={'Host': 'evil.test'}).status_code == 403
    assert client.post('/api/corrections?season=wsoc-2025', data='x').status_code == 415
    assert client.get('/api/rows?season=wsoc-1999').status_code == 404
