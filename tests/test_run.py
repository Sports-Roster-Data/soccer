"""Offline tests for rosters.run batch orchestration (no network)."""
from rosters.run import RosterManager


def test_scrape_teams_skips_teams_without_ncaa_id(caplog):
    """Teams with a blank ncaa_id are skipped and reported, not fatal.

    A few D-III manifest rows carry no ncaa_id; the batch used to die
    with a TypeError on int(None). The skip happens before any network
    call, so this test stays offline.
    """
    manager = RosterManager('women', '2026')
    teams = [
        {'team': 'Simmons Sharks', 'ncaa_id': '', 'url': 'https://example.com'},
        {'team': 'No Key At All', 'url': 'https://example.com'},
        {'team': 'Valid Team', 'ncaa_id': '123', 'url': 'https://example.com'},
    ]
    # scrape_team for 'Valid Team' would hit the network; only pass the
    # bad teams through, monkeypatching nothing.
    players = manager.scrape_teams(teams[:2])
    assert players == []
    assert len(manager.failed_teams) == 2
    assert all(t['error'] == 'no ncaa_id in teams CSV'
               for t in manager.failed_teams)
    assert {t['team'] for t in manager.failed_teams} == \
        {'Simmons Sharks', 'No Key At All'}
    assert any('no ncaa_id' in r.message for r in caplog.records)


def test_scrape_teams_numeric_ids_parse():
    manager = RosterManager('women', '2026')
    team = {'team': 'Valid', 'ncaa_id': ' 123 ', 'division': 'III',
            'url': 'https://example.com/roster'}
    # Patch the network-facing scrape away (monkeypatch via module attr).
    import rosters.run as run_mod
    original = run_mod.scrape_team
    run_mod.scrape_team = lambda *a, **k: []
    try:
        manager.scrape_teams([team])
    finally:
        run_mod.scrape_team = original
    # The valid team reached scrape_team (zero players, reported as such).
    assert len(manager.zero_player_teams) == 1
    assert manager.zero_player_teams[0]['ncaa_id'] == 123
