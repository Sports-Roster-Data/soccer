"""Offline tests for the wsoc CLI wiring (list-teams and the logs builder)."""
import csv
import io
import json
import sys
from contextlib import redirect_stderr, redirect_stdout

from wsoc.cli import main


def run_cli(argv):
    err, out = io.StringIO(), io.StringIO()
    with redirect_stderr(err), redirect_stdout(out):
        code = main(argv)
    return code, out.getvalue(), err.getvalue()


def test_list_teams_csv(capsys):
    code, out, err = run_cli(['list-teams', '-d', 'I', '--format', 'csv'])
    assert code == 0
    rows = list(csv.DictReader(io.StringIO(out)))
    assert rows and all(r['division'] == 'I' for r in rows)
    assert {'ncaa_id', 'team', 'division', 'has_url', 'url'} == set(rows[0])


def test_list_teams_json(capsys):
    code, out, err = run_cli(['list-teams', '--format', 'json', '-d', 'II'])
    assert code == 0
    rows = json.loads(out)
    assert rows and all(r['division'] == 'II' for r in rows)
    # Le Moyne moved to D-I; a stable D2 fixture is Adams St.
    assert any(r['team'] == 'Adams St. Grizzlies' for r in rows)


def test_list_teams_bad_teams_file(capsys):
    code, out, err = run_cli(['list-teams', '--teams-file', '/nonexistent.csv'])
    assert code == 1
    assert 'not found' in err.lower()


def test_logs_from_tmp_archive(tmp_path, capsys):
    """The logs subcommand against a tiny synthetic archive (no network)."""
    import shutil  # noqa: F401
    from test_wsoc_logs import make_archive
    make_archive(tmp_path)
    out_csv = tmp_path / 'out' / 'logs.csv'
    code, out, err = run_cli(['logs', '-s', '2026-27', '-d', 'I',
                              '--data-dir', str(tmp_path),
                              '--out', str(out_csv)])
    assert code == 0
    assert 'rows written' in err
    with open(out_csv, newline='') as f:
        assert len(list(csv.DictReader(f))) == 2


def test_logs_all_tables_and_validation(tmp_path):
    """--all --validate writes the player, event and validation CSVs."""
    from test_wsoc_logs import make_archive
    make_archive(tmp_path)
    out_dir = tmp_path / 'out'
    code, out, err = run_cli(['logs', '-s', '2026-27', '-d', 'I',
                              '--data-dir', str(tmp_path),
                              '--out-dir', str(out_dir),
                              '--all', '--validate'])
    assert code == 0
    assert 'player rows written' in err
    assert 'event rows written' in err
    assert 'consistency flags' in err
    team_csv = out_dir / 'wsoclogs27_i.csv'
    players_csv = out_dir / 'wsocplayerlogs27_i.csv'
    events_csv = out_dir / 'wsocevents27_i.csv'
    validation_csv = out_dir / 'wsocvalidation27_i.csv'
    assert team_csv.exists() and players_csv.exists()
    assert events_csv.exists() and validation_csv.exists()
    with open(team_csv, newline='') as f:
        assert len(list(csv.DictReader(f))) == 2
    with open(players_csv, newline='') as f:
        # 19 home players from the one livestats game.
        assert len(list(csv.DictReader(f))) == 19
    with open(events_csv, newline='') as f:
        assert len(list(csv.DictReader(f))) == 98
    with open(validation_csv, newline='') as f:
        assert len(list(csv.DictReader(f))) == 0   # fixture is consistent


def test_stats_from_generated_logs(tmp_path):
    """stats reads the logs --all CSVs and writes the three stats tables."""
    from test_wsoc_logs import make_archive
    make_archive(tmp_path)
    logs_dir = tmp_path / 'game-logs'
    out_dir = tmp_path / 'output'
    code, out, err = run_cli(['logs', '-s', '2026-27', '-d', 'I',
                              '--data-dir', str(tmp_path),
                              '--out-dir', str(logs_dir), '--all'])
    assert code == 0
    code, out, err = run_cli(['stats', '-s', '2026-27', '-d', 'I',
                              '--game-logs-dir', str(logs_dir),
                              '--out-dir', str(out_dir),
                              '--min-minutes', '10'])
    assert code == 0
    assert 'team-games' in err and 'conceded first' in err
    players_csv = out_dir / 'wsocplayerstats27_i.csv'
    teams_csv = out_dir / 'wsocteamstats27_i.csv'
    timing_csv = out_dir / 'wsocgoaltiming27_i.csv'
    assert players_csv.exists() and teams_csv.exists() and timing_csv.exists()
    with open(players_csv, newline='') as f:
        rows = list(csv.DictReader(f))
        # 18 distinct players; the GK's duplicate row collapsed.
        assert len(rows) == 18
        gk = next(r for r in rows if r['name'] == 'Jessie Spurrell')
        assert gk['minutes'] == '90' and gk['sv_pct'] == '0.333'
    with open(teams_csv, newline='') as f:
        rows = list(csv.DictReader(f))
        assert len(rows) == 1
        assert rows[0]['conceded_first'] == '1'
        assert rows[0]['conceded_first_win_pct'] == '0.0'
    with open(timing_csv, newline='') as f:
        rows = list(csv.DictReader(f))
        assert sum(int(r['goals']) for r in rows) == 4

    # The roster join: a synthetic roster keyed to the fixture players.
    roster_csv = tmp_path / 'roster.csv'
    with open(roster_csv, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['ncaa_id', 'name', 'class', 'hometown'])
        w.writerow(['26172', 'Jessie Spurrell', 'So.', 'Corpus Christi, Texas'])
    code, out, err = run_cli(['stats', '-s', '2026-27', '-d', 'I',
                              '--game-logs-dir', str(logs_dir),
                              '--out-dir', str(out_dir),
                              '--roster', str(roster_csv),
                              '--min-minutes', '10'])
    assert code == 0
    assert 'roster join' in err and '1/18' in err
    playerplus = out_dir / 'wsocplayerplus27_i.csv'
    classcsv = out_dir / 'wsocclassminutes27_i.csv'
    geocsv = out_dir / 'wsocgeominutes27_i.csv'
    assert playerplus.exists() and classcsv.exists() and geocsv.exists()
    with open(classcsv, newline='') as f:
        rows = list(csv.DictReader(f))
        assert len(rows) == 1
        assert rows[0]['class'] == 'Sophomore'
        assert rows[0]['minutes'] == '90'
    with open(geocsv, newline='') as f:
        rows = list(csv.DictReader(f))
        assert rows[0]['geo'] == 'TX' and rows[0]['geo_type'] == 'state'


def test_stats_requires_logs_outputs(tmp_path):
    make_archive_dir = tmp_path / 'empty'
    make_archive_dir.mkdir()
    code, out, err = run_cli(['stats', '-s', '2026-27', '-d', 'I',
                              '--game-logs-dir', str(make_archive_dir),
                              '--out-dir', str(tmp_path)])
    assert code == 1
    assert 'Not found' in err
    assert 'wsoc logs' in err
