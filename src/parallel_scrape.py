#!/usr/bin/env python3
"""Run a season scrape as several parallel worker processes.

Each worker gets its own Chromium and a disjoint slice of the manifest, all
writing per-team caches into the same output directory, which is safe because
caches are one file per team. Teams are partitioned by site host (round-robin)
so two workers never hammer the same host under their per-host caps at once.
Workers resume from existing caches, so re-running this launcher just covers
the remaining teams. Season files are rebuilt once, after every worker is done.

Usage:
    uv run src/parallel_scrape.py --sport wsoc --season 2026 \\
      --output-dir data/staging/2026-wsoc --workers 4
"""

import argparse
import csv
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlparse

from roster_publication import SPORTS, default_teams_csv, load_team_manifest

SRC = Path(__file__).resolve().parent
SCRIPTS = {'wsoc': 'wsoccer_roster_scraper.py', 'msoc': 'msoccer_roster_scraper.py'}
SLICE_COLUMNS = ['team', 'url', 'ncaa_id', 'division', 'url_format', 'roster_url', 'platform']


def partition_by_host(teams, workers: int):
    """Round-robin whole hosts across workers."""
    host_order = {}
    slices = [[] for _ in range(workers)]
    for team in teams:
        host = urlparse(team['url']).netloc.lower()
        slices[host_order.setdefault(host, len(host_order)) % workers].append(team)
    return [teams for teams in slices if teams]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--sport', required=True, choices=sorted(SPORTS))
    parser.add_argument('--season', required=True)
    parser.add_argument('--division', choices=('I', 'II', 'III'))
    parser.add_argument('--teams-csv')
    parser.add_argument('--output-dir', required=True)
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--concurrency', type=int, default=6,
                        help='Batch size / page concurrency per worker')
    parser.add_argument('--per-host', type=int, default=3)
    parser.add_argument('--fetch', default='browser', choices=('auto', 'browser', 'requests'))
    parser.add_argument('--profiles', default='missing', choices=('missing', 'always', 'never'))
    parser.add_argument('--refresh', action='store_true')
    args = parser.parse_args()

    teams_csv = args.teams_csv or default_teams_csv(args.sport, args.season)
    teams = load_team_manifest(teams_csv, season=args.season, division=args.division)
    slices = partition_by_host(teams, max(1, min(args.workers, 12)))

    with tempfile.TemporaryDirectory() as directory:
        procs = []
        for index, slice_teams in enumerate(slices):
            slice_path = Path(directory) / f'slice_{index}.csv'
            with open(slice_path, 'w', newline='', encoding='utf-8') as handle:
                writer = csv.DictWriter(handle, SLICE_COLUMNS, extrasaction='ignore')
                writer.writeheader()
                writer.writerows(slice_teams)
            print(f'worker {index}: {len(slice_teams)} teams')
            command = [
                sys.executable, str(SRC / SCRIPTS[args.sport]),
                '--season', args.season, '--teams-csv', str(slice_path),
                '--output-dir', args.output_dir, '--fetch', args.fetch,
                '--profiles', args.profiles, '--concurrency', str(args.concurrency),
                '--per-host', str(args.per_host), '--no-publish',
            ]
            if args.refresh:
                command.append('--refresh')
            procs.append(subprocess.Popen(command))
        failures = [index for index, proc in enumerate(procs) if proc.wait() != 0]
    if failures:
        sys.exit(f'Worker(s) {failures} failed; run again to cover the remaining teams.')

    command = [
        sys.executable, str(SRC / 'roster_publication.py'), 'rebuild',
        '--sport', args.sport, '--season', args.season,
        '--teams-csv', teams_csv, '--raw-dir', args.output_dir,
    ]
    if args.division:
        command += ['--division', args.division]
    sys.exit(subprocess.run(command).returncode)


if __name__ == '__main__':
    main()
