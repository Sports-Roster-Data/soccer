"""wsoc command-line interface.

Subcommands: scrape (rosters; wraps the rosters package, sport 'women'),
games (livestats JSON downloads; see wsoc.games), logs (game log CSVs from
the games-wsoc archive; see wsoc.logs), stats (derived season stats from
the game-log CSVs; see wsoc.stats), list-teams (no network). Modeled
on the vb CLI in womens-volleyball: human status goes to stderr;
single-team roster JSON goes to stdout; the end-of-run summaries always
print, even with --quiet.
"""

import argparse
import csv
import json
import logging
import sys
import time
from collections import Counter
from pathlib import Path

from wsoc import __version__
from wsoc import enrich as wsoc_enrich
from wsoc import events as wsoc_events
from wsoc import games as wsoc_games
from wsoc import logs as wsoc_logs
from wsoc import players as wsoc_players
from wsoc import stats as wsoc_stats
from wsoc import validate as wsoc_validate

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]
TEAMS_FILE = REPO_ROOT / "data" / "input" / "teams_wsoc.csv"

SUMMARY_WIDTH = 64


def setup_logging(quiet: bool = False, verbose: bool = False):
    """Configure logging: --quiet -> WARNING (wins), --verbose -> DEBUG, else INFO."""
    level = logging.WARNING if quiet else (logging.DEBUG if verbose else logging.INFO)
    logging.basicConfig(level=level, format='%(asctime)s - %(levelname)s - %(message)s')


def _fmt_path(p) -> str:
    """Path relative to cwd when possible, else absolute."""
    path = Path(p)
    try:
        return str(path.relative_to(Path.cwd()))
    except ValueError:
        return str(path)


def _load_rosters():
    """Import the shared rosters package (this repo's src/rosters)."""
    src = REPO_ROOT / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))
    import rosters
    return rosters


def _print_summary(title: str, lines, elapsed: float):
    mins, secs = divmod(int(elapsed), 60)
    out = ["-" * SUMMARY_WIDTH, title, *lines,
           f"  elapsed             {mins}m {secs:02d}s"]
    sys.stderr.write("\n".join(out) + "\n")
    sys.stderr.flush()


def _load_teams(teams_file=None, division=None, team_ids=None):
    """Teams from the wsoc CSV, filtered by division and/or ids (no network)."""
    path = Path(teams_file) if teams_file else TEAMS_FILE
    if not path.exists():
        return None
    teams = []
    with open(path, newline='') as f:
        for row in csv.DictReader(f):
            if division and row.get('division', '') != division:
                continue
            teams.append(row)
    if team_ids:
        wanted = {int(i) for i in team_ids}
        teams = [t for t in teams
                 if t.get('ncaa_id') and str(t['ncaa_id']).lstrip('-').isdigit()
                 and int(t['ncaa_id']) in wanted]
    return teams


def cmd_scrape(args) -> int:
    """Rosters: wraps the rosters package (single-URL mode and bulk mode).

    Season labels are canonicalized to the full academic year (fall sport,
    end year = start + 1): '-season 2025' scrapes and writes 2025-26. The
    rosters package keeps its start-year convention ('2025') and its
    season+division file layout (rosters_wsoc_<season>[_<DIV>].csv).
    """
    rosters = _load_rosters()
    start = time.monotonic()

    # Single team with URL override: fetch + parse, print JSON to stdout.
    if args.url:
        label = wsoc_games.canonical_season_label(args.season)
        season = wsoc_games.season_start_year(label)
        team = {'url': args.url, 'ncaa_id': 0, 'team': 'Single Team'}
        players = rosters.scraper.scrape_team(team, season, 'women')
        for player in players:
            print(json.dumps(player.to_dict(), indent=2))
        _print_summary(f"Scrape complete: {label} single team",
                       [f"  players scraped     {len(players)}"],
                       elapsed=time.monotonic() - start)
        return 0 if players else 1

    label = wsoc_games.canonical_season_label(args.season)
    try:
        wsoc_games.validate_season(label)
    except ValueError as e:
        sys.stderr.write(f"{e}\n")
        return 2
    season = wsoc_games.season_start_year(label)
    logger.info(f"Using canonical season label: {label}")

    import rosters as rosters_pkg  # noqa: F401  (import check: package resolvable)
    from rosters.run import run
    from rosters.config import load_teams as rosters_load_teams

    teams_file = str(args.teams_file) if args.teams_file else str(TEAMS_FILE)
    players = run(sport='women', season=season, division=args.division,
                  team_ids=args.teams, max_teams=args.max_teams,
                  teams_file=teams_file,
                  output_dir=str(REPO_ROOT / "data" / "raw"))

    teams_attempted = len(args.teams) if args.teams else len(
        rosters_load_teams(teams_file, division=args.division))

    # rosters.run writes the undivided season file for targeted --team runs
    # (they merge into it) and a division-suffixed file otherwise.
    if args.teams or not args.division:
        row_file = REPO_ROOT / "data" / "raw" / "csv" / f"rosters_wsoc_{season}.csv"
    else:
        row_file = (REPO_ROOT / "data" / "raw" / "csv"
                    / f"rosters_wsoc_{season}_{args.division}.csv")
    rows = 0
    if row_file.exists():
        with open(row_file, newline='') as fh:
            rows = max(sum(1 for _ in fh) - 1, 0)

    lines = [f"Scrape complete: {label}"
             + (f" (Division {args.division})" if args.division else ""),
             f"  teams attempted     {teams_attempted}",
             f"  players scraped     {len(players):,}",
             f"  rows in csv         {rows:,}",
             f"  csv                 {_fmt_path(row_file)}"]
    _print_summary(lines[0], lines[1:], elapsed=time.monotonic() - start)
    return 0 if players else 1


def cmd_games(args) -> int:
    label = wsoc_games.canonical_season_label(args.season)
    try:
        wsoc_games.validate_season(label)
    except ValueError as e:
        sys.stderr.write(f"{e}\n")
        return 2
    teams = _load_teams(args.teams_file, args.division, args.teams)
    if teams is None:
        sys.stderr.write(f"Teams file not found: {args.teams_file or TEAMS_FILE}\n")
        return 1
    if not teams:
        sys.stderr.write("No matching teams.\n")
        return 1

    start = time.monotonic()
    enabled = sys.stderr.isatty()
    state = {'count': 0, 'last_len': 0}

    def ephemeral(text):
        pad = ' ' * max(state['last_len'] - len(text), 0)
        state['last_len'] = len(text) + len(pad)
        sys.stderr.write("\r" + text + pad)
        sys.stderr.flush()

    def progress(o):
        if not enabled:
            return
        state['count'] += 1
        prefix = f"[{state['count']:5d}/{len(teams)}]"
        if o.status == 'ok':
            ephemeral(f"{prefix} [{o.saved:3d} games] {o.team} ({o.team_id})")
        else:
            detail = f"ERROR: {o.error}" if o.error else "no games found"
            sys.stderr.write("\n" if state['count'] > 1 else "")
            sys.stderr.write(f"{prefix} {o.team} ({o.team_id}) — {detail}\n")
            state['last_len'] = 0
        sys.stderr.flush()

    def discovery_progress(phase, done, total):
        if not enabled:
            return
        ephemeral(f"[discovery {phase}] {done:5d}/{total}")

    with wsoc_games.GameScraper(data_dir=args.data_dir, headed=args.headed,
                                skip_existing=args.skip_existing, workers=args.workers,
                                on_team=progress) as scraper:
        scraper.scrape_all(teams, label, on_discovery=discovery_progress)
    if enabled:
        sys.stderr.write("\n")

    results = scraper.results
    saved = sum(o.saved for o in results)
    stale = sum(o.stale for o in results)
    mins, secs = divmod(int(time.monotonic() - start), 60)
    lines = [f"Games complete: {label}"
             + (f" (Division {args.division})" if args.division else ""),
             f"  teams attempted     {len(results)}",
             f"  teams with games    {sum(1 for o in results if o.found)}",
             f"  games saved         {saved:,}"]
    if stale:
        reclaimed = sum(o.reclaimed for o in results)
        note = (f"{reclaimed:,} filed into their own season dir"
                if reclaimed else "wrong-season games, not saved")
        lines.append(f"  outside season      {stale:,} ({note})")
    if args.skip_existing:
        lines.append(f"  games skipped       {sum(o.skipped for o in results):,}")
    incomplete = sum(o.incomplete for o in results)
    if incomplete:
        lines.append(f"  games incomplete    {incomplete:,} (live games, not saved)")
    failed = sum(o.failed for o in results)
    if failed:
        lines.append(f"  games failed        {failed:,}")
    errors = [o for o in results if o.error]
    if errors:
        lines.append(f"  team errors         {len(errors)}")
    lines.append(f"  data dir            {_fmt_path(scraper.data_dir)}")
    _print_summary(lines[0], lines[1:], elapsed=time.monotonic() - start)
    # A --skip-existing run over a complete archive saves nothing, so
    # skipped games count as success there; without them, zero saves means
    # zero games were found and the run failed.
    return 0 if saved >= 1 or sum(o.skipped for o in results) else 1


def cmd_logs(args) -> int:
    """Game log CSVs from the games-wsoc archive, per season+division.

    Always writes the team log (one row per team per game). --players /
    --events add the per-player game log and the play-by-play event
    table, --validate adds a consistency-mismatch report; all requested
    tables come from one pass over the archive.
    """
    label = wsoc_games.canonical_season_label(args.season)
    try:
        wsoc_games.validate_season(label)
    except ValueError as e:
        sys.stderr.write(f"{e}\n")
        return 2
    want_players = args.players or args.all
    want_events = args.events or args.all
    want_validation = args.validate
    start = time.monotonic()

    counters = Counter()
    team_rows, player_rows, event_rows, validation_rows = [], [], [], []
    try:
        manifest = wsoc_logs.load_manifest()
        for rec in wsoc_logs.iter_game_records(label, args.division,
                                               data_dir=args.data_dir,
                                               manifest=manifest,
                                               counters=counters):
            team_rows.append(wsoc_logs.team_row_from_record(rec))
            if want_players:
                player_rows.extend(wsoc_players.player_rows_from_record(rec))
            if want_events:
                event_rows.extend(wsoc_events.event_rows_from_record(rec))
            if want_validation:
                validation_rows.extend(
                    wsoc_validate.validation_rows_from_record(rec))
    except (ValueError, FileNotFoundError) as e:
        sys.stderr.write(f"{e}\n")
        return 2
    wsoc_logs.finalize_team_rows(team_rows)

    out_dir = Path(args.out_dir)
    if args.output:
        team_file = Path(args.output)
    else:
        team_file = out_dir / wsoc_logs.output_name(label, args.division)
    wsoc_logs.write_game_logs(team_rows, team_file)

    players_file = events_file = validation_file = None
    if want_players:
        players_file = out_dir / wsoc_players.output_name(label, args.division)
        wsoc_players.write_player_logs(player_rows, players_file)
    if want_events:
        events_file = out_dir / wsoc_events.output_name(label, args.division)
        wsoc_events.write_event_logs(event_rows, events_file)
    if want_validation:
        validation_file = out_dir / wsoc_validate.output_name(label, args.division)
        wsoc_validate.write_validation_rows(validation_rows, validation_file)

    lines = [f"Game logs complete: {label} {args.division.upper()}",
             f"  teams with games    {len({r['ncaa_id'] for r in team_rows})}",
             f"  files scanned       {counters['files_scanned']:,}",
             f"  team rows written   {len(team_rows):,}"]
    if want_players:
        lines.append(f"  player rows written {len(player_rows):,}")
    if want_events:
        lines.append(f"  event rows written  {len(event_rows):,}")
    if want_validation:
        lines.append(f"  consistency flags   {len(validation_rows):,}")
    for key, label_name in (
            ('outside_season', 'wrong-season files'),
            ('outside_division', 'files outside division'),
            ('side_unknown', 'rows w/o box score'),
            ('unreadable', 'documents unreadable'),
            ('no_date', 'files without date'),
            ('unparsed', 'files not livestats'),
            ('unknown_dir', 'unrecognized team dirs')):
        value = counters.get(key, 0)
        if value:
            lines.append(f"  {label_name}      {value:,}")
    lines.append(f"  csv                 {_fmt_path(team_file)}")
    if players_file:
        lines.append(f"  player csv          {_fmt_path(players_file)}")
    if events_file:
        lines.append(f"  event csv           {_fmt_path(events_file)}")
    if validation_file:
        lines.append(f"  validation csv      {_fmt_path(validation_file)}")
    lines.append(f"  data dir            "
                 f"{_fmt_path(wsoc_games.resolve_game_data_dir(args.data_dir))}")
    _print_summary(lines[0], lines[1:], elapsed=time.monotonic() - start)
    total_rows = len(team_rows) + len(player_rows) + len(event_rows)
    return 0 if total_rows >= 1 else 1


def _find_roster_file(season_label, division, explicit=None):
    """The roster CSV for a stats run: explicit flag, then the
    division-suffixed scrape file, then the undivided season file."""
    if explicit:
        path = Path(explicit)
        return path if path.exists() else None
    season = wsoc_games.season_start_year(season_label)
    raw = REPO_ROOT / "data" / "raw" / "csv"
    candidates = [raw / f"rosters_wsoc_{season}_{division}.csv",
                  raw / f"rosters_wsoc_{season}.csv"]
    return next((c for c in candidates if c.exists()), None)


def cmd_stats(args) -> int:
    """Derived season stats (rates, timing, first-goal splits) from the
    game-log CSVs that `wsoc logs --all` wrote."""
    label = wsoc_games.canonical_season_label(args.season)
    try:
        wsoc_games.validate_season(label)
    except ValueError as e:
        sys.stderr.write(f"{e}\n")
        return 2
    start = time.monotonic()

    logs_dir = Path(args.game_logs_dir)
    inputs = {
        'team': logs_dir / wsoc_logs.output_name(label, args.division),
        'players': logs_dir / wsoc_players.output_name(label, args.division),
        'events': logs_dir / wsoc_events.output_name(label, args.division),
    }
    missing = [p for p in inputs.values() if not p.exists()]
    if missing:
        for p in missing:
            sys.stderr.write(f"Not found: {_fmt_path(p)}\n")
        sys.stderr.write("Run `wsoc logs -s <season> -d <division> --all` "
                         "first.\n")
        return 1

    team_rows = wsoc_stats.read_log_csv(inputs['team'])
    player_rows = wsoc_stats.read_log_csv(inputs['players'])
    event_rows = wsoc_stats.read_log_csv(inputs['events'])
    try:
        player_stats, team_stats_rows, timing, headline = \
            wsoc_stats.build_stats(team_rows, player_rows, event_rows)
    except ValueError as e:
        sys.stderr.write(f"{e}\n")
        return 2

    out_dir = Path(args.out_dir)
    players_out = out_dir / wsoc_stats.output_name('playerstats', label,
                                                   args.division)
    wsoc_stats.write_stats_csv(player_stats, players_out,
                               wsoc_stats.PLAYER_STATS_FIELDS)
    teams_out = out_dir / wsoc_stats.output_name('teamstats', label,
                                                 args.division)
    wsoc_stats.write_stats_csv(team_stats_rows, teams_out,
                               wsoc_stats.TEAM_STATS_FIELDS)
    timing_out = out_dir / wsoc_stats.output_name('goaltiming', label,
                                                  args.division)
    wsoc_stats.write_stats_csv(timing, timing_out, wsoc_stats.TIMING_FIELDS)

    # Roster join (class year + hometown) when a roster CSV is on disk.
    roster_path = _find_roster_file(label, args.division, args.roster)
    class_out = geo_out = player_plus_out = None
    if roster_path is None:
        if args.roster:
            sys.stderr.write(f"Not found: {args.roster}\n")
            return 1
        roster_note = "  roster join         skipped (no roster CSV found)"
    else:
        roster_rows = wsoc_stats.read_log_csv(roster_path)
        enriched, match_info = wsoc_enrich.enrich_players(player_stats,
                                                          roster_rows)
        player_plus_out = out_dir / wsoc_stats.output_name(
            'playerplus', label, args.division)
        wsoc_stats.write_stats_csv(enriched, player_plus_out,
                                   wsoc_enrich.PLAYER_PLUS_FIELDS)
        class_rows = wsoc_enrich.class_minutes(enriched)
        class_out = out_dir / wsoc_stats.output_name('classminutes', label,
                                                     args.division)
        wsoc_stats.write_stats_csv(class_rows, class_out,
                                   wsoc_enrich.CLASS_MINUTES_FIELDS)
        geo_rows = wsoc_enrich.geo_minutes(enriched)
        geo_out = out_dir / wsoc_stats.output_name('geominutes', label,
                                                   args.division)
        wsoc_stats.write_stats_csv(geo_rows, geo_out,
                                   wsoc_enrich.GEO_MINUTES_FIELDS)
        rate = (f"{match_info['matched']:,}/{match_info['total']:,}"
                + (f" ({match_info['matched'] / match_info['total']:.1%})"
                   if match_info['total'] else ''))
        roster_note = (f"  roster join         {rate} matched to "
                       f"{_fmt_path(roster_path)}")
        if class_rows:
            top_class = max(class_rows, key=lambda r: r['minutes'])
            roster_note += (f"\n  minutes by class    {top_class['class']} "
                             f"{top_class['minute_share']}")
        if geo_rows:
            top_geo = geo_rows[0]
            roster_note += (f"\n  minutes by geo      {top_geo['geo']} "
                            f"{top_geo['minute_share']}")

    lines = [f"Stats complete: {label} {args.division.upper()}",
             f"  team-games          {headline['games']:,}",
             f"  goals (unique)      {headline['goals']:,}",
             f"  goals per team-game {headline['goals_per_team_game']}"
             if headline['goals_per_team_game'] is not None
             else "  goals per team-game n/a",
             f"  overtime games      {headline['ot_games']:,}",
             f"  pk conversion       {headline['pk_pct']}"
             if headline['pk_pct'] is not None else "  pk conversion       n/a",
             f"  peak goal bin       {headline['peak_bin']}"
             if headline['peak_bin'] else "  peak goal bin       n/a"]
    if headline['scored_first'] is not None:
        lines.append(f"  scored first        {headline['scored_first']:,} "
                     f"({headline['scored_first_win_pct']} win)")
    if headline['conceded_first'] is not None:
        lines.append(f"  conceded first      {headline['conceded_first']:,} "
                     f"({headline['conceded_first_win_pct']} win)")
    # Rate leaders: per-90 scorers and goalkeeper save pct.
    scorers = [r for r in player_stats
               if (r['minutes'] or 0) >= args.min_minutes and (r['goals'] or 0) > 0]
    scorers.sort(key=lambda r: (-(r['g90'] or 0), -(r['goals'] or 0)))
    keepers = [r for r in player_stats
               if (r['sf'] or 0) >= args.min_shots_faced]
    keepers.sort(key=lambda r: -(r['sv_pct'] or 0))
    if scorers:
        top = ', '.join(f"{r['name']} {r['g90']}/90" for r in scorers[:3])
        lines.append(f"  top g/90 (>= {args.min_minutes} min)  {top}")
    if keepers:
        top = ', '.join(f"{r['name']} {r['sv_pct']}" for r in keepers[:3])
        lines.append(f"  top save pct (>= {args.min_shots_faced} sf) {top}")
    lines.append(f"  player csv          {_fmt_path(players_out)}")
    lines.append(f"  team csv            {_fmt_path(teams_out)}")
    lines.append(f"  timing csv          {_fmt_path(timing_out)}")
    # roster_note may carry extra lines (minutes by class / geo).
    lines.extend(roster_note.splitlines())
    if player_plus_out:
        lines.append(f"  player+ csv         {_fmt_path(player_plus_out)}")
    if class_out:
        lines.append(f"  class csv           {_fmt_path(class_out)}")
    if geo_out:
        lines.append(f"  geo csv             {_fmt_path(geo_out)}")
    _print_summary(lines[0], lines[1:], elapsed=time.monotonic() - start)
    return 0 if headline['games'] >= 1 else 1


def cmd_list_teams(args) -> int:
    """Teams in the wsoc CSV with their scrape configuration (no network)."""
    teams = _load_teams(args.teams_file, args.division, None)
    if teams is None:
        sys.stderr.write(f"Teams file not found: {args.teams_file or TEAMS_FILE}\n")
        return 1
    rows = [{'ncaa_id': t['ncaa_id'], 'team': t['team'],
             'division': t.get('division', ''),
             'has_url': 'url' in t, 'url': t.get('url', '')} for t in teams]
    if args.no_url:
        rows = [r for r in rows if not r['has_url']]
    if args.format == 'json':
        json.dump(rows, sys.stdout, indent=2)
        sys.stdout.write("\n")
    else:
        fieldnames = ['ncaa_id', 'team', 'division', 'has_url', 'url']
        writer = csv.DictWriter(sys.stdout, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='wsoc',
        description=f"NCAA women's soccer toolkit v{__version__} "
                    "(scrape | games | logs | stats | list-teams)")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument('--verbose', action='store_true', help='Verbose (DEBUG) logging')
    common.add_argument('--quiet', action='store_true', help='Only warnings and the summary')

    sub = parser.add_subparsers(dest='command', required=True)

    p_scrape = sub.add_parser('scrape', parents=[common],
                              help='Scrape rosters to data/raw/rosters_wsoc_<season>[_<DIV>].csv')
    p_scrape.add_argument('-season', '-s', required=True,
                          help='Season: year-only ("2025") or the full '
                               'academic-year label ("2025-26")')
    p_scrape.add_argument('-teams', nargs='+', type=int,
                          help='Specific team IDs to scrape (space-separated); '
                               'merges into the season file')
    p_scrape.add_argument('-division', '-d', choices=['I', 'II', 'III'],
                          help='Only teams in this division (separate output file)')
    p_scrape.add_argument('-url', help='Base URL for single-team scraping '
                                       '(roster JSON goes to stdout)')
    p_scrape.add_argument('--max-teams', type=int, help='Limit team count (testing)')
    p_scrape.add_argument('--teams-file', default=None,
                          help='Path to the teams CSV '
                               '(default: data/input/teams_wsoc.csv)')
    p_scrape.set_defaults(func=cmd_scrape)

    p_games = sub.add_parser('games',
                             help='Download game livestats JSON '
                                  '(default: data/games-wsoc, season-first)')
    p_games.add_argument('--verbose', action='store_true', help='Verbose (DEBUG) logging')
    p_games.add_argument('--quiet', action='store_true', help='Only warnings and the summary')
    p_games.add_argument('-season', '-s', required=True,
                         help='Season: year-only ("2026") or "YYYY-YY" (e.g. "2026-27")')
    p_games.add_argument('-teams', nargs='*', type=int, help='Specific team IDs')
    p_games.add_argument('-division', '-d', choices=['I', 'II', 'III'],
                         help='Only teams in this division')
    p_games.add_argument('--data-dir', default=None, metavar='DIR',
                         help='Game JSON directory (default: data/games-wsoc, '
                              '$WSOC_GAME_DATA_DIR)')
    p_games.add_argument('--skip-existing', action='store_true',
                         help="Don't re-download games that already have a JSON file")
    p_games.add_argument('--headed', action='store_true',
                         help='Show the Playwright browser window')
    p_games.add_argument('--workers', type=int, default=6,
                         help='Parallel discovery/fetch workers (default: 6)')
    p_games.add_argument('--teams-file', default=None,
                         help='Path to the teams CSV (default: data/input/teams_wsoc.csv)')
    p_games.set_defaults(func=cmd_games)

    p_logs = sub.add_parser('logs',
                            help='Build a game log CSV (wsoclogs{YY}_{div}.csv) '
                                 'from the games-wsoc archive',
                            description='One row per team per game, in the '
                                        'NCAAWomensSoccerData matchstats schema '
                                        'plus extras (offsides, saves, half '
                                        'scores, opponent ids)')
    p_logs.add_argument('--verbose', action='store_true', help='Verbose (DEBUG) logging')
    p_logs.add_argument('--quiet', action='store_true', help='Only warnings and the summary')
    p_logs.add_argument('-s', '--season', required=True,
                        help='Season: year-only ("2026") or "YYYY-YY" (e.g. "2026-27")')
    p_logs.add_argument('-d', '--division', required=True, choices=['I', 'II', 'III'],
                        help='Division of the teams whose logs to build')
    p_logs.add_argument('-output', '--out', dest='output', default=None,
                        help='Output CSV file path (default: wsoclogs{YY}_{i|ii|iii}.csv '
                             'in the output dir)')
    p_logs.add_argument('--out-dir', default=str(REPO_ROOT / "data" / "game-logs"),
                        metavar='DIR',
                        help='CSV output directory (default: data/game-logs)')
    p_logs.add_argument('--data-dir', default=None, metavar='DIR',
                        help='Game JSON directory (default: data/games-wsoc, '
                             '$WSOC_GAME_DATA_DIR)')
    p_logs.add_argument('--players', action='store_true',
                        help='Also write the per-player game log '
                             '(wsocplayerlogs{YY}_{div}.csv, one row per '
                             'player per game with minutes and box stats)')
    p_logs.add_argument('--events', action='store_true',
                        help='Also write the play-by-play event table '
                             '(wsocevents{YY}_{div}.csv, one row per event '
                             'with clock, players and running score)')
    p_logs.add_argument('--all', action='store_true',
                        help='Team + player + event tables in one pass')
    p_logs.add_argument('--validate', action='store_true',
                        help='Also write a consistency-mismatch report '
                             '(wsocvalidation{YY}_{div}.csv: totals vs '
                             'player sums vs play-by-play)')
    p_logs.set_defaults(func=cmd_logs)

    p_stats = sub.add_parser('stats',
                              help='Derived season stats (per-90 rates, '
                                   'goal timing, first-goal splits) from '
                                   'the game-log CSVs',
                              description='Reads the team/player/event '
                                          'CSVs written by `wsoc logs '
                                          '--all` and writes player '
                                          'rates, team rates and goal '
                                          'timing tables; joins the '
                                          'roster CSV for class-year '
                                          'and hometown minutes.')
    p_stats.add_argument('--verbose', action='store_true', help='Verbose (DEBUG) logging')
    p_stats.add_argument('--quiet', action='store_true', help='Only warnings and the summary')
    p_stats.add_argument('-s', '--season', required=True,
                         help='Season: year-only ("2026") or "YYYY-YY"')
    p_stats.add_argument('-d', '--division', required=True, choices=['I', 'II', 'III'])
    p_stats.add_argument('--game-logs-dir', default=str(REPO_ROOT / "data" / "game-logs"),
                         metavar='DIR', help='Game-log CSV directory '
                                             '(default: data/game-logs)')
    p_stats.add_argument('--out-dir', default=str(REPO_ROOT / "data" / "output"),
                         metavar='DIR', help='Stats CSV output directory '
                                             '(default: data/output)')
    p_stats.add_argument('--min-minutes', type=int, default=200,
                         help='Minimum minutes for the per-90 rate leaders '
                              'in the summary (default: 200)')
    p_stats.add_argument('--min-shots-faced', type=int, default=20,
                         dest='min_shots_faced',
                         help='Minimum shots faced for the goalkeeper '
                             'leaders in the summary (default: 20)')
    p_stats.add_argument('--roster', default=None, metavar='CSV',
                         help='Roster CSV for the class/hometown join '
                              '(default: data/raw/csv/'
                              'rosters_wsoc_<season>[_<division>].csv)')
    p_stats.set_defaults(func=cmd_stats)

    p_list = sub.add_parser('list-teams', parents=[common],
                            help='List teams with their scrape configuration (no network)')
    p_list.add_argument('-division', '-d', choices=['I', 'II', 'III'],
                        help='Only teams in this division')
    p_list.add_argument('--no-url', action='store_true',
                        help="List only teams that lack a url key")
    p_list.add_argument('--format', choices=['csv', 'json'], default='csv')
    p_list.add_argument('--teams-file', default=None, help='Path to the teams CSV')
    p_list.set_defaults(func=cmd_list_teams)

    return parser


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    setup_logging(quiet=args.quiet, verbose=args.verbose)
    try:
        return args.func(args)
    except KeyboardInterrupt:
        sys.stderr.write("\nInterrupted.\n")
        return 130
    except Exception as e:
        logger.error(f"Fatal: {e}")
        if args.verbose:
            raise
        return 1


if __name__ == "__main__":
    sys.exit(main())
