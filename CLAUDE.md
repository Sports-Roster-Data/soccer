# CLAUDE.md

Guidance for Claude Code (claude.ai/code) when working in this repository.

## Tone of responses

Avoid exclamatory statements such as "You're absolutely right!" and "I see the issue!"; instead use even language. Consider the possibility that I might actually not be absolutely right. Your goal is not to please me but to help me write simple, effective code that works.

## Project overview

Scrapes NCAA **men's and women's** soccer team rosters from college athletic
websites into per-team JSON caches, and derives per-season CSV/JSON files from
them. The architecture is shared with the lacrosse and field-hockey repos: one
implementation for both sports, thin entry points, and separate publication,
corrections, backfill and URL-discovery modules. The `wsoc` package adds
women's game data; an R/Quarto notebook does downstream cleaning.

## Layout

```
src/soccer_scraper.py          # URLBuilder, SeasonVerifier, fetchers, StandardScraper, RosterManager, CLI
src/wsoccer_roster_scraper.py  # entry point: main('wsoc')
src/msoccer_roster_scraper.py  # entry point: main('msoc')
src/roster_parsers.py          # pure layout parsers + PARSERS probe list + best_parse(); OAS helpers
src/roster_fields.py           # Player, FieldExtractors, parse_player_profile, current_season
src/roster_publication.py      # SPORTS, manifests, snapshots; rebuild | rebuild-historical | validate | promote
src/roster_corrections.py      # corrections log format and how it is applied
src/backfill_profile_details.py  # fills blank hometown/schools from stored profile URLs (resumable)
src/parallel_scrape.py         # splits a manifest across scraper processes, publishes once at the end
src/discover_teams.py          # import | resolve | apply: repair manifest URLs from the NCAA directory
editor/                        # Flask corrections editor (127.0.0.1:5051)
src/wsoc/               # women's soccer CLI (run as `python -m wsoc`; modeled on vb in womens-volleyball)
  cli.py                # subcommands: scrape | games | logs | stats | list-teams
  games.py              # Sidearm livestats game-JSON downloader (dates checked against the season; skips non-soccer and live games)
  logs.py               # team game log CSVs + the shared archive walk (iter_game_records) + team_row_from_record
  players.py            # per-player game log CSV from PlayerGroups (minutes, box stats, GK line)
  events.py             # play-by-play event CSV from Plays (clock, players, running score)
  validate.py           # internal-consistency mismatch CSV (totals vs player sums vs PBP)
  stats.py              # derived season stats from the game-log CSVs: per-90 rates, goal timing, first-goal splits
  enrich.py             # roster join onto player stats: class-year minutes + hometown/state/country minutes
data/input/             # standing manifests: teams.csv (men), teams_wsoc.csv (women); fifa_teams.csv
data/manifests/         # teams_{sport}_{season}.csv for completed seasons; exceptions; URL resolutions
data/raw/teams/         # {sport}_{ncaa_id}_{season}.json caches: canonical, committed
data/raw/{csv,json,reports}/  # derived from the caches, committed; never edit by hand
data/staging/           # full refreshes before promotion  (gitignored)
data/games-wsoc/        # wsoc game JSON: <season>/<ncaa_id>-<slug>/<game_id>.json  (gitignored)
data/game-logs/         # wsoclogs{YY}_{i|ii|iii}.csv + wsocplayerlogs / wsocevents / wsocvalidation variants
data/output/            # merged/cleaned outputs  (gitignored)
corrections/            # corrections_{sport}_{season}.csv, created by the editor
analysis/cleaning.qmd   # R/Quarto merge + normalization
tests/                  # offline pytest suite + HTML fixtures + capture_fixture.py
```

## Commands

```bash
uv sync
uv run playwright install chromium   # one-time

# Scrape; writes caches, then rebuilds data/raw/{csv,json}/rosters_{sport}_{season}.*
uv run src/wsoccer_roster_scraper.py --season 2026
uv run src/msoccer_roster_scraper.py --season 2026 --division I
uv run src/wsoccer_roster_scraper.py --season 2026 --team 746 334 --refresh

# Try a change outside data/raw
uv run src/msoccer_roster_scraper.py --season 2026 --limit 5 --output-dir /tmp/soccer-test

# Rebuild or check a season from its caches (rebuild-historical / --historical for past seasons)
uv run src/roster_publication.py rebuild --sport wsoc --season 2026
uv run src/roster_publication.py validate --sport wsoc --season 2026

uv run editor/app.py                 # correct individual players

# Women's soccer: rosters | livestats game JSON | per-div game logs
uv run python -m wsoc scrape -s 2025 -d I
uv run python -m wsoc games -s 2025 -d I --skip-existing
uv run python -m wsoc logs -s 2025 -d I
uv run python -m wsoc logs -s 2025 -d I --all --validate   # team + player + event + consistency CSVs
uv run python -m wsoc stats -s 2025 -d I    # per-90 rates, goal timing, first-goal splits -> data/output/
                                            # also joins rosters_wsoc_<season>[_<div>].csv for class/hometown minutes

uv run pytest                        # offline; the browser test skips when Chromium is missing
                                     # (CHROMIUM_PATH=/path/to/chrome points it at another one)

# Capture a new HTML fixture through the scraper's own fetch path
uv run python tests/capture_fixture.py <layout> <label> <roster_url> [--requests]
```

README.md has the staged refresh and URL-repair workflows. Downstream cleaning:
`cd analysis && quarto render cleaning.qmd`.

## How it works

- **Season N is fall N**, academic year N-(N+1). `current_season()` rolls over in
  July; earlier seasons are "past" and are scraped from season-specific URLs
  only.
- **Caches are canonical.** `RosterManager` writes one per team. `ok` and `empty`
  are served on later runs, anything else is retried, and a cache whose
  manifest row changed is re-scraped. If a re-scrape finds no players, the earlier
  ones are kept and `failed_refresh` marks the cache for retry. Season files come from the full
  manifest's caches, so a `--team` or `--limit` run can't drop other teams.
- **Publication scope.** A run publishes the whole season when every manifest
  team has a cache; otherwise a `--division` run publishes `_I`/`_II`/`_III` files.
- **Candidate URLs** advance on 404, empty, unsupported and wrong-season pages.
  A `season_mismatch` page is never saved; a bare `/roster` page is accepted only
  when it names the season.
- **Self-healing parsing.** `roster_parsers.best_parse` probes the ordered
  `PARSERS` list (most- to least-specific), each entry a `(name, gate, parser)`,
  and returns the first result with players.
- **Corrections** are applied when a snapshot is loaded; caches stay as scraped.

Behavior that is easy to miss:

- `ncaa_id` is a school id that men's and women's teams **share**. Caches,
  corrections logs and season files all carry the sport for that reason.
- Caches with `imported_from` came from season CSVs that predate the caches and have no
  provenance. Their `empty` results are retried, since the old scraper recorded
  failed fetches as zero players.
- `FieldExtractors.clean_text` strips label prefixes such as "Hometown:". Don't
  call it on text whose label you still need to match.
- `requires_js` in the manifests is documentation; every page is rendered.
- Coverage-exception and exclusion CSVs name the team column `org_id`, as in the
  sibling repos.

## Game-data pipeline (wsoc)

- `logs.iter_game_records` is the single walk over
  `data/games-wsoc/<season>/` every table builder consumes: it date-checks
  each file against the season window, parses sides, resolves the archive
  team's home/visitor side by name, and accumulates skip counters. New
  tables = a new `<x>_rows_from_record(rec)` function over that record;
  no re-walking of the archive.
- The team log (`logs.FIELDS`) is append-only: new columns go after
  `game_no` (as `period3`, `ot_periods`, `goals_allowed`, `is_complete`
  did). `pk`/`pk_att` come from PENSHOT play-by-play events, not Totals.
- Player rows name-match stat rows ('F. LAST' + jersey) to the feed's
  full-name roster block only when unambiguous — never guessed.

## Roster schema (output CSV)

`ncaa_id, team, season, division, jersey, name, position, height, class,
major, hometown, high_school, previous_school, url` — defined once in
`roster_publication.PLAYER_FIELDS`.

## Conventions

- Never hardcode an `ncaa_id` inside a parser. Team-specific behavior belongs
  in the teams CSV (a config column) or in a gate that recognizes the markup.
- A new site layout = a new pure `parse_<layout>` function + an entry in
  `PARSERS` + an HTML fixture + a test. Parsers must be pure (no network) so
  tests stay offline; network I/O lives in `soccer_scraper.py`.
- `analysis/cleaning.qmd` depends on `data/input/teams.csv` columns 1–4 and on
  the `PLAYER_FIELDS` order. Appending CSV columns is safe; do not reorder
  or rename the first four teams columns or the roster output columns.

## Dependencies

Python via `uv` (`pyproject.toml`): `requests`, `beautifulsoup4`, `tldextract`,
`cloudscraper`, `playwright` (pinned to 1.56, as in the siblings); the default
dev and editor groups add `pytest` and `flask`. R (cleaning.qmd):
`tidyverse`, `janitor`, `postmastr`, `usdata`, `rvest`.
