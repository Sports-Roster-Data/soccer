# College Soccer Rosters

Scripts and data for collecting, cleaning, and analyzing NCAA **men's and
women's** college soccer rosters (Divisions I, II, and III). One unified Python
scraper pulls roster data from official team websites; an R/Quarto notebook
merges and standardizes it for analysis.

## Quick start

```bash
uv sync
uv run shot-scraper install          # one-time: Chromium for JavaScript-rendered sites

# Scrape a season (women's shown; use --sport men and add --division I/II/III for men's)
uv run python -m rosters --sport women --season 2026

# Re-scrape only certain teams (merges into the existing season file)
uv run python -m rosters --sport women --season 2026 --team 746 110

# Run the test suite (offline)
uv run pytest
```

Output lands in `data/raw/csv/` and `data/raw/json/` as
`rosters_<season>[_<division>].csv` (men's) or `rosters_wsoc_<season>...`
(women's), plus `_zero_players` / `_failed` diagnostic reports.

## How it works

- Team lists live in `data/input/teams.csv` (men's) and
  `data/input/teams_wsoc.csv` (women's). Per-team quirks — URL format, whether
  the site needs a JavaScript render — are columns in those files, not code.
- The scraper fetches each roster page, escalating from a plain request to a
  curl fallback (for bot-protected sites) to a headless-browser render when
  needed, then probes a list of layout parsers and keeps the first that
  produces a roster.
- See `CLAUDE.md` for the package layout and internals.

## Output data dictionary

| column | description |
|---|---|
| `ncaa_id` | NCAA team id |
| `team` | team name |
| `season` | season year (e.g. `2026`) |
| `division` | `I`, `II`, or `III` |
| `jersey` | jersey number |
| `name` | player name |
| `position` | normalized to `GK` / `D` / `M` / `F` where possible |
| `height` | as published (imperial or metric) |
| `class` | academic year (Freshman … Graduate) |
| `major` | major, when listed |
| `hometown` | hometown as published |
| `high_school` | high school, when separable |
| `previous_school` | previous college, when listed |
| `url` | player profile URL |

## Women's soccer: rosters + games + game logs

The `wsoc` CLI (modeled on the `vb` CLI in the women's-volleyball repo)
wraps the roster scraper and adds Sidearm livestats game downloads and
per-season, per-division game log CSVs:

```bash
# Rosters (wraps `python -m rosters --sport women`; season 2025 = academic year 2025-26)
uv run python -m wsoc scrape -s 2025[-d I -teams 26172 -url https://.../roster.aspx]

# Game livestats JSON -> data/games-wsoc/<season>/<ncaa_id>-<slug>/<game_id>.json
uv run python -m wsoc games -s 2025 [-d I] [-teams 26172] [--skip-existing]

# Game log CSV -> data/game-logs/wsoclogs{YY}_{i|ii|iii}.csv
uv run python -m wsoc logs -s 2025 -d I
```

Game logs follow the NCAAWomensSoccerData matchstats schema (one row per
team per game, opponent totals under `defensive_` prefixes) plus offsides,
saves, half scores and opponent ids. Every downloaded game is date-checked
against the season window, so wrong-season games served by slug-ignoring
sites never leak into a season's log.

Roster team coverage spans all three divisions. Division I rows were
compiled first (`division` backfilled from the women's-basketball team
table); D-II/D-III teams were gathered from ncaa.com school pages via
`scripts/collect_wsoc_teams.py` (division, nickname, official athletics
domain, with the women's-soccer URL verified per school). That script also
has `--audit` (division drift check) and `--repair` modes, and is safe to
rerun. A handful of rows still need manual attention — teams whose site
doesn't use a `/sports/<slug>` path (flagged in `notes`) and three
collected D-III schools with no `ncaa_id` in any local source.

## Cleaning and analysis

`analysis/cleaning.qmd` (R/Quarto) merges the scraped CSVs, standardizes
positions/classes/heights, parses hometown/state, and identifies international
players. Render with `quarto render analysis/cleaning.qmd`.

## License

Intended for educational and research purposes.
