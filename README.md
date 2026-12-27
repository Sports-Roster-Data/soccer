# College Soccer Rosters

Scripts and data for collecting, correcting, and analyzing NCAA **men's and
women's** college soccer rosters (Divisions I, II, and III), plus women's
soccer game data. The scraper shares its architecture with the lacrosse and
field-hockey roster repositories. Both sports use one implementation,
`src/soccer_scraper.py`; `src/wsoccer_roster_scraper.py` and
`src/msoccer_roster_scraper.py` are thin entry points.

## Quick start

```bash
uv sync
uv run playwright install chromium    # one-time: browser used for fetching

# Scrape a season (default: the one sites show now); add --division I/II/III to narrow it
uv run src/wsoccer_roster_scraper.py --season 2026
uv run src/msoccer_roster_scraper.py --season 2026

# Re-scrape certain teams and rebuild the season file
uv run src/wsoccer_roster_scraper.py --season 2026 --team 746 110 --refresh

# Try a change without touching data/raw
uv run src/msoccer_roster_scraper.py --season 2026 --limit 5 --output-dir /tmp/soccer-test

uv run pytest                         # offline
```

A soccer season is named for its fall: season 2026 is academic year 2026-27.

## Output

`{sport}` is `wsoc` or `msoc`.

- `data/raw/teams/{sport}_{ncaa_id}_{season}.json` — one cache per team; the
  canonical data
- `data/raw/csv/rosters_{sport}_{season}.csv` and `data/raw/json/…json` — every
  player, rebuilt from the caches
- `data/raw/reports/` — coverage by division, teams with zero players, failed
  teams, and profile-backfill progress

While a season is still being collected, a `--division I` run publishes
`rosters_{sport}_{season}_I.*`. Once every team in the manifest has a cache, runs
publish the whole-season file instead.

| column | description |
|---|---|
| `ncaa_id` | NCAA school id (the same for a school's men's and women's teams) |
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

### Seasons collected before this layout

Women's 2015 and 2021–2026 and men's 2015 and 2025 were imported from the
earlier season CSVs. Their caches carry `imported_from` and have no fetch time,
source URL or season verification. Two things to know about them:

- The women's 2015–2025 files had no division. It was filled from the current
  `teams_wsoc.csv`, so a school that has since changed division shows its
  current one.
- Zero players may mean a failed fetch, because the earlier scraper recorded
  both the same way. The next scrape retries those teams and keeps the rest
  until you pass `--refresh`.

## Team manifests

`data/input/teams_wsoc.csv` and `data/input/teams.csv` (men's) list the expected
teams. A completed season has its own copy,
`data/manifests/teams_{sport}_{season}.csv`, which is used when it exists.

Columns are `team,url,ncaa_id,division,url_format,requires_js,notes`, and these
optional ones: `roster_url` (an exact roster page), `platform`,
`division_{year}` (that season's division), `first_season`, `last_season`.
`url_format` records an unusual roster URL shape; leave it empty to detect it.
`requires_js` is documentation now that every page is rendered in a browser.

Teams with no URL count as uncovered (`no_url`). Rows with no `ncaa_id` are
skipped with a warning; three women's D-III schools are in that state.

### Repairing manifest URLs

`src/discover_teams.py` finds missing or dead URLs from the athletics sites in
the NCAA Membership Directory:

```bash
# 1. The directory answers scripts with HTTP 403, so open
#    https://web3.ncaa.org/directory/api/directory/memberList?type=12&sportCode=WSO
#    (MSO for men's) in a browser, save the JSON, and import it.
uv run src/discover_teams.py import --sport wsoc --from-file ~/Downloads/memberList.json
# 2. Find the sport's page on each official site (or use --team ID, or --exceptions CSV)
uv run src/discover_teams.py resolve --sport wsoc --season 2026 --missing-url
# 3. Review data/manifests/url_resolution_wsoc_2026.json, then update the manifest
uv run src/discover_teams.py apply --sport wsoc --season 2026
```

`scripts/collect_wsoc_teams.py` is the older collector that built the women's
D-II and D-III rows from ncaa.com; it also has `--audit` and `--repair` modes.

## How scraping works

- Pages are rendered in headless Chromium (`--fetch auto`, the default, falls
  back to plain HTTP when no browser is available; `--fetch browser` and
  `--fetch requests` force one). Concurrency is capped globally
  (`--concurrency`, 6) and per site (`--per-host`, 3).
- Several roster URL shapes are tried in turn. **A page that names another
  season is never saved**, a bare `/roster` page counts only if it names the
  season, and past seasons use season-specific URLs only.
- The first layout parser that finds players wins. WMT sites that expose a JSON
  API are read from it.
- Player profile pages fill in missing hometown, high school, previous school
  and position for newly scraped teams (`--profiles missing|always|never`). A
  link that redirects away from the player is ignored. Use the backfiller for gaps
  in cached teams; `always` also revisits them.
- Finished teams are served from their cache, so an interrupted run resumes.
  Failures and teams with zero players are retried. `--refresh` re-scrapes everything selected. When a
  re-scrape finds no players, the team's earlier roster is kept, listed under
  `failed_refreshes` in the coverage report, and retried by the next run.

`src/parallel_scrape.py` splits a manifest across several processes, for full
refreshes into a staging directory.

## Refreshing a whole season

```bash
STAGE=data/staging/wsoc-2026          # ignored by git
uv run src/parallel_scrape.py --sport wsoc --season 2026 --output-dir "$STAGE" --workers 4
uv run src/backfill_profile_details.py --sport wsoc --season 2026 --output-dir "$STAGE"
uv run src/roster_publication.py validate --sport wsoc --season 2026 --raw-dir "$STAGE" --strict
uv run src/roster_publication.py promote --sport wsoc --season 2026 \
  --source "$STAGE" --dest data/raw --strict
```

`promote` checks everything before writing and restores the destination if a
write fails. `roster_publication.py rebuild` regenerates a season's files from
its caches (`rebuild-historical` for completed seasons); `validate` checks that
caches, files and reports agree.

Under `--strict`, every team needs a roster. List teams that can't be collected
in `data/manifests/coverage_exceptions_{sport}_{season}.csv` (`org_id`, `season`,
`reason`, `review_date`, …) and add `--coverage-exceptions <csv>
--allow-partial`; the season is then marked `partial`.

The backfiller is resumable. Use `--retry-no-values`, `--retry-field
high_school` or `--retry-all` to revisit pages, and `--normalize-only` to repair
school fields without fetching.

## Correcting rosters

Direct edits to the season CSV or JSON are lost at the next rebuild. Use the
editor instead:

```bash
uv run editor/app.py                  # then open http://127.0.0.1:5051
```

Click cells to edit them, or select rows that aren't players and delete them.
Every batch needs a note and can be undone. Changes are logged in
`corrections/corrections_{sport}_{season}.csv` and re-applied by every scrape
and rebuild; the caches stay as scraped. Commit the log together with the
rebuilt files.

## Women's soccer games and stats

```bash
uv run python -m wsoc scrape -s 2026 -d I      # rosters, through the same scraper
# Game livestats JSON -> data/games-wsoc/<season>/<ncaa_id>-<slug>/<game_id>.json
uv run python -m wsoc games -s 2026 -d I --skip-existing
# Game log CSVs -> data/game-logs/
uv run python -m wsoc logs -s 2026 -d I --all --validate
# Per-90 rates, goal timing, class and hometown minutes -> data/output/
uv run python -m wsoc stats -s 2026 -d I
```

Game logs follow the NCAAWomensSoccerData matchstats schema (one row per team
per game, opponent totals under `defensive_` prefixes) plus offsides, saves,
half scores and opponent ids. Every downloaded game is date-checked against the
season window, so wrong-season games served by slug-ignoring sites never leak
into a season's log.

## Cleaning and analysis

`analysis/cleaning.qmd` (R/Quarto) merges the scraped CSVs, standardizes
positions/classes/heights, parses hometown/state, and identifies international
players. Render with `quarto render analysis/cleaning.qmd`.

## License

Intended for educational and research purposes.
