"""wsoc: NCAA women's soccer roster + game tooling.

Subcommands live in wsoc.cli (scrape | games | logs | list-teams). The
scrape subcommand runs the women's roster scraper
(src/soccer_scraper.py); game JSON downloading lives in wsoc.games and game log CSVs in
wsoc.logs, both ported from the vb package in womens-volleyball.
"""

__version__ = "0.1.0"
