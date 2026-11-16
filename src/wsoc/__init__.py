"""wsoc: NCAA women's soccer roster + game tooling.

Subcommands live in wsoc.cli (scrape | games | logs | list-teams). The
scrape subcommand wraps the shared rosters package (src/rosters, sport
'women'); game JSON downloading lives in wsoc.games and game log CSVs in
wsoc.logs, both ported from the vb package in womens-volleyball.
"""

__version__ = "0.1.0"
