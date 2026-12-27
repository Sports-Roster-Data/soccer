#!/usr/bin/env python3
"""Capture a roster page as a test fixture, fetched through the scraper's own
code path so the saved HTML is exactly what the parsers will see.

Usage:
    python tests/capture_fixture.py <parser_name> <label> <url> [--requests]

Example:
    python tests/capture_fixture.py table albany \\
        https://ualbanysports.com/sports/mens-soccer/roster/2025
"""
import sys
import argparse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'src'))

from soccer_scraper import build_fetcher  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / 'fixtures'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('parser_name')
    ap.add_argument('label')
    ap.add_argument('url')
    ap.add_argument('--requests', action='store_true',
                    help='plain HTTP instead of the rendered page')
    args = ap.parse_args()

    fetcher = build_fetcher('requests' if args.requests else 'browser')
    try:
        status, content, _final_url = fetcher.fetch(args.url)
    finally:
        fetcher.close()
    if status != 200 or not content:
        print(f'fetch {status} for {args.url}')
        return 1
    if isinstance(content, bytes):
        content = content.decode('utf-8', errors='replace')

    out_dir = FIXTURES / args.parser_name
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f'{args.label}.html'
    out.write_text(content)
    print(f'wrote {out} ({len(content)} bytes)')
    return 0


if __name__ == '__main__':
    sys.exit(main())
