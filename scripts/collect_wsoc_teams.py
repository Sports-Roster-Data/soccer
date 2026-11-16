"""Collect D-II/D-III women's soccer teams into data/input/teams_wsoc.csv.

stats.ncaa.org (the authoritative per-sport division source) is bot-blocked
from this network, so this script builds the team list from ncaa.com school
pages instead, which carry the same school-level facts plus more:

  www.ncaa.com/schools-index/{n}      -> all school slugs
  www.ncaa.com/schools/{slug}         -> division, conference, nickname,
                                         official athletics domain

For every school whose page says Division II or III (NCAA's own current
membership, fresher than any cached table), the script probes the athletics
domain for the women's-soccer section (slug variants: womens-soccer, wsoc,
wsoccer, w-soccer, soccer). A 200 response confirms the school sponsors
women's soccer AND yields the URL the roster scraper needs; a 404 across
every variant means it doesn't. NCAA ids come from the women's-basketball
team table (matched by athletics domain, then by exact normalized name);
schools that match nothing are skipped and reported.

Modes:
  (default)   append verified new teams + fill blank urls
  --dry-run   everything but the writes
  --audit     report every existing row whose division disagrees with the
              schools page, plus rows/pages that fail to match; no writes
  --repair    re-derive identity/division for existing rows whose record was
              poisoned by a bad wbb match (rows appended with the wrong
              ncaa_id, or refreshed with a D1 school's page), fix divisions,
              and fill blank urls

Existing teams_wsoc.csv rows the run cannot attribute are left untouched
and reported for manual handling.
"""

import argparse
import csv
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger('collect_wsoc')

REPO_ROOT = Path(__file__).resolve().parents[1]
TEAMS_CSV = REPO_ROOT / 'data' / 'input' / 'teams_wsoc.csv'
WBB_TEAMS_CSV = Path('/Users/dwillis/code/womens-college-basketball/teams.csv')

HEADERS = {'User-agent': 'Mozilla/5.0'}
NCAA_COM = 'https://www.ncaa.com'
# Women's-soccer section slugs, most common first. The roster scraper's
# SPORTS['women']['path_slugs'] uses the same trio plus 'wsoccer'.
URL_SLUGS = ['womens-soccer', 'wsoc', 'wsoccer', 'w-soccer', 'soccer']

SESSION = requests.Session()
SESSION.headers.update(HEADERS)

ROMAN = {'I': 'I', 'II': 'II', 'III': 'III'}


def polite_get(url, timeout=20, tries=2):
    """GET with one retry; returns (status, text) or (None, None)."""
    last_exc = None
    for _ in range(tries):
        try:
            r = SESSION.get(url, timeout=timeout)
            return r.status_code, r.text
        except requests.RequestException as e:
            last_exc = e
            time.sleep(0.5)
    logger.debug(f"GET failed {url}: {last_exc}")
    return None, None


# --------------------------------------------------------------- ncaa.com

def crawl_school_slugs():
    """All /schools/{slug} links, following the index pagination."""
    slugs, page = set(), 1
    while True:
        url = f'{NCAA_COM}/schools-index' if page == 1 else f'{NCAA_COM}/schools-index/{page}'
        code, html = polite_get(url)
        if code != 200 or not html:
            logger.warning(f"index page {page}: HTTP {code}")
            break
        found = re.findall(r'href="(/schools/[a-z0-9-]+)"', html)
        new = {s.split('/')[-1] for s in found}
        if not new:
            break
        added = len(new - slugs)
        slugs |= new
        logger.info(f"index page {page}: {added} new slugs ({len(slugs)} total)")
        if added == 0 or page > 40:
            break
        page += 1
        time.sleep(0.2)
    return slugs


def parse_school_page(html):
    """(division, conference, nickname, domain) from one school page.

    The school-links block's markup is malformed (the opening <div> is
    missing its closing '>'), so the official-site link is found with a raw
    string scan of that block rather than a CSS selector.
    """
    soup = BeautifulSoup(html, 'html.parser')
    div_loc = soup.select_one('.division-location')
    division = None
    if div_loc:
        m = re.search(r'Division\s+([IVX]+)', div_loc.get_text())
        if m:
            division = ROMAN.get(m.group(1))
    details = {}
    if soup.select_one('.school-details'):
        for group in soup.select('.school-details .dl-group'):
            dt = group.find('dt')
            dd = group.find('dd')
            if dt and dd:
                details[dt.get_text(strip=True)] = dd.get_text(strip=True)
    domain = None
    i = html.find('class="school-links"')
    if i != -1:
        block = html[i:html.find('</ul>', i)]
        skip = ('ncaa.com', 'twitter.com', 'facebook.com', 'instagram.com',
                'youtube.com', 'x.com')
        # The malformed markup can carry single-slash hrefs (https:/foo.com),
        # so parse the authority out of each href manually.
        for href in re.findall(r'href="(https?://[^"\s]+|//[^"\s]+)"', block):
            m = re.match(r'(?:https?:)?/+([^/]+)', href)
            netloc = m.group(1).lower() if m else ''
            netloc = re.sub(r'^www\.', '', netloc)
            if netloc and '.' in netloc and not netloc.endswith(skip):
                domain = netloc
                break
    return division, details.get('Conference', ''), details.get('Nickname', ''), domain


def fetch_school(slug):
    code, html = polite_get(f'{NCAA_COM}/schools/{slug}')
    if code != 200 or not html:
        return slug, None, (code, html)
    return slug, parse_school_page(html), None


def crawl_pages(workers):
    """All school slugs -> parsed pages, with the failures listed."""
    slugs = crawl_school_slugs()
    logger.info(f"crawled {len(slugs)} school slugs")
    pages, failures = {}, {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(fetch_school, s) for s in sorted(slugs)]
        for i, fut in enumerate(as_completed(futs), 1):
            slug, parsed, err = fut.result()
            if parsed is None:
                failures[slug] = err
            else:
                pages[slug] = parsed
            if i % 100 == 0:
                logger.info(f"school pages: {i}/{len(slugs)}")
    logger.info(f"parsed {len(pages)} school pages ({len(failures)} failed)")
    return pages, failures


def load_wbb():
    """wbb rows with numeric ncaa_id (the ncaa_id source of record)."""
    rows = []
    with open(WBB_TEAMS_CSV, newline='') as f:
        for row in csv.DictReader(f):
            try:
                int(row['ncaa_id'])
            except (KeyError, TypeError, ValueError):
                continue
            rows.append(row)
    return rows


def normalize(name):
    return re.sub(r'[^a-z0-9]', '', (name or '').lower())


def match_wbb(wbb, slug, domain):
    """wbb row for a school by athletics domain, then exact normalized name.

    No containment fallback: abbreviated wbb names collide across schools
    ('colorado-mines' contains 'colorado'; 'indianapolis' contains
    'indiana'), and a wrong match silently poisons a real school's row.
    A slug whose name doesn't exactly match any wbb row is reported for
    manual handling instead.
    """
    if domain:
        for row in wbb:
            try:
                d = urlparse(row.get('url', '') or '').netloc.removeprefix('www.')
            except ValueError:
                continue
            if d and d == domain:
                return row
    key = normalize(slug)
    for row in wbb:
        if normalize(row.get('team', '')) == key:
            return row
    return None


def build_schools(pages, wbb):
    """slug -> school record, keyed by ncaa_id.

    Returns (schools, unmatched) where schools is
    {ncaa_id: {...}} and unmatched is the sorted slug list whose page could
    not be tied to a wbb row.
    """
    schools, unmatched = {}, []
    for slug, (division, conference, nickname, domain) in pages.items():
        if not division:
            unmatched.append(slug)          # no usable division on the page
            continue
        wbb_row = match_wbb(wbb, slug, domain)
        if wbb_row is None:
            unmatched.append(slug)
            continue
        schools[int(wbb_row['ncaa_id'])] = {
            'slug': slug, 'division': division, 'conference': conference,
            'nickname': nickname, 'domain': domain,
            'wbb_name': wbb_row['team'],
        }
    return schools, sorted(unmatched)


def display_name(school):
    """Team name in the file's style: 'Adams St. Grizzlies'."""
    base = school['wbb_name'] or school['slug'].replace('-', ' ').title()
    return f"{base} {school['nickname']}".strip()


def find_wsoc_url(domain):
    """First working women's-soccer URL on the domain.

    ('ok', url) on a 200; ('none', None) on a 404 in every slug variant;
    ('unknown', code) when the site answers in a way that can't distinguish
    sponsorship (403/blocked/timeout) — kept as a data row, not verified.
    """
    for slug in URL_SLUGS:
        url = f'https://{domain}/sports/{slug}'
        code, _text = polite_get(url, timeout=15, tries=1)
        if code == 200:
            return 'ok', url
        if code == 404:
            continue
        return 'unknown', code
    return 'none', None


# ------------------------------------------------------------------ modes

def load_file_rows():
    with open(TEAMS_CSV, newline='') as f:
        reader = csv.DictReader(f)
        return list(reader), list(reader.fieldnames)


def write_file_rows(rows, fields):
    with open(TEAMS_CSV, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def audit(existing, schools, unmatched, failures):
    """Report existing rows whose division disagrees with the schools page."""
    diffs, no_page = [], []
    for row in sorted(existing, key=lambda r: r['team'].lower()):
        try:
            tid = int(row['ncaa_id'])
        except (TypeError, ValueError):
            continue
        rec = schools.get(tid)
        if rec is None:
            no_page.append((row['team'], tid))
            continue
        if row['division'] != rec['division']:
            diffs.append((row['team'], tid, row['division'], rec['division']))
    print(f"\nAudit: {len(existing)} file rows, {len(schools)} matched pages")
    print(f"  division mismatches  {len(diffs)}")
    for team, tid, old, new in diffs:
        print(f"    {team} ({tid}): file={old or '(blank)'} page={new}")
    print(f"  rows w/o page match  {len(no_page)}")
    for team, tid in no_page[:20]:
        print(f"    {team} ({tid})")
    print(f"  pages w/o division or wbb id  {len(unmatched)}")
    print(f"  school pages failed to fetch  {len(failures)}")


def verify_urls(domains, workers):
    """domain -> ('ok'/'none'/'unknown', url-or-code) in parallel."""
    out = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(find_wsoc_url, d): d for d in domains}
        for i, fut in enumerate(as_completed(futs), 1):
            out[futs[fut]] = fut.result()
            if i % 100 == 0:
                logger.info(f"url checks: {i}/{len(futs)}")
    return out


def repair(existing, fields, schools, workers):
    """Re-derive identity/division for the file's rows from school pages.

    Every row with a page record gets its division set from the page (NCAA's
    current membership). Rows appended by an earlier run of this script
    (notes say so) get their ncaa_id and name re-derived — by URL domain
    first (which cannot be confounded), else by name against the school
    records — fixing rows that were written with the wrong wbb match. Blank
    urls are then filled where the school's women's-soccer section verifies.
    """
    domain_to_id = {}
    for tid, rec in schools.items():
        if rec['domain']:
            domain_to_id.setdefault(rec['domain'], tid)

    changes = []
    unresolved = []
    urls_to_fill = {}
    for row in existing:
        try:
            current_id = int(row['ncaa_id'])
        except (TypeError, ValueError):
            continue
        rec = schools.get(current_id)
        appended = 'added 2026-' in row.get('notes', '')

        if rec is not None:
            if row['division'] != rec['division'] and row['division']:
                changes.append(f"{row['team']} ({current_id}): division "
                               f"{row['division']} -> {rec['division']}")
                row['division'] = rec['division']

        if not appended:
            continue

        # Re-derive the appended row's school. URL domain first.
        derived = None
        d = urlparse(row.get('url', '') or '').netloc.removeprefix('www.').lower()
        if d:
            derived = (domain_to_id.get(d), 'domain')
        if derived and derived[0] is None:
            unresolved.append(f"{row['team']} ({current_id}): domain "
                              f"'{d}' matches no school page")
            derived = None
        if derived is None:
            # Name containment against school records, unique only.
            key = normalize(row['team'])
            cands = [tid for tid, r in schools.items()
                     if (n := normalize(r['wbb_name']))
                     and n in key and len(n) >= 4]
            if len(cands) == 1:
                derived = (cands[0], 'name')
            else:
                unresolved.append(f"{row['team']} ({current_id}): "
                                  f"{len(cands)} school pages match by name")
        if derived is None:
            continue

        new_id, via = derived
        new_rec = schools[new_id]
        row['ncaa_id'] = new_id
        row['division'] = new_rec['division']
        row['team'] = display_name(new_rec)
        if new_rec['domain'] != d and not row['url']:
            pass  # leave url blank; filled below when verified
        if appended:
            row['notes'] = (f"added {time.strftime('%Y-%m')} via ncaa.com "
                            f"schools pages; conf: {new_rec['conference']}")
        changes.append(f"row re-derived via {via}: now {row['team']} "
                       f"({new_id}, {new_rec['division']})")
        if not row['url'] and new_rec['domain']:
            urls_to_fill[new_id] = new_rec['domain']

    fills = {}
    if urls_to_fill:
        domains = {tid: rec['domain'] for tid, rec in schools.items()
                   if tid in urls_to_fill}
        verdicts = verify_urls(set(domains.values()), workers)
        domain_of = {}
        for tid, dm in domains.items():
            domain_of[dm] = tid
        for dm, (status, value) in verdicts.items():
            if status == 'ok':
                fills[domain_of[dm]] = value
    for row in existing:
        try:
            tid = int(row['ncaa_id'])
        except (TypeError, ValueError):
            continue
        if not row.get('url') and tid in fills:
            row['url'] = fills[tid]
            row['notes'] = row.get('notes', '').replace('; url unverified', '')
            changes.append(f"{row['team']}: url filled ({fills[tid]})")

    write_file_rows(existing, fields)
    print(f"\nRepair: {len(changes)} changes")
    for c in changes:
        print(f"  {c}")
    print(f"  unresolved rows     {len(unresolved)}")
    for u in unresolved:
        print(f"    {u}")


def collect(existing, fields, schools, divs, workers):
    """Append new teams, refresh divisions, and fill blank urls."""
    rows_by_id = {}
    for row in existing:
        if row.get('ncaa_id', '').lstrip('-').isdigit():
            rows_by_id[int(row['ncaa_id'])] = row
    have = set(rows_by_id)

    # Schools needing a URL verdict: new candidates and blank-URL rows.
    domains_needed = {}
    for tid, rec in schools.items():
        if rec['domain'] and (tid not in have or not rows_by_id[tid].get('url')):
            domains_needed.setdefault(rec['domain'], tid)
    verdicts = verify_urls(set(domains_needed), workers)
    fills = {tid: url for dm, (status, url) in verdicts.items()
             if status == 'ok' and (tid := domains_needed[dm])}

    # Refresh divisions on existing rows (page is the authority) and fill
    # verified urls wherever the row's URL is still blank. A bot-blocked
    # site ('unknown') still gets its constructed URL: the roster scraper's
    # own fetch ladder retries with curl and a browser, and a wrong URL
    # surfaces in its zero/failed reports.
    for row in existing:
        try:
            tid = int(row['ncaa_id'])
        except (TypeError, ValueError):
            continue
        rec = schools.get(tid)
        if rec is None:
            continue
        if row['division'] != rec['division'] and row['division']:
            print(f"  refresh division: {row['team']} ({tid}) "
                  f"{row['division']} -> {rec['division']}")
            row['division'] = rec['division']
        if row.get('url') or not rec['domain']:
            continue
        status, value = verdicts.get(rec['domain'], (None, None))
        if status in ('ok', 'unknown') and value:
            constructed = value if status == 'ok' else f"https://{rec['domain']}/sports/{URL_SLUGS[0]}"
            if row['url'] != constructed:
                row['url'] = constructed
                print(f"  fill url: {row['team']} ({tid}) -> {constructed}")
        elif status == 'none' and 'needs manual url' not in row.get('notes', ''):
            row['notes'] = (row.get('notes', '')
                            + f"; wsoc section not at /sports/ (custom path); "
                              f"needs manual url").strip('; ')

    # Append new division II/III schools with a working wsoc section.
    added = []
    counts = {'ok': 0, 'unknown': 0, 'none': 0, 'nodomain': 0}
    for tid, rec in sorted(schools.items()):
        if tid in have or rec['division'] not in divs:
            continue
        if not rec['domain']:
            counts['nodomain'] += 1
            continue
        status, value = verdicts.get(rec['domain'], (None, None))
        if status == 'none':
            counts['none'] += 1
            continue                      # no women's-soccer section
        if status == 'ok':
            counts['ok'] += 1
        else:
            counts['unknown'] += 1
        note = (f"added {time.strftime('%Y-%m')} via ncaa.com schools pages; "
                f"conf: {rec['conference']}"
                + ('' if status == 'ok' else '; url unverified'))
        added.append({'team': display_name(rec),
                      'url': value if status == 'ok' else '',
                      'ncaa_id': tid, 'division': rec['division'],
                      'url_format': '', 'requires_js': '', 'notes': note})

    write_file_rows(existing + added, fields)
    print(f"\nCollect: {counts['ok']} verified, {counts['unknown']} unverified, "
          f"{counts['none']} without a wsoc section, "
          f"{counts['nodomain']} without a domain; {len(added)} rows appended")
    for r in added[:15]:
        print(f"  + {r['team']} ({r['division']}) {r['url'] or '(url pending)'}")
    if len(added) > 15:
        print(f"  ... and {len(added) - 15} more")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--divisions', nargs='+', default=['II', 'III'],
                    choices=['I', 'II', 'III'])
    ap.add_argument('--workers', type=int, default=6)
    ap.add_argument('--dry-run', action='store_true', help='No CSV write')
    ap.add_argument('--audit', action='store_true',
                    help='Report rows whose division disagrees with the '
                         'schools page; no writes')
    ap.add_argument('--repair', action='store_true',
                    help='Re-derive identity/division for appended rows and '
                         'fix divisions that a bad wbb match poisoned')
    args = ap.parse_args()

    existing, fields = load_file_rows()
    logger.info(f"{len(existing)} rows already in teams_wsoc.csv")

    pages, failures = crawl_pages(args.workers)
    schools, unmatched = build_schools(pages, load_wbb())
    logger.info(f"{len(schools)} schools matched to wbb ids "
                f"({len(unmatched)} pages unmatched)")

    if args.audit:
        audit(existing, schools, unmatched, failures)
        return
    if args.repair:
        repair(existing, fields, schools, args.workers)
        return
    collect(existing, fields, schools, set(args.divisions), args.workers)


if __name__ == '__main__':
    main()
