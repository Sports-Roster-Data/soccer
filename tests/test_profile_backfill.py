"""Player profile pages: field parsing, enrichment, and the backfill run."""
import json

import pytest
from bs4 import BeautifulSoup

import backfill_profile_details as backfill
import soccer_scraper as ss
from conftest import FIXTURES
from helpers import player_row, team_row, write_cache, write_manifest
from roster_fields import FieldExtractors, Player, parse_player_profile

BIO = (FIXTURES / 'bio' / 'sidearm_dl.html').read_text()


class FakeFetcher:
    def __init__(self, html=BIO, status=200, final_url=None):
        self.html, self.status, self.final_url, self.urls = html, status, final_url, []

    def fetch_many(self, items, wait_selector=None, **_):
        self.urls += [url for url, _referer in items]
        return [(self.status, self.html, self.final_url or url) for url, _referer in items]

    def close(self):
        pass


def parsed(html, **fields):
    row = player_row(**fields)
    parse_player_profile(BeautifulSoup(html, 'html.parser'), row)
    return row


def player(**overrides):
    return Player(**{'team_id': 392, 'team': 'Maryland', 'season': '2025', 'name': 'A',
                     'url': 'https://umterps.com/sports/womens-soccer/roster/x/1', **overrides})


# --- parsing --------------------------------------------------------------------

def test_sidearm_bio_page():
    row = parsed(BIO)
    assert row['high_school'] == 'Our Lady of Good Counsel'
    assert row['previous_school'] == 'Boston College'


def test_page_without_fields_changes_nothing():
    assert parsed('<p>no fields here</p>') == player_row()


def test_existing_values_are_kept():
    assert parsed(BIO, high_school='Existing HS')['high_school'] == 'Existing HS'


@pytest.mark.parametrize('label, value, expected', [
    ('Highschool:', 'North Babylon', ('North Babylon', '')),
    ('Previous School:', 'Drexel', ('', 'Drexel')),
    # A high school listed under "Previous School" is still a high school.
    ('Previous School:', 'Conestoga High School', ('Conestoga High School', '')),
])
def test_school_label_variants(label, value, expected):
    row = parsed(f'<dl><dt>{label}</dt><dd>{value}</dd></dl>')
    assert (row['high_school'], row['previous_school']) == expected


@pytest.mark.parametrize('previous, expected', [
    # Colleges stay put
    *[(name, ('', name)) for name in (
        'U.S. Air Force Academy', 'Air Force Academy', 'United States Military Academy',
        'Massachusetts Maritime Academy', 'Colorado School of Mines', 'Rhode Island School of Design',
        'Academy of Art University', 'Toulouse School of Management', 'Copenhagen Business School',
        'Air Force Academy / Denver', 'Academy of Art University/ City College of SF')],
    # High schools move, however college-like the name
    *[(name, (name, '')) for name in (
        'IMG Academy', 'Punahou School', 'Webb School of Knoxville', 'Missouri Military Academy',
        'Academy of Holy Angels', 'University School of Milwaukee', 'Air Force Academy High School',
        'Palm Harbor University High School', 'Northwestern Jr/Sr High School')],
    # Combined values are split in either order
    ('Twin Valley HS / Liberty', ('Twin Valley HS', 'Liberty')),
    ('Boise State / Vallvue HS', ('Vallvue HS', 'Boise State')),
    ('Colorado School of Mines / Vallvue HS', ('Vallvue HS', 'Colorado School of Mines')),
    ('Illinois State/Cincinnati/Lower Merion HS', ('Lower Merion HS', 'Illinois State/Cincinnati')),
    ('Wylie HS (Hill College)', ('Wylie HS', 'Hill College')),
])
def test_high_schools_listed_as_previous_schools(previous, expected):
    row = player_row(previous_school=previous)
    FieldExtractors.reclassify_high_school_from_previous(row)
    assert (row['high_school'], row['previous_school']) == expected


def test_wmt_profile_fields():
    row = parsed("""<div class="profile-fields-item"><small class="profile-fields-item__label">Hometown</small>
      <span class="profile-fields-item__value">Hampton, N.H.</span></div>""")
    assert row['hometown'] == 'Hampton, N.H.'


def test_high_school_named_in_biography_prose():
    row = parsed('<p><strong>High School:</strong> Three-year starter at Severna Park High School.</p>')
    assert row['high_school'] == 'Severna Park High School'


# --- enrichment during a scrape ---------------------------------------------------

@pytest.mark.parametrize('mode, complete, fetched', [
    ('missing', False, True), ('missing', True, False), ('always', True, True), ('never', False, False)])
def test_profiles_mode_decides_which_pages_are_fetched(mode, complete, fetched):
    fetcher = FakeFetcher()
    details = dict(hometown='A', high_school='B', previous_school='C', position='D') if complete else {}
    subject = player(**details)
    ss.StandardScraper(fetcher=fetcher, profiles_mode=mode).enrich_profiles([subject])
    assert bool(fetcher.urls) is fetched
    if not complete and fetched:
        assert subject.high_school == 'Our Lady of Good Counsel'


@pytest.mark.parametrize('final, same', [
    ('https://new.test/sports/womens-soccer/roster/jane-doe/8718', True),
    ('https://a.test/sports/womens-soccer/roster/jane-smith/8718', True),
    ('https://a.test/sports/womens-soccer/roster/season/2026/player/jane-doe/', True),
    ('https://a.test/sports/womens-soccer/roster', False),
    ('https://a.test/sports/womens-soccer/roster/2026', False),
    ('https://a.test/', False)])
def test_is_player_page(final, same):
    assert ss.is_player_page('https://a.test/sports/womens-soccer/roster/jane-doe/8718', final) is same


def test_redirected_profile_does_not_fill_the_player():
    subject = player()
    fetcher = FakeFetcher(final_url='https://umterps.com/sports/womens-soccer/roster')
    ss.StandardScraper(fetcher=fetcher).enrich_profiles([subject])
    assert subject.high_school == ''


# --- backfill -----------------------------------------------------------------------

@pytest.fixture
def dataset(tmp_path, monkeypatch):
    manifest = write_manifest(tmp_path / 'teams.csv',
                              'Team 1001,https://site1001.test/sports/womens-soccer,1001,I,')

    def run(players=None, fetcher=None, **options):
        if players is not None:
            write_cache(tmp_path, team_row(), players)
        monkeypatch.setattr(backfill, 'build_fetcher', lambda mode, **_: fetcher or FakeFetcher())
        report = backfill.ProfileBackfiller(tmp_path, '2025', sport='wsoc', teams_csv=manifest).run(**options)
        cache = json.loads((tmp_path / 'teams' / 'wsoc_1001_2025.json').read_text())
        return report['summary'], cache['players']
    return run


URL = 'https://site1001.test/roster/p/'


def test_backfill_fills_blank_fields_once(dataset):
    summary, (row,) = dataset([player_row(url=URL + '1', hometown='X')])
    assert summary['updated'] == 1
    assert (row['hometown'], row['high_school']) == ('X', 'Our Lady of Good Counsel')
    fetcher = FakeFetcher()
    summary, _ = dataset(fetcher=fetcher)
    assert (summary['not_needed'], fetcher.urls) == (1, [])


def test_backfill_remembers_pages_with_no_values(dataset):
    summary, _ = dataset([player_row(url=URL + '1')], FakeFetcher('<html></html>'))
    assert summary['no_values'] == 1
    fetcher = FakeFetcher()
    dataset(fetcher=fetcher)
    assert fetcher.urls == []
    summary, _ = dataset(fetcher=fetcher, retry_field='high_school')
    assert summary['updated'] == 1


def test_backfill_ignores_redirected_profiles(dataset):
    fetcher = FakeFetcher(final_url='https://site1001.test/roster')
    summary, (row,) = dataset([player_row(url=URL + '1')], fetcher)
    assert (summary['no_values'], row['high_school']) == (1, '')


def test_normalize_only_moves_misfiled_high_schools_without_fetching(dataset):
    fetcher = FakeFetcher()
    summary, (row,) = dataset(
        [player_row(url=URL + '1', hometown='Darien, CT', previous_school='Darien HS')],
        fetcher, normalize_only=True)
    assert (row['high_school'], row['previous_school']) == ('Darien HS', '')
    assert (summary['pending'], fetcher.urls) == (1, [])
