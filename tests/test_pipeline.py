"""Layouts shared with the sibling sports, and what the scraper does with a fetched page.

Both run a page through StandardScraper with a canned fetcher, so the season
check, the staff filter and the hometown split apply as they do in a real run.
"""
import pytest
from bs4 import BeautifulSoup

import soccer_scraper as ss
from helpers import team_row

BASE = 'https://t.test/sports/womens-soccer'
TEAM = team_row(url=BASE)


class Pages:
    """Serves the given pages and answers 404 for anything else."""

    def __init__(self, pages):
        self.pages, self.requested = pages, []

    def fetch_many(self, items, wait_selector=None, **_):
        self.requested += [url for url, _referer in items]
        return [(200, self.pages[url], url) if url in self.pages else (404, '', url)
                for url, _referer in items]

    def close(self):
        pass


def scrape(pages, team=TEAM, season='2026'):
    fetcher = Pages(pages)
    scraper = ss.StandardScraper(fetcher=fetcher, profiles_mode='never')
    return scraper.scrape_rosters([team], season, 'wsoc')[0], fetcher.requested


@pytest.fixture(autouse=True)
def season_2026_is_current(monkeypatch):
    monkeypatch.setattr(ss, 'DEFAULT_SEASON', '2026')


def page(body, title="2026 Women's Soccer Roster"):
    return f'<html><head><title>{title}</title></head><body>{body}</body></html>'


def parse(body):
    result, _ = scrape({f'{BASE}/roster/2026': page(body)})
    assert result.status == 'ok', result
    return result.players


def summary(player):
    return (player.name, player.jersey, player.position, player.year, player.hometown, player.high_school)


# --- layouts ----------------------------------------------------------------------

JANE = ('Jane Doe', '7', 'M', 'Junior', 'Darien, CT', 'Darien HS')


def labeled(*pairs):
    prefix = 'profile-field-content'
    return ''.join(f'<span class="{prefix}"><b class="{prefix}__title">{label}</b>'
                   f'<b class="{prefix}__value">{value}</b></span>' for label, value in pairs)


FIELDS = labeled(('Class', 'Jr.'), ('Hometown', 'Darien, CT'),
                 ('High School', 'Darien HS'))

LAYOUTS = {
    'modern_cards': f"""<div class="roster-card-item"><span class="roster-card-item__jersey-number">#7</span>
        <a class="roster-card-item__title-link" href="/roster/jane-doe/1">Jane Doe</a>
        <div class="roster-card-item__position">Midfielder</div>{FIELDS}</div>""",
    'player_list': f"""<ul><li class="player-list-item"><span class="player-list-item__jersey-number">7</span>
        <a class="player-list-item__title-link" href="/roster/jane-doe/1">Jane Doe</a>
        <span class="player-list-item__position">Midfielder</span>{FIELDS}</li></ul>""",
    'modern_list': """<ul><li class="roster-list-item"><span class="roster-list-item__jersey-number">7</span>
        <a class="roster-list-item__title" href="/roster/jane-doe/1">Jane Doe</a>
        <span class="roster-player-list-profile-field roster-player-list-profile-field--position">MF</span>
        <span class="roster-player-list-profile-field roster-player-list-profile-field--class-level">Jr.</span>
        <span class="roster-player-list-profile-field roster-player-list-profile-field--hometown">Darien, CT</span>
        <span class="roster-player-list-profile-field roster-player-list-profile-field--high-school">Darien HS</span>
        </li></ul>""",
    'person_cards': """<section class="s-person-card"><a href="/roster/jane-doe/1"><h3>Jane Doe</h3></a>
        <span class="s-stamp__text"><span class="sr-only">Jersey Number</span>7</span>
        <span><span class="sr-only">Position</span>Midfielder</span>
        <span><span class="sr-only">Academic Year</span>Jr.</span>
        <span><span class="sr-only">Hometown</span>Darien, CT</span>
        <span><span class="sr-only">High School</span>Darien HS</span></section>""",
    'wmt_table_bios': """<table><tr><td><div class="roster-table-bio">
        <span class="roster-table-bio__number">7</span>
        <a class="roster-table-bio__title-link" href="/roster/season/2026-27/player/jane-doe">Jane Doe</a>
        <strong class="roster-table-bio__position">Midfielder</strong>
        <div class="profile-fields-item"><small class="profile-fields-item__label">Class</small>
        <span class="profile-fields-item__value">Jr.</span></div>
        <div class="profile-fields-item"><small class="profile-fields-item__label">Hometown</small>
        <span class="profile-fields-item__value">Darien, CT</span></div>
        <div class="profile-fields-item"><small class="profile-fields-item__label">High School</small>
        <span class="profile-fields-item__value">Darien HS</span></div></div></td></tr></table>""",
    'presto_data_fields': """<table><tr><td data-field="number"><span class="label">No.:</span> 7</td>
        <th data-field="first_name: :last_name"><a href="/sports/wsoc/2026-27/bios/doe_jane">Jane Doe</a></th>
        <td data-field="position">MF</td><td data-field="year">Jr.</td>
        <td data-field="hometown">Darien, CT / Darien HS</td></tr></table>""",
    'presto_header_table': """<table><tr><th scope="col">No.</th><th scope="col">Name</th>
        <th scope="col">Pos.</th><th scope="col">Yr.</th><th scope="col">Hometown/High School</th></tr>
        <tr><td>7</td><th scope="row"><a href="/sports/wsoc/2026-27/bios/doe_jane">Jane Doe</a></th>
        <td>MF</td><td>Jr.</td><td>Darien, CT / Darien HS</td></tr></table>""",
    'presto_player_cards': """<li class="player-card"><span class="number">7</span>
        <a href="/sports/wsoc/2026-27/bios/doe_jane"><span class="pl-name">Jane Doe</span></a>
        <ul class="bio-data"><li>Position: MF</li><li>Year: Jr.</li><li>Hometown: Darien, CT</li>
        <li>High School: Darien HS</li></ul></li>""",
}


@pytest.mark.parametrize('layout', LAYOUTS)
def test_shared_layouts(layout):
    player, = parse(LAYOUTS[layout])
    assert summary(player) == JANE
    assert player.url.startswith('https://t.test/')


def test_presto_player_without_a_number_is_kept():
    row = LAYOUTS['presto_data_fields'].removeprefix('<table>').removesuffix('</table>')
    unnumbered = row.replace(' 7</td>', '</td>').replace('Jane Doe', 'New Player')
    assert [(p.name, p.jersey) for p in parse(f'<table>{row}{unnumbered}</table>')] == \
        [('Jane Doe', '7'), ('New Player', '')]


def classic(name='Jane Doe', href='/sports/womens-soccer/roster/jane-doe/1', hometown='Darien, CT / Darien HS'):
    return f"""<ul><li class="sidearm-roster-player">
      <span class="sidearm-roster-player-jersey-number">7</span><h3><a href="{href}">{name}</a></h3>
      <div class="sidearm-roster-player-position"><span class="text-bold">MF</span></div>
      <span class="sidearm-roster-player-academic-year">Jr.</span>
      <span class="sidearm-roster-player-hometown">{hometown}</span></li></ul>"""


# --- after parsing ------------------------------------------------------------------

def test_combined_hometown_is_split():
    player, = parse(classic())
    assert (player.hometown, player.high_school) == ('Darien, CT', 'Darien HS')


def test_slash_in_a_place_name_is_not_a_school():
    player, = parse(classic(hometown='Minneapolis/St. Paul, Minn.'))
    assert (player.hometown, player.high_school) == ('Minneapolis/St. Paul, Minn.', '')


@pytest.mark.parametrize('section', ['staff', 'coaches'])
def test_staff_profiles_are_not_players(section):
    body = classic() + classic('Coach Joe', f'/sports/womens-soccer/roster/{section}/coach-joe/9')
    assert [player.name for player in parse(body)] == ['Jane Doe']


# --- season checks and URL fallback -----------------------------------------------------

def test_wrong_season_page_is_never_saved():
    result, requested = scrape({f'{BASE}/roster/2026': page(classic(), '2025 Soccer Roster')})
    assert (result.status, result.players) == ('season_mismatch', [])
    assert len(requested) > 1  # other URL forms were tried


def test_bare_roster_needs_the_page_to_name_the_season():
    undated, _ = scrape({f'{BASE}/roster': page(classic(), 'Roster')})
    assert undated.status == 'season_unverified'
    dated, _ = scrape({f'{BASE}/roster': page(classic(), '2026 Roster')})
    assert (dated.status, dated.season_verification) == ('ok', 'matched')


def test_undated_page_at_a_season_url_is_accepted():
    result, _ = scrape({f'{BASE}/2026-27/roster': page(classic(), 'Roster')})
    assert (result.status, result.season_verification) == ('ok', 'url_only')


def test_past_season_does_not_fall_back_to_the_current_roster():
    result, requested = scrape({f'{BASE}/roster': page(classic(), 'Roster')}, season='2024')
    assert result.status == 'http_error'
    assert f'{BASE}/roster' not in requested


def test_unparsed_page_is_reported_over_a_later_404():
    result, _ = scrape({f'{BASE}/roster/2026': page('<p>Coming soon</p>')})
    assert result.status == 'unsupported'


def test_team_without_url_is_reported_not_fetched():
    result, requested = scrape({}, team_row(url=''))
    assert (result.status, requested) == ('no_url', [])


@pytest.mark.parametrize('title, expected', [
    ("2026 Women's Soccer Roster", 'matched'), ('2026-27 Roster', 'matched'),
    ('2025-26 Roster', 'mismatch'), ('2025 Roster', 'mismatch'), ('Roster', 'unknown')])
def test_season_verifier(title, expected):
    assert ss.SeasonVerifier.classify(BeautifulSoup(page('', title), 'html.parser'), '2026') == expected


@pytest.mark.parametrize('headings, expected', [
    # Other content on the page can't rule the roster out
    ('<h1>Roster</h1><h2>2025 Schedule</h2>', 'unknown'),
    ('<h3>Soccer signs 2028 class</h3>', 'unknown'),
    # The page's own headings can
    ('<h1>2025 Women\u2019s Soccer</h1>', 'mismatch'),
    ('<h2>2025 Roster</h2>', 'mismatch'),
    ("<h2>2025-26 Women's Soccer</h2>", 'mismatch'),
    # ... and outweigh a sidebar that names the requested season
    ('<h2>2025 Roster</h2><h3>2026 Schedule</h3>', 'mismatch'),
    ('<h2>2026 Roster</h2><h3>2025 Results</h3>', 'matched')])
def test_season_verifier_headings(headings, expected):
    html = BeautifulSoup(page(headings, "Women's Soccer"), 'html.parser')
    assert ss.SeasonVerifier.classify(html, '2026') == expected


def test_sidebar_year_does_not_reject_a_season_url():
    sidebar = page(classic() + '<h2>2028 Schedule</h2>', "Women's Soccer Roster")
    result, _ = scrape({f'{BASE}/roster/2026': sidebar})
    assert (result.status, result.season_verification) == ('ok', 'url_only')
    result, _ = scrape({f'{BASE}/roster': sidebar})
    assert result.status == 'season_unverified'


def test_wmt_api_roster_is_requested_for_the_sport(monkeypatch):
    body = '<script>"/website-api/player-rosters?filter[roster_id]=1"</script>'
    calls = []
    monkeypatch.setattr(ss.parsers, 'build_oas_api_url', lambda text: 'https://placeholder/website-api/x')
    monkeypatch.setattr(ss.parsers, 'parse_oas_payload', lambda payload, *args, roster_slug: (
        calls.append((payload, roster_slug)) or [ss.Player(team_id=1, team='T', season='2026', name='A')]))

    class Session:
        def get(self, url, timeout):
            calls.append(url)
            return type('R', (), {'raise_for_status': lambda s: None, 'json': lambda s: {'data': []}})()

    scraper = ss.StandardScraper(fetcher=Pages({f'{BASE}/roster/2026': page(body)}), profiles_mode='never')
    scraper.session = Session()
    result, = scraper.scrape_rosters([TEAM], '2026', 'wsoc')
    assert result.status == 'ok'
    assert calls == ['https://t.test/website-api/x', ({'data': []}, 'womens-soccer')]


# --- Sidearm's unlabeled custom slot --------------------------------------------------

def custom_slot_player(profile_fields):
    """A Delaware Valley-style row, whose custom1 span has no label, and its profile."""
    roster = (
        '<ul><li class="sidearm-roster-player"><span class="sidearm-roster-player-jersey-number">0</span>'
        f'<h3><a href="{BASE}/roster/jenelle-frye/1">Jenelle Frye</a></h3>'
        '<div class="sidearm-roster-player-position"><span class="text-bold">GK</span>'
        '<span class="sidearm-roster-player-custom1">Animal Science</span></div>'
        '<span class="sidearm-roster-player-academic-year">Jr.</span>'
        '<span class="sidearm-roster-player-hometown">Shamokin, Pa.</span>'
        '<span class="sidearm-roster-player-highschool">Line Mountain</span></li></ul>')
    profile = '<ul>' + ''.join(
        f'<li><span class="sidearm-roster-player-field-label">{label}</span><span>{value}</span></li>'
        for label, value in profile_fields) + '</ul>'
    pages = Pages({f'{BASE}/roster/2026': page(roster), f'{BASE}/roster/jenelle-frye/1': page(profile)})
    scraper = ss.StandardScraper(fetcher=pages)
    players = scraper.scrape_rosters([TEAM], '2026', 'wsoc')[0].players
    scraper.enrich_profiles(players)
    return players[0].to_dict()


@pytest.mark.parametrize('profile_fields, major, previous_school', [
    ([('Major', 'Animal Science')], 'Animal Science', ''),
    ([('Previous School', 'Rider'), ('Major', 'Animal Science')], 'Animal Science', 'Rider'),
    ([('Height', '5-4')], '', 'Animal Science'),  # nothing says what it is: keep it
])
def test_profile_label_settles_the_custom_slot(profile_fields, major, previous_school):
    player = custom_slot_player(profile_fields)
    assert (player['major'], player['previous_school']) == (major, previous_school)
    assert 'previous_school_unlabeled' not in player


def test_confirmed_majors_settle_the_slot_for_the_whole_team():
    def player(team_id, name, slot, unlabeled=True):
        return ss.Player(team_id=team_id, team='T', season='2026', name=name, position='M', hometown='X',
                         high_school='Y', previous_school=slot, previous_school_unlabeled=unlabeled,
                         url=f'{BASE}/roster/{name}/{team_id}')

    def profile(major):
        return f'<span class="sidearm-roster-player-field-label">Major</span><span>{major}</span>'

    majors = [player(1, 'ann', 'Biology'), player(1, 'bea', 'Nursing'), player(1, 'cat', 'Undeclared'),
              player(1, 'dee', 'Art'), player(1, 'eve', 'Rider', unlabeled=False)]
    clubs = [player(2, 'fay', 'Solar FC'), player(2, 'gia', 'FC Delco')]
    pages = Pages({majors[0].url: profile('Biology'), majors[1].url: profile('Nursing'),
                   majors[2].url: profile('Accounting'), majors[3].url: '<p></p>',
                   clubs[0].url: profile('History'), clubs[1].url: '<p></p>'})
    ss.StandardScraper(fetcher=pages).enrich_profiles(majors + clubs)
    assert [(p.major, p.previous_school) for p in majors] == [
        ('Biology', ''), ('Nursing', ''), ('Undeclared', ''), ('Art', ''), ('', 'Rider')]
    assert [(p.major, p.previous_school) for p in clubs] == [('History', 'Solar FC'), ('', 'FC Delco')]


def test_custom_slot_that_names_itself_a_major():
    """Idaho labels the slot; a transfer has a tagged previous school as well."""
    def item(name, extra=''):
        return (f'<li class="sidearm-roster-player"><h3><a href="{BASE}/roster/{name}/1">{name}</a></h3>'
                '<span class="sidearm-roster-player-jersey-number">7</span>'
                f'<span class="sidearm-roster-player-custom1">Major: Criminology</span>{extra}</li>')

    transfer = '<span class="sidearm-roster-player-previous-school">Oklahoma</span>'
    players = parse(f'<ul>{item("mia")}{item("jaycee", transfer)}</ul>')
    assert [(p.major, p.previous_school) for p in players] == [('Criminology', ''), ('Criminology', 'Oklahoma')]
