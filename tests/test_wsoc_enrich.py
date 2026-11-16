"""Offline tests for wsoc.enrich (class/hometown join onto player stats)."""
import pytest

from wsoc import enrich


def test_hometown_geo_us_states():
    assert enrich.hometown_geo('Lubbock, Texas') == ('TX', '')
    assert enrich.hometown_geo('Sykesville, Md.') == ('MD', '')
    assert enrich.hometown_geo('Temecula, Calif.') == ('CA', '')
    assert enrich.hometown_geo('Powder Springs, Ga.') == ('GA', '')
    assert enrich.hometown_geo('Irvine, CA') == ('CA', '')


def test_hometown_geo_canada_and_countries():
    assert enrich.hometown_geo('Toronto, Ontario') == ('', 'Canada')
    assert enrich.hometown_geo('Vancouver, BC') == ('', 'Canada')
    assert enrich.hometown_geo('London, England') == ('', 'England')
    assert enrich.hometown_geo('São Paulo, Brazil') == ('', 'Brazil')
    assert enrich.hometown_geo('Stockholm') == ('', '')      # no country part
    assert enrich.hometown_geo('') == ('', '')


def test_hometown_geo_uk_and_dc():
    # "DC" is a state form; "London, UK" is a country alias.
    assert enrich.hometown_geo('Washington, DC') == ('DC', '')
    assert enrich.hometown_geo('London, UK') == ('', 'United Kingdom')


def test_fifa_countries_loaded():
    countries = enrich.fifa_countries()
    assert countries.get('brazil') == 'Brazil'
    assert countries.get('germany') == 'Germany'
    assert len(countries) > 150


def test_normalize_name_and_match():
    roster = [
        {'ncaa_id': '26172', 'name': 'Jessie Spurrell', 'class': 'So.',
         'hometown': 'Corpus Christi, Texas'},
        {'ncaa_id': '26172', 'name': 'Emmie Barton', 'class': 'Jr.',
         'hometown': 'Toronto, Ontario'},
        {'ncaa_id': '26172', 'name': 'Jane Smith', 'class': 'Fr.',
         'hometown': 'Auburn, Ala.'},
        {'ncaa_id': '26172', 'name': 'Jo Smith', 'class': 'Sr.',
         'hometown': 'Dallas, Texas'},
    ]
    index = enrich.build_roster_index(roster)
    # Exact normalized match.
    hit = enrich.match_roster_row({'ncaa_id': '26172',
                                    'name': 'Jessie Spurrell'}, index)
    assert hit and hit['hometown'] == 'Corpus Christi, Texas'
    # Initial + surname fallback when the pair is unique.
    hit = enrich.match_roster_row({'ncaa_id': '26172',
                                    'name': 'Emmaline Barton'}, index)
    assert hit and hit['class'] == 'Jr.'
    # Ambiguous initial+surname ('J. Smith'): no guess.
    assert enrich.match_roster_row({'ncaa_id': '26172',
                                    'name': 'Jamie Smith'}, index) is None
    # Different team: no match.
    assert enrich.match_roster_row({'ncaa_id': '999',
                                    'name': 'Jessie Spurrell'}, index) is None


def test_enrich_players_and_aggregates():
    roster = [
        {'ncaa_id': '26172', 'name': 'Jessie Spurrell', 'class': 'So.',
         'hometown': 'Corpus Christi, Texas'},
        {'ncaa_id': '26172', 'name': 'Emmie Barton', 'class': 'Fr.',
         'hometown': 'Toronto, Ontario'},
    ]
    players = [
        {'ncaa_id': '26172', 'team': 'A&M', 'name': 'Jessie Spurrell',
         'games': 19, 'minutes': 1478, 'goals': 1, 'assists': 0},
        {'ncaa_id': '26172', 'team': 'A&M', 'name': 'Emmie Barton',
         'games': 19, 'minutes': 1372, 'goals': 3, 'assists': 2},
        {'ncaa_id': '26172', 'team': 'A&M', 'name': 'Unknown Player',
         'games': 1, 'minutes': 90, 'goals': 0, 'assists': 0},
    ]
    enriched, info = enrich.enrich_players(players, roster)
    assert info == {'matched': 2, 'total': 3}
    by_name = {r['name']: r for r in enriched}
    assert by_name['Jessie Spurrell']['state'] == 'TX'
    assert by_name['Jessie Spurrell']['class'] == 'Sophomore'
    assert by_name['Emmie Barton']['country'] == 'Canada'
    assert by_name['Unknown Player']['roster_matched'] == 0

    classes = enrich.class_minutes(enriched)
    # Sophomore: 1478 minutes, 1 goal; Freshman: 1372, 3 goals; the
    # unmatched player contributes to neither.
    assert [c['class'] for c in classes] == ['Freshman', 'Sophomore']
    fr = classes[0]
    assert fr['players'] == 1 and fr['minutes'] == 1372 and fr['goals'] == 3
    assert fr['minute_share'] == round(1372 / (1372 + 1478), 4)
    assert fr['goal_share'] == round(3 / 4, 4)

    geos = enrich.geo_minutes(enriched)
    # Canada's freshman played more minutes than Texas' sophomore? No:
    # 1372 < 1478, so Texas leads.
    assert geos[0]['geo'] == 'TX' and geos[0]['geo_type'] == 'state'
    canada = next(g for g in geos if g['geo'] == 'Canada')
    assert canada['geo_type'] == 'country' and canada['goals'] == 3


def test_class_minutes_order():
    rows = [{'ncaa_id': '1', 'name': 'A', 'class': 'Graduate',
             'roster_matched': 1, 'minutes': 100, 'goals': 0, 'assists': 0,
             'games': 1},
            {'ncaa_id': '1', 'name': 'B', 'class': 'Freshman',
             'roster_matched': 1, 'minutes': 100, 'goals': 0, 'assists': 0,
             'games': 1},
            {'ncaa_id': '1', 'name': 'C', 'class': '',
             'roster_matched': 1, 'minutes': 100, 'goals': 0, 'assists': 0,
             'games': 1}]
    classes = enrich.class_minutes(rows)
    assert [c['class'] for c in classes] == ['Freshman', 'Graduate']


def test_geo_minutes_shared_denominator():
    """State and country shares use one denominator: all geo-matched
    minutes together, not states-only or countries-only."""
    rows = [
        {'ncaa_id': '1', 'name': 'A', 'state': 'TX', 'country': '',
         'roster_matched': 1, 'minutes': 900, 'goals': 0, 'assists': 0,
         'games': 1},
        {'ncaa_id': '1', 'name': 'B', 'state': '', 'country': 'Canada',
         'roster_matched': 1, 'minutes': 100, 'goals': 0, 'assists': 0,
         'games': 1},
    ]
    geos = enrich.geo_minutes(rows)
    tx = next(g for g in geos if g['geo'] == 'TX')
    canada = next(g for g in geos if g['geo'] == 'Canada')
    assert tx['minute_share'] == 0.9
    assert canada['minute_share'] == 0.1
    assert sum(g['minute_share'] for g in geos) == 1.0
