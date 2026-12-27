import json

import pytest

import discover_teams
from roster_publication import PublicationError

HOME = "https://athletics.test"


def ncaa_row(org_id, name="Example College", **extra):
    return {"orgId": org_id, "nameOfficial": name, "division": 3, "deactive": "N",
            "academicYear": 2027, "athleticWebUrl": "www.athletics.test/", **extra}


def team(ncaa_id=10, url="https://dead.test/sports/womens-soccer"):
    return {"ncaa_id": ncaa_id, "team": "Example",
            "division": "III", "url": url}


DIRECTORY = {10: {"school_id": 10, "school": "Example College", "athletics_url": HOME}}


class FakeFetcher:
    def __init__(self, pages):
        self.pages = pages
        self.requested = []

    def fetch_many(self, items, wait_selector=None, **_):
        self.requested += [url for url, _ in items]
        results = []
        for url, _ in items:
            page = self.pages.get(url, (404, ""))
            results.append((page[0], page[1], page[2] if len(page) > 2 else url))
        return results


def resolve(pages, sport="wsoc", **kwargs):
    return discover_teams.resolve_teams([team(**kwargs)], DIRECTORY, sport, FakeFetcher(pages))[0]


def test_import_normalizes_and_snapshot_hash_is_checked(tmp_path):
    source, path = tmp_path / "saved.json", tmp_path / "directory.json"
    source.write_text(json.dumps([ncaa_row(10)]), encoding="utf-8")
    discover_teams.import_ncaa_directory("wsoc", source, path)
    row = discover_teams.load_directory(path, "wsoc")[10]
    assert row["athletics_url"] == "https://www.athletics.test"
    assert row["division"] == "III"
    with pytest.raises(PublicationError, match="not for msoc"):
        discover_teams.load_directory(path, "msoc")
    path.write_text(path.read_text().replace("Example College", "Tampered"), encoding="utf-8")
    with pytest.raises(PublicationError, match="content_sha256"):
        discover_teams.load_directory(path, "wsoc")


def test_import_rejects_duplicate_inactive_and_mixed_year_rows():
    with pytest.raises(PublicationError) as error:
        discover_teams.normalize_ncaa_directory([
            ncaa_row(1), ncaa_row(1), ncaa_row(2, deactive="Y"), ncaa_row(3, academicYear=2026),
        ])
    for text in ("duplicate orgId 1", "org_id 2: row is not active", "mixes academic years"):
        assert text in str(error.value)


@pytest.mark.parametrize("slug,expected", [
    ("womens-soccer", "wsoc"), ("wsoc", "wsoc"), ("w-soc", "wsoc"), ("w-soccer", "wsoc"),
    ("mens-soccer", "msoc"), ("msoc", "msoc"), ("soccer", "neutral"), ("soc", "neutral"),
    ("womens-lacrosse", None), ("society", None),
])
def test_slug_gender(slug, expected):
    assert discover_teams.slug_gender(slug) == expected


def test_link_resolution_separates_genders():
    html = """<a href="/sports/mens-soccer">Soccer</a>
              <a href="/sports/mens-soccer/roster">Roster</a>
              <a href="/sports/womens-soccer/schedule/2026">Schedule</a>"""
    pages = {HOME: (200, html),
             HOME + "/sports/womens-soccer": (200, "<title>x</title>"),
             HOME + "/sports/mens-soccer": (200, "<title>x</title>")}
    assert resolve(pages)["url"] == HOME + "/sports/womens-soccer"
    assert resolve(pages, "msoc")["url"] == HOME + "/sports/mens-soccer"


def test_mens_only_site_is_not_accepted_for_womens():
    html = '<a href="/sports/mens-soccer">Soccer</a>'
    result = resolve({HOME: (200, html)})
    assert result["status"] == "unresolved"
    assert result["url"] == ""


def test_neutral_slug_needs_a_page_that_is_not_the_other_gender():
    html = '<a href="/sports/soccer">Soccer</a>'
    page = HOME + "/sports/soccer"
    assert resolve({HOME: (200, html), page: (200, "<title>Men's Soccer</title>")})["status"] == "unresolved"
    assert resolve({HOME: (200, html), page: (200, "<title>Soccer - Example</title>")})["url"] == page


def test_links_follow_home_redirect_and_ignore_other_hosts():
    new = "https://renamed.test"
    html = """<a href="https://tickets.test/sports/womens-soccer">Soccer</a>
              <a href="/sports/wsoc/index">Women's Soccer</a>"""
    result = resolve({HOME: (200, html, new + "/landing/index"),
                      new + "/sports/wsoc/index": (200, "<title>x</title>")})
    assert result["url"] == new + "/sports/wsoc/index"


def test_presto_index_link_is_kept_over_season_links():
    html = """<a href="/sports/wsoc/2025-26/schedule">Schedule</a>
              <a href="/sports/wsoc/2025-26/roster">Roster</a>
              <a href="/sports/wsoc/index">Women's Soccer</a>"""
    assert discover_teams.discover_sport_url(HOME, html, "wsoc") == (HOME + "/sports/wsoc/index", True)


def test_probe_requires_the_page_to_name_the_sport():
    page = HOME + "/sports/womens-soccer"
    good = resolve({HOME: (200, ""), page: (200, "<title>Women's Soccer</title>")})
    assert (good["status"], good["method"]) == ("resolved", "probe")
    assert resolve({HOME: (200, ""), page: (200, "<title>Page not found</title>")})["status"] == "unresolved"
    redirected = resolve({HOME: (200, ""), page: (200, "<title>Women's Soccer</title>", HOME)})
    assert redirected["status"] == "unresolved"


def test_unlisted_school_and_blocked_site_stay_unresolved():
    fetcher = FakeFetcher({HOME: (403, "denied")})
    unlisted, blocked = discover_teams.resolve_teams(
        [team(99), team(10)], DIRECTORY, "wsoc", fetcher)
    assert "not in the NCAA directory" in unlisted["detail"]
    assert blocked["detail"] == "athletics site returned HTTP 403"
    assert fetcher.requested == [HOME]


def test_apply_changes_only_resolved_urls(tmp_path):
    path = tmp_path / "teams.csv"
    path.write_bytes(b"team,url,ncaa_id,notes\r\n\"A, B\",https://dead.test/x,1,\r\n"
                     b"C,https://ok.test/x,2,\r\nD,,3,\"x, y\"\r\nNo Id,https://n.test,,\r\n")
    rows = {1: {"status": "resolved", "old_url": "https://dead.test/x", "url": "https://new.test/y"},
            2: {"status": "unresolved", "old_url": "https://ok.test/x", "url": ""},
            3: {"status": "resolved", "old_url": "", "url": "https://d.test/z"}}
    assert discover_teams.apply_resolutions([path], rows) == 2
    expected = (b"team,url,ncaa_id,notes\r\n\"A, B\",https://new.test/y,1,\r\n"
                b"C,https://ok.test/x,2,\r\nD,https://d.test/z,3,\"x, y\"\r\nNo Id,https://n.test,,\r\n")
    assert path.read_bytes() == expected
    assert discover_teams.apply_resolutions([path], rows) == 0

    rows[2] = {"status": "resolved", "old_url": "https://stale.test/x", "url": "https://z.test/y"}
    with pytest.raises(PublicationError, match="changed since"):
        discover_teams.apply_resolutions([path], rows)
    assert path.read_bytes() == expected
