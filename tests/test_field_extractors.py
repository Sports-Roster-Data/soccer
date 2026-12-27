import pytest

from roster_fields import FieldExtractors as FE

fe_position = FE.extract_position
fe_year = FE.normalize_academic_year
fe_height = FE.extract_height
fe_jersey = FE.extract_jersey_number


@pytest.mark.parametrize('text,expected', [
    ('GK', 'GK'), ('Goalkeeper', 'GK'), ('G', 'GK'),
    ('D', 'D'), ('Defender', 'D'), ('CB', 'D'), ('Back', 'D'),
    ('M', 'M'), ('Midfielder', 'M'), ('CDM', 'M'),
    ('F', 'F'), ('Forward', 'F'), ('Striker', 'F'), ('Winger', 'F'),
    ('', ''),
])
def test_extract_position(text, expected):
    assert fe_position(text) == expected


@pytest.mark.parametrize('text,expected', [
    ('Fr', 'Freshman'), ('Fr.', 'Freshman'), ('FR', 'Freshman'),
    ('So', 'Sophomore'), ('Jr.', 'Junior'), ('SR', 'Senior'),
    ('Gr', 'Graduate'), ('R-Fr', 'Redshirt Freshman'), ('R-Sr.', 'Redshirt Senior'),
    ('1st', 'Freshman'), ('4th', 'Senior'), ('', ''),
    # Height leaked into the year cell.
    ('5\'6" So.', 'Sophomore'), ('5-6 Jr.', 'Junior'), ('6\'2" Gr.', 'Graduate'),
    # Added abbreviations.
    ('5th', 'Graduate'), ('Fy.', 'Freshman'), ('FY', 'Freshman'),
    ('First Year', 'Freshman'), ('Graduate Student', 'Graduate'),
    # Long-tail site formats.
    ('4th year', 'Senior'), ('Fourth Year', 'Senior'), ('First-Year', 'Freshman'),
    ('1st YR', 'Freshman'), ('3rd yr', 'Junior'), ('Sr. (4th)', 'Senior'),
    ('Fr. (1st)', 'Freshman'), ('1', 'Freshman'), ('2', 'Sophomore'),
    ('3', 'Junior'), ('4', 'Senior'), ('6th', 'Graduate'),
    ('RS SR', 'Redshirt Senior'), ('RS Fr.', 'Redshirt Freshman'),
    ('Rf.', 'Redshirt Freshman'), ('-', ''),
    # Standard values pass through untouched.
    ('Freshman', 'Freshman'), ('Redshirt Junior', 'Redshirt Junior'),
    ('Something Odd', 'Something Odd'),
])
def test_normalize_academic_year(text, expected):
    assert fe_year(text) == expected


@pytest.mark.parametrize('text,expected', [
    ('0/0', '0'), ('1/99', '1'), ('20/00', '20'),
    ('-', ''), ('N/A', ''), ('', ''), ('23', '23'), ('00', '00'),
])
def test_normalize_jersey(text, expected):
    assert FE.normalize_jersey(text) == expected


@pytest.mark.parametrize('text,expected', [
    ('6\'2"', '6\'2"'),
    ('6-2', '6-2'),
    ('1.88m', '1.88m'),
    ('', ''),
])
def test_extract_height(text, expected):
    assert fe_height(text) == expected


@pytest.mark.parametrize('text,expected', [
    ('#10', '10'),
    ('No. 7', '7'),
    ('23', '23'),
    ('', ''),
])
def test_extract_jersey_number(text, expected):
    assert fe_jersey(text) == expected


def test_clean_text_strips_labels_and_trailers():
    assert FE.clean_text('  Class:  Junior  Full Bio') == 'Junior'


def test_clean_field_labels():
    assert FE.clean_field_labels('Hometown: Chicago, IL') == 'Chicago, IL'


def test_parse_hometown_school_domestic():
    r = FE.parse_hometown_school('Chicago, IL / Whitney Young HS')
    assert r['hometown'] == 'Chicago, IL'
    assert r['high_school'] == 'Whitney Young HS'


def test_parse_hometown_school_previous_college():
    r = FE.parse_hometown_school('Toronto, Canada / Some University')
    assert r['hometown'] == 'Toronto, Canada'
    assert r['previous_school'] == 'Some University'


def test_parse_hometown_school_plain():
    r = FE.parse_hometown_school('Berlin, Germany')
    assert r['hometown'] == 'Berlin, Germany'
    assert r['high_school'] == ''


@pytest.mark.parametrize('text, hometown, school', [
    ('Minneapolis/St. Paul, Minn.', 'Minneapolis/St. Paul, Minn.', ''),
    ('Biel / Bienne, Switzerland', 'Biel / Bienne, Switzerland', ''),
    ('Minneapolis/St. Paul, Minn. / Central HS', 'Minneapolis/St. Paul, Minn.', 'Central HS'),
    ('Darien, CT / Darien HS', 'Darien, CT', 'Darien HS'),
    ('Singapore / Stamford American School', 'Singapore', 'Stamford American School'),
    ('Singapore / American School, Woodlands', 'Singapore', 'American School, Woodlands'),
    ('/ Burlington HS', '', 'Burlington HS'),
    ('Dijon, France /', 'Dijon, France', ''),
    ('/', '', ''),
])
def test_slash_inside_a_hometown(text, hometown, school):
    assert FE.extract_hometown_parts(text) == (hometown, school)
    parts = FE.parse_hometown_school(text)
    assert (parts['hometown'], parts['high_school']) == (hometown, school)
