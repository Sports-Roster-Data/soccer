"""The Player model, field extraction and profile-page parsing. Pure: no network."""
import re
import datetime
import logging
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


def current_season(today: Optional[datetime.date] = None) -> str:
    """The season whose rosters sites show now: soccer season N is fall N.

    From July a site's roster page belongs to the coming fall; before that it
    still shows the previous one.
    """
    today = today or datetime.date.today()
    return str(today.year if today.month >= 7 else today.year - 1)


DEFAULT_SEASON = current_season()


class FieldExtractors:
    """Common utilities for extracting player fields from text and HTML"""

    _FIELD_TO_DICT_KEY = {'year': 'class'}

    @staticmethod
    def extract_jersey_number(text: str) -> str:
        """Extract jersey number from various text patterns"""
        if not text:
            return ''

        patterns = [
            r'Jersey Number[:\s]+(\d+)',
            r'#(\d{1,2})\b',
            r'No\.?[:\s]*(\d{1,2})\b',
            r'\b(\d{1,2})\s+(?=[A-Z])',  # Number followed by capitalized name
            r'^\s*(\d{1,2})\s*$',  # Plain number (1-2 digits, with optional whitespace)
        ]

        for pattern in patterns:
            match = re.search(pattern, text)
            if match:
                return match.group(1)
        return ''

    @staticmethod
    def extract_height(text: str) -> str:
        """
        Extract height from various formats (imperial and metric)

        Formats supported:
        - 6'2" or 6-2 (imperial)
        - 6'2" / 1.88m (both)
        - 1.88m (metric only)
        """
        if not text:
            return ''

        patterns = [
            r"(\d+['\′]\s*\d+[\"\″']{1,2}(?:\s*/\s*\d+\.\d+m)?)",  # 6'2" or 6'2" / 1.88m
            r"(\d+['\′]\s*\d+[\"\″']{1,2})",  # 6'2"
            r"\b([4-7]['\′\’]\s*\d{1,2})\b",  # 6'2 (no closing inch mark)
            r"^\s*([4-7]['\′])\s*$",  # 5' (whole feet)
            r"\b([4-7]-\d{1,2})\b",  # 6-2 (feet 4-7, avoids matching e.g. 2024-25)
            r"(\d+\.\d+m)",  # 1.88m
            r"Height:\s*([^\,\n]+)",  # Height: label format
        ]

        for pattern in patterns:
            match = re.search(pattern, text)
            if match:
                return match.group(1).strip()
        return ''

    @staticmethod
    def extract_position(text: str) -> str:
        """
        Extract position from text - SOCCER VERSION

        Soccer positions: GK, D, M, F (Goalkeeper, Defender, Midfielder, Forward)
        Also handles variations: MF, DF, FW, etc.
        """
        if not text:
            return ''

        # Clean the text
        text = text.strip()

        # Look for abbreviated position patterns (most common first)
        # Expanded to include more variations: ST, A, ATT, W, LW, RW, CB, LB, RB, CM, CDM, CAM, B (Back), etc.
        position_match = re.search(
            r'\b(GK|G|GOALKEEPER|'  # Goalkeeper variations
            r'D|DEF|DF|DEFENDER|B|BACK|CB|LB|RB|LCB|RCB|FB|LWB|RWB|'  # Defender variations (B=Back)
            r'M|MF|MID|MIDFIELDER|CM|CDM|CAM|DM|AM|LM|RM|'  # Midfielder variations
            r'F|FW|FOR|FORWARD|ST|STRIKER|A|ATT|ATTACKER|W|WING|WINGER|LW|RW)\b',
            text,
            re.IGNORECASE
        )
        if position_match:
            pos = position_match.group(1).upper()

            # Normalize variations to standard positions (GK, D, M, F)
            # Goalkeeper
            if pos in ('GK', 'G', 'GOALKEEPER'):
                return 'GK'
            # Defender (including B for Back)
            elif pos in ('DEF', 'DF', 'DEFENDER', 'B', 'BACK', 'CB', 'LB', 'RB', 'LCB', 'RCB', 'FB', 'LWB', 'RWB'):
                return 'D'
            # Midfielder
            elif pos in ('MID', 'MF', 'MIDFIELDER', 'CM', 'CDM', 'CAM', 'DM', 'AM', 'LM', 'RM'):
                return 'M'
            # Forward
            elif pos in ('FOR', 'FW', 'FORWARD', 'ST', 'STRIKER', 'A', 'ATT', 'ATTACKER', 'W', 'WING', 'WINGER', 'LW', 'RW'):
                return 'F'
            # Return as-is if it's one of the standard forms
            return pos

        # Look for full position names (fallback)
        text_upper = text.upper()
        if 'GOALKEEPER' in text_upper or 'GOALIE' in text_upper or 'KEEPER' in text_upper:
            return 'GK'
        elif 'DEFENDER' in text_upper or 'DEFENCE' in text_upper or 'DEFENSE' in text_upper or 'BACK' in text_upper:
            return 'D'
        elif 'MIDFIELDER' in text_upper or 'MIDFIELD' in text_upper:
            return 'M'
        elif 'FORWARD' in text_upper or 'STRIKER' in text_upper or 'ATTACKER' in text_upper or 'ATTACK' in text_upper:
            return 'F'

        return ''

    @staticmethod
    def normalize_academic_year(year_text: str) -> str:
        """Normalize academic year abbreviations to full forms"""
        if not year_text:
            return ''

        year_map = {
            'Fr': 'Freshman', 'Fr.': 'Freshman', 'FR': 'Freshman',
            'So': 'Sophomore', 'So.': 'Sophomore', 'SO': 'Sophomore',
            'Jr': 'Junior', 'Jr.': 'Junior', 'JR': 'Junior',
            'Sr': 'Senior', 'Sr.': 'Senior', 'SR': 'Senior',
            'Gr': 'Graduate', 'Gr.': 'Graduate', 'GR': 'Graduate',
            'R-Fr': 'Redshirt Freshman', 'R-Fr.': 'Redshirt Freshman',
            'R-So': 'Redshirt Sophomore', 'R-So.': 'Redshirt Sophomore',
            'R-Jr': 'Redshirt Junior', 'R-Jr.': 'Redshirt Junior',
            'R-Sr': 'Redshirt Senior', 'R-Sr.': 'Redshirt Senior',
            '1st': 'Freshman', 'First': 'Freshman',
            '2nd': 'Sophomore', 'Second': 'Sophomore',
            '3rd': 'Junior', 'Third': 'Junior',
            '4th': 'Senior', 'Fourth': 'Senior',
            '5th': 'Graduate', 'Fifth': 'Graduate',
            'Fy': 'Freshman', 'Fy.': 'Freshman', 'FY': 'Freshman',
            'First Year': 'Freshman', 'Fifth Year': 'Graduate',
            'Graduate Student': 'Graduate', 'Grad Student': 'Graduate',
        }
        # Long-tail site formats, matched after the exact map misses:
        # ordinals ('4th', 'first') and abbreviated redshirts ('rs sr').
        ordinal_years = {
            'first': 'Freshman', 'second': 'Sophomore', 'third': 'Junior',
            'fourth': 'Senior', 'fifth': 'Graduate', 'sixth': 'Graduate',
            '1st': 'Freshman', '2nd': 'Sophomore', '3rd': 'Junior',
            '4th': 'Senior', '5th': 'Graduate', '6th': 'Graduate',
            '1': 'Freshman', '2': 'Sophomore', '3': 'Junior',
            '4': 'Senior', '5': 'Graduate', '6': 'Graduate',
        }
        abbr_years = {'fr': 'Freshman', 'so': 'Sophomore', 'jr': 'Junior',
                      'sr': 'Senior', 'gr': 'Graduate',
                      'soph': 'Sophomore', 'grad': 'Graduate', 'fy': 'Freshman',
                      'rf': 'Redshirt Freshman', 'rfr': 'Redshirt Freshman',
                      'r fr': 'Redshirt Freshman', 'r fy': 'Redshirt Freshman',
                      'r so': 'Redshirt Sophomore', 'r jr': 'Redshirt Junior',
                      'r sr': 'Redshirt Senior', 'rso': 'Redshirt Sophomore',
                      'rjr': 'Redshirt Junior', 'rsr': 'Redshirt Senior',
                      'redshirt first year': 'Redshirt Freshman'}

        # A position can land in the class column ("Pos.: D"), and some
        # templates render the label inside the value ("Cl.: Sr").
        if re.match(r'\s*pos(?:ition)?\.?\s*:', year_text, re.IGNORECASE):
            return ''
        year_text = re.sub(r'^\s*(?:class|cl|year|yr)\.?\s*:\s*', '', year_text,
                           flags=re.IGNORECASE)

        cleaned = year_text.strip()
        # Some layouts leak a height into the year cell ("5'6" So.",
        # "5-6 Jr."); strip a leading imperial height before matching.
        cleaned = re.sub(r"^\d+\s*['′-]\s*\d+\s*[\"″']{0,2}\s*", '', cleaned).strip()
        if cleaned in year_map:
            return year_map[cleaned]
        # Lowercase; dots/dashes become spaces; trailing "(4th)" notes drop.
        low = re.sub(r"\s*\(\s*\w+\s*\)\s*$", '',
                     re.sub(r"[.\-]+", ' ', cleaned.lower())).strip()
        low = re.sub(r'\s+', ' ', low)
        if low in ('', '-', 'n/a'):
            return ''
        if low in ordinal_years:
            return ordinal_years[low]
        m = re.match(r'^(\S+)\s+(?:year|yr)$', low)
        if m and m.group(1) in ordinal_years:
            return ordinal_years[m.group(1)]
        if low in abbr_years:
            return abbr_years[low]
        if low.startswith('rs '):
            base = abbr_years.get(low[3:])
            if base and 'Redshirt' not in base:
                return 'Redshirt ' + base
        return year_text

    @staticmethod
    def normalize_jersey(value: str) -> str:
        """Normalize jersey values, whatever produced them.

        Shared-number cells ("0/0", "1/99") keep the first number;
        placeholder dashes go blank. Plain numbers pass through.
        """
        if not value:
            return ''
        v = str(value).strip()
        if v in ('-', 'N/A', 'NA'):
            return ''
        m = re.match(r'^(\d{1,2})\s*/', v)
        if m:
            return m.group(1)
        return v

    @staticmethod
    def _split_after_place(text: str) -> List[str]:
        """Split "hometown / school / ..." without cutting a slash in the place.

        In "Minneapolis/St. Paul, Minn." the state comes only after the slash,
        so both cities are the hometown.
        """
        parts = [part.strip() for part in text.split('/')]
        if (len(parts) > 1 and parts[0] and ',' not in parts[0] and ',' in parts[1]
                and not re.search(r"\b(?:H\.?S|High|School|Academy|College|University|Prep)\b",
                                  parts[1], re.IGNORECASE)):
            place = re.match(r'[^/]*/[^/]*', text).group().strip()
            return [place, *parts[2:]]
        return parts

    @staticmethod
    def parse_hometown_school(text: str) -> Dict[str, str]:
        """
        Parse hometown and school information from combined text

        Handles:
        - "City, State / High School"
        - "City, Country / High School" (international players)
        - "City, State / High School / Previous College"
        """
        result = {'hometown': '', 'high_school': '', 'previous_school': ''}

        if not text:
            return result

        # Clean the text
        text = re.sub(r'\s*(Instagram|Twitter|Opens in a new window).*$', '', text)
        text = re.sub(r'\s+', ' ', text).strip()

        # Pattern 1: City, State/Country followed by school info separated by /
        if '/' in text:
            parts = FieldExtractors._split_after_place(text)
            result['hometown'] = parts[0] if parts else ''

            if len(parts) > 1:
                # Check if second part looks like a college/university
                college_indicators = ['University', 'College', 'State', 'Tech', 'Institute']
                if any(indicator in parts[1] for indicator in college_indicators):
                    result['previous_school'] = parts[1]
                else:
                    result['high_school'] = parts[1]

            if len(parts) > 2:
                result['previous_school'] = parts[2]
        else:
            # No separator, just store as hometown
            result['hometown'] = text

        return result

    @staticmethod
    def clean_text(text: str) -> str:
        """Clean and normalize text"""
        if not text:
            return ""

        # Remove extra whitespace and normalize
        cleaned = re.sub(r'\s+', ' ', text.strip())

        # Remove common unwanted elements
        cleaned = re.sub(r'\s*(Full Bio|Instagram|Twitter|Opens in a new window).*$', '', cleaned)

        # Strip common labelled prefixes
        cleaned = FieldExtractors.clean_field_labels(cleaned)

        return cleaned

    @staticmethod
    def clean_field_labels(text: str) -> str:
        """
        Remove label prefixes like 'Class:', 'Hometown:', 'High school:', 'Ht.:', 'Pos.:'

        This helps with sites that dump labelled content into table cells or bio blocks.
        """
        if not text:
            return text

        # Common label patterns to strip
        patterns = [
            r'\bClass:\s*', r'\bHometown:\s*', r'\bHigh school:\s*',
            r'\bPrevious College:\s*', r'\bPrevious School:\s*',
            r'\bHt\.?:\s*', r'\bPos\.?:\s*', r'\bMajor:\s*',
            r'^High school:\s*', r'^Hometown:\s*', r'^No\.?:\s*',
        ]

        for p in patterns:
            text = re.sub(p, '', text, flags=re.IGNORECASE).strip()

        return text

    @staticmethod
    def school_value_key(value: str) -> str:
        """Normalize a school value for duplicate comparison."""
        return re.sub(r'\W+', '', FieldExtractors.clean_text(value).casefold(),
                      flags=re.UNICODE)

    @staticmethod
    def school_values_match(first: str, second: str) -> bool:
        first_key = FieldExtractors.school_value_key(first)
        return bool(first_key) and first_key == FieldExtractors.school_value_key(second)

    @staticmethod
    def dedupe_school_fields(store) -> bool:
        """Clear previous_school when it duplicates high_school."""
        is_dict = isinstance(store, dict)
        high_school = ((store.get('high_school') or '') if is_dict
                       else (getattr(store, 'high_school', '') or ''))
        previous_school = ((store.get('previous_school') or '') if is_dict
                           else (getattr(store, 'previous_school', '') or ''))
        # "Geneva" / "Geneva HS" is one school too. Only previous_school loses
        # its suffix: "Boston College High School" / "Boston College" is not.
        bare_previous = re.sub(r'\s+(?:H\.?S\.?|High School|Academy)$', '',
                               previous_school.strip(), flags=re.IGNORECASE)
        if not (FieldExtractors.school_values_match(high_school, previous_school)
                or FieldExtractors.school_values_match(high_school, bare_previous)):
            return False
        if is_dict:
            store['previous_school'] = ''
        else:
            setattr(store, 'previous_school', '')
        return True

    # Colleges whose names contain the "Academy" and "School" that otherwise
    # mark a high school. Matched against a whole school name.
    _COLLEGE_NAMED_LIKE_SCHOOL = re.compile(
        r"(?:the\s+)?(?:"
        r"(?:(?:U\.?\s?S\.?|United States)\s+)?"
        r"(?:Air Force|Naval|Navy|Coast Guard|Merchant Marine)\s+Academy"
        r"|(?:U\.?\s?S\.?|United States)\s+Military\s+Academy"
        r"|(?:Mass(?:achusetts|\.)?|Maine|Cal(?:ifornia|\.)?)\s+Maritime(?:\s+Academy)?"
        r"|Academy of Art"
        r"|.*\bSchool of (?:Mines|Design|Business|Management)\b.*"
        r"|.*\bBusiness School"
        r"|.*\bUniversity"
        r")", re.IGNORECASE)

    @staticmethod
    def reclassify_high_school_from_previous(store) -> bool:
        """Move an explicitly high-school-like previous_school value.

        Ambiguous bare school names and generic colleges are deliberately left
        alone, as are colleges such as ``Air Force Academy``. Combined values
        retain the transfer institution in previous_school, in either order:
        ``Twin Valley HS / Liberty``, ``Boise State / Vallvue HS``.
        """
        is_dict = isinstance(store, dict)

        def get(field_name: str) -> str:
            return ((store.get(field_name) or '') if is_dict
                    else (getattr(store, field_name, '') or ''))

        def put(field_name: str, value: str) -> None:
            if is_dict:
                store[field_name] = value
            else:
                setattr(store, field_name, value)

        if get('high_school') or not get('previous_school'):
            return False
        value = FieldExtractors.clean_text(get('previous_school'))
        marker = (
            r'(?:\bH\.?S\.?\b|High School|Secondary School|Grammar School|'
            r'Preparatory School|Prep School|Academy|Gymnasium|Lyceum|'
            r'\bSchool(?:\s+of\b|\b))'
        )
        if not re.search(marker, value, re.IGNORECASE):
            return False

        def is_college(name: str) -> bool:
            return bool(FieldExtractors._COLLEGE_NAMED_LIKE_SCHOOL.fullmatch(name.strip()))

        def is_high_school(name: str) -> bool:
            return bool(re.search(marker, name, re.IGNORECASE)) and not is_college(name)

        # College first. A comma means a hometown; "Jr/Sr High School" is one name.
        college, _, last = value.rpartition('/')
        if (college and is_high_school(last) and ',' not in college
                and not re.search(r'\bJr\.?\s*$', college, re.IGNORECASE)
                and not any(is_high_school(part) for part in college.split('/'))):
            put('high_school', FieldExtractors.clean_text(last))
            put('previous_school', FieldExtractors.clean_text(college))
            return True

        if is_college(value.split('/')[0]):
            return False

        slash = re.match(rf'^(.+?{marker})\s*/\s*(.+)$', value, re.IGNORECASE)
        if slash:
            put('high_school', FieldExtractors.clean_text(slash.group(1)))
            put('previous_school', FieldExtractors.clean_text(slash.group(2)))
            return True

        transfer_suffix = re.match(
            rf'^(.+?{marker})\s+\((UC\s+.+|.*\b(?:University|College)\b.*|.*\b(?:State|CC|JC))\)$',
            value, re.IGNORECASE,
        )
        if transfer_suffix:
            put('high_school', FieldExtractors.clean_text(transfer_suffix.group(1)))
            put('previous_school', FieldExtractors.clean_text(transfer_suffix.group(2)))
            return True

        put('high_school', value)
        put('previous_school', '')
        return True

    _YEAR_FORMS = {
        'freshman', 'sophomore', 'junior', 'senior', 'graduate',
        'redshirt freshman', 'redshirt sophomore', 'redshirt junior',
        'redshirt senior',
    }

    @staticmethod
    def looks_like_year(text: str) -> bool:
        """True if the text is (or abbreviates to) an academic year.

        Used for card layouts that render height and class as unlabeled,
        order-dependent values.
        """
        if not text:
            return False
        cleaned = FieldExtractors.clean_text(text)
        if cleaned.lower() in FieldExtractors._YEAR_FORMS:
            return True
        # A bare digit is more likely a jersey number, and '-' normalizes to ''.
        normalized = FieldExtractors.normalize_academic_year(cleaned)
        return bool(normalized) and normalized != cleaned and not cleaned.isdigit()

    @staticmethod
    def extract_hometown_parts(hometown_text: str) -> Tuple[str, str]:
        """
        Extract hometown and high school from combined text

        Returns:
            (hometown, high_school) tuple
        """
        if not hometown_text:
            return ('', '')

        # Look for patterns like "City, State / High School"
        # (either side may be blank, e.g. "/" when a school lists neither)
        if '/' in hometown_text:
            place = FieldExtractors._split_after_place(hometown_text)[0]
            rest = hometown_text.strip()[len(place):].strip()
            return (place, rest.removeprefix('/').strip())

        # Look for patterns like "City, State (High School)"
        match = re.match(r'(.+?)\s*\(([^)]+)\)\s*$', hometown_text)
        if match:
            return (match.group(1).strip(), match.group(2).strip())

        # No high school info, just hometown
        return (hometown_text.strip(), '')

    @staticmethod
    def match_bio_label(label: str) -> Optional[str]:
        """
        Map a roster/bio field label to a canonical Player field name.

        Uses whole-word matching (not substring), so 'Weight' does not match
        height ('ht') and 'High School' does not false-match on stray 'hs'.
        Returns one of: position, height, year, major, hometown, high_school,
        previous_school -- or None if the label is not recognized.
        """
        if not label:
            return None

        norm = re.sub(r'[^a-z0-9 ]', ' ', label.lower())
        words = set(norm.split())

        def has(*tokens: str) -> bool:
            return any(t in words for t in tokens)

        # Order matters: check more specific / combined labels first.
        if has('hometown') or 'home town' in norm:
            # A combined "Hometown / High School" label is handled at apply time.
            return 'hometown'
        if ('previous school' in norm or 'prev school' in norm
                or 'last school' in norm or 'previous college' in norm or has('transfer')):
            return 'previous_school'
        if 'high school' in norm or has('hs', 'highschool'):
            return 'high_school'
        if has('position', 'pos'):
            return 'position'
        if has('height', 'ht'):
            return 'height'
        if has('class', 'year', 'yr', 'eligibility', 'cl'):
            return 'year'
        if has('major', 'academic'):
            return 'major'
        return None

    @staticmethod
    def apply_bio_field(store, label: str, value: str) -> bool:
        """
        Apply a single bio label/value pair to a store (a Player or a dict row).

        Only fills fields that are currently empty (never overwrites existing
        data). Returns True if anything was written. This is the single shared
        implementation used by every profile/bio parsing path.
        """
        value = FieldExtractors.clean_text(value)
        if not value or value == '-':
            return False

        field_name = FieldExtractors.match_bio_label(label)
        if not field_name:
            return False

        is_dict = isinstance(store, dict)

        def get(f: str) -> str:
            key = FieldExtractors._FIELD_TO_DICT_KEY.get(f, f) if is_dict else f
            return (store.get(key) or '') if is_dict else (getattr(store, f, '') or '')

        def put(f: str, v: str) -> None:
            key = FieldExtractors._FIELD_TO_DICT_KEY.get(f, f) if is_dict else f
            if is_dict:
                store[key] = v
            else:
                setattr(store, f, v)

        if field_name == 'position':
            if not get('position'):
                normalized = FieldExtractors.extract_position(value)
                if normalized:
                    put('position', normalized)
                    return True
        elif field_name == 'height':
            if not get('height'):
                put('height', FieldExtractors.extract_height(value) or value)
                return True
        elif field_name == 'year':
            if not get('year'):
                put('year', FieldExtractors.normalize_academic_year(value))
                return True
        elif field_name == 'major':
            changed = False
            if not get('major'):
                put('major', value)
                changed = True
            # An unlabeled roster value was taken for a school; it is the major.
            if FieldExtractors.school_values_match(value, get('previous_school')):
                put('previous_school', '')
                changed = True
            return changed
        elif field_name == 'hometown':
            changed = False
            hometown, hs = FieldExtractors.extract_hometown_parts(value)
            if hometown and not get('hometown'):
                put('hometown', hometown)
                changed = True
            if hs and not get('high_school'):
                put('high_school', hs)
                if FieldExtractors.school_values_match(hs, get('previous_school')):
                    put('previous_school', '')
                changed = True
            return changed
        elif field_name == 'high_school':
            if not get('high_school'):
                put('high_school', value)
                if FieldExtractors.school_values_match(value, get('previous_school')):
                    put('previous_school', '')
                return True
        elif field_name == 'previous_school':
            if not get('previous_school') or getattr(store, 'previous_school_unlabeled', False):
                if FieldExtractors.school_values_match(value, get('high_school')):
                    return False
                put('previous_school', value)
                if not is_dict:
                    store.previous_school_unlabeled = False
                return True
        return False


@dataclass
class Player:
    """Player data structure for NCAA soccer rosters"""
    team_id: int
    team: str
    season: str
    division: str = ""
    player_id: Optional[str] = None
    name: str = ""
    jersey: str = ""
    position: str = ""
    height: str = ""
    year: str = ""  # Academic year (class)
    major: str = ""  # Soccer rosters often include major (basketball doesn't)
    hometown: str = ""
    high_school: str = ""
    previous_school: str = ""
    url: str = ""
    # previous_school came from a slot sites also use for majors and clubs
    previous_school_unlabeled: bool = False

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for CSV output"""
        d = asdict(self)

        # Clean string fields to remove excessive whitespace/newlines before output
        for k, v in list(d.items()):
            if isinstance(v, str):
                d[k] = FieldExtractors.clean_text(v)
        # Shared-number jerseys ("0/0") and placeholder dashes normalize
        # here so every layout's output is consistent.
        d['jersey'] = FieldExtractors.normalize_jersey(d.get('jersey', ''))

        # Map 'year' field to 'class' for CSV output (matches existing schema)
        d['class'] = d.pop('year', '')
        # Map team_id to ncaa_id (matches existing schema)
        d['ncaa_id'] = d.pop('team_id')
        # Remove player_id from CSV output (internal use only)
        d.pop('player_id', None)
        d.pop('previous_school_unlabeled', None)
        return d


def _extract_bio_high_school_candidate(html) -> Optional[Tuple[str, str]]:
    """Return a conservative high-school candidate from a labeled bio section."""
    for heading in html.find_all(['strong', 'b', 'h3', 'h4', 'h5']):
        # Not clean_text, which would strip the label itself
        label = ' '.join(heading.get_text().split())
        if not re.match(r'^high school(?:\s*/\s*club)?\s*:', label, re.IGNORECASE):
            continue
        text = FieldExtractors.clean_text(heading.parent.get_text(' ', strip=True))
        text = re.sub(r'^high school(?:\s*/\s*club)?\s*:\s*', '', text,
                      flags=re.IGNORECASE)
        patterns = (
            r'\b(?:at|attended|graduated from)\s+'
            r'([A-Z][^.…;]{1,80}?(?:High School|Secondary School|Grammar School|'
            r'Prep(?:aratory)? School|Academy|Gymnasium|College))\b',
            r'\bwith\s+([A-Z][A-Za-z0-9&.\'’ -]{2,60}?)(?=\s*(?:…|\.\.\.|;|'
            r',?\s+(?:where|and was|named|was)))',
        )
        for pattern in patterns:
            match = re.search(pattern, text)
            if match:
                candidate = FieldExtractors.clean_text(match.group(1)).strip(' ,.;:-')
                if candidate and not candidate.lower().startswith(('the team', 'her team', 'his team')):
                    return candidate, text[:500]
    return None


def parse_player_profile(html, store, audit: Optional[Dict[str, Any]] = None) -> bool:
    """
    Extract bio fields from a parsed player profile page into a store.

    Handles Sidearm bio-item spans, definition lists, detail tables, compact
    fields, and a conservative biography-text fallback. `store` may be a Player
    or a CSV dict row. Returns True if any field was populated.
    """
    is_dict = isinstance(store, dict)
    class_key = 'class' if is_dict else 'year'
    before = (store.get(class_key) if is_dict else getattr(store, class_key, '')) or ''
    changed = _parse_profile_fields(html, store, audit)

    # Old profile links redirect to the player's latest season, so a profile's
    # class is never evidence for a past season: keep whatever the roster said.
    season = str((store.get('season') if is_dict else getattr(store, 'season', '')) or '')
    if season.isdigit() and int(season) < int(DEFAULT_SEASON):
        if is_dict:
            store[class_key] = before
        else:
            setattr(store, class_key, before)
    return changed


def _parse_profile_fields(html, store, audit: Optional[Dict[str, Any]] = None) -> bool:
    changed = False

    # 1. div.sidearm-roster-player-bio with label/value spans
    bio_section = html.find('div', class_='sidearm-roster-player-bio')
    if bio_section:
        for item in bio_section.find_all('div', class_='sidearm-roster-player-bio-item'):
            label_elem = item.find('span', class_='sidearm-roster-player-bio-label')
            value_elem = item.find('span', class_='sidearm-roster-player-bio-value')
            if label_elem and value_elem:
                if FieldExtractors.apply_bio_field(store, label_elem.get_text(), value_elem.get_text()):
                    changed = True

    # 2. dl/dt/dd definition lists. Newer Sidearm pages use many small generic
    # dl elements rather than one sidearm-roster-player-bio wrapper.
    for dl_section in html.find_all('dl'):
        for dt in dl_section.find_all('dt'):
            dd = dt.find_next_sibling('dd')
            if dd and FieldExtractors.apply_bio_field(store, dt.get_text(), dd.get_text()):
                changed = True

    # 3. detail tables (label in first cell, value in second)
    for table in html.find_all('table', class_='sidearm-table'):
        for row in table.find_all('tr'):
            cells = row.find_all(['th', 'td'])
            if len(cells) >= 2:
                if FieldExtractors.apply_bio_field(store, cells[0].get_text(), cells[1].get_text()):
                    changed = True

    # 4. Sidearm's compact profile fields: a label span followed by an
    # unclassed sibling value span.
    for label_elem in html.find_all('span', class_='sidearm-roster-player-field-label'):
        value_elem = label_elem.find_next_sibling()
        if value_elem and FieldExtractors.apply_bio_field(
                store, label_elem.get_text(), value_elem.get_text()):
            changed = True

    # 5. WMT's labeled bio fields (Cincinnati, Arizona St.).
    for field_elem in html.find_all(class_='profile-fields-item'):
        label_elem = field_elem.find(class_='profile-fields-item__label')
        value_elem = field_elem.find(class_='profile-fields-item__value')
        if label_elem and value_elem and FieldExtractors.apply_bio_field(
                store, label_elem.get_text(), value_elem.get_text()):
            changed = True

    # 6. WMT's older info list (Kentucky).
    for item in html.select('ul.player-info__list li'):
        label_elem = item.find('span', class_='player-info__label')
        value_elem = item.find('span', class_='player-info__value')
        if label_elem and value_elem and FieldExtractors.apply_bio_field(
                store, label_elem.get_text(), value_elem.get_text()):
            changed = True

    # 7. Explicitly labeled biography prose. These values are lower confidence
    # than structured fields and are recorded in the enrichment audit.
    is_dict = isinstance(store, dict)
    current_high_school = ((store.get('high_school') or '') if is_dict
                           else (getattr(store, 'high_school', '') or ''))
    if not current_high_school:
        candidate = _extract_bio_high_school_candidate(html)
        if candidate:
            value, evidence = candidate
            if FieldExtractors.apply_bio_field(store, 'High School', value):
                changed = True
                if audit is not None:
                    audit.setdefault('low_confidence_fields', {})['high_school'] = {
                        'value': value,
                        'source': 'profile_biography',
                        'evidence': evidence,
                    }

    if FieldExtractors.reclassify_high_school_from_previous(store):
        changed = True
    if FieldExtractors.dedupe_school_fields(store):
        changed = True
    return changed
