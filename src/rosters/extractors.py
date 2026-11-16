"""Field extraction, text cleaning, and season verification helpers."""
import re
import logging
from typing import Dict

logger = logging.getLogger(__name__)


class FieldExtractors:
    """Common utilities for extracting player fields from text and HTML"""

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
            r"(\d+['\′]\s*\d+[\"\″']{1,2}(?:\s*/\s*\d+\.\d+m)?)",  # 6'2" or 6'5'' or 6'2" / 1.88m
            r"(\d+['\′]\s*\d+[\"\″']{1,2})",                        # 6'2" or 6'5''
            r"(\d+-\d+)",                                            # 6-2
            r"(\d+\.\d+m)",                                          # 1.88m
            r"Height:\s*([^\,\n]+)",                                 # Height: label format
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
                      'rf': 'Redshirt Freshman'}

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
            parts = [p.strip() for p in text.split('/')]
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


class SeasonVerifier:
    """Centralized season verification logic"""

    @staticmethod
    def verify_season_on_page(html, expected_season: str) -> bool:
        """
        Verify that the roster page is for the expected season

        Args:
            html: BeautifulSoup object or HTML string
            expected_season: Expected season string (e.g., "2024-25")

        Returns:
            bool: True if season matches, False otherwise
        """
        try:
            elements_to_check = []

            # Check h1, h2, and title elements
            for tag in ['h1', 'h2']:
                elements = html.find_all(tag) if hasattr(html, 'find_all') else []
                elements_to_check.extend(elements)

            title = html.find('title') if hasattr(html, 'find') else None
            if title:
                elements_to_check.append(title)

            for element in elements_to_check:
                text = element.get_text(strip=True) if hasattr(element, 'get_text') else str(element)

                # Check for season and 'roster' keyword
                if expected_season in text and 'roster' in text.lower():
                    logger.info(f"✓ Season verification passed: found '{text.strip()}'")
                    return True

            logger.warning(f"✗ Season verification failed: no header found with '{expected_season}' and 'roster'")
            return False

        except Exception as e:
            logger.warning(f"Season verification error: {e}")
            return True  # Default to True if verification fails (don't block scraping)

    @staticmethod
    def is_sidearm_site(html) -> bool:
        """Check if this is a Sidearm-based site"""
        try:
            sidearm_indicators = [
                html.find('li', {'class': 'sidearm-roster-player'}),
                html.find('div', {'class': 'sidearm-roster-list-item'}),
                html.find('span', {'class': 'sidearm-roster-player-name'}),
                html.find_all('div', class_=lambda x: x and 'sidearm' in x.lower())
            ]

            return any(indicator for indicator in sidearm_indicators)
        except Exception as e:
            logger.warning(f"Failed to detect Sidearm site: {e}")
            return False
