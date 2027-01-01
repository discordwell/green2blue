"""Phone number normalization to E.164 format without external dependencies.

Handles common formats: (202) 555-1234, 202-555-1234, 2025551234,
+12025551234, 12025551234, +44 20 7946 0958, 0044 20 7946 0958
(the "00" international access prefix), short codes, etc.

This is intentionally not a full reimplementation of libphonenumber.
It covers the most common cases for SMS/MMS message transfers.
"""

from __future__ import annotations

import re

from green2blue.exceptions import PhoneNormalizationError

# Country calling codes and their expected national number lengths.
# Lengths are tuples of valid lengths (some countries allow variable-length numbers).
COUNTRY_RULES: dict[str, tuple[str, tuple[int, ...]]] = {
    "US": ("1", (10,)),
    "CA": ("1", (10,)),
    "GB": ("44", (10, 11)),
    "UK": ("44", (10, 11)),  # Alias
    "AU": ("61", (9,)),
    "NZ": ("64", (8, 9, 10)),
    "IN": ("91", (10,)),
    "DE": ("49", (10, 11)),
    "FR": ("33", (9,)),
    "IT": ("39", (9, 10)),
    "ES": ("34", (9,)),
    "JP": ("81", (10, 11)),
    "KR": ("82", (10, 11)),
    "CN": ("86", (11,)),
    "BR": ("55", (10, 11)),
    "MX": ("52", (10,)),
    "RU": ("7", (10,)),
    "PH": ("63", (10,)),
    "VN": ("84", (9, 10)),
    "TH": ("66", (9,)),
    "ID": ("62", (10, 11, 12)),
    "MY": ("60", (9, 10)),
    "SG": ("65", (8,)),
    "HK": ("852", (8,)),
    "TW": ("886", (9, 10)),
    "IE": ("353", (9,)),
    "NL": ("31", (9,)),
    "BE": ("32", (9,)),
    "CH": ("41", (9,)),
    "AT": ("43", (10, 11)),
    "SE": ("46", (9, 10)),
    "NO": ("47", (8,)),
    "DK": ("45", (8,)),
    "FI": ("358", (9, 10)),
    "PL": ("48", (9,)),
    "PT": ("351", (9,)),
    "ZA": ("27", (9,)),
    "NG": ("234", (10,)),
    "EG": ("20", (10,)),
    "KE": ("254", (9,)),
    "IL": ("972", (9,)),
    "AE": ("971", (9,)),
    "SA": ("966", (9,)),
    "AR": ("54", (10, 11)),
    "CL": ("56", (9,)),
    "CO": ("57", (10,)),
    "PE": ("51", (9,)),
}

# Reverse lookup: calling code → country code (first match wins)
_CALLING_CODE_TO_COUNTRY: dict[str, str] = {}
for _cc, (_calling, _) in COUNTRY_RULES.items():
    if _calling not in _CALLING_CODE_TO_COUNTRY:
        _CALLING_CODE_TO_COUNTRY[_calling] = _cc

_TRUNK_ZERO_COUNTRIES = {
    "AT",
    "AU",
    "BE",
    "CH",
    "DE",
    "DK",
    "EG",
    "ES",
    "FI",
    "FR",
    "GB",
    "IE",
    "JP",
    "KR",
    "MY",
    "NL",
    "NO",
    "NZ",
    "PL",
    "PT",
    "SE",
    "TH",
    "UK",
    "VN",
    "ZA",
}

# Short codes are typically 5-6 digits. Pass them through as-is.
SHORT_CODE_MAX_LENGTH = 6

# Standard GSM alphanumeric sender IDs are up to 11 chars; Indian DLT headers
# with operator/category prefixes and suffixes (e.g. "AD-AXISBK-S",
# "VK-ICICIBANK-S") can run slightly longer. Allow up to 32 chars for carrier
# variants while rejecting arbitrary long free-form strings.
ALPHANUMERIC_SENDER_MAX_LENGTH = 32

# Valid alphanumeric SMS sender ID: starts with an ASCII letter or digit,
# contains only ASCII letters, digits, spaces, dots, hyphens, underscores, or &,
# and (checked in is_alphanumeric_sender) includes at least one ASCII letter.
_ALPHANUMERIC_SENDER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._&-]*$")

# Strip all non-digit characters except leading +
_STRIP_RE = re.compile(r"[^\d+]")


def is_alphanumeric_sender(value: str) -> bool:
    """Return True if value looks like an alphanumeric SMS sender ID.

    Examples that return True:
        - Indian DLT headers: "AD-AXISBK-S", "AX-IDFCFB-S", "JE-JioPay-S"
        - Brand sender IDs: "Google", "Paytm", "AMAZON"
        - Mixed alphanumeric IDs: "AX-611123", "JIO5G", "ICICI1", "2FA-AUTH"

    Examples that return False:
        - Numeric phone numbers: "+919876543210", "9876543210", "(202) 555-1234"
        - Short codes: "12345", "56161"
        - Emails: "user@example.com"
        - Invalid strings: "", "   ", "+", "---", "+123abc"
    """
    if not value:
        return False
    stripped = value.strip()
    if not stripped or len(stripped) > ALPHANUMERIC_SENDER_MAX_LENGTH:
        return False
    if not any("A" <= ch <= "Z" or "a" <= ch <= "z" for ch in stripped):
        return False
    return bool(_ALPHANUMERIC_SENDER_RE.match(stripped))


def normalize_address(address: str, country: str = "US") -> str:
    """Normalize an SMS/MMS sender or recipient address.

    Alphanumeric sender IDs (e.g., ``AD-AXISBK-S``, ``JE-JioPay-S``,
    ``Google``, ``AX-611123``) are preserved verbatim (with only leading and
    trailing whitespace stripped) and are NOT passed through phone-number
    normalization. Numeric phone numbers and short codes are normalized with
    :func:`normalize_phone`.

    Args:
        address: Raw sender or recipient address string.
        country: ISO 3166-1 alpha-2 country code for national numbers
                 without a country calling code (default: US).

    Returns:
        Normalized E.164 phone number, short code, or preserved alphanumeric
        sender ID.

    Raises:
        PhoneNormalizationError: If the address is empty or an invalid numeric
            phone number.
    """
    if not address or not address.strip():
        raise PhoneNormalizationError(f"Empty phone number: {address!r}")

    stripped = address.strip()
    if is_alphanumeric_sender(stripped):
        return stripped

    return normalize_phone(stripped, country)


def normalize_phone(number: str, country: str = "US") -> str:
    """Normalize a phone number to E.164 format.

    Args:
        number: Raw phone number string in any common format.
        country: ISO 3166-1 alpha-2 country code for national numbers
                 without a country calling code (default: US).

    Returns:
        E.164 formatted number (e.g., "+12025551234").

    Raises:
        PhoneNormalizationError: If the number cannot be normalized.
    """
    if not number or not number.strip():
        raise PhoneNormalizationError(f"Empty phone number: {number!r}")

    original = number
    country = country.upper()

    # Strip whitespace and formatting characters
    cleaned = _STRIP_RE.sub("", number.strip())

    # Handle empty result after stripping
    if not cleaned or cleaned == "+":
        raise PhoneNormalizationError(f"No digits in phone number: {original!r}")

    # Detect and preserve leading +
    has_plus = cleaned.startswith("+")
    digits = cleaned.lstrip("+")

    if not digits:
        raise PhoneNormalizationError(f"No digits in phone number: {original!r}")

    # Short codes: 5-6 digit numbers without +. Pass through as-is.
    if not has_plus and len(digits) <= SHORT_CODE_MAX_LENGTH:
        return digits

    # Already has + prefix — validate and return
    if has_plus:
        return _validate_international(digits, original)

    # International access prefix "00" (ITU-T E.123): outside North America,
    # "00<country code><national number>" is how "+<country code><national
    # number>" is dialed and is commonly how phones store foreign contacts
    # (e.g. a German number saved as 0049170... on a UK phone). No national
    # numbering plan assigns subscriber numbers that begin with 00, so a
    # leading 00 unambiguously means "international" regardless of `country`.
    # Strip it and validate as E.164. Short codes were already returned above,
    # so this only sees numbers long enough to plausibly be international.
    if digits.startswith("00"):
        return _validate_international(digits[2:], original)

    # No + prefix — try to interpret as national or with implicit country code
    if country not in COUNTRY_RULES:
        # Unknown country — if it looks like it has a calling code (11+ digits), assume +
        if len(digits) >= 11:
            return _validate_international(digits, original)
        raise PhoneNormalizationError(
            f"Unknown country code {country!r} for number {original!r}",
            hint=f"Use a supported country code. Supported: {', '.join(sorted(COUNTRY_RULES))}",
        )

    calling_code, valid_lengths = COUNTRY_RULES[country]

    # Check if the number already starts with the calling code
    if digits.startswith(calling_code):
        national = digits[len(calling_code) :]
        if len(national) in valid_lengths:
            return f"+{calling_code}{national}"

    # Some countries use a domestic trunk "0" prefix that is omitted in E.164.
    if country in _TRUNK_ZERO_COUNTRIES and digits.startswith("0"):
        national = digits[1:]
        if len(national) in valid_lengths:
            return f"+{calling_code}{national}"

    # Try as a bare national number
    if len(digits) in valid_lengths:
        return f"+{calling_code}{digits}"

    # For NANP countries (US/CA), handle 11-digit numbers starting with 1
    if calling_code == "1" and len(digits) == 11 and digits.startswith("1"):
        return f"+{digits}"

    # 7-digit local numbers (no area code) — common in older messages.
    # We can't infer the area code, so pass through as-is like short codes.
    if calling_code == "1" and len(digits) == 7:
        return digits

    # Indian extended SMS short codes (e.g., 56161702, 57575711, 59039518,
    # 59029414): 7-8 digit service/OTP codes that are not E.164 numbers.
    # Pass them through as-is like 5-6 digit short codes.
    if country == "IN" and len(digits) in (7, 8) and not digits.startswith("0"):
        return digits

    # Nothing worked — give a useful error
    raise PhoneNormalizationError(
        f"Cannot normalize {original!r} for country {country}. "
        f"Expected {valid_lengths} digits (national) or with +{calling_code} prefix.",
        hint="Check the number or try a different --country value.",
    )


def _validate_international(digits: str, original: str) -> str:
    """Validate and return an E.164 number from digits that had a + prefix."""
    if len(digits) < 7 or len(digits) > 15:
        raise PhoneNormalizationError(
            f"International number +{digits} has invalid length ({len(digits)} digits). "
            f"E.164 requires 7-15 digits. Original: {original!r}"
        )
    return f"+{digits}"


def strip_to_digits(number: str) -> str:
    """Strip a phone number to just digits (no + prefix)."""
    return re.sub(r"\D", "", number)
