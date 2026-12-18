"""Pure, testable field cleaning and validation helpers."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Optional, Tuple

DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y")

EMAIL_PATTERN = re.compile(r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$")

COUNTRY_MAP = {
    "usa": "United States",
    "us": "United States",
    "u.s.": "United States",
    "u.s.a.": "United States",
    "united states": "United States",
    "uk": "United Kingdom",
    "u.k.": "United Kingdom",
    "united kingdom": "United Kingdom",
    "in": "India",
    "india": "India",
    "de": "Germany",
    "germany": "Germany",
    "uae": "United Arab Emirates",
    "united arab emirates": "United Arab Emirates",
}

LEAD_STATUS_MAP = {
    "new": "New",
    "working": "Working",
    "qualified": "Qualified",
    "converted": "Converted",
    "lost": "Lost",
    "disqualified": "Disqualified",
}

ACTIVITY_TYPES = {
    "web_visit",
    "email_open",
    "form_submit",
    "call",
    "meeting",
    "demo_request",
}

OPP_STAGE_MAP = {
    "qualification": "Qualification",
    "proposal": "Proposal",
    "negotiation": "Negotiation",
    "closed won": "Closed Won",
    "closed lost": "Closed Lost",
}

TICKET_STATUS_MAP = {
    "open": "Open",
    "pending": "Pending",
    "escalated": "Escalated",
    "closed": "Closed",
}

TICKET_SEVERITY_MAP = {
    "low": "Low",
    "medium": "Medium",
    "high": "High",
}


def parse_date(raw: Optional[str]) -> Optional[date]:
    """Parse supported CRM date formats to a date object, or None if invalid."""
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def clean_email(raw: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """Trim, lowercase, and validate an email address.

    Returns (normalized_email, error_reason).
    """
    if raw is None or not raw.strip():
        return None, "missing_email"
    normalized = raw.strip().lower()
    if ".." in normalized or not EMAIL_PATTERN.match(normalized):
        return None, "invalid_email_format"
    return normalized, None


def clean_phone(raw: Optional[str]) -> Optional[str]:
    """Return trimmed phone if it contains at least 10 digits, else None."""
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    digits = re.sub(r"\D", "", text)
    if len(digits) < 10:
        return None
    return text


def clean_amount(raw: Optional[str]) -> Optional[float]:
    """Parse currency string (handling '$' and commas) into a positive float."""
    if raw is None:
        return None
    text = re.sub(r"[$,\s]", "", raw.strip())
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    if value <= 0:
        return None
    return round(value, 2)


def clean_company_size(raw: Optional[str]) -> Optional[int]:
    """Parse positive integer employee count, or None if blank/invalid."""
    if raw is None:
        return None
    text = raw.strip().replace(",", "")
    if not text:
        return None
    try:
        val = int(text)
    except ValueError:
        return None
    return val if val > 0 else None


def clean_country(raw: Optional[str]) -> str:
    """Normalize country names and ISO codes; blank becomes 'Unknown'."""
    if raw is None or not raw.strip():
        return "Unknown"
    key = raw.strip().lower()
    return COUNTRY_MAP.get(key, raw.strip().title())


def clean_lead_status(raw: Optional[str]) -> Optional[str]:
    """Normalize lead status casing against allowed values."""
    if raw is None or not raw.strip():
        return None
    return LEAD_STATUS_MAP.get(raw.strip().lower())


def clean_name(raw: Optional[str]) -> str:
    """Normalize person name casing and trim whitespace."""
    if raw is None:
        return ""
    return " ".join(raw.strip().split()).title()


def clean_text(raw: Optional[str]) -> Optional[str]:
    """Trim free-text field, returning None when empty."""
    if raw is None:
        return None
    text = raw.strip()
    return text if text else None


def clean_activity_type(raw: Optional[str]) -> Optional[str]:
    """Validate and normalize activity_type."""
    if raw is None or not raw.strip():
        return None
    val = raw.strip().lower()
    return val if val in ACTIVITY_TYPES else None


def clean_opp_stage(raw: Optional[str]) -> Optional[str]:
    """Validate and normalize opportunity stage."""
    if raw is None or not raw.strip():
        return None
    return OPP_STAGE_MAP.get(raw.strip().lower())


def clean_ticket_status(raw: Optional[str]) -> Optional[str]:
    """Validate and normalize support ticket status."""
    if raw is None or not raw.strip():
        return None
    return TICKET_STATUS_MAP.get(raw.strip().lower())


def clean_ticket_severity(raw: Optional[str]) -> Optional[str]:
    """Validate and normalize support ticket severity."""
    if raw is None or not raw.strip():
        return None
    return TICKET_SEVERITY_MAP.get(raw.strip().lower())
