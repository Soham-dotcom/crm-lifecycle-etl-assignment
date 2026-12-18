"""Unit tests for pure field cleaning and validation helpers."""

from datetime import date

import pytest

from src.clean import (
    clean_activity_type,
    clean_amount,
    clean_company_size,
    clean_country,
    clean_email,
    clean_lead_status,
    clean_name,
    clean_opp_stage,
    clean_phone,
    clean_ticket_severity,
    clean_ticket_status,
    parse_date,
)


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("2026-11-16", date(2026, 11, 16)),
        ("16/11/2026", date(2026, 11, 16)),
        ("16-Nov-2026", date(2026, 11, 16)),
        (" 01/09/2026 ", date(2026, 9, 1)),
        ("", None),
        ("not-a-date", None),
        ("2026-13-40", None),
    ],
)
def test_parse_date(raw, expected):
    assert parse_date(raw) == expected


@pytest.mark.parametrize(
    "raw,expected_email,expected_err",
    [
        ("  Alice.Smith@Example.COM ", "alice.smith@example.com", None),
        ("", None, "missing_email"),
        ("   ", None, "missing_email"),
        ("john.doe@@mail.com", None, "invalid_email_format"),
        ("no-at-sign.com", None, "invalid_email_format"),
        ("a@b", None, "invalid_email_format"),
        ("x y@z.com", None, "invalid_email_format"),
    ],
)
def test_clean_email(raw, expected_email, expected_err):
    assert clean_email(raw) == (expected_email, expected_err)


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("(885) 555-6147", "(885) 555-6147"),
        ("+91 9877834855", "+91 9877834855"),
        ("12345", None),
        ("", None),
        ("   ", None),
    ],
)
def test_clean_phone(raw, expected):
    assert clean_phone(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("5000", 5000.0),
        ("$60,000", 60000.0),
        (" $120,000.50 ", 120000.5),
        ("0", None),
        ("-500", None),
        ("abc", None),
        ("", None),
    ],
)
def test_clean_amount(raw, expected):
    assert clean_amount(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("USA", "United States"),
        ("us", "United States"),
        ("United States", "United States"),
        ("UK", "United Kingdom"),
        ("United Kingdom", "United Kingdom"),
        ("IN", "India"),
        ("india", "India"),
        ("UAE", "United Arab Emirates"),
        ("Germany", "Germany"),
        ("", "Unknown"),
    ],
)
def test_clean_country(raw, expected):
    assert clean_country(raw) == expected


def test_clean_status_size_and_enums():
    assert clean_lead_status("NEW") == "New"
    assert clean_lead_status("qualified") == "Qualified"
    assert clean_lead_status("unknown_val") is None
    assert clean_company_size("500") == 500
    assert clean_company_size("") is None
    assert clean_company_size("-10") is None
    assert clean_name("  emma  roy ") == "Emma Roy"
    assert clean_activity_type("DEMO_REQUEST") == "demo_request"
    assert clean_activity_type("fax") is None
    assert clean_opp_stage("closed won") == "Closed Won"
    assert clean_ticket_status("ESCALATED") == "Escalated"
    assert clean_ticket_severity("high") == "High"
