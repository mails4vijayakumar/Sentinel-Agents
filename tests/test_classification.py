"""
tests/test_classification.py — Unit tests for Agent 2 classification logic
Run with: pytest tests/test_classification.py -v (no services needed)
"""
import sys
sys.path.insert(0, "agents/agent2")
sys.path.insert(0, "shared")

import pytest
from main import classify_logs

CASES = [
    # (log_lines, event_type, expected_category, expected_error_type)
    (
        ["ERROR java.lang.NullPointerException at PaymentController.java:245"],
        "FAILURE_RATE_INCREASED",
        "application_error", "NullPointerException",
    ),
    (
        ["kernel: Out of memory: Kill process 12345", "OOM kill activated"],
        "HOST_UNAVAILABILITY",
        "infrastructure", "OOM_kill",
    ),
    (
        ["FATAL: remaining connection slots are reserved for non-replication superuser connections"],
        "DATABASE_CONNECTION_FAILURE",
        "database_error", "connection_pool_exhausted",
    ),
    (
        ["No space left on device", "ENOSPC writing to /var/log/app.log"],
        "HOST_UNAVAILABILITY",
        "infrastructure", "disk_full",
    ),
    (
        ["WARN Health check returning 503", "ERROR 502 Bad Gateway"],
        "FAILURE_RATE_INCREASED",
        "application_error", "service_unavailable",
    ),
    (
        [],  # No logs — should fall back to event type
        "HOST_UNAVAILABILITY",
        "infrastructure", "HOST_UNAVAILABILITY",
    ),
    (
        [],
        "DATABASE_CONNECTION_FAILURE",
        "database_error", "DATABASE_CONNECTION_FAILURE",
    ),
]

@pytest.mark.parametrize("lines,event_type,expected_cat,expected_type", CASES)
def test_classification(lines, event_type, expected_cat, expected_type):
    result = classify_logs(lines, event_type)
    assert result["category"] == expected_cat, \
        f"Expected {expected_cat}, got {result['category']} for lines: {lines[:1]}"
    assert result["error_type"] == expected_type, \
        f"Expected error type {expected_type}, got {result['error_type']}"

def test_confidence_increases_with_more_matches():
    few_lines = ["ERROR NullPointerException"]
    many_lines = ["ERROR NullPointerException"] * 5
    r_few = classify_logs(few_lines, "FAILURE_RATE_INCREASED")
    r_many = classify_logs(many_lines, "FAILURE_RATE_INCREASED")
    assert r_many["confidence"] >= r_few["confidence"]

def test_confidence_capped_at_99():
    lines = ["ERROR NullPointerException"] * 50
    result = classify_logs(lines, "FAILURE_RATE_INCREASED")
    assert result["confidence"] <= 99.9
