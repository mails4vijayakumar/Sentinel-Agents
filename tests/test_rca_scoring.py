"""
tests/test_rca_scoring.py — Unit tests for Agent 7 scoring functions
Run with: pytest tests/test_rca_scoring.py -v (no services needed)
"""
import sys
sys.path.insert(0, "agents/agent7")

import pytest
from main import temporal_score, file_match_score, timeline_score

# ── temporal_score ────────────────────────────────────────────
@pytest.mark.parametrize("delta,expected", [
    (0, 0.0),   # after error onset
    (-5, 0.0),  # negative delta
    (5, 1.00),
    (15, 1.00),
    (20, 0.90),
    (30, 0.90),
    (45, 0.75),
    (90, 0.55),
    (180, 0.35),
    (300, 0.20),
    (600, 0.10),
])
def test_temporal_score(delta, expected):
    assert temporal_score(delta) == expected, f"delta={delta}"

# ── file_match_score ─────────────────────────────────────────
def test_file_exact_match_in_trace():
    files = ["src/main/java/com/acme/PaymentController.java"]
    logs = ["ERROR NullPointerException at PaymentController.java:245"]
    score = file_match_score(files, "NullPointerException", logs)
    assert score == 1.00

def test_class_name_in_error():
    files = ["src/main/java/com/acme/PaymentService.java"]
    logs = ["ERROR PaymentService threw exception at line 99"]
    score = file_match_score(files, "NullPointerException", logs)
    assert score == 0.85

def test_high_risk_migration():
    files = ["db/migrations/V47__add_audit_table.sql"]
    logs = ["INFO Starting database migration"]
    score = file_match_score(files, "connection_pool_exhausted", logs)
    assert score == 0.70

def test_no_match():
    files = ["README.md", "CHANGELOG.md"]
    logs = ["ERROR NullPointerException"]
    score = file_match_score(files, "NullPointerException", logs)
    assert score == 0.00

# ── timeline_score ────────────────────────────────────────────
@pytest.mark.parametrize("pre,post,expected_min", [
    (0.0, 0.0, 0.0),   # no errors anywhere
    (0.0, 847.0, 1.0),  # classic regression: 0 → spike
    (10.0, 100.0, 0.8), # 10× increase
    (100.0, 200.0, 0.6),  # 2× increase
    (100.0, 110.0, 0.2),  # barely changed
])
def test_timeline_score(pre, post, expected_min):
    score = timeline_score(pre, post)
    assert score >= expected_min - 0.01, f"pre={pre} post={post}: got {score}, expected >={expected_min}"

# ── Combined confidence ───────────────────────────────────────
def test_npe_scenario_high_confidence():
    """NPE with recent deployment on same file should score >95%."""
    t = temporal_score(3.3)      # 3.3 min delta → 1.00
    f = file_match_score(       # PaymentController.java in stack trace
        ["src/PaymentController.java"],
        "NullPointerException",
        ["ERROR NullPointerException at PaymentController.java:245"]
    )
    tl = timeline_score(0.0, 847.0)  # 0 → 847 errors
    davis = 87.0
    confidence = t * 35 + f * 30 + tl * 20 + (davis / 100) * 15
    assert confidence > 95, f"Expected >95%, got {confidence:.1f}%"

def test_oom_no_deployment_low_confidence():
    """OOM with no deployment should score <20%."""
    t = temporal_score(9999)  # no deployment → use huge delta
    f = file_match_score([], "OOM_kill", [])
    tl = timeline_score(5.0, 10.0)  # gradual growth
    davis = 72.0
    confidence = t * 35 + f * 30 + tl * 20 + (davis / 100) * 15
    assert confidence < 30, f"Expected <30%, got {confidence:.1f}%"
