"""
shared/models.py — Shared Pydantic models used across all agents
"""
from __future__ import annotations
from typing import Optional, List, Literal
from datetime import datetime
from pydantic import BaseModel, Field


# ── Agent 1 → Agent 2 ──────────────────────────────────────

class OrchestratorEvent(BaseModel):
    """Output of Agent 1. Input to Agent 2."""
    pipeline_run_id: str
    problem_id: str                    # PROB-48291
    state: Literal["OPEN", "RESOLVED"]
    severity: str                      # AVAILABILITY, PERFORMANCE, ERROR, etc.
    impact_level: str                  # APPLICATION, INFRASTRUCTURE, SERVICES
    event_type: str                    # FAILURE_RATE_INCREASED, HOST_UNAVAILABILITY, etc.
    priority_number: int               # 1, 2, or 3
    priority_label: str                # P1 — Critical
    entity_id: str                     # SERVICE-abc123
    entity_name: str                   # payment-service
    entity_type: str                   # SERVICE, HOST, APPLICATION
    host_name: Optional[str] = None
    management_zone: Optional[str] = None
    environment: str = "PRODUCTION"
    dynatrace_url: str
    splunk_index: str                  # prod, syslog, staging
    received_at: datetime = Field(default_factory=datetime.utcnow)


# ── Agent 2 → Agent 3 ──────────────────────────────────────

class LogEvidence(BaseModel):
    line: str
    level: str   # ERROR, WARN, INFO
    timestamp: Optional[str] = None

class ClassifiedEvent(OrchestratorEvent):
    """Output of Agent 2. Input to Agent 3."""
    error_category: Literal["application_error", "infrastructure", "database_error", "unknown"]
    error_type: str                    # NullPointerException, OOM, connection_pool_exhausted
    snow_category: str                 # Application, Infrastructure, Database
    snow_subcategory: str              # Runtime Error, Host Down, Connection Error
    assigned_team: str                 # Application Team
    classification_confidence: float   # 91.4
    log_evidence: List[LogEvidence] = []
    splunk_query: str = ""
    hypothesis_confirmed: bool = False
    classified_at: datetime = Field(default_factory=datetime.utcnow)


# ── Agent 3 → Agent 4 ──────────────────────────────────────

class IncidentCreatedEvent(ClassifiedEvent):
    """Output of Agent 3. Input to Agent 4."""
    incident_number: str               # INC0047821
    incident_sys_id: str               # abc123def456
    incident_url: str
    incident_created_at: datetime = Field(default_factory=datetime.utcnow)


# ── Agent 4 → Agent 5 ──────────────────────────────────────

class AssignedIncidentEvent(IncidentCreatedEvent):
    """Output of Agent 4. Input to Agent 5."""
    assignee_name: str
    assignee_email: str
    assignee_sys_id: str
    assignment_group_name: str
    assignment_group_sys_id: str
    on_call_source: Literal["pagerduty", "opsgenie", "static_fallback"]
    assignment_work_note: str
    assigned_at: datetime = Field(default_factory=datetime.utcnow)


# ── Agent 5 → Agent 6 ──────────────────────────────────────

class NotifiedIncidentEvent(AssignedIncidentEvent):
    """Output of Agent 5. Input to Agent 6."""
    channels_attempted: List[str] = []
    channels_delivered: List[str] = []
    channels_failed: List[str] = []
    notification_timestamp: datetime = Field(default_factory=datetime.utcnow)
    teams_delivered: bool = False
    email_message_id: Optional[str] = None
    pagerduty_dedup_key: Optional[str] = None
    p1_escalation_scheduled: bool = False


# ── Agent 6 → Agent 7 ──────────────────────────────────────

class KBArticle(BaseModel):
    article_id: str
    title: str
    url: str
    space: str
    score: float
    tier: int
    updated_by: Optional[str] = None
    updated_at: Optional[str] = None
    resolution_steps: List[str] = []
    key_commands: List[str] = []
    staleness_warning: bool = False

class KBEnrichedIncidentEvent(NotifiedIncidentEvent):
    """Output of Agent 6. Input to Agent 7."""
    kb_articles_found: int = 0
    kb_articles: List[KBArticle] = []
    kb_enriched_at: datetime = Field(default_factory=datetime.utcnow)


# ── Agent 7 final output ────────────────────────────────────

class DeploymentCorrelation(BaseModel):
    commit_sha: str
    deployed_by: str
    deployed_at: str
    error_onset_at: str
    delta_minutes: float
    files_changed: List[str] = []
    lines_added: int = 0
    lines_removed: int = 0
    stack_trace_overlap: List[str] = []

class RCAResult(BaseModel):
    verdict: Literal[
        "deployment_regression",
        "probable_deployment_regression",
        "uncertain",
        "non_deployment"
    ]
    confidence: float
    temporal_score: float
    file_score: float
    timeline_score: float
    davis_score: float
    deployment: Optional[DeploymentCorrelation] = None
    rollback_command: Optional[str] = None
    recommended_action: str
    rca_generated_at: datetime = Field(default_factory=datetime.utcnow)
