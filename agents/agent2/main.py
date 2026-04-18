"""
Agent 2 — Splunk Log Analyzer
Queries Splunk for log evidence, classifies the error type, maps to the
correct ServiceNow category and team, then forwards to Agent 3.
"""
import os, re, httpx, logging
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse

import sys; sys.path.insert(0, "/app/shared")
from models import OrchestratorEvent, ClassifiedEvent, LogEvidence
from redis_client import store_pipeline_event

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent2")
app = FastAPI(title="Agent 2 — Splunk Log Analyzer")

# ── Classification rules ────────────────────────────────────
CLASSIFICATION_RULES = [
    {
        "pattern": re.compile(r"(NullPointerException|NPE|null pointer)", re.I),
        "category": "application_error", "error_type": "NullPointerException",
        "snow_category": "Application", "snow_subcategory": "Runtime Error",
        "team": "Application Team", "confidence_boost": 0.0,
    },
    {
        "pattern": re.compile(r"(OutOfMemoryError|OOM kill|Killed process|Cannot allocate memory)", re.I),
        "category": "infrastructure", "error_type": "OOM_kill",
        "snow_category": "Infrastructure", "snow_subcategory": "Host Down",
        "team": "Infrastructure Team", "confidence_boost": 0.0,
    },
    {
        "pattern": re.compile(r"(connection pool exhausted|FATAL.*remaining connection slots|too many connections|max_connections)", re.I),
        "category": "database_error", "error_type": "connection_pool_exhausted",
        "snow_category": "Database", "snow_subcategory": "Connection Error",
        "team": "Database Team", "confidence_boost": 0.0,
    },
    {
        "pattern": re.compile(r"(StackOverflowError|ClassNotFoundException|NoClassDefFoundError)", re.I),
        "category": "application_error", "error_type": "JVM_error",
        "snow_category": "Application", "snow_subcategory": "Runtime Error",
        "team": "Application Team", "confidence_boost": 0.0,
    },
    {
        "pattern": re.compile(r"(disk.*full|No space left on device|ENOSPC)", re.I),
        "category": "infrastructure", "error_type": "disk_full",
        "snow_category": "Infrastructure", "snow_subcategory": "Storage",
        "team": "Infrastructure Team", "confidence_boost": 0.0,
    },
    {
        "pattern": re.compile(r"(deadlock|lock wait timeout|Lock timeout)", re.I),
        "category": "database_error", "error_type": "database_deadlock",
        "snow_category": "Database", "snow_subcategory": "Deadlock",
        "team": "Database Team", "confidence_boost": 0.0,
    },
    {
        "pattern": re.compile(r"(HTTP 5[0-9]{2}|502 Bad Gateway|503 Service Unavailable|health check.*fail)", re.I),
        "category": "application_error", "error_type": "service_unavailable",
        "snow_category": "Application", "snow_subcategory": "Availability",
        "team": "Application Team", "confidence_boost": 0.0,
    },
]

# Event type → fallback classification when logs are empty
EVENT_TYPE_FALLBACK = {
    "FAILURE_RATE_INCREASED": ("application_error", "Application", "Runtime Error", "Application Team"),
    "HOST_UNAVAILABILITY":    ("infrastructure", "Infrastructure", "Host Down", "Infrastructure Team"),
    "DATABASE_CONNECTION_FAILURE": ("database_error", "Database", "Connection Error", "Database Team"),
    "RESPONSE_TIME_DEGRADED": ("application_error", "Application", "Performance", "Application Team"),
    "ERROR_COUNT_INCREASED":  ("application_error", "Application", "Runtime Error", "Application Team"),
}


async def query_splunk(index: str, entity_name: str, host_name: str | None) -> list[str]:
    """Execute Splunk search. Returns list of log lines."""
    host_filter = f" host={host_name}" if host_name else ""
    query = (
        f"search index={index}{host_filter} service={entity_name} "
        f"(ERROR OR FATAL OR WARN) earliest=-30m | head 20 | fields _raw"
    )
    try:
        async with httpx.AsyncClient(timeout=15.0, verify=False) as client:
            # Splunk REST API: create job
            resp = await client.post(
                f"{os.environ['SPLUNK_BASE_URL']}/services/search/jobs",
                data={"search": query, "output_mode": "json", "exec_mode": "oneshot", "count": 20},
                headers={"Authorization": f"Bearer {os.environ['SPLUNK_TOKEN']}"},
            )
            if resp.status_code == 200:
                results = resp.json().get("results", [])
                return [r.get("_raw", "") for r in results if r.get("_raw")]
    except Exception as e:
        log.warning(f"Splunk query failed: {e}")
    return []


def classify_logs(lines: list[str], event_type: str) -> dict:
    """Run classification rules against log lines."""
    all_text = " ".join(lines)
    for rule in CLASSIFICATION_RULES:
        if rule["pattern"].search(all_text):
            match_count = sum(1 for l in lines if rule["pattern"].search(l))
            confidence = min(99.9, 70.0 + (match_count * 5.0))
            return {**rule, "confidence": confidence, "matched_lines": match_count}

    # Fallback to event type
    fallback = EVENT_TYPE_FALLBACK.get(event_type, ("unknown", "Application", "Other", "Operations Team"))
    return {
        "category": fallback[0], "error_type": event_type,
        "snow_category": fallback[1], "snow_subcategory": fallback[2],
        "team": fallback[3], "confidence": 55.0, "matched_lines": 0,
    }


@app.post("/intake/orchestrator-event")
async def intake(event: OrchestratorEvent, x_agent1_token: str = Header(None)):
    if x_agent1_token != os.environ.get("AGENT2_SECRET"):
        raise HTTPException(401, "Invalid token")

    log_lines = await query_splunk(event.splunk_index, event.entity_name, event.host_name)

    classification = classify_logs(log_lines, event.event_type)

    # Build evidence
    evidence = []
    pattern = CLASSIFICATION_RULES[0]["pattern"] if classification.get("category") != "unknown" else None
    for line in log_lines[:5]:
        level = "ERROR" if "ERROR" in line or "FATAL" in line else "WARN" if "WARN" in line else "INFO"
        evidence.append(LogEvidence(line=line[:200], level=level))

    splunk_query = (
        f"index={event.splunk_index} host={event.host_name or '*'} "
        f"service={event.entity_name} earliest=-30m"
    )

    classified = ClassifiedEvent(
        **event.model_dump(),
        error_category=classification["category"],
        error_type=classification["error_type"],
        snow_category=classification["snow_category"],
        snow_subcategory=classification["snow_subcategory"],
        assigned_team=classification["team"],
        classification_confidence=classification["confidence"],
        log_evidence=evidence,
        splunk_query=splunk_query,
        hypothesis_confirmed=classification.get("matched_lines", 0) > 0,
    )

    await store_pipeline_event(event.pipeline_run_id, 2, classified.model_dump(mode="json"))

    # Forward to Agent 3
    async with httpx.AsyncClient(timeout=20.0) as client:
        await client.post(
            f"{os.environ['AGENT3_ENDPOINT']}/intake/classified-event",
            json=classified.model_dump(mode="json"),
            headers={"X-Agent2-Token": os.environ["AGENT3_SECRET"]},
        )

    log.info(f"[{event.pipeline_run_id}] Classified as {classification['category']} "
             f"confidence={classification['confidence']:.1f}%")
    return {"status": "acknowledged", "category": classification["category"]}


@app.get("/health")
async def health():
    return {"agent": "agent2-splunk-analyzer", "status": "healthy"}
