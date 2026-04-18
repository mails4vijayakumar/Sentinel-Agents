"""
Agent 1 — Alert Ingestion Agent
Receives Dynatrace problem webhooks, validates, deduplicates, enriches, and
forwards a typed OrchestratorEvent to Agent 2.
"""
import os, json, hmac, uuid, httpx, asyncio, logging
from datetime import datetime
from fastapi import FastAPI, Request, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ValidationError
from typing import Optional

import sys; sys.path.insert(0, "/app/shared")
from models import OrchestratorEvent
from redis_client import get_redis, set_active_problem, store_pipeline_event

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent1")
app = FastAPI(title="Agent 1 — Alert Ingestion")

# ── Severity mapping ────────────────────────────────────────
SEVERITY_MAP: dict[tuple, int] = {
    ("AVAILABILITY", "APPLICATION"):      1,
    ("AVAILABILITY", "INFRASTRUCTURE"):   1,
    ("AVAILABILITY", "SERVICES"):         1,
    ("MONITORING_UNAVAILABLE", "INFRASTRUCTURE"): 1,
    ("PERFORMANCE", "APPLICATION"):       2,
    ("ERROR", "APPLICATION"):             2,
    ("ERROR", "SERVICES"):                2,
    ("RESOURCE_CONTENTION", "INFRASTRUCTURE"): 2,
    ("PERFORMANCE", "INFRASTRUCTURE"):    2,
    ("CUSTOM_ALERT", "APPLICATION"):      3,
    ("PERFORMANCE", "ENVIRONMENT"):       3,
}

SPLUNK_INDEX_MAP: dict[str, str] = {
    "SERVICE":     "prod",
    "APPLICATION": "prod",
    "HOST":        "syslog",
}

PRIORITY_LABELS = {1: "P1 — Critical", 2: "P2 — High", 3: "P3 — Medium"}


class DynatraceWebhook(BaseModel):
    problemId: str
    state: str
    severity: str
    impactLevel: str
    eventType: str
    displayName: Optional[str] = None
    url: Optional[str] = None
    affectedEntities: Optional[list] = []
    tags: Optional[list] = []


async def enrich_entity(entity_id: str) -> dict:
    """Call Dynatrace Entities API. Gracefully degrades on failure."""
    defaults = {"host_name": None, "management_zone": None, "application_name": None, "service_type": "SERVICE"}
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get(
                f"{os.environ['DT_API_BASE_URL']}/api/v2/entities/{entity_id}",
                headers={"Authorization": f"Api-Token {os.environ['DT_API_TOKEN']}"},
            )
            if r.status_code == 200:
                data = r.json()
                return {
                    "host_name": data.get("displayName"),
                    "management_zone": (data.get("managementZones") or [{}])[0].get("name"),
                    "application_name": data.get("displayName"),
                    "service_type": data.get("type", "SERVICE"),
                }
    except Exception as e:
        log.warning(f"Entity enrichment failed for {entity_id}: {e}")
    return defaults


@app.post("/webhook/dynatrace")
async def receive_webhook(
    request: Request,
    x_dynatrace_token: Optional[str] = Header(None),
):
    # Always return 200 to Dynatrace — catch everything internally
    try:
        # Auth
        expected = os.environ.get("DYNATRACE_WEBHOOK_SECRET", "")
        if not expected or not hmac.compare_digest(x_dynatrace_token or "", expected):
            log.warning("Rejected webhook — invalid token")
            return JSONResponse({"status": "rejected", "reason": "invalid_token"}, status_code=401)

        body = await request.json()

        # Schema validation
        try:
            wh = DynatraceWebhook(**body)
        except ValidationError as e:
            log.error(f"Schema validation failed: {e}")
            # Send to DLQ (simplified: just log)
            return JSONResponse({"status": "dlq", "reason": "schema_invalid"})

        # State filter
        if wh.state == "MERGED":
            return JSONResponse({"status": "suppressed", "reason": "merged"})

        # Deduplication
        is_new = await set_active_problem(wh.problemId)
        if not is_new:
            log.info(f"Duplicate suppressed: {wh.problemId}")
            return JSONResponse({"status": "suppressed", "reason": "duplicate"})

        # Priority
        priority_key = (wh.severity, wh.impactLevel)
        priority_number = SEVERITY_MAP.get(priority_key, 3)
        priority_label = PRIORITY_LABELS[priority_number]

        # Entity
        entity_id = (wh.affectedEntities or [{}])[0].get("entityId", "") if wh.affectedEntities else ""
        entity_name = (wh.affectedEntities or [{}])[0].get("name", wh.displayName or "unknown") if wh.affectedEntities else wh.displayName or "unknown"
        entity_type = "SERVICE"
        if entity_id:
            enrichment = await enrich_entity(entity_id)
            entity_type = enrichment.get("service_type", "SERVICE")
        else:
            enrichment = {"host_name": None, "management_zone": None}

        pipeline_run_id = str(uuid.uuid4())

        event = OrchestratorEvent(
            pipeline_run_id=pipeline_run_id,
            problem_id=wh.problemId,
            state=wh.state,
            severity=wh.severity,
            impact_level=wh.impactLevel,
            event_type=wh.eventType,
            priority_number=priority_number,
            priority_label=priority_label,
            entity_id=entity_id,
            entity_name=entity_name,
            entity_type=entity_type,
            host_name=enrichment.get("host_name"),
            management_zone=enrichment.get("management_zone"),
            dynatrace_url=wh.url or f"{os.environ.get('DT_API_BASE_URL','')}/problems/{wh.problemId}",
            splunk_index=SPLUNK_INDEX_MAP.get(entity_type, "prod"),
        )

        # Store for dashboard
        await store_pipeline_event(pipeline_run_id, 1, event.model_dump(mode="json"))

        # Forward to Agent 2
        agent2_url = f"{os.environ['AGENT2_ENDPOINT']}/intake/orchestrator-event"
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                agent2_url,
                json=event.model_dump(mode="json"),
                headers={"X-Agent1-Token": os.environ["AGENT2_SECRET"]},
            )
            log.info(f"Agent 2 responded {resp.status_code} for {wh.problemId}")

        log.info(f"[{pipeline_run_id}] Pipeline started for {wh.problemId} ({priority_label})")
        return JSONResponse({"status": "processing", "pipeline_run_id": pipeline_run_id, "priority": priority_label})

    except Exception as e:
        log.exception(f"Unhandled error in webhook handler: {e}")
        return JSONResponse({"status": "error", "detail": str(e)})


@app.get("/health")
async def health():
    r = await get_redis()
    await r.ping()
    return {"agent": "agent1-alert-ingestion", "status": "healthy", "redis": "connected"}
