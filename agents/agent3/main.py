"""
Agent 3 — Incident Creator
Creates a ServiceNow incident from the ClassifiedEvent.
Idempotent: checks Redis before every attempt.
"""
import os, httpx, asyncio, logging
from datetime import datetime, timezone
from fastapi import FastAPI, Header, HTTPException

import sys; sys.path.insert(0, "/app/shared")
from models import ClassifiedEvent, IncidentCreatedEvent
from redis_client import get_incident_binding, set_incident_binding, store_pipeline_event

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent3")
app = FastAPI(title="Agent 3 — Incident Creator")

IMPACT_MAP = {1: "1", 2: "2", 3: "3"}
URGENCY_MAP = {1: "1", 2: "1", 3: "2"}

SHORT_DESC_TEMPLATES = {
    "application_error": "P{p} failure rate on {entity} — {etype} in production",
    "infrastructure":    "P{p} host issue on {entity} — {etype}",
    "database_error":    "P{p} database issue on {entity} — {etype}",
    "unknown":           "P{p} alert on {entity} — {etype}",
}


def build_short_description(event: ClassifiedEvent) -> str:
    tmpl = SHORT_DESC_TEMPLATES.get(event.error_category, SHORT_DESC_TEMPLATES["unknown"])
    return tmpl.format(p=event.priority_number, entity=event.entity_name,
                       etype=event.error_type.replace("_", " "))


def build_long_description(event: ClassifiedEvent) -> str:
    evidence_lines = "\n".join(f"  [{i+1}] {e.level} {e.line}"
                                for i, e in enumerate(event.log_evidence[:5]))
    return f"""=== AUTOMATED INCIDENT — AI ORCHESTRATOR ===

Dynatrace Problem : {event.problem_id}
Alert Type        : {event.event_type}
Affected Entity   : {event.entity_name} ({event.entity_type})
Host              : {event.host_name or 'N/A'}
Environment       : {event.environment}
Detected At       : {event.received_at}
Dynatrace URL     : {event.dynatrace_url}

=== ERROR CLASSIFICATION ===

Category          : {event.snow_category} / {event.snow_subcategory}
Assigned Team     : {event.assigned_team}
Confidence        : {event.classification_confidence:.1f}%

=== LOG EVIDENCE (from Splunk) ===

{evidence_lines or '  No log evidence captured'}

=== SPLUNK QUERY ===

  {event.splunk_query}

=== AUTOMATION METADATA ===

  Pipeline Run ID   : {event.pipeline_run_id}
  Created By        : ServiceNow Incident Creator (Agent 3)
"""


async def get_snow_token() -> str:
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            f"{os.environ['SNOW_INSTANCE_URL']}/oauth_token.do",
            data={
                "grant_type": "client_credentials",
                "client_id": os.environ["SNOW_CLIENT_ID"],
                "client_secret": os.environ["SNOW_CLIENT_SECRET"],
            },
        )
        r.raise_for_status()
        return r.json()["access_token"]


async def resolve_cmdb_ci(entity_name: str, token: str) -> str | None:
    """Resolve entity name to SNOW CMDB sys_id."""
    r = await get_redis_ci(entity_name)
    if r:
        return r
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{os.environ['SNOW_INSTANCE_URL']}/api/now/table/cmdb_ci",
                params={"name": entity_name, "operational_status": "1", "sysparm_limit": "1"},
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )
            if resp.status_code == 200:
                results = resp.json().get("result", [])
                if results:
                    return results[0].get("sys_id")
    except Exception as e:
        log.warning(f"CMDB lookup failed for {entity_name}: {e}")
    return None


_cmdb_cache: dict = {}

async def get_redis_ci(entity_name: str) -> str | None:
    return _cmdb_cache.get(entity_name)

def cache_ci(entity_name: str, sys_id: str):
    _cmdb_cache[entity_name] = sys_id


async def create_incident_with_retry(event: ClassifiedEvent) -> dict:
    last_err = None
    for attempt, wait in enumerate([0, 2, 4, 8]):
        # Idempotency check before every attempt
        existing = await get_incident_binding(event.problem_id)
        if existing:
            log.info(f"Idempotency: returning existing {existing['incident_number']}")
            return existing

        if wait:
            await asyncio.sleep(wait)

        try:
            token = await get_snow_token()
            cmdb_ci = await resolve_cmdb_ci(event.entity_name, token)

            payload = {
                "category":            event.snow_category.lower(),
                "subcategory":         event.snow_subcategory.lower().replace(" ", "_"),
                "impact":              IMPACT_MAP[event.priority_number],
                "urgency":             URGENCY_MAP[event.priority_number],
                "short_description":   build_short_description(event),
                "description":         build_long_description(event),
                "contact_type":        "monitoring",
                "u_source_tool":       "Dynatrace",
                "u_source_alert_id":   event.problem_id,
                "u_dynatrace_url":     event.dynatrace_url,
                "u_classification_confidence": str(event.classification_confidence),
                "caller_id":           os.environ.get("SNOW_AUTOMATION_USER_SYS_ID", ""),
                "state":               "1",
            }
            if cmdb_ci:
                payload["cmdb_ci"] = cmdb_ci

            async with httpx.AsyncClient(timeout=int(os.environ.get("SNOW_API_TIMEOUT_SECONDS", 15))) as client:
                resp = await client.post(
                    f"{os.environ['SNOW_INSTANCE_URL']}/api/now/table/incident",
                    json=payload,
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                )
                resp.raise_for_status()
                result = resp.json()["result"]
                return {
                    "incident_number": result["number"],
                    "incident_sys_id": result["sys_id"],
                    "incident_url": f"{os.environ['SNOW_INSTANCE_URL']}/incident.do?sys_id={result['sys_id']}",
                }

        except Exception as e:
            last_err = e
            log.warning(f"SNOW attempt {attempt+1} failed: {e}")

    raise RuntimeError(f"All 3 SNOW attempts failed: {last_err}")


@app.post("/intake/classified-event")
async def intake(event: ClassifiedEvent, x_agent2_token: str = Header(None)):
    if x_agent2_token != os.environ.get("AGENT3_SECRET"):
        raise HTTPException(401, "Invalid token")

    result = await create_incident_with_retry(event)

    await set_incident_binding(
        event.problem_id,
        result["incident_number"],
        result["incident_sys_id"],
        result["incident_url"],
        int(os.environ.get("REDIS_INCIDENT_TTL_SECONDS", 86400)),
    )

    created_event = IncidentCreatedEvent(
        **event.model_dump(),
        incident_number=result["incident_number"],
        incident_sys_id=result["incident_sys_id"],
        incident_url=result["incident_url"],
    )

    await store_pipeline_event(event.pipeline_run_id, 3, created_event.model_dump(mode="json"))

    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(
            f"{os.environ['AGENT4_ENDPOINT']}/intake/incident-created-event",
            json=created_event.model_dump(mode="json"),
            headers={"X-Agent3-Token": os.environ["AGENT4_SECRET"]},
        )

    log.info(f"[{event.pipeline_run_id}] Created {result['incident_number']} for {event.problem_id}")
    return {"status": "acknowledged", "incident_number": result["incident_number"]}


@app.get("/health")
async def health():
    return {"agent": "agent3-incident-creator", "status": "healthy", "snow": "connected"}
