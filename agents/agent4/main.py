"""
Agent 4 — Team Assignment Agent
Routes the incident to the correct team queue and resolves the on-call engineer.
"""
import os, httpx, logging
from datetime import datetime, timezone
from fastapi import FastAPI, Header, HTTPException

import sys; sys.path.insert(0, "/app/shared")
from models import IncidentCreatedEvent, AssignedIncidentEvent
from redis_client import store_pipeline_event

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent4")
app = FastAPI(title="Agent 4 — Team Assignment")

ROUTING_MATRIX = {
    ("application_error", 1): {"queue": "APP-PROD-SUPPORT",  "pd_schedule_env": "PD_SCHEDULE_APP",  "escalate": False},
    ("application_error", 2): {"queue": "APP-PROD-SUPPORT",  "pd_schedule_env": "PD_SCHEDULE_APP",  "escalate": False},
    ("application_error", 3): {"queue": "APP-PROD-SUPPORT",  "pd_schedule_env": "PD_SCHEDULE_APP",  "escalate": False},
    ("infrastructure",    1): {"queue": "INFRA-CRITICAL",    "pd_schedule_env": "PD_SCHEDULE_INFRA","escalate": True},
    ("infrastructure",    2): {"queue": "INFRA-CRITICAL",    "pd_schedule_env": "PD_SCHEDULE_INFRA","escalate": False},
    ("infrastructure",    3): {"queue": "INFRA-CRITICAL",    "pd_schedule_env": "PD_SCHEDULE_INFRA","escalate": False},
    ("database_error",    1): {"queue": "DBA-PRODUCTION",    "pd_schedule_env": "PD_SCHEDULE_DBA",  "escalate": False},
    ("database_error",    2): {"queue": "DBA-PRODUCTION",    "pd_schedule_env": "PD_SCHEDULE_DBA",  "escalate": False},
    ("database_error",    3): {"queue": "DBA-PRODUCTION",    "pd_schedule_env": "PD_SCHEDULE_DBA",  "escalate": False},
    ("unknown",           1): {"queue": "TRIAGE-DEFAULT",    "pd_schedule_env": None,               "escalate": False},
    ("unknown",           2): {"queue": "TRIAGE-DEFAULT",    "pd_schedule_env": None,               "escalate": False},
    ("unknown",           3): {"queue": "TRIAGE-DEFAULT",    "pd_schedule_env": None,               "escalate": False},
}

TEAM_NAME_MAP = {
    "application_error": "Application Team",
    "infrastructure":    "Infrastructure Team",
    "database_error":    "Database Team",
    "unknown":           "Operations Team",
}

# Static fallback leads per team
FALLBACK_LEADS = {
    "application_error": {"name": "App Lead (fallback)", "email": "app-lead@acme.com", "sys_id": "fallback_app"},
    "infrastructure":    {"name": "Infra Lead (fallback)", "email": "infra-lead@acme.com", "sys_id": "fallback_infra"},
    "database_error":    {"name": "DBA Lead (fallback)", "email": "dba-lead@acme.com", "sys_id": "fallback_dba"},
    "unknown":           {"name": "Ops Lead (fallback)", "email": "ops-lead@acme.com", "sys_id": "fallback_ops"},
}


async def get_oncall_from_pagerduty(schedule_id: str) -> dict | None:
    try:
        now = datetime.now(timezone.utc).isoformat()
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.get(
                f"https://api.pagerduty.com/schedules/{schedule_id}",
                params={"since": now, "until": now},
                headers={"Authorization": f"Token token={os.environ['PAGERDUTY_API_KEY']}",
                         "Accept": "application/vnd.pagerduty+json;version=2"},
            )
            if r.status_code == 200:
                schedule = r.json().get("schedule", {})
                entries = schedule.get("final_schedule", {}).get("rendered_schedule_entries", [])
                if entries:
                    user = entries[0].get("user", {})
                    return {"name": user.get("summary"), "email": user.get("email"), "sys_id": None}
    except Exception as e:
        log.warning(f"PagerDuty lookup failed: {e}")
    return None


async def resolve_snow_user(email: str, token: str) -> str | None:
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.get(
                f"{os.environ['SNOW_INSTANCE_URL']}/api/now/table/sys_user",
                params={"email": email, "sysparm_limit": 1},
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )
            if r.status_code == 200:
                results = r.json().get("result", [])
                if results:
                    return results[0].get("sys_id")
    except Exception as e:
        log.warning(f"SNOW user lookup failed: {e}")
    return None


async def get_snow_token() -> str:
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(
            f"{os.environ['SNOW_INSTANCE_URL']}/oauth_token.do",
            data={"grant_type": "client_credentials",
                  "client_id": os.environ["SNOW_CLIENT_ID"],
                  "client_secret": os.environ["SNOW_CLIENT_SECRET"]},
        )
        r.raise_for_status()
        return r.json()["access_token"]


async def get_group_sys_id(queue_name: str, token: str) -> str | None:
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.get(
                f"{os.environ['SNOW_INSTANCE_URL']}/api/now/table/sys_user_group",
                params={"name": queue_name, "sysparm_limit": 1},
                headers={"Authorization": f"Bearer {token}"},
            )
            if r.status_code == 200:
                results = r.json().get("result", [])
                if results:
                    return results[0].get("sys_id")
    except Exception:
        pass
    return None


@app.post("/intake/incident-created-event")
async def intake(event: IncidentCreatedEvent, x_agent3_token: str = Header(None)):
    if x_agent3_token != os.environ.get("AGENT4_SECRET"):
        raise HTTPException(401, "Invalid token")

    routing = ROUTING_MATRIX.get(
        (event.error_category, event.priority_number),
        ROUTING_MATRIX[("unknown", event.priority_number)] if ("unknown", event.priority_number) in ROUTING_MATRIX else ROUTING_MATRIX[("unknown", 3)]
    )

    pd_schedule_id = os.environ.get(routing["pd_schedule_env"]) if routing["pd_schedule_env"] else None
    oncall = None
    if pd_schedule_id:
        oncall = await get_oncall_from_pagerduty(pd_schedule_id)
    if not oncall:
        oncall = FALLBACK_LEADS[event.error_category]
        on_call_source = "static_fallback"
    else:
        on_call_source = "pagerduty"

    snow_token = await get_snow_token()
    user_sys_id = oncall.get("sys_id") or await resolve_snow_user(oncall["email"], snow_token) or "unknown"
    group_sys_id = await get_group_sys_id(routing["queue"], snow_token) or "unknown"

    # PATCH incident in SNOW
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.patch(
                f"{os.environ['SNOW_INSTANCE_URL']}/api/now/table/incident/{event.incident_sys_id}",
                json={
                    "assignment_group": group_sys_id,
                    "assigned_to": user_sys_id,
                    "state": "2",
                    "business_stc": "1",
                },
                headers={"Authorization": f"Bearer {snow_token}", "Content-Type": "application/json"},
            )
    except Exception as e:
        log.warning(f"SNOW assignment PATCH failed: {e}")

    work_note = (
        f"[Agent 4 — Team Assignment]\n"
        f"Routing: {event.error_category} → {TEAM_NAME_MAP[event.error_category]} | Queue: {routing['queue']}\n"
        f"Assignee: {oncall['name']} (on-call resolved from {on_call_source})\n"
        f"Confidence: {event.classification_confidence:.1f}% | Hypothesis confirmed: {event.hypothesis_confirmed}"
    )

    assigned = AssignedIncidentEvent(
        **event.model_dump(),
        assignee_name=oncall["name"],
        assignee_email=oncall["email"],
        assignee_sys_id=user_sys_id,
        assignment_group_name=TEAM_NAME_MAP[event.error_category],
        assignment_group_sys_id=group_sys_id,
        on_call_source=on_call_source,
        assignment_work_note=work_note,
    )

    await store_pipeline_event(event.pipeline_run_id, 4, assigned.model_dump(mode="json"))

    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(
            f"{os.environ['AGENT5_ENDPOINT']}/intake/assigned-incident-event",
            json=assigned.model_dump(mode="json"),
            headers={"X-Agent4-Token": os.environ["AGENT5_SECRET"]},
        )

    log.info(f"[{event.pipeline_run_id}] Assigned {event.incident_number} → {oncall['name']}")
    return {"status": "acknowledged", "assignee": oncall["name"]}


@app.get("/health")
async def health():
    return {"agent": "agent4-team-assignment", "status": "healthy"}
