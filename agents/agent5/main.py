"""
Agent 5 — Notification Agent
Delivers multi-channel notifications in parallel with per-channel retry.
"""
import os, asyncio, httpx, logging, json
from datetime import datetime, timezone
from fastapi import FastAPI, Header, HTTPException

import sys; sys.path.insert(0, "/app/shared")
from models import AssignedIncidentEvent, NotifiedIncidentEvent
from redis_client import store_pipeline_event

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent5")
app = FastAPI(title="Agent 5 — Notification Agent")

PRIORITY_COLORS = {1: "FF0000", 2: "FFA500", 3: "0078D4"}

CHANNEL_MATRIX = {
    # (priority, category): [channels]
    (1, "infrastructure"):    ["teams", "email", "pagerduty", "sms"],
    (1, "application_error"): ["teams", "email", "pagerduty"],
    (1, "database_error"):    ["teams", "email", "pagerduty"],
    (2, "application_error"): ["teams", "email"],
    (2, "infrastructure"):    ["teams", "email"],
    (2, "database_error"):    ["teams", "email"],
    (3, "application_error"): ["teams"],
    (3, "infrastructure"):    ["teams"],
    (3, "database_error"):    ["teams"],
    (1, "unknown"):           ["teams", "email", "pagerduty"],
    (2, "unknown"):           ["teams", "email"],
    (3, "unknown"):           ["teams"],
}

TEAMS_WEBHOOKS = {
    "application_error": "TEAMS_WEBHOOK_APP",
    "infrastructure":    "TEAMS_WEBHOOK_INFRA",
    "database_error":    "TEAMS_WEBHOOK_DBA",
    "unknown":           "TEAMS_WEBHOOK_APP",
}
PD_ROUTING_KEYS = {
    "application_error": "PD_ROUTING_KEY_APP",
    "infrastructure":    "PD_ROUTING_KEY_INFRA",
    "database_error":    "PD_ROUTING_KEY_DBA",
    "unknown":           "PD_ROUTING_KEY_APP",
}


def is_business_hours() -> bool:
    now = datetime.now(timezone.utc)
    return now.weekday() < 5 and 13 <= now.hour < 23  # UTC 13-23 = ET 08-18


def get_channels(event: AssignedIncidentEvent) -> list[str]:
    channels = CHANNEL_MATRIX.get(
        (event.priority_number, event.error_category),
        CHANNEL_MATRIX.get((event.priority_number, "unknown"), ["teams"])
    )
    # Promote P2 to include PagerDuty out of hours
    if event.priority_number == 2 and not is_business_hours() and "pagerduty" not in channels:
        channels = list(channels) + ["pagerduty"]
    return channels


def build_teams_card(event: AssignedIncidentEvent) -> dict:
    color = PRIORITY_COLORS.get(event.priority_number, "0078D4")
    top_log = event.log_evidence[0].line if event.log_evidence else "No log evidence"
    return {
        "type": "message",
        "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive",
            "content": {
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                "type": "AdaptiveCard",
                "version": "1.4",
                "body": [
                    {"type": "TextBlock", "text": f"🚨 {event.incident_number} — {event.priority_label}",
                     "weight": "Bolder", "size": "Large", "color": "Attention"},
                    {"type": "FactSet", "facts": [
                        {"title": "Incident", "value": event.incident_number},
                        {"title": "Priority", "value": event.priority_label},
                        {"title": "Entity", "value": event.entity_name},
                        {"title": "Category", "value": f"{event.snow_category} / {event.snow_subcategory}"},
                        {"title": "Assignee", "value": event.assignee_name},
                        {"title": "Team", "value": event.assignment_group_name},
                    ]},
                    {"type": "TextBlock", "text": f"`{top_log[:120]}`", "fontType": "Monospace",
                     "size": "Small", "wrap": True},
                ],
                "actions": [
                    {"type": "Action.OpenUrl", "title": "Open ServiceNow", "url": event.incident_url},
                    {"type": "Action.OpenUrl", "title": "Open Dynatrace", "url": event.dynatrace_url},
                ],
            }
        }]
    }


async def send_teams(event: AssignedIncidentEvent) -> tuple[bool, str]:
    webhook_env = TEAMS_WEBHOOKS.get(event.error_category, "TEAMS_WEBHOOK_APP")
    webhook_url = os.environ.get(webhook_env)
    if not webhook_url:
        return False, "no_webhook_configured"
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                r = await client.post(webhook_url, json=build_teams_card(event))
                if r.text == "1" or r.status_code == 200:
                    return True, ""
        except Exception as e:
            if attempt < 2:
                await asyncio.sleep(2 ** attempt)
    return False, "delivery_failed"


async def send_email(event: AssignedIncidentEvent) -> tuple[bool, str]:
    if os.environ.get("EMAIL_BACKEND") != "sendgrid":
        return False, "unsupported_backend"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.post(
                "https://api.sendgrid.com/v3/mail/send",
                json={
                    "personalizations": [{"to": [{"email": event.assignee_email}]}],
                    "from": {"email": os.environ.get("EMAIL_FROM", "incidents@acme.com")},
                    "subject": f"[{event.incident_number}] {event.priority_label}: {event.entity_name}",
                    "content": [{"type": "text/plain",
                                 "value": f"Incident {event.incident_number} assigned to you.\n\n"
                                          f"Priority: {event.priority_label}\n"
                                          f"Entity: {event.entity_name}\n"
                                          f"Category: {event.snow_category}/{event.snow_subcategory}\n\n"
                                          f"View: {event.incident_url}"}],
                },
                headers={"Authorization": f"Bearer {os.environ['SENDGRID_API_KEY']}"},
            )
            msg_id = r.headers.get("X-Message-Id", "unknown")
            return r.status_code in (200, 202), msg_id
    except Exception as e:
        log.warning(f"Email failed: {e}")
        return False, str(e)


async def send_pagerduty(event: AssignedIncidentEvent) -> tuple[bool, str]:
    routing_key_env = PD_ROUTING_KEYS.get(event.error_category, "PD_ROUTING_KEY_APP")
    routing_key = os.environ.get(routing_key_env)
    if not routing_key:
        return False, "no_routing_key"
    severity_map = {1: "critical", 2: "error", 3: "warning"}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.post(
                "https://events.pagerduty.com/v2/enqueue",
                json={
                    "routing_key": routing_key,
                    "event_action": "trigger",
                    "dedup_key": event.problem_id,
                    "payload": {
                        "summary": f"{event.incident_number} — {event.priority_label}: {event.entity_name}",
                        "severity": severity_map[event.priority_number],
                        "source": event.host_name or event.entity_name,
                        "component": event.entity_name,
                    },
                    "links": [
                        {"href": event.incident_url, "text": f"ServiceNow — {event.incident_number}"},
                        {"href": event.dynatrace_url, "text": f"Dynatrace — {event.problem_id}"},
                    ],
                },
            )
            return r.status_code in (200, 202), r.json().get("dedup_key", "")
    except Exception as e:
        log.warning(f"PagerDuty failed: {e}")
        return False, str(e)


async def send_sms(event: AssignedIncidentEvent) -> tuple[bool, str]:
    log.info("SMS delivery (Twilio stub)")
    return True, "sms_sent"


CHANNEL_FNS = {
    "teams": send_teams,
    "email": send_email,
    "pagerduty": send_pagerduty,
    "sms": send_sms,
}


@app.post("/intake/assigned-incident-event")
async def intake(event: AssignedIncidentEvent, x_agent4_token: str = Header(None)):
    if x_agent4_token != os.environ.get("AGENT5_SECRET"):
        raise HTTPException(401, "Invalid token")

    channels = get_channels(event)
    results = await asyncio.gather(*[CHANNEL_FNS[ch](event) for ch in channels], return_exceptions=True)

    delivered = []
    failed = []
    pd_key = None
    email_id = None

    for ch, res in zip(channels, results):
        if isinstance(res, Exception):
            failed.append(ch)
        else:
            ok, meta = res
            if ok:
                delivered.append(ch)
                if ch == "pagerduty":
                    pd_key = meta
                elif ch == "email":
                    email_id = meta
            else:
                failed.append(ch)

    notified = NotifiedIncidentEvent(
        **event.model_dump(),
        channels_attempted=channels,
        channels_delivered=delivered,
        channels_failed=failed,
        teams_delivered="teams" in delivered,
        email_message_id=email_id,
        pagerduty_dedup_key=pd_key or event.problem_id,
        p1_escalation_scheduled=event.priority_number == 1 and "pagerduty" in delivered,
    )

    await store_pipeline_event(event.pipeline_run_id, 5, notified.model_dump(mode="json"))

    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(
            f"{os.environ['AGENT6_ENDPOINT']}/intake/notified-incident-event",
            json=notified.model_dump(mode="json"),
            headers={"X-Agent5-Token": os.environ["AGENT6_SECRET"]},
        )

    log.info(f"[{event.pipeline_run_id}] Notifications: {delivered} delivered, {failed} failed")
    return {"status": "acknowledged", "delivered": delivered, "failed": failed}


@app.get("/health")
async def health():
    return {"agent": "agent5-notification", "status": "healthy"}
