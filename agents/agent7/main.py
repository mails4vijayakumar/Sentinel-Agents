"""
Agent 7 — Root Cause Analyst
Cross-references GitLab deployment history vs Dynatrace error onset.
Computes 4-signal confidence score and generates rollback command.
"""
import os, httpx, asyncio, logging, json
from datetime import datetime, timezone
from fastapi import FastAPI, Header, HTTPException

import sys; sys.path.insert(0, "/app/shared")
from models import KBEnrichedIncidentEvent, RCAResult, DeploymentCorrelation
from redis_client import store_pipeline_event, delete_incident_binding

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent7")
app = FastAPI(title="Agent 7 — Root Cause Analyst")

LOOKBACK_HOURS = {
    "application_error": 24,
    "database_error":    48,
    "infrastructure":    72,
    "unknown":           24,
}

HIGH_RISK_PATTERNS = [
    "Controller.java", "Service.java", "Repository.java",
    ".sql", "application.yml", "Dockerfile",
    "requirements.txt", "pom.xml", "package.json",
]

VERDICT_MAP = {
    (True, True): "deployment_regression",
    (True, False): "probable_deployment_regression",
    (False, True): "uncertain",
    (False, False): "non_deployment",
}


def temporal_score(delta_minutes: float) -> float:
    if delta_minutes <= 0: return 0.0
    if delta_minutes <= 15: return 1.00
    if delta_minutes <= 30: return 0.90
    if delta_minutes <= 60: return 0.75
    if delta_minutes <= 120: return 0.55
    if delta_minutes <= 240: return 0.35
    if delta_minutes <= 480: return 0.20
    return 0.10


def file_match_score(changed_files: list[str], error_type: str, log_lines: list) -> float:
    log_text = " ".join(str(l) for l in log_lines)
    for f in changed_files:
        fname = f.split("/")[-1]
        if fname in log_text:
            return 1.00
        class_name = fname.replace(".java", "").replace(".py", "")
        if class_name and class_name in log_text:
            return 0.85
    for f in changed_files:
        if any(pattern in f for pattern in HIGH_RISK_PATTERNS):
            return 0.70 if ".sql" in f else 0.50
    return 0.00


def timeline_score(pre_rate: float, post_rate: float) -> float:
    if post_rate == 0: return 0.0
    if pre_rate == 0: return 1.0
    ratio = post_rate / max(pre_rate, 0.001)
    if ratio >= 10: return 1.0
    if ratio >= 5: return 0.8
    if ratio >= 2: return 0.6
    if ratio >= 1.5: return 0.4
    return 0.2


async def get_gitlab_deployments(project_path: str, lookback_hours: int) -> list[dict]:
    project_encoded = project_path.replace("/", "%2F")
    since = datetime.utcnow()
    try:
        async with httpx.AsyncClient(timeout=12.0) as client:
            r = await client.get(
                f"{os.environ['GITLAB_BASE_URL']}/api/v4/projects/{project_encoded}/deployments",
                params={"environment": "production", "status": "success",
                        "order_by": "created_at", "sort": "desc", "per_page": 10},
                headers={"PRIVATE-TOKEN": os.environ["GITLAB_API_TOKEN"]},
            )
            if r.status_code == 200:
                return r.json()
    except Exception as e:
        log.warning(f"GitLab deployments failed: {e}")
    return []


async def get_commit_diff(project_path: str, sha: str) -> list[str]:
    project_encoded = project_path.replace("/", "%2F")
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(
                f"{os.environ['GITLAB_BASE_URL']}/api/v4/projects/{project_encoded}/repository/commits/{sha}/diff",
                headers={"PRIVATE-TOKEN": os.environ["GITLAB_API_TOKEN"]},
            )
            if r.status_code == 200:
                return [d.get("new_path", "") for d in r.json()]
    except Exception as e:
        log.warning(f"GitLab diff failed: {e}")
    return []


async def get_error_onset(problem_id: str) -> datetime | None:
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(
                f"{os.environ['DT_API_BASE_URL']}/api/v2/problems/{problem_id}",
                params={"fields": "evidenceDetails"},
                headers={"Authorization": f"Api-Token {os.environ['DT_API_TOKEN']}"},
            )
            if r.status_code == 200:
                start_ms = r.json().get("startTime")
                if start_ms:
                    return datetime.utcfromtimestamp(start_ms / 1000).replace(tzinfo=timezone.utc)
    except Exception as e:
        log.warning(f"DT problem lookup failed: {e}")
    return None


async def query_splunk_timeline(event, deploy_time: datetime) -> tuple[float, float]:
    """Returns (pre_deploy_error_rate, post_deploy_error_rate) per 5 min."""
    try:
        before = f"{deploy_time.strftime('%m/%d/%Y:%H:%M:%S')}"
        query = (
            f"search index={event.splunk_index} service={event.entity_name} "
            f"(ERROR OR FATAL) | eval period=if(_time<{int(deploy_time.timestamp())},'pre','post') "
            f"| stats count by period"
        )
        async with httpx.AsyncClient(timeout=15.0, verify=False) as client:
            r = await client.post(
                f"{os.environ['SPLUNK_BASE_URL']}/services/search/jobs",
                data={"search": query, "output_mode": "json", "exec_mode": "oneshot"},
                headers={"Authorization": f"Bearer {os.environ['SPLUNK_TOKEN']}"},
            )
            if r.status_code == 200:
                results = {row["period"]: int(row["count"]) for row in r.json().get("results", [])}
                return float(results.get("pre", 0)), float(results.get("post", 0))
    except Exception as e:
        log.warning(f"Splunk timeline failed: {e}")
    return 0.0, 0.0


async def get_davis_confidence(problem_id: str) -> float:
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(
                f"{os.environ['DT_API_BASE_URL']}/api/v2/problems/{problem_id}",
                headers={"Authorization": f"Api-Token {os.environ['DT_API_TOKEN']}"},
            )
            if r.status_code == 200:
                data = r.json()
                # Approximate from rootCauseEntity presence
                if data.get("rootCauseEntity"):
                    return 87.0
                return 45.0
    except Exception:
        pass
    return 50.0


def generate_rollback_command(project_path: str, sha: str, entity_name: str) -> str:
    k8s_name = entity_name.lower().replace("_", "-")
    return f"kubectl rollout undo deployment/{k8s_name} -n production\n# Or via GitLab:\n# curl --request POST \\\n#   --header \"PRIVATE-TOKEN: $GITLAB_TOKEN\" \\\n#   \"{os.environ.get('GITLAB_BASE_URL','')}/api/v4/projects/{project_path.replace('/','%2F')}/pipeline?ref=main&variables[ROLLBACK]=true&variables[ROLLBACK_SHA]={sha}\""


@app.post("/intake/kb-enriched-event")
async def intake(event: KBEnrichedIncidentEvent, x_agent6_token: str = Header(None)):
    if x_agent6_token != os.environ.get("AGENT7_SECRET"):
        raise HTTPException(401, "Invalid token")

    entity_map = json.loads(os.environ.get("ENTITY_PROJECT_MAP", "{}"))
    project_path = entity_map.get(event.entity_name)

    error_onset = await get_error_onset(event.problem_id) or datetime.now(timezone.utc)
    lookback = LOOKBACK_HOURS.get(event.error_category, 24)

    best_deployment = None
    best_t_score = 0.0
    best_f_score = 0.0
    changed_files = []

    if project_path:
        deployments = await get_gitlab_deployments(project_path, lookback)
        log_lines = [e.line for e in event.log_evidence]

        for dep in deployments[:5]:
            deploy_sha = dep.get("sha") or dep.get("deployable", {}).get("commit", {}).get("id", "")
            deploy_time_str = dep.get("created_at", "")
            try:
                deploy_time = datetime.fromisoformat(deploy_time_str.replace("Z", "+00:00"))
            except Exception:
                continue

            delta = (error_onset - deploy_time).total_seconds() / 60
            if delta < 0 or delta > lookback * 60:
                continue

            t = temporal_score(delta)
            files = await get_commit_diff(project_path, deploy_sha)
            f = file_match_score(files, event.error_type, log_lines)

            if t + f > best_t_score + best_f_score:
                best_t_score = t
                best_f_score = f
                changed_files = files
                best_deployment = {
                    "sha": deploy_sha,
                    "deployed_by": dep.get("user", {}).get("name", "unknown"),
                    "deployed_at": deploy_time_str,
                    "delta_minutes": round(delta, 1),
                }

    pre_rate, post_rate = 0.0, 0.0
    if best_deployment:
        try:
            deploy_dt = datetime.fromisoformat(best_deployment["deployed_at"].replace("Z", "+00:00"))
            pre_rate, post_rate = await query_splunk_timeline(event, deploy_dt)
        except Exception:
            pass

    t_line = timeline_score(pre_rate, post_rate)
    davis = await get_davis_confidence(event.problem_id)

    confidence = (best_t_score * 35 + best_f_score * 30 + t_line * 20 + (davis / 100) * 15)

    if confidence >= 75:
        verdict = "deployment_regression"
    elif confidence >= 50:
        verdict = "probable_deployment_regression"
    elif confidence >= 25:
        verdict = "uncertain"
    else:
        verdict = "non_deployment"

    deployment_obj = None
    if best_deployment:
        overlap = [f for f in changed_files if any(e.line for e in event.log_evidence if f.split("/")[-1].split(".")[0] in e.line)]
        deployment_obj = DeploymentCorrelation(
            commit_sha=best_deployment["sha"][:7],
            deployed_by=best_deployment["deployed_by"],
            deployed_at=best_deployment["deployed_at"],
            error_onset_at=error_onset.isoformat(),
            delta_minutes=best_deployment["delta_minutes"],
            files_changed=changed_files[:5],
            lines_added=0,
            lines_removed=0,
            stack_trace_overlap=overlap[:3],
        )

    rollback = None
    if verdict == "deployment_regression" and best_deployment and project_path:
        rollback = generate_rollback_command(project_path, best_deployment["sha"][:7], event.entity_name)

    action = (
        f"Roll back {event.entity_name} to version preceding commit {best_deployment['sha'][:7]}."
        if verdict == "deployment_regression" and best_deployment
        else "Investigate non-deployment root cause. Review Dynatrace Davis AI evidence chain."
    )

    rca = RCAResult(
        verdict=verdict,
        confidence=round(confidence, 1),
        temporal_score=round(best_t_score * 100, 1),
        file_score=round(best_f_score * 100, 1),
        timeline_score=round(t_line * 100, 1),
        davis_score=round(davis, 1),
        deployment=deployment_obj,
        rollback_command=rollback,
        recommended_action=action,
    )

    final = {**event.model_dump(mode="json"), "rca": rca.model_dump(mode="json")}
    await store_pipeline_event(event.pipeline_run_id, 7, final)

    # Auto-close monitoring via background task
    asyncio.create_task(monitor_resolution(
        event.pipeline_run_id, event.problem_id,
        event.incident_sys_id, event.incident_number
    ))

    log.info(f"[{event.pipeline_run_id}] RCA: {verdict} confidence={confidence:.1f}%")
    return {"status": "complete", "verdict": verdict, "confidence": round(confidence, 1)}


async def monitor_resolution(run_id: str, problem_id: str, sys_id: str, inc_number: str):
    max_polls = int(os.environ.get("RESOLUTION_MAX_POLLS", 72))
    interval = int(os.environ.get("RESOLUTION_POLL_INTERVAL_SECONDS", 300))
    for _ in range(max_polls):
        await asyncio.sleep(interval)
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                r = await client.get(
                    f"{os.environ['DT_API_BASE_URL']}/api/v2/problems/{problem_id}",
                    headers={"Authorization": f"Api-Token {os.environ['DT_API_TOKEN']}"},
                )
                if r.status_code == 200 and r.json().get("status") == "CLOSED":
                    log.info(f"[{run_id}] DT problem {problem_id} resolved — closing SNOW {inc_number}")
                    await delete_incident_binding(problem_id, inc_number)
                    return
        except Exception as e:
            log.warning(f"Resolution monitor error: {e}")
    log.warning(f"[{run_id}] Resolution monitor timed out for {problem_id}")


@app.get("/health")
async def health():
    return {"agent": "agent7-rca", "status": "healthy"}
