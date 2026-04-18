"""
shared/redis_client.py — Shared Redis helpers
"""
import os
import json
import redis.asyncio as aioredis
from typing import Optional

_pool: Optional[aioredis.Redis] = None

async def get_redis() -> aioredis.Redis:
    global _pool
    if _pool is None:
        _pool = aioredis.from_url(
            os.environ["REDIS_URL"],
            encoding="utf-8",
            decode_responses=True,
        )
    return _pool


async def set_active_problem(problem_id: str, ttl: int = 28800) -> bool:
    """Returns True if this is a new problem (not a duplicate)."""
    r = await get_redis()
    key = f"active_problem:{problem_id}"
    result = await r.set(key, "processing", nx=True, ex=ttl)
    return result is not None


async def get_incident_binding(problem_id: str) -> Optional[dict]:
    r = await get_redis()
    val = await r.get(f"snow_incident:{problem_id}")
    return json.loads(val) if val else None


async def set_incident_binding(problem_id: str, incident_number: str,
                                incident_sys_id: str, incident_url: str,
                                ttl: int = 86400):
    r = await get_redis()
    payload = json.dumps({
        "incident_number": incident_number,
        "incident_sys_id": incident_sys_id,
        "incident_url": incident_url,
    })
    await r.set(f"snow_incident:{problem_id}", payload, ex=ttl)
    await r.set(f"problem_id:{incident_number}", problem_id, ex=ttl)


async def delete_incident_binding(problem_id: str, incident_number: str):
    r = await get_redis()
    await r.delete(f"snow_incident:{problem_id}")
    await r.delete(f"problem_id:{incident_number}")
    await r.delete(f"active_problem:{problem_id}")


# ── Pipeline event store (for the webapp dashboard) ─────────

async def store_pipeline_event(pipeline_run_id: str, agent_num: int, event: dict):
    r = await get_redis()
    key = f"pipeline:{pipeline_run_id}:agent{agent_num}"
    await r.set(key, json.dumps(event), ex=86400)
    await r.lpush(f"pipeline:{pipeline_run_id}:order", f"agent{agent_num}")


async def get_pipeline_run(pipeline_run_id: str) -> dict:
    r = await get_redis()
    keys = await r.lrange(f"pipeline:{pipeline_run_id}:order", 0, -1)
    result = {}
    for key in keys:
        val = await r.get(f"pipeline:{pipeline_run_id}:{key}")
        if val:
            result[key] = json.loads(val)
    return result


async def list_pipeline_runs(limit: int = 50) -> list:
    r = await get_redis()
    keys = await r.keys("pipeline:*:agent1")
    runs = []
    for key in keys[-limit:]:
        run_id = key.split(":")[1]
        val = await r.get(key)
        if val:
            data = json.loads(val)
            runs.append({"pipeline_run_id": run_id, "agent1": data})
    return sorted(runs, key=lambda x: x["agent1"].get("received_at", ""), reverse=True)
